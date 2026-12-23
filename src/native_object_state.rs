// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Durable ownership of unpublished native chunks and protection of captured generations.
//! Storage durability and metadata lease admission are checked by the command layer before
//! these deterministic transitions are committed. No operation here performs storage IO.
use crate::chunk_catalog::{ChunkCatalog, PreparedChunkPublication};
use crate::chunk_manifest::{
    ChunkExtent, ChunkManifest, CHUNK_FLAG_SEALED, CHUNK_FLAG_TAIL,
    CHUNK_KIND_LOG, MAX_CHUNK_EXTENTS,
};
use crate::initialized_log_manifest::{InitializedChunk, CHUNK_MANIFEST_INITIALIZED_FORMAT};
use crate::native_object_names::{NameBinding, NativeNamesImage, NativeObjectNames};
use crate::object_manifest::{frame, unframe};
use crate::{ObjectError, ObjectId};
use imbl::{OrdMap, OrdSet, Vector};
use prost::Message;
use std::sync::Arc;

pub const MAX_NATIVE_STAGES: usize = 128;
pub const MAX_NATIVE_READ_PINS: usize = 4096;
const MAX_IMAGE: usize = 64 * 1024 * 1024;
const IMAGE_HEADER_ALLOWANCE: usize = 4096;
// Each receipt occupies at most 80 framed bytes. The full set fits in the
// existing header allowance without consuming stage, pin, or retirement space.
const MAX_PARTIAL_PUBLICATION_RECEIPTS: usize = 32;
const MAX_CHUNK_LENGTH: u64 = 512 * 1024 * 1024;
pub const STAGE_REPLACE: u32 = 1;
pub const STAGE_ADD_TAIL: u32 = 2;
pub const STAGE_REPLACE_RANGE: u32 = 3;
fn corrupt(message: &str) -> ObjectError {
    ObjectError::Corruption(message.into())
}
fn refused(message: &str) -> ObjectError {
    ObjectError::PreconditionFailed(message.into())
}
fn bytes_cost(value: &impl Message) -> usize {
    value.encoded_len().saturating_add(16)
}
fn digest(manifest: &ChunkManifest) -> Result<Vec<u8>, ObjectError> {
    Ok(crate::chunk_integrity::sha256(&manifest.to_bytes()?).to_vec())
}
fn future_deadline(now: u64, deadline: u64) -> bool {
    now != 0
        && deadline
            .checked_sub(now)
            .is_some_and(|ttl| (1000..=3_600_000).contains(&ttl))
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct NativeStageStart {
    #[prost(uint64, tag = "1")]
    pub stage_id: u64,
    #[prost(uint32, tag = "2")]
    pub kind: u32,
    /// A valid empty initialized manifest with the target identity, attributes and generation.
    #[prost(message, optional, tag = "3")]
    pub header: Option<ChunkManifest>,
    #[prost(uint64, tag = "4")]
    pub expected_generation: u64,
    #[prost(bytes = "vec", tag = "5")]
    pub expected_manifest_digest: Vec<u8>,
    #[prost(string, tag = "6")]
    pub holder: String,
    #[prost(uint64, tag = "7")]
    pub writer_epoch: u64,
    #[prost(uint64, tag = "8")]
    pub created_ms: u64,
    #[prost(uint64, tag = "9")]
    pub expires_at_ms: u64,
    #[prost(bytes = "vec", tag = "10")]
    pub request_nonce: Vec<u8>,
    /// Complete object length at publication, not just the newly allocated bytes.
    #[prost(uint64, tag = "11")]
    pub target_length: u64,
    /// Object offset where newly owned chunks begin.
    #[prost(uint64, tag = "12")]
    pub base_length: u64,
    /// Exclusive replacement offset for a partial replacement. Zero for other stages.
    #[prost(uint64, tag = "13")]
    pub replace_end: u64,
}
impl NativeStageStart {
    pub fn header(&self) -> Result<&ChunkManifest, ObjectError> {
        self.header
            .as_ref()
            .ok_or_else(|| corrupt("native stage lacks its object header"))
    }
    pub(crate) fn replacement_span(
        &self,
        base: &ChunkManifest,
    ) -> Result<std::ops::Range<usize>, ObjectError> {
        if self.kind != STAGE_REPLACE_RANGE
            || self.target_length != base.length
            || self.base_length >= self.replace_end
            || self.replace_end > base.length
            || base.extents.iter().any(|extent| extent.flags & CHUNK_FLAG_SEALED == 0)
        {
            return Err(refused("native partial replacement requires a sealed object of matching length"));
        }
        let boundary = |offset| {
            if offset == base.length {
                Ok(base.extents.len())
            } else {
                base.extents.binary_search_by_key(&offset, |extent| extent.object_offset)
                    .map_err(|_| refused("native replacement must align to extent boundaries"))
            }
        };
        Ok(boundary(self.base_length)?..boundary(self.replace_end)?)
    }

    pub fn replacement_incarnation(&self) -> Result<[u8; 16], ObjectError> {
        let header = self.header()?;
        let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
        digest.update(b"MONATIVE-OBJECT-BIRTH1");
        digest.update(&self.stage_id.to_le_bytes());
        digest.update(&self.request_nonce);
        for name in [&header.bucket, &header.key] {
            digest.update(&(name.len() as u64).to_le_bytes());
            digest.update(name.as_bytes());
        }
        Ok(digest.finish().as_ref()[..16].try_into().unwrap())
    }
    pub fn validate(&self) -> Result<(), ObjectError> {
        let header = self.header()?;
        header.validate()?;
        if self.stage_id == 0
            || !matches!(self.kind, STAGE_REPLACE | STAGE_ADD_TAIL | STAGE_REPLACE_RANGE)
            || self.writer_epoch == 0
            || self.writer_epoch > self.stage_id
            || self.holder.is_empty()
            || self.holder.len() > 256
            || self.holder.contains('\0')
            || !future_deadline(self.created_ms, self.expires_at_ms)
            || self.request_nonce.len() != 32
            || self.request_nonce.iter().all(|b| *b == 0)
            || header.deleted
            || !matches!(
                header.format_version,
                CHUNK_MANIFEST_INITIALIZED_FORMAT
                    | crate::initialized_log_manifest::CHUNK_MANIFEST_PHYSICAL_FORMAT
            )
            || header.kind != CHUNK_KIND_LOG
            || header.length != 0
            || !header.extents.is_empty()
            || header.generation
                != self
                    .expected_generation
                    .checked_add(1)
                    .ok_or_else(|| corrupt("native object generation exhausted"))?
            || (self.expected_generation == 0 && !self.expected_manifest_digest.is_empty())
            || (self.expected_generation != 0 && self.expected_manifest_digest.len() != 32)
            || self.base_length > self.target_length
            || self.target_length > MAX_CHUNK_LENGTH * MAX_CHUNK_EXTENTS as u64
            || (self.kind == STAGE_REPLACE && self.base_length != 0)
            || (self.kind != STAGE_REPLACE && self.expected_generation == 0)
            || (self.kind != STAGE_REPLACE_RANGE && self.replace_end != 0)
            || (self.kind == STAGE_REPLACE_RANGE
                && !(self.base_length < self.replace_end && self.replace_end <= self.target_length))
        {
            return Err(corrupt(
                "invalid native stage identity, bounds, owner or deadline",
            ));
        }
        if self.kind == STAGE_REPLACE
            && header.initialized_log.as_ref().unwrap().object_incarnation
                != self.replacement_incarnation()?.to_vec()
        {
            return Err(corrupt(
                "replacement object incarnation is not bound to its stage attempt",
            ));
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Message)]
pub struct NativeOwnedChunk {
    /// One committed metadata allocation position. It is never reused after stage cleanup.
    #[prost(uint64, tag = "1")]
    pub allocation_id: u64,
    /// Planned location and length. Flags and integrity fields remain empty until publication.
    #[prost(message, optional, tag = "2")]
    pub extent: Option<ChunkExtent>,
    #[prost(message, optional, tag = "3")]
    pub initialization: Option<InitializedChunk>,
}
#[derive(Clone, PartialEq, Eq, Message)]
pub struct NativeReadPin {
    #[prost(uint64, tag = "1")]
    pub pin_id: u64,
    #[prost(string, tag = "2")]
    pub bucket: String,
    #[prost(string, tag = "3")]
    pub key: String,
    #[prost(uint64, tag = "4")]
    pub generation: u64,
    #[prost(bytes = "vec", tag = "5")]
    pub manifest_digest: Vec<u8>,
    #[prost(uint64, tag = "6")]
    pub expires_at_ms: u64,
}
impl NativeReadPin {
    fn version_key(&self) -> (ObjectId, u64) {
        (ObjectId::new(&self.bucket, &self.key), self.generation)
    }
    fn validate(&self) -> Result<(), ObjectError> {
        crate::validate_bucket(&self.bucket)?;
        crate::validate_key(&self.key)?;
        if self.pin_id == 0
            || self.generation == 0
            || self.expires_at_ms == 0
            || self.manifest_digest.len() != 32
        {
            return Err(corrupt("invalid native read pin"));
        }
        Ok(())
    }
}
pub(crate) fn decode_stage_tenant(value: &[u8]) -> Result<[u8; 32], ObjectError> {
    let tenant: [u8; 32] = value.try_into().map_err(|_| corrupt("invalid native stage tenant"))?;
    if tenant == [0; 32] {
        return Err(corrupt("empty native stage tenant"));
    }
    Ok(tenant)
}
#[derive(Clone, Debug, PartialEq, Eq)]
struct Stage {
    start: Arc<NativeStageStart>,
    tenant: Option<[u8; 32]>,
    base: Option<Arc<ChunkManifest>>,
    replacement: Option<std::ops::Range<usize>>,
    chunks: Vector<Arc<NativeOwnedChunk>>,
    nonces: OrdSet<[u8; 16]>,
    revision: u64,
    next_offset: u64,
}
#[derive(Clone, PartialEq, Eq, Message)]
struct StageImage {
    #[prost(message, optional, tag = "1")]
    start: Option<NativeStageStart>,
    #[prost(message, optional, tag = "2")]
    base: Option<ChunkManifest>,
    #[prost(message, repeated, tag = "3")]
    chunks: Vec<NativeOwnedChunk>,
    #[prost(uint64, tag = "4")]
    revision: u64,
    #[prost(bytes = "vec", tag = "5")]
    tenant: Vec<u8>,
}

#[cfg(all(feature = "meta-server", feature = "replica-server"))]
pub(crate) fn verify_partial_publication(
    start: &NativeStageStart,
    revision: u64,
    chunks: &[NativeOwnedChunk],
    base: &ChunkManifest,
    published: &ChunkManifest,
) -> Result<(), ObjectError> {
    if start.kind != STAGE_REPLACE_RANGE {
        return Err(refused("confirmation requires a partial replacement stage"));
    }
    Stage::restore(StageImage {
        start: Some(start.clone()),
        base: Some(base.clone()),
        chunks: chunks.to_vec(),
        revision,
        tenant: Vec::new(),
    })?.check_publication(published)
}

impl Stage {
    // The caller has validated the start and authenticated the base manifest digest.
    fn from_validated(
        start: NativeStageStart,
        base: Option<Arc<ChunkManifest>>,
    ) -> Result<Self, ObjectError> {
        match (start.kind, base.as_ref()) {
            (STAGE_REPLACE, None) => {}
            (STAGE_ADD_TAIL | STAGE_REPLACE_RANGE, Some(base)) => {
                if base.format_version != start.header()?.format_version
                    || base.deleted
                    || base.initialized_log.is_none()
                    || base.object_id() != start.header()?.object_id()
                    || base.generation != start.expected_generation
                    || !base.same_attributes(start.header()?)
                    || base.initialized_log.as_ref().unwrap().object_incarnation
                        != start
                            .header()?
                            .initialized_log
                            .as_ref()
                            .unwrap()
                            .object_incarnation
                    || (start.kind == STAGE_ADD_TAIL
                        && (start.base_length < base.length
                            || (!base.extents.last().is_some_and(|e| e.flags == CHUNK_FLAG_TAIL)
                                && start.base_length != base.length)))
                {
                    return Err(corrupt(
                        "native rollover base does not match its captured object",
                    ));
                }
            }
            _ => return Err(corrupt("native stage has an invalid base")),
        }
        if let Some(base) = &base {
            if let Some(last) = base.extents.last().filter(|e| e.flags == CHUNK_FLAG_TAIL) {
                if start
                    .base_length
                    .checked_sub(last.object_offset)
                    .is_none_or(|n| n > MAX_CHUNK_LENGTH)
                {
                    return Err(corrupt("native rollover exceeds the old tail capacity"));
                }
            }
        }
        let replacement = if start.kind == STAGE_REPLACE_RANGE {
            let base = base.as_ref().unwrap();
            Some(start.replacement_span(base)?)
        } else {
            None
        };
        let allocation_end = if replacement.is_some() { start.replace_end } else { start.target_length };
        let kept = base.as_ref().map_or(0, |m| m.extents.len())
            - replacement.as_ref().map_or(0, |range| range.len());
        let needed = (allocation_end - start.base_length).div_ceil(MAX_CHUNK_LENGTH);
        if needed > (MAX_CHUNK_EXTENTS - kept) as u64 {
            return Err(corrupt("native stage cannot fit its requested new chunks"));
        }
        let nonces = base
            .as_ref()
            .into_iter()
            .flat_map(|m| &m.initialized_log.as_ref().unwrap().chunks)
            .flat_map(|c| &c.replicas)
            .map(|replica| {
                <[u8; 16]>::try_from(replica.initialization.as_slice())
                    .map_err(|_| corrupt("invalid base storage initialization"))
            })
            .collect::<Result<_, _>>()?;
        let revision = start.stage_id;
        let next_offset = start.base_length;
        Ok(Self {
            start: Arc::new(start),
            tenant: None,
            base,
            replacement,
            chunks: Vector::new(),
            nonces,
            revision,
            next_offset,
        })
    }
    fn base_count(&self) -> usize {
        self.replacement.as_ref().map_or_else(
            || self.base.as_ref().map_or(0, |m| m.extents.len()),
            |range| range.start,
        )
    }

    fn suffix_count(&self) -> usize {
        self.replacement.as_ref().map_or(0, |range| self.base.as_ref().unwrap().extents.len() - range.end)
    }

    fn allocation_end(&self) -> u64 {
        if self.replacement.is_some() { self.start.replace_end } else { self.start.target_length }
    }
    fn cost(&self) -> usize {
        bytes_cost(self.start.as_ref()) + self.tenant.map_or(0, |_| 32)
            + self.base.as_ref().map_or(0, |m| bytes_cost(m.as_ref()))
            + self
                .chunks
                .iter()
                .map(|c| bytes_cost(c.as_ref()))
                .sum::<usize>()
            + 128
    }
    fn extend(mut self, mut owned: NativeOwnedChunk) -> Result<Self, ObjectError> {
        let extent = owned
            .extent
            .as_ref()
            .ok_or_else(|| corrupt("native chunk lacks its extent"))?;
        let binding = owned
            .initialization
            .as_ref()
            .ok_or_else(|| corrupt("native chunk lacks its initialization"))?;
        let index = self.base_count() + self.chunks.len();
        let (volume, chunk) = crate::object_manifest::chunk_identity_of_index(owned.allocation_id);
        if owned.allocation_id <= self.revision
            || index + self.suffix_count() >= MAX_CHUNK_EXTENTS
            || extent.volume_id != volume
            || extent.chunk_id != chunk
            || extent.object_offset != self.next_offset
            || extent.length == 0
            || extent.length > MAX_CHUNK_LENGTH
            || extent.flags != 0
            || !extent.digest.is_empty()
            || extent.footer_crc != 0
            || !extent.footer_sha256.is_empty()
            || binding.extent_index as usize != index
            || binding.writer_epoch != self.start.writer_epoch
        {
            return Err(corrupt(
                "native staged chunk does not own its planned range and allocation",
            ));
        }
        let end = self
            .next_offset
            .checked_add(extent.length)
            .ok_or_else(|| corrupt("native staged range overflow"))?;
        if end > self.allocation_end() {
            return Err(corrupt("native staged chunk exceeds the requested length"));
        }
        // Reuse the actual manifest validators for all per-chunk identity and extent rules,
        // without pretending that unpublished bytes already have sealed checksums.
        let mut sample = self.start.header()?.clone();
        sample.length = extent.length;
        // The temporary manifest owns the supplied records during validation.
        // Move them back with their original stage coordinates before storing.
        let mut sample_extent = owned.extent.take().unwrap();
        sample_extent.object_offset = 0;
        sample_extent.flags = CHUNK_FLAG_TAIL;
        sample.extents.push(sample_extent);
        let mut sample_binding = owned.initialization.take().unwrap();
        let extent_index = std::mem::replace(&mut sample_binding.extent_index, 0);
        sample.initialized_log.as_mut().unwrap().chunks.push(sample_binding);
        sample.validate()?;

        let mut extent = sample.extents.pop().unwrap();
        extent.object_offset = self.next_offset;
        extent.flags = 0;
        owned.extent = Some(extent);
        let mut binding = sample.initialized_log.as_mut().unwrap().chunks.pop().unwrap();
        binding.extent_index = extent_index;

        // The caller owns this candidate stage. A failed insertion discards it,
        // so the persistent set can be updated directly.
        for replica in &binding.replicas {
            let initialization = replica.initialization.as_slice().try_into()
                .map_err(|_| corrupt("invalid staged storage initialization"))?;
            if self.nonces.insert(initialization).is_some() {
                return Err(corrupt("native stage reuses a storage initialization"));
            }
        }
        owned.initialization = Some(binding);
        self.revision = owned.allocation_id;
        self.next_offset = end;
        self.chunks.push_back(Arc::new(owned));
        Ok(self)
    }
    fn image(&self) -> StageImage {
        StageImage {
            start: Some(self.start.as_ref().clone()),
            base: self.base.as_ref().map(|m| (**m).clone()),
            chunks: self.chunks.iter().map(|c| (**c).clone()).collect(),
            revision: self.revision,
            tenant: self.tenant.map_or_else(Vec::new, |tenant| tenant.to_vec()),
        }
    }
    fn restore(image: StageImage) -> Result<Self, ObjectError> {
        let start = image.start.ok_or_else(|| corrupt("native stage image lacks its start"))?;
        start.validate()?;
        if let (STAGE_ADD_TAIL | STAGE_REPLACE_RANGE, Some(base)) = (start.kind, image.base.as_ref()) {
            if digest(base)? != start.expected_manifest_digest {
                return Err(corrupt("native rollover base does not match its captured object"));
            }
        }
        let mut stage = Self::from_validated(start, image.base.map(Arc::new))?;
        if !image.tenant.is_empty() {
            stage.tenant = Some(decode_stage_tenant(&image.tenant)?);
        }
        for chunk in image.chunks {
            stage = stage.extend(chunk)?;
        }
        if stage.revision != image.revision {
            return Err(corrupt("native stage revision mismatch"));
        }
        Ok(stage)
    }
    fn check_publication(&self, after: &ChunkManifest) -> Result<(), ObjectError> {
        after.validate()?;
        let header = self.start.header()?;
        if self.next_offset != self.allocation_end()
            || after.deleted
            || after.format_version != header.format_version
            || after.bucket != header.bucket
            || after.key != header.key
            || after.generation != header.generation
            || after.length != self.start.target_length
            || after.kind != CHUNK_KIND_LOG
            || !after.same_attributes(header)
            || after.initialized_log.as_ref().unwrap().object_incarnation
                != header.initialized_log.as_ref().unwrap().object_incarnation
            || after.extents.len() != self.base_count() + self.chunks.len() + self.suffix_count()
        {
            return Err(refused(
                "native publication does not match its admitted stage",
            ));
        }
        if let Some(range) = &self.replacement {
            let base = self.base.as_ref().unwrap();
            let old_bindings = &base.initialized_log.as_ref().unwrap().chunks;
            let new_bindings = &after.initialized_log.as_ref().unwrap().chunks;
            let suffix_start = range.start + self.chunks.len();
            for (old, new) in (0..range.start).zip(0..range.start).chain(
                (range.end..base.extents.len()).zip(suffix_start..after.extents.len()),
            ) {
                let before = &old_bindings[old];
                let binding = &new_bindings[new];
                if base.extents[old] != after.extents[new]
                    || before.chunk_generation != binding.chunk_generation
                    || before.writer_epoch != binding.writer_epoch
                    || before.replicas != binding.replicas
                {
                    return Err(refused("native partial replacement changes an untouched chunk"));
                }
            }
            if after.extents[range.start..suffix_start]
                .iter().any(|extent| extent.flags & CHUNK_FLAG_SEALED == 0)
            {
                return Err(refused("native partial replacement requires sealed replacement chunks"));
            }
        } else if let Some(base) = &self.base {
            for (index, old) in base.extents.iter().enumerate() {
                let new = &after.extents[index];
                let rollover = index + 1 == base.extents.len() && old.flags == CHUNK_FLAG_TAIL;
                let equal = if rollover {
                    let length = self
                        .start
                        .base_length
                        .checked_sub(old.object_offset)
                        .ok_or_else(|| refused("native rollover shortens its old prefix"))?;
                    same_extent_range(old, new, length)
                        && new.flags & CHUNK_FLAG_SEALED != 0
                        && new.length >= old.length
                } else {
                    old == new
                };
                let binding = &base.initialized_log.as_ref().unwrap().chunks[index];
                let next_binding = &after.initialized_log.as_ref().unwrap().chunks[index];
                let same_binding = if rollover {
                    if self.start.writer_epoch < binding.writer_epoch {
                        return Err(refused(
                            "native rollover moves its qualified epoch backward",
                        ));
                    }
                    binding.extent_index == next_binding.extent_index
                        && binding.chunk_generation == next_binding.chunk_generation
                        && binding.replicas == next_binding.replicas
                        && next_binding.writer_epoch == self.start.writer_epoch
                } else {
                    binding == next_binding
                };
                if !equal || !same_binding {
                    return Err(refused(
                        "native rollover changes a retained chunk identity or prefix",
                    ));
                }
            }
        }
        for (index, owned) in self.chunks.iter().enumerate() {
            let index = self.base_count() + index;
            let planned = owned.extent.as_ref().unwrap();
            let actual = &after.extents[index];
            if !same_extent_range(planned, actual, planned.length)
                || owned.initialization.as_ref().unwrap()
                    != &after.initialized_log.as_ref().unwrap().chunks[index]
            {
                return Err(refused(
                    "native publication replaces its owned chunk or storage identity",
                ));
            }
        }
        Ok(())
    }
}

// The new manifest validates the seal fields independently from the planned range.
fn same_extent_range(planned: &ChunkExtent, actual: &ChunkExtent, length: u64) -> bool {
    planned.group == actual.group
        && planned.volume_id == actual.volume_id
        && planned.chunk_id == actual.chunk_id
        && planned.kind == actual.kind
        && planned.object_offset == actual.object_offset
        && planned.chunk_offset == actual.chunk_offset
        && planned.digest == actual.digest
        && actual.length == length
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Retained {
    manifest: Arc<ChunkManifest>,
    manifest_digest: Vec<u8>,
    readers: usize,
}
impl Retained {
    fn check_manifest(&self, manifest: &Arc<ChunkManifest>) -> Result<(), ObjectError> {
        if !Arc::ptr_eq(&self.manifest, manifest) && self.manifest.as_ref() != manifest.as_ref() {
            return Err(corrupt("native generation has conflicting retained manifests"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RetiredStage {
    stage: Arc<Stage>,
    retired_at_ms: u64,
    position: u64,
}
#[derive(Clone, PartialEq, Eq, Message)]
struct RetiredStageImage {
    #[prost(message, optional, tag = "1")]
    stage: Option<StageImage>,
    #[prost(uint64, tag = "2")]
    retired_at_ms: u64,
    #[prost(uint64, tag = "3")]
    position: u64,
}
type VersionKey = (ObjectId, u64);

#[cfg(all(test, target_os = "linux", feature = "metadata-consensus"))]
#[test]
#[ignore = "read pin deadline discovery benchmark"]
fn measure_native_pin_deadline_discovery() {
    use crate::cluster::meta_server::native_object_path_tests::allocation_measurement;
    use crate::native_object_state_tests::{chunk, hash, publication, start};
    use std::{hint::black_box, time::Instant};

    const REPEATS: usize = 1024;
    let stage = start(10, None, 4);
    let manifest = publication(&stage, &[chunk(&stage, 11, 0, 4, 0)]);
    let digest = hash(&manifest);
    let mut catalog = ChunkCatalog::default();
    let outcome = crate::chunk_catalog::ChunkOutcome::decide(None, manifest.clone()).unwrap();
    catalog.apply(&outcome).unwrap();
    for count in [128, MAX_NATIVE_READ_PINS] {
        let mut state = NativeObjectState::default();
        for index in 0..count {
            state
                .open_pin(
                    NativeReadPin {
                        pin_id: index as u64 + 20,
                        bucket: manifest.bucket.clone(),
                        key: manifest.key.clone(),
                        generation: manifest.generation,
                        manifest_digest: digest.clone(),
                        expires_at_ms: if index >= count - 4 { 3000 } else { 10000 },
                    },
                    &catalog,
                    1000,
                )
                .unwrap();
        }
        for (now, expected) in [(2000, 0), (3000, 4)] {
            for mode in ["scan", "range", "forward"] {
                allocation_measurement::start();
                let started = Instant::now();
                for _ in 0..REPEATS {
                    let state = black_box(&state);
                    let due = match mode {
                        "scan" => state.pins
                            .values()
                            .filter(|pin| pin.expires_at_ms <= now)
                            .take(4)
                            .count(),
                        "range" => state.pin_deadlines
                            .get_min()
                            .filter(|&&(expiry, _)| expiry <= now)
                            .into_iter()
                            .flat_map(|_| state.pin_deadlines.range(..=(now, u64::MAX)))
                            .take(4)
                            .count(),
                        _ => state.expired_pins(now).take(4).count(),
                    };
                    assert_eq!(black_box(due), expected);
                }
                let elapsed = started.elapsed();
                let (allocations, _) = allocation_measurement::finish();
                eprintln!(
                    "NATIVE_PIN_DEADLINE_DISCOVERY pins={count} due={expected} mode={mode} repeats={REPEATS} elapsed_ns={} allocations={allocations}",
                    elapsed.as_nanos()
                );
            }
        }
    }
}

#[cfg(all(test, target_os = "linux", feature = "metadata-consensus"))]
#[test]
#[ignore = "native read pin manifest digest benchmark"]
fn measure_native_pin_digest_reuse() {
    use crate::cluster::meta_server::native_object_path_tests::allocation_measurement;
    use crate::native_object_state_tests::{chunk, many_extent_manifest, publication, start};
    use std::{hint::black_box, time::Instant};

    const SAMPLES: usize = 512;
    let stage = start(10, None, 4);
    let small = publication(&stage, &[chunk(&stage, 11, 0, 4, 0)]);
    for manifest in [small, many_extent_manifest()] {
        let object = manifest.object_id();
        let mut catalog = ChunkCatalog::default();
        let outcome = crate::chunk_catalog::ChunkOutcome::decide(None, manifest).unwrap();
        catalog.apply(&outcome).unwrap();
        let manifest = catalog.get(&object).unwrap();
        let expected = digest(manifest).unwrap();
        let cold = NativeObjectState::default();
        let mut retained = cold.clone();
        retained.open_pin(NativeReadPin {
            pin_id: 20,
            bucket: manifest.bucket.clone(),
            key: manifest.key.clone(),
            generation: manifest.generation,
            manifest_digest: expected.clone(),
            expires_at_ms: 10_000,
        }, &catalog, 1000).unwrap();
        let recovered = NativeObjectState::from_bytes(&retained.to_bytes().unwrap()).unwrap();
        for (mode, state) in [("cold", &cold), ("retained", &retained), ("recovered", &recovered)] {
            let mut timings = [0; SAMPLES];
            allocation_measurement::start();
            for time in &mut timings {
                let start = Instant::now();
                let got = black_box(state).pin_digest(object.clone(), black_box(manifest)).unwrap();
                *time = start.elapsed().as_nanos();
                assert_eq!(got, expected);
            }
            let (calls, requested) = allocation_measurement::finish();
            timings.sort_unstable();
            let percentile = |p: usize| timings[(SAMPLES * p).div_ceil(100) - 1];
            eprintln!(
                "NATIVE_PIN_DIGEST extents={} mode={mode} samples={SAMPLES} p50_ns={} p95_ns={} p99_ns={} calls={calls} requested={requested}",
                manifest.extents.len(), percentile(50), percentile(95), percentile(99),
            );
        }
    }
}

#[derive(Clone, PartialEq, Eq, Message)]
struct PartialPublicationReceipt {
    #[prost(uint64, tag = "1")]
    stage_id: u64,
    #[prost(uint64, tag = "2")]
    stage_revision: u64,
    #[prost(uint64, tag = "3")]
    position: u64,
    #[prost(uint64, tag = "4")]
    generation: u64,
    #[prost(bytes = "vec", tag = "5")]
    request_nonce: Vec<u8>,
}

type TenantStageCount = ([u8; 32], usize);

// Keep the common small index inline. Both representations remain ordered by tenant.

#[derive(Clone, Debug, PartialEq, Eq)]
enum TenantStageCounts {
    Inline([Option<TenantStageCount>; 2]),
    Indexed(OrdMap<[u8; 32], usize>),
}

impl Default for TenantStageCounts {
    fn default() -> Self {
        Self::Inline([None; 2])
    }
}

impl TenantStageCounts {
    fn is_empty(&self) -> bool {
        match self {
            Self::Inline(entries) => entries.iter().all(Option::is_none),
            Self::Indexed(entries) => entries.is_empty(),
        }
    }

    fn get(&self, tenant: &[u8; 32]) -> usize {
        match self {
            Self::Inline(entries) => entries
                .iter()
                .flatten()
                .find_map(|(owner, count)| (owner == tenant).then_some(*count))
                .unwrap_or_default(),
            Self::Indexed(entries) => entries.get(tenant).copied().unwrap_or_default(),
        }
    }

    fn increment(&mut self, tenant: [u8; 32]) {
        match self {
            Self::Inline(entries) => {
                if let Some((_, count)) = entries.iter_mut().flatten().find(|(owner, _)| *owner == tenant) {
                    *count += 1;
                } else if let Some(slot) = entries.iter_mut().find(|entry| entry.is_none()) {
                    *slot = Some((tenant, 1));
                    entries.sort_unstable();
                } else {
                    let mut indexed: OrdMap<[u8; 32], usize> = entries.iter().flatten().copied().collect();
                    indexed.insert(tenant, 1);
                    *self = Self::Indexed(indexed);
                }
            }
            Self::Indexed(entries) => *entries.entry(tenant).or_default() += 1,
        }
    }

    fn decrement(&mut self, tenant: &[u8; 32]) {
        match self {
            Self::Inline(entries) => {
                let slot = entries
                    .iter_mut()
                    .find(|entry| entry.as_ref().is_some_and(|(owner, _)| owner == tenant))
                    .expect("stage tenant is indexed");
                let (_, count) = slot.as_mut().unwrap();
                *count -= 1;
                if *count == 0 {
                    *slot = None;
                    entries.sort_unstable();
                }
            }
            Self::Indexed(entries) => {
                let count = entries.get(tenant).copied().expect("stage tenant is indexed");
                if count > 1 {
                    *entries.get_mut(tenant).unwrap() -= 1;
                } else {
                    entries.remove(tenant);
                    if entries.len() == 2 {
                        let mut inline = [None; 2];
                        for (slot, (&owner, &count)) in inline.iter_mut().zip(entries.iter()) {
                            *slot = Some((owner, count));
                        }
                        *self = Self::Inline(inline);
                    }
                }
            }
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NativeObjectState {
    stages: OrdMap<u64, Arc<Stage>>,
    retired_stages: OrdMap<u64, RetiredStage>,
    tenant_stage_counts: TenantStageCounts,
    published_retirements: OrdMap<u64, Arc<NativePublishedRetirement>>,
    ready_published_retirements: OrdSet<u64>,
    partial_publication_receipts: OrdMap<u64, PartialPublicationReceipt>,
    names: NativeObjectNames,
    owners: OrdMap<ObjectId, u64>,
    pins: OrdMap<u64, NativeReadPin>,
    pin_deadlines: OrdSet<(u64, u64)>,
    retained: OrdMap<VersionKey, Retained>,
    revision: u64,
    last_position: u64,
    body_bytes: usize,
}
#[derive(Clone, PartialEq, Eq, Message)]
struct StateImage {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(uint64, tag = "2")]
    revision: u64,
    #[prost(uint64, tag = "3")]
    last_position: u64,
    #[prost(message, repeated, tag = "4")]
    stages: Vec<StageImage>,
    #[prost(message, repeated, tag = "5")]
    pins: Vec<NativeReadPin>,
    #[prost(message, repeated, tag = "6")]
    retained: Vec<ChunkManifest>,
    #[prost(message, repeated, tag = "7")]
    retired_stages: Vec<RetiredStageImage>,
    #[prost(message, repeated, tag = "8")]
    published_retirements: Vec<NativePublishedRetirement>,
    #[prost(message, optional, tag = "9")]
    names: Option<NativeNamesImage>,
    #[prost(message, repeated, tag = "10")]
    partial_publication_receipts: Vec<PartialPublicationReceipt>,
}
#[derive(Clone, Eq, PartialEq, Message)]
pub struct NativePublishedRetirement {
    #[prost(string, tag = "1")]
    pub bucket: String,
    #[prost(string, tag = "2")]
    pub key: String,
    #[prost(uint64, tag = "3")]
    pub position: u64,
    #[prost(message, optional, tag = "4")]
    pub chunk: Option<NativeOwnedChunk>,
}

impl NativePublishedRetirement {
    fn object(&self) -> ObjectId {
        ObjectId::new(&self.bucket, &self.key)
    }

    fn validate(&self, last_position: u64) -> Result<u64, ObjectError> {
        let chunk = self.chunk.as_ref().ok_or_else(|| corrupt("published retirement lacks its allocation"))?;
        let mut extent = chunk.extent.clone().ok_or_else(|| corrupt("published retirement lacks its extent"))?;
        let mut binding = chunk.initialization.clone().ok_or_else(|| corrupt("published retirement lacks its binding"))?;
        if chunk.allocation_id == 0
            || chunk.allocation_id >= self.position
            || self.position > last_position
            || binding.writer_epoch >= self.position
            || (extent.volume_id, extent.chunk_id)
                != crate::object_manifest::chunk_identity_of_index(chunk.allocation_id)
            || extent.flags & CHUNK_FLAG_SEALED == 0
        {
            return Err(corrupt("invalid published retirement position or extent"));
        }
        extent.object_offset = 0;
        binding.extent_index = 0;
        let physical = binding.replicas.iter().any(|member| !member.storage_incarnation.is_empty());
        ChunkManifest {
            format_version: if physical {
                crate::initialized_log_manifest::CHUNK_MANIFEST_PHYSICAL_FORMAT
            } else {
                CHUNK_MANIFEST_INITIALIZED_FORMAT
            },
            bucket: self.bucket.clone(),
            key: self.key.clone(),
            generation: 1,
            length: extent.length,
            kind: CHUNK_KIND_LOG,
            extents: vec![extent],
            initialized_log: Some(crate::initialized_log_manifest::InitializedLogManifest {
                object_incarnation: vec![1; 16],
                chunks: vec![binding],
            }),
            ..Default::default()
        }.validate()?;
        Ok(chunk.allocation_id)
    }
}

impl NativeObjectState {
    pub(crate) fn has_tenant_stages(&self) -> bool {
        !self.tenant_stage_counts.is_empty()
    }

    pub(crate) fn requires_object_names(&self) -> bool {
        !self.names.is_empty()
    }

    pub(crate) fn requires_partial_publication_receipts(&self) -> bool {
        !self.partial_publication_receipts.is_empty()
    }

    pub(crate) fn partial_publication_receipt(
        &self, stage_id: u64, stage_revision: u64, request_nonce: &[u8],
    ) -> Option<(u64, u64)> {
        self.partial_publication_receipts
            .range((std::ops::Bound::Excluded(stage_revision), std::ops::Bound::Unbounded))
            .find(|(_, receipt)| {
                receipt.stage_id == stage_id && receipt.stage_revision == stage_revision
                    && receipt.request_nonce == request_nonce
            })
            .map(|(&position, receipt)| (receipt.generation, position))
    }

    pub(crate) fn requires_partial_replacement(&self) -> bool {
        !self.published_retirements.is_empty()
            || self.stages.values().any(|stage| stage.start.kind == STAGE_REPLACE_RANGE)
            || self.retired_stages.values().any(|stage| stage.stage.start.kind == STAGE_REPLACE_RANGE)
    }

    pub fn has_physical_bindings(&self) -> bool {
        let physical = |m: &ChunkManifest| {
            m.format_version == crate::initialized_log_manifest::CHUNK_MANIFEST_PHYSICAL_FORMAT
        };
        self.stages
            .values()
            .any(|s| physical(s.start.header.as_ref().unwrap()))
            || self
                .retired_stages
                .values()
                .any(|s| physical(s.stage.start.header.as_ref().unwrap()))
            || self.retained.values().any(|r| physical(&r.manifest))
    }
    pub fn image_size_bound(&self) -> usize {
        self.body_bytes + IMAGE_HEADER_ALLOWANCE
    }
    pub fn is_staged(&self, id: &ObjectId) -> bool {
        self.owners.contains_key(id)
    }
    pub fn staged_objects(&self) -> impl Iterator<Item = &ObjectId> {
        self.owners.keys()
    }

    pub(crate) fn expired_stages(&self, now: u64) -> impl Iterator<Item = (u64, u64, u64)> + '_ {
        self.stages.iter().filter_map(move |(&id, stage)| {
            let expiry = stage.start.expires_at_ms;
            (expiry <= now).then_some((id, stage.revision, expiry))
        })
    }

    pub(crate) fn expired_pins(&self, now: u64) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.pin_deadlines
            .get_min()
            .filter(|&&(expiry, _)| expiry <= now)
            .into_iter()
            .flat_map(move |_| self.pin_deadlines.iter())
            .take_while(move |&&(expiry, _)| expiry <= now)
            .map(|&(expiry, id)| (id, expiry))
    }

    pub(crate) fn empty_retired_stages(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.retired_stages.iter().filter_map(|(&id, retired)| {
            retired.stage.chunks.is_empty().then_some((id, retired.position))
        })
    }
    /// Snapshot-wide validation, performed off the append path. The command layer uses
    /// the global committed allocation position to admit fresh chunks without this scan.
    pub fn validate_snapshot(
        &self,
        catalog: &ChunkCatalog,
        position: u64,
    ) -> Result<(), ObjectError> {
        use std::collections::HashMap;
        type Seen<'a> = HashMap<(&'a str, u64, u64), (Option<(&'a str, &'a str)>, bool)>;
        fn visit<'a>(
            manifest: &'a ChunkManifest,
            position: u64,
            seen: &mut Seen<'a>,
        ) -> Result<(), ObjectError> {
            manifest.validate()?;
            let native = manifest.initialized_log.as_ref();
            for (index, extent) in manifest.extents.iter().enumerate() {
                if let Some(initialized) = native {
                    let allocated = extent
                        .volume_id
                        .checked_shl(32)
                        .and_then(|v| v.checked_add(extent.chunk_id))
                        .ok_or_else(|| corrupt("native chunk identity overflow"))?;
                    if allocated == 0
                        || allocated > position
                        || initialized.chunks[index].writer_epoch > position
                    {
                        return Err(corrupt(
                            "native chunk allocation or qualified epoch is from the future",
                        ));
                    }
                }
                let key = (extent.group.as_str(), extent.volume_id, extent.chunk_id);
                let owner = (manifest.bucket.as_str(), manifest.key.as_str());
                match seen.get_mut(&key) {
                    None => {
                        seen.insert(key, (Some(owner), native.is_some()));
                    }
                    Some((prior, was_native)) => {
                        if *prior != Some(owner) {
                            if *was_native || native.is_some() {
                                return Err(corrupt(
                                    "native chunk storage is shared across objects",
                                ));
                            }
                            *prior = None;
                        }
                        *was_native |= native.is_some();
                    }
                }
            }
            Ok(())
        }
        if self.last_position > position {
            return Err(corrupt(
                "native state position exceeds the metadata commit position",
            ));
        }
        if self.names.anchors().any(|id| {
            !catalog.get(id).is_some_and(|manifest| !manifest.deleted && manifest.initialized_log.is_some())
        }) {
            return Err(corrupt("native name anchors missing or uninitialized storage"));
        }
        let mut seen = Seen::new();
        for (_, manifest) in catalog.iter() {
            visit(manifest, position, &mut seen)?;
        }
        for record in self.published_retirements.values() {
            record.validate(position)?;
            let extent = record.chunk.as_ref().unwrap().extent.as_ref().unwrap();
            if seen.contains_key(&(extent.group.as_str(), extent.volume_id, extent.chunk_id)) {
                return Err(corrupt("published retirement overlaps live storage"));
            }
        }
        for retained in self.retained.values() {
            visit(&retained.manifest, position, &mut seen)?;
        }
        for stage in self
            .stages
            .values()
            .map(|s| s.as_ref())
            .chain(self.retired_stages.values().map(|s| s.stage.as_ref()))
        {
            if let Some(base) = &stage.base {
                visit(base, position, &mut seen)?;
            }
            for chunk in &stage.chunks {
                let extent = chunk.extent.as_ref().unwrap();
                let key = (extent.group.as_str(), extent.volume_id, extent.chunk_id);
                if seen
                    .insert(
                        key,
                        (
                            Some((
                                stage.start.header()?.bucket.as_str(),
                                stage.start.header()?.key.as_str(),
                            )),
                            true,
                        ),
                    )
                    .is_some()
                {
                    return Err(corrupt(
                        "native staged or retired storage overlaps a published generation",
                    ));
                }
            }
        }
        Ok(())
    }
    pub fn is_default(&self) -> bool {
        self.last_position == 0
    }
    pub fn revision(&self) -> u64 {
        self.revision
    }
    pub fn last_position(&self) -> u64 {
        self.last_position
    }
    pub(crate) fn stage_for_object(&self, id: &ObjectId) -> Option<&NativeStageStart> {
        self.owners.get(id).and_then(|id| self.stage_start(*id))
    }
    pub fn stage_start(&self, id: u64) -> Option<&NativeStageStart> {
        self.stages.get(&id).map(|stage| stage.start.as_ref())
    }
    pub(crate) fn next_extent_index(&self, id: u64) -> Option<u32> {
        self.stages.get(&id).map(|s| (s.base_count() + s.chunks.len()) as u32)
    }
    pub fn stage_revision(&self, id: u64) -> Option<u64> {
        self.stages.get(&id).map(|s| s.revision)
    }
    pub fn pin(&self, id: u64) -> Option<&NativeReadPin> {
        self.pins.get(&id)
    }
    pub fn owned_chunks(&self, id: u64) -> impl Iterator<Item = &NativeOwnedChunk> {
        self.stages
            .get(&id)
            .into_iter()
            .flat_map(|s| s.chunks.iter())
            .map(|c| c.as_ref())
    }
    pub fn retired_chunks(&self) -> impl Iterator<Item = (u64, &NativeOwnedChunk)> {
        self.retired_stages
            .iter()
            .flat_map(|(id, s)| s.stage.chunks.iter().map(move |c| (*id, c.as_ref())))
    }

    pub(crate) fn retired_allocation(
        &self,
        stage_id: u64,
        retirement_position: u64,
        allocation_id: u64,
    ) -> Option<&NativeOwnedChunk> {
        let retired = self.retired_stages
            .get(&stage_id)
            .filter(|retired| retired.position == retirement_position)?;
        let chunks = &retired.stage.chunks;
        // Stage extension and snapshot restore both enforce increasing allocation positions.
        let index = chunks.binary_search_by_key(&allocation_id, |chunk| chunk.allocation_id).ok()?;
        chunks.get(index).map(Arc::as_ref)
    }
    pub fn retired_stage_count(&self) -> usize {
        self.retired_stages.len()
    }

    pub(crate) fn next_retired_allocation(
        &self,
        stage_id: u64,
        allocation_id: u64,
    ) -> Option<(u64, u64, Option<&NativeOwnedChunk>)> {
        if let Some(retired) = self.retired_stages.get(&stage_id) {
            let chunks = &retired.stage.chunks;
            let next = match chunks.binary_search_by_key(&allocation_id, |chunk| chunk.allocation_id) {
                Ok(index) => index + 1,
                Err(index) => index,
            };
            if let Some(chunk) = chunks.get(next) {
                return Some((stage_id, retired.position, Some(chunk.as_ref())));
            }
        }
        use std::ops::Bound::{Excluded, Unbounded};
        let (id, retired) = self.retired_stages.range((Excluded(stage_id), Unbounded)).next()?;
        Some((*id, retired.position, retired.stage.chunks.front().map(Arc::as_ref)))
    }
    pub fn stage_count(&self) -> usize {
        self.stages.len()
    }
    pub fn pin_count(&self) -> usize {
        self.pins.len()
    }
    pub fn retained_count(&self) -> usize {
        self.retained.len()
    }
    fn next_revision(&self, position: u64) -> Result<u64, ObjectError> {
        if position <= self.last_position {
            return Err(refused("native metadata position is consumed"));
        }
        self.revision
            .checked_add(1)
            .ok_or_else(|| refused("native metadata revision exhausted"))
    }
    fn budget(&self, remove: usize, add: usize) -> Result<usize, ObjectError> {
        let size = self
            .body_bytes
            .checked_sub(remove)
            .and_then(|n| n.checked_add(add))
            .ok_or_else(|| corrupt("native metadata size accounting overflow"))?;
        if size > MAX_IMAGE - IMAGE_HEADER_ALLOWANCE {
            return Err(refused("native metadata image is full"));
        }
        Ok(size)
    }
    pub(crate) fn resolve_registered_name(&self, name: &ObjectId) -> Option<(NameBinding, &ObjectId)> {
        self.names.resolve(name)
    }

    pub(crate) fn resolve_object_name(&self, name: ObjectId) -> Result<ObjectId, ObjectError> {
        if let Some((_, anchor)) = self.names.resolve(&name) {
            return Ok(anchor.clone());
        }
        if self.names.reserves(&name) {
            return Err(refused("native object name was unlinked"));
        }
        Ok(name)
    }

    pub(crate) fn is_unlinked_object_name(&self, name: &ObjectId) -> bool {
        self.names.reserves(name) && self.names.resolve(name).is_none()
    }

    pub(crate) fn is_retired_object_anchor(&self, name: &ObjectId) -> bool {
        self.names.is_retired_anchor(name)
    }

    pub(crate) fn register_object_name(
        &mut self,
        anchor: ObjectId,
        catalog: &ChunkCatalog,
        position: u64,
    ) -> Result<NameBinding, ObjectError> {
        if !catalog.get(&anchor).is_some_and(|manifest| !manifest.deleted && manifest.initialized_log.is_some()) {
            return Err(refused("native name requires a live initialized object"));
        }
        self.update_names(position, |names| names.register(anchor, position))
    }

    pub(crate) fn link_object_name(
        &mut self,
        source: &ObjectId,
        expected: NameBinding,
        destination: ObjectId,
        position: u64,
    ) -> Result<NameBinding, ObjectError> {
        self.update_names(position, |names| names.link(source, expected, destination, position))
    }

    pub(crate) fn unlink_object_name(
        &mut self,
        name: &ObjectId,
        expected: NameBinding,
        position: u64,
        now_ms: u64,
        catalog: &ChunkCatalog,
    ) -> Result<Option<ObjectId>, ObjectError> {
        let revision = self.next_revision(position)?;
        let mut names = self.names.clone();
        let (_, canonical) = names.resolve(name)
            .ok_or_else(|| refused("native name is missing"))?;
        let canonical = canonical.clone();
        let final_name = names.unlink(name, expected)?;
        let (additions, added) = if final_name {
            if self.is_staged(&canonical) {
                return Err(refused("native object has an active stage"));
            }
            let manifest = catalog.get(&canonical)
                .ok_or_else(|| corrupt("native object anchor has no manifest"))?;
            if manifest.locked_at(now_ms, false) {
                return Err(refused("native object is locked against removal"));
            }
            if manifest.extents.iter().any(|extent| extent.flags & CHUNK_FLAG_SEALED == 0) {
                return Err(refused("final native unlink requires sealed extents"));
            }
            if !self.has_retained_generations(&canonical) {
                names.forget_retired_anchor(&canonical);
            }
            self.prepare_published_retirements(manifest, 0..manifest.extents.len(), position)?
        } else {
            (Vec::new(), 0)
        };
        self.body_bytes = self.budget(self.names.encoded_bound(), names.encoded_bound() + added)?;
        self.install_published_retirements(&canonical, additions);
        self.names = names;
        self.revision = revision;
        self.last_position = position;
        Ok(final_name.then_some(canonical))
    }

    fn update_names<T>(
        &mut self,
        position: u64,
        change: impl FnOnce(&mut NativeObjectNames) -> Result<T, ObjectError>,
    ) -> Result<T, ObjectError> {
        let revision = self.next_revision(position)?;
        let mut names = self.names.clone();
        let result = change(&mut names)?;
        let size = self.budget(self.names.encoded_bound(), names.encoded_bound())?;
        self.names = names;
        self.body_bytes = size;
        self.revision = revision;
        self.last_position = position;
        Ok(result)
    }

    fn expected(
        start: &NativeStageStart,
        object: &ObjectId,
        catalog: &ChunkCatalog,
    ) -> Result<Option<Arc<ChunkManifest>>, ObjectError> {
        let current = catalog.get(object);
        match current {
            None if start.expected_generation == 0 && start.expected_manifest_digest.is_empty() => {
                Ok(None)
            }
            Some(m)
                if m.generation == start.expected_generation
                    && m.validated_digest()?.as_slice() == start.expected_manifest_digest =>
            {
                Ok(Some(m.clone()))
            }
            _ => Err(refused("native stage expected a different object version")),
        }
    }
    pub fn begin(
        &mut self,
        start: NativeStageStart,
        catalog: &ChunkCatalog,
        now: u64,
    ) -> Result<bool, ObjectError> {
        self.begin_with_quota(start, catalog, now, None)
    }

    pub(crate) fn begin_with_quota(
        &mut self,
        start: NativeStageStart,
        catalog: &ChunkCatalog,
        now: u64,
        quota: Option<&crate::native_object_outcome::NativeStageQuota>,
    ) -> Result<bool, ObjectError> {
        let tenant = quota.map(|quota| quota.tenant()).transpose()?;
        start.validate()?;
        if let Some(stage) = self.stages.get(&start.stage_id) {
            return if stage.start.as_ref() == &start && stage.tenant == tenant {
                Ok(false)
            } else {
                Err(refused("native stage identity is already owned"))
            };
        }
        if now < start.created_ms || now >= start.expires_at_ms {
            return Err(refused("native stage is outside its lease"));
        }
        let id = start.header()?.object_id();
        if self.owners.contains_key(&id)
            || self.stages.len() + self.retired_stages.len() >= MAX_NATIVE_STAGES
        {
            return Err(refused("native object already staged or stage table full"));
        }
        let current = Self::expected(&start, &id, catalog)?;
        if start.kind == STAGE_REPLACE
            && current
                .as_ref()
                .and_then(|m| m.initialized_log.as_ref())
                .is_some_and(|m| {
                    m.object_incarnation
                        == start
                            .header
                            .as_ref()
                            .unwrap()
                            .initialized_log
                            .as_ref()
                            .unwrap()
                            .object_incarnation
                })
        {
            return Err(refused("replacement must have a fresh object incarnation"));
        }
        let base = if start.kind != STAGE_REPLACE {
            current
        } else {
            None
        };
        if let (Some(tenant), Some(quota)) = (tenant, quota) {
            if self.tenant_stage_counts.get(&tenant) >= quota.max_stages as usize {
                return Err(refused("native tenant durable staging limit reached"));
            }
        }
        let mut stage = Stage::from_validated(start, base)?;
        stage.tenant = tenant;
        let position = stage.start.stage_id;
        let revision = self.next_revision(position)?;
        let size = self.budget(0, stage.cost())?;
        self.add_tenant_stage(tenant);
        self.stages.insert(position, Arc::new(stage));
        self.owners.insert(id, position);
        self.last_position = position;
        self.revision = revision;
        self.body_bytes = size;
        Ok(true)
    }
    // Counts both live and retired stages. Moving a stage to retirement preserves its count.
    fn add_tenant_stage(&mut self, tenant: Option<[u8; 32]>) {
        if let Some(tenant) = tenant {
            self.tenant_stage_counts.increment(tenant);
        }
    }

    fn remove_tenant_stage(&mut self, tenant: Option<[u8; 32]>) {
        if let Some(tenant) = tenant {
            self.tenant_stage_counts.decrement(&tenant);
        }
    }
    fn live_stage(
        &self,
        id: u64,
        expected_revision: u64,
        holder: &str,
        now: u64,
    ) -> Result<&Arc<Stage>, ObjectError> {
        let stage = self
            .stages
            .get(&id)
            .ok_or_else(|| refused("native stage is missing; outcome is unconfirmed"))?;
        if stage.start.holder != holder {
            return Err(refused("native stage holder changed"));
        }
        if stage.revision != expected_revision {
            return Err(ObjectError::PreconditionFailed(format!(
                "native stage revision changed from {expected_revision} to {}", stage.revision
            )));
        }
        if now < stage.start.created_ms || now >= stage.start.expires_at_ms {
            return Err(ObjectError::PreconditionFailed(format!(
                "native stage time {now} is outside [{}, {})",
                stage.start.created_ms, stage.start.expires_at_ms,
            )));
        }
        Ok(stage)
    }
    pub fn extend(
        &mut self,
        id: u64,
        expected_revision: u64,
        holder: &str,
        now: u64,
        chunk: NativeOwnedChunk,
    ) -> Result<(), ObjectError> {
        let old = self.live_stage(id, expected_revision, holder, now)?;
        let position = chunk.allocation_id;
        let revision = self.next_revision(position)?;
        let stage = (**old).clone().extend(chunk)?;
        // The persistent vector and nonce set share old prefixes. Admission accounts only
        // for this new record, without scanning or serializing a growing stage.
        let add = bytes_cost(stage.chunks.back().unwrap().as_ref());
        let size = self.budget(0, add)?;
        self.stages.insert(id, Arc::new(stage));
        self.last_position = position;
        self.revision = revision;
        self.body_bytes = size;
        Ok(())
    }
    /// Release the object mutation slot but retain every owned chunk for durable cleanup.
    pub fn abort(
        &mut self,
        id: u64,
        expected_revision: u64,
        holder: &str,
        now: u64,
        position: u64,
    ) -> Result<(), ObjectError> {
        self.live_stage(id, expected_revision, holder, now)?;
        self.retire_stage(id, now, position)
    }
    pub fn expire_stage(
        &mut self,
        id: u64,
        expected_revision: u64,
        expected_expiry: u64,
        now: u64,
        position: u64,
    ) -> Result<(), ObjectError> {
        let stage = self
            .stages
            .get(&id)
            .ok_or_else(|| refused("native stage is missing"))?;
        if stage.revision != expected_revision
            || stage.start.expires_at_ms != expected_expiry
            || now < expected_expiry
        {
            return Err(refused("native stage expiry changed or has not elapsed"));
        }
        self.retire_stage(id, now, position)
    }
    fn retire_stage(&mut self, id: u64, now: u64, position: u64) -> Result<(), ObjectError> {
        let stage = self
            .stages
            .get(&id)
            .ok_or_else(|| refused("native stage is missing"))?
            .clone();
        let object = stage.start.header()?.object_id();
        let revision = self.next_revision(position)?;
        let size = self.budget(0, 64)?;
        self.retired_stages.insert(
            id,
            RetiredStage {
                stage,
                retired_at_ms: now,
                position,
            },
        );
        self.stages.remove(&id);
        self.owners.remove(&object);
        self.last_position = position;
        self.revision = revision;
        self.body_bytes = size;
        Ok(())
    }
    /// The command layer must first verify durable retirement on every storage member,
    /// including a persistent fence against delayed initialization or append requests.
    pub fn forget_retired_stage(
        &mut self,
        id: u64,
        expected_retirement: u64,
        position: u64,
    ) -> Result<(), ObjectError> {
        let retired = self
            .retired_stages
            .get(&id)
            .ok_or_else(|| refused("native retirement is missing"))?;
        if retired.position != expected_retirement {
            return Err(refused("native retirement position changed"));
        }
        let size = self.budget(retired.stage.cost() + 64, 0)?;
        let revision = self.next_revision(position)?;
        let tenant = retired.stage.tenant;
        self.retired_stages.remove(&id);
        self.remove_tenant_stage(tenant);
        self.last_position = position;
        self.revision = revision;
        self.body_bytes = size;
        Ok(())
    }

    pub(crate) fn forget_empty_retired_stage(
        &mut self,
        id: u64,
        expected_retirement: u64,
        position: u64,
    ) -> Result<(), ObjectError> {
        if !self
            .retired_stages
            .get(&id)
            .is_some_and(|retired| retired.stage.chunks.is_empty())
        {
            return Err(refused("native retirement requires storage confirmation"));
        }
        self.forget_retired_stage(id, expected_retirement, position)
    }

    /// Apply a completion admitted by the storage verifier for the full retired stage.
    pub(crate) fn complete_retired_stage(
        &mut self,
        id: u64,
        expected_retirement: u64,
        allocation_count: u32,
        position: u64,
    ) -> Result<(), ObjectError> {
        if allocation_count == 0
            || !self.retired_stages.get(&id).is_some_and(|retired| {
                retired.position == expected_retirement
                    && retired.stage.chunks.len() == allocation_count as usize
            })
        {
            return Err(refused("native retirement completion does not match the full stage"));
        }
        self.forget_retired_stage(id, expected_retirement, position)
    }
    pub fn publish(
        &mut self,
        id: u64,
        expected_revision: u64,
        holder: &str,
        now: u64,
        position: u64,
        after: ChunkManifest,
        catalog: &mut ChunkCatalog,
    ) -> Result<(), ObjectError> {
        if let Some(publication) = self.prepare_publish(
            id, expected_revision, holder, now, position, after, catalog, None, false, false,
        )? {
            catalog.install_publication(publication);
        }
        Ok(())
    }

    pub(crate) fn prepare_publish(
        &mut self,
        id: u64,
        expected_revision: u64,
        holder: &str,
        now: u64,
        position: u64,
        after: ChunkManifest,
        catalog: &ChunkCatalog,
        admission: Option<usize>,
        retire_full_replacement: bool,
        retain_partial_receipt: bool,
    ) -> Result<Option<PreparedChunkPublication>, ObjectError> {
        let stage = self.live_stage(id, expected_revision, holder, now)?;
        stage.check_publication(&after)?;
        let object = stage.start.header()?.object_id();
        let before = Self::expected(&stage.start, &object, catalog)?;
        let cost = stage.cost();
        let revision = self.next_revision(position)?;
        let retirement = if let Some(range) = &stage.replacement {
            Some((stage.base.as_ref().unwrap().as_ref(), range.clone()))
        } else if retire_full_replacement && stage.start.kind == STAGE_REPLACE {
            before.as_deref().filter(|manifest| {
                manifest.initialized_log.is_some()
                    && manifest.extents.iter().all(|extent| extent.flags & CHUNK_FLAG_SEALED != 0)
            }).map(|manifest| (manifest, 0..manifest.extents.len()))
        } else {
            None
        };
        let (additions, added) = retirement.map_or_else(
            || Ok((Vec::new(), 0)),
            |(base, range)| self.prepare_published_retirements(base, range, position),
        )?;
        let size = self.budget(cost, added)?;
        let publication = catalog.prepare_validated_publication(&object, before.as_deref(), after, admission)?;
        let tenant = stage.tenant;
        if retain_partial_receipt && stage.replacement.is_some() {
            let receipt = PartialPublicationReceipt {
                stage_id: id,
                stage_revision: expected_revision,
                position,
                generation: stage.start.header()?.generation,
                request_nonce: stage.start.request_nonce.clone(),
            };
            if self.partial_publication_receipts.len() == MAX_PARTIAL_PUBLICATION_RECEIPTS {
                let oldest = *self.partial_publication_receipts.keys().next().unwrap();
                self.partial_publication_receipts.remove(&oldest);
            }
            self.partial_publication_receipts.insert(position, receipt);
        }
        self.install_published_retirements(&object, additions);
        self.stages.remove(&id);
        self.remove_tenant_stage(tenant);
        self.owners.remove(&object);
        self.last_position = position;
        self.revision = revision;
        self.body_bytes = size;
        Ok(publication)
    }

    fn prepare_published_retirements(
        &self,
        base: &ChunkManifest,
        range: std::ops::Range<usize>,
        position: u64,
    ) -> Result<(Vec<(u64, Arc<NativePublishedRetirement>)>, usize), ObjectError> {
        let bindings = &base.initialized_log.as_ref()
            .ok_or_else(|| corrupt("published retirement requires an initialized manifest"))?.chunks;
        let mut additions = Vec::with_capacity(range.len());
        let mut added = 0;
        for index in range {
            let extent = &base.extents[index];
            let allocation = extent.volume_id.checked_mul(1 << 32)
                .and_then(|volume| volume.checked_add(extent.chunk_id))
                .ok_or_else(|| corrupt("published retirement identity overflow"))?;
            if allocation == 0 || allocation >= position || self.published_retirements.contains_key(&allocation) {
                return Err(corrupt("published retirement identity is unavailable"));
            }
            let record = NativePublishedRetirement {
                bucket: base.bucket.clone(),
                key: base.key.clone(),
                position,
                chunk: Some(NativeOwnedChunk {
                    allocation_id: allocation,
                    extent: Some(extent.clone()),
                    initialization: Some(bindings[index].clone()),
                }),
            };
            added += bytes_cost(&record);
            additions.push((allocation, Arc::new(record)));
        }
        Ok((additions, added))
    }

    fn install_published_retirements(
        &mut self,
        object: &ObjectId,
        additions: Vec<(u64, Arc<NativePublishedRetirement>)>,
    ) {
        let pinned = (additions.len() > 1).then(|| {
            self.retained.range((object.clone(), 0)..=(object.clone(), u64::MAX))
                .flat_map(|(_, retained)| &retained.manifest.extents)
                .map(|extent| (extent.volume_id, extent.chunk_id))
                .collect::<std::collections::HashSet<_>>()
        });
        for (allocation, record) in additions {
            let extent = record.chunk.as_ref().unwrap().extent.as_ref().unwrap();
            // The allocation position is unique cluster-wide, regardless of placement group.
            let blocked = match &pinned {
                Some(pinned) => pinned.contains(&(extent.volume_id, extent.chunk_id)),
                None => self.retained_names_retirement(&record),
            };
            if !blocked {
                self.ready_published_retirements.insert(allocation);
            }
            self.published_retirements.insert(allocation, record);
        }
    }
    fn manifest_names_retirement(manifest: &ChunkManifest, extent: &ChunkExtent) -> bool {
        manifest.extents.iter().any(|current| {
            current.volume_id == extent.volume_id
                && current.chunk_id == extent.chunk_id
                && current.group == extent.group
        })
    }

    fn retained_names_retirement(&self, record: &NativePublishedRetirement) -> bool {
        let extent = record.chunk.as_ref().unwrap().extent.as_ref().unwrap();
        let object = record.object();
        self.retained.range((object.clone(), 0)..=(object, u64::MAX))
            .any(|(_, retained)| Self::manifest_names_retirement(&retained.manifest, extent))
    }

    fn has_retained_generations(&self, object: &ObjectId) -> bool {
        self.retained.range((object.clone(), 0)..=(object.clone(), u64::MAX)).next().is_some()
    }

    /// Return a replaced allocation only after all retained views have released it.
    pub fn eligible_published_retirement(
        &self,
        allocation: u64,
        catalog: &ChunkCatalog,
    ) -> Option<&NativePublishedRetirement> {
        if !self.ready_published_retirements.contains(&allocation) {
            return None;
        }
        let record = self.published_retirements.get(&allocation)?;
        let extent = record.chunk.as_ref()?.extent.as_ref()?;
        if catalog.get(&record.object()).is_some_and(|manifest| Self::manifest_names_retirement(manifest, extent))
            || self.retained_names_retirement(record)
        {
            return None;
        }
        Some(record.as_ref())
    }

    pub(crate) fn next_published_retirement(
        &self,
        after: u64,
        inclusive: bool,
        catalog: &ChunkCatalog,
    ) -> Option<(u64, u64, Option<&NativeOwnedChunk>)> {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let bound = if inclusive { Included(after) } else { Excluded(after) };
        self.ready_published_retirements.range((bound, Unbounded))
            .find_map(|&allocation| {
                let record = self.eligible_published_retirement(allocation, catalog)?;
                Some((allocation, record.position, record.chunk.as_ref()))
            })
    }

    pub(crate) fn has_published_retirement(&self, id: u64) -> bool {
        self.published_retirements.contains_key(&id)
    }

    pub(crate) fn complete_published_retirement(
        &mut self,
        allocation: u64,
        expected_position: u64,
        catalog: &ChunkCatalog,
        position: u64,
    ) -> Result<(), ObjectError> {
        let entry = self.eligible_published_retirement(allocation, catalog)
            .filter(|entry| entry.position == expected_position)
            .ok_or_else(|| refused("published retirement changed or remains referenced"))?;
        let size = self.budget(bytes_cost(entry), 0)?;
        let revision = self.next_revision(position)?;
        self.published_retirements.remove(&allocation);
        self.ready_published_retirements.remove(&allocation);
        self.last_position = position;
        self.revision = revision;
        self.body_bytes = size;
        Ok(())
    }

    pub(crate) fn pin_digest(
        &self,
        object: ObjectId,
        manifest: &Arc<ChunkManifest>,
    ) -> Result<Vec<u8>, ObjectError> {
        if let Some(retained) = self.retained.get(&(object, manifest.generation)) {
            retained.check_manifest(manifest)?;
            return Ok(retained.manifest_digest.clone());
        }
        digest(manifest)
    }

    pub fn open_pin(
        &mut self,
        pin: NativeReadPin,
        catalog: &ChunkCatalog,
        now: u64,
    ) -> Result<(), ObjectError> {
        pin.validate()?;
        if self.pins.len() >= MAX_NATIVE_READ_PINS || !future_deadline(now, pin.expires_at_ms) {
            return Err(refused("native read pin deadline or capacity"));
        }
        let revision = self.next_revision(pin.pin_id)?;
        let key = pin.version_key();
        let manifest = catalog
            .get(&key.0)
            .filter(|m| !m.deleted && m.initialized_log.is_some() && m.generation == pin.generation)
            .ok_or_else(|| refused("native read pin does not name the current generation"))?;
        let mut retained = if let Some(retained) = self.retained.get(&key) {
            retained.check_manifest(manifest)?;
            if retained.manifest_digest != pin.manifest_digest {
                return Err(refused("native read pin digest changed"));
            }
            retained.clone()
        } else {
            if digest(manifest)? != pin.manifest_digest {
                return Err(refused("native read pin digest changed"));
            }
            Retained {
                manifest: manifest.clone(),
                manifest_digest: pin.manifest_digest.clone(),
                readers: 0,
            }
        };
        let add = bytes_cost(&pin)
            + if retained.readers == 0 {
                bytes_cost(manifest.as_ref())
            } else {
                0
            };
        let size = self.budget(0, add)?;
        retained.readers += 1;
        self.retained.insert(key, retained);
        self.last_position = pin.pin_id;
        self.pin_deadlines.insert((pin.expires_at_ms, pin.pin_id));
        self.pins.insert(pin.pin_id, pin);
        self.revision = revision;
        self.body_bytes = size;
        Ok(())
    }
    pub fn pinned_manifest(
        &self,
        pin_id: u64,
        now: u64,
    ) -> Result<Arc<ChunkManifest>, ObjectError> {
        let pin = self
            .pins
            .get(&pin_id)
            .filter(|p| now != 0 && now < p.expires_at_ms)
            .ok_or_else(|| refused("native read pin is missing or expired"))?;
        Ok(self
            .retained
            .get(&pin.version_key())
            .ok_or_else(|| corrupt("native read pin lost its retained manifest"))?
            .manifest
            .clone())
    }
    pub fn physical_read_binding(
        &self,
        pin_id: u64,
        extent_index: usize,
        now: u64,
    ) -> Result<crate::initialized_log_manifest::PhysicalMemberBinding, ObjectError> {
        let manifest = self.pinned_manifest(pin_id, now)?;
        manifest
            .initialized_log
            .as_ref()
            .ok_or_else(|| corrupt("pin lacks initialized members"))?
            .physical_binding(&manifest, extent_index)
    }
    pub fn renew_pin(
        &mut self,
        id: u64,
        expected_expiry: u64,
        expires: u64,
        now: u64,
        position: u64,
    ) -> Result<(), ObjectError> {
        let pin = self
            .pins
            .get(&id)
            .ok_or_else(|| refused("native read pin is missing"))?;
        if pin.expires_at_ms != expected_expiry
            || now == 0
            || now >= expected_expiry
            || expires <= expected_expiry
            || !future_deadline(now, expires)
        {
            return Err(refused("native read pin renewal lost its deadline"));
        }
        let mut next = pin.clone();
        next.expires_at_ms = expires;
        let size = self.budget(bytes_cost(pin), bytes_cost(&next))?;
        let revision = self.next_revision(position)?;
        self.pin_deadlines.remove(&(expected_expiry, id));
        self.pin_deadlines.insert((expires, id));
        self.pins.insert(id, next);
        self.last_position = position;
        self.revision = revision;
        self.body_bytes = size;
        Ok(())
    }
    pub fn expire_pin(
        &mut self,
        id: u64,
        expected_expiry: u64,
        now: u64,
        position: u64,
    ) -> Result<(), ObjectError> {
        if now < expected_expiry {
            return Err(refused("native read pin has not expired"));
        }
        self.close_pin(id, expected_expiry, position)
    }
    pub fn close_pin(
        &mut self,
        id: u64,
        expected_expiry: u64,
        position: u64,
    ) -> Result<(), ObjectError> {
        let pin = self
            .pins
            .get(&id)
            .ok_or_else(|| refused("native read pin is missing"))?;
        if pin.expires_at_ms != expected_expiry {
            return Err(refused("native read pin deadline changed"));
        }
        let key = pin.version_key();
        let mut retained = self
            .retained
            .get(&key)
            .cloned()
            .ok_or_else(|| corrupt("native pin retention is missing"))?;
        let remove = bytes_cost(pin)
            + if retained.readers == 1 {
                bytes_cost(retained.manifest.as_ref())
            } else {
                0
            };
        let mut size = self.budget(remove, 0)?;
        let revision = self.next_revision(position)?;
        retained.readers = retained
            .readers
            .checked_sub(1)
            .ok_or_else(|| corrupt("native pin retention count underflow"))?;
        if retained.readers == 0 {
            self.retained.remove(&key);
            if self.names.is_retired_anchor(&key.0) && !self.has_retained_generations(&key.0) {
                size -= self.names.forget_retired_anchor(&key.0);
            }
            if !self.published_retirements.is_empty() {
                for extent in &retained.manifest.extents {
                    let allocation = (extent.volume_id << 32) | extent.chunk_id;
                    if let Some(record) = self.published_retirements.get(&allocation) {
                        if !self.retained_names_retirement(record) {
                            self.ready_published_retirements.insert(allocation);
                        }
                    }
                }
            }
        } else {
            self.retained.insert(key, retained);
        }
        self.pin_deadlines.remove(&(expected_expiry, id));
        self.pins.remove(&id);
        self.last_position = position;
        self.revision = revision;
        self.body_bytes = size;
        Ok(())
    }
    pub fn to_bytes(&self) -> Result<Vec<u8>, ObjectError> {
        let image = StateImage {
            version: if self.has_tenant_stages() {
                6
            } else if self.requires_partial_publication_receipts() {
                5
            } else if self.requires_object_names() {
                4
            } else if self.requires_partial_replacement() {
                3
            } else if self.has_physical_bindings() { 2 } else { 1 },
            revision: self.revision,
            last_position: self.last_position,
            stages: self.stages.values().map(|s| s.image()).collect(),
            pins: self.pins.values().cloned().collect(),
            retained: self
                .retained
                .values()
                .map(|r| (*r.manifest).clone())
                .collect(),
            retired_stages: self
                .retired_stages
                .values()
                .map(|s| RetiredStageImage {
                    stage: Some(s.stage.image()),
                    retired_at_ms: s.retired_at_ms,
                    position: s.position,
                })
                .collect(),
            published_retirements: self.published_retirements.values()
                .map(|record| (**record).clone()).collect(),
            names: (!self.names.is_empty()).then(|| self.names.image()),
            partial_publication_receipts: self.partial_publication_receipts.values().cloned().collect(),
        };
        frame(b"MONS", &image, MAX_IMAGE)
    }
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ObjectError> {
        let image: StateImage = unframe(b"MONS", bytes, MAX_IMAGE)?;
        let image_version = image.version;
        if !matches!(image.version, 1 | 2 | 3 | 4 | 5 | 6)
            || image
                .stages
                .len()
                .saturating_add(image.retired_stages.len())
                > MAX_NATIVE_STAGES
            || (image.version < 5 && (image.version == 4) != image.names.is_some())
            || (image.version < 6 && (image.version == 5) == image.partial_publication_receipts.is_empty())
            || image.partial_publication_receipts.len() > MAX_PARTIAL_PUBLICATION_RECEIPTS
            || image.pins.len() > MAX_NATIVE_READ_PINS
            || image.retained.len() > MAX_NATIVE_READ_PINS
            || (image.last_position == 0) != (image.revision == 0)
            || image.revision > image.last_position
            || frame(b"MONS", &image, MAX_IMAGE)? != bytes
        {
            return Err(corrupt("invalid or noncanonical native state image"));
        }
        let mut state = Self {
            revision: image.revision,
            last_position: image.last_position,
            ..Self::default()
        };
        let mut identities = OrdSet::new();
        let mut previous = 0;
        for record in image.stages {
            let stage = Stage::restore(record)?;
            let id = stage.start.stage_id;
            if id <= previous
                || stage.revision > state.last_position
                || state
                    .owners
                    .contains_key(&stage.start.header()?.object_id())
            {
                return Err(corrupt(
                    "native stages repeat or exceed their committed position",
                ));
            }
            if identities.contains(&id) {
                return Err(corrupt("native metadata identities overlap"));
            }
            identities.insert(id);
            for chunk in &stage.chunks {
                if identities.contains(&chunk.allocation_id) {
                    return Err(corrupt("native chunk allocations overlap"));
                }
                identities.insert(chunk.allocation_id);
            }
            previous = id;
            state.body_bytes = state.budget(0, stage.cost())?;
            state.owners.insert(stage.start.header()?.object_id(), id);
            state.add_tenant_stage(stage.tenant);
            state.stages.insert(id, Arc::new(stage));
        }
        let mut previous_retired = 0;
        for retired in image.retired_stages {
            let stage = Stage::restore(
                retired
                    .stage
                    .ok_or_else(|| corrupt("native retirement lacks owned chunks"))?,
            )?;
            let id = stage.start.stage_id;
            if id <= previous_retired
                || retired.retired_at_ms < stage.start.created_ms
                || retired.position <= stage.revision
                || retired.position > state.last_position
                || identities.contains(&id)
                || identities.contains(&retired.position)
            {
                return Err(corrupt("native retirement identities or positions overlap"));
            }
            identities.insert(id);
            identities.insert(retired.position);
            for chunk in &stage.chunks {
                if identities.contains(&chunk.allocation_id) {
                    return Err(corrupt("native retired allocations overlap"));
                }
                identities.insert(chunk.allocation_id);
            }
            previous_retired = id;
            state.body_bytes = state.budget(0, stage.cost() + 64)?;
            state.add_tenant_stage(stage.tenant);
            state.retired_stages.insert(
                id,
                RetiredStage {
                    stage: Arc::new(stage),
                    retired_at_ms: retired.retired_at_ms,
                    position: retired.position,
                },
            );
        }
        let mut previous = None;
        for manifest in image.retained {
            manifest.validate()?;
            if manifest.deleted || manifest.initialized_log.is_none() {
                return Err(corrupt(
                    "native retained object is not live initialized data",
                ));
            }
            let key = (manifest.object_id(), manifest.generation);
            if previous.as_ref().is_some_and(|p| p >= &key) {
                return Err(corrupt("native retained generations are not ordered"));
            }
            previous = Some(key.clone());
            state.body_bytes = state.budget(0, bytes_cost(&manifest))?;
            state.retained.insert(
                key,
                Retained {
                    manifest_digest: digest(&manifest)?,
                    manifest: Arc::new(manifest),
                    readers: 0,
                },
            );
        }
        let mut previous = 0;
        for pin in image.pins {
            pin.validate()?;
            if pin.pin_id <= previous || pin.pin_id > state.last_position {
                return Err(corrupt(
                    "native read pins repeat or exceed their committed position",
                ));
            }
            if identities.contains(&pin.pin_id) {
                return Err(corrupt("native pin identity overlaps allocated storage"));
            }
            identities.insert(pin.pin_id);
            previous = pin.pin_id;
            let key = pin.version_key();
            let retained = state
                .retained
                .get_mut(&key)
                .ok_or_else(|| corrupt("native pin has no retained generation"))?;
            if retained.manifest_digest != pin.manifest_digest {
                return Err(corrupt(
                    "native pin digest does not bind its retained generation",
                ));
            }
            retained.readers += 1;
            state.body_bytes = state.budget(0, bytes_cost(&pin))?;
            state.pin_deadlines.insert((pin.expires_at_ms, pin.pin_id));
            state.pins.insert(pin.pin_id, pin);
        }
        if state.retained.values().any(|r| r.readers == 0) {
            return Err(corrupt("native state retains an unpinned generation"));
        }
        let mut previous_allocation = 0;
        for record in image.published_retirements {
            let allocation = record.validate(state.last_position)?;
            if allocation <= previous_allocation || identities.contains(&allocation) {
                return Err(corrupt("published retirement allocations overlap or are unordered"));
            }
            previous_allocation = allocation;
            state.body_bytes = state.budget(0, bytes_cost(&record))?;
            if !state.retained_names_retirement(&record) {
                state.ready_published_retirements.insert(allocation);
            }
            state.published_retirements.insert(allocation, Arc::new(record));
        }
        let mut previous_publication = 0;
        for receipt in image.partial_publication_receipts {
            if receipt.stage_id == 0
                || receipt.stage_revision <= receipt.stage_id
                || receipt.position <= receipt.stage_revision
                || receipt.position <= previous_publication
                || receipt.position > state.last_position
                || receipt.generation == 0
                || receipt.request_nonce.len() != 32
                || receipt.request_nonce.iter().all(|&part| part == 0)
                || identities.contains(&receipt.stage_id)
            {
                return Err(corrupt("invalid partial publication receipt"));
            }
            previous_publication = receipt.position;
            identities.insert(receipt.stage_id);
            state.partial_publication_receipts.insert(receipt.position, receipt);
        }
        let has_partial = state.requires_partial_replacement();
        if (image_version == 6) != state.has_tenant_stages()
            || (image_version < 4 && (image_version == 3) != has_partial)
            || (image_version < 3 && (image_version == 2) != state.has_physical_bindings())
        {
            return Err(corrupt("native state version does not bind physical identities"));
        }
        if let Some(names) = image.names {
            state.names = NativeObjectNames::restore(names, state.last_position)?;
            if state.names.is_empty() {
                return Err(corrupt("native names image has no identities"));
            }
            state.body_bytes = state.budget(0, state.names.encoded_bound())?;
        }
        Ok(state)
    }
}


#[test]
fn legacy_snapshot_version_matches_partial_replacement_state() {
    let state = NativeObjectState::default();
    let bytes = state.to_bytes().unwrap();
    assert_eq!(NativeObjectState::from_bytes(&bytes).unwrap(), state);

    let mut image: StateImage = unframe(b"MONS", &bytes, MAX_IMAGE).unwrap();
    image.version = 3;
    let wrong_version = frame(b"MONS", &image, MAX_IMAGE).unwrap();
    assert!(NativeObjectState::from_bytes(&wrong_version).is_err());
}
