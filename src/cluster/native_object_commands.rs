// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Network admission for recoverable LOG object stages and authoritative read pins.
use crate::native_object_outcome::{native_operation::Operation, NativeObjectChange};
use crate::native_object_state::{NativeOwnedChunk, NativeReadPin, NativeStageStart};
use crate::{MatrixMetaService, ObjectError, ObjectId};
use prost::Message;

fn invalid(s: &str) -> ObjectError {
    ObjectError::InvalidArgument(s.into())
}
fn refused(s: &str) -> ObjectError {
    ObjectError::PreconditionFailed(s.into())
}
const LIMIT: usize = 4 * 1024 * 1024;

fn canonical_payload(value: &impl Message, payload: &[u8]) -> bool {
    const INLINE_CAPACITY: usize = 1024;
    let length = value.encoded_len();
    if length != payload.len() {
        return false;
    }
    if length <= INLINE_CAPACITY {
        let mut inline = [0; INLINE_CAPACITY];
        let mut output = &mut inline[..length];
        value.encode_raw(&mut output);
        debug_assert!(output.is_empty());
        &inline[..length] == payload
    } else {
        let mut output = Vec::with_capacity(length);
        value.encode_raw(&mut output);
        output == payload
    }
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct NativeRetirementCheck {
    #[prost(uint64, tag = "1")]
    pub retirement_position: u64,
    #[prost(uint64, tag = "2")]
    pub allocation_id: u64,
    #[prost(message, optional, tag = "3")]
    pub member: Option<crate::initialized_log_manifest::InitializedReplica>,
    #[prost(uint32, tag = "4")]
    pub chunk_generation: u32,
    #[prost(uint64, tag = "5")]
    pub writer_epoch: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Message)]
pub struct NativeRetirementCursor {
    /// A replaced published extent uses its own allocation identity as the retirement key.
    #[prost(uint64, tag = "1")]
    pub stage_id: u64,
    #[prost(uint64, tag = "2")]
    pub allocation_id: u64,
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct NativeRetirementEntry {
    #[prost(message, optional, tag = "1")]
    pub cursor: Option<NativeRetirementCursor>,
    #[prost(uint64, tag = "2")]
    pub retirement_position: u64,
    #[prost(message, optional, tag = "3")]
    pub chunk: Option<NativeOwnedChunk>,
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct NativeObjectRead {
    /// 1: owned stage, 2: pinned manifest, 3: pin validity, 4: metadata position,
    /// 5: retirement check, 6: next retirement entry, 7: allocation route, 8: native name lookup, 9: publication receipt.
    #[prost(uint32, tag = "1")]
    pub kind: u32,
    #[prost(uint64, tag = "2")]
    pub stage_id: u64,
    #[prost(uint64, tag = "3")]
    pub pin_id: u64,
    #[prost(string, tag = "4")]
    pub bucket: String,
    #[prost(string, tag = "5")]
    pub key: String,
    #[prost(string, tag = "6")]
    pub holder: String,
    #[prost(bytes = "vec", tag = "7")]
    pub request_nonce: Vec<u8>,
    #[prost(message, optional, tag = "8")]
    pub retirement: Option<NativeRetirementCheck>,
    #[prost(message, optional, tag = "9")]
    pub retirement_cursor: Option<NativeRetirementCursor>,
    #[prost(uint64, tag = "10")]
    pub placement_length: u64,
    #[prost(uint64, tag = "11")]
    pub stage_revision: u64,
}
/// Leader-assigned positions, clocks, allocation coordinates and resulting leases must
/// be zero/absent on input. The TTL is separate from every persisted absolute deadline.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct NativeObjectRequest {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(uint64, tag = "2")]
    pub ttl_ms: u64,
    #[prost(
        oneof = "crate::native_object_outcome::native_operation::Operation",
        tags = "3,4,5,6,7,8,9,10,11,12,13,15,16,17,18"
    )]
    pub operation: Option<Operation>,
    #[prost(message, optional, tag = "14")]
    pub read: Option<NativeObjectRead>,
}
#[derive(Clone, PartialEq, Eq, Message)]
pub struct NativeNameResolution {
    #[prost(string, tag = "1")]
    pub bucket: String,
    #[prost(string, tag = "2")]
    pub key: String,
    #[prost(uint64, tag = "3")]
    pub object_identity: u64,
    #[prost(uint64, tag = "4")]
    pub binding_position: u64,
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct NativeObjectReply {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(uint64, tag = "2")]
    pub commit_index: u64,
    #[prost(message, optional, tag = "3")]
    pub start: Option<NativeStageStart>,
    #[prost(uint64, tag = "4")]
    pub stage_revision: u64,
    #[prost(message, repeated, tag = "5")]
    pub chunks: Vec<NativeOwnedChunk>,
    #[prost(message, optional, tag = "6")]
    pub manifest: Option<crate::chunk_manifest::ChunkManifest>,
    #[prost(message, optional, tag = "7")]
    pub pin: Option<NativeReadPin>,
    #[prost(uint64, tag = "9")]
    pub now_ms: u64,
    #[prost(message, optional, tag = "8")]
    pub lease: Option<crate::log_chunk_outcome::WriterLease>,
    #[prost(message, optional, tag = "10")]
    pub retirement_entry: Option<NativeRetirementEntry>,
    #[prost(message, optional, tag = "11")]
    pub placement_route: Option<super::chunk_group_route::ChunkGroupRoute>,
    #[prost(message, optional, tag = "12")]
    pub name: Option<NativeNameResolution>,
    #[prost(uint64, tag = "13")]
    pub published_generation: u64,
    #[prost(uint64, tag = "14")]
    pub publication_position: u64,
}
impl NativeObjectRequest {
    pub fn mutation(operation: Operation, ttl_ms: u64) -> Self {
        Self {
            version: 1,
            ttl_ms,
            operation: Some(operation),
            read: None,
        }
    }
    pub fn query(read: NativeObjectRead) -> Self {
        Self {
            version: 1,
            read: Some(read),
            ..Default::default()
        }
    }
    pub fn is_read(&self) -> bool {
        self.read.is_some()
    }
    pub fn validate(&self) -> Result<(), ObjectError> {
        if self.version != 1 || self.operation.is_some() == self.read.is_some() {
            return Err(invalid("invalid native object request shape"));
        }
        let timed = matches!(
            self.operation,
            Some(
                Operation::Begin(_)
                    | Operation::OpenPin(_)
                    | Operation::RenewPin(_)
                    | Operation::RenewWriter(_)
            )
        );
        if (timed && !(1000..=3_600_000).contains(&self.ttl_ms)) || (!timed && self.ttl_ms != 0) {
            return Err(invalid("invalid native object request TTL"));
        }
        if let Some(Operation::VerifyStageRetirement(command)) = &self.operation {
            if command.stage_id == 0 || command.expected_retirement <= command.stage_id {
                return Err(invalid("invalid stage retirement verification position"));
            }
        }
        if let Some(Operation::Name(command)) = &self.operation {
            command.validate(u64::MAX)?;
        }
        if let Some(read) = &self.read {
            let object = read.stage_id == 0
                && read.pin_id == 0
                && crate::validate_bucket(&read.bucket).is_ok()
                && crate::validate_key(&read.key).is_ok();
            let named = read.bucket.is_empty() && read.key.is_empty();
            let stage_owner = read.pin_id == 0
                && !read.holder.is_empty()
                && read.holder.len() <= 256
                && !read.holder.contains('\0')
                && read.request_nonce.len() == 32
                && read.request_nonce.iter().any(|b| *b != 0);
            let stage = read.kind == 1 && stage_owner && ((read.stage_id != 0 && named) || object);
            let name = read.kind == 8 && object && read.holder.is_empty()
                && read.request_nonce.is_empty();
            let receipt = read.kind == 9 && read.stage_id != 0 && read.stage_revision > read.stage_id
                && read.pin_id == 0 && named && read.holder.is_empty()
                && read.request_nonce.len() == 32 && read.request_nonce.iter().any(|&part| part != 0);
            let placement = read.kind == 7 && stage_owner && read.stage_id != 0 && named;
            let pin = matches!(read.kind, 2 | 3)
                && read.pin_id != 0
                && read.stage_id == 0
                && named
                && read.holder.is_empty()
                && read.request_nonce.is_empty();
            let position_shape = read.pin_id == 0
                && read.stage_id == 0
                && named
                && read.holder.is_empty()
                && read.request_nonce.is_empty();
            let position = read.kind == 4 && position_shape;
            let discovery = read.kind == 6
                && position_shape
                && read.retirement_cursor.is_some_and(|cursor| {
                    cursor.allocation_id == 0
                        || (cursor.stage_id != 0 && cursor.allocation_id >= cursor.stage_id)
                });
            let valid = match &read.retirement {
                Some(check) => {
                    read.kind == 5
                        && read.stage_id != 0
                        && read.pin_id == 0
                        && named
                        && read.holder.is_empty()
                        && read.request_nonce.is_empty()
                        && check.allocation_id >= read.stage_id
                        && check.retirement_position > check.allocation_id
                        && check.chunk_generation != 0
                        && check.writer_epoch != 0
                        && check.member.as_ref().is_some_and(|member| {
                            !member.member_id.is_empty()
                                && member.member_id.len() <= 256
                                && [&member.storage_incarnation, &member.initialization]
                                    .into_iter()
                                    .all(|id| id.len() == 16 && id.iter().any(|&part| part != 0))
                        })
                }
                None => stage || pin || position || discovery || placement || name || receipt,
            };
            if !valid
                || (read.kind != 6 && read.retirement_cursor.is_some())
                || ((read.kind == 9) != (read.stage_revision != 0))
                || ((read.kind == 7) != (read.placement_length != 0))
            {
                return Err(invalid("invalid native object query"));
            }
        }
        Ok(())
    }
    pub fn from_payload(bytes: &[u8]) -> Result<Self, ObjectError> {
        if bytes.len() > LIMIT {
            return Err(invalid("native object request exceeds its bound"));
        }
        let value =
            Self::decode(bytes).map_err(|_| invalid("invalid native object request protobuf"))?;
        if !canonical_payload(&value, bytes) {
            return Err(invalid("noncanonical native object request"));
        }
        value.validate()?;
        if matches!(
            value.operation,
            Some(Operation::ForgetEmptyStage(_) | Operation::CompleteStageRetirement(_))
        ) {
            return Err(invalid("native stage retirement is internal"));
        }
        Ok(value)
    }
}
impl NativeObjectReply {
    pub fn from_payload(bytes: &[u8]) -> Result<Self, ObjectError> {
        if bytes.len() > LIMIT {
            return Err(invalid("native object reply exceeds its bound"));
        }
        let value =
            Self::decode(bytes).map_err(|_| invalid("invalid native object reply protobuf"))?;
        if value.version != 1
            || value.commit_index == 0
            || value.now_ms == 0
            || !canonical_payload(&value, bytes)
        {
            return Err(invalid("noncanonical native object reply"));
        }
        Ok(value)
    }
}
fn enabled(service: &MatrixMetaService) -> Result<(), ObjectError> {
    if !service.cluster_features.has(
        crate::cluster_features::FEATURE_NATIVE_OBJECT_STATE
            | crate::cluster_features::FEATURE_UNIFIED_LOG_WRITERS,
    ) {
        return Err(refused("native object commands are not activated"));
    }
    Ok(())
}
fn reply(service: &MatrixMetaService, now: u64) -> NativeObjectReply {
    NativeObjectReply {
        version: 1,
        commit_index: service.placement_commit_index,
        now_ms: now,
        ..Default::default()
    }
}
pub(super) fn read(
    service: &MatrixMetaService,
    request: &NativeObjectRequest,
    limit: usize,
    now: u64,
) -> Result<super::MetaReply, ObjectError> {
    request.validate()?;
    enabled(service)?;
    let command = request
        .read
        .as_ref()
        .ok_or_else(|| invalid("native query required"))?;
    let state = &service.native_objects;
    let published_retirement = service.cluster_features.has(
        crate::cluster_features::FEATURE_NATIVE_PARTIAL_REPLACEMENT,
    );
    let mut result = reply(service, now);
    match command.kind {
        1 => {
            let start = if command.stage_id != 0 {
                state.stage_start(command.stage_id)
            } else {
                let object = state.resolve_object_name(ObjectId::new(&command.bucket, &command.key))?;
                state.stage_for_object(&object)
            }
            .ok_or_else(|| refused("native stage is missing"))?;
            if start.holder != command.holder || start.request_nonce != command.request_nonce {
                return Err(refused("native stage attempt does not match"));
            }
            result.start = Some(start.clone());
            result.stage_revision = state.stage_revision(start.stage_id).unwrap();
            result.chunks = state.owned_chunks(start.stage_id).cloned().collect();
        }
        2 | 3 => {
            let pin = state
                .pin(command.pin_id)
                .ok_or_else(|| refused("native read pin is missing"))?;
            if now >= pin.expires_at_ms {
                return Err(refused("native read pin has expired"));
            }
            if command.kind == 2 {
                result.manifest = Some((*state.pinned_manifest(pin.pin_id, now)?).clone());
            }
            result.pin = Some(pin.clone());
        }
        4 => {}
        5 => {
            let check = command.retirement.as_ref().unwrap();
            let allocation = if command.stage_id == check.allocation_id && published_retirement {
                state.eligible_published_retirement(check.allocation_id, &service.chunk_catalog)
                    .filter(|entry| entry.position == check.retirement_position)
                    .and_then(|entry| entry.chunk.as_ref())
            } else {
                state.retired_allocation(command.stage_id, check.retirement_position, check.allocation_id)
            };
            let confirmed = allocation.and_then(|chunk| chunk.initialization.as_ref())
                .is_some_and(|binding| {
                    binding.chunk_generation == check.chunk_generation
                        && binding.writer_epoch == check.writer_epoch
                        && binding.replicas.contains(check.member.as_ref().unwrap())
                });
            if !confirmed {
                return Err(refused("native member retirement is unconfirmed"));
            }
        }
        6 => {
            let after = command.retirement_cursor.unwrap();
            let staged = state.next_retired_allocation(after.stage_id, after.allocation_id);
            let published = if published_retirement {
                state.next_published_retirement(after.stage_id, after.allocation_id == 0, &service.chunk_catalog)
            } else {
                None
            };
            let entry = match (staged, published) {
                (Some(staged), Some(published)) => Some(if staged.0 < published.0 { staged } else { published }),
                (staged, published) => staged.or(published),
            };
            result.retirement_entry = entry
                .map(|(stage_id, retirement_position, chunk)| NativeRetirementEntry {
                    cursor: Some(NativeRetirementCursor {
                        stage_id,
                        allocation_id: chunk.map_or(0, |chunk| chunk.allocation_id),
                    }),
                    retirement_position,
                    chunk: chunk.cloned(),
                });
        }
        8 => {
            if !service.cluster_features.has(crate::cluster_features::FEATURE_NATIVE_OBJECT_NAMES) {
                return Err(refused("native shared object names are disabled"));
            }
            let id = ObjectId::new(&command.bucket, &command.key);
            let (binding, canonical) = state.resolve_registered_name(&id)
                .ok_or_else(|| ObjectError::NotFound("native name is missing".into()))?;
            result.name = Some(NativeNameResolution {
                bucket: canonical.bucket.to_string(),
                key: canonical.key.to_string(),
                object_identity: binding.object_identity,
                binding_position: binding.position,
            });
        }
        9 => {
            if !service.cluster_features.has(crate::cluster_features::FEATURE_NATIVE_PARTIAL_PUBLICATION_RECEIPTS) {
                return Err(refused("native partial publication receipts are disabled"));
            }
            let (generation, position) = state.partial_publication_receipt(
                command.stage_id, command.stage_revision, &command.request_nonce,
            ).ok_or_else(|| refused("native partial publication is unconfirmed"))?;
            result.published_generation = generation;
            result.publication_position = position;
        }
        _ => return Err(invalid("invalid native query action")),
    }
    super::message::check_reply_size(result.encoded_len(), limit)?;
    Ok(super::MetaReply::NativeObject(result))
}
pub(super) fn read_placement(
    service: &MatrixMetaService,
    groups: &super::ChunkGroupCatalog,
    request: &NativeObjectRequest,
    limit: usize,
    now: u64,
) -> Result<super::MetaReply, ObjectError> {
    request.validate()?;
    enabled(service)?;
    let query = request.read.as_ref().filter(|read| read.kind == 7)
        .ok_or_else(|| invalid("native placement query required"))?;
    let start = service.native_objects.stage_start(query.stage_id)
        .ok_or_else(|| refused("native stage is missing"))?;
    if start.holder != query.holder || start.request_nonce != query.request_nonce {
        return Err(refused("native stage attempt does not match"));
    }
    if now >= start.expires_at_ms {
        return Err(refused("native stage has expired"));
    }
    let (group, _) = groups.groups()
        .filter_map(|group| {
            if group.member_ids.len() != 3
                || !group.identity.as_ref().is_some_and(|id| id.is_standalone_star())
                || !group.member_ids.iter().all(|id| {
                    service.nodes.get(id).is_some_and(|node| node.online && !node.draining)
                })
            {
                return None;
            }
            let node = service.nodes.get(&group.placement_id)?;
            (MatrixMetaService::node_accepts_new_placement(node)
                && MatrixMetaService::node_effective_capacity_bytes(node)
                    .saturating_sub(node.committed_bytes.max(node.used_bytes))
                    >= query.placement_length)
                .then_some((group, node))
        })
        .min_by(|(_, left), (_, right)| {
            MatrixMetaService::compare_placement_target_nodes(left, right)
        })
        .ok_or_else(|| refused("no eligible native allocation group has sufficient capacity"))?;
    let mut result = reply(service, now);
    result.placement_route = Some(groups.routing_view(&group.placement_id)?);
    super::message::check_reply_size(result.encoded_len(), limit)?;
    Ok(super::MetaReply::NativeObject(result))
}

pub(super) fn prepare(
    service: &MatrixMetaService,
    groups: &super::ChunkGroupCatalog,
    request: &NativeObjectRequest,
    limit: usize,
    now: u64,
) -> Result<(crate::placement_outcome::PlacementOutcome, super::MetaReply), ObjectError> {
    prepare_with_admission(service, groups, request, limit, now, None)
}

pub(super) fn prepare_with_admission(
    service: &MatrixMetaService,
    groups: &super::ChunkGroupCatalog,
    request: &NativeObjectRequest,
    limit: usize,
    now: u64,
    admission: Option<&super::metadata_tenant_admission::Permit>,
) -> Result<(crate::placement_outcome::PlacementOutcome, super::MetaReply), ObjectError> {
    prepare_with_draft(service, groups, request, limit, now, admission)
        .map(|prepared| (prepared.outcome, prepared.reply))
}

pub(super) struct PreparedNativeMutation {
    pub(super) outcome: crate::placement_outcome::PlacementOutcome,
    pub(super) reply: super::MetaReply,
    #[cfg(feature = "metadata-consensus")]
    pub(super) draft: crate::native_object_outcome::NativeDraft,
    #[cfg(feature = "metadata-consensus")]
    pub(super) payload: Vec<u8>,
}

pub(super) fn prepare_with_draft(
    service: &MatrixMetaService,
    groups: &super::ChunkGroupCatalog,
    request: &NativeObjectRequest,
    limit: usize,
    now: u64,
    admission: Option<&super::metadata_tenant_admission::Permit>,
) -> Result<PreparedNativeMutation, ObjectError> {
    request.validate()?;
    enabled(service)?;
    let after = service
        .placement_commit_index
        .checked_add(1)
        .ok_or_else(|| refused("native metadata position exhausted"))?;
    let mut operation = request
        .operation
        .clone()
        .ok_or_else(|| invalid("native mutation required"))?;
    let expires = now
        .checked_add(request.ttl_ms)
        .ok_or_else(|| invalid("native deadline overflow"))?;
    let mut result = reply(service, now);
    result.commit_index = after;
    match &mut operation {
        Operation::Begin(command) => {
            if command.expected_lease.is_some() {
                return Err(invalid("native begin resulting lease is leader assigned"));
            }
            let start = command
                .start
                .as_mut()
                .ok_or_else(|| invalid("native begin lacks a stage"))?;
            if start.stage_id != 0
                || start.writer_epoch != 0
                || start.created_ms != 0
                || start.expires_at_ms != 0
            {
                return Err(invalid(
                    "native begin positions and clock are leader assigned",
                ));
            }
            let header = start
                .header
                .as_mut()
                .ok_or_else(|| invalid("native begin lacks its header"))?;
            if header.format_version
                != crate::initialized_log_manifest::CHUNK_MANIFEST_PHYSICAL_FORMAT
            {
                return Err(invalid(
                    "native network objects require physical member bindings",
                ));
            }
            let object = service.native_objects.resolve_object_name(header.object_id())?;
            if header.bucket != object.bucket.as_str() || header.key != object.key.as_str() {
                header.bucket = object.bucket.to_string();
                header.key = object.key.to_string();
            }
            if service
                .chunk_catalog
                .get(&object)
                .is_some_and(|m| {
                    m.extents
                        .last()
                        .is_some_and(|e| e.flags == crate::chunk_manifest::CHUNK_FLAG_TAIL)
                })
            {
                return Err(refused(
                    "active native replacement requires completed storage handoff",
                ));
            }
            command.expected_lease = service.writer_leases.get(&header.bucket, &header.key);
            if start.kind != crate::native_object_state::STAGE_REPLACE_RANGE {
                header.modified_ms = now;
            }
            start.stage_id = after;
            start.writer_epoch = after;
            start.created_ms = now;
            start.expires_at_ms = expires;
            if start.kind == crate::native_object_state::STAGE_REPLACE {
                let incarnation = start.replacement_incarnation()?;
                start
                    .header
                    .as_mut()
                    .unwrap()
                    .initialized_log
                    .as_mut()
                    .ok_or_else(|| invalid("native begin lacks its identity"))?
                    .object_incarnation = incarnation.to_vec();
            }
            result.start = Some(start.clone());
            result.stage_revision = after;
        }
        Operation::Extend(command) => {
            let reference = command
                .stage
                .as_ref()
                .ok_or_else(|| invalid("native extension lacks its owner"))?;
            let start = service
                .native_objects
                .stage_start(reference.stage_id)
                .ok_or_else(|| refused("native stage is missing"))?;
            let chunk = command
                .chunk
                .as_mut()
                .ok_or_else(|| invalid("native extension lacks its chunk"))?;
            let extent = chunk
                .extent
                .as_mut()
                .ok_or_else(|| invalid("native extension lacks its range"))?;
            let binding = chunk
                .initialization
                .as_mut()
                .ok_or_else(|| invalid("native extension lacks its members"))?;
            if chunk.allocation_id != 0
                || extent.volume_id != 0
                || extent.chunk_id != 0
                || binding.chunk_generation != 0
                || binding.writer_epoch != 0
            {
                return Err(invalid(
                    "native chunk coordinates and epochs are leader assigned",
                ));
            }
            let group = groups
                .get(&extent.group)
                .ok_or_else(|| refused("native allocation group is missing"))?;
            if !group
                .identity
                .as_ref()
                .is_some_and(|i| i.is_standalone_star())
                || group.member_ids.len() != 3
                || binding.replicas.len() != 3
                || !binding
                    .replicas
                    .iter()
                    .zip(&group.member_ids)
                    .all(|(r, id)| &r.member_id == id && r.initialization.is_empty())
            {
                return Err(refused(
                    "native allocation members do not match the configured group",
                ));
            }
            if std::iter::once(&group.placement_id)
                .chain(&group.member_ids)
                .any(|id| service.nodes.get(id).is_some_and(|node| node.draining))
            {
                return Err(refused("native allocation group is draining"));
            }
            chunk.allocation_id = after;
            let (volume, id) = crate::object_manifest::chunk_identity_of_index(after);
            extent.volume_id = volume;
            extent.chunk_id = id;
            binding.chunk_generation = 1;
            binding.writer_epoch = start.writer_epoch;
            if start.kind == crate::native_object_state::STAGE_REPLACE_RANGE {
                binding.extent_index = service.native_objects.next_extent_index(start.stage_id)
                    .ok_or_else(|| refused("native replacement stage is missing"))?;
            }
            let mut prefix = ring::digest::Context::new(&ring::digest::SHA256);
            prefix.update(b"MONATIVE-MEMBER-BIRTH1");
            prefix.update(&start.stage_id.to_le_bytes());
            prefix.update(&after.to_le_bytes());
            prefix.update(&start.request_nonce);
            for member in &mut binding.replicas {
                let mut digest = prefix.clone();
                digest.update(&(member.member_id.len() as u64).to_le_bytes());
                digest.update(member.member_id.as_bytes());
                digest.update(&member.storage_incarnation);
                member.initialization = digest.finish().as_ref()[..16].to_vec();
            }
            result.chunks.push(chunk.clone());
            result.stage_revision = after;
        }
        Operation::Publish(command) => {
            if command.expected_lease.is_some() {
                return Err(invalid("native publication lease is leader captured"));
            }
            let manifest = command
                .manifest
                .as_ref()
                .ok_or_else(|| invalid("native publication lacks its manifest"))?;
            if manifest.format_version
                != crate::initialized_log_manifest::CHUNK_MANIFEST_PHYSICAL_FORMAT
            {
                return Err(invalid(
                    "native publication requires physical member bindings",
                ));
            }
            command.expected_lease = service.writer_leases.get(&manifest.bucket, &manifest.key);
            if manifest
                .extents
                .last()
                .is_some_and(|extent| extent.flags == crate::chunk_manifest::CHUNK_FLAG_TAIL)
            {
                let stage = command
                    .stage
                    .as_ref()
                    .ok_or_else(|| invalid("native publication lacks its stage"))?;
                let start = service
                    .native_objects
                    .stage_start(stage.stage_id)
                    .ok_or_else(|| refused("native publication stage is missing"))?;
                result.lease = Some(crate::log_chunk_outcome::WriterLease {
                    holder: start.holder.clone(),
                    epoch: start.writer_epoch,
                    expires_at_ms: start.expires_at_ms,
                });
            }
            result.manifest = Some(manifest.clone());
        }
        Operation::OpenPin(pin) => {
            if pin.pin_id != 0
                || pin.expires_at_ms != 0
                || pin.generation != 0
                || !pin.manifest_digest.is_empty()
            {
                return Err(invalid("native pin view and deadline are leader assigned"));
            }
            let object = service.native_objects.resolve_object_name(ObjectId::new(&pin.bucket, &pin.key))?;
            if pin.bucket != object.bucket.as_str() || pin.key != object.key.as_str() {
                pin.bucket = object.bucket.to_string();
                pin.key = object.key.to_string();
            }
            let manifest = service.chunk_catalog.get(&object)
                .ok_or_else(|| refused("native pinned object is missing"))?;
            if manifest.deleted
                || manifest.format_version
                    != crate::initialized_log_manifest::CHUNK_MANIFEST_PHYSICAL_FORMAT
            {
                return Err(refused("native pin requires a live physical object"));
            }
            pin.pin_id = after;
            pin.generation = manifest.generation;
            pin.expires_at_ms = expires;
            pin.manifest_digest = service.native_objects.pin_digest(object, manifest)?;
            result.pin = Some(pin.clone());
            result.manifest = Some((**manifest).clone());
        }
        Operation::RenewPin(command) => {
            if command.expires_at_ms != 0 {
                return Err(invalid("native pin deadline is leader assigned"));
            }
            command.expires_at_ms = expires;
            let mut pin = service
                .native_objects
                .pin(command.pin_id)
                .ok_or_else(|| refused("native pin is missing"))?
                .clone();
            pin.expires_at_ms = expires;
            result.pin = Some(pin);
        }
        Operation::RenewWriter(command) => {
            if command.after.is_some() {
                return Err(invalid("native lease deadline is leader assigned"));
            }
            let mut lease = command
                .before
                .clone()
                .ok_or_else(|| invalid("native renewal lacks its prior lease"))?;
            lease.expires_at_ms = expires;
            result.lease = Some(lease.clone());
            command.after = Some(lease);
        }
        Operation::Abort(_)
        | Operation::ExpireStage(_)
        | Operation::ForgetEmptyStage(_)
        | Operation::CompleteStageRetirement(_)
        | Operation::ClosePin(_)
        | Operation::ExpirePin(_)
        | Operation::ReleaseWriter(_)
        | Operation::Name(_) => {}
        Operation::VerifyStageRetirement(_) => {
            return Err(invalid("stage retirement verification requires storage admission"));
        }
    }
    let quota = if matches!(&operation, Operation::Begin(_)) {
        admission.and_then(super::metadata_tenant_admission::Permit::stage_quota)
    } else {
        None
    };
    let (outcome, draft) = NativeObjectChange::decide_with_draft(service, operation, now, quota)?;
    let payload = outcome.to_payload()?;
    // Admission must reject an oversized answer before the mutation enters a journal or Raft.
    super::message::check_reply_size(result.encoded_len(), limit)?;
    #[cfg(not(feature = "metadata-consensus"))]
    drop((draft, payload));
    Ok(PreparedNativeMutation {
        outcome,
        reply: super::MetaReply::NativeObject(result),
        #[cfg(feature = "metadata-consensus")]
        draft,
        #[cfg(feature = "metadata-consensus")]
        payload,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[cfg(all(target_os = "linux", feature = "metadata-consensus"))]
    #[test]
    fn native_outcome_encoding_allocates_only_its_output_buffer() {
        use crate::cluster::meta_server::native_object_path_tests::allocation_measurement;
        use crate::native_object_outcome::NativePinRelease;
        use crate::placement_outcome::PlacementOutcome;

        let outcome = PlacementOutcome {
            version: 19,
            before_index: 3,
            after_index: 4,
            native: Some(NativeObjectChange {
                version: 2,
                now_ms: 100,
                operation: Some(Operation::ExpirePin(NativePinRelease {
                    pin_id: 2,
                    expected_expiry: 100,
                })),
                stage_quota: None,
            }),
            ..Default::default()
        };
        allocation_measurement::start();
        let payload = outcome.to_payload();
        let (calls, requested) = allocation_measurement::finish();
        let payload = payload.unwrap();

        assert_eq!((calls, requested), (1, payload.len() as u64));
        allocation_measurement::start();
        let decoded = PlacementOutcome::from_payload(&payload);
        let decode_allocations = allocation_measurement::finish();
        assert_eq!(decoded.unwrap(), outcome);
        assert_eq!(decode_allocations, (0, 0));
    }

    pub(crate) fn begin_request(key: &str) -> NativeObjectRequest {
        let header = crate::chunk_manifest::ChunkManifest {
            format_version: crate::initialized_log_manifest::CHUNK_MANIFEST_PHYSICAL_FORMAT,
            bucket: "bucket".into(),
            key: key.into(),
            generation: 1,
            kind: crate::chunk_manifest::CHUNK_KIND_LOG,
            initialized_log: Some(
                crate::initialized_log_manifest::InitializedLogManifest::default(),
            ),
            ..Default::default()
        };
        NativeObjectRequest::mutation(
            Operation::Begin(crate::native_object_outcome::NativeBegin {
                start: Some(NativeStageStart {
                    kind: crate::native_object_state::STAGE_REPLACE,
                    header: Some(header),
                    holder: "writer".into(),
                    request_nonce: vec![9; 32],
                    target_length: 4,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            2000,
        )
    }
    #[test]
    fn native_canonical_payload_checks_exact_content_at_both_sizes() {
        for length in [0, 63, 1024, 4096] {
            let read = NativeObjectRead {
                key: "x".repeat(length),
                kind: 1,
                ..Default::default()
            };
            let mut payload = read.encode_to_vec();
            assert!(canonical_payload(&read, &payload));
            payload[0] ^= 1;
            assert!(!canonical_payload(&read, &payload));
        }

        let reply = NativeObjectReply {
            version: 1,
            commit_index: 2,
            now_ms: 3,
            ..Default::default()
        };
        let mut reordered = reply.encode_to_vec();
        assert!(NativeObjectReply::from_payload(&reordered).is_ok());
        reordered[..4].rotate_left(2);
        assert_eq!(NativeObjectReply::decode(reordered.as_slice()).unwrap(), reply);
        assert!(NativeObjectReply::from_payload(&reordered).is_err());
    }

    #[test]
    fn native_rpc_is_canonical_and_rejects_ambiguous_requests() {
        let request = begin_request("object");
        let bytes = request.encode_to_vec();
        assert_eq!(NativeObjectRequest::from_payload(&bytes).unwrap(), request);
        for suffix in [vec![8, 1], vec![0x80, 1, 1]] {
            let mut malformed = bytes.clone();
            malformed.extend(suffix);
            assert!(NativeObjectRequest::from_payload(&malformed).is_err());
        }
        let mut ambiguous = request;
        ambiguous.read = Some(NativeObjectRead {
            kind: 4,
            ..Default::default()
        });
        assert!(ambiguous.validate().is_err());
    }
    #[test]
    fn leader_assigns_clock_positions_and_receipts_without_mutating_live_state() {
        let mut service = crate::native_object_outcome_tests::service();
        let before = service.export_snapshot().to_bytes().unwrap();
        let request = begin_request("object");
        let (outcome, reply) = prepare(
            &service,
            &super::super::ChunkGroupCatalog::default(),
            &request,
            1 << 20,
            1000,
        )
        .unwrap();
        assert_eq!(service.export_snapshot().to_bytes().unwrap(), before);
        let super::super::MetaReply::NativeObject(reply) = reply else {
            panic!("native receipt missing")
        };
        let start = reply.start.as_ref().unwrap();
        assert_eq!(
            (
                start.stage_id,
                start.writer_epoch,
                start.created_ms,
                start.expires_at_ms
            ),
            (2, 2, 1000, 3000)
        );
        assert_eq!(reply.now_ms, 1000);
        assert_eq!(reply.stage_revision, 2);
        assert_eq!(
            NativeObjectReply::from_payload(&reply.encode_to_vec()).unwrap(),
            reply
        );
        outcome.apply(&mut service).unwrap();
        assert_eq!(service.native_objects.stage_start(2), Some(start));
    }
    #[test]
    fn native_rpc_rejects_client_allocated_epochs_and_oversized_receipts_before_commit() {
        let service = crate::native_object_outcome_tests::service();
        let before = service.export_snapshot().to_bytes().unwrap();
        let groups = super::super::ChunkGroupCatalog::default();
        for field in 0..4 {
            let mut request = begin_request("object");
            let Some(Operation::Begin(begin)) = &mut request.operation else {
                unreachable!()
            };
            let start = begin.start.as_mut().unwrap();
            match field {
                0 => start.stage_id = 1,
                1 => start.writer_epoch = 1,
                2 => start.created_ms = 1,
                _ => start.expires_at_ms = 1,
            };
            assert!(prepare(&service, &groups, &request, 1 << 20, 1000).is_err());
            assert_eq!(service.export_snapshot().to_bytes().unwrap(), before);
        }
        assert!(prepare(&service, &groups, &begin_request("object"), 24, 1000).is_err());
        assert_eq!(service.export_snapshot().to_bytes().unwrap(), before);
        let mut disabled = service.clone();
        disabled.cluster_features.raised = 0;
        assert!(prepare(&disabled, &groups, &begin_request("object"), 1 << 20, 1000).is_err());
    }
    #[test]
    fn native_names_are_gated_and_resolve_one_committed_identity() {
        use crate::native_object_outcome::NativeNameMutation;
        let mut service = crate::native_object_outcome_tests::service();
        for (operation, now) in crate::native_object_outcome_tests::commands() {
            NativeObjectChange::decide(&service, operation, now).unwrap().apply(&mut service).unwrap();
        }
        let object = service.chunk_catalog.iter().next().unwrap().0.clone();
        let groups = super::super::ChunkGroupCatalog::default();
        let request = |action, target: &str, identity, binding| NativeObjectRequest::mutation(
            Operation::Name(NativeNameMutation {
                action,
                bucket: object.bucket.to_string(),
                key: object.key.to_string(),
                target_key: target.into(),
                expected_identity: identity,
                expected_binding: binding,
            }),
            0,
        );
        assert!(prepare(&service, &groups, &request(1, "", 0, 0), 8192, 2000).is_err());
        service.cluster_features.raised |= crate::cluster_features::FEATURE_NATIVE_OBJECT_NAMES;
        let (change, _) = prepare(&service, &groups, &request(1, "", 0, 0), 8192, 2001).unwrap();
        change.apply(&mut service).unwrap();
        let identity = service.placement_commit_index;
        let (change, _) = prepare(&service, &groups, &request(2, "alias", identity, identity), 8192, 2002).unwrap();
        change.apply(&mut service).unwrap();
        let binding = service.placement_commit_index;
        let (change, _) = prepare(&service, &groups, &request(3, "", identity, identity), 8192, 2003).unwrap();
        change.apply(&mut service).unwrap();
        let lookup = NativeObjectRequest::query(NativeObjectRead {
            kind: 8,
            bucket: object.bucket.to_string(),
            key: "alias".into(),
            ..Default::default()
        });
        let super::super::MetaReply::NativeObject(reply) = read(&service, &lookup, 8192, 2004).unwrap() else {
            panic!("native name reply is missing");
        };
        let resolved = reply.name.unwrap();
        assert_eq!(resolved.object_identity, identity);
        assert_eq!(resolved.binding_position, binding);
        assert_eq!(resolved.key, object.key.as_str());
        assert_eq!(service.chunk_catalog.len(), 1);
    }

    #[test]
    fn native_read_pin_captures_current_view_and_uses_the_leader_deadline() {
        let mut service = crate::native_object_outcome_tests::service();
        for (operation, now) in crate::native_object_outcome_tests::commands() {
            NativeObjectChange::decide(&service, operation, now)
                .unwrap()
                .apply(&mut service)
                .unwrap();
        }
        let manifest = service.chunk_catalog.iter().next().unwrap().1.clone();
        let request = NativeObjectRequest::mutation(
            Operation::OpenPin(NativeReadPin {
                bucket: manifest.bucket.clone(),
                key: manifest.key.clone(),
                ..Default::default()
            }),
            2000,
        );
        let groups = super::super::ChunkGroupCatalog::default();
        let (outcome, reply) = prepare(&service, &groups, &request, 1 << 20, 2000).unwrap();
        let super::super::MetaReply::NativeObject(reply) = reply else {
            unreachable!()
        };
        let pin = reply.pin.unwrap();
        assert_eq!(pin.generation, manifest.generation);
        assert_eq!(pin.expires_at_ms, 4000);
        assert_eq!(
            pin.manifest_digest,
            crate::chunk_integrity::sha256(&manifest.to_bytes().unwrap())
        );
        outcome.apply(&mut service).unwrap();
        let query = NativeObjectRequest::query(NativeObjectRead {
            kind: 3,
            pin_id: pin.pin_id,
            ..Default::default()
        });
        assert!(read(&service, &query, 1 << 20, 3999).is_ok());
        assert!(read(&service, &query, 1 << 20, 4000).is_err());

        let (outcome, reply) = prepare(&service, &groups, &request, 1 << 20, 2200).unwrap();
        let super::super::MetaReply::NativeObject(reply) = reply else {
            unreachable!()
        };
        let second = reply.pin.unwrap();
        assert_ne!(second.pin_id, pin.pin_id);
        assert_eq!(second.manifest_digest, pin.manifest_digest);
        outcome.apply(&mut service).unwrap();
        assert_eq!(service.native_objects.retained_count(), 1);
    }
}

#[cfg(test)]
mod publication_grant_tests {
    use super::*;
    #[test]
    fn publication_reply_carries_the_same_writer_grant_that_is_committed() {
        let mut service = crate::native_object_outcome_tests::service();
        let mut commands = crate::native_object_outcome_tests::commands();
        for (operation, now) in commands.drain(..2) {
            NativeObjectChange::decide(&service, operation, now)
                .unwrap()
                .apply(&mut service)
                .unwrap();
        }
        let (operation, now) = commands.remove(0);
        let request = NativeObjectRequest::mutation(operation, 0);
        let before = service.export_snapshot().to_bytes().unwrap();
        let (outcome, reply) = prepare(
            &service,
            &super::super::ChunkGroupCatalog::default(),
            &request,
            1 << 20,
            now,
        )
        .unwrap();
        let super::super::MetaReply::NativeObject(reply) = reply else {
            panic!("wrong reply");
        };
        let lease = reply
            .lease
            .as_ref()
            .expect("publication omitted its resulting grant");
        assert_eq!(
            (lease.holder.as_str(), lease.epoch, lease.expires_at_ms),
            ("writer", 2, 10_000)
        );
        assert_eq!(reply.now_ms, now);
        assert_eq!(service.export_snapshot().to_bytes().unwrap(), before);
        assert!(prepare(
            &service,
            &super::super::ChunkGroupCatalog::default(),
            &request,
            reply.encoded_len() - 1,
            now
        )
        .is_err());
        assert_eq!(
            service.export_snapshot().to_bytes().unwrap(),
            before,
            "oversized grant receipt committed publication"
        );
        outcome.apply(&mut service).unwrap();
        let manifest = reply.manifest.unwrap();
        assert_eq!(
            service
                .writer_leases
                .get(&manifest.bucket, &manifest.key)
                .as_ref(),
            Some(lease)
        );
    }
}

#[cfg(test)]
mod retirement_check_tests {
    use super::*;
    use crate::native_object_outcome::{NativeStageExpiry, NativeStageRetirementCompletion};

    #[test]
    fn metadata_confirms_only_the_exact_retired_storage_member() {
        let mut service = crate::native_object_outcome_tests::service();
        for (operation, now) in crate::native_object_outcome_tests::commands().into_iter().take(2) {
            NativeObjectChange::decide(&service, operation, now)
                .unwrap()
                .apply(&mut service)
                .unwrap();
        }
        let stage = service.native_objects.stage_start(2).unwrap();
        let expiry = stage.expires_at_ms;
        let revision = service.native_objects.stage_revision(2).unwrap();
        let owned = service.native_objects.owned_chunks(2).next().unwrap();
        let binding = owned.initialization.as_ref().unwrap();
        let retired_at = service.placement_commit_index + 1;
        let query = NativeObjectRequest::query(NativeObjectRead {
            kind: 5,
            stage_id: 2,
            retirement: Some(NativeRetirementCheck {
                retirement_position: retired_at,
                allocation_id: owned.allocation_id,
                member: Some(binding.replicas[0].clone()),
                chunk_generation: binding.chunk_generation,
                writer_epoch: binding.writer_epoch,
            }),
            ..Default::default()
        });
        let query = NativeObjectRequest::from_payload(&query.encode_to_vec()).unwrap();
        assert!(read(&service, &query, 8192, expiry).is_err());
        NativeObjectChange::decide(
            &service,
            Operation::ExpireStage(NativeStageExpiry {
                stage_id: 2,
                expected_revision: revision,
                expected_expiry: expiry,
            }),
            expiry,
        )
        .unwrap()
        .apply(&mut service)
        .unwrap();
        let super::super::MetaReply::NativeObject(reply) =
            read(&service, &query, 8192, expiry).unwrap()
        else {
            panic!("expected native confirmation");
        };
        assert_eq!(reply.commit_index, retired_at);
        assert!(reply.chunks.is_empty());
        let completion = NativeObjectRequest::mutation(
            Operation::CompleteStageRetirement(NativeStageRetirementCompletion {
                stage_id: 2,
                expected_retirement: retired_at,
                allocation_count: 1,
            }),
            0,
        );
        assert!(completion.validate().is_ok());
        assert!(NativeObjectRequest::from_payload(&completion.encode_to_vec()).is_err());

        let list = |cursor| NativeObjectRequest::query(NativeObjectRead {
            kind: 6,
            retirement_cursor: Some(cursor),
            ..Default::default()
        });
        let first = list(NativeRetirementCursor::default());
        let first = NativeObjectRequest::from_payload(&first.encode_to_vec()).unwrap();
        let super::super::MetaReply::NativeObject(page) =
            read(&service, &first, 8192, expiry).unwrap()
        else {
            panic!("expected retirement discovery reply");
        };
        let entry = page.retirement_entry.unwrap();
        let cursor = entry.cursor.unwrap();
        assert_eq!(cursor.stage_id, 2);
        assert_eq!(entry.retirement_position, retired_at);
        assert_eq!(cursor.allocation_id, entry.chunk.unwrap().allocation_id);
        let super::super::MetaReply::NativeObject(last) =
            read(&service, &list(cursor), 8192, expiry).unwrap()
        else {
            panic!("expected retirement discovery reply");
        };
        assert!(last.retirement_entry.is_none());
        assert!(read(&service, &first, 1, expiry).is_err());

        for field in 0..4 {
            let mut stale = query.clone();
            let check = stale.read.as_mut().unwrap().retirement.as_mut().unwrap();
            let member = check.member.as_mut().unwrap();
            match field {
                0 => check.retirement_position += 1,
                1 => check.writer_epoch += 1,
                2 => member.storage_incarnation[0] ^= 1,
                _ => member.initialization[0] ^= 1,
            }
            assert!(read(&service, &stale, 8192, expiry).is_err());
        }
    }
}
