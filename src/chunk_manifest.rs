// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! The chunk-granular object manifest: one extent names one run of a chunk, not one page.
//!
//! An extent says that bytes `[chunk_offset, chunk_offset + length)` of chunk `(volume_id,
//! chunk_id)` on `group` hold bytes `[object_offset, object_offset + length)` of the object. Two
//! storage kinds share the one extent type, and an object has exactly one of them for its whole
//! life:
//!
//! * `CHUNK_KIND_PAGED`: the chunk is an allocation of up to 4,096 pages of `page_bytes` each, as
//!   the chunk servers keep them today. An extent is a run of whole pages (the last may be short),
//!   written once and sealed from the moment it is published. Its `digest` is the SHA-256 of the
//!   page's bytes when the extent is one page, and otherwise the SHA-256 of a DIGEST PAGE, one extra
//!   page of the same allocation right after the data pages that lists the SHA-256 of each data
//!   page (see `chunk_integrity`). So a multi-page extent occupies its data pages plus one, at most
//!   4,096 in all, and no other extent of the object may use any of them. A small object is one
//!   extent of one page and has no digest page.
//! * `CHUNK_KIND_LOG`: an append-only chunk of up to 512 MiB written under a writer lease, which
//!   starts at chunk byte zero. Only the last extent may still be open.
//!
//! This module holds the types, validation rules and framed encoding. Catalog commands and
//! data clients publish and read manifests through their respective storage-kind paths.
use crate::object_manifest::{frame_into, unframe};
use crate::{ChunkId, ObjectError, ObjectId};
use prost::Message;

/// The original manifest version, used for paged objects and uninitialized LOG objects.
pub const CHUNK_MANIFEST_FORMAT: u32 = 1;
const MAGIC: &[u8; 4] = b"MOCM";
const MAX_CHUNK_MANIFEST: usize = 1024 * 1024;
/// The most extents one manifest may hold.
pub const MAX_CHUNK_EXTENTS: usize = 4096;
/// Pages of one allocation: a paged extent never reaches past the end of its allocation.
pub const PAGES_PER_ALLOCATION: u64 = 4096;
/// The largest page a paged object may use.
pub const MAX_PAGE_BYTES: u64 = 1 << 20;
const MAX_LOG_CHUNK_LENGTH: u64 = 512 * 1024 * 1024;

/// The extent is a run of pages of an allocation.
pub const CHUNK_KIND_PAGED: u32 = 1;
/// The extent is an append-only log chunk.
pub const CHUNK_KIND_LOG: u32 = 2;
/// The extent's length is final. Every paged extent carries it.
pub const CHUNK_FLAG_SEALED: u32 = 1;
/// A log chunk that is still being written: `length` is a lower bound.
pub const CHUNK_FLAG_TAIL: u32 = 2;
/// `footer_sha256` is recorded (a sealed log chunk).
pub const CHUNK_FLAG_FOOTER_SHA256: u32 = 4;
/// A paged extent whose pages are erasure-coded across the three members of its group: each
/// member holds a different unit of every stripe group (two data units and one XOR redundancy
/// unit), not a copy of the page. Valid only together with `CHUNK_FLAG_SEALED`, and only with a
/// stripe unit recorded in bits 8..16 (see [`erasure_flags`]). `length`, `digest` and the page
/// arithmetic are those of the logical page, exactly as for a replicated extent.
pub const CHUNK_FLAG_ERASURE_CODED: u32 = 8;
/// Members of an erasure-coded group: two data units and one redundancy unit per stripe group.
pub const ERASURE_MEMBERS: usize = 3;
/// Data units per stripe group of an erasure-coded extent.
pub const ERASURE_DATA_UNITS: u64 = 2;
const ERASURE_UNIT_SHIFT_AT: u32 = 8;
const ERASURE_UNIT_MASK: u32 = 0xff << ERASURE_UNIT_SHIFT_AT;
/// Smallest and largest stripe unit, as powers of two.
const ERASURE_UNIT_SHIFTS: std::ops::RangeInclusive<u32> = 9..=19;

/// The `flags` of an erasure-coded paged extent whose stripe unit is `unit_bytes`. `None` unless
/// `unit_bytes` is a power of two from 512 B to 512 KiB.
pub fn erasure_flags(unit_bytes: u64) -> Option<u32> {
    if !unit_bytes.is_power_of_two() || !ERASURE_UNIT_SHIFTS.contains(&unit_bytes.trailing_zeros()) {
        return None;
    }
    Some(CHUNK_FLAG_SEALED | CHUNK_FLAG_ERASURE_CODED | (unit_bytes.trailing_zeros() << ERASURE_UNIT_SHIFT_AT))
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct ChunkExtent {
    #[prost(string, tag = "1")]
    pub group: String,
    #[prost(uint64, tag = "2")]
    pub volume_id: u64,
    #[prost(uint64, tag = "3")]
    pub chunk_id: u64,
    /// `CHUNK_KIND_PAGED` or `CHUNK_KIND_LOG`; the same as the manifest's.
    #[prost(uint32, tag = "4")]
    pub kind: u32,
    /// The byte of the object this extent starts at; equal to the sum of the lengths before it.
    #[prost(uint64, tag = "5")]
    pub object_offset: u64,
    /// The byte of the chunk this extent starts at. A paged extent starts on a page boundary; a
    /// log extent starts at zero.
    #[prost(uint64, tag = "6")]
    pub chunk_offset: u64,
    #[prost(uint64, tag = "7")]
    pub length: u64,
    /// `CHUNK_FLAG_*`.
    #[prost(uint32, tag = "8")]
    pub flags: u32,
    /// Paged only: SHA-256 over the concatenation of the SHA-256 of each page of the extent, in
    /// page order. For a one-page extent that is a hash of the page digest, not of the bytes.
    #[prost(bytes = "vec", tag = "9")]
    pub digest: Vec<u8>,
    /// Log only: CRC-32C over the sealed chunk bytes; zero unless sealed.
    #[prost(fixed32, tag = "10")]
    pub footer_crc: u32,
    /// Log only: SHA-256 over the sealed chunk bytes. Present exactly when
    /// `CHUNK_FLAG_FOOTER_SHA256` is set.
    #[prost(bytes = "vec", tag = "11")]
    pub footer_sha256: Vec<u8>,
}

impl ChunkExtent {
    /// Whether the extent's pages are erasure-coded rather than copied to every member.
    pub fn is_erasure_coded(&self) -> bool {
        self.flags & CHUNK_FLAG_ERASURE_CODED != 0
    }

    /// The stripe unit of an erasure-coded extent, in bytes; `None` for a replicated one.
    pub fn erasure_unit_bytes(&self) -> Option<u64> {
        let shift = (self.flags & ERASURE_UNIT_MASK) >> ERASURE_UNIT_SHIFT_AT;
        // an extent that was never validated may carry any shift: no panic, just no unit
        (self.is_erasure_coded() && ERASURE_UNIT_SHIFTS.contains(&shift)).then(|| 1u64 << shift)
    }

    /// The pages of the allocation this paged extent covers: the first page index and the count.
    pub fn pages(&self, page_bytes: u64) -> Result<(u64, u64), ObjectError> {
        if self.kind != CHUNK_KIND_PAGED || page_bytes == 0 || self.chunk_offset % page_bytes != 0 {
            return Err(invalid("an extent that is not a run of whole pages has no pages"));
        }
        let end = self
            .chunk_offset
            .checked_add(self.length)
            .ok_or_else(|| invalid("chunk extent overflow"))?;
        Ok((self.chunk_offset / page_bytes, end.div_ceil(page_bytes) - self.chunk_offset / page_bytes))
    }
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct ChunkManifest {
    #[prost(uint32, tag = "1")]
    pub format_version: u32,
    #[prost(string, tag = "2")]
    pub bucket: String,
    #[prost(string, tag = "3")]
    pub key: String,
    #[prost(uint64, tag = "4")]
    pub generation: u64,
    #[prost(uint64, tag = "5")]
    pub length: u64,
    #[prost(message, repeated, tag = "6")]
    pub extents: Vec<ChunkExtent>,
    #[prost(bool, tag = "7")]
    pub deleted: bool,
    /// The kind of every extent of this object; zero for a deleted object.
    #[prost(uint32, tag = "8")]
    pub kind: u32,
    /// The size of a page of this object's paged extents; zero for a log object and for a
    /// deleted object. Recorded per object so that a change of the default never reinterprets
    /// an extent that already exists.
    #[prost(uint64, tag = "9")]
    pub page_bytes: u64,
    /// The media type the object was written with; empty when none was given.
    #[prost(string, tag = "10")]
    pub content_type: String,
    /// User metadata (`x-amz-meta-*`), keys lower-cased.
    #[prost(btree_map = "string, string", tag = "11")]
    pub user_metadata: std::collections::BTreeMap<String, String>,
    /// The object's tags.
    #[prost(btree_map = "string, string", tag = "12")]
    pub tags: std::collections::BTreeMap<String, String>,
    /// Object-lock retention mode ([`RETENTION_GOVERNANCE`] or [`RETENTION_COMPLIANCE`]); zero for none.
    #[prost(uint32, tag = "13")]
    pub retention_mode: u32,
    /// The time, in milliseconds since the epoch, before which a locked object may not be overwritten or deleted.
    #[prost(uint64, tag = "14")]
    pub retain_until_ms: u64,
    /// A legal hold: the object may not be overwritten or deleted until it is released.
    #[prost(bool, tag = "15")]
    pub legal_hold: bool,
    /// When this generation's data was written, in milliseconds since the epoch; zero when it was not recorded.
    #[prost(uint64, tag = "16")]
    pub modified_ms: u64,
    /// The storage class the object was moved to; empty for the standard one.
    #[prost(string, tag = "17")]
    pub storage_class: String,
    /// The time until which a restore keeps the object readable from a colder class; zero when none was asked.
    #[prost(uint64, tag = "18")]
    pub restore_until_ms: u64,
    /// Version 2 only: durable object and per-member storage initialization identities.
    #[prost(message, optional, tag = "19")]
    pub initialized_log: Option<crate::initialized_log_manifest::InitializedLogManifest>,
}

pub use crate::bucket_config::{RETENTION_COMPLIANCE, RETENTION_GOVERNANCE};
/// The most tags and user-metadata bytes an object carries.
pub const MAX_OBJECT_TAGS: usize = 10;
pub const MAX_USER_METADATA_BYTES: usize = 2048;
const MAX_CONTENT_TYPE_BYTES: usize = 256;

/// What an object carries besides its bytes. A new write names them; an update changes them without moving data.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChunkAttributes {
    pub content_type: String,
    pub user_metadata: std::collections::BTreeMap<String, String>,
    pub tags: std::collections::BTreeMap<String, String>,
    pub retention_mode: u32,
    pub retain_until_ms: u64,
    pub legal_hold: bool,
    /// When the data was written; zero asks the client that publishes to stamp its own clock.
    pub modified_ms: u64,
    pub storage_class: String,
    pub restore_until_ms: u64,
}

impl ChunkAttributes {
    /// The attributes `manifest` carries.
    pub fn of(manifest: &ChunkManifest) -> Self {
        Self {
            content_type: manifest.content_type.clone(),
            user_metadata: manifest.user_metadata.clone(),
            tags: manifest.tags.clone(),
            retention_mode: manifest.retention_mode,
            retain_until_ms: manifest.retain_until_ms,
            legal_hold: manifest.legal_hold,
            modified_ms: manifest.modified_ms,
            storage_class: manifest.storage_class.clone(),
            restore_until_ms: manifest.restore_until_ms,
        }
    }

    /// Put these attributes on `manifest`.
    pub fn put_on(&self, manifest: &mut ChunkManifest) {
        manifest.content_type = self.content_type.clone();
        manifest.user_metadata = self.user_metadata.clone();
        manifest.tags = self.tags.clone();
        manifest.retention_mode = self.retention_mode;
        manifest.retain_until_ms = self.retain_until_ms;
        manifest.legal_hold = self.legal_hold;
        manifest.modified_ms = self.modified_ms;
        manifest.storage_class = self.storage_class.clone();
        manifest.restore_until_ms = self.restore_until_ms;
    }
}

impl ChunkAttributes {
    /// Whether an object carrying these may not be overwritten or deleted at `now_ms`: under a legal hold, or inside a
    /// retention period. A GOVERNANCE retention may be bypassed by a caller that says so; a COMPLIANCE retention and
    /// a legal hold may not.
    pub fn locked_at(&self, now_ms: u64, bypass_governance: bool) -> bool {
        if self.legal_hold {
            return true;
        }
        if self.retain_until_ms > now_ms {
            return match self.retention_mode {
                RETENTION_COMPLIANCE => true,
                RETENTION_GOVERNANCE => !bypass_governance,
                _ => false,
            };
        }
        false
    }
}

impl ChunkManifest {
    /// Validate a single tail and its binding against a validated empty native
    /// stage header. The records have been normalized to start at offset zero.
    pub(crate) fn validate_staged_tail(
        &self,
        extent: &ChunkExtent,
        binding: &crate::initialized_log_manifest::InitializedChunk,
    ) -> Result<(), ObjectError> {
        use prost::encoding::{encoded_len_varint, key_len, message, uint64};
        let log = self.initialized_log.as_ref()
            .ok_or_else(|| invalid("chunk manifest lacks its initialized LOG header"))?;
        debug_assert!(self.extents.is_empty() && self.length == 0 && log.chunks.is_empty());
        // Adding the binding also changes the enclosing log's length prefix.
        let old_log_len = log.encoded_len();
        let new_log_len = old_log_len + message::encoded_len(2, binding);
        let length_field = if extent.length == 0 { 0 } else { uint64::encoded_len(5, &extent.length) };
        let encoded_len = self.encoded_len() - message::encoded_len(19, log)
            + key_len(19) + encoded_len_varint(new_log_len as u64) + new_log_len
            + length_field + message::encoded_len(6, extent);
        if encoded_len > MAX_CHUNK_MANIFEST {
            return Err(invalid("invalid chunk manifest version, generation or size"));
        }
        crate::initialized_log_manifest::InitializedLogManifest::validate_chunks(
            self.format_version,
            std::slice::from_ref(binding),
        )?;
        ChunkId::new(extent.volume_id, extent.chunk_id)?;
        if !group_ok(&extent.group) || extent.kind != self.kind || extent.object_offset != 0 || !log_extent_ok(extent, true) {
            return Err(invalid("invalid chunk extent ordering, identity or bounds"));
        }
        Ok(())
    }

    pub(crate) fn same_attributes(&self, other: &Self) -> bool {
        self.content_type == other.content_type
            && self.user_metadata == other.user_metadata
            && self.tags == other.tags
            && self.retention_mode == other.retention_mode
            && self.retain_until_ms == other.retain_until_ms
            && self.legal_hold == other.legal_hold
            && self.modified_ms == other.modified_ms
            && self.storage_class == other.storage_class
            && self.restore_until_ms == other.restore_until_ms
    }

    /// [`ChunkAttributes::locked_at`] for a live object; a tombstone is never locked.
    pub fn locked_at(&self, now_ms: u64, bypass_governance: bool) -> bool {
        !self.deleted && ChunkAttributes::of(self).locked_at(now_ms, bypass_governance)
    }
}

fn invalid(message: &str) -> ObjectError {
    ObjectError::Corruption(message.into())
}

fn group_ok(group: &str) -> bool {
    !group.is_empty() && group.len() <= 128 && group.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

/// The pages a paged extent occupies in its allocation: its data pages, and one more, the digest
/// page, when it has more than one (see `chunk_integrity`). `None` when the arithmetic overflows.
fn stored_pages(extent: &ChunkExtent, page_bytes: u64) -> Option<(u64, u64)> {
    let first = extent.chunk_offset / page_bytes;
    let data = extent.chunk_offset.checked_add(extent.length)?.div_ceil(page_bytes).checked_sub(first)?;
    let stored = if data > 1 { data.checked_add(1)? } else { data };
    Some((first, stored))
}

fn paged_extent_ok(extent: &ChunkExtent, page_bytes: u64) -> bool {
    let Some((first, stored)) = stored_pages(extent, page_bytes) else { return false };
    extent.length != 0
        && paged_flags_ok(extent.flags, page_bytes)
        && extent.footer_crc == 0
        && extent.footer_sha256.is_empty()
        && extent.digest.len() == 32
        && extent.chunk_offset % page_bytes == 0
        && first.checked_add(stored).is_some_and(|end| end <= PAGES_PER_ALLOCATION)
}

/// A paged extent is sealed; it may also be erasure-coded, in which case the flags carry a valid
/// stripe unit and the page holds a whole number of stripe groups (so a page is never split
/// across a group boundary).
fn paged_flags_ok(flags: u32, page_bytes: u64) -> bool {
    if flags == CHUNK_FLAG_SEALED {
        return true;
    }
    let shift = (flags & ERASURE_UNIT_MASK) >> ERASURE_UNIT_SHIFT_AT;
    flags & !(ERASURE_UNIT_MASK) == CHUNK_FLAG_SEALED | CHUNK_FLAG_ERASURE_CODED
        && ERASURE_UNIT_SHIFTS.contains(&shift)
        && page_bytes % (ERASURE_DATA_UNITS << shift) == 0
}

fn log_extent_ok(extent: &ChunkExtent, is_last: bool) -> bool {
    let sealed = extent.flags & CHUNK_FLAG_SEALED != 0;
    let tail = extent.flags & CHUNK_FLAG_TAIL != 0;
    extent.chunk_offset == 0
        && extent.digest.is_empty()
        && extent.length <= MAX_LOG_CHUNK_LENGTH
        && extent.flags & !(CHUNK_FLAG_SEALED | CHUNK_FLAG_TAIL | CHUNK_FLAG_FOOTER_SHA256) == 0
        && !(sealed && tail)
        // only the last chunk may still be open, and only an open chunk may be empty
        && (is_last || sealed)
        && (extent.length != 0 || tail)
        && (extent.footer_crc == 0 || sealed)
        && (extent.flags & CHUNK_FLAG_FOOTER_SHA256 != 0) == (extent.footer_sha256.len() == 32)
        && (extent.footer_sha256.is_empty() || sealed)
}

impl ChunkManifest {
    /// Whether any extent is erasure-coded.
    pub fn has_erasure_coded_extent(&self) -> bool {
        self.extents.iter().any(ChunkExtent::is_erasure_coded)
    }

    fn carries_attributes(&self) -> bool {
        !self.content_type.is_empty()
            || !self.user_metadata.is_empty()
            || !self.tags.is_empty()
            || self.retention_mode != 0
            || self.retain_until_ms != 0
            || self.legal_hold
            || self.modified_ms != 0
            || !self.storage_class.is_empty()
            || self.restore_until_ms != 0
    }

    fn validate_attributes(&self) -> Result<(), ObjectError> {
        let metadata_bytes: usize = self.user_metadata.iter().map(|(k, v)| k.len() + v.len()).sum();
        if self.content_type.len() > MAX_CONTENT_TYPE_BYTES
            || self.storage_class.len() > 32
            || metadata_bytes > MAX_USER_METADATA_BYTES
            || self.tags.len() > MAX_OBJECT_TAGS
            || self.tags.iter().any(|(k, v)| k.is_empty() || k.len() > 128 || v.len() > 256)
            || self.user_metadata.keys().any(|k| k.is_empty())
        {
            return Err(invalid("an object's content type, metadata or tags are out of bounds"));
        }
        if !matches!(self.retention_mode, 0 | RETENTION_GOVERNANCE | RETENTION_COMPLIANCE) || (self.retention_mode == 0) != (self.retain_until_ms == 0) {
            return Err(invalid("an object's retention names a mode and a time together"));
        }
        Ok(())
    }

    pub fn object_id(&self) -> ObjectId {
        ObjectId::new(&self.bucket, &self.key)
    }

    pub fn validate(&self) -> Result<(), ObjectError> {
        crate::validate_bucket(&self.bucket)?;
        crate::validate_key(&self.key)?;
        if !matches!(self.format_version, CHUNK_MANIFEST_FORMAT | crate::initialized_log_manifest::CHUNK_MANIFEST_INITIALIZED_FORMAT | crate::initialized_log_manifest::CHUNK_MANIFEST_PHYSICAL_FORMAT)
            || self.generation == 0
            || self.extents.len() > MAX_CHUNK_EXTENTS
            || self.encoded_len() > MAX_CHUNK_MANIFEST
        {
            return Err(invalid("invalid chunk manifest version, generation or size"));
        }
        match (&self.initialized_log, self.format_version) {
            (None, CHUNK_MANIFEST_FORMAT) => {}
            (Some(initialized), crate::initialized_log_manifest::CHUNK_MANIFEST_INITIALIZED_FORMAT | crate::initialized_log_manifest::CHUNK_MANIFEST_PHYSICAL_FORMAT) => initialized.validate_for(self)?,
            _ => return Err(invalid("chunk manifest initialization fields do not match its version")),
        }
        if self.deleted {
            if self.length != 0 || !self.extents.is_empty() || self.kind != 0 || self.page_bytes != 0 || self.carries_attributes() {
                return Err(invalid("deleted chunk manifest contains data"));
            }
            return Ok(());
        }
        self.validate_attributes()?;
        let page_bytes = match self.kind {
            CHUNK_KIND_PAGED if (1..=MAX_PAGE_BYTES).contains(&self.page_bytes) => self.page_bytes,
            CHUNK_KIND_LOG if self.page_bytes == 0 => 1,
            _ => return Err(invalid("invalid chunk manifest kind or page size")),
        };
        let mut offset = 0u64;
        // (group, volume, chunk, first page, end page): the pages of one chunk may belong to
        // several extents of one object, but to no two of them at once
        type Run<'a> = (&'a str, u64, u64, u64, u64);
        let run_of = |position: usize| {
            let extent = &self.extents[position];
            let (first, end) = if self.kind == CHUNK_KIND_PAGED {
                let (first, stored) = stored_pages(extent, page_bytes)
                    .expect("a paged extent that passed its shape check has pages");
                (first, first + stored)
            } else {
                (0, 1)
            };
            (extent.group.as_str(), extent.volume_id, extent.chunk_id, first, end)
        };
        let overlaps = |left: Run<'_>, right: Run<'_>| {
            (left.0, left.1, left.2) == (right.0, right.1, right.2) && right.3 < left.4
        };
        let mut previous = None;
        let mut ordered = true;
        let mut overlapping = false;
        for (position, extent) in self.extents.iter().enumerate() {
            ChunkId::new(extent.volume_id, extent.chunk_id)?;
            let shape_ok = match self.kind {
                CHUNK_KIND_PAGED => paged_extent_ok(extent, page_bytes),
                _ => log_extent_ok(extent, position + 1 == self.extents.len()),
            };
            if !group_ok(&extent.group) || extent.kind != self.kind || extent.object_offset != offset || !shape_ok {
                return Err(invalid("invalid chunk extent ordering, identity or bounds"));
            }
            if ordered && self.extents.len() > 1 {
                let run = run_of(position);
                if let Some(prior) = previous {
                    ordered = prior <= run;
                    overlapping |= ordered && overlaps(prior, run);
                }
                previous = Some(run);
            }
            offset = offset.checked_add(extent.length).ok_or_else(|| invalid("object length overflow"))?;
        }
        if offset != self.length {
            return Err(invalid("chunk extents do not cover the object length"));
        }
        // Physically ordered extents can be checked as we walk them. Other manifests are
        // valid too, so sort their runs before checking neighbors.
        if !ordered && !overlapping {
            let mut runs: Vec<_> = (0..self.extents.len()).map(run_of).collect();
            runs.sort_unstable();
            overlapping = runs.windows(2).any(|pair| overlaps(pair[0], pair[1]));
        }
        if overlapping {
            return Err(invalid("chunk extents overlap the same pages"));
        }
        Ok(())
    }

    #[cfg(feature = "meta-server")]
    pub(crate) fn framed_len(&self) -> Result<usize, ObjectError> {
        self.validate()?;
        Ok(MAGIC.len() + self.encoded_len() + std::mem::size_of::<u64>())
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ObjectError> {
        let mut bytes = Vec::new();
        self.encode_framed(&mut bytes)?;
        Ok(bytes)
    }

    pub(crate) fn encode_framed(&self, bytes: &mut Vec<u8>) -> Result<(), ObjectError> {
        self.validate()?;
        frame_into(MAGIC, self, MAX_CHUNK_MANIFEST, bytes)
    }

    /// The catalog checks manifest structure before installing a version.
    pub(crate) fn validated_digest(&self) -> Result<[u8; 32], ObjectError> {
        crate::object_manifest::framed_sha256(MAGIC, self, MAX_CHUNK_MANIFEST)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ObjectError> {
        let value: Self = unframe(MAGIC, bytes, MAX_CHUNK_MANIFEST)?;
        value.validate()?;
        Ok(value)
    }
}

#[cfg(test)]
#[path = "chunk_manifest_tests.rs"]
mod tests;
