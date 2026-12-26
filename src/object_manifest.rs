// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Binary object extents and conditional publication state. Node wiring is separate.
use crate::{ChunkId, ObjectError, ObjectId};
use prost::Message;
use std::sync::Arc;
const MAX_MANIFEST: usize = 1024 * 1024;

/// A multiply-and-rotate hasher for the page-uniqueness sets in manifest validation. The keys
/// are small and bounded (at most 4096 per manifest), nothing is stored or sent from it, and
/// the default hasher's resistance to crafted collisions is not worth its cost here: a
/// pathological set costs at most 4096 squared comparisons.
#[derive(Default)]
struct PageHasher(u64);
impl std::hash::Hasher for PageHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks(8) {
            let mut word = 0u64;
            for (index, byte) in chunk.iter().enumerate() {
                word |= u64::from(*byte) << (8 * index);
            }
            self.write_u64(word ^ ((chunk.len() as u64) << 56));
        }
    }
    fn write_u64(&mut self, value: u64) {
        self.0 = (self.0.rotate_left(5) ^ value).wrapping_mul(0x517c_c1b7_2722_0a95);
    }
}
type PageSet<K> = std::collections::HashSet<K, std::hash::BuildHasherDefault<PageHasher>>;
const MAX_SNAPSHOT: usize = 64 * 1024 * 1024;
/// The catalog image holds the stored manifests and nothing else.
const CATALOG_FORMAT_VERSION: u32 = 5;
/// The most objects a catalog image may hold. This is the CEILING: restore refuses a bigger image and
/// `apply` refuses to grow past it, on every voter alike, so it can never differ between replicas.
pub const MAX_OBJECTS: usize = 100_000;

/// The limit on creating a NEW object, configured per metaserver process and enforced ONLY where the
/// leader decides a publication (admission, before the proposal). It is never read at apply or restore:
/// a voter with a lower value would otherwise refuse an outcome the group had already committed and
/// diverge. Between 1 and [`MAX_OBJECTS`]; a leader change with different values only changes which
/// creates are admitted.
static ADMISSION_CAP: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(MAX_OBJECTS);

#[cfg(test)]
thread_local! {
    static TEST_ADMISSION_CAP: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// Keys under these prefixes ("bucket/key-prefix") are declared NEVER REUSED: nobody creates a key twice, and
/// no create of one can arrive late (after its delete). Only for those keys may a delete drop its tombstone
/// (`placement_outcome`, `forget`), and only when the cluster has raised `FEATURE_FORGET_PREFIX`. Empty by
/// default: nothing is ever forgotten. Per metaserver process and read ONLY where the leader decides a delete,
/// never at apply or restore, so voters configured differently cannot diverge.
static FORGET_PREFIXES: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

#[cfg(test)]
thread_local! {
    static TEST_FORGET_PREFIXES: std::cell::RefCell<Option<Vec<String>>> = const { std::cell::RefCell::new(None) };
}

/// Set the never-reused prefixes of this process.
pub fn set_forget_prefixes(prefixes: Vec<String>) {
    *FORGET_PREFIXES.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = prefixes;
}

/// Whether `bucket`/`key` lies under a configured never-reused prefix.
pub fn forget_prefix_matches(bucket: &str, key: &str) -> bool {
    let name = format!("{bucket}/{key}");
    #[cfg(test)]
    {
        if let Some(found) = TEST_FORGET_PREFIXES.with(|cell| {
            cell.borrow().as_ref().map(|prefixes| prefixes.iter().any(|prefix| name.starts_with(prefix.as_str())))
        }) {
            return found;
        }
    }
    FORGET_PREFIXES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .iter()
        .any(|prefix| name.starts_with(prefix.as_str()))
}

/// Run `body` with this thread's never-reused prefixes set to `prefixes` (tests only).
#[cfg(test)]
pub(crate) fn with_forget_prefixes<T>(prefixes: &[&str], body: impl FnOnce() -> T) -> T {
    let before = TEST_FORGET_PREFIXES.with(|cell| cell.replace(Some(prefixes.iter().map(|p| p.to_string()).collect())));
    let result = body();
    TEST_FORGET_PREFIXES.with(|cell| *cell.borrow_mut() = before);
    result
}

/// Set the admission limit of this process; returns the value in force (clamped into `1..=MAX_OBJECTS`).
pub fn set_admission_cap(cap: usize) -> usize {
    let cap = cap.clamp(1, MAX_OBJECTS);
    ADMISSION_CAP.store(cap, std::sync::atomic::Ordering::Relaxed);
    cap
}

/// The limit a leader applies when it decides the creation of a new object.
pub fn admission_cap() -> usize {
    #[cfg(test)]
    {
        if let Some(cap) = TEST_ADMISSION_CAP.with(|cell| cell.get()) {
            return cap;
        }
    }
    ADMISSION_CAP.load(std::sync::atomic::Ordering::Relaxed)
}

/// Run `body` with this thread's admission limit set to `cap` (tests only).
#[cfg(test)]
pub(crate) fn with_admission_cap<T>(cap: usize, body: impl FnOnce() -> T) -> T {
    let before = TEST_ADMISSION_CAP.with(|cell| cell.replace(Some(cap)));
    let result = body();
    TEST_ADMISSION_CAP.with(|cell| cell.set(before));
    result
}

/// The refusal of a create the catalog has no room for. An `InvalidArgument` with a fixed start, so
/// that it survives the metadata wire (the metaserver sends `error.to_string()`, which adds the
/// variant's "invalid argument: " prefix, and the client rebuilds an `InvalidArgument` from that).
pub(crate) fn catalog_full(limit: usize) -> ObjectError {
    ObjectError::InvalidArgument(format!(
        "catalog full: the metadata group already names {limit} objects (the configured limit); \
         remove objects or raise MATRIXOBJECT_METASERVER_MAX_OBJECTS up to {MAX_OBJECTS}"
    ))
}

/// The refusal of a publication whose catalog image would pass the snapshot bound.
pub(crate) fn catalog_image_too_large() -> ObjectError {
    ObjectError::InvalidArgument(format!(
        "catalog image too large: this publication would take the metadata catalog image past its {MAX_SNAPSHOT} byte bound"
    ))
}

/// True for a refusal that says the catalog has no room (object count or image size), however many
/// times the "invalid argument: " prefix was added on its way here. It is permanent until the state
/// changes: not a 503, not unconfirmed, not to be retried.
pub fn catalog_full_refusal(error: &ObjectError) -> bool {
    let ObjectError::InvalidArgument(message) = error else {
        return false;
    };
    let mut bare = message.as_str();
    while let Some(rest) = bare.strip_prefix("invalid argument: ") {
        bare = rest;
    }
    bare.starts_with("catalog full: ") || bare.starts_with("catalog image too large: ")
}

/// The (volume, chunk) that the raft index of an entry names. The pages of an allocation and the
/// chunk a log chunk grant opens are both named by this, after the index of the entry that creates
/// them, so no two of them can be equal: a chunk id IS the index of one entry, and an entry
/// creates either an allocation or a grant.
pub fn chunk_identity_of_index(index: u64) -> (u64, u64) {
    (index >> 32, index & 0xffff_ffff)
}

/// The volume bit that marks a chunk a writer named itself. THE TWO CHUNK ID SPACES ARE PARTITIONED ON THE
/// VOLUME ID: a chunk the metadata log names has volume `index >> 32` below this bit; a chunk a writer
/// draws has it set. (Expressed on the raft index, the log's names run out at index 2^63.)
pub const WRITER_NAMED_VOLUME_BIT: u64 = 0x8000_0000;

/// Refuse a change that would be committed at raft index `next_index` if that index would name a chunk
/// in the writer-named volume space. The leader decides this before it proposes, so the refusal reaches the
/// writer as an error; a committed entry is never re-judged on replay. Unreachable in practice (2^63
/// entries), but a refusal is what a log at the edge of its id space must say.
pub fn check_log_index_names_a_log_volume(next_index: u64) -> Result<(), ObjectError> {
    if chunk_identity_of_index(next_index).0 >= WRITER_NAMED_VOLUME_BIT {
        return Err(ObjectError::PreconditionFailed(
            "the chunk ids the metadata log names are exhausted: the rest belong to writers".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod writer_named_id_space_tests {
    use super::*;
    #[test]
    fn the_log_and_the_writers_name_chunks_in_disjoint_volume_ranges_and_the_log_refuses_at_the_boundary() {
        // the last index whose volume is below the bit, and the first whose volume has it
        let last_ok = (WRITER_NAMED_VOLUME_BIT << 32) - 1;
        assert_eq!(chunk_identity_of_index(last_ok), (WRITER_NAMED_VOLUME_BIT - 1, 0xffff_ffff));
        assert_eq!(chunk_identity_of_index(last_ok + 1), (WRITER_NAMED_VOLUME_BIT, 0));
        for index in [0u64, 1, u32::MAX as u64, 1 << 32, (1 << 62) + 12345, last_ok] {
            assert!(check_log_index_names_a_log_volume(index).is_ok(), "index {index}");
            assert_eq!(chunk_identity_of_index(index).0 & WRITER_NAMED_VOLUME_BIT, 0, "index {index}");
        }
        for index in [last_ok + 1, last_ok + 2, 1 << 63, u64::MAX] {
            assert!(matches!(check_log_index_names_a_log_volume(index), Err(ObjectError::PreconditionFailed(_))), "index {index}");
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash, Message)]
pub struct ObjectExtent {
    #[prost(string, tag = "1")]
    pub group: String,
    #[prost(uint64, tag = "2")]
    pub volume_id: u64,
    #[prost(uint64, tag = "3")]
    pub chunk_id: u64,
    #[prost(uint64, tag = "4")]
    pub page_index: u64,
    #[prost(uint64, tag = "5")]
    pub object_offset: u64,
    #[prost(uint64, tag = "6")]
    pub page_offset: u64,
    #[prost(uint64, tag = "7")]
    pub length: u64,
    #[prost(uint64, tag = "8")]
    pub write_sequence: u64,
    #[prost(fixed64, tag = "9")]
    pub data_checksum: u64,
    /// Empty on manifests written before authenticated extent reads.
    #[prost(bytes = "vec", tag = "10")]
    pub data_sha256: Vec<u8>,
    /// `EXTENT_KIND_PAGE` (0, absent on the wire) or `EXTENT_KIND_LOG_CHUNK`. Only a format 3
    /// manifest may hold a log-chunk extent; earlier readers reject the field as unknown.
    #[prost(uint32, tag = "11")]
    pub kind: u32,
    /// `EXTENT_FLAG_SEALED` / `EXTENT_FLAG_TAIL`; zero for a page extent.
    #[prost(uint32, tag = "12")]
    pub flags: u32,
    /// CRC-32C over the sealed chunk bytes; zero unless the extent is sealed.
    #[prost(fixed32, tag = "13")]
    pub footer_crc: u32,
    /// SHA-256 over the sealed chunk bytes, computed once at seal. Present exactly when
    /// `EXTENT_FLAG_FOOTER_SHA256` is set (it can be switched off by configuration).
    #[prost(bytes = "vec", tag = "14")]
    pub footer_sha256: Vec<u8>,
}
/// A manifest whose extents may name log chunks (a byte range of one chunk) as well as pages.
pub const MANIFEST_FORMAT_CHUNKED: u32 = 3;
pub const EXTENT_KIND_PAGE: u32 = 0;
/// One entry covers the object bytes held by a whole log chunk: `page_index` and `page_offset`
/// are zero and `length` is the chunk's length when it was last recorded.
pub const EXTENT_KIND_LOG_CHUNK: u32 = 1;
/// The chunk's length is final.
pub const EXTENT_FLAG_SEALED: u32 = 1;
/// The chunk is still being written: `length` is a lower bound. Only the last entry may carry it.
pub const EXTENT_FLAG_TAIL: u32 = 2;
/// `footer_sha256` is recorded (requires `EXTENT_FLAG_SEALED`).
pub const EXTENT_FLAG_FOOTER_SHA256: u32 = 4;
const MAX_PAGE_EXTENT_END: u64 = 256 * 1024 * 1024;
const MAX_LOG_CHUNK_LENGTH: u64 = 512 * 1024 * 1024;
/// Whether `format_version` is one this build reads.
fn known_format(version: u32) -> bool {
    (1..=MANIFEST_FORMAT_CHUNKED).contains(&version)
}
/// The per-extent shape rules that depend only on the extent and the manifest version.
fn extent_shape_ok(version: u32, extent: &ObjectExtent) -> bool {
    match (version, extent.kind) {
        (1 | 2 | 3, EXTENT_KIND_PAGE) => {
            extent.flags == 0
                && extent.footer_crc == 0
                && extent.footer_sha256.is_empty()
                && match version {
                    1 => extent.data_sha256.is_empty(),
                    _ => extent.data_sha256.len() == 32,
                }
                && extent
                    .page_offset
                    .checked_add(extent.length)
                    .is_some_and(|n| n <= MAX_PAGE_EXTENT_END)
        }
        (MANIFEST_FORMAT_CHUNKED, EXTENT_KIND_LOG_CHUNK) => {
            extent.page_index == 0
                && extent.page_offset == 0
                && extent.data_checksum == 0
                && extent.data_sha256.is_empty()
                && extent.length <= MAX_LOG_CHUNK_LENGTH
                && extent.flags & !(EXTENT_FLAG_SEALED | EXTENT_FLAG_TAIL | EXTENT_FLAG_FOOTER_SHA256) == 0
                && extent.flags & (EXTENT_FLAG_SEALED | EXTENT_FLAG_TAIL) != EXTENT_FLAG_SEALED | EXTENT_FLAG_TAIL
                && (extent.footer_crc == 0 || extent.flags & EXTENT_FLAG_SEALED != 0)
                && (extent.flags & EXTENT_FLAG_FOOTER_SHA256 != 0) == (extent.footer_sha256.len() == 32)
                && (extent.footer_sha256.is_empty() || extent.flags & EXTENT_FLAG_SEALED != 0)
        }
        _ => false,
    }
}
/// Whether this build may PUBLISH a format 3 manifest. Readers accept it first; the writers are
/// enabled in a later change, once every node reads it.
const EMIT_CHUNKED_MANIFESTS: bool = false;
fn refuse_unemitted_format(manifest: &ObjectManifest) -> Result<(), ObjectError> {
    if manifest.format_version == MANIFEST_FORMAT_CHUNKED && !EMIT_CHUNKED_MANIFESTS {
        return Err(ObjectError::InvalidArgument(
            "chunk-granular manifests are not published by this build".into(),
        ));
    }
    Ok(())
}
/// A log chunk that has just been granted holds no byte yet: its entry is the last one, still
/// being written (`EXTENT_FLAG_TAIL`), and its length is zero. Nothing else may be empty.
fn empty_tail_extent(extent: &ObjectExtent) -> bool {
    extent.kind == EXTENT_KIND_LOG_CHUNK && extent.flags & EXTENT_FLAG_TAIL != 0 && extent.length == 0
}
/// The ordering rules between extents: page extents come first, then log chunks, and only the
/// last extent may be unsealed. `after_chunk` is whether a log chunk precedes this extent.
fn extent_order_ok(extent: &ObjectExtent, after_chunk: bool, is_last: bool) -> bool {
    match extent.kind {
        EXTENT_KIND_PAGE => !after_chunk,
        _ => is_last || extent.flags & EXTENT_FLAG_SEALED != 0,
    }
}
#[derive(Clone, PartialEq, Eq, Hash, Message)]
pub struct ObjectManifest {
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
    pub extents: Vec<ObjectExtent>,
    #[prost(bool, tag = "7")]
    pub deleted: bool,
}
fn invalid(message: &str) -> ObjectError {
    ObjectError::Corruption(message.into())
}
#[cfg(test)]
thread_local! {
    static VALIDATE_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
#[cfg(all(test, feature = "metadata-consensus"))]
thread_local! {
    static RANGE_EXTENTS_CHECKED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
impl ObjectManifest {
    pub fn object_id(&self) -> ObjectId {
        ObjectId::new(self.bucket.clone(), self.key.clone())
    }
    pub fn validate(&self) -> Result<(), ObjectError> {
        #[cfg(test)]
        VALIDATE_CALLS.with(|calls| calls.set(calls.get() + 1));
        crate::validate_bucket(&self.bucket)?;
        crate::validate_key(&self.key)?;
        if !known_format(self.format_version)
            || self.generation == 0
            || self.extents.len() > 4096
            || self.encoded_len() > MAX_MANIFEST
        {
            return Err(invalid(
                "invalid object manifest version, generation or size",
            ));
        }
        if self.deleted && (self.length != 0 || !self.extents.is_empty()) {
            return Err(invalid("deleted object manifest contains data"));
        }
        let mut offset = 0u64;
        let mut pages = PageSet::with_capacity_and_hasher(self.extents.len(), Default::default());
        let mut after_chunk = false;
        for (position, extent) in self.extents.iter().enumerate() {
            if !extent_order_ok(extent, after_chunk, position + 1 == self.extents.len()) {
                return Err(invalid("invalid object extent ordering, identity or bounds"));
            }
            after_chunk |= extent.kind == EXTENT_KIND_LOG_CHUNK;
            ChunkId::new(extent.volume_id, extent.chunk_id)?;
            if extent.group.is_empty()
                || extent.group.len() > 128
                || !extent
                    .group
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
                || (extent.length == 0 && !empty_tail_extent(extent))
                || extent.write_sequence == 0
                || !extent_shape_ok(self.format_version, extent)
                || extent.object_offset != offset
                || !pages.insert((
                    &extent.group,
                    extent.volume_id,
                    extent.chunk_id,
                    extent.page_index,
                ))
            {
                return Err(invalid(
                    "invalid object extent ordering, identity or bounds",
                ));
            }
            offset = offset
                .checked_add(extent.length)
                .ok_or_else(|| invalid("object length overflow"))?;
        }
        if offset != self.length {
            return Err(invalid("object extents do not cover its length"));
        }
        Ok(())
    }
    /// Validate `self` when its extents are exactly the first extents of `after`, which the
    /// caller has validated. Every per-extent rule then already holds for `self` (it is a prefix
    /// of a valid extent list), so only the header and the covered length are left to check.
    /// Equivalent to `validate` for such a pair.
    pub(crate) fn validate_as_prefix_of(&self, after: &ObjectManifest) -> Result<(), ObjectError> {
        self.validate_as_prefix_of_sized(after, true)
    }
    /// `validate_as_prefix_of`; with `check_size` false the encoded size is not measured, for a
    /// caller that has bounded the size of `after` (which holds every extent of `self`).
    fn validate_as_prefix_of_sized(&self, after: &ObjectManifest, check_size: bool) -> Result<(), ObjectError> {
        crate::validate_bucket(&self.bucket)?;
        crate::validate_key(&self.key)?;
        let kept = self.extents.len();
        if !known_format(self.format_version)
            || self.generation == 0
            || kept > 4096
            || kept > after.extents.len()
        {
            return Err(invalid(
                "invalid object manifest version, generation or size",
            ));
        }
        if self.deleted && (self.length != 0 || !self.extents.is_empty()) {
            return Err(invalid("deleted object manifest contains data"));
        }
        let covered = if kept == after.extents.len() {
            after.length
        } else {
            after.extents[kept].object_offset
        };
        if covered != self.length {
            return Err(invalid("object extents do not cover its length"));
        }
        if check_size && self.encoded_len() > MAX_MANIFEST {
            return Err(invalid(
                "invalid object manifest version, generation or size",
            ));
        }
        Ok(())
    }
    pub fn to_bytes(&self) -> Result<Vec<u8>, ObjectError> {
        self.validate()?;
        frame(b"MOMF", self, MAX_MANIFEST)
    }
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ObjectError> {
        let value: Self = unframe(b"MOMF", bytes, MAX_MANIFEST)?;
        value.validate()?;
        Ok(value)
    }
}
/// A decided publication, including the complete expected prior value.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct ManifestOutcome {
    #[prost(uint32, tag = "1")]
    pub format_version: u32,
    #[prost(message, optional, tag = "2")]
    pub before: Option<ObjectManifest>,
    #[prost(message, optional, tag = "3")]
    pub after: Option<ObjectManifest>,
}
impl ManifestOutcome {
    pub fn decide(
        before: Option<ObjectManifest>,
        after: ObjectManifest,
    ) -> Result<Self, ObjectError> {
        refuse_unemitted_format(&after)?;
        let value = Self {
            format_version: 1,
            before,
            after: Some(after),
        };
        value.validate()?;
        Ok(value)
    }
    /// The decision of a publication that may carry a format 3 manifest. Only the commands of
    /// `log_chunk_commands` call this, and they refuse unless the cluster has raised
    /// `FEATURE_CHUNK_MANIFEST`; every other writer still goes through `decide`, which refuses.
    pub(crate) fn decide_chunked(before: Option<ObjectManifest>, after: ObjectManifest) -> Result<Self, ObjectError> {
        let value = Self { format_version: 1, before, after: Some(after) };
        value.validate()?;
        Ok(value)
    }
    pub(crate) fn validate(&self) -> Result<(), ObjectError> {
        if self.format_version != 1 {
            return Err(invalid("manifest outcome version mismatch"));
        }
        let after = self
            .after
            .as_ref()
            .ok_or_else(|| invalid("manifest outcome has no resulting state"))?;
        after.validate()?;
        let generation = if let Some(before) = &self.before {
            if before.format_version == after.format_version && after.extents.starts_with(&before.extents) {
                before.validate_as_prefix_of(after)?;
            } else {
                before.validate()?;
            }
            if before.object_id() != after.object_id() {
                return Err(invalid("manifest outcome changes object identity"));
            }
            before
                .generation
                .checked_add(1)
                .ok_or_else(|| invalid("manifest generation exhausted"))?
        } else {
            1
        };
        if after.generation != generation {
            return Err(invalid("manifest outcome generation is not consecutive"));
        }
        Ok(())
    }
    pub fn to_bytes(&self) -> Result<Vec<u8>, ObjectError> {
        self.validate()?;
        frame(b"MOMO", self, 2 * MAX_MANIFEST + 128)
    }
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ObjectError> {
        let value: Self = unframe(b"MOMO", bytes, 2 * MAX_MANIFEST + 128)?;
        value.validate()?;
        Ok(value)
    }
}
#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub struct ManifestCatalog {
    // Captures share the ordered tree; mutations copy only the changed path.
    objects: imbl::OrdMap<ObjectId, Arc<ManifestEntry>>,
    body_bytes: usize,
    // Tombstones retain every generation advance. Rebuild this sum on restore;
    // 100,000 retained u64 generations fit without overflow in u128.
    revision: u128,
}
/// Immutable catalog value shared by snapshots and speculative undo.
#[derive(Debug)]
pub(crate) struct ManifestEntry {
    manifest: crate::extent_list::StoredManifest,
    encoded_bytes: usize,
}
impl PartialEq for ManifestEntry {
    fn eq(&self, other: &Self) -> bool {
        self.manifest == other.manifest && self.encoded_bytes == other.encoded_bytes
    }
}
impl Eq for ManifestEntry {}
impl ManifestEntry {
    fn new(manifest: ObjectManifest) -> Self {
        let manifest = crate::extent_list::StoredManifest::from_manifest(manifest);
        let encoded_bytes = framed_size(manifest.encoded_len());
        Self { manifest, encoded_bytes }
    }
}
impl std::ops::Deref for ManifestEntry {
    type Target = crate::extent_list::StoredManifest;
    fn deref(&self) -> &crate::extent_list::StoredManifest { &self.manifest }
}
impl crate::extent_list::StoredManifest {
}
fn entry_size(value: &impl Message) -> usize {
    framed_size(value.encoded_len())
}
/// The bytes a message of `size` takes as one length-prefixed record of the catalog image.
fn framed_size(size: usize) -> usize {
    let mut remaining = size;
    let mut delimiter = 1;
    while remaining >= 128 {
        delimiter += 1;
        remaining >>= 7;
    }
    1 + delimiter + size
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct ManifestListRequest {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(string, tag = "2")]
    pub bucket: String,
    #[prost(string, tag = "3")]
    pub after: String,
    #[prost(uint32, tag = "4")]
    pub limit: u32,
    #[prost(bytes = "vec", tag = "5")]
    pub expected_revision: Vec<u8>,
    #[prost(string, tag = "6")]
    pub after_bucket: String,
}
impl ManifestListRequest {
    pub(crate) fn validate(&self) -> Result<(), ObjectError> {
        if self.version == 3 {
            if !self.bucket.is_empty() || self.after_bucket.is_empty() != self.after.is_empty() {
                return Err(invalid("invalid global manifest cursor"));
            }
            if !self.after_bucket.is_empty() { crate::validate_bucket(&self.after_bucket)?; }
        } else {
            crate::validate_bucket(&self.bucket)?;
            if !self.after_bucket.is_empty() { return Err(invalid("unexpected manifest cursor bucket")); }
        }
        if !self.after.is_empty() { crate::validate_key(&self.after)?; }
        if !(1..=3).contains(&self.version) || !(1..=32).contains(&self.limit)
            || (self.version == 1 && !self.expected_revision.is_empty())
            || (!self.expected_revision.is_empty() && self.expected_revision.len() != 16) {
            return Err(invalid("invalid manifest listing bounds"));
        }
        Ok(())
    }
    pub(crate) fn from_payload(bytes: &[u8]) -> Result<Self, ObjectError> {
        if bytes.len() > 65536 { return Err(invalid("manifest listing request too large")); }
        let value = Self::decode(bytes).map_err(|_| invalid("invalid manifest listing protobuf"))?;
        value.validate()?;
        if value.encode_to_vec() != bytes { return Err(invalid("noncanonical manifest listing")); }
        Ok(value)
    }
}
#[derive(Clone, PartialEq, Eq, Message)]
pub struct ManifestSummary {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(uint64, tag = "2")]
    pub generation: u64,
    #[prost(uint64, tag = "3")]
    pub length: u64,
    #[prost(bool, tag = "4")]
    pub deleted: bool,
    #[prost(string, tag = "5")]
    pub bucket: String,
}
#[derive(Clone, PartialEq, Eq, Message)]
pub struct ManifestListPage {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(string, tag = "2")]
    pub bucket: String,
    #[prost(message, repeated, tag = "3")]
    pub entries: Vec<ManifestSummary>,
    #[prost(bool, tag = "4")]
    pub has_more: bool,
    #[prost(bytes = "vec", tag = "5")]
    pub revision: Vec<u8>,
}
impl ManifestListPage {
    pub(crate) fn from_payload(bytes: &[u8]) -> Result<Self, ObjectError> {
        if bytes.len() > 262144 { return Err(invalid("manifest listing reply too large")); }
        let value = Self::decode(bytes).map_err(|_| invalid("invalid manifest listing reply"))?;
        if value.version == 3 {
            if !value.bucket.is_empty() { return Err(invalid("unexpected global page bucket")); }
        } else { crate::validate_bucket(&value.bucket)?; }
        if !(1..=3).contains(&value.version) || value.entries.len() > 32
            || (value.version == 1 && !value.revision.is_empty())
            || (value.version >= 2 && value.revision.len() != 16)
            || (value.has_more && value.entries.is_empty())
            || value.entries.windows(2).any(|pair| if value.version == 3 {
                (&pair[0].bucket, &pair[0].key) >= (&pair[1].bucket, &pair[1].key)
            } else { pair[0].key >= pair[1].key })
        { return Err(invalid("invalid manifest listing reply bounds or order")); }
        for entry in &value.entries {
            if value.version == 3 { crate::validate_bucket(&entry.bucket)?; }
            else if !entry.bucket.is_empty() { return Err(invalid("unexpected manifest summary bucket")); }
            crate::validate_key(&entry.key)?;
            if entry.generation == 0 || (entry.deleted && entry.length != 0) {
                return Err(invalid("invalid manifest summary"));
            }
        }
        if value.encode_to_vec() != bytes { return Err(invalid("noncanonical manifest listing reply")); }
        Ok(value)
    }
}
#[derive(Clone, PartialEq, Message)]
struct CatalogImage {
    #[prost(uint32, tag = "1")]
    format_version: u32,
    #[prost(message, repeated, tag = "2")]
    objects: Vec<ObjectManifest>,
}
impl ManifestCatalog {
    fn header_size(&self) -> usize { 2 }
    #[cfg(feature = "metadata-consensus")]
    pub(crate) fn restore_entry_arc(&mut self, id: ObjectId, previous: Option<Arc<ManifestEntry>>) {
        let previous_bytes = previous.as_ref().map_or(0, |entry| entry.encoded_bytes);
        let previous_generation = previous.as_ref().map_or(0, |entry| u128::from(entry.generation));
        let current = if let Some(previous) = previous {
            self.objects.insert(id, previous)
        } else { self.objects.remove(&id) };
        if let Some(current) = current {
            self.revision -= u128::from(current.generation);
            self.body_bytes -= current.encoded_bytes;
        }
        self.revision += previous_generation;
        self.body_bytes += previous_bytes;
    }
    pub(crate) fn encoded_size(&self) -> usize {
        self.body_bytes + self.header_size() + 12
    }

    pub fn is_empty(&self) -> bool {
        self.objects.is_empty()
    }
    pub fn len(&self) -> usize {
        self.objects.len()
    }

    /// Drop the entry of `id` the way `restore_entry_arc` does when it removes one: `revision` is the sum of
    /// the generations of the entries present (it is rebuilt that way on restore), so removing an entry
    /// subtracts its generation, and `body_bytes` drops by its encoded size.
    pub(crate) fn forget_entry(&mut self, id: &ObjectId) {
        if let Some(entry) = self.objects.remove(id) {
            self.revision -= u128::from(entry.manifest.generation);
            self.body_bytes -= entry.encoded_bytes;
        }
    }

    /// Includes tombstones so a recreation must name the deleted generation.
    pub(crate) fn get(&self, id: &ObjectId) -> Option<&crate::extent_list::StoredManifest> {
        self.objects.get(id).map(|entry| &entry.manifest)
    }
    /// Whether the catalog holds exactly `expected` (or nothing, when `expected` is `None`).
    pub(crate) fn matches_expected(&self, id: &ObjectId, expected: Option<&ObjectManifest>) -> bool {
        match (self.get(id), expected) {
            (Some(stored), Some(expected)) => stored.matches(expected),
            (None, None) => true,
            _ => false,
        }
    }
    /// A copy of the stored manifest as the protobuf message: O(extents).
    pub fn get_manifest(&self, id: &ObjectId) -> Option<ObjectManifest> {
        self.objects.get(id).map(|entry| entry.manifest.to_manifest())
    }
    #[cfg(feature = "metadata-consensus")]
    pub(crate) fn entry_arc(&self, id: &ObjectId) -> Option<Arc<ManifestEntry>> {
        self.objects.get(id).cloned()
    }
    /// Compare before touching state. An identical already-applied outcome is a no-op.
    pub(crate) fn check_outcome(
        &self,
        outcome: &ManifestOutcome,
    ) -> Result<Option<usize>, ObjectError> {
        self.check_outcome_with_admission(outcome)
    }
    pub(crate) fn check_outcome_with_admission(
        &self, outcome: &ManifestOutcome,
    ) -> Result<Option<usize>, ObjectError> {
        outcome.validate()?;
        self.check_validated_outcome_with_admission(outcome)
    }
    /// `check_outcome_with_admission` for an outcome the caller has validated in full.
    pub(crate) fn check_validated_outcome_with_admission(
        &self, outcome: &ManifestOutcome,
    ) -> Result<Option<usize>, ObjectError> {
        let after = outcome.after.as_ref().unwrap();
        let id = after.object_id();
        let current = self.get(&id);
        if current.is_some_and(|stored| stored.matches(after)) {
            return Ok(None);
        }
        if !self.matches_expected(&id, outcome.before.as_ref()) {
            return Err(ObjectError::PreconditionFailed(
                "object manifest changed before publication".into(),
            ));
        }
        if current.is_none() && self.objects.len() >= MAX_OBJECTS {
            return Err(invalid("manifest catalog exceeds object bound"));
        }
        let body_bytes = self.body_bytes - self.objects.get(&id).map_or(0, |entry| entry.encoded_bytes) + entry_size(after);
        if body_bytes > MAX_SNAPSHOT - self.header_size() {
            return Err(catalog_image_too_large());
        }
        Ok(Some(body_bytes))
    }
    pub fn apply(&mut self, outcome: &ManifestOutcome) -> Result<bool, ObjectError> {
        let Some(body_bytes) = self.check_outcome(outcome)? else {
            return Ok(false);
        };
        self.commit_checked_manifest(outcome, body_bytes);
        Ok(true)
    }
    pub(crate) fn commit_checked_manifest(&mut self, outcome: &ManifestOutcome, body_bytes: usize) {
        let after = outcome.after.as_ref().unwrap();
        let id = after.object_id();
        let old_bytes = self.objects.get(&id).map_or(0, |entry| entry.encoded_bytes);
        let encoded_bytes = body_bytes - (self.body_bytes - old_bytes);
        self.objects.insert(id, Arc::new(ManifestEntry {
            manifest: crate::extent_list::StoredManifest::from_ref(after),
            encoded_bytes,
        }));
        self.revision += 1;
        self.body_bytes = body_bytes;
    }
    /// Visit the unchanged catalog frame with scratch bounded by its largest record.
    /// Callback errors stop output immediately, including before the checksum trailer.
    pub(crate) fn visit_encoded<E>(
        &self,
        emit: &mut impl FnMut(&[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut checksum = 0xcbf29ce484222325u64;
        let mut body = |bytes: &[u8]| {
            checksum = bytes.iter().fold(checksum, |h, byte| {
                (h ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
            });
            emit(bytes)
        };
        body(b"MOMC")?;
        body(&[8, CATALOG_FORMAT_VERSION as u8])?;
        let mut scratch = Vec::new();
        for entry in self.objects.values() {
            scratch.clear();
            scratch.push(18);
            prost::encoding::encode_varint(entry.manifest.encoded_len() as u64, &mut scratch);
            entry.manifest.encode_into(&mut scratch);
            body(&scratch)?;
        }
        drop(body);
        emit(&checksum.to_le_bytes())
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ObjectError> {
        let size = self.encoded_size();
        if size > MAX_SNAPSHOT + 12 {
            return Err(invalid("manifest encoding exceeds size bound"));
        }
        let mut bytes = Vec::with_capacity(size);
        self.visit_encoded(&mut |part| {
            bytes.extend_from_slice(part);
            Ok::<(), std::convert::Infallible>(())
        }).unwrap();
        debug_assert_eq!(bytes.len(), size);
        Ok(bytes)
    }
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ObjectError> {
        let image: CatalogImage = unframe(b"MOMC", bytes, MAX_SNAPSHOT)?;
        if image.format_version != CATALOG_FORMAT_VERSION || image.objects.len() > MAX_OBJECTS {
            return Err(invalid("manifest catalog version or count mismatch"));
        }
        let mut result = Self::default();
        let mut previous = None;
        for value in image.objects {
            value.validate()?;
            let id = value.object_id();
            if previous.as_ref().is_some_and(|p| p >= &id) {
                return Err(invalid("manifest catalog is not strictly ordered"));
            }
            previous = Some(id.clone());
            let entry = ManifestEntry::new(value);
            result.body_bytes += entry.encoded_bytes;
            result.revision += u128::from(entry.generation);
            result.objects.insert(id, Arc::new(entry));
        }
        Ok(result)
    }
}
fn digest(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf29ce484222325, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x100000001b3)
    })
}
pub(crate) fn frame<T: Message>(magic: &[u8; 4], value: &T, limit: usize) -> Result<Vec<u8>, ObjectError> {
    let mut bytes = Vec::new();
    frame_into(magic, value, limit, &mut bytes)?;
    Ok(bytes)
}

pub(crate) fn frame_into<T: Message>(
    magic: &[u8; 4],
    value: &T,
    limit: usize,
    bytes: &mut Vec<u8>,
) -> Result<(), ObjectError> {
    let encoded_len = value.encoded_len();
    if encoded_len > limit {
        return Err(invalid("manifest encoding exceeds size bound"));
    }
    bytes.clear();
    bytes.reserve_exact(encoded_len + 12);
    bytes.extend_from_slice(magic);
    value
        .encode(&mut *bytes)
        .map_err(|_| invalid("manifest encode failed"))?;
    bytes.extend_from_slice(&digest(bytes).to_le_bytes());
    Ok(())
}
/// Hash the same canonical frame as `frame`, using stack storage for small values.
pub(crate) fn framed_sha256(
    magic: &[u8; 4],
    value: &impl Message,
    limit: usize,
) -> Result<[u8; 32], ObjectError> {
    let mut inline = [0; 1024];
    let len = value.encoded_len();
    if len > limit {
        return Err(invalid("manifest encoding exceeds size bound"));
    }
    if len > inline.len() - 12 {
        return Ok(crate::chunk_integrity::sha256(&frame(magic, value, limit)?));
    }
    let end = 4 + len;
    inline[..4].copy_from_slice(magic);
    value.encode(&mut &mut inline[4..end])
        .map_err(|_| invalid("manifest encode failed"))?;
    let checksum = digest(&inline[..end]).to_le_bytes();
    inline[end..end + 8].copy_from_slice(&checksum);
    Ok(crate::chunk_integrity::sha256(&inline[..end + 8]))
}

pub(crate) fn unframe<T: Message + Default>(
    magic: &[u8; 4],
    bytes: &[u8],
    limit: usize,
) -> Result<T, ObjectError> {
    if bytes.len() < 12 || bytes.len() > limit + 12 || &bytes[..4] != magic {
        return Err(invalid("manifest envelope size or magic mismatch"));
    }
    let end = bytes.len() - 8;
    if digest(&bytes[..end]).to_le_bytes() != bytes[end..] {
        return Err(invalid("manifest checksum mismatch"));
    }
    let value =
        T::decode(&bytes[4..end]).map_err(|_| invalid("manifest protobuf decode failed"))?;
    if value.encode_to_vec() != bytes[4..end] {
        return Err(invalid("manifest protobuf is not canonical"));
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    include!("manifest_catalog_sharing_tests.rs");
    #[test]
    fn framed_sha256_matches_serialized_envelope_at_stack_boundary() {
        #[derive(Clone, PartialEq, Message)]
        struct Payload {
            #[prost(bytes = "vec", tag = "1")]
            body: Vec<u8>,
        }
        let magic = b"MOCM";
        for size in [0, 1008, 1009, 1010, 1011, 4096] {
            let value = Payload { body: vec![7; size] };
            let limit = value.encoded_len();
            let encoded = frame(magic, &value, limit).unwrap();
            assert_eq!(framed_sha256(magic, &value, limit).unwrap(),
                crate::chunk_integrity::sha256(&encoded));
            if limit != 0 {
                assert!(framed_sha256(magic, &value, limit - 1).is_err());
            }
        }
    }

    fn sized_manifest(count: usize) -> ObjectManifest {
        ObjectManifest {
            format_version: 2,
            bucket: "bucket".into(),
            key: "key".into(),
            generation: 1,
            length: count as u64,
            extents: (0..count)
                .map(|index| ObjectExtent {
                    group: "group".into(),
                    chunk_id: index as u64 + 1,
                    object_offset: index as u64,
                    length: 1,
                    write_sequence: 1,
                    data_sha256: vec![1; 32],
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }
    /// What `ManifestOutcome::validate` decided before prior manifests were validated as
    /// prefixes: both manifests in full.
    fn full_outcome_validation(outcome: &ManifestOutcome) -> bool {
        if outcome.format_version != 1 {
            return false;
        }
        let Some(after) = &outcome.after else { return false };
        if after.validate().is_err() {
            return false;
        }
        let generation = if let Some(before) = &outcome.before {
            if before.validate().is_err() || before.object_id() != after.object_id() {
                return false;
            }
            match before.generation.checked_add(1) {
                Some(value) => value,
                None => return false,
            }
        } else {
            1
        };
        after.generation == generation
    }
    #[test]
    fn outcome_validation_agrees_with_validating_both_manifests_in_full() {
        let mut checked = 0;
        for count in [0usize, 1, 2, 40] {
            for added in [1usize, 3] {
                let before = sized_manifest(count);
                let mut after = sized_manifest(count + added);
                after.generation = 2;
                for extent in &mut after.extents[count..] {
                    extent.chunk_id += 10_000;
                }
                let changes: Vec<(&str, Box<dyn Fn(&mut ObjectManifest, &mut ObjectManifest)>)> = vec![
                    ("none", Box::new(|_, _| {})),
                    ("before length", Box::new(|b, _| b.length += 1)),
                    ("before length down", Box::new(|b, _| b.length = b.length.saturating_sub(1))),
                    ("before generation zero", Box::new(|b, _| b.generation = 0)),
                    ("before generation max", Box::new(|b, _| b.generation = u64::MAX)),
                    ("before deleted", Box::new(|b, _| b.deleted = true)),
                    ("before bucket", Box::new(|b, _| b.bucket = "other".into())),
                    ("before key", Box::new(|b, _| b.key = "bad key ".into())),
                    ("before version", Box::new(|b, _| b.format_version = 3)),
                    ("before version one", Box::new(|b, _| b.format_version = 1)),
                    ("before extent", Box::new(|b, _| if let Some(e) = b.extents.last_mut() { e.length += 1 })),
                    ("before drops an extent", Box::new(|b, _| { b.extents.pop(); })),
                    ("after generation", Box::new(|_, a| a.generation = 5)),
                    ("after length", Box::new(|_, a| a.length += 1)),
                    ("after prefix extent", Box::new(|_, a| if let Some(e) = a.extents.first_mut() { e.data_sha256[0] ^= 1 })),
                    ("after duplicate page", Box::new(move |_, a| {
                        let last = a.extents.len() - 1;
                        a.extents[last].chunk_id = a.extents[0].chunk_id;
                    })),
                ];
                for (name, change) in changes {
                    let (mut b, mut a) = (before.clone(), after.clone());
                    change(&mut b, &mut a);
                    let outcome = ManifestOutcome { format_version: 1, before: Some(b), after: Some(a) };
                    assert_eq!(
                        outcome.validate().is_ok(),
                        full_outcome_validation(&outcome),
                        "{name} ({count}+{added})"
                    );
                    checked += 1;
                }
            }
        }
        assert!(checked > 100);
    }
    #[test]
    fn the_page_hasher_spreads_sequential_pages_and_validation_still_refuses_repeats() {
        use std::hash::BuildHasher;
        let build = std::hash::BuildHasherDefault::<PageHasher>::default();
        let hashes: std::collections::HashSet<u64> = (0..4096u64)
            .map(|index| build.hash_one(("group-a", 0u64, index + 1, 0u64)))
            .collect();
        assert!(hashes.len() >= 4090, "only {} distinct hashes for 4096 pages", hashes.len());
        let largest = sized_manifest(4096);
        assert!(largest.validate().is_ok());
        for position in [1usize, 17, 2047, 4095] {
            let mut repeated = sized_manifest(4096);
            let first = repeated.extents[0].clone();
            repeated.extents[position].chunk_id = first.chunk_id;
            repeated.extents[position].page_index = first.page_index;
            assert!(repeated.validate().is_err(), "repeat at {position}");
        }
    }
    fn manifest(generation: u64) -> ObjectManifest {
        ObjectManifest {
            format_version: 1,
            bucket: "bucket".into(),
            key: "object".into(),
            generation,
            length: 4,
            deleted: false,
            extents: vec![ObjectExtent {
                group: "group-a".into(),
                volume_id: 1,
                chunk_id: generation,
                page_index: 0,
                object_offset: 0,
                page_offset: 0,
                length: 4,
                write_sequence: 1,
                data_checksum: 42,
                data_sha256: Vec::new(), ..Default::default()
            }],
        }
    }
    #[test]
    fn binary_manifest_roundtrip_checks_layout_and_corruption() {
        let original = manifest(1);
        let bytes = original.to_bytes().unwrap();
        assert_eq!(ObjectManifest::from_bytes(&bytes).unwrap(), original);
        let mut authenticated = original.clone();
        authenticated.format_version = 2;
        authenticated.extents[0].data_sha256 = vec![7; 32];
        assert_eq!(
            ObjectManifest::from_bytes(&authenticated.to_bytes().unwrap()).unwrap(),
            authenticated
        );
        authenticated.extents[0].data_sha256.pop();
        assert!(authenticated.validate().is_err());
        authenticated.extents[0].data_sha256.clear();
        assert!(authenticated.validate().is_err());
        authenticated.format_version = 1;
        authenticated.extents[0].data_sha256 = vec![7; 32];
        assert!(authenticated.validate().is_err());
        for end in 0..bytes.len() {
            assert!(ObjectManifest::from_bytes(&bytes[..end]).is_err());
        }
        for index in 0..bytes.len() {
            let mut bad = bytes.clone();
            bad[index] ^= 1;
            assert!(ObjectManifest::from_bytes(&bad).is_err());
        }
        let mut bad = original.clone();
        bad.extents[0].object_offset = 1;
        assert!(bad.validate().is_err());
        bad = original.clone();
        bad.extents[0].page_offset = u64::MAX;
        assert!(bad.validate().is_err());
        bad = original.clone();
        bad.extents[0].write_sequence = 0;
        assert!(bad.validate().is_err());
        bad = original.clone();
        let mut duplicate = bad.extents[0].clone();
        duplicate.object_offset = 4;
        bad.extents.push(duplicate);
        bad.length = 8;
        assert!(bad.validate().is_err());
        bad = original.clone();
        bad.deleted = true;
        assert!(bad.validate().is_err());
        bad = original;
        bad.extents.clear();
        bad.length = 0;
        bad.validate().unwrap();
    }
    #[test]
    fn manifest_publication_fences_stale_writers_and_deleted_generations() {
        let one = manifest(1);
        let two = manifest(2);
        let create = ManifestOutcome::decide(None, one.clone()).unwrap();
        let mut catalog = ManifestCatalog::default();
        assert!(catalog.apply(&create).unwrap());
        assert!(!catalog
            .apply(&ManifestOutcome::from_bytes(&create.to_bytes().unwrap()).unwrap())
            .unwrap());
        let replace = ManifestOutcome::decide(Some(one.clone()), two.clone()).unwrap();
        catalog.apply(&replace).unwrap();
        let saved = catalog.clone();
        assert!(catalog.apply(&create).is_err());
        assert_eq!(catalog, saved);
        let mut deleted = two.clone();
        deleted.generation = 3;
        deleted.deleted = true;
        deleted.length = 0;
        deleted.extents.clear();
        catalog
            .apply(&ManifestOutcome::decide(Some(two.clone()), deleted.clone()).unwrap())
            .unwrap();
        assert!(catalog.apply(&replace).is_err());
        let recreated = manifest(4);
        catalog
            .apply(&ManifestOutcome::decide(Some(deleted), recreated.clone()).unwrap())
            .unwrap();
        assert_eq!(catalog.get_manifest(&one.object_id()), Some(recreated.clone()));
        assert!(ManifestOutcome::decide(None, two).is_err());
        let mut wrong = manifest(5);
        wrong.key = "other".into();
        assert!(ManifestOutcome::decide(Some(recreated), wrong).is_err());
    }
    #[test]
    fn manifest_catalog_snapshot_and_outcome_suffix_restore_identical_state() {
        let mut catalog = ManifestCatalog::default();
        let one = manifest(1);
        catalog
            .apply(&ManifestOutcome::decide(None, one.clone()).unwrap())
            .unwrap();
        let snapshot = catalog.to_bytes().unwrap();
        let next = ManifestOutcome::decide(Some(one), manifest(2)).unwrap();
        let journal = next.to_bytes().unwrap();
        catalog.apply(&next).unwrap();
        let mut reopened = ManifestCatalog::from_bytes(&snapshot).unwrap();
        reopened
            .apply(&ManifestOutcome::from_bytes(&journal).unwrap())
            .unwrap();
        assert_eq!(reopened, catalog);
        let before = reopened.clone();
        let mut malformed = next;
        malformed.after.as_mut().unwrap().generation = 99;
        assert!(reopened.apply(&malformed).is_err());
        assert_eq!(reopened, before);
        let duplicate = CatalogImage {
            format_version: CATALOG_FORMAT_VERSION,
            objects: vec![manifest(1), manifest(1)],

        };
        assert!(
            ManifestCatalog::from_bytes(&frame(b"MOMC", &duplicate, MAX_SNAPSHOT).unwrap())
                .is_err()
        );
    }
    #[test]
    fn manifest_codec_rejects_unknown_fields_and_enforces_version_and_bounds() {
        let original = manifest(1);
        let mut encoded = original.encode_to_vec();
        encoded.extend_from_slice(&[0xa0, 0x06, 0x01]); // unknown field 100
        let mut bytes = b"MOMF".to_vec();
        bytes.extend(encoded);
        bytes.extend_from_slice(&digest(&bytes).to_le_bytes());
        assert!(ObjectManifest::from_bytes(&bytes).is_err());
        let mut bad = original.clone();
        bad.format_version = 2;
        assert!(bad.to_bytes().is_err());
        bad = original.clone();
        bad.extents[0].length = 256 * 1024 * 1024 + 1;
        bad.length = bad.extents[0].length;
        assert!(bad.validate().is_err());
        bad = original.clone();
        bad.extents = vec![bad.extents[0].clone(); 4097];
        assert!(bad.validate().is_err());
        bad = original;
        bad.generation = u64::MAX;
        assert!(ManifestOutcome::decide(Some(bad.clone()), bad).is_err());
        assert!(ManifestCatalog::from_bytes(&vec![0; MAX_SNAPSHOT + 13]).is_err());
    }
    #[test]
    fn manifest_publication_keeps_the_catalog_checkpointable_at_capacity() {
        let mut catalog = ManifestCatalog::default();
        let padding = "x".repeat(4000);
        let mut refused = false;
        for i in 0..20_000 {
            let mut value = manifest(1);
            value.key = format!("{i:05}-{padding}");
            value.length = 0;
            value.extents.clear();
            let outcome = ManifestOutcome::decide(None, value.clone()).unwrap();
            let count = catalog.objects.len();
            let size = catalog.body_bytes;
            if catalog.apply(&outcome).is_err() {
                assert_eq!(catalog.objects.len(), count);
                assert_eq!(catalog.body_bytes, size);
                assert!(catalog.get(&value.object_id()).is_none());
                refused = true;
                break;
            }
        }
        assert!(refused);
        let snapshot = catalog.to_bytes().unwrap();
        assert_eq!(snapshot.len(), catalog.body_bytes + 2 + 12);
        assert!(snapshot.len() <= MAX_SNAPSHOT + 12);
        // Restoring the largest accepted state must remain possible.
        assert_eq!(ManifestCatalog::from_bytes(&snapshot).unwrap(), catalog);
    }
    #[test]
    fn full_manifest_catalog_replays_and_recovers_without_losing_capacity_fences() {
        use crate::placement_outcome::PlacementOutcome;
        use crate::{MatrixMetaService, MetaSnapshot};
        fn value(index: usize, generation: u64, deleted: bool) -> ObjectManifest {
            ObjectManifest {
                format_version: 1,
                bucket: "capacity".into(),
                key: format!("object-{index:06}"),
                generation,
                length: 0,
                extents: vec![],
                deleted,
            }
        }
        fn publish(
            left: &mut MatrixMetaService,
            right: &mut MatrixMetaService,
            outcome: ManifestOutcome,
        ) {
            let decided = PlacementOutcome::publish_manifest(left, outcome, 0).unwrap();
            let bytes = decided.to_payload().unwrap();
            decided.apply(left).unwrap();
            PlacementOutcome::from_payload(&bytes)
                .unwrap()
                .apply(right)
                .unwrap();
        }
        let began = std::time::Instant::now();
        let mut service = MatrixMetaService::new();
        let mut replayed = MatrixMetaService::new();
        for index in 0..MAX_OBJECTS {
            publish(
                &mut service,
                &mut replayed,
                ManifestOutcome::decide(None, value(index, 1, false)).unwrap(),
            );
        }
        assert_eq!(service.object_manifests.len(), MAX_OBJECTS);
        assert_eq!(service.placements.len(), MAX_OBJECTS);
        let extra = value(MAX_OBJECTS, 1, false);
        let overflow = ManifestOutcome::decide(None, extra.clone()).unwrap();
        assert!(PlacementOutcome::publish_manifest(&service, overflow.clone(), 0).is_err());
        // A structurally valid decoded outcome must enforce the same limit during
        // replay, before changing either the catalog or its paired placement.
        let mut unchecked =
            PlacementOutcome::publish_manifest(&MatrixMetaService::new(), overflow.clone(), 0)
                .unwrap();
        unchecked.before_index = service.placement_commit_index;
        unchecked.after_index = unchecked.before_index + 1;
        let unchecked = PlacementOutcome::from_payload(&unchecked.to_payload().unwrap()).unwrap();
        let before = service.export_snapshot();
        assert!(unchecked.apply(&mut service).is_err());
        // Keep failures bounded instead of printing 100,000 complete entries.
        assert!(
            service.export_snapshot() == before,
            "rejected replay changed metadata"
        );
        drop(before);
        assert!(
            service.export_snapshot() == replayed.export_snapshot(),
            "binary replay diverged at capacity"
        );
        assert!(service.object_manifests.get(&extra.object_id()).is_none());
        assert!(!service.placements.contains_key(&extra.object_id()));
        for index in [0, MAX_OBJECTS / 2, MAX_OBJECTS - 1] {
            publish(
                &mut service,
                &mut replayed,
                ManifestOutcome::decide(Some(value(index, 1, false)), value(index, 2, true))
                    .unwrap(),
            );
        }
        assert_eq!(service.object_manifests.len(), MAX_OBJECTS);
        assert!(PlacementOutcome::publish_manifest(&service, overflow.clone(), 0).is_err());
        let snapshot = service.export_snapshot();
        assert!(
            snapshot == replayed.export_snapshot(),
            "tombstone replay diverged at capacity"
        );
        let bytes = snapshot.to_bytes().unwrap();
        let streamed = MetaSnapshot::read_from(&mut bytes.as_slice(), bytes.len() as u64).unwrap();
        assert!(streamed == snapshot, "streamed snapshot changed metadata");
        assert!(
            MetaSnapshot::from_bytes(&bytes).unwrap() == snapshot,
            "decoded snapshot changed metadata"
        );
        let mut restored = MatrixMetaService::new();
        restored.install_placement_roster(&streamed).unwrap();
        restored.install_snapshot(streamed).unwrap();
        assert!(
            restored.export_snapshot() == snapshot,
            "installed snapshot changed metadata"
        );
        assert!(PlacementOutcome::publish_manifest(&restored, overflow, 0).is_err());
        for index in [0, MAX_OBJECTS / 2, MAX_OBJECTS - 1] {
            // Deletion keeps the slot and generation fence even across recovery.
            assert!(PlacementOutcome::publish_manifest(
                &restored,
                ManifestOutcome::decide(None, value(index, 1, false)).unwrap(),
                0
            )
            .is_err());
            publish(
                &mut restored,
                &mut replayed,
                ManifestOutcome::decide(Some(value(index, 2, true)), value(index, 3, false))
                    .unwrap(),
            );
        }
        assert_eq!(restored.object_manifests.len(), MAX_OBJECTS);
        assert_eq!(restored.placements.len(), MAX_OBJECTS);
        assert!(
            restored.export_snapshot() == replayed.export_snapshot(),
            "recreation after recovery diverged"
        );
        println!(
            "MANIFEST_CAPACITY objects={} snapshot_bytes={} elapsed_ms={}",
            MAX_OBJECTS,
            bytes.len(),
            began.elapsed().as_millis()
        );
    }

    #[test]
    fn metadata_manifest_snapshot_preserves_tombstones_and_invalidates_cached_exports() {
        use crate::{MatrixMetaService, MetaSnapshot};
        let mut service = MatrixMetaService::new();
        service.next_commit_index = 2;
        let empty = service.export_snapshot();
        let old = empty.to_bytes().unwrap();
        assert_eq!(&old[8..19], b"MOSRSMETA18");
        assert_eq!(MetaSnapshot::from_bytes(&old).unwrap(), empty);
        let cached = service.export_snapshot_chunk(0, 32).unwrap();
        assert!(!cached.eof);
        let fingerprint = service.metadata_state_fingerprint();
        let create = ManifestOutcome::decide(None, manifest(1)).unwrap();
        service.object_manifests.apply(&create).unwrap();
        assert_ne!(service.metadata_state_fingerprint(), fingerprint);
        let next = service.export_snapshot_chunk(0, 32).unwrap();
        assert_ne!(next.full_checksum, cached.full_checksum);
        let live = service.export_snapshot();
        let live_bytes = live.to_bytes().unwrap();
        assert_eq!(MetaSnapshot::from_bytes(&live_bytes).unwrap(), live);
        assert_eq!(
            MetaSnapshot::read_from(&mut live_bytes.as_slice(), live_bytes.len() as u64).unwrap(),
            live
        );
        let mut stale_checksum = empty;
        stale_checksum.object_manifests = live.object_manifests.clone();
        assert!(stale_checksum.validate().is_err());
        let mut deleted = manifest(2);
        deleted.deleted = true;
        deleted.length = 0;
        deleted.extents.clear();
        service
            .object_manifests
            .apply(&ManifestOutcome::decide(Some(manifest(1)), deleted.clone()).unwrap())
            .unwrap();
        let snapshot = service.export_snapshot();
        let bytes = snapshot.to_bytes().unwrap();
        assert_eq!(&bytes[8..19], b"MOSRSMETA19");
        assert_eq!(MetaSnapshot::from_bytes(&bytes).unwrap(), snapshot);
        assert_eq!(
            MetaSnapshot::read_from(&mut bytes.as_slice(), bytes.len() as u64).unwrap(),
            snapshot
        );
        for cut in [0, 18, bytes.len() / 2, bytes.len() - 1] {
            assert!(MetaSnapshot::from_bytes(&bytes[..cut]).is_err());
            assert!(MetaSnapshot::read_from(&mut &bytes[..cut], bytes.len() as u64).is_err());
        }
        let mut damaged = bytes.clone();
        let offset = damaged.windows(4).position(|w| w == b"MOMC").unwrap();
        let mut oversized = bytes.clone();
        oversized[offset - 8..offset].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(MetaSnapshot::from_bytes(&oversized).is_err());
        assert!(
            MetaSnapshot::read_from(&mut oversized.as_slice(), oversized.len() as u64).is_err()
        );
        damaged[offset + 4] ^= 1;
        assert!(MetaSnapshot::from_bytes(&damaged).is_err());
        assert!(MetaSnapshot::read_from(&mut damaged.as_slice(), damaged.len() as u64).is_err());
        let mut restored = MatrixMetaService::new();
        restored.install_snapshot(snapshot).unwrap();
        assert_eq!(restored.object_manifests, service.object_manifests);
        assert!(restored.object_manifests.apply(&create).is_err());
        restored
            .object_manifests
            .apply(&ManifestOutcome::decide(Some(deleted), manifest(3)).unwrap())
            .unwrap();
        assert_eq!(
            restored.object_manifests.get_manifest(&manifest(3).object_id()),
            Some(manifest(3).clone())
        );
    }
}

#[cfg(test)]
mod catalog_full_tests {
    use super::*;

    /// The refusal is recognised however many "invalid argument: " prefixes it collected on its way
    /// (the variant's Display adds one at the metaserver and again at every wrapper that formats it),
    /// and only by its start: a message that mentions the words, another variant, or an unrelated
    /// refusal is not it.
    #[test]
    fn a_catalog_full_refusal_is_recognised_through_any_number_of_display_prefixes() {
        let full = catalog_full(8);
        let image = catalog_image_too_large();
        assert!(catalog_full_refusal(&full) && catalog_full_refusal(&image));
        let full = catalog_full(8);
        let mut once = full;
        for hops in 1..=3 {
            once = ObjectError::InvalidArgument(once.to_string());
            assert!(catalog_full_refusal(&once), "after {hops} hops: {once:?}");
        }
        for not_it in [
            ObjectError::InvalidArgument("bad key near catalog full: ".into()),
            ObjectError::InvalidArgument("manifest outcome generation is not consecutive".into()),
            ObjectError::PreconditionFailed("catalog full: 8".into()),
            ObjectError::Corruption("catalog full: 8".into()),
            ObjectError::NotFound("catalog full: 8".into()),
        ] {
            assert!(!catalog_full_refusal(&not_it), "{not_it:?}");
        }
    }

    /// Through the real wire functions: `error.to_string()` then `StatusCode::into_error`, as the
    /// metaserver sends it and the client rebuilds it. The message says what is full and what to do,
    /// never "corruption", and it is the typed variant a gateway maps to 507.
    #[cfg(any(feature = "replica-server", feature = "meta-server"))]
    #[test]
    fn a_catalog_full_refusal_survives_the_metadata_wire_and_says_what_to_do() {
        for sent in [catalog_full(8), catalog_image_too_large()] {
            let received = crate::cluster::StatusCode::for_error(&sent).into_error(sent.to_string());
            assert!(matches!(received, ObjectError::InvalidArgument(_)), "{received:?}");
            assert!(catalog_full_refusal(&received), "{received:?}");
            assert!(!received.to_string().contains("corruption"), "{received}");
        }
        assert!(catalog_full(8).to_string().contains("MATRIXOBJECT_METASERVER_MAX_OBJECTS"));
    }
}

#[cfg(test)]
#[path = "manifest_catalog_snapshot_tests.rs"]
mod catalog_snapshot_tests;

#[cfg(test)]
#[path = "manifest_catalog_streaming_tests.rs"]
mod catalog_streaming_tests;
