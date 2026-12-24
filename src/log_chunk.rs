// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! A log chunk: bytes appended to one chunk by one writer at a time, with no length stored
//! anywhere. Every record is self-describing (its offset, length and checksums), so the length of
//! the chunk is DERIVED when the file is replayed, and a write costs one append and one sync.
//!
//! Legacy records have a 40-byte header followed by data. Identified append records use
//! a 56-byte header: the version magic changes, bytes 36..52 hold an opaque attempt tag,
//! and bytes 52..56 checksum the preceding header bytes. Publication-aware records use a
//! 64-byte header with a complete-prefix boundary. Explicit local publication methods require
//! initialization; distributed wire emission and its activation policy are separate.
//! The legacy header is:
//!
//! ```text
//! 0   magic "MOL1"
//! 4   kind      1 append, 2 seal, 3 truncate
//! 5   flags     seal only: bit 0 = the data is a 32-byte SHA-256 of the sealed bytes
//! 6   reserved  zero
//! 8   generation u32   the chunk generation; the same in every record of one file
//! 12  epoch     u64    the writer epoch; never decreases along the file
//! 20  offset    u64    append: where the data starts (= the length before it);
//!                      seal: the final length; truncate: the new length
//! 28  length    u32    bytes of data after the header
//! 32  data_crc  u32    CRC-32C of the data (append); the whole-chunk footer CRC (seal)
//! 36  header_crc u32   CRC-32C of bytes 0..36
//! ```
//!
//! Only an incomplete final header or a valid header with incomplete data may be removed.
//! A complete record with a damaged header or payload is corruption, including the final record:
//! it may already have been acknowledged. Recovery refuses it without changing the file.
//! Any write or sync failure makes this handle unavailable until it is reopened and recovered.
use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io;
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;
use std::sync::Arc;

#[path = "log_chunk_resident_data.rs"]
mod resident_data;
use resident_data::ResidentData;

/// Bytes read at a time while a file is replayed or a sealed chunk is checksummed: the only
/// buffer an open of a sealed chunk needs, however large the chunk is.
const REPLAY_PIECE: usize = 256 * 1024;

pub(crate) fn sync_log_directory(directory: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(directory)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = directory;
    Ok(())
}

#[cfg(unix)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
}
#[cfg(windows)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    let mut done = 0;
    while done < buf.len() {
        let count =
            std::os::windows::fs::FileExt::seek_read(file, &mut buf[done..], offset + done as u64)?;
        if count == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        done += count;
    }
    Ok(())
}

pub const LOG_HEADER_LEN: usize = 40;
const MAGIC: &[u8; 4] = b"MOL1";
/// Identified append records carry sixteen CRC-protected opaque attempt bytes.
/// Ordinary writes continue emitting the legacy forty-byte record header.
pub const IDENTIFIED_LOG_HEADER_LEN: usize = 56;
const IDENTIFIED_MAGIC: &[u8; 4] = b"MOL2";
/// Reader-first header carrying the complete published prefix, protected by the header CRC.
/// Existing append APIs do not emit this format.
pub const PUBLISHED_LOG_HEADER_LEN: usize = 64;
const PUBLISHED_MAGIC: &[u8; 4] = b"MOL3";
const KIND_APPEND: u8 = 1;
const KIND_SEAL: u8 = 2;
const KIND_TRUNCATE: u8 = 3;
const KIND_INITIALIZE: u8 = 4;
const FLAG_SEAL_SHA256: u8 = 1;
/// One record never carries more than this (a single write is atomic up to here).
pub const MAX_RECORD_DATA: usize = 4 * 1024 * 1024;
/// Records that may wait for an earlier one, and the bytes they may hold.
pub const DEFAULT_REORDER_RECORDS: usize = 16;
pub const DEFAULT_REORDER_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug)]
pub enum LogError {
    /// The writer's epoch is older than one this chunk has seen.
    Fenced {
        current: u64,
    },
    /// The chunk is sealed: nothing more may be appended or truncated.
    Sealed,
    /// The bytes named overlap bytes already held, and differ.
    Overlap,
    /// A record, offset or length outside what one chunk or one record may hold.
    Bounds(&'static str),
    /// The reorder window (records or bytes) is full: the missing earlier record must arrive.
    Window,
    /// A seal whose length or checksum does not match what this chunk holds.
    SealMismatch,
    /// The file is damaged in a way that is not a torn tail.
    Corrupt(String),
    /// A previous write or sync failed; reopen and recover before making further changes.
    Unavailable,
    Io(io::Error),
}
impl std::fmt::Display for LogError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for LogError {}
impl From<io::Error> for LogError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}
fn corrupt(message: impl ToString) -> LogError {
    LogError::Corrupt(message.to_string())
}

const fn crc32c_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut n = 0;
    while n < 256 {
        let mut crc = n as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0x82F6_3B78
            } else {
                crc >> 1
            };
            bit += 1;
        }
        table[n] = crc;
        n += 1;
    }
    table
}
static CRC32C: [u32; 256] = crc32c_table();
/// CRC-32C (Castagnoli) of `data`, continuing from `crc` (start from 0).
pub fn crc32c_update(crc: u32, data: &[u8]) -> u32 {
    let mut state = !crc;
    for byte in data {
        state = CRC32C[((state ^ u32::from(*byte)) & 0xff) as usize] ^ (state >> 8);
    }
    !state
}
// Runtime acceleration preserves the CRC-32C byte contract, with a portable fallback.
pub(crate) fn crc32c_update_stored(crc: u32, data: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    if data.len() >= 8 && std::arch::is_x86_feature_detected!("sse4.2") {
        // SAFETY: runtime detection establishes the instruction set before entry.
        return unsafe { crc32c_update_sse42(crc, data) };
    }
    crc32c_update(crc, data)
}

fn crc32c_update_pair(record: u32, total: u32, data: &[u8]) -> (u32, u32) {
    if record == total {
        let crc = crc32c_update_stored(record, data);
        return (crc, crc);
    }
    #[cfg(target_arch = "x86_64")]
    if data.len() >= 8 && std::arch::is_x86_feature_detected!("sse4.2") {
        // SAFETY: runtime detection establishes the instruction set before entry.
        return unsafe { crc32c_update_pair_sse42(record, total, data) };
    }
    (crc32c_update(record, data), crc32c_update(total, data))
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
unsafe fn crc32c_update_pair_sse42(record: u32, total: u32, data: &[u8]) -> (u32, u32) {
    use std::arch::x86_64::{_mm_crc32_u64, _mm_crc32_u8};
    let (mut record, mut total) = (u64::from(!record), u64::from(!total));
    let mut words = data.chunks_exact(8);
    for word in &mut words {
        let word = u64::from_le_bytes(word.try_into().unwrap());
        record = _mm_crc32_u64(record, word);
        total = _mm_crc32_u64(total, word);
    }
    let (mut record, mut total) = (record as u32, total as u32);
    for &byte in words.remainder() {
        record = _mm_crc32_u8(record, byte);
        total = _mm_crc32_u8(total, byte);
    }
    (!record, !total)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
unsafe fn crc32c_update_sse42(crc: u32, data: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u64, _mm_crc32_u8};
    let mut state = u64::from(!crc);
    let mut words = data.chunks_exact(8);
    for word in &mut words {
        state = _mm_crc32_u64(state, u64::from_le_bytes(word.try_into().unwrap()));
    }
    let mut state = state as u32;
    for byte in words.remainder() {
        state = _mm_crc32_u8(state, *byte);
    }
    !state
}

#[cfg(test)]
fn crc32c_update_portable(crc: u32, data: &[u8]) -> u32 {
    crc32c_update(crc, data)
}
fn crc32c_stored_record(data: &[u8]) -> u32 {
    crc32c_update_stored(0, data)
}

pub fn crc32c(data: &[u8]) -> u32 {
    crc32c_update(0, data)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Header {
    kind: u8,
    flags: u8,
    generation: u32,
    epoch: u64,
    offset: u64,
    length: u32,
    data_crc: u32,
    attempt_tag: Option<[u8; 16]>,
    published_length: Option<u64>,
}
impl Header {
    fn encoded_len(&self) -> usize {
        if self.published_length.is_some() {
            PUBLISHED_LOG_HEADER_LEN
        } else if self.attempt_tag.is_some() {
            IDENTIFIED_LOG_HEADER_LEN
        } else {
            LOG_HEADER_LEN
        }
    }
    fn encode(&self) -> [u8; PUBLISHED_LOG_HEADER_LEN] {
        let mut out = [0u8; PUBLISHED_LOG_HEADER_LEN];
        out[..4].copy_from_slice(if self.published_length.is_some() {
            PUBLISHED_MAGIC
        } else if self.attempt_tag.is_some() {
            IDENTIFIED_MAGIC
        } else {
            MAGIC
        });
        out[4] = self.kind;
        out[5] = self.flags;
        out[8..12].copy_from_slice(&self.generation.to_le_bytes());
        out[12..20].copy_from_slice(&self.epoch.to_le_bytes());
        out[20..28].copy_from_slice(&self.offset.to_le_bytes());
        out[28..32].copy_from_slice(&self.length.to_le_bytes());
        out[32..36].copy_from_slice(&self.data_crc.to_le_bytes());
        let crc_at = if let Some(tag) = self.attempt_tag {
            out[36..52].copy_from_slice(&tag);
            if let Some(length) = self.published_length {
                out[52..60].copy_from_slice(&length.to_le_bytes());
                60
            } else {
                52
            }
        } else {
            36
        };
        let crc = crc32c_stored_record(&out[..crc_at]);
        out[crc_at..crc_at + 4].copy_from_slice(&crc.to_le_bytes());
        out
    }
    /// `None` for an unknown version or a damaged complete header.
    fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < LOG_HEADER_LEN {
            return None;
        }
        let published = &bytes[..4] == PUBLISHED_MAGIC;
        let identified = published || &bytes[..4] == IDENTIFIED_MAGIC;
        if !identified && &bytes[..4] != MAGIC {
            return None;
        }
        let crc_at = if published {
            60
        } else if identified {
            52
        } else {
            36
        };
        if bytes.len() < crc_at + 4
            || crc32c_stored_record(&bytes[..crc_at])
                != u32::from_le_bytes(bytes[crc_at..crc_at + 4].try_into().ok()?)
        {
            return None;
        }
        let header = Self {
            kind: bytes[4],
            flags: bytes[5],
            generation: u32::from_le_bytes(bytes[8..12].try_into().ok()?),
            epoch: u64::from_le_bytes(bytes[12..20].try_into().ok()?),
            offset: u64::from_le_bytes(bytes[20..28].try_into().ok()?),
            length: u32::from_le_bytes(bytes[28..32].try_into().ok()?),
            data_crc: u32::from_le_bytes(bytes[32..36].try_into().ok()?),
            attempt_tag: if identified {
                Some(bytes[36..52].try_into().ok()?)
            } else {
                None
            },
            published_length: if published {
                Some(u64::from_le_bytes(bytes[52..60].try_into().ok()?))
            } else {
                None
            },
        };
        let shaped = bytes[6..8] == [0, 0]
            && (!identified
                || header.kind == KIND_APPEND
                || (published && header.kind == KIND_INITIALIZE))
            && match header.kind {
                KIND_APPEND => header.flags == 0 && header.length as usize <= MAX_RECORD_DATA,
                KIND_SEAL => {
                    header.flags & !FLAG_SEAL_SHA256 == 0
                        && header.length
                            == if header.flags & FLAG_SEAL_SHA256 != 0 {
                                32
                            } else {
                                0
                            }
                }
                KIND_TRUNCATE => header.flags == 0 && header.length == 0 && header.data_crc == 0,
                KIND_INITIALIZE => {
                    published
                        && header.flags == 0
                        && header.offset == 0
                        && header.length == 0
                        && header.data_crc == 0
                        && header.published_length == Some(0)
                        && header.epoch != 0
                }
                _ => false,
            };
        shaped.then_some(header)
    }
}

/// Where the bytes `[logical, logical + len)` of the chunk sit in the file: the start of one
/// record's data. A truncate can only cut a record short, so the visible bytes are a prefix of it;
/// The stored record length and `data_crc` still describe the whole record, which a read checks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Extent {
    logical: u64,
    file_pos: u64,
    len: u32,
    record_size: u32,
    data_crc: u32,
    prefix_crc: u32,
}
impl Extent {
    // Record lengths fit in 24 bits. The high byte holds the header length
    // so adding the prefix checksum does not grow the resident extent index.
    const RECORD_LEN_MASK: u32 = (1 << 24) - 1;

    fn new(header: &Header, file_pos: u64, prefix_crc: u32) -> Self {
        const { assert!(MAX_RECORD_DATA <= Extent::RECORD_LEN_MASK as usize) };
        Self {
            logical: header.offset,
            file_pos,
            len: header.length,
            record_size: header.length | ((header.encoded_len() as u32) << 24),
            data_crc: header.data_crc,
            prefix_crc,
        }
    }
    fn record_len(&self) -> u32 {
        self.record_size & Self::RECORD_LEN_MASK
    }
    fn header_len(&self) -> u8 {
        (self.record_size >> 24) as u8
    }
}

// Keep a single extent in the chunk handle without a separate allocation.
#[derive(Default)]
enum ExtentIndex {
    #[default]
    Empty,
    Single(Extent),
    Multiple(Vec<Extent>),
}

impl ExtentIndex {
    fn push(&mut self, extent: Extent) {
        match self {
            Self::Empty => *self = Self::Single(extent),
            Self::Single(first) => {
                let mut extents = Vec::with_capacity(4);
                extents.extend([*first, extent]);
                *self = Self::Multiple(extents);
            }
            Self::Multiple(extents) => extents.push(extent),
        }
    }

    fn truncate(&mut self, retained: usize) {
        match self {
            Self::Single(_) if retained == 0 => *self = Self::Empty,
            Self::Multiple(extents) => extents.truncate(retained),
            _ => {}
        }
    }

    fn last_mut(&mut self) -> Option<&mut Extent> {
        match self {
            Self::Empty => None,
            Self::Single(extent) => Some(extent),
            Self::Multiple(extents) => extents.last_mut(),
        }
    }
}

impl std::ops::Deref for ExtentIndex {
    type Target = [Extent];

    fn deref(&self) -> &[Extent] {
        match self {
            Self::Empty => &[],
            Self::Single(extent) => std::slice::from_ref(extent),
            Self::Multiple(extents) => extents,
        }
    }
}

type RecordKey = (Arc<Path>, u64);

struct CachedRecord {
    key: RecordKey,
    data: Arc<Vec<u8>>,
    older: Option<usize>,
    newer: Option<usize>,
}

/// The records of sealed chunks that were read lately, shared by every chunk of one node and
/// bounded in bytes. A sealed file never changes, so an entry never goes stale; the only cost of
/// dropping one is reading and checking the record again.
pub struct RecordCache {
    cap_bytes: usize,
    bytes: usize,
    entries: HashMap<RecordKey, usize>,
    records: Vec<CachedRecord>,
    oldest: Option<usize>,
    newest: Option<usize>,
}
impl RecordCache {
    pub fn new(cap_bytes: usize) -> Self {
        Self {
            cap_bytes,
            bytes: 0,
            entries: HashMap::new(),
            records: Vec::new(),
            oldest: None,
            newest: None,
        }
    }
    pub fn cap_bytes(&self) -> usize {
        self.cap_bytes
    }
    /// Bytes held now. Never above `cap_bytes`.
    pub fn bytes(&self) -> usize {
        self.bytes
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    fn get(&mut self, path: &Arc<Path>, file_pos: u64) -> Option<Arc<Vec<u8>>> {
        let slot = *self.entries.get(&(Arc::clone(path), file_pos))?;
        if self.newest != Some(slot) {
            self.unlink(slot);
            self.link_newest(slot);
        }
        Some(Arc::clone(&self.records[slot].data))
    }
    fn insert(&mut self, path: &Arc<Path>, file_pos: u64, data: Arc<Vec<u8>>) {
        if data.len() > self.cap_bytes {
            return;
        }
        let key = (Arc::clone(path), file_pos);
        if let Some(&slot) = self.entries.get(&key) {
            self.remove(slot);
        }
        while self.bytes > self.cap_bytes - data.len() {
            self.remove(self.oldest.expect("cached bytes have an oldest record"));
        }
        let slot = self.records.len();
        self.bytes += data.len();
        self.entries.insert(key.clone(), slot);
        self.records.push(CachedRecord {
            key,
            data,
            older: None,
            newer: None,
        });
        self.link_newest(slot);
    }

    fn unlink(&mut self, slot: usize) {
        let CachedRecord { older, newer, .. } = self.records[slot];
        if let Some(older) = older {
            self.records[older].newer = newer;
        } else {
            self.oldest = newer;
        }
        if let Some(newer) = newer {
            self.records[newer].older = older;
        } else {
            self.newest = older;
        }
    }

    fn link_newest(&mut self, slot: usize) {
        self.records[slot].older = self.newest;
        self.records[slot].newer = None;
        if let Some(newest) = self.newest {
            self.records[newest].newer = Some(slot);
        } else {
            self.oldest = Some(slot);
        }
        self.newest = Some(slot);
    }

    fn remove(&mut self, slot: usize) {
        self.unlink(slot);
        let evicted = self.records.swap_remove(slot);
        self.entries.remove(&evicted.key);
        self.bytes -= evicted.data.len();
        if let Some(moved) = self.records.get(slot) {
            // The last slot moved. Repoint its neighbors and the hash entry.
            let (older, newer) = (moved.older, moved.newer);
            *self.entries.get_mut(&moved.key).unwrap() = slot;
            if let Some(older) = older {
                self.records[older].newer = Some(slot);
            } else {
                self.oldest = Some(slot);
            }
            if let Some(newer) = newer {
                self.records[newer].older = Some(slot);
            } else {
                self.newest = Some(slot);
            }
        }
    }
}

/// What a seal recorded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sealed {
    pub length: u64,
    pub footer_crc: u32,
    pub sha256: Option<[u8; 32]>,
}

/// Identity metadata of one complete durable append record, without its payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AppendRecordIdentity {
    pub offset: u64,
    pub length: u32,
    /// Opaque context-bound tag; absent on legacy records.
    pub attempt_tag: Option<[u8; 16]>,
}

/// Complete record identity and its optional local publication boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AppendRecordObservation {
    pub identity: AppendRecordIdentity,
    /// Absent for legacy records; present even when a new record publishes zero bytes.
    pub published_length: Option<u64>,
}

struct PendingRecord {
    data: Vec<u8>,
    attempt_tag: Option<[u8; 16]>,
    published_length: Option<u64>,
    epoch: u64,
}

pub(crate) fn chunk_file_name((volume, chunk): (u64, u64)) -> [u8; 37] {
    use std::io::Write as _;

    let mut name = [0; 37];
    write!(&mut name[..], "{volume:016x}-{chunk:016x}.log").unwrap();
    name
}

enum LogChunkPath {
    Resolved(Arc<Path>),
    Deferred {
        directory: Arc<Path>,
        key: (u64, u64),
        path: std::sync::OnceLock<Arc<Path>>,
    },
}

impl LogChunkPath {
    fn get(&self) -> &Arc<Path> {
        match self {
            Self::Resolved(path) => path,
            Self::Deferred { directory, key, path } => path.get_or_init(|| {
                let name = chunk_file_name(*key);
                Arc::from(directory.join(std::str::from_utf8(&name).unwrap()))
            }),
        }
    }
}

pub struct LogChunk {
    file: Arc<File>,
    failed: bool,
    path: LogChunkPath,
    generation: u32,
    max_length: u64,
    /// The bytes of the chunk, held only while the chunk can still change: an open tail. A sealed
    /// chunk holds none and is read from its file.
    data: ResidentData,
    /// Every byte `[0, length)` is described by the extents, in order, with nothing missing between them.
    extents: ExtentIndex,
    length: u64,
    published_length: u64,
    /// Sticky across truncation: old append APIs cannot downgrade a publication-aware file.
    publication_mode: bool,
    initialization_tag: Option<[u8; 16]>,
    initialization_synced: bool,
    /// CRC-32C of the whole chunk, kept running.
    crc: u32,
    epoch: u64,
    sealed: Option<Sealed>,
    /// Bytes of the file that hold whole, valid records.
    file_len: u64,
    /// Physical log prefix covered by a completed sync, including control records.
    synced_file_len: u64,
    /// The length that has been synced.
    durable_length: u64,
    pending: BTreeMap<u64, PendingRecord>,
    pending_bytes: usize,
    max_pending_records: usize,
    max_pending_bytes: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SealAppend {
    None,
    Sync,
    Deferred,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum LogChunkOpenMode {
    Create,
    CreateNew,
    Existing,
    Initialized,
}

impl LogChunk {
    /// Open or create the chunk file and replay it. The length, the epoch and whether the chunk is
    /// sealed come from the records alone. A torn final record is cut off (and the cut is made
    /// durable) before this returns.
    pub fn open(path: &Path, generation: u32, max_length: u64) -> Result<Self, LogError> {
        Self::open_with_read_hint(path, generation, max_length, LogChunkOpenMode::Create, None)
    }

    pub(crate) fn open_with_read_hint(
        path: &Path,
        generation: u32,
        max_length: u64,
        mode: LogChunkOpenMode,
        read_hint: Option<(u64, &mut RecordCache)>,
    ) -> Result<Self, LogError> {
        Self::open_with_path_hint(path, generation, max_length, mode, read_hint, None)
    }

    pub(crate) fn open_with_path_hint(
        path: &Path,
        generation: u32,
        max_length: u64,
        mode: LogChunkOpenMode,
        read_hint: Option<(u64, &mut RecordCache)>,
        deferred_path: Option<(Arc<Path>, (u64, u64))>,
    ) -> Result<Self, LogError> {
        if max_length == 0 || max_length > 512 * 1024 * 1024 {
            return Err(LogError::Bounds("chunk limit"));
        }
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(mode == LogChunkOpenMode::Create)
            .create_new(mode == LogChunkOpenMode::CreateNew)
            .truncate(false)
            .open(path)?;
        let file_len = if mode == LogChunkOpenMode::CreateNew {
            0
        } else {
            file.metadata()?.len()
        };
        if mode == LogChunkOpenMode::Initialized && file_len == 0 {
            return Err(corrupt("initialized native storage file is empty"));
        }
        let mut chunk = Self {
            file: Arc::new(file),
            failed: false,
            path: deferred_path.map_or_else(
                || LogChunkPath::Resolved(Arc::from(path)),
                |(directory, key)| LogChunkPath::Deferred {
                    directory,
                    key,
                    path: std::sync::OnceLock::new(),
                },
            ),
            generation,
            max_length,
            data: ResidentData::default(),
            extents: ExtentIndex::default(),
            length: 0,
            published_length: 0,
            publication_mode: false,
            initialization_tag: None,
            initialization_synced: false,
            crc: 0,
            epoch: 0,
            sealed: None,
            file_len: 0,
            synced_file_len: 0,
            durable_length: 0,
            pending: BTreeMap::new(),
            pending_bytes: 0,
            max_pending_records: DEFAULT_REORDER_RECORDS,
            max_pending_bytes: DEFAULT_REORDER_BYTES,
        };
        let mut offset = 0u64;
        let mut piece = Vec::new();
        let mut prefetched = None;
        let mut replay_sha = None;
        if file_len > REPLAY_PIECE as u64 {
            // A SHA seal has a legacy-width header and 32 digest bytes.
            // The footer is only a hint. Replay still validates every record.
            let mut footer_header = [0; LOG_HEADER_LEN];
            let footer_offset = file_len - (LOG_HEADER_LEN + 32) as u64;
            if read_exact_at(&chunk.file, &mut footer_header, footer_offset).is_ok()
                && Header::decode(&footer_header).is_some_and(|header| {
                    header.kind == KIND_SEAL && header.flags & FLAG_SEAL_SHA256 != 0
                })
            {
                replay_sha = Some(ring::digest::Context::new(&ring::digest::SHA256));
            }
        }
        while offset < file_len {
            let remaining = file_len - offset;
            let mut header_bytes = [0u8; PUBLISHED_LOG_HEADER_LEN];
            if remaining < LOG_HEADER_LEN as u64 {
                // A header cut short: only the beginning of one may be left.
                let mut tail = vec![0u8; remaining as usize];
                read_exact_at(&chunk.file, &mut tail, offset)?;
                let prefix = tail.len().min(MAGIC.len());
                if tail[..prefix] != MAGIC[..prefix]
                    && tail[..prefix] != IDENTIFIED_MAGIC[..prefix]
                    && tail[..prefix] != PUBLISHED_MAGIC[..prefix]
                    && tail.iter().any(|byte| *byte != 0)
                {
                    return Err(corrupt("a log chunk ends in bytes that are not a record"));
                }
                break;
            }
            read_exact_at(&chunk.file, &mut header_bytes[..LOG_HEADER_LEN], offset)?;
            let header_len = if &header_bytes[..4] == PUBLISHED_MAGIC {
                PUBLISHED_LOG_HEADER_LEN
            } else if &header_bytes[..4] == IDENTIFIED_MAGIC {
                IDENTIFIED_LOG_HEADER_LEN
            } else {
                LOG_HEADER_LEN
            };
            // Read the available extended prefix before deciding whether a short header is torn.
            let available = remaining.min(header_len as u64) as usize;
            if available > LOG_HEADER_LEN {
                read_exact_at(
                    &chunk.file,
                    &mut header_bytes[LOG_HEADER_LEN..available],
                    offset + LOG_HEADER_LEN as u64,
                )?;
            }
            if remaining < header_len as u64 {
                // A changed version marker must not turn a complete older header into a torn tail.
                for (magic, length) in [
                    (MAGIC, LOG_HEADER_LEN),
                    (IDENTIFIED_MAGIC, IDENTIFIED_LOG_HEADER_LEN),
                ] {
                    if available >= length {
                        let mut older = header_bytes;
                        older[..4].copy_from_slice(magic);
                        if Header::decode(&older[..length]).is_some() {
                            return Err(corrupt(
                                "short extended header retains an older record checksum",
                            ));
                        }
                    }
                }
                break;
            }
            let Some(header) = Header::decode(&header_bytes[..header_len]) else {
                return Err(corrupt(format!(
                    "log chunk record at {offset} has a damaged header"
                )));
            };
            let end = offset + header_len as u64 + u64::from(header.length);
            if header.generation != generation {
                return Err(corrupt("log chunk record names another generation"));
            }
            if header.epoch < chunk.epoch || chunk.sealed.is_some() {
                return Err(corrupt("log chunk tail follows a seal or a newer epoch"));
            }
            if end > file_len {
                break; // the data was not fully written
            }
            let data_pos = offset + header_len as u64;
            match header.kind {
                KIND_INITIALIZE => {
                    if offset != 0 {
                        return Err(corrupt(
                            "publication initialization is not the first record",
                        ));
                    }
                    chunk.publication_mode = true;
                    chunk.initialization_tag = header.attempt_tag;
                    chunk.epoch = header.epoch;
                }
                KIND_APPEND => {
                    // Bound replay scratch space to one piece, even for large records.
                    let needed = REPLAY_PIECE.min(header.length as usize);
                    let prefetch = read_hint.as_ref().is_some_and(|(wanted, cache)| {
                        header.offset <= *wanted
                            && *wanted - header.offset < u64::from(header.length)
                            && needed == header.length as usize
                            && needed <= cache.cap_bytes()
                            && !cache.entries.contains_key(&(Arc::clone(chunk.path.get()), data_pos))
                    });
                    let buffer = if prefetch {
                        let (_, buffer) = prefetched.insert((data_pos, vec![0; needed]));
                        buffer
                    } else {
                        if piece.len() < needed {
                            piece.resize(needed.next_power_of_two(), 0);
                        }
                        &mut piece
                    };
                    let mut record_crc = 0u32;
                    let mut total_crc = chunk.crc;
                    let mut done = 0usize;
                    while done < header.length as usize {
                        let count = buffer.len().min(header.length as usize - done);
                        read_exact_at(&chunk.file, &mut buffer[..count], data_pos + done as u64)?;
                        (record_crc, total_crc) =
                            crc32c_update_pair(record_crc, total_crc, &buffer[..count]);
                        if let Some(context) = &mut replay_sha {
                            context.update(&buffer[..count]);
                        }
                        done += count;
                    }
                    if record_crc != header.data_crc {
                        return Err(corrupt(format!(
                            "log chunk record at {offset} has damaged data"
                        )));
                    }
                    chunk.replay_append(&header, data_pos, total_crc)?;
                }
                _ => {
                    let mut seal_data = vec![0u8; header.length as usize];
                    read_exact_at(&chunk.file, &mut seal_data, data_pos)?;
                    let digest = if header.kind == KIND_SEAL {
                        replay_sha.take().map(ring::digest::Context::finish)
                    } else {
                        if header.offset != chunk.length {
                            // A growing hash cannot undo a removed suffix.
                            replay_sha = None;
                        }
                        None
                    };
                    chunk.replay_record(&header, &seal_data, digest)?;
                }
            }
            offset = end;
        }
        if offset != file_len {
            chunk.file.set_len(offset)?;
            chunk.file.sync_all()?;
            chunk.synced_file_len = offset;
        }
        chunk.file_len = offset;
        chunk.durable_length = chunk.length;
        if chunk.sealed.is_none() {
            // an open tail keeps its bytes: appends are checked against them
            let mut data = ResidentData::default();
            chunk.stream_logical(0, chunk.length, |bytes| data.extend_from_slice(bytes))?;
            chunk.data = data;
        } else if let (Some((wanted, cache)), Some((file_pos, data))) = (read_hint, prefetched) {
            // Only publish verified bytes after replay confirms the chunk is immutable
            // and the requested offset still refers to this record after any truncation.
            let index = chunk.extents.partition_point(|extent| {
                extent.logical + u64::from(extent.len) <= wanted
            });
            if chunk.extents.get(index).is_some_and(|extent| extent.file_pos == file_pos) {
                cache.insert(chunk.path.get(), file_pos, Arc::new(data));
            }
        }
        Ok(chunk)
    }

    /// Feed bytes `[start, end)` of the chunk to `each`, read from the file in bounded pieces.
    fn stream_logical(
        &self,
        start: u64,
        end: u64,
        mut each: impl FnMut(&[u8]),
    ) -> Result<(), LogError> {
        if start == end {
            return Ok(());
        }
        let mut piece = vec![0u8; REPLAY_PIECE.min((end - start) as usize)];
        let mut at = start;
        let first = self
            .extents
            .partition_point(|extent| extent.logical + u64::from(extent.len) <= start);
        for extent in &self.extents[first..] {
            if at >= end {
                break;
            }
            let from = at.max(extent.logical);
            let upto = end.min(extent.logical + u64::from(extent.len));
            let mut pos = from;
            while pos < upto {
                let count = piece.len().min((upto - pos) as usize);
                read_exact_at(
                    &self.file,
                    &mut piece[..count],
                    extent.file_pos + (pos - extent.logical),
                )?;
                each(&piece[..count]);
                pos += count as u64;
            }
            at = upto;
        }
        Ok(())
    }

    /// Drop every byte at and above `length` from the extents (a truncate).
    fn cut_extents(&mut self, retained: usize, length: u64) {
        self.extents.truncate(retained);
        if let Some(last) = self.extents.last_mut() {
            last.len = last.len.min((length - last.logical) as u32);
        }
    }

    /// The CRC at a record boundary is already available. For a cut inside a
    /// record, resume from its prefix and checksum only the retained fragment.
    /// The same search finds the number of extents to keep.
    fn truncate_boundary(&self, length: u64) -> (usize, u64, u32) {
        if length == self.length {
            return (self.extents.len(), length, self.crc);
        }
        let index = self.extents.partition_point(|extent| extent.logical <= length);
        let extent = &self.extents[index - 1];
        let retained = index - usize::from(extent.logical == length);
        (retained, extent.logical, extent.prefix_crc)
    }

    /// One append record whose data has been checked as it was read; `total_crc` is the running
    /// checksum of the whole chunk with that data added.
    fn replay_append(
        &mut self,
        header: &Header,
        data_pos: u64,
        total_crc: u32,
    ) -> Result<(), LogError> {
        if header.epoch < self.epoch {
            return Err(corrupt("log chunk epoch goes backwards"));
        }
        if self.sealed.is_some() {
            return Err(corrupt("log chunk has a record after its seal"));
        }
        let length = self.length;
        if header.offset != length
            || length + u64::from(header.length) > self.max_length
            || header.length == 0
        {
            return Err(corrupt("log chunk append does not continue the chunk"));
        }
        let end = length + u64::from(header.length);
        let published = self.next_publication(header).map_err(corrupt)?;
        self.publication_mode |= header.published_length.is_some();
        self.extents.push(Extent::new(header, data_pos, self.crc));
        self.length = end;
        self.published_length = published;
        self.crc = total_crc;
        self.epoch = header.epoch;
        Ok(())
    }

    fn next_publication(&self, header: &Header) -> Result<u64, &'static str> {
        let end = header.offset + u64::from(header.length);
        match header.published_length {
            Some(value)
                if (value == self.published_length || value == end)
                    && (self.length == self.published_length || header.epoch == self.epoch) =>
            {
                Ok(value)
            }
            Some(_) => Err("log chunk publication boundary or epoch is invalid"),
            None if self.publication_mode => Err("legacy append follows publication-aware records"),
            None => Ok(end),
        }
    }

    fn replay_record(
        &mut self,
        header: &Header,
        data: &[u8],
        replay_digest: Option<ring::digest::Digest>,
    ) -> Result<(), LogError> {
        if header.epoch < self.epoch {
            return Err(corrupt("log chunk epoch goes backwards"));
        }
        if self.sealed.is_some() {
            return Err(corrupt("log chunk has a record after its seal"));
        }
        let length = self.length;
        match header.kind {
            KIND_TRUNCATE => {
                if header.offset > length {
                    return Err(corrupt("log chunk truncates past its length"));
                }
                if self.publication_mode && !self.is_publication_boundary(header.offset)? {
                    return Err(corrupt("log chunk truncation cuts an object publication"));
                }
                let (retained, start, mut crc) = self.truncate_boundary(header.offset);
                if start != header.offset {
                    self.stream_logical(start, header.offset, |bytes| {
                        crc = crc32c_update_stored(crc, bytes);
                    })?;
                }
                self.cut_extents(retained, header.offset);
                self.length = header.offset;
                self.published_length = header.offset;
                self.crc = crc;
            }
            _ => {
                if header.offset != length
                    || header.data_crc != self.crc
                    || self.published_length != length
                {
                    return Err(corrupt("log chunk seal does not match its bytes"));
                }
                let sha256 = if header.flags & FLAG_SEAL_SHA256 != 0 {
                    let recorded: [u8; 32] =
                        data.try_into().map_err(|_| corrupt("seal digest size"))?;
                    let actual = match replay_digest {
                        Some(digest) => digest,
                        None => {
                            let mut context = ring::digest::Context::new(&ring::digest::SHA256);
                            self.stream_logical(0, length, |bytes| context.update(bytes))?;
                            context.finish()
                        }
                    };
                    if recorded.as_slice() != actual.as_ref() {
                        return Err(corrupt("log chunk seal digest does not match its bytes"));
                    }
                    Some(recorded)
                } else {
                    None
                };
                self.sealed = Some(Sealed {
                    length,
                    footer_crc: self.crc,
                    sha256,
                });
            }
        }
        self.epoch = header.epoch;
        Ok(())
    }

    pub fn path(&self) -> &Path {
        self.path.get()
    }
    pub(crate) fn generation(&self) -> u32 {
        self.generation
    }

    /// The bytes applied so far (durable only after `commit`).
    pub fn length(&self) -> u64 {
        self.length
    }
    /// Whether this file has used publication-aware records, including before truncation.
    pub fn has_publication_records(&self) -> bool {
        self.publication_mode
    }
    /// End of complete object requests represented by publication-aware records.
    /// This is an applied boundary; use `durable_published_length` for durable visibility.
    pub fn published_length(&self) -> u64 {
        self.published_length
    }
    /// Published prefix covered by the captured durable physical length. The legacy-only
    /// path remains a scalar operation; partial syncs validate indexed publication boundaries.
    pub fn durable_published_length(&self) -> Result<u64, LogError> {
        self.check_available()?;
        if !self.publication_mode || self.durable_length >= self.length {
            return Ok(self.published_length.min(self.durable_length));
        }
        let index = self
            .extents
            .partition_point(|e| e.logical + u64::from(e.len) <= self.durable_length);
        if index == 0 {
            return Ok(0);
        }
        let extent = &self.extents[index - 1];
        let header = self.indexed_header(extent)?;
        let published = header
            .published_length
            .unwrap_or(extent.logical + u64::from(extent.len));
        if published > self.durable_length || !self.is_publication_boundary(published)? {
            return Err(corrupt(
                "durable publication does not name a covered complete boundary",
            ));
        }
        Ok(published)
    }
    fn is_publication_boundary(&self, offset: u64) -> Result<bool, LogError> {
        if offset == 0 || offset == self.published_length {
            return Ok(true);
        }
        if offset > self.published_length {
            return Ok(false);
        }
        let index = self.extents.partition_point(|e| e.logical < offset);
        let Some(extent) = index.checked_sub(1).and_then(|i| self.extents.get(i)) else {
            return Ok(false);
        };
        let header = self.indexed_header(extent)?;
        Ok(match header.published_length {
            Some(published) => {
                published == offset && extent.logical + u64::from(extent.len) == offset
            }
            None => offset <= extent.logical + u64::from(extent.len),
        })
    }
    /// Whether the chunk's bytes are held in memory (an open tail) rather than read from its file.
    pub fn is_resident(&self) -> bool {
        self.sealed.is_none()
    }
    /// Bytes of heap this chunk holds for its payload.
    pub fn resident_bytes(&self) -> usize {
        self.data.capacity()
    }
    /// Records the chunk's bytes are spread over.
    pub fn extent_count(&self) -> usize {
        self.extents.len()
    }
    /// The length that has been made durable.
    pub fn durable_length(&self) -> u64 {
        self.durable_length
    }
    /// A second handle on the file and the length it covers right now: syncing the handle makes at
    /// least that many bytes durable, and needs neither the chunk nor any lock that guards it.
    pub fn sync_handle(&self) -> io::Result<(File, u64)> {
        Ok((self.file.try_clone()?, self.length()))
    }
    pub(crate) fn shared_sync_handle(&self) -> (Arc<File>, u64) {
        (Arc::clone(&self.file), self.length())
    }
    /// Record that a sync of a handle taken when the chunk was `length` long has finished. A
    /// truncate in between can only have lowered the length, so the value is clamped to it.
    pub fn note_durable(&mut self, length: u64) {
        self.durable_length = self.durable_length.max(length.min(self.length()));
    }

    pub(crate) fn file_position(&self) -> u64 {
        self.file_len
    }

    pub(crate) fn needs_sync(&self) -> bool {
        self.synced_file_len != self.file_len
    }

    pub(crate) fn note_synced_file(&mut self, position: u64, length: u64) {
        self.synced_file_len = self.synced_file_len.max(position.min(self.file_len));
        self.note_durable(length);
    }
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
    pub fn sealed(&self) -> Option<&Sealed> {
        self.sealed.as_ref()
    }
    /// Append bytes `[offset, offset+length)` of the chunk to `out`, or fewer if the chunk ends
    /// first. An open tail answers from memory. A sealed chunk is read from its file one whole
    /// record at a time: each record is checked against the checksum written with it, and kept in
    /// `cache` (bounded) for the next read.
    pub fn read_into(
        &self,
        offset: u64,
        length: usize,
        cache: &mut RecordCache,
        out: &mut Vec<u8>,
    ) -> Result<(), LogError> {
        let start = offset.min(self.length);
        let end = start.saturating_add(length as u64).min(self.length);
        if start >= end {
            return Ok(());
        }
        out.reserve((end - start) as usize);
        if self.sealed.is_none() {
            self.data.copy_into(start as usize, end as usize, out);
            return Ok(());
        }
        let mut scratch = Vec::new();
        let first = self
            .extents
            .partition_point(|extent| extent.logical + u64::from(extent.len) <= start);
        for extent in &self.extents[first..] {
            if extent.logical >= end {
                break;
            }
            let from = (start.max(extent.logical) - extent.logical) as usize;
            let upto = (end.min(extent.logical + u64::from(extent.len)) - extent.logical) as usize;
            if extent.record_len() as usize > cache.cap_bytes() {
                let original_len = out.len();
                if let Err(error) = self.read_uncached_record(extent, from..upto, &mut scratch, out) {
                    // Do not expose some bytes from a record that failed verification.
                    out.truncate(original_len);
                    return Err(error);
                }
                continue;
            }
            let record = match cache.get(self.path.get(), extent.file_pos) {
                Some(record) => record,
                None => {
                    let mut bytes = vec![0u8; extent.record_len() as usize];
                    read_exact_at(&self.file, &mut bytes, extent.file_pos)?;
                    Self::check_record_crc(extent, crc32c_stored_record(&bytes))?;
                    let record: Arc<Vec<u8>> = Arc::new(bytes);
                    cache.insert(self.path.get(), extent.file_pos, Arc::clone(&record));
                    record
                }
            };
            out.extend_from_slice(&record[from..upto]);
        }
        Ok(())
    }

    fn read_uncached_record(
        &self,
        extent: &Extent,
        range: std::ops::Range<usize>,
        scratch: &mut Vec<u8>,
        out: &mut Vec<u8>,
    ) -> Result<(), LogError> {
        let record_len = extent.record_len() as usize;
        if range.start == 0 && range.end == record_len {
            let start = out.len();
            out.resize(start + record_len, 0);
            let bytes = &mut out[start..];
            read_exact_at(&self.file, bytes, extent.file_pos)?;
            return Self::check_record_crc(extent, crc32c_stored_record(bytes));
        }
        let piece = record_len.min(REPLAY_PIECE);
        if scratch.len() < piece {
            scratch.resize(piece.next_power_of_two(), 0);
        }
        let mut crc = 0;
        for offset in (0..record_len).step_by(piece) {
            let end = (offset + piece).min(record_len);
            let bytes = &mut scratch[..end - offset];
            read_exact_at(&self.file, bytes, extent.file_pos + offset as u64)?;
            crc = crc32c_update_stored(crc, bytes);
            let from = range.start.max(offset);
            let upto = range.end.min(end);
            if from < upto {
                out.extend_from_slice(&bytes[from - offset..upto - offset]);
            }
        }
        Self::check_record_crc(extent, crc)
    }

    fn check_record_crc(extent: &Extent, crc: u32) -> Result<(), LogError> {
        if crc != extent.data_crc {
            return Err(corrupt(format!(
                "log chunk record at {} has damaged data",
                extent.file_pos - u64::from(extent.header_len())
            )));
        }
        Ok(())
    }

    fn sealed_tail_matches(&self, offset: u64, data: &[u8]) -> Result<bool, LogError> {
        let Some(extent) = self.extents.last().filter(|extent| {
            extent.logical == offset && extent.record_len() as usize == data.len()
        }) else {
            return Ok(false);
        };
        let mut scratch = [0; 4096];
        let mut crc = 0;
        let mut matches = true;
        for (index, expected) in data.chunks(scratch.len()).enumerate() {
            let position = extent.file_pos + (index * scratch.len()) as u64;
            let bytes = &mut scratch[..expected.len()];
            read_exact_at(&self.file, bytes, position)?;
            crc = crc32c_update_stored(crc, bytes);
            matches &= bytes == expected;
        }
        Self::check_record_crc(extent, crc)?;
        Ok(matches)
    }

    /// `read_into` with no cache: the bytes `[offset, offset+length)` as a new vector.
    pub fn read_vec(&self, offset: u64, length: usize) -> Result<Vec<u8>, LogError> {
        let mut out = Vec::new();
        self.read_into(offset, length, &mut RecordCache::new(0), &mut out)?;
        Ok(out)
    }
    /// Running CRC-32C over the whole chunk.
    pub fn footer_crc(&self) -> u32 {
        self.crc
    }
    pub fn set_reorder_window(&mut self, records: usize, bytes: usize) {
        self.max_pending_records = records;
        self.max_pending_bytes = bytes;
    }
    pub fn pending_records(&self) -> usize {
        self.pending.len()
    }

    fn check_available(&self) -> Result<(), LogError> {
        if self.failed {
            Err(LogError::Unavailable)
        } else {
            Ok(())
        }
    }

    fn sync(&mut self) -> Result<(), LogError> {
        self.check_available()?;
        if let Err(error) = self.file.sync_data() {
            self.failed = true;
            return Err(error.into());
        }
        self.synced_file_len = self.file_len;
        Ok(())
    }

    fn check_epoch(&self, epoch: u64) -> Result<(), LogError> {
        self.check_available()?;
        if epoch < self.epoch {
            return Err(LogError::Fenced {
                current: self.epoch,
            });
        }
        Ok(())
    }
    fn write_record(&mut self, header: Header, data: &[u8]) -> Result<(), LogError> {
        self.write_record_with_boundaries(header, data, None, None)
    }

    fn write_record_with_boundaries(
        &mut self,
        header: Header,
        data: &[u8],
        prefix: Option<Header>,
        footer: Option<Header>,
    ) -> Result<(), LogError> {
        let header_len = header.encoded_len();
        let encoded = header.encode();
        // Borrow the header and caller payload for one vectored write in the normal case.
        // Short writes still leave only a prefix, and any failure poisons this handle.
        self.check_available()?;
        // Append mode places every write at EOF even if a cloned sync handle moved
        // the shared cursor. Recovery trims an incomplete suffix before this handle is used.
        let mut file = self.file.as_ref();
        let result = if let Some(footer) = footer {
            let prefix_len = prefix.as_ref().map_or(0, Header::encoded_len);
            let prefix = prefix.as_ref().map(Header::encode);
            let footer_len = footer.encoded_len();
            let footer = footer.encode();
            record_write::write_parts(&mut file, &mut [
                io::IoSlice::new(prefix.as_ref().map_or(&[], |bytes| &bytes[..prefix_len])),
                io::IoSlice::new(&encoded[..header_len]),
                io::IoSlice::new(data),
                io::IoSlice::new(&footer[..footer_len]),
            ]).map(|()| prefix_len + footer_len)
        } else {
            record_write::write_record_parts(&mut file, &encoded[..header_len], data).map(|()| 0)
        };
        let boundary_len = result.map_err(|error| {
            self.failed = true;
            error
        })?;
        self.file_len += (header_len + data.len() + boundary_len) as u64;
        Ok(())
    }

    /// Inspect a complete durable record starting exactly at `offset`.
    /// A truncated record or a position inside a record has no complete identity.
    /// This observation does not fence pending writes or establish replica quorum.
    pub fn append_record_identity(
        &self,
        offset: u64,
    ) -> Result<Option<AppendRecordIdentity>, LogError> {
        self.record_identity(offset, true)
    }

    fn record_identity(
        &self,
        offset: u64,
        require_durable: bool,
    ) -> Result<Option<AppendRecordIdentity>, LogError> {
        Ok(self
            .record_observation(offset, require_durable)?
            .map(|record| record.identity))
    }
    /// Inspect an exact, complete durable record without reading its payload.
    pub fn durable_record_observation(
        &self,
        offset: u64,
    ) -> Result<Option<AppendRecordObservation>, LogError> {
        self.record_observation(offset, true)
    }
    /// The complete record ending at the durable published prefix. A legacy truncate can
    /// leave a partial old record; such a prefix has no complete record observation.
    pub fn durable_publication_record(&self) -> Result<Option<AppendRecordObservation>, LogError> {
        let published = self.durable_published_length()?;
        if published == 0 {
            return Ok(None);
        }
        let next = self.extents.partition_point(|e| e.logical < published);
        let Some(extent) = next.checked_sub(1).and_then(|i| self.extents.get(i)) else {
            return Ok(None);
        };
        if extent.logical + u64::from(extent.len) != published {
            return Ok(None);
        }
        self.record_observation(extent.logical, true)
    }
    fn record_observation(
        &self,
        offset: u64,
        require_durable: bool,
    ) -> Result<Option<AppendRecordObservation>, LogError> {
        self.check_available()?;
        let index = self
            .extents
            .partition_point(|extent| extent.logical < offset);
        let Some(extent) = self
            .extents
            .get(index)
            .filter(|extent| extent.logical == offset)
        else {
            return Ok(None);
        };
        if extent.len != extent.record_len()
            || (require_durable && extent.logical + u64::from(extent.len) > self.durable_length)
        {
            return Ok(None);
        }
        let header = self.indexed_header(extent)?;
        Ok(Some(AppendRecordObservation {
            identity: AppendRecordIdentity {
                offset,
                length: header.length,
                attempt_tag: header.attempt_tag,
            },
            published_length: header.published_length,
        }))
    }

    fn indexed_header(&self, extent: &Extent) -> Result<Header, LogError> {
        let length = usize::from(extent.header_len());
        if !matches!(
            length,
            LOG_HEADER_LEN | IDENTIFIED_LOG_HEADER_LEN | PUBLISHED_LOG_HEADER_LEN
        ) {
            return Err(corrupt("invalid indexed record header length"));
        }
        let mut bytes = [0u8; PUBLISHED_LOG_HEADER_LEN];
        read_exact_at(
            &self.file,
            &mut bytes[..length],
            extent.file_pos - length as u64,
        )?;
        let header = Header::decode(&bytes[..length])
            .ok_or_else(|| corrupt("append identity header is damaged"))?;
        if header.kind != KIND_APPEND
            || header.generation != self.generation
            || header.offset != extent.logical
            || header.length != extent.record_len()
            || header.data_crc != extent.data_crc
            || header.encoded_len() != length
        {
            return Err(corrupt(
                "append identity header does not match the indexed record",
            ));
        }
        Ok(header)
    }

    /// Accept `data` for `[offset, offset+data.len())` at `epoch`. Records that arrive ahead of
    /// the end wait (bounded) until the bytes before them are applied; bytes already held are
    /// acknowledged again if identical and refused if not. Returns the applied length, which is
    /// the acknowledgement: everything below it is held, and it is durable after `commit`.
    pub fn append(&mut self, epoch: u64, offset: u64, data: &[u8]) -> Result<u64, LogError> {
        self.append_record(epoch, offset, data, None, None)
    }

    /// Append one context-bound attempt. Retries must have the same complete range, tag and bytes.
    /// Out-of-order records retain their tags within the existing bounded reorder window.
    /// A new writer must truncate and commit its chosen tail before using a different epoch
    /// while identified records are pending. Callers still enforce the writer lease and quorum.
    /// As with `append`, success is not durable until a successful commit.
    pub fn append_identified(
        &mut self,
        epoch: u64,
        offset: u64,
        data: &[u8],
        attempt_tag: [u8; 16],
    ) -> Result<u64, LogError> {
        self.append_record(epoch, offset, data, Some(attempt_tag), None)
    }

    /// Initialize only an authoritatively allocated fresh file. This operation syncs its
    /// control record before returning; it must never be used to qualify a missing member
    /// of an existing replica group. Such a member requires validated history transfer.
    pub fn initialize_publication(&mut self, epoch: u64, tag: [u8; 16]) -> Result<(), LogError> {
        if let Some(header) = self.publication_initialization_header(epoch, tag)? {
            self.write_record(header, &[])?;
            self.sync_initialization()?;
            self.initialization_tag = Some(tag);
            self.publication_mode = true;
            self.epoch = epoch;
            Ok(())
        } else {
            self.sync_initialization()
        }
    }
    fn publication_initialization_header(
        &self,
        epoch: u64,
        tag: [u8; 16],
    ) -> Result<Option<Header>, LogError> {
        self.check_epoch(epoch)?;
        if epoch == 0 {
            return Err(LogError::Bounds("publication initialization epoch"));
        }
        if let Some(existing) = self.initialization_tag {
            if existing == tag && epoch == self.epoch {
                return Ok(None);
            }
            return Err(LogError::Overlap);
        }
        if self.file_len != 0
            || self.length != 0
            || !self.pending.is_empty()
            || self.sealed.is_some()
        {
            return Err(LogError::Bounds(
                "publication initialization needs a fresh file",
            ));
        }
        Ok(Some(Header {
            kind: KIND_INITIALIZE,
            flags: 0,
            generation: self.generation,
            epoch,
            offset: 0,
            length: 0,
            data_crc: 0,
            attempt_tag: Some(tag),
            published_length: Some(0),
        }))
    }
    /// Create and seal in one file flush. The caller must durably reserve this
    /// file's ownership before calling and mark it ready only after success.
    pub(crate) fn initialize_and_seal_publication(
        &mut self,
        epoch: u64,
        initialization: [u8; 16],
        data: &[u8],
        attempt: [u8; 16],
    ) -> Result<(), LogError> {
        self.initialize_and_seal_publication_file(epoch, initialization, data, attempt)?;
        self.sync_initialization_directory()
    }

    /// Flush the file. The caller must sync the directory before acknowledging the creation.
    pub(crate) fn initialize_and_seal_publication_file(
        &mut self,
        epoch: u64,
        initialization: [u8; 16],
        data: &[u8],
        attempt: [u8; 16],
    ) -> Result<(), LogError> {
        self.write_initialized_seal(epoch, initialization, data, attempt, SealAppend::Sync)
    }

    pub(crate) fn prepare_fresh_publication_seal(
        &mut self,
        epoch: u64,
        initialization: [u8; 16],
        data: &[u8],
        attempt: [u8; 16],
    ) -> Result<(), LogError> {
        self.write_initialized_seal(epoch, initialization, data, attempt, SealAppend::Deferred)
    }

    fn write_initialized_seal(
        &mut self,
        epoch: u64,
        initialization: [u8; 16],
        data: &[u8],
        attempt: [u8; 16],
        seal: SealAppend,
    ) -> Result<(), LogError> {
        if data.is_empty() || data.len() > MAX_RECORD_DATA || data.len() as u64 > self.max_length {
            return Err(LogError::Bounds("initial publication record size"));
        }
        if let Some(header) = self.publication_initialization_header(epoch, initialization)? {
            self.apply_new(epoch, data, Some(attempt), Some(data.len() as u64), seal, Some(header))?;
            self.initialization_tag = Some(initialization);
        } else if seal == SealAppend::Deferred {
            return Err(LogError::Bounds("deferred publication seal requires a fresh file"));
        } else {
            self.append_and_seal_publication(epoch, 0, data, attempt)?;
        }
        Ok(())
    }
    /// The durable initialization identity recovered from the file. Authoritative replica
    /// qualification, metadata incarnation and writer ownership remain the caller's duty.
    pub fn publication_initialization(&self) -> Option<[u8; 16]> {
        self.initialization_tag
    }
    /// Append one identified publication record. Intermediate fragments retain the prior
    /// published prefix; the final record advances it to its end. Durable after `commit`.
    pub fn append_published(
        &mut self,
        epoch: u64,
        offset: u64,
        data: &[u8],
        tag: [u8; 16],
        published_length: u64,
    ) -> Result<u64, LogError> {
        self.append_record(epoch, offset, data, Some(tag), Some(published_length))
    }
    /// Fence at this replica's own complete prefix, preserving every published byte and
    /// discarding only its incomplete suffix. There is no client-selected truncate length.
    /// The returned fence is durable only after `commit`.
    pub fn fence_publication(&mut self, epoch: u64) -> Result<u64, LogError> {
        self.check_epoch(epoch)?;
        self.require_publication_initialization()?;
        if self.sealed.is_some() {
            return Err(LogError::Sealed);
        }
        let length = self.published_length;
        if epoch != self.epoch || self.length != length || !self.pending.is_empty() {
            self.truncate_record(epoch, length, true)?;
        }
        Ok(length)
    }
    fn sync_initialization(&mut self) -> Result<(), LogError> {
        if !self.initialization_synced || self.needs_sync() {
            self.sync()?;
        }
        self.sync_initialization_directory()
    }
    fn sync_initialization_directory(&mut self) -> Result<(), LogError> {
        // Follow the journal creation contract: Unix must persist the new directory entry.
        if let Err(error) = sync_log_directory(
            self.path()
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        ) {
            self.failed = true;
            return Err(error.into());
        }
        self.initialization_synced = true;
        Ok(())
    }
    fn require_publication_initialization(&self) -> Result<(), LogError> {
        if !self.publication_mode || self.initialization_tag.is_none() {
            return Err(LogError::Bounds("publication initialization is required"));
        }
        Ok(())
    }

    fn append_record(
        &mut self,
        epoch: u64,
        offset: u64,
        data: &[u8],
        attempt_tag: Option<[u8; 16]>,
        published_length: Option<u64>,
    ) -> Result<u64, LogError> {
        self.check_epoch(epoch)?;
        if published_length.is_some() {
            self.require_publication_initialization()?;
        }
        if self.publication_mode && published_length.is_none() {
            return Err(LogError::Bounds(
                "publication-aware mutation protocol required",
            ));
        }
        if self.sealed.is_some() {
            return Err(LogError::Sealed);
        }
        if data.is_empty() || data.len() > MAX_RECORD_DATA {
            return Err(LogError::Bounds("record size"));
        }
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or(LogError::Bounds("offset"))?;
        if end > self.max_length {
            return Err(LogError::Bounds("chunk full"));
        }
        if published_length.is_some_and(|p| p > offset && p != end) {
            return Err(LogError::Bounds("publication is inside a record"));
        }
        for (&start, pending) in &self.pending {
            let identified = attempt_tag.is_some() || pending.attempt_tag.is_some();
            if identified && pending.epoch != epoch {
                return Err(LogError::Overlap);
            }
            if identified
                && start < end
                && start + pending.data.len() as u64 > offset
                && (start != offset
                    || pending.data.len() != data.len()
                    || pending.attempt_tag != attempt_tag
                    || pending.published_length != published_length
                    || pending.data != data)
            {
                return Err(LogError::Overlap);
            }
        }
        let length = self.length();
        if attempt_tag.is_none() && offset < length {
            let first = self
                .extents
                .partition_point(|extent| extent.logical + u64::from(extent.len) <= offset);
            if self.extents[first..]
                .iter()
                .take_while(|extent| extent.logical < end)
                .any(|extent| usize::from(extent.header_len()) == IDENTIFIED_LOG_HEADER_LEN)
            {
                return Err(LogError::Overlap);
            }
        }
        if end <= length {
            if let Some(tag) = attempt_tag {
                let expected = AppendRecordIdentity {
                    offset,
                    length: data.len() as u32,
                    attempt_tag: Some(tag),
                };
                let observation = self.record_observation(offset, false)?;
                if !observation.is_some_and(|record| {
                    record.identity == expected && record.published_length == published_length
                }) {
                    return Err(LogError::Overlap);
                }
            }
            return if self.data.matches(offset as usize, data) {
                Ok(length)
            } else {
                Err(LogError::Overlap)
            };
        }
        if offset > length {
            return self.hold(epoch, offset, data, attempt_tag, published_length);
        }
        // offset <= length < end: the part below `length` must match, the rest is new
        let overlap = (length - offset) as usize;
        if attempt_tag.is_some() && overlap != 0 {
            return Err(LogError::Overlap);
        }
        if !self.data.matches(offset as usize, &data[..overlap]) {
            return Err(LogError::Overlap);
        }
        self.apply_new(epoch, &data[overlap..], attempt_tag, published_length, SealAppend::None, None)?;
        self.drain_pending(epoch)?;
        Ok(self.length())
    }

    fn hold(
        &mut self,
        epoch: u64,
        offset: u64,
        data: &[u8],
        attempt_tag: Option<[u8; 16]>,
        published_length: Option<u64>,
    ) -> Result<u64, LogError> {
        let end = offset + data.len() as u64;
        // overlap with a waiting record of another shape is refused; the same record again is not
        if let Some(existing) = self.pending.get(&offset) {
            return if existing.data == data
                && existing.attempt_tag == attempt_tag
                && existing.published_length == published_length
            {
                Ok(self.length())
            } else {
                Err(LogError::Overlap)
            };
        }
        if let Some((before, held)) = self.pending.range(..offset).next_back() {
            if before + held.data.len() as u64 > offset {
                return Err(LogError::Overlap);
            }
        }
        if let Some((after, _)) = self.pending.range(offset..).next() {
            if *after < end {
                return Err(LogError::Overlap);
            }
        }
        if self.pending.len() >= self.max_pending_records
            || self.pending_bytes + data.len() > self.max_pending_bytes
        {
            return Err(LogError::Window);
        }
        self.pending_bytes += data.len();
        self.pending.insert(
            offset,
            PendingRecord {
                data: data.to_vec(),
                attempt_tag,
                published_length,
                epoch,
            },
        );
        if attempt_tag.is_some() {
            self.epoch = epoch;
        }
        Ok(self.length())
    }

    fn drain_pending(&mut self, epoch: u64) -> Result<(), LogError> {
        loop {
            let length = self.length();
            let Some((&next, _)) = self.pending.iter().next() else {
                return Ok(());
            };
            if next > length {
                return Ok(());
            }
            let pending = self.pending.remove(&next).unwrap();
            let data = pending.data;
            self.pending_bytes -= data.len();
            let overlap = (length - next) as usize;
            if overlap > data.len() || !self.data.matches(next as usize, &data[..overlap]) {
                return Err(LogError::Overlap);
            }
            if overlap < data.len() {
                self.apply_new(
                    epoch,
                    &data[overlap..],
                    pending.attempt_tag,
                    pending.published_length,
                    SealAppend::None,
                    None,
                )?;
            }
        }
    }

    fn apply_new(
        &mut self,
        epoch: u64,
        data: &[u8],
        attempt_tag: Option<[u8; 16]>,
        published_length: Option<u64>,
        seal: SealAppend,
        prefix: Option<Header>,
    ) -> Result<(), LogError> {
        let offset = self.length();
        let (data_crc, total_crc) = crc32c_update_pair(0, self.crc, data);
        let header = Header {
            kind: KIND_APPEND,
            flags: 0,
            generation: self.generation,
            epoch,
            offset,
            length: data.len() as u32,
            data_crc,
            attempt_tag,
            published_length,
        };
        let published = self.next_publication(&header).map_err(LogError::Bounds)?;
        let data_pos = self.file_len
            + (prefix.as_ref().map_or(0, Header::encoded_len) + header.encoded_len()) as u64;
        let end = offset + data.len() as u64;
        let footer = (seal != SealAppend::None).then(|| self.seal_header(epoch, end, total_crc, false));
        self.write_record_with_boundaries(header, data, prefix, footer)?;
        self.extents.push(Extent::new(&header, data_pos, self.crc));
        if seal == SealAppend::None {
            self.data.extend_from_slice(data);
        }
        self.length = end;
        self.published_length = published;
        self.publication_mode |= published_length.is_some();
        self.crc = total_crc;
        self.epoch = epoch;
        match seal {
            SealAppend::None => {}
            SealAppend::Sync => { self.finish_seal(epoch, None)?; }
            SealAppend::Deferred => { self.note_sealed(epoch, None); }
        }
        Ok(())
    }

    /// Make everything applied so far durable (one sync, however many records) and return the
    /// durable length: the length a writer may treat as acknowledged.
    pub fn commit(&mut self) -> Result<u64, LogError> {
        self.sync()?;
        self.durable_length = self.length();
        Ok(self.durable_length)
    }

    /// Cut the chunk back to `length` (a new writer drops bytes only some replicas hold), at an
    /// epoch at least the current one. Waiting records are dropped. Durable after `commit`.
    pub fn truncate(&mut self, epoch: u64, length: u64) -> Result<(), LogError> {
        self.truncate_record(epoch, length, false)
    }
    fn truncate_record(
        &mut self,
        epoch: u64,
        length: u64,
        publication: bool,
    ) -> Result<(), LogError> {
        self.check_epoch(epoch)?;
        if publication {
            self.require_publication_initialization()?;
        }
        if self.publication_mode && !publication {
            return Err(LogError::Bounds(
                "publication-aware mutation protocol required",
            ));
        }
        if self.sealed.is_some() {
            return Err(LogError::Sealed);
        }
        if length > self.length() {
            return Err(LogError::Bounds("truncate past the end"));
        }
        let header = Header {
            kind: KIND_TRUNCATE,
            flags: 0,
            generation: self.generation,
            epoch,
            offset: length,
            length: 0,
            data_crc: 0,
            attempt_tag: None,
            published_length: None,
        };
        self.write_record(header, &[])?;
        let (retained, start, crc) = self.truncate_boundary(length);
        self.crc = self.data.crc_range(start as usize, length as usize, crc);
        self.data.truncate(length as usize);
        self.cut_extents(retained, length);
        self.length = length;
        self.published_length = length;
        self.epoch = epoch;
        self.pending.clear();
        self.pending_bytes = 0;
        self.durable_length = self.durable_length.min(length);
        Ok(())
    }

    /// Close the chunk at its present length. The footer CRC is the running checksum; the SHA-256
    /// is computed here, once, when asked for. Waiting records must have been applied first.
    pub fn seal(&mut self, epoch: u64, with_sha256: bool) -> Result<Sealed, LogError> {
        self.seal_record(epoch, with_sha256, false)
    }
    /// Seal an initialized publication-aware chunk only after every applied byte belongs
    /// to a complete request. Like the legacy seal this operation syncs before returning.
    pub fn seal_publication(&mut self, epoch: u64, with_sha256: bool) -> Result<Sealed, LogError> {
        self.seal_record(epoch, with_sha256, true)
    }
    /// Append the final complete record and seal it with a single durability flush.
    pub(crate) fn append_and_seal_publication(
        &mut self,
        epoch: u64,
        offset: u64,
        data: &[u8],
        attempt: [u8; 16],
    ) -> Result<(), LogError> {
        self.check_epoch(epoch)?;
        self.require_publication_initialization()?;
        let end = offset.checked_add(data.len() as u64).ok_or(LogError::Bounds("offset"))?;
        if self.sealed.is_some() {
            let identity = AppendRecordIdentity {
                offset,
                length: data.len().try_into().map_err(|_| LogError::Bounds("record size"))?,
                attempt_tag: Some(attempt),
            };
            if epoch != self.epoch || end != self.length || !self.durable_record_observation(offset)?.is_some_and(|record| {
                record.identity == identity && record.published_length == Some(end)
            }) || !self.sealed_tail_matches(offset, data)? {
                return Err(LogError::Overlap);
            }
            return Ok(());
        }
        if !self.pending.is_empty() || (offset != self.length && end != self.length) {
            return Err(LogError::SealMismatch);
        }
        if offset == self.length {
            if data.is_empty() || data.len() > MAX_RECORD_DATA {
                return Err(LogError::Bounds("record size"));
            }
            if end > self.max_length {
                return Err(LogError::Bounds("chunk full"));
            }
            self.apply_new(epoch, data, Some(attempt), Some(end), SealAppend::Sync, None)?;
        } else {
            self.append_published(epoch, offset, data, attempt, end)?;
            self.seal_publication(epoch, false)?;
        }
        Ok(())
    }
    fn seal_record(
        &mut self,
        epoch: u64,
        with_sha256: bool,
        publication: bool,
    ) -> Result<Sealed, LogError> {
        self.check_epoch(epoch)?;
        if publication {
            self.require_publication_initialization()?;
        }
        if self.publication_mode && !publication {
            return Err(LogError::Bounds(
                "publication-aware mutation protocol required",
            ));
        }
        if self.sealed.is_some() {
            return Err(LogError::Sealed);
        }
        if !self.pending.is_empty() || self.published_length != self.length {
            return Err(LogError::SealMismatch);
        }
        let digest = with_sha256.then(|| self.data.sha256());
        let header = self.seal_header(epoch, self.length(), self.crc, with_sha256);
        self.write_record(header, digest.as_ref().map(|d| d.as_slice()).unwrap_or(&[]))?;
        self.finish_seal(epoch, digest)
    }

    fn seal_header(&self, epoch: u64, length: u64, crc: u32, with_sha256: bool) -> Header {
        Header {
            kind: KIND_SEAL,
            flags: if with_sha256 { FLAG_SEAL_SHA256 } else { 0 },
            generation: self.generation,
            epoch,
            offset: length,
            length: if with_sha256 { 32 } else { 0 },
            data_crc: crc,
            attempt_tag: None,
            published_length: None,
        }
    }

    fn finish_seal(&mut self, epoch: u64, digest: Option<[u8; 32]>) -> Result<Sealed, LogError> {
        self.sync()?;
        self.durable_length = self.length();
        Ok(self.note_sealed(epoch, digest))
    }

    fn note_sealed(&mut self, epoch: u64, digest: Option<[u8; 32]>) -> Sealed {
        self.epoch = epoch;
        let sealed = Sealed {
            length: self.length(),
            footer_crc: self.crc,
            sha256: digest,
        };
        self.sealed = Some(sealed.clone());
        // nothing more can change: the bytes now live only in the file
        self.data = ResidentData::default();
        sealed
    }
}

#[cfg(test)]
#[path = "log_chunk_crc32c_tests.rs"]
mod crc32c_tests;

#[cfg(test)]
#[path = "log_chunk_identity_tests.rs"]
mod identity_tests;

#[cfg(test)]
#[path = "log_chunk_identified_write_tests.rs"]
mod identified_write_tests;

#[cfg(test)]
#[path = "log_chunk_publication_tests.rs"]
mod publication_tests;

#[cfg(test)]
#[path = "log_chunk_publication_write_tests.rs"]
mod publication_write_tests;

#[path = "log_chunk_record_write.rs"]
mod record_write;

#[cfg(test)]
#[path = "log_chunk_resident_tests.rs"]
mod resident_tests;
