// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! The log chunks a replica node holds: one file per chunk, opened when first used.
//!
//! Each file is a `LogChunk` (see `crate::log_chunk`): its length comes from replaying its own
//! records, so the node keeps no length table and a restart needs no recovery pass beyond opening
//! a chunk when something asks for it.
use super::log_op::{
    LogOpReply, LogOpRequest, FLAG_SEAL_SHA256, OP_APPEND, OP_IDENTITY, OP_READ, OP_SEAL, OP_TAIL, OP_TRUNCATE, OP_INITIALIZE, OP_FENCE, OP_STORAGE,
};
use super::native_storage_authority::{FileSync, OwnerState, PendingOwnershipSync};
use crate::log_chunk::{LogChunk, LogChunkOpenMode, LogError, RecordCache};
use crate::ObjectError;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// A chunk of one log: the size a writer fills before it switches to the next.
pub const LOG_CHUNK_LIMIT: u64 = 64 * 1024 * 1024;
pub(super) const MAX_GROUP_REQUESTS: usize = 64;
/// Chunk files held open at once. A SEALED chunk past this is closed (least recently used first)
/// and reopened when something reads it again; nothing is refused for it.
pub const MAX_OPEN_LOG_CHUNKS: usize = 256;
/// Open tails at once: chunks that can still change keep all of their bytes in memory, so this is
/// what bounds the heap together with the record cache. A tail is never closed to make room.
pub const DEFAULT_TAIL_BUDGET: usize = 64;
/// Bytes of sealed-chunk records kept for the next read, for the whole node.
pub const DEFAULT_RECORD_CACHE_BYTES: usize = 64 * 1024 * 1024;
/// The refusal for one more tail than the budget allows. It is retryable: a tail frees its slot
/// when it is sealed, and a writer that sees this asks again.
pub const TAIL_BUDGET_MESSAGE: &str = "too many log chunk tails are open on this replica; retry";

pub struct LogChunkStore {
    dir: Arc<Path>,
    chunks: BTreeMap<(u64, u64), LogChunk>,
    /// Recency indexes for sealed handles only, ordered by age and by chunk.
    used: BTreeMap<(u64, u64), u64>,
    sealed_by_age: BTreeSet<(u64, (u64, u64))>,
    tick: u64,
    max_sealed_open: usize,
    tail_budget: usize,
    /// Records of sealed chunks, shared by all of them.
    cache: RecordCache,
    /// Chunks with applied records that no sync has covered yet (deferred mode).
    // The group committer bounds the batch size. Keep the keys sorted for
    // deterministic sync order and retain their backing storage between groups.
    dirty: Vec<(u64, u64)>,
    /// Syncs completed, one per chunk per group.
    commits: u64,
    syncer: fn(&File) -> std::io::Result<()>,
    publication_writes: bool,
    native_authority_present: bool,
    native_authority: Option<super::native_storage_authority::NativeStorageAuthority>,
    // Pending keys fence mutations during directory sync. Keep the transition buffer between batches.
    completing_native_batch: Vec<((u64, u64), OwnerState)>,
    completing_native_replies: Vec<Result<LogOpReply, ObjectError>>,
    native_batch_paths: Vec<PathBuf>,
    native_batch_syncs: Vec<PendingSync>,
    publication_payload_limit: usize,
    // Release ownership after all cached chunk handles.
    directory_lock: Option<Arc<File>>,
}

/// What the committer fsyncs after it has released the replica lock.
pub struct PendingSync {
    key: (u64, u64),
    file: Arc<File>,
    length: u64,
    position: u64,
    syncer: fn(&File) -> std::io::Result<()>,
    // A dropped pending file must stop owning bytes before ownership is released.
    _directory_lock: Arc<File>,
}

pub(super) struct PendingFreshBatch {
    files: Vec<PendingSync>,
    files_synced: bool,
}

#[cfg(test)]
struct FreshFileWork {
    files: [Option<FileSync>; MAX_GROUP_REQUESTS / 2],
    _directory_lock: Arc<File>,
}

#[cfg(test)]
struct FreshFileWorker {
    requests: Option<std::sync::mpsc::SyncSender<FreshFileWork>>,
    replies: std::sync::mpsc::Receiver<std::io::Result<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

#[cfg(test)]
thread_local! {
    static FRESH_FILE_WORKER: std::cell::RefCell<Option<FreshFileWorker>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
impl FreshFileWorker {
    fn start() -> Result<Self, ObjectError> {
        let (requests, work) = std::sync::mpsc::sync_channel::<FreshFileWork>(1);
        let (reply, replies) = std::sync::mpsc::sync_channel(1);
        let thread = std::thread::Builder::new().name("native-chunk-sync".into()).spawn(move || {
            while let Ok(files) = work.recv() {
                let synced = files.files.into_iter().flatten().try_for_each(|file| (file.syncer)(&file.file));
                if reply.send(synced).is_err() {
                    break;
                }
            }
        }).map_err(|error| ObjectError::Corruption(format!("could not start fresh file sync worker: {error}")))?;
        Ok(Self { requests: Some(requests), replies, thread: Some(thread) })
    }

    fn sync(&self, first: &[PendingSync], second: &[PendingSync]) -> Result<(), ObjectError> {
        let files = std::array::from_fn(|index| second.get(index).map(|pending| FileSync {
            file: Arc::clone(&pending.file),
            syncer: pending.syncer,
        }));
        let stopped = || ObjectError::Corruption("fresh file synchronization worker stopped".into());
        let work = FreshFileWork {
            files,
            _directory_lock: Arc::clone(&second[0]._directory_lock),
        };
        self.requests.as_ref().unwrap().send(work).map_err(|_| stopped())?;
        // Drain this job before propagating a local panic so it cannot leave a
        // stale response for the next request on this writer thread.
        let first = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sync_pending(first)));
        let second = self.replies.recv();
        let first = first.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        let second = second.map_err(|_| stopped())?
            .map_err(|error| ObjectError::Corruption(format!("log chunk sync failed: {error}")));
        first.and(second)
    }
}

#[cfg(test)]
impl Drop for FreshFileWorker {
    fn drop(&mut self) {
        drop(self.requests.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
#[test]
fn fresh_file_worker_drains_a_failed_reply_when_the_caller_panics() {
    fn panic_sync(_: &File) -> std::io::Result<()> {
        panic!("injected caller-side file sync panic");
    }
    fn fail_sync(_: &File) -> std::io::Result<()> {
        Err(std::io::Error::other("injected worker-side file sync error"))
    }
    fn ok_sync(_: &File) -> std::io::Result<()> {
        Ok(())
    }

    let file = Arc::new(File::open(file!()).unwrap());
    let pending = |syncer| PendingSync {
        key: (1, 1),
        file: Arc::clone(&file),
        length: 0,
        position: 0,
        syncer,
        _directory_lock: Arc::clone(&file),
    };
    let worker = FreshFileWorker::start().unwrap();
    let first = [pending(panic_sync as fn(&File) -> std::io::Result<()>)];
    let second = [pending(fail_sync)];
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| worker.sync(&first, &second))).is_err());
    worker.sync(&[pending(ok_sync)], &[pending(ok_sync)]).unwrap();
}

impl PendingFreshBatch {
    pub(super) fn needs_directory_sync(&self) -> bool {
        !self.files.is_empty()
    }

    pub(super) fn last_file_for_worker(&self) -> Option<FileSync> {
        (self.files.len() > 1).then(|| {
            let last = self.files.last().unwrap();
            FileSync {
                file: Arc::clone(&last.file),
                syncer: last.syncer,
            }
        })
    }

    pub(super) fn sync_files(&mut self, worker_has_last: bool) -> Result<(), ObjectError> {
        let count = self.files.len() - usize::from(worker_has_last);
        #[cfg(target_os = "linux")]
        if count > 1 {
            use std::os::fd::AsRawFd;

            // Queue writeback for later files before the first blocking sync.
            // The advisory requests never replace the durability checks below.
            for pending in &self.files[1..count] {
                // The live File owns the descriptor for the whole call.
                unsafe {
                    libc::sync_file_range(pending.file.as_raw_fd(), 0, 0, libc::SYNC_FILE_RANGE_WRITE);
                }
            }
        }
        #[cfg(test)]
        static PARALLEL: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        #[cfg(test)]
        if !worker_has_last && count > 1 && *PARALLEL.get_or_init(|| {
            std::env::var("MATRIXOBJECT_TEST_PARALLEL_FRESH_SYNC").as_deref() == Ok("true")
        }) {
            let (first, second) = self.files.split_at(count.div_ceil(2));
            FRESH_FILE_WORKER.with_borrow_mut(|worker| {
                if worker.is_none() {
                    *worker = Some(FreshFileWorker::start()?);
                }
                worker.as_ref().unwrap().sync(first, second)
            })?;
            self.files_synced = true;
            return Ok(());
        }
        sync_pending(&self.files[..count])?;
        self.files_synced = !worker_has_last;
        Ok(())
    }

    pub(super) fn finish_worker_file_sync(&mut self) {
        self.files_synced = true;
    }
}


fn sync_data(file: &File) -> std::io::Result<()> {
    file.sync_data()
}

fn create_log_directory(dir: &Path) -> std::io::Result<()> {
    let directory = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    #[cfg(unix)]
    let stop = {
        let mut existing = directory;
        while !existing.try_exists()? {
            existing = existing
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
        }
        existing
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(existing)
            .to_path_buf()
    };
    std::fs::create_dir_all(directory)?;
    // Persist each new directory entry, including the supplied directory when a caller
    // just created it. This is startup work, not an append or sealed-read operation.
    #[cfg(unix)]
    {
        let mut current = directory;
        loop {
            File::open(current)?.sync_all()?;
            if current == stop {
                break;
            }
            let parent = current
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            if parent == current {
                break;
            }
            current = parent;
        }
    }
    Ok(())
}
/// Make every pending handle durable. Takes no lock: the caller must not hold one.
pub fn sync_pending(pending: &[PendingSync]) -> Result<(), ObjectError> {
    for one in pending {
        (one.syncer)(&one.file)
            .map_err(|error| ObjectError::Corruption(format!("log chunk sync failed: {error}")))?;
    }
    Ok(())
}

/// What a node says when a writer's epoch is behind the chunk's: the client parses the number.
pub(super) const STALE_EPOCH_PREFIX: &str =
    "log chunk writer epoch is stale; the chunk is at epoch ";
pub(super) const SEALED_MESSAGE: &str = "log chunk is sealed";

pub(super) fn to_object_error(error: LogError) -> ObjectError {
    match error {
        LogError::Fenced { current } => {
            ObjectError::PreconditionFailed(format!("{STALE_EPOCH_PREFIX}{current}"))
        }
        LogError::Sealed => ObjectError::PreconditionFailed(SEALED_MESSAGE.into()),
        LogError::Overlap => {
            ObjectError::PreconditionFailed("log chunk bytes differ from bytes already held".into())
        }
        LogError::Window => {
            ObjectError::PreconditionFailed("log chunk reorder window is full".into())
        }
        LogError::SealMismatch => ObjectError::PreconditionFailed(
            "log chunk has records waiting; it cannot seal yet".into(),
        ),
        LogError::Bounds(what) => ObjectError::InvalidArgument(format!("log chunk bound: {what}")),
        LogError::Corrupt(message) => ObjectError::Corruption(message),
        LogError::Io(error) => {
            ObjectError::Corruption(format!("log chunk storage failed: {error}"))
        }
        LogError::Unavailable => ObjectError::Corruption(
            "log chunk is unavailable after a failed write or sync; reopen to recover".into(),
        ),
    }
}

impl LogChunkStore {
    /// Create a store without claiming its directory. The first operation that opens a chunk
    /// takes exclusive ownership; pending sync handles retain that ownership.
    /// Page-only replicas can therefore be constructed without reserving log storage.
    /// `dir` is created if it is missing.
    pub fn open(dir: &Path) -> std::io::Result<Self> {
        Self::with_limits(
            dir,
            MAX_OPEN_LOG_CHUNKS,
            DEFAULT_TAIL_BUDGET,
            DEFAULT_RECORD_CACHE_BYTES,
        )
    }

    /// At most `max_sealed_open` sealed chunk files open at once, at most `tail_budget` open
    /// tails (each holds its bytes in memory), and `cache_bytes` of sealed-chunk records kept for
    /// reads. The two kinds of chunk are limited apart, so a read of a sealed chunk never waits for
    /// a tail to go.
    pub fn with_limits(
        dir: &Path,
        max_sealed_open: usize,
        tail_budget: usize,
        cache_bytes: usize,
    ) -> std::io::Result<Self> {
        create_log_directory(dir)?;
        Ok(Self {
            dir: Arc::from(dir),
            directory_lock: None,
            chunks: BTreeMap::new(),
            used: BTreeMap::new(),
            sealed_by_age: BTreeSet::new(),
            tick: 0,
            max_sealed_open: max_sealed_open.max(1),
            tail_budget,
            cache: RecordCache::new(cache_bytes),
            dirty: Vec::new(),
            commits: 0,
            syncer: sync_data,
            publication_writes: false,
            native_authority_present: super::native_storage_authority::NativeStorageAuthority::path(dir).try_exists()?,
            native_authority: None,
            completing_native_batch: Vec::new(),
            completing_native_replies: Vec::new(),
            native_batch_paths: Vec::new(),
            native_batch_syncs: Vec::new(),
            publication_payload_limit: super::log_op::MAX_OP_DATA + 256,
        })
    }

    /// Explicit integration/deployment guard, disabled by default. This is not fresh-allocation,
    /// membership or metadata lease authorization; the upper protocol must provide those.
    pub(crate) fn set_publication_writes(&mut self, enabled: bool) { self.publication_writes = enabled; }
    #[cfg(test)]
    pub(super) fn native_anchor_commits(&self) -> usize {
        self.native_authority.as_ref().unwrap().anchor_commits
    }
    pub(crate) fn set_publication_payload_limit(&mut self, limit: usize) { self.publication_payload_limit = limit; }

    pub(super) fn recover_native_authority_for_serving(&mut self) -> std::io::Result<()> {
        if self.native_authority_present {
            let recovery = self.native_authority().map(|_| ()).map_err(std::io::Error::other);
            // A read-only node can still serve unrelated page requests if its
            // native registry is damaged. Native operations will fail closed.
            if self.publication_writes {
                recovery?;
            }
        }
        Ok(())
    }

    fn native_authority(&mut self) -> Result<&mut super::native_storage_authority::NativeStorageAuthority,ObjectError> {
        self.claim_directory()?;
        if self.native_authority.is_none() {
            self.native_authority=Some(super::native_storage_authority::NativeStorageAuthority::open(&self.dir)
                .map_err(|e| ObjectError::Corruption(format!("native storage authority recovery failed: {e}")))?);
            self.native_authority_present=true;
        }
        Ok(self.native_authority.as_mut().unwrap())
    }
    /// Chunks open now.
    #[cfg(test)]
    pub fn open_chunks(&self) -> usize {
        self.chunks.len()
    }
    /// Open chunks that can still change; each holds all of its bytes in memory.
    pub fn open_tails(&self) -> usize {
        self.chunks.len() - self.open_sealed()
    }
    /// Bytes of sealed-chunk records held for reads. Never above the cache bound.
    #[cfg(test)]
    pub fn cache_bytes(&self) -> usize {
        self.cache.bytes()
    }
    #[cfg(test)]
    pub fn is_open(&self, volume: u64, chunk: u64) -> bool {
        self.chunks.contains_key(&(volume, chunk))
    }
    /// Open sealed chunks.
    pub fn open_sealed(&self) -> usize {
        self.sealed_by_age.len()
    }

    fn touch_sealed(&mut self, key: (u64, u64), insert_missing: bool) {
        use std::collections::btree_map::Entry;

        match self.used.entry(key) {
            // The newest handle already has the desired eviction priority.
            Entry::Occupied(entry) if *entry.get() == self.tick => return,
            Entry::Occupied(mut entry) => {
                self.tick += 1;
                let previous = entry.insert(self.tick);
                self.sealed_by_age.remove(&(previous, key));
            }
            Entry::Vacant(entry) if insert_missing => {
                self.tick += 1;
                entry.insert(self.tick);
            }
            Entry::Vacant(_) => return,
        }
        self.sealed_by_age.insert((self.tick, key));
    }
    /// Close the least recently used sealed chunk that has nothing waiting for a sync. An open
    /// tail, or any chunk with dirty state, is never closed. False when there was none to close.
    fn close_one_sealed(&mut self, keep: Option<(u64, u64)>) -> bool {
        let victim = self
            .sealed_by_age
            .iter()
            .find(|(_, key)| {
                Some(*key) != keep && self.dirty.binary_search(key).is_err()
                    && !self.completing_native_batch.iter().any(|(pending, _)| pending == key)
            })
            .copied();
        let Some((age, key)) = victim else {
            return false;
        };
        self.sealed_by_age.remove(&(age, key));
        self.chunks.remove(&key);
        self.used.remove(&key);
        true
    }
    /// Close sealed chunks, least recently used first, until no more than the limit are open (or
    /// the rest have a sync still to come).
    fn trim_sealed(&mut self, keep: Option<(u64, u64)>) {
        while self.open_sealed() > self.max_sealed_open {
            if !self.close_one_sealed(keep) {
                break;
            }
        }
    }

    fn path(&self, volume: u64, chunk: u64) -> PathBuf {
        let mut path = PathBuf::new();
        self.write_path(&mut path, volume, chunk);
        path
    }

    fn write_path(&self, path: &mut PathBuf, volume: u64, chunk: u64) {
        use std::io::Write as _;

        // Two fixed-width hexadecimal identifiers, a separator, and the suffix.
        let mut name = [0; 16 + 1 + 16 + 4];
        write!(&mut name[..], "{volume:016x}-{chunk:016x}.log").unwrap();
        let directory = self.dir.as_os_str();
        path.clear();
        path.reserve(directory.len() + 1 + name.len());
        path.as_mut_os_string().push(directory);
        path.push(std::str::from_utf8(&name).unwrap());
    }

    #[cfg(feature = "metadata-consensus")]
    pub(super) fn retire_confirmed_native_member(
        &mut self,
        incarnation: [u8; 16],
        owner: &super::native_storage_authority::StorageOwner,
    ) -> Result<(), ObjectError> {
        self.check_native_batch_key((owner.volume, owner.chunk))?;
        if !self.native_authority_present {
            return Err(ObjectError::PreconditionFailed(
                "native storage authority is not initialized".into(),
            ));
        }
        self.claim_directory()?;
        let path = self.path(owner.volume, owner.chunk);
        let io_error = |error: std::io::Error| ObjectError::Corruption(error.to_string());
        let exists = path.try_exists().map_err(io_error)?;
        self.native_authority()?
            .retire(incarnation, owner, exists)
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::WouldBlock {
                    ObjectError::PreconditionFailed(error.to_string())
                } else {
                    io_error(error)
                }
            })?;

        let key = (owner.volume, owner.chunk);
        self.chunks.remove(&key);
        self.dirty.retain(|dirty| *dirty != key);
        if let Some(age) = self.used.remove(&key) {
            self.sealed_by_age.remove(&(age, key));
        }
        if let Err(error) = std::fs::remove_file(path) {
            if error.kind() != std::io::ErrorKind::NotFound {
                return Err(io_error(error));
            }
        }
        self.verify_native_retirement(incarnation, owner)
    }

    /// Confirm a persistent ownership fence and durable absence of its physical file.
    #[cfg(feature = "metadata-consensus")]
    pub(super) fn verify_native_retirement(
        &mut self,
        incarnation: [u8; 16],
        owner: &super::native_storage_authority::StorageOwner,
    ) -> Result<(), ObjectError> {
        if !self.native_authority_present {
            return Err(ObjectError::PreconditionFailed(
                "native storage authority is not initialized".into(),
            ));
        }
        self.native_authority()?
            .verify_retired(incarnation, owner)
            .map_err(|error| ObjectError::PreconditionFailed(error.to_string()))?;
        let io_error = |error: std::io::Error| ObjectError::Corruption(error.to_string());
        if self.path(owner.volume, owner.chunk).try_exists().map_err(io_error)? {
            return Err(ObjectError::PreconditionFailed(
                "retired native storage file still exists".into(),
            ));
        }
        super::native_storage_authority::sync_directory(&self.dir).map_err(io_error)
    }

    fn claim_directory(&mut self) -> Result<(), ObjectError> {
        if self.directory_lock.is_some() {
            return Ok(());
        }
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(self.dir.join(".writer.lock"))
            .map_err(|error| {
                ObjectError::Corruption(format!(
                    "log chunk directory lock cannot be opened: {error}"
                ))
            })?;
        fs2::FileExt::try_lock_exclusive(&file).map_err(|error| {
            if error.kind() == std::io::ErrorKind::WouldBlock
                || error.raw_os_error() == fs2::lock_contended_error().raw_os_error()
            {
                ObjectError::PreconditionFailed(
                    "log chunk directory already has an active owner".into(),
                )
            } else {
                ObjectError::Corruption(format!("log chunk directory lock failed: {error}"))
            }
        })?;
        self.directory_lock = Some(Arc::new(file));
        Ok(())
    }

    fn chunk(
        &mut self,
        request: &LogOpRequest,
        create: bool,
        initialization: Option<(&Path, bool)>,
    ) -> Result<Option<&mut LogChunk>, ObjectError> {
        let key = (request.volume, request.chunk);
        if !self.chunks.contains_key(&key) {
            let fallback;
            let (path, fresh) = match initialization {
                Some(initialization) => initialization,
                None => {
                    fallback = self.path(request.volume, request.chunk);
                    (fallback.as_path(), false)
                }
            };
            // A missing-chunk query neither caches a handle nor reserves storage.
            if self.directory_lock.is_none()
                && !create
                && !path.try_exists().map_err(|error| {
                    ObjectError::Corruption(format!("log chunk lookup failed: {error}"))
                })?
            {
                return Ok(None);
            }
            self.claim_directory()?;
            let mode = if fresh {
                LogChunkOpenMode::CreateNew
            } else if request.version == 5
                && self.native_authority.as_ref().is_some_and(|authority| {
                    authority.is_ready(request.volume, request.chunk)
                })
            {
                LogChunkOpenMode::Initialized
            } else if create {
                LogChunkOpenMode::Create
            } else {
                LogChunkOpenMode::Existing
            };
            let read_hint = (request.op == OP_READ && request.length != 0)
                .then_some((request.offset, &mut self.cache));
            let opened = match LogChunk::open_with_read_hint(
                path, request.generation, LOG_CHUNK_LIMIT, mode, read_hint,
            ) {
                Err(LogError::Io(error))
                    if matches!(mode, LogChunkOpenMode::Existing | LogChunkOpenMode::Initialized)
                        && error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                result => result.map_err(to_object_error)?,
            };
            let sealed = opened.sealed().is_some();
            if !sealed && self.open_tails() >= self.tail_budget {
                // a tail keeps all its bytes: the budget refuses, and nothing is closed for it
                return Err(ObjectError::PreconditionFailed(TAIL_BUDGET_MESSAGE.into()));
            }
            self.chunks.insert(key, opened);
            if sealed {
                self.touch_sealed(key, true);
                self.trim_sealed(Some(key));
            }
        } else {
            self.touch_sealed(key, false);
        }
        self.claim_directory()?;
        let chunk = self.chunks.get_mut(&key).expect("opened log chunk exists");
        if chunk.generation() != request.generation {
            return Err(ObjectError::PreconditionFailed(
                "log chunk request names another generation".into(),
            ));
        }
        Ok(Some(chunk))
    }

    /// Replace the function that syncs a file (a test makes it slow or failing).
    #[cfg(test)]
    pub fn set_syncer(&mut self, syncer: fn(&File) -> std::io::Result<()>) {
        self.syncer = syncer;
    }

    pub fn has_dirty(&self) -> bool {
        !self.dirty.is_empty()
    }

    /// Syncs completed so far.
    #[cfg(test)]
    pub fn commits(&self) -> u64 {
        self.commits
    }

    /// Hand out one handle per dirty chunk and forget that they were dirty. The caller syncs them
    /// with `sync_pending` WITHOUT the replica lock and then calls `note_synced`.
    #[cfg(test)]
    pub fn take_pending_syncs(&mut self) -> Result<Vec<PendingSync>, ObjectError> {
        let mut pending = Vec::new();
        self.take_pending_syncs_into(&mut pending)?;
        Ok(pending)
    }

    pub(super) fn take_pending_syncs_into(&mut self, pending: &mut Vec<PendingSync>) -> Result<(), ObjectError> {
        pending.reserve(self.dirty.len());
        self.drain_pending_syncs(|sync| pending.push(sync))
    }

    pub(super) fn drain_pending_syncs(
        &mut self,
        mut take: impl FnMut(PendingSync),
    ) -> Result<(), ObjectError> {
        for key in self.dirty.drain(..) {
            if let Some(chunk) = self.chunks.get(&key).filter(|chunk| chunk.needs_sync()) {
                let (file, length) = chunk.shared_sync_handle();
                let ownership = self.directory_lock.as_ref().ok_or_else(|| {
                    ObjectError::Corruption("dirty log chunk has no directory owner".into())
                })?;
                take(PendingSync {
                    key,
                    file,
                    length,
                    position: chunk.file_position(),
                    syncer: self.syncer,
                    _directory_lock: Arc::clone(ownership),
                });
            }
        }
        Ok(())
    }

    pub fn note_synced(&mut self, done: &[PendingSync]) {
        for one in done {
            if let Some(chunk) = self.chunks.get_mut(&one.key) {
                chunk.note_synced_file(one.position, one.length);
                self.commits += 1;
            }
        }
    }

    /// Apply one operation. A mutation is durable when this returns (one sync per call).
    pub fn apply(&mut self, request: &LogOpRequest) -> Result<LogOpReply, ObjectError> {
        self.apply_with(request, true)
    }

    /// Apply one operation without syncing: the chunk is marked dirty, and the reply may be sent only
    /// after `take_pending_syncs`, `sync_pending` and `note_synced` have covered it.
    pub fn apply_deferred(&mut self, request: &LogOpRequest) -> Result<LogOpReply, ObjectError> {
        self.apply_with(request, false)
    }

    fn apply_with(
        &mut self,
        request: &LogOpRequest,
        commit: bool,
    ) -> Result<LogOpReply, ObjectError> {
        request.validate()?;
        if request.is_mutation() {
            self.check_native_batch_key((request.volume, request.chunk))?;
        }
        if request.op == super::log_op::OP_RETIREMENT_STATUS {
            #[cfg(feature = "metadata-consensus")]
            {
                let owner = super::native_storage_authority::StorageOwner {
                    volume: request.volume,
                    chunk: request.chunk,
                    generation: request.generation,
                    epoch: request.epoch,
                    initialization: request.initialization_tag().unwrap().to_vec(),
                    state: super::native_storage_authority::RETIRED,
                };
                self.verify_native_retirement(request.storage_incarnation().unwrap(), &owner)?;
                return Ok(request.retirement_reply(self.publication_payload_limit));
            }
            #[cfg(not(feature = "metadata-consensus"))]
            return Err(ObjectError::PreconditionFailed(
                "native retirement status is unavailable".into(),
            ));
        }
        if request.version >= 4 && request.is_mutation() && !self.publication_writes {
            return Err(ObjectError::PreconditionFailed("publication wire writes are disabled".into()));
        }
        if self.native_authority_present { self.native_authority()?; }
        if request.version==5 && request.op==OP_STORAGE {
            let root=self.native_authority()?.incarnation().map_err(|e| ObjectError::Corruption(e.to_string()))?;
            return Ok(LogOpReply { publication_supported:true,publication_protocol:5,
                publication_writes_enabled:self.publication_writes,publication_payload_limit:self.publication_payload_limit as u64,
                storage_hi:u64::from_le_bytes(root[..8].try_into().unwrap()),storage_lo:u64::from_le_bytes(root[8..].try_into().unwrap()),..Default::default() });
        }
        if request.version!=5 && self.native_authority.as_ref().is_some_and(|a| a.contains(request.volume,request.chunk)) {
            return Err(ObjectError::PreconditionFailed("native storage requires a physical incarnation".into()));
        }
        let initialization_path = (request.version == 5 && request.initializes_chunk())
            .then(|| self.path(request.volume, request.chunk));
        let mut fresh = false;
        if request.version==5 {
            let exists = initialization_path.as_deref().map(Path::try_exists).transpose()
                .map_err(|e| ObjectError::Corruption(e.to_string()))?.unwrap_or(false);
            let authority=self.native_authority()?;
            authority.verify_incarnation(request.storage_incarnation().unwrap()).map_err(|e| ObjectError::PreconditionFailed(e.to_string()))?;
            let initialization=request.initialization_tag().ok_or_else(|| ObjectError::InvalidArgument("native request lacks initialization".into()))?;
            if request.initializes_chunk() {
                fresh = authority.reserve((request.volume, request.chunk), request.generation, request.epoch, initialization, exists)
                    .map_err(|e| ObjectError::PreconditionFailed(e.to_string()))?;
            } else {
                authority.authorize(request.volume,request.chunk,request.generation,initialization).map_err(|e| ObjectError::PreconditionFailed(e.to_string()))?;
            }
        }
        self.apply_authorized(request, commit, initialization_path.as_deref().map(|path| (path, fresh)), true)
    }

    /// Apply a contiguous run of distinct fresh creates. None leaves the run unchanged.
    #[cfg(test)]
    pub(super) fn apply_fresh_sealed_batch(
        &mut self,
        requests: &[&LogOpRequest],
    ) -> Result<Option<std::vec::Drain<'_, Result<LogOpReply, ObjectError>>>, ObjectError> {
        self.apply_fresh_sealed_batch_with_sync(requests, crate::log_chunk::sync_log_directory)
    }

    #[cfg(test)]
    pub(super) fn apply_fresh_sealed_batch_with_sync(
        &mut self,
        requests: &[&LogOpRequest],
        sync_directory: impl FnOnce(&Path) -> std::io::Result<()>,
    ) -> Result<Option<std::vec::Drain<'_, Result<LogOpReply, ObjectError>>>, ObjectError> {
        let Some(mut batch) = self.prepare_fresh_sealed_batch(requests)? else {
            return Ok(None);
        };
        if batch.needs_directory_sync() {
            let synced = batch.sync_files(false).and_then(|()| sync_directory(&self.dir)
                .map_err(|error| ObjectError::Corruption(error.to_string())));
            if let Err(error) = synced {
                self.abandon_fresh_sealed_batch();
                return Err(error);
            }
        }
        self.finish_fresh_sealed_batch(batch).map(Some)
    }

    pub(super) fn fresh_batch_directory(&self) -> Arc<Path> {
        Arc::clone(&self.dir)
    }

    #[cfg(test)]
    pub(super) fn prepare_fresh_sealed_batch(
        &mut self,
        requests: &[&LogOpRequest],
    ) -> Result<Option<PendingFreshBatch>, ObjectError> {
        let Some(sync) = self.prepare_fresh_batch_reservations(requests)? else {
            return Ok(None);
        };
        self.finish_fresh_batch_reservations(requests, sync.sync()).map(Some)
    }

    pub(super) fn prepare_fresh_batch_reservations(
        &mut self,
        requests: &[&LogOpRequest],
    ) -> Result<Option<PendingOwnershipSync>, ObjectError> {
        if !(1..=MAX_GROUP_REQUESTS).contains(&requests.len())
            || !self.publication_writes || !self.native_authority_present
            || !self.completing_native_replies.is_empty()
            || !self.completing_native_batch.is_empty()
        {
            return Ok(None);
        }
        let mut prepared = std::mem::take(&mut self.completing_native_batch);
        let mut paths = std::mem::take(&mut self.native_batch_paths);
        if paths.len() < requests.len() {
            paths.resize_with(requests.len(), PathBuf::new);
        }
        let result = self.prepare_fresh_sealed_transitions(requests, &mut prepared, &mut paths);
        self.native_batch_paths = paths;
        if !matches!(result, Ok(Some(_))) {
            prepared.clear();
        }
        self.completing_native_batch = prepared;
        result
    }

    fn prepare_fresh_sealed_transitions(
        &mut self,
        requests: &[&LogOpRequest],
        prepared: &mut Vec<((u64, u64), OwnerState)>,
        paths: &mut [PathBuf],
    ) -> Result<Option<PendingOwnershipSync>, ObjectError> {
        use super::log_op::FLAG_CREATE_SEALED;

        prepared.reserve(requests.len());
        for (request, path) in requests.iter().zip(paths.iter_mut()) {
            if request.version != 5
                || request.op != OP_APPEND
                || request.flags != FLAG_CREATE_SEALED
                || request.validate().is_err()
            {
                return Ok(None);
            }
            let key = (request.volume, request.chunk);
            if prepared.iter().any(|(previous, _)| *previous == key)
                || self.chunks.contains_key(&key)
            {
                return Ok(None);
            }
            self.write_path(path, key.0, key.1);
            let Ok(authority) = self.native_authority() else {
                return Ok(None);
            };
            if authority.verify_incarnation(request.storage_incarnation().unwrap()).is_err() {
                return Ok(None);
            }
            let Ok(exists) = path.try_exists() else {
                return Ok(None);
            };
            let Ok(Some(owner)) = authority.prepare_reservation(
                key,
                request.generation,
                request.epoch,
                request.initialization_tag().unwrap(),
                exists,
            ) else {
                return Ok(None);
            };
            prepared.push((key, owner));
        }
        self.native_authority()?.prepare_reservation_sync(prepared)
            .map(Some)
            .map_err(|error| ObjectError::Corruption(error.to_string()))
    }

    pub(super) fn finish_fresh_batch_reservations(
        &mut self,
        requests: &[&LogOpRequest],
        synced: std::io::Result<()>,
    ) -> Result<PendingFreshBatch, ObjectError> {
        let mut prepared = std::mem::take(&mut self.completing_native_batch);
        let result = self.native_authority().and_then(|authority| {
            authority.finish_ownership_sync(&prepared, synced)
                .map_err(|error| ObjectError::Corruption(error.to_string()))
        });
        if let Err(error) = result {
            prepared.clear();
            self.completing_native_batch = prepared;
            return Err(error);
        }

        let paths = std::mem::take(&mut self.native_batch_paths);
        let mut replies = std::mem::take(&mut self.completing_native_replies);
        replies.extend(requests.iter().zip(paths.iter()).map(|(request, path)| {
            self.apply_authorized(request, false, Some((path, true)), false)
        }));
        let mut reply = replies.iter();
        prepared.retain_mut(|(_, owner)| {
            if reply.next().unwrap().is_ok() {
                *owner = owner.ready();
                true
            } else {
                false
            }
        });
        self.native_batch_paths = paths;
        self.completing_native_replies = replies;
        let mut files = std::mem::take(&mut self.native_batch_syncs);
        for &(key, _) in &prepared {
            let chunk = self.chunks.get(&key).expect("a staged sealed chunk is open");
            let (file, length) = chunk.shared_sync_handle();
            files.push(PendingSync {
                key,
                file,
                length,
                position: chunk.file_position(),
                syncer: self.syncer,
                _directory_lock: Arc::clone(self.directory_lock.as_ref().expect("staged chunk owns its directory")),
            });
        }
        self.completing_native_batch = prepared;
        Ok(PendingFreshBatch { files, files_synced: false })
    }

    pub(super) fn prepare_fresh_batch_ready_sync(
        &mut self,
        batch: &PendingFreshBatch,
    ) -> Result<PendingOwnershipSync, ObjectError> {
        self.note_synced_fresh_files(batch)?;
        self.prepare_fresh_batch_ready_record()
    }

    pub(super) fn note_synced_fresh_files(&mut self, batch: &PendingFreshBatch) -> Result<(), ObjectError> {
        if !batch.files_synced {
            return Err(ObjectError::Corruption("fresh chunk files have not been synchronized".into()));
        }
        self.note_synced(&batch.files);
        Ok(())
    }

    pub(super) fn prepare_fresh_batch_ready_record(&mut self) -> Result<PendingOwnershipSync, ObjectError> {
        let prepared = std::mem::take(&mut self.completing_native_batch);
        let result = self.native_authority().and_then(|authority| {
            authority.prepare_ready_sync(&prepared)
                .map_err(|error| ObjectError::Corruption(error.to_string()))
        });
        self.completing_native_batch = prepared;
        result
    }

    #[cfg(test)]
    pub(super) fn finish_fresh_sealed_batch(
        &mut self,
        batch: PendingFreshBatch,
    ) -> Result<std::vec::Drain<'_, Result<LogOpReply, ObjectError>>, ObjectError> {
        let synced = batch.needs_directory_sync().then(|| {
            self.prepare_fresh_batch_ready_sync(&batch).map(PendingOwnershipSync::sync)
        }).transpose()?;
        self.finish_fresh_batch_ready_sync(batch, synced)
    }

    pub(super) fn finish_fresh_batch_ready_sync(
        &mut self,
        mut batch: PendingFreshBatch,
        synced: Option<std::io::Result<()>>,
    ) -> Result<std::vec::Drain<'_, Result<LogOpReply, ObjectError>>, ObjectError> {
        let mut prepared = std::mem::take(&mut self.completing_native_batch);
        let result = self.native_authority().and_then(|authority| {
            match synced {
                Some(synced) => authority.finish_ownership_sync(&prepared, synced),
                None => authority.commit_distinct(&prepared),
            }.map_err(|error| ObjectError::Corruption(error.to_string()))
        });
        #[cfg(test)]
        if result.is_ok() && prepared.len() > 1 && std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_BATCHES").is_some() {
            eprintln!("NATIVE_OWNERSHIP_GROUP {}", prepared.len());
        }
        prepared.clear();

        self.completing_native_batch = prepared;
        batch.files.clear();
        self.native_batch_syncs = batch.files;
        self.trim_sealed(None);
        if let Err(error) = result {
            self.completing_native_replies.clear();
            return Err(error);
        }
        Ok(self.completing_native_replies.drain(..))
    }

    pub(super) fn abandon_fresh_sealed_batch(&mut self) {
        self.completing_native_batch.clear();
        self.completing_native_replies.clear();
    }

    #[cfg(test)]
    pub(super) fn native_batch_buffer_capacities(&self) -> (usize, usize, usize) {
        (
            self.completing_native_batch.capacity(),
            self.completing_native_replies.capacity(),
            self.native_batch_paths.iter().map(PathBuf::capacity).sum(),
        )
    }

    fn check_native_batch_key(&self, key: (u64, u64)) -> Result<(), ObjectError> {
        if self.completing_native_batch.iter().any(|(pending, _)| *pending == key) {
            return Err(ObjectError::PreconditionFailed(
                "native storage creation is synchronizing; retry".into(),
            ));
        }
        Ok(())
    }

    fn apply_authorized(
        &mut self,
        request: &LogOpRequest,
        commit: bool,
        initialization: Option<(&Path, bool)>,
        complete_owner: bool,
    ) -> Result<LogOpReply, ObjectError> {
        let key = (request.volume, request.chunk);
        let mut dirtied = false;
        let reply = self.apply_inner(request, commit, &mut dirtied, initialization, complete_owner);
        if request.seals_chunk()
            && !self.used.contains_key(&key)
            && self.chunks.get(&key).is_some_and(|chunk| chunk.sealed().is_some())
        {
            self.touch_sealed(key, true);
        }
        let mut reply = reply?;
        if request.version==5 {
            let authority=self.native_authority()?;
            if complete_owner && request.initializes_chunk() { authority.complete(request.volume,request.chunk).map_err(|e| ObjectError::Corruption(e.to_string()))?; }
            let root=authority.incarnation().map_err(|e| ObjectError::Corruption(e.to_string()))?;
            reply.storage_hi=u64::from_le_bytes(root[..8].try_into().unwrap());reply.storage_lo=u64::from_le_bytes(root[8..].try_into().unwrap());
        }
        if request.seals_chunk() && complete_owner {
            self.trim_sealed(None);
        }
        if dirtied {
            if complete_owner {
                if let Err(index) = self.dirty.binary_search(&key) {
                    self.dirty.insert(index, key);
                }
            }
        } else if request.op == OP_INITIALIZE || request.seals_chunk() || (commit && request.is_mutation()) {
            self.commits += 1;
        }
        Ok(reply)
    }

    fn apply_inner(
        &mut self,
        request: &LogOpRequest,
        commit: bool,
        dirtied: &mut bool,
        initialization: Option<(&Path, bool)>,
        sync_initialized_file_parent: bool,
    ) -> Result<LogOpReply, ObjectError> {
        let key = (request.volume, request.chunk);
        let writes_enabled = self.publication_writes;
        let payload_limit = self.publication_payload_limit;
        let completed_creation = request.version==5 && request.initializes_chunk()
            && self.native_authority.as_ref().is_some_and(|a| a.is_ready(request.volume,request.chunk));
        let create = request.is_mutation() && (request.version < 4 || request.initializes_chunk());
        let Some(chunk) = self.chunk(request, create, initialization)?
        else {
            // a chunk this replica has never held: it is empty, and asking creates nothing
            if request.version == 5 || (request.version >= 4 && (request.is_mutation() || matches!(request.op,OP_READ|OP_IDENTITY))) {
                return Err(ObjectError::PreconditionFailed("publication member is absent; verified history transfer is required".into()));
            }
            return Ok(LogOpReply { publication_supported: request.version >= 3,
                publication_protocol: if request.version>=4 {request.version} else {0},
                publication_writes_enabled: request.version>=4 && writes_enabled,
                publication_payload_limit: if request.version>=4 {payload_limit as u64} else {0},
                ..LogOpReply::default() });
        };
        if completed_creation && chunk.publication_initialization()!=request.initialization_tag() {
            return Err(ObjectError::Corruption("completed native initialization is missing from storage".into()));
        }
        // Wire versions 1 and 2 cannot express object publication boundaries. Their reads
        // must refuse these files rather than exposing an unpublished physical prefix.
        if chunk.has_publication_records() && request.version < 3 {
            return Err(ObjectError::PreconditionFailed(
                "publication-aware log protocol is required".into(),
            ));
        }
        if request.version >= 4 && !request.initializes_chunk() && (request.is_mutation() || matches!(request.op,OP_READ|OP_IDENTITY) || (request.version==5 && request.op==OP_TAIL)) {
            if chunk.publication_initialization() != request.initialization_tag() {
                return Err(ObjectError::PreconditionFailed("publication initialization identity differs".into()));
            }
            if request.is_mutation() && request.op != OP_FENCE && request.epoch != chunk.epoch() {
                return Err(ObjectError::PreconditionFailed("publication mutation requires the current fenced epoch".into()));
            }
        }
        match request.op {
            OP_INITIALIZE => chunk.initialize_publication(request.epoch, request.initialization_tag().expect("validated initialization request")).map_err(to_object_error)?,
            OP_FENCE => {
                chunk.fence_publication(request.epoch).map_err(to_object_error)?;
                if commit { chunk.commit().map_err(to_object_error)?; } else { *dirtied=true; }
            }
            OP_APPEND if request.initializes_chunk() && !(completed_creation && chunk.sealed().is_some()) => {
                let seal = if sync_initialized_file_parent {
                    LogChunk::initialize_and_seal_publication
                } else {
                    *dirtied = true;
                    LogChunk::prepare_fresh_publication_seal
                };
                seal(chunk, request.epoch,
                    request.initialization_tag().expect("validated initialization"), &request.data,
                    request.attempt_tag().expect("validated identified append")).map_err(to_object_error)?;
            }
            OP_APPEND if request.seals_chunk() => {
                // A READY owner already persisted the sealed file's directory
                // entry. An exact sealed retry only needs record verification.
                chunk.append_and_seal_publication(request.epoch, request.offset, &request.data,
                    request.attempt_tag().expect("validated identified append")).map_err(to_object_error)?;
            }
            OP_APPEND => {
                if request.version >= 4 {
                    chunk.append_published(request.epoch,request.offset,&request.data,request.attempt_tag().expect("validated identified append"),request.published_length)
                } else if let Some(tag) = request.attempt_tag() {
                    chunk.append_identified(request.epoch, request.offset, &request.data, tag)
                } else {
                    chunk.append(request.epoch, request.offset, &request.data)
                }.map_err(to_object_error)?;
                if commit {
                    chunk.commit().map_err(to_object_error)?;
                } else {
                    *dirtied = chunk.needs_sync();
                }
            }
            OP_SEAL => {
                if request.version >= 4 {
                    chunk.seal_publication(request.epoch, request.flags & FLAG_SEAL_SHA256 != 0)
                } else { chunk.seal(request.epoch, request.flags & FLAG_SEAL_SHA256 != 0) }.map_err(to_object_error)?;
            }
            OP_TRUNCATE => {
                chunk
                    .truncate(request.epoch, request.offset)
                    .map_err(to_object_error)?;
                if commit {
                    chunk.commit().map_err(to_object_error)?;
                } else {
                    *dirtied = true;
                }
            }
            OP_TAIL | OP_READ | OP_IDENTITY => {}
            _ => {
                return Err(ObjectError::InvalidArgument(
                    "unknown log chunk operation".into(),
                ))
            }
        }
        let sealed = chunk.sealed();
        let durable = chunk.durable_length();
        let mut reply = LogOpReply {
            length: chunk.length(),
            // a deferred mutation is answered only after the group's sync, so its length is durable then
            durable_length: if *dirtied {
                chunk.length()
            } else {
                chunk.durable_length()
            },
            epoch: chunk.epoch(),
            sealed: sealed.is_some(),
            crc: chunk.footer_crc(),
            sha256: sealed
                .and_then(|s| s.sha256)
                .map(|d| d.to_vec())
                .unwrap_or_default(),
            data: Vec::new(),
            published_length: if request.version >= 3 { if *dirtied {chunk.published_length()} else {chunk.durable_published_length().map_err(to_object_error)?} } else { 0 },
            publication_mode: request.version >= 3 && chunk.has_publication_records(),
            publication_supported: request.version >= 3,
            chunk_present: request.version >= 3,
            publication_protocol: if request.version>=4 {request.version} else {0},
            publication_writes_enabled: request.version>=4 && writes_enabled,
                publication_payload_limit: if request.version>=4 {payload_limit as u64} else {0},
            ..Default::default()
        };
        if request.version >= 4 {
            if let Some(tag) = chunk.publication_initialization() {
                reply.initialization_present=true;
                reply.initialization_hi=u64::from_le_bytes(tag[..8].try_into().unwrap());
                reply.initialization_lo=u64::from_le_bytes(tag[8..].try_into().unwrap());
            }
        }
        let record = if request.version >= 3 && request.op == OP_TAIL {
            chunk.durable_publication_record().map_err(to_object_error)?
        } else if request.op == OP_IDENTITY {
            chunk.durable_record_observation(request.offset).map_err(to_object_error)?
        } else { None };
        if let Some(record) = record {
            reply.record_present = true;
            reply.record_offset = record.identity.offset;
            reply.record_length = record.identity.length;
            if let Some(tag) = record.identity.attempt_tag {
                reply.record_identified = true;
                reply.attempt_hi = u64::from_le_bytes(tag[..8].try_into().unwrap());
                reply.attempt_lo = u64::from_le_bytes(tag[8..].try_into().unwrap());
            }
            if request.version >= 3 {
                reply.record_publication = record.published_length.is_some();
                reply.record_published_length = record.published_length.unwrap_or(0);
            }
        }
        if request.op == OP_READ {
            // never above the durable length: an applied byte that no sync has covered is invisible
            let wanted =
                (request.length as u64).min((if request.version >= 3 { reply.published_length } else { durable }).saturating_sub(request.offset)) as usize;
            let mut data = Vec::new();
            let chunk = self.chunks.get(&key).expect("the chunk was opened above");
            if wanted != 0 || request.version < 3 {
                chunk.read_into(request.offset, wanted, &mut self.cache, &mut data).map_err(to_object_error)?;
            }
            reply.data = data;
        }
        Ok(reply)
    }
}

#[cfg(test)]
#[path = "log_chunk_store_limits_tests.rs"]
mod limits_tests;

#[cfg(test)]
#[path = "log_chunk_generation_fencing_tests.rs"]
mod generation_fencing_tests;

#[cfg(test)]
#[path = "log_chunk_directory_ownership_tests.rs"]
mod directory_ownership_tests;

#[cfg(test)]
#[path = "log_chunk_publication_protocol_tests.rs"]
mod publication_protocol_tests;

#[cfg(test)]
#[path = "log_publication_query_tests.rs"]
mod publication_query_tests;

#[cfg(test)]
#[path = "guarded_publication_wire_tests.rs"]
mod guarded_wire_tests;
