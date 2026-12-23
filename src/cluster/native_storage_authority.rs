// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Durable creation ownership. The anchor commits a checksummed registry prefix before ACK.
//! One entry per chunk transition; appends and reads only consult the resident index.
use prost::Message;
use ring::rand::{SecureRandom, SystemRandom};
use std::collections::hash_map::Entry as MapEntry;
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex, MutexGuard, OnceLock};
const REGISTRY_MAGIC: &[u8] = b"MOSRSOWNER1";
const ANCHOR_MAGIC: &[u8] = b"MOSRSANCHOR1";
const MAX_RECORD: usize = 512;
const MAX_ANCHOR: usize = 2048;
const RECORD_OVERHEAD: usize = 4 + 32;
const MAX_RECORD_FRAME: usize = RECORD_OVERHEAD + MAX_RECORD;
const REGISTRY_WRITE_BUFFER: usize = 4096;
const MAX_REPLAY_RESERVATION: u64 = 128 * 1024;
const PENDING: u32 = 1;
const READY: u32 = 2;
pub(super) const RETIRED: u32 = 3;
fn invalid(s: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}
fn digest(bytes: &[u8]) -> [u8; 32] {
    crate::chunk_integrity::sha256(bytes)
}
pub(super) fn sync_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}
#[derive(Clone, PartialEq, Eq, Message)]
pub(super) struct StorageOwner {
    #[prost(uint64, tag = "1")]
    pub volume: u64,
    #[prost(uint64, tag = "2")]
    pub chunk: u64,
    #[prost(uint32, tag = "3")]
    pub generation: u32,
    #[prost(uint64, tag = "4")]
    pub epoch: u64,
    #[prost(bytes = "vec", tag = "5")]
    pub initialization: Vec<u8>,
    #[prost(uint32, tag = "6")]
    pub state: u32,
}
#[derive(Clone, Copy)]
pub(super) struct OwnerState {
    epoch: u64,
    initialization: [u8; 16],
    generation: u32,
    state: u32,
}
impl OwnerState {
    pub(super) fn ready(self) -> Self {
        Self { state: READY, ..self }
    }

    fn from_wire(owner: &StorageOwner) -> io::Result<Self> {
        crate::ChunkId::new(owner.volume, owner.chunk)
            .map_err(|_| invalid("invalid owner coordinates"))?;
        let initialization = owner
            .initialization
            .as_slice()
            .try_into()
            .map_err(|_| invalid("invalid native storage owner"))?;
        if owner.generation == 0
            || owner.epoch == 0
            || initialization == [0; 16]
            || !matches!(owner.state, PENDING | READY | RETIRED)
        {
            return Err(invalid("invalid native storage owner"));
        }
        Ok(Self {
            epoch: owner.epoch,
            initialization,
            generation: owner.generation,
            state: owner.state,
        })
    }
    fn same_identity(&self, other: &Self) -> bool {
        self.generation == other.generation
            && self.epoch == other.epoch
            && self.initialization == other.initialization
    }
}
#[derive(Clone, PartialEq, Message)]
struct Entry {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(uint64, tag = "2")]
    sequence: u64,
    #[prost(bytes = "vec", tag = "3")]
    previous: Vec<u8>,
    #[prost(message, optional, tag = "4")]
    owner: Option<StorageOwner>,
}
#[derive(Clone, PartialEq, Message)]
struct Anchor {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(bytes = "vec", tag = "2")]
    incarnation: Vec<u8>,
    #[prost(uint64, tag = "3")]
    length: u64,
    #[prost(uint64, tag = "4")]
    sequence: u64,
    #[prost(bytes = "vec", tag = "5")]
    digest: Vec<u8>,
}
struct AnchorPaths {
    directory: PathBuf,
    published: PathBuf,
    pending: PathBuf,
    #[cfg(all(target_os = "linux", feature = "replica-server"))]
    exchange_paths: OnceLock<Option<(std::ffi::CString, std::ffi::CString)>>,
}

impl AnchorPaths {
    fn new(directory: PathBuf) -> Self {
        Self {
            published: directory.join("anchor"),
            pending: directory.join("anchor.pending"),
            directory,
            #[cfg(all(target_os = "linux", feature = "replica-server"))]
            exchange_paths: OnceLock::new(),
        }
    }
}

struct OwnershipFiles {
    paths: AnchorPaths,
    registry: File,
    registry_worker: OnceLock<Option<RegistrySyncWorker>>,
    #[cfg(all(target_os = "linux", feature = "replica-server"))]
    recycle_anchor: OnceLock<bool>,
}

struct RegistrySyncWorker {
    requests: Option<mpsc::SyncSender<RegistrySyncRequest>>,
    results: Mutex<mpsc::Receiver<RegistrySyncResult>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

pub(super) struct FileSync {
    pub(super) file: Arc<File>,
    pub(super) syncer: fn(&File) -> io::Result<()>,
}

struct RegistrySyncRequest {
    directory: Option<Arc<Path>>,
    last_file: Option<FileSync>,
    #[cfg(all(target_os = "linux", feature = "replica-server"))]
    writeback_range: Option<(i64, i64)>,
}

fn sync_registry_data(registry: &File) -> io::Result<()> {
    // Linux fdatasync persists the data and extent metadata required to read
    // it back, including file length. Registry creation syncs the directory.
    #[cfg(target_os = "linux")]
    {
        registry.sync_data()
    }
    #[cfg(not(target_os = "linux"))]
    {
        registry.sync_all()
    }
}

impl RegistrySyncWorker {
    fn new(registry: &File) -> io::Result<Self> {
        let registry = registry.try_clone()?;
        let (requests, work) = mpsc::sync_channel::<RegistrySyncRequest>(1);
        let (reply, results) = mpsc::sync_channel(1);
        let registry_first = std::env::var("MATRIXOBJECT_REPLICA_READY_REGISTRY_FIRST")
            .as_deref() == Ok("true");
        let thread = std::thread::Builder::new()
            .name("native-ready-registry".into())
            .spawn(move || {
                while let Ok(RegistrySyncRequest {
                    directory,
                    last_file,
                    #[cfg(all(target_os = "linux", feature = "replica-server"))]
                    writeback_range,
                }) = work.recv() {
                    #[cfg(all(target_os = "linux", feature = "replica-server"))]
                    if let Some((offset, length)) = writeback_range.filter(|_| {
                        !registry_first && (directory.is_some() || last_file.is_some())
                    }) {
                        use std::os::fd::AsRawFd;

                        // The live registry owns the descriptor. The blocking
                        // registry sync below still makes the suffix durable.
                        unsafe {
                            libc::sync_file_range(
                                registry.as_raw_fd(), offset, length, libc::SYNC_FILE_RANGE_WRITE,
                            );
                        }
                    }
                    // This suffix is not authoritative until its anchor is published.
                    // Start its sync while the caller is syncing the other chunk files.
                    let registry_synced =
                        (registry_first && (directory.is_some() || last_file.is_some()))
                            .then(|| sync_registry_data(&registry));
                    #[cfg(test)]
                    let file_start = last_file.as_ref().map(|_| std::time::Instant::now());
                    let file_synced = last_file.as_ref().map_or(Ok(()), |work| (work.syncer)(&work.file));
                    #[cfg(test)]
                    let file_elapsed = file_start.map(|start| start.elapsed());
                    #[cfg(test)]
                    let start = directory.as_ref().map(|_| std::time::Instant::now());
                    let synced = directory.as_deref().map_or(Ok(()), sync_directory);
                    #[cfg(test)]
                    let directory_elapsed = start.map(|start| start.elapsed());
                    let result = file_synced.and(synced).and_then(|()| {
                        registry_synced.unwrap_or_else(|| sync_registry_data(&registry))
                    });
                    if reply.send(RegistrySyncResult {
                        result,
                        #[cfg(test)]
                        directory_elapsed,
                        #[cfg(test)]
                        file_elapsed,
                    }).is_err() {
                        break;
                    }
                }
            })?;
        Ok(Self {
            requests: Some(requests),
            results: Mutex::new(results),
            thread: Some(thread),
        })
    }

    fn start(&self, request: RegistrySyncRequest) -> Option<RegistrySyncInFlight<'_>> {
        let results = self.results.lock().ok()?;
        self.requests.as_ref()?.send(request).ok()?;
        Some(RegistrySyncInFlight { results: Some(results) })
    }
}

impl Drop for RegistrySyncWorker {
    fn drop(&mut self) {
        drop(self.requests.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

pub(super) struct RegistrySyncInFlight<'a> {
    results: Option<MutexGuard<'a, mpsc::Receiver<RegistrySyncResult>>>,
}

pub(super) struct RegistrySyncResult {
    pub(super) result: io::Result<()>,
    #[cfg(test)]
    pub(super) directory_elapsed: Option<std::time::Duration>,
    #[cfg(test)]
    pub(super) file_elapsed: Option<std::time::Duration>,
}

impl RegistrySyncInFlight<'_> {
    pub(super) fn finish(mut self) -> RegistrySyncResult {
        self.results.take().unwrap().recv()
            .unwrap_or_else(|_| RegistrySyncResult {
                result: Err(io::Error::other("ownership registry sync worker stopped")),
                #[cfg(test)]
                directory_elapsed: None,
                #[cfg(test)]
                file_elapsed: None,
            })
    }
}

impl Drop for RegistrySyncInFlight<'_> {
    fn drop(&mut self) {
        // Consume abandoned results so the next batch cannot observe an earlier sync.
        if let Some(results) = self.results.take() {
            let _ = results.recv();
        }
    }
}

pub(super) struct NativeStorageAuthority {
    files: Arc<OwnershipFiles>,
    anchor: Anchor,
    entry_buffer: Entry,
    owners: HashMap<(u64, u64), OwnerState>,
    poisoned: bool,
    ownership_sync_in_flight: bool,
    #[cfg(test)]
    pub(super) anchor_commits: usize,
}

pub(super) struct PendingOwnershipSync {
    files: Arc<OwnershipFiles>,
    anchor: [u8; MAX_ANCHOR],
    anchor_len: usize,
    registry_synced: bool,
    reservation: bool,
    #[cfg(all(target_os = "linux", feature = "replica-server"))]
    writeback_range: Option<(i64, i64)>,
    #[cfg(all(target_os = "linux", feature = "replica-server"))]
    spare_anchor: Option<File>,
}

#[cfg(test)]
#[derive(Default)]
pub(super) struct OwnershipSyncTimings {
    pub(super) registry: std::cell::Cell<std::time::Duration>,
    pub(super) anchor_file: std::cell::Cell<std::time::Duration>,
    pub(super) anchor_publish: std::cell::Cell<std::time::Duration>,
}

impl PendingOwnershipSync {
    #[cfg(all(target_os = "linux", feature = "replica-server"))]
    fn recycle_anchor_enabled(&self) -> bool {
        use std::os::fd::AsRawFd;

        *self.files.recycle_anchor.get_or_init(|| {
            match std::env::var_os("MATRIXOBJECT_REPLICA_RECYCLE_OWNERSHIP_ANCHOR") {
                Some(value) => value == "true",
                None => {
                    let mut stats = std::mem::MaybeUninit::<libc::statfs>::uninit();
                    // The registry keeps its descriptor open for this call, and
                    // a successful fstatfs initializes the result.
                    let result = unsafe {
                        libc::fstatfs(self.files.registry.as_raw_fd(), stats.as_mut_ptr())
                    };
                    result == 0 && unsafe { stats.assume_init().f_type as u64 }
                        == libc::EXT4_SUPER_MAGIC as u64
                }
            }
        })
    }

    pub(super) fn start_ready_anchor_writeback(&mut self) -> io::Result<()> {
        #[cfg(all(target_os = "linux", feature = "replica-server"))]
        {
            use std::os::fd::AsRawFd;

            static EARLY_WRITEBACK: OnceLock<bool> = OnceLock::new();
            if self.recycle_anchor_enabled() && *EARLY_WRITEBACK.get_or_init(|| {
                std::env::var("MATRIXOBJECT_REPLICA_EARLY_READY_ANCHOR_WRITEBACK").as_deref() == Ok("true")
            }) {
                let spare = NativeStorageAuthority::write_spare_anchor(
                    &self.files.paths, &self.anchor[..self.anchor_len],
                )?;
                // This is only a writeback hint. Publication still follows a
                // blocking data sync and successful chunk and registry syncs.
                unsafe {
                    libc::sync_file_range(spare.as_raw_fd(), 0, 0, libc::SYNC_FILE_RANGE_WRITE);
                }
                self.spare_anchor = Some(spare);
            }
        }
        Ok(())
    }

    pub(super) fn sync(self) -> io::Result<()> {
        self.sync_with_timings(#[cfg(test)] None)
    }

    pub(super) fn sync_with_timings(
        self,
        #[cfg(test)] timings: Option<&OwnershipSyncTimings>,
    ) -> io::Result<()> {
        static OVERLAP: OnceLock<bool> = OnceLock::new();
        static OVERLAP_RESERVATION: OnceLock<bool> = OnceLock::new();
        let registry_worker = if !self.registry_synced
            && (*OVERLAP.get_or_init(|| {
                std::env::var("MATRIXOBJECT_REPLICA_OVERLAP_OWNERSHIP_SYNC").as_deref() == Ok("true")
            }) || (self.reservation && *OVERLAP_RESERVATION.get_or_init(|| {
                std::env::var("MATRIXOBJECT_REPLICA_OVERLAP_RESERVATION_SYNC").as_deref() == Ok("true")
            })))
        {
            self.start_registry_sync(None, None)
        } else {
            None
        };
        if !self.registry_synced && registry_worker.is_none() {
            #[cfg(test)]
            let started = timings.map(|_| std::time::Instant::now());
            sync_registry_data(&self.files.registry)?;
            #[cfg(test)]
            if let Some((timings, started)) = timings.zip(started) {
                timings.registry.set(started.elapsed());
            }
        }
        // The spare anchor may be synchronized before the registry. Its name
        // cannot become authoritative until the registry completes.
        let before_publish = || registry_worker.map_or(Ok(()), |worker| {
            #[cfg(test)]
            let started = timings.map(|_| std::time::Instant::now());
            let result = worker.finish().result;
            #[cfg(test)]
            if let Some((timings, started)) = timings.zip(started) {
                timings.registry.set(started.elapsed());
            }
            result
        });
        #[cfg(all(target_os = "linux", feature = "replica-server"))]
        {
            if let Some(spare) = &self.spare_anchor {
                return NativeStorageAuthority::sync_and_publish_spare_anchor(
                    &self.files.paths, || spare.sync_data(), before_publish,
                    #[cfg(test)] timings,
                );
            }
            if self.recycle_anchor_enabled() {
                return NativeStorageAuthority::recycle_anchor_frame(
                    &self.files.paths, &self.anchor[..self.anchor_len], before_publish,
                    #[cfg(test)] timings,
                );
            }
        }
        NativeStorageAuthority::persist_anchor_frame(
            &self.files.paths, &self.anchor[..self.anchor_len], before_publish,
            #[cfg(test)] timings,
        )
    }

    pub(super) fn start_registry_sync(
        &self,
        directory: Option<Arc<Path>>,
        last_file: Option<FileSync>,
    ) -> Option<RegistrySyncInFlight<'_>> {
        self.files.registry_worker
            .get_or_init(|| RegistrySyncWorker::new(&self.files.registry).ok())
            .as_ref()?
            .start(RegistrySyncRequest {
                directory,
                last_file,
                #[cfg(all(target_os = "linux", feature = "replica-server"))]
                writeback_range: self.writeback_range,
            })
    }

    pub(super) fn finish_registry_sync(
        &mut self,
        synced: io::Result<()>,
    ) -> io::Result<()> {
        synced?;
        self.registry_synced = true;
        Ok(())
    }
}

impl NativeStorageAuthority {
    pub(super) fn path(root: &Path) -> PathBuf {
        root.join(".native-authority")
    }
    pub(super) fn open(root: &Path) -> io::Result<Self> {
        let directory = Self::path(root);
        let fresh = match std::fs::create_dir(&directory) {
            Ok(()) => {
                sync_directory(root)?;
                true
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => false,
            Err(e) => return Err(e),
        };
        let mut registry = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(fresh)
            .open(directory.join("owners"))?;
        let paths = AnchorPaths::new(directory);
        let anchor = if fresh {
            let mut incarnation = [0; 16];
            SystemRandom::new()
                .fill(&mut incarnation)
                .map_err(|_| invalid("storage randomness unavailable"))?;
            if incarnation == [0; 16] {
                return Err(invalid("storage randomness returned zero"));
            }
            let mut header = REGISTRY_MAGIC.to_vec();
            header.extend_from_slice(&incarnation);
            registry.write_all(&header)?;
            registry.sync_all()?;
            sync_directory(&paths.directory)?;
            let anchor = Anchor {
                version: 1,
                incarnation: incarnation.to_vec(),
                length: header.len() as u64,
                sequence: 0,
                digest: digest(&header).to_vec(),
            };
            Self::persist_anchor(&paths, &anchor)?;
            anchor
        } else {
            Self::read_anchor(&paths.published)?
        };
        if anchor.version != 1
            || anchor.incarnation.len() != 16
            || anchor.incarnation.iter().all(|b| *b == 0)
            || anchor.digest.len() != 32
            || anchor.length < (REGISTRY_MAGIC.len() + 16) as u64
            || registry.metadata()?.len() < anchor.length
        {
            return Err(invalid("invalid native storage anchor"));
        }
        registry.seek(SeekFrom::Start(0))?;
        // Buffer only the anchored prefix. A crash can leave an uncommitted suffix.
        let mut committed = BufReader::with_capacity(
            64 * 1024,
            Read::by_ref(&mut registry).take(anchor.length),
        );
        let mut header = [0; REGISTRY_MAGIC.len() + 16];
        committed.read_exact(&mut header)?;
        if !header.starts_with(REGISTRY_MAGIC)
            || header[REGISTRY_MAGIC.len()..] != anchor.incarnation
        {
            return Err(invalid("storage identity differs from registry"));
        }
        let mut position = header.len() as u64;
        let mut previous = digest(&header);
        let mut sequence = 0;
        if anchor.sequence > (anchor.length - position) / (RECORD_OVERHEAD as u64 + 1) {
            return Err(invalid("storage anchor sequence exceeds its committed length"));
        }
        let mut owners = HashMap::new();
        // Most owners have a reservation and a ready record. Bound the hint
        // because recovery has yet to validate any of those records.
        let expected_owners = (anchor.sequence / 2).min(MAX_REPLAY_RESERVATION) as usize;
        owners
            .try_reserve(expected_owners)
            .map_err(|_| io::Error::other("could not reserve the storage replay index"))?;
        let mut payload = [0; MAX_RECORD];
        let mut canonical = [0; MAX_RECORD];
        let mut entry = Entry {
            owner: Some(StorageOwner::default()),
            ..Default::default()
        };
        while position < anchor.length {
            if anchor.length - position < 4 {
                return Err(invalid("truncated committed storage entry"));
            }
            let mut size = [0; 4];
            committed.read_exact(&mut size)?;
            let size = u32::from_be_bytes(size) as usize;
            if size == 0 || size > MAX_RECORD || anchor.length - position < 4 + size as u64 + 32 {
                return Err(invalid("invalid committed storage entry size"));
            }
            let payload = &mut payload[..size];
            committed.read_exact(payload)?;
            let mut checksum = [0; 32];
            committed.read_exact(&mut checksum)?;
            if digest(payload) != checksum {
                return Err(invalid("storage entry checksum differs"));
            }
            // Merge into an empty message while retaining both byte buffers.
            entry.version = 0;
            entry.sequence = 0;
            entry.previous.clear();
            let owner = entry.owner.as_mut().expect("replay buffer has an owner");
            owner.initialization.clear();
            *owner = StorageOwner {
                initialization: std::mem::take(&mut owner.initialization),
                ..Default::default()
            };
            entry.merge(&*payload)
                .map_err(|_| invalid("invalid storage entry protobuf"))?;
            if entry.version != 1
                || entry.sequence != sequence + 1
                || entry.previous != previous
                || entry.encoded_len() != size
                || entry.encode(&mut &mut canonical[..size]).is_err()
                || canonical[..size] != *payload
            {
                return Err(invalid(
                    "storage entry history is not canonical and consecutive",
                ));
            }
            let owner = entry
                .owner.as_ref()
                .ok_or_else(|| invalid("storage entry lacks owner"))?;
            let key = (owner.volume, owner.chunk);
            let owner = OwnerState::from_wire(owner)?;
            let slot = owners.entry(key);
            let previous_owner = match &slot {
                MapEntry::Occupied(entry) => Some(entry.get()),
                MapEntry::Vacant(_) => None,
            };
            Self::check_transition(previous_owner, &owner)?;
            slot.insert_entry(owner);
            sequence += 1;
            previous = checksum;
            position += 4 + size as u64 + 32;
        }
        drop(committed);
        if sequence != anchor.sequence || previous.as_slice() != anchor.digest {
            return Err(invalid("storage anchor does not bind committed history"));
        }
        // Data-file changes follow an anchored PENDING entry. An unanchored suffix cannot
        // authorize creation or reads, and may be removed after an interrupted commit.
        if registry.metadata()?.len() != position {
            registry.set_len(position)?;
            registry.sync_all()?;
        }
        registry.seek(SeekFrom::Start(position))?;
        Ok(Self {
            files: Arc::new(OwnershipFiles {
                paths,
                registry,
                registry_worker: OnceLock::new(),
                #[cfg(all(target_os = "linux", feature = "replica-server"))]
                recycle_anchor: OnceLock::new(),
            }),
            anchor,
            entry_buffer: Entry {
                version: 1,
                previous: vec![0; 32],
                owner: Some(StorageOwner {
                    initialization: vec![0; 16],
                    ..Default::default()
                }),
                ..Default::default()
            },
            owners,
            poisoned: false,
            ownership_sync_in_flight: false,
            #[cfg(test)]
            anchor_commits: 0,
        })
    }
    fn read_anchor(path: &Path) -> io::Result<Anchor> {
        let mut bytes = Vec::new();
        File::open(path)?
            .take((MAX_ANCHOR + 1) as u64)
            .read_to_end(&mut bytes)?;
        if bytes.len() > MAX_ANCHOR
            || bytes.len() < ANCHOR_MAGIC.len() + 32
            || !bytes.starts_with(ANCHOR_MAGIC)
        {
            return Err(invalid("invalid storage anchor envelope"));
        }
        let end = bytes.len() - 32;
        if digest(&bytes[..end]).as_slice() != &bytes[end..] {
            return Err(invalid("storage anchor checksum differs"));
        }
        let payload = &bytes[ANCHOR_MAGIC.len()..end];
        let anchor =
            Anchor::decode(payload).map_err(|_| invalid("invalid storage anchor protobuf"))?;
        if anchor.encode_to_vec() != payload {
            return Err(invalid("noncanonical storage anchor"));
        }
        Ok(anchor)
    }
    fn persist_anchor(paths: &AnchorPaths, anchor: &Anchor) -> io::Result<()> {
        let (frame, len) = Self::encode_anchor(anchor)?;
        Self::persist_anchor_frame(paths, &frame[..len], || Ok(()), #[cfg(test)] None)
    }

    fn encode_anchor(anchor: &Anchor) -> io::Result<([u8; MAX_ANCHOR], usize)> {
        let payload_start = ANCHOR_MAGIC.len();
        let payload_end = payload_start + anchor.encoded_len();
        if payload_end > MAX_ANCHOR - 32 {
            return Err(invalid("storage anchor too large"));
        }
        let mut bytes = [0; MAX_ANCHOR];
        bytes[..payload_start].copy_from_slice(ANCHOR_MAGIC);
        anchor
            .encode(&mut &mut bytes[payload_start..payload_end])
            .map_err(|_| invalid("storage anchor encoding failed"))?;
        let checksum = digest(&bytes[..payload_end]);
        bytes[payload_end..payload_end + 32].copy_from_slice(&checksum);
        Ok((bytes, payload_end + 32))
    }

    fn persist_anchor_frame(
        paths: &AnchorPaths,
        frame: &[u8],
        before_publish: impl FnOnce() -> io::Result<()>,
        #[cfg(test)] timings: Option<&OwnershipSyncTimings>,
    ) -> io::Result<()> {
        #[cfg(test)]
        let file_started = timings.map(|_| std::time::Instant::now());
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&paths.pending)?;
        file.write_all(frame)?;
        file.sync_all()?;
        drop(file);
        #[cfg(test)]
        if let Some((timings, started)) = timings.zip(file_started) {
            timings.anchor_file.set(started.elapsed());
        }
        before_publish()?;
        #[cfg(test)]
        let publish_started = timings.map(|_| std::time::Instant::now());
        std::fs::rename(&paths.pending, &paths.published)?;
        sync_directory(&paths.directory)?;
        #[cfg(test)]
        if let Some((timings, started)) = timings.zip(publish_started) {
            timings.anchor_publish.set(started.elapsed());
        }
        Ok(())
    }

    #[cfg(all(target_os = "linux", feature = "replica-server"))]
    fn recycle_anchor_frame(
        paths: &AnchorPaths,
        frame: &[u8],
        before_publish: impl FnOnce() -> io::Result<()>,
        #[cfg(test)] timings: Option<&OwnershipSyncTimings>,
    ) -> io::Result<()> {
        // Linux data sync also persists the frame length after a resize.
        Self::sync_and_publish_spare_anchor(
            paths, || Self::write_spare_anchor(paths, frame)?.sync_data(), before_publish,
            #[cfg(test)] timings,
        )
    }

    #[cfg(all(target_os = "linux", feature = "replica-server"))]
    fn sync_and_publish_spare_anchor(
        paths: &AnchorPaths,
        sync: impl FnOnce() -> io::Result<()>,
        before_publish: impl FnOnce() -> io::Result<()>,
        #[cfg(test)] timings: Option<&OwnershipSyncTimings>,
    ) -> io::Result<()> {
        #[cfg(test)]
        let file_started = timings.map(|_| std::time::Instant::now());
        sync()?;
        #[cfg(test)]
        if let Some((timings, started)) = timings.zip(file_started) {
            timings.anchor_file.set(started.elapsed());
        }
        before_publish()?;
        #[cfg(test)]
        let publish_started = timings.map(|_| std::time::Instant::now());
        Self::publish_spare_anchor(paths)?;
        #[cfg(test)]
        if let Some((timings, started)) = timings.zip(publish_started) {
            timings.anchor_publish.set(started.elapsed());
        }
        Ok(())
    }

    #[cfg(all(target_os = "linux", feature = "replica-server"))]
    fn write_spare_anchor(paths: &AnchorPaths, frame: &[u8]) -> io::Result<File> {
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&paths.pending)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.nlink() != 1 {
            return Err(invalid("invalid spare ownership anchor"));
        }
        file.write_all(frame)?;
        if metadata.len() > frame.len() as u64 {
            file.set_len(frame.len() as u64)?;
        }
        Ok(file)
    }

    #[cfg(all(target_os = "linux", feature = "replica-server"))]
    fn publish_spare_anchor(paths: &AnchorPaths) -> io::Result<()> {
        use std::os::unix::ffi::OsStrExt;

        let (pending, published) = paths.exchange_paths.get_or_init(|| {
            let pending = std::ffi::CString::new(paths.pending.as_os_str().as_bytes()).ok()?;
            let published = std::ffi::CString::new(paths.published.as_os_str().as_bytes()).ok()?;
            Some((pending, published))
        }).as_ref().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "invalid ownership anchor path")
        })?;
        // Both path buffers are live for the call. The authority's writer
        // owns the unpublished slot until the directory sync completes.
        let exchanged = unsafe {
            libc::syscall(
                libc::SYS_renameat2, libc::AT_FDCWD, pending.as_ptr(),
                libc::AT_FDCWD, published.as_ptr(),
                libc::RENAME_EXCHANGE,
            )
        };
        if exchanged != 0 {
            let error = io::Error::last_os_error();
            if !matches!(error.raw_os_error(), Some(libc::ENOSYS | libc::EINVAL | libc::EOPNOTSUPP)) {
                return Err(error);
            }
            std::fs::rename(&paths.pending, &paths.published)?;
        }
        sync_directory(&paths.directory)
    }
    fn check_transition(
        previous: Option<&OwnerState>,
        owner: &OwnerState,
    ) -> io::Result<()> {
        match previous {
            None if owner.state == PENDING => Ok(()),
            Some(old)
                if old.same_identity(owner)
                    && ((old.state == PENDING && owner.state == READY)
                        || (old.state != RETIRED && owner.state == RETIRED)) =>
            {
                Ok(())
            }
            _ => Err(invalid("native storage ownership cannot be reassigned")),
        }
    }
    fn healthy(&self) -> io::Result<()> {
        if self.poisoned {
            Err(invalid("native storage authority needs recovery"))
        } else {
            Ok(())
        }
    }
    fn commit(&mut self, key: (u64, u64), owner: OwnerState) -> io::Result<()> {
        self.commit_distinct(&[(key, owner)])
    }

    pub(super) fn commit_distinct(&mut self, transitions: &[((u64, u64), OwnerState)]) -> io::Result<()> {
        if !self.append_distinct(transitions)? {
            return Ok(());
        }
        #[cfg(test)]
        let registry_started = {
            static TRACE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            TRACE.get_or_init(|| {
                std::env::var_os("MATRIXOBJECT_TEST_TRACE_OWNERSHIP_PERSISTENCE").is_some()
            }).then(std::time::Instant::now)
        };
        sync_registry_data(&self.files.registry)?;
        #[cfg(test)]
        let anchor_started = registry_started.map(|_| std::time::Instant::now());
        Self::persist_anchor(&self.files.paths, &self.anchor)?;
        #[cfg(test)]
        if let Some((registry, anchor)) = registry_started.zip(anchor_started) {
            let anchor_ns = anchor.elapsed().as_nanos();
            let registry_ns = anchor.duration_since(registry).as_nanos();
            let ((volume, chunk), owner) = transitions[0];
            eprintln!(
                "NATIVE_OWNERSHIP_PERSISTENCE volume={volume} chunk={chunk} state={} transitions={} registry_sync_ns={registry_ns} anchor_ns={anchor_ns}",
                owner.state, transitions.len(),
            );
        }
        self.publish_distinct(transitions);
        Ok(())
    }

    pub(super) fn prepare_ready_sync(
        &mut self,
        transitions: &[((u64, u64), OwnerState)],
    ) -> io::Result<PendingOwnershipSync> {
        if transitions.is_empty() || transitions.iter().any(|(_, owner)| owner.state != READY) {
            return Err(invalid("expected a nonempty batch of ready transitions"));
        }
        self.prepare_ownership_sync(transitions)
    }

    pub(super) fn prepare_reservation_sync(
        &mut self,
        transitions: &[((u64, u64), OwnerState)],
    ) -> io::Result<PendingOwnershipSync> {
        if transitions.is_empty() || transitions.iter().any(|(_, owner)| owner.state != PENDING) {
            return Err(invalid("expected a nonempty batch of reservations"));
        }
        let mut pending = self.prepare_ownership_sync(transitions)?;
        pending.reservation = true;
        Ok(pending)
    }

    #[cfg(test)]
    pub(super) fn prepare_fresh_handoff_sync(
        &mut self,
        ready: &[((u64, u64), OwnerState)],
        reservations: &[((u64, u64), OwnerState)],
    ) -> io::Result<PendingOwnershipSync> {
        if ready.is_empty() || reservations.is_empty()
            || ready.iter().any(|(_, owner)| owner.state != READY)
            || reservations.iter().any(|(_, owner)| owner.state != PENDING)
        {
            return Err(invalid("expected ready owners followed by fresh reservations"));
        }
        let mut transitions = Vec::with_capacity(ready.len() + reservations.len());
        transitions.extend_from_slice(ready);
        transitions.extend_from_slice(reservations);
        self.prepare_ownership_sync(&transitions)
    }

    fn prepare_ownership_sync(
        &mut self,
        transitions: &[((u64, u64), OwnerState)],
    ) -> io::Result<PendingOwnershipSync> {
        #[cfg(all(target_os = "linux", feature = "replica-server"))]
        let previous_length = self.anchor.length;
        self.append_distinct(transitions)?;
        // Reserve early writeback for ready batches with multiple files to sync.
        #[cfg(all(target_os = "linux", feature = "replica-server"))]
        let writeback_range = if transitions.len() > 1 && transitions[0].1.state == READY {
            i64::try_from(previous_length).ok().zip(
                i64::try_from(self.anchor.length - previous_length).ok(),
            )
        } else {
            None
        };
        let (anchor, anchor_len) = Self::encode_anchor(&self.anchor)?;
        self.ownership_sync_in_flight = true;
        // The committed owner map is still valid for reads. A second writer must wait.
        self.poisoned = false;
        Ok(PendingOwnershipSync {
            files: Arc::clone(&self.files),
            anchor,
            anchor_len,
            registry_synced: false,
            reservation: false,
            #[cfg(all(target_os = "linux", feature = "replica-server"))]
            writeback_range,
            #[cfg(all(target_os = "linux", feature = "replica-server"))]
            spare_anchor: None,
        })
    }

    pub(super) fn finish_ownership_sync(
        &mut self,
        transitions: &[((u64, u64), OwnerState)],
        synced: io::Result<()>,
    ) -> io::Result<()> {
        if !self.ownership_sync_in_flight {
            return Err(invalid("no ownership sync is in flight"));
        }
        self.ownership_sync_in_flight = false;
        self.poisoned = true;
        synced?;
        self.publish_distinct(transitions);
        Ok(())
    }

    fn append_distinct(&mut self, transitions: &[((u64, u64), OwnerState)]) -> io::Result<bool> {
        self.healthy()?;
        if self.ownership_sync_in_flight {
            return Err(io::Error::new(io::ErrorKind::WouldBlock, "ownership is syncing"));
        }
        if transitions.is_empty() {
            return Ok(false);
        }
        for (index, (key, owner)) in transitions.iter().enumerate() {
            if transitions[..index].iter().any(|(previous, _)| previous == key) {
                return Err(invalid("duplicate owner transition"));
            }
            Self::check_transition(self.owners.get(key), owner)?;
        }
        // Any partial suffix is uncommitted until its final anchor is published.
        self.poisoned = true;
        if let [(key, owner)] = transitions {
            let mut record = [0; MAX_RECORD_FRAME];
            let len = self.encode_transition(*key, *owner, &mut record)?;
            (&self.files.registry).write_all(&record[..len])?;
        } else {
            let mut buffer = [0; REGISTRY_WRITE_BUFFER];
            let mut used = 0;
            for &(key, owner) in transitions {
                if buffer.len() - used < MAX_RECORD_FRAME {
                    (&self.files.registry).write_all(&buffer[..used])?;
                    used = 0;
                }
                used += self.encode_transition(key, owner, &mut buffer[used..])?;
            }
            (&self.files.registry).write_all(&buffer[..used])?;
        }
        Ok(true)
    }

    fn publish_distinct(&mut self, transitions: &[((u64, u64), OwnerState)]) {
        #[cfg(test)]
        {
            self.anchor_commits += 1;
        }
        self.owners.extend(transitions.iter().copied());
        self.poisoned = false;
    }

    fn encode_transition(
        &mut self,
        key: (u64, u64),
        owner: OwnerState,
        record: &mut [u8],
    ) -> io::Result<usize> {
        let sequence = self
            .anchor
            .sequence
            .checked_add(1)
            .ok_or_else(|| invalid("storage sequence exhausted"))?;
        let entry = &mut self.entry_buffer;
        entry.sequence = sequence;
        entry.previous.copy_from_slice(&self.anchor.digest);
        let encoded_owner = entry.owner.as_mut().expect("entry buffer has an owner");
        encoded_owner.volume = key.0;
        encoded_owner.chunk = key.1;
        encoded_owner.generation = owner.generation;
        encoded_owner.epoch = owner.epoch;
        encoded_owner.initialization.copy_from_slice(&owner.initialization);
        encoded_owner.state = owner.state;
        let size = entry.encoded_len();
        if size > MAX_RECORD {
            return Err(invalid("storage entry too large"));
        }
        let payload_end = 4 + size;
        record[..4].copy_from_slice(&(size as u32).to_be_bytes());
        entry.encode(&mut &mut record[4..payload_end])
            .map_err(|_| invalid("storage entry encoding failed"))?;
        let checksum = digest(&record[4..payload_end]);
        record[payload_end..payload_end + 32].copy_from_slice(&checksum);
        let length = self
            .anchor
            .length
            .checked_add((payload_end + 32) as u64)
            .ok_or_else(|| invalid("storage registry exhausted"))?;
        self.anchor.sequence = sequence;
        self.anchor.length = length;
        self.anchor.digest.copy_from_slice(&checksum);
        Ok(payload_end + 32)
    }
    pub(super) fn incarnation(&self) -> io::Result<[u8; 16]> {
        self.healthy()?;
        Ok(self.anchor.incarnation.as_slice().try_into().unwrap())
    }
    pub(super) fn is_ready(&self, volume: u64, chunk: u64) -> bool {
        self.owners
            .get(&(volume, chunk))
            .is_some_and(|o| o.state == READY)
    }
    pub(super) fn contains(&self, volume: u64, chunk: u64) -> bool {
        self.owners.contains_key(&(volume, chunk))
    }
    pub(super) fn verify_incarnation(&self, incarnation: [u8; 16]) -> io::Result<()> {
        if self.incarnation()? != incarnation {
            return Err(invalid("physical storage incarnation differs"));
        }
        Ok(())
    }
    #[cfg(test)]
    fn begin(&mut self, owner: StorageOwner, file_exists: bool) -> io::Result<()> {
        let initialization = owner.initialization.as_slice().try_into()
            .map_err(|_| invalid("invalid native storage owner"))?;
        self.reserve((owner.volume, owner.chunk), owner.generation, owner.epoch, initialization, file_exists)
            .map(|_| ())
    }
    pub(super) fn reserve(
        &mut self,
        key: (u64, u64),
        generation: u32,
        epoch: u64,
        initialization: [u8; 16],
        file_exists: bool,
    ) -> io::Result<bool> {
        let Some(owner) = self.prepare_reservation(key, generation, epoch, initialization, file_exists)? else {
            return Ok(false);
        };
        self.commit(key, owner)?;
        Ok(true)
    }

    pub(super) fn prepare_reservation(
        &self,
        key: (u64, u64),
        generation: u32,
        epoch: u64,
        initialization: [u8; 16],
        file_exists: bool,
    ) -> io::Result<Option<OwnerState>> {
        self.healthy()?;
        crate::ChunkId::new(key.0, key.1).map_err(|_| invalid("invalid owner coordinates"))?;
        if generation == 0 || epoch == 0 || initialization == [0; 16] {
            return Err(invalid("invalid native storage owner"));
        }
        let owner = OwnerState { generation, epoch, initialization, state: PENDING };
        if let Some(old) = self.owners.get(&key) {
            if !old.same_identity(&owner)
                || old.state == RETIRED
                || (old.state == READY && !file_exists)
            {
                return Err(invalid(
                    "initialized storage cannot be recreated or reassigned",
                ));
            }
            return Ok(None);
        }
        if file_exists {
            return Err(invalid(
                "unowned existing file cannot become native storage",
            ));
        }
        Ok(Some(owner))
    }
    pub(super) fn complete(&mut self, volume: u64, chunk: u64) -> io::Result<()> {
        let mut owner = self
            .owners
            .get(&(volume, chunk))
            .copied()
            .ok_or_else(|| invalid("native storage creation was not reserved"))?;
        if owner.state == READY {
            return self.healthy();
        }
        owner.state = READY;
        self.commit((volume, chunk), owner)
    }
    pub(super) fn authorize(
        &self,
        volume: u64,
        chunk: u64,
        generation: u32,
        initialization: [u8; 16],
    ) -> io::Result<()> {
        self.healthy()?;
        if !self.owners.get(&(volume, chunk)).is_some_and(|o| {
            o.state == READY && o.generation == generation && o.initialization == initialization
        }) {
            return Err(invalid("native storage member is not qualified"));
        }
        Ok(())
    }
    #[cfg(any(test, feature = "metadata-consensus"))]
    pub(super) fn retire(
        &mut self,
        incarnation: [u8; 16],
        expected: &StorageOwner,
        file_exists: bool,
    ) -> io::Result<()> {
        self.verify_incarnation(incarnation)?;
        let mut owner = OwnerState::from_wire(expected)?;
        let key = (expected.volume, expected.chunk);
        if let Some(current) = self.owners.get(&key) {
            if !current.same_identity(&owner) {
                return Err(invalid("native retirement owner differs"));
            }
            if current.state == RETIRED {
                return Ok(());
            }
        } else {
            // Use the existing durable transitions even if initialization
            // has never reached this replica. A crash can leave a reservation
            // that an exact retirement retry can complete.
            self.reserve(key, owner.generation, owner.epoch, owner.initialization, file_exists)?;
        }
        owner.state = RETIRED;
        self.commit(key, owner)
    }

    #[cfg(feature = "metadata-consensus")]
    pub(super) fn verify_retired(
        &self,
        incarnation: [u8; 16],
        expected: &StorageOwner,
    ) -> io::Result<()> {
        self.verify_incarnation(incarnation)?;
        let owner = OwnerState::from_wire(expected)?;
        if !self.owners.get(&(expected.volume, expected.chunk)).is_some_and(|current| {
            current.state == RETIRED && current.same_identity(&owner)
        }) {
            return Err(invalid("exact native retirement fence is missing"));
        }
        Ok(())
    }
}
#[cfg(test)]
#[path = "native_storage_authority_tests.rs"]
mod tests;
