// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! What bounds a replica's log chunk memory: sealed chunks are closed and reopened as reads need
//! them (never refused), tails are never closed, and only a separate tail budget refuses.
use super::*;
use std::path::PathBuf;

struct Dir(PathBuf);
impl Dir {
    fn new(name: &str) -> Self {
        Self::new_in(&std::env::temp_dir(), name)
    }
    fn new_in(parent: &std::path::Path, name: &str) -> Self {
        let path = parent.join(format!("logstorelimits-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn payload(chunk: u64, n: usize) -> Vec<u8> {
    (0..n).map(|i| (chunk as u8).wrapping_add((i * 3) as u8)).collect()
}
fn append(store: &mut LogChunkStore, chunk: u64, offset: u64, data: Vec<u8>) -> Result<LogOpReply, ObjectError> {
    store.apply(&LogOpRequest::append(1, chunk, 1, 1, offset, data))
}
fn seal(store: &mut LogChunkStore, chunk: u64) {
    store.apply(&LogOpRequest::seal(1, chunk, 1, 1, false)).unwrap();
}
fn read(store: &mut LogChunkStore, chunk: u64, offset: u64, length: usize) -> Result<Vec<u8>, ObjectError> {
    store.apply(&LogOpRequest::read(1, chunk, 1, offset, length as u32)).map(|reply| reply.data)
}
fn refused_for_the_tail_budget(error: &ObjectError) -> bool {
    matches!(error, ObjectError::PreconditionFailed(message) if message == TAIL_BUDGET_MESSAGE)
}

#[test]
#[ignore = "release-mode corpus benchmark on a dedicated local filesystem"]
fn measure_native_log_at_growing_corpora() {
    use std::time::Instant;

    const RECORD_BYTES: usize = 4096;
    const SAMPLES: usize = 512;
    let data = vec![0x57; RECORD_BYTES];
    let initialization = [1; 16];
    // On Linux, an optional tmpfs seed avoids paying durable synchronization for
    // setup. Copy and sync the closed fixture on the measurement filesystem.
    let seed_parent = std::env::var_os("MATRIXOBJECT_CORPUS_SEED_DIR").map(PathBuf::from);

    for background_chunks in [1024u64, 8192, 32768] {
        let dir = Dir::new(&format!("corpus-{background_chunks}"));
        let seed = seed_parent.as_ref().map(|parent| {
            Dir::new_in(parent, &format!("seed-{background_chunks}"))
        });
        let mut store = LogChunkStore::open(&seed.as_ref().unwrap_or(&dir).0).unwrap();
        store.set_publication_writes(true);
        let storage = store.apply(&LogOpRequest::storage_probe()).unwrap()
            .storage_incarnation().unwrap();
        let initialize = |chunk| {
            LogOpRequest::initialize_publication(1, chunk, 1, 1, initialization)
                .for_storage(storage, initialization)
        };
        let append = |chunk, index: usize| {
            let offset = (index * RECORD_BYTES) as u64;
            LogOpRequest::append_published(
                1, chunk, 1, 1, offset, data.clone(), (index as u128 + 1).to_le_bytes(),
                offset + RECORD_BYTES as u64, initialization,
            ).for_storage(storage, initialization)
        };
        for chunk in 1..=background_chunks {
            store.apply(&initialize(chunk)).unwrap();
            store.apply(&append(chunk, 0)).unwrap();
            let seal = LogOpRequest::seal_publication(1, chunk, 1, 1, initialization, false)
                .for_storage(storage, initialization);
            store.apply(&seal).unwrap();
        }
        drop(store);
        if let Some(seed) = seed {
            assert!(std::process::Command::new("cp")
                .arg("-a").arg(seed.0.join(".")).arg(&dir.0).status().unwrap().success());
            assert!(std::process::Command::new("sync")
                .arg("-f").arg(&dir.0).status().unwrap().success());
        }
        let mut store = LogChunkStore::open(&dir.0).unwrap();
        store.set_publication_writes(true);
        assert_eq!(store.apply(&LogOpRequest::storage_probe()).unwrap().storage_incarnation(), Some(storage));

        let mut reads = Vec::with_capacity(SAMPLES);
        for index in 0..SAMPLES {
            let chunk = 1 + (index as u64 * 104729 % background_chunks);
            let request = LogOpRequest::read_initialized_publication(
                1, chunk, 1, 0, RECORD_BYTES as u32, initialization,
            ).for_storage(storage, initialization);
            let start = Instant::now();
            let reply = store.apply(&request).unwrap();
            reads.push(start.elapsed());
            assert_eq!(reply.data, data);
        }

        let tail = background_chunks + 1;
        store.apply(&initialize(tail)).unwrap();
        let path = store.path(1, tail);
        let before = path.metadata().unwrap().len();
        let mut appends = Vec::with_capacity(SAMPLES);
        for index in 0..SAMPLES {
            let request = append(tail, index);
            let start = Instant::now();
            store.apply(&request).unwrap();
            appends.push(start.elapsed());
        }
        let appended_bytes = path.metadata().unwrap().len() - before;
        let written_per_record = RECORD_BYTES + crate::log_chunk::PUBLISHED_LOG_HEADER_LEN;
        assert_eq!(appended_bytes, (SAMPLES * written_per_record) as u64);
        for (operation, mut samples) in [("read", reads), ("append", appends)] {
            samples.sort_unstable();
            let percentile = |p: usize| samples[(SAMPLES * p).div_ceil(100) - 1].as_nanos();
            eprintln!(
                "NATIVE_LOG_CORPUS background_chunks={background_chunks} operation={operation} samples={SAMPLES} p50_ns={} p95_ns={} p99_ns={} append_file_bytes={appended_bytes} append_payload_bytes={}",
                percentile(50), percentile(95), percentile(99), SAMPLES * RECORD_BYTES,
            );
        }
    }
}

#[test]
fn more_sealed_chunks_than_the_old_open_limit_are_read_in_rotation_with_no_refusal() {
    let dir = Dir::new("rotation");
    let mut store = LogChunkStore::with_limits(&dir.0, MAX_OPEN_LOG_CHUNKS, DEFAULT_TAIL_BUDGET, 256 * 1024).unwrap();
    let count = MAX_OPEN_LOG_CHUNKS as u64 + 44;
    for chunk in 1..=count {
        append(&mut store, chunk, 0, payload(chunk, 3000 + chunk as usize)).unwrap();
        seal(&mut store, chunk);
        assert!(store.open_chunks() <= MAX_OPEN_LOG_CHUNKS);
    }
    assert!(count as usize > MAX_OPEN_LOG_CHUNKS);
    for round in 0..2 {
        for chunk in 1..=count {
            let got = read(&mut store, chunk, 0, 10_000).unwrap_or_else(|error| panic!("round {round} chunk {chunk}: {error}"));
            assert_eq!(got, payload(chunk, 3000 + chunk as usize));
            assert!(store.open_chunks() <= MAX_OPEN_LOG_CHUNKS, "open chunks: {}", store.open_chunks());
            assert!(store.cache_bytes() <= 256 * 1024, "cache: {}", store.cache_bytes());
        }
    }
    assert_eq!(store.open_tails(), 0);
}

#[test]
fn a_tail_beyond_the_budget_is_refused_retryably_and_no_live_tail_is_ever_closed() {
    let dir = Dir::new("budget");
    let mut store = LogChunkStore::with_limits(&dir.0, 4, 3, 1024 * 1024).unwrap();
    for chunk in 1..=3u64 {
        append(&mut store, chunk, 0, payload(chunk, 1000)).unwrap();
    }
    assert_eq!(store.open_tails(), 3);
    // a fourth tail is refused with the retryable message, and nothing is closed for it
    let error = append(&mut store, 4, 0, payload(4, 1000)).unwrap_err();
    assert!(refused_for_the_tail_budget(&error), "{error}");
    assert_eq!(store.open_tails(), 3);
    assert_eq!(store.open_chunks(), 3);
    // the live tails still answer, byte for byte, and still accept appends
    for chunk in 1..=3u64 {
        assert_eq!(read(&mut store, chunk, 0, 5000).unwrap(), payload(chunk, 1000));
        append(&mut store, chunk, 1000, payload(chunk + 10, 500)).unwrap();
    }
    // a tail that seals frees its slot, and the writer that was refused is let in
    seal(&mut store, 1);
    append(&mut store, 4, 0, payload(4, 1000)).unwrap();
    assert_eq!(store.open_tails(), 3);
}

#[test]
fn sealed_chunks_are_closed_to_stay_inside_their_limit_and_reopened_while_tails_stay_open() {
    let dir = Dir::new("sealedlimit");
    // one sealed chunk open at once, two tails
    let mut store = LogChunkStore::with_limits(&dir.0, 1, 2, 1024 * 1024).unwrap();
    append(&mut store, 1, 0, payload(1, 800)).unwrap();
    append(&mut store, 2, 0, payload(2, 800)).unwrap();
    let error = append(&mut store, 3, 0, payload(3, 800)).unwrap_err();
    assert!(refused_for_the_tail_budget(&error), "{error}");
    assert_eq!(store.open_chunks(), 2);
    seal(&mut store, 1);
    append(&mut store, 3, 0, payload(3, 800)).unwrap();
    // the second seal takes the sealed chunks over their limit: the least recently used one closes
    seal(&mut store, 2);
    assert_eq!(store.open_sealed(), 1);
    assert!(store.is_open(1, 3), "the tail stays open");
    assert!(store.is_open(1, 2) && !store.is_open(1, 1));
    let newest = store.tick;
    assert_eq!(read(&mut store, 2, 0, 800).unwrap(), payload(2, 800));
    assert_eq!(store.tick, newest);
    // a closed sealed chunk is reopened when it is read, and the other one closes in its place
    assert_eq!(read(&mut store, 1, 0, 800).unwrap(), payload(1, 800));
    assert_eq!(store.open_sealed(), 1);
    assert!(store.is_open(1, 1) && !store.is_open(1, 2));
    assert_eq!(read(&mut store, 2, 0, 800).unwrap(), payload(2, 800));
    assert!(store.is_open(1, 3) && store.open_tails() == 1);
    assert_eq!(read(&mut store, 3, 0, 800).unwrap(), payload(3, 800));
}

#[test]
fn a_sealed_chunk_with_a_sync_still_to_come_is_not_closed() {
    let dir = Dir::new("dirty");
    let mut store = LogChunkStore::with_limits(&dir.0, 1, 8, 1024 * 1024).unwrap();
    // chunk 1: appended without a sync (a group commit in flight), then sealed (the seal syncs)
    store.apply_deferred(&LogOpRequest::append(1, 1, 1, 1, 0, payload(1, 900))).unwrap();
    store.apply_deferred(&LogOpRequest::seal(1, 1, 1, 1, false)).unwrap();
    assert!(store.has_dirty());
    // chunk 2 seals too: over the limit, but chunk 1 has a sync to come, so chunk 2 is the one closed
    append(&mut store, 2, 0, payload(2, 900)).unwrap();
    seal(&mut store, 2);
    assert!(store.is_open(1, 1), "a chunk with a sync still to come stays open");
    assert!(!store.is_open(1, 2));
    let pending = store.take_pending_syncs().unwrap();
    sync_pending(&pending).unwrap();
    store.note_synced(&pending);
}

#[test]
fn a_tail_is_not_closed_even_when_it_is_the_least_recently_used_chunk() {
    let dir = Dir::new("oldesttail");
    // chunk 1 is a tail that has not been touched since it was opened: the oldest chunk of all
    let mut store = LogChunkStore::with_limits(&dir.0, 1, 3, 1024 * 1024).unwrap();
    append(&mut store, 1, 0, payload(1, 700)).unwrap();
    append(&mut store, 2, 0, payload(2, 700)).unwrap();
    append(&mut store, 3, 0, payload(3, 700)).unwrap();
    seal(&mut store, 2);
    seal(&mut store, 3); // two sealed chunks over a limit of one: one of them closes, never the tail
    assert!(store.is_open(1, 1), "the oldest chunk is a tail and stays open");
    assert_eq!(store.open_tails(), 1);
    assert_eq!(store.open_sealed(), 1);
    assert_eq!(read(&mut store, 1, 0, 700).unwrap(), payload(1, 700));
    append(&mut store, 1, 700, payload(9, 100)).unwrap();
}

#[test]
fn nested_log_directory_creation_finishes_before_serving_queries() {
    let dir = Dir::new("nested-directory");
    let nested = dir.0.join("first").join("second").join("store");
    let mut store = LogChunkStore::open(&nested).unwrap();
    assert!(nested.is_dir());
    assert_eq!(std::fs::read_dir(&nested).unwrap().count(), 0);
    let reply = store
        .apply(&LogOpRequest::publication_tail(3, 11, 7))
        .unwrap();
    assert!(reply.publication_supported);
    assert!(!reply.chunk_present);
    assert!(reply.published_prefix().is_none());
    assert_eq!(std::fs::read_dir(&nested).unwrap().count(), 0);
}
