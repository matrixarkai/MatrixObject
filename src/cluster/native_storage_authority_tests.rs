// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use std::sync::atomic::{AtomicU64, Ordering};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "native-authority-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&p).unwrap();
        Self(p)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn owner() -> StorageOwner {
    StorageOwner {
        volume: 3,
        chunk: 11,
        generation: 1,
        epoch: 9,
        initialization: vec![7; 16],
        state: PENDING,
    }
}
#[test]
fn reservation_and_ready_identity_survive_reopen() {
    let d = Directory::new();
    let mut a = NativeStorageAuthority::open(&d.0).unwrap();
    let root = a.incarnation().unwrap();
    a.begin(owner(), false).unwrap();
    assert!(a.authorize(3, 11, 1, [7; 16]).is_err());
    drop(a);
    let mut a = NativeStorageAuthority::open(&d.0).unwrap();
    assert_eq!(a.incarnation().unwrap(), root);
    a.begin(owner(), false).unwrap();
    a.complete(3, 11).unwrap();
    a.authorize(3, 11, 1, [7; 16]).unwrap();
    drop(a);
    let a = NativeStorageAuthority::open(&d.0).unwrap();
    a.authorize(3, 11, 1, [7; 16]).unwrap();
    assert!(a.authorize(3, 11, 2, [7; 16]).is_err());
    assert!(a.authorize(3, 11, 1, [8; 16]).is_err());
}

#[cfg(all(target_os = "linux", feature = "replica-server"))]
#[test]
fn recycled_anchor_preserves_the_committed_prefix_and_reuses_both_files() {
    use std::os::unix::fs::MetadataExt;

    let directory = Directory::new();
    let mut authority = NativeStorageAuthority::open(&directory.0).unwrap();
    let paths = &authority.files.paths;
    let original_inode = std::fs::metadata(&paths.published).unwrap().ino();
    std::fs::write(&paths.pending, [0; MAX_ANCHOR]).unwrap();
    let pending = OwnerState::from_wire(&owner()).unwrap();
    let key = (3, 11);
    for transition in [pending, pending.ready()] {
        let changes = [(key, transition)];
        let prepared = authority.prepare_ownership_sync(&changes).unwrap();
        let published = std::fs::read(&prepared.files.paths.published).unwrap();
        let failed = NativeStorageAuthority::recycle_anchor_frame(
            &prepared.files.paths, &prepared.anchor[..prepared.anchor_len],
            || Err(io::Error::other("injected registry sync failure")),
            None,
        );
        assert!(failed.is_err());
        assert_eq!(std::fs::read(&prepared.files.paths.published).unwrap(), published);
        let worker = prepared.start_registry_sync(None, None).unwrap();
        let synced = NativeStorageAuthority::recycle_anchor_frame(
            &prepared.files.paths, &prepared.anchor[..prepared.anchor_len],
            || worker.finish().result,
            None,
        );
        assert_eq!(
            std::fs::metadata(&prepared.files.paths.published).unwrap().len(),
            prepared.anchor_len as u64,
        );
        authority.finish_ownership_sync(&changes, synced).unwrap();
    }
    assert_eq!(std::fs::metadata(&authority.files.paths.published).unwrap().ino(), original_inode);
    std::fs::write(&authority.files.paths.pending, b"incomplete frame").unwrap();
    drop(authority);

    let mut recovered = NativeStorageAuthority::open(&directory.0).unwrap();
    assert_eq!(recovered.anchor.sequence, 2);
    recovered.authorize(3, 11, 1, [7; 16]).unwrap();

    // The ordinary commit path must overwrite the unused spare when reuse is off.
    let next_key = (3, 12);
    recovered.commit_distinct(&[(next_key, pending)]).unwrap();
    recovered.commit_distinct(&[(next_key, pending.ready())]).unwrap();
    assert!(!recovered.files.paths.pending.exists());
    drop(recovered);

    let recovered = NativeStorageAuthority::open(&directory.0).unwrap();
    assert_eq!(recovered.anchor.sequence, 4);
    for (volume, chunk) in [key, next_key] {
        recovered.authorize(volume, chunk, 1, [7; 16]).unwrap();
    }
}

#[test]
fn an_unpublished_ownership_batch_recovers_to_the_previous_anchor() {
    let directory = Directory::new();
    let mut authority = NativeStorageAuthority::open(&directory.0).unwrap();
    let pending = OwnerState::from_wire(&owner()).unwrap();
    let keys: Vec<_> = (11..91).map(|chunk| (3, chunk)).collect();
    let first = keys[0];
    assert!(authority.commit_distinct(&[(first, pending), (first, pending)]).is_err());
    assert_eq!(authority.anchor.sequence, 0);
    let initial_length = authority.anchor.length;
    let reservations: Vec<_> = keys.iter().map(|&key| (key, pending)).collect();
    authority.commit_distinct(&reservations).unwrap();
    let committed_length = authority.anchor.length;
    assert!(committed_length - initial_length > REGISTRY_WRITE_BUFFER as u64);
    let ready = OwnerState { state: READY, ..pending };
    let completions: Vec<_> = keys.iter().map(|&key| (key, ready)).collect();

    // Simulate a synchronized registry whose new anchor could not be installed.
    std::fs::create_dir(&authority.files.paths.pending).unwrap();
    assert!(authority.commit_distinct(&completions).is_err());
    assert!(authority.files.registry.metadata().unwrap().len() > committed_length);
    assert!(authority.incarnation().is_err());
    drop(authority);
    std::fs::remove_dir(directory.0.join(".native-authority/anchor.pending")).unwrap();

    let mut authority = NativeStorageAuthority::open(&directory.0).unwrap();
    assert_eq!(authority.anchor.sequence, keys.len() as u64);
    assert_eq!(authority.files.registry.metadata().unwrap().len(), committed_length);
    for &(volume, chunk) in &keys {
        assert!(authority.authorize(volume, chunk, 1, [7; 16]).is_err());
    }
    authority.commit_distinct(&completions).unwrap();
    drop(authority);

    let authority = NativeStorageAuthority::open(&directory.0).unwrap();
    assert_eq!(authority.anchor.sequence, 2 * keys.len() as u64);
    for (volume, chunk) in keys {
        authority.authorize(volume, chunk, 1, [7; 16]).unwrap();
    }
}

#[cfg(all(target_os = "linux", feature = "replica-server"))]
#[test]
fn recovery_ignores_a_synced_spare_ready_anchor() {
    let directory = Directory::new();
    let mut authority = NativeStorageAuthority::open(&directory.0).unwrap();
    authority.begin(owner(), false).unwrap();
    let key = (3, 11);
    let ready = OwnerState::from_wire(&owner()).unwrap().ready();
    let mut prepared = authority.prepare_ready_sync(&[(key, ready)]).unwrap();
    let spare = NativeStorageAuthority::write_spare_anchor(
        &prepared.files.paths, &prepared.anchor[..prepared.anchor_len],
    ).unwrap();
    spare.sync_data().unwrap();
    prepared.spare_anchor = Some(spare);
    sync_registry_data(&prepared.files.registry).unwrap();
    drop(prepared);
    drop(authority);

    let mut recovered = NativeStorageAuthority::open(&directory.0).unwrap();
    assert_eq!(recovered.anchor.sequence, 1);
    assert!(recovered.authorize(3, 11, 1, [7; 16]).is_err());
    recovered.complete(3, 11).unwrap();
    recovered.authorize(3, 11, 1, [7; 16]).unwrap();
}

#[test]
fn ready_sync_failure_preserves_the_previous_recovery_anchor() {
    let directory = Directory::new();
    let mut authority = NativeStorageAuthority::open(&directory.0).unwrap();
    let pending = OwnerState::from_wire(&owner()).unwrap();
    authority.commit_distinct(&[((3, 11), pending), ((3, 12), pending)]).unwrap();
    let root = authority.incarnation().unwrap();
    let committed_length = authority.anchor.length;
    let completed = [((3, 11), pending.ready())];
    let ready = authority.prepare_ready_sync(&completed).unwrap();
    assert_eq!(authority.incarnation().unwrap(), root);
    assert!(authority.authorize(3, 11, 1, [7; 16]).is_err());
    assert_eq!(authority.complete(3, 12).unwrap_err().kind(), io::ErrorKind::WouldBlock);

    std::fs::create_dir(&authority.files.paths.pending).unwrap();
    let synced = ready.sync();
    assert!(synced.is_err());
    assert!(authority.finish_ownership_sync(&completed, synced).is_err());
    assert!(authority.incarnation().is_err());
    std::fs::remove_dir(&authority.files.paths.pending).unwrap();
    drop(authority);

    let mut recovered = NativeStorageAuthority::open(&directory.0).unwrap();
    assert_eq!(recovered.anchor.length, committed_length);
    assert_eq!(recovered.files.registry.metadata().unwrap().len(), committed_length);
    assert!(recovered.authorize(3, 11, 1, [7; 16]).is_err());
    recovered.complete(3, 11).unwrap();
    recovered.authorize(3, 11, 1, [7; 16]).unwrap();
}

#[test]
fn a_synced_ready_registry_suffix_requires_anchor_publication() {
    let directory = Directory::new();
    let mut authority = NativeStorageAuthority::open(&directory.0).unwrap();
    let pending = OwnerState::from_wire(&owner()).unwrap();
    let key = (3, 11);
    authority.commit_distinct(&[(key, pending)]).unwrap();
    let reserved_length = authority.anchor.length;
    let mut ready = authority.prepare_ready_sync(&[(key, pending.ready())]).unwrap();
    drop(ready.start_registry_sync(None, None).unwrap());
    let failed_file = FileSync {
        file: Arc::new(authority.files.registry.try_clone().unwrap()),
        syncer: |_| Err(io::Error::other("injected file sync failure")),
    };
    let failed = ready.start_registry_sync(None, Some(failed_file)).unwrap().finish();
    assert!(ready.finish_registry_sync(failed.result).is_err());
    assert!(!ready.registry_synced);
    #[cfg(unix)]
    {
        let missing = Arc::from(directory.0.join("missing").into_boxed_path());
        let failed = ready.start_registry_sync(Some(missing), None).unwrap().finish();
        assert_eq!(failed.result.unwrap_err().kind(), io::ErrorKind::NotFound);
        assert!(!ready.registry_synced);
    }
    let synced = ready.start_registry_sync(Some(Arc::from(directory.0.as_path())), None)
        .unwrap().finish().result;
    ready.finish_registry_sync(synced).unwrap();
    assert!(authority.files.registry.metadata().unwrap().len() > reserved_length);
    assert!(authority.authorize(3, 11, 1, [7; 16]).is_err());
    drop(ready);
    drop(authority);

    let mut recovered = NativeStorageAuthority::open(&directory.0).unwrap();
    assert_eq!(recovered.files.registry.metadata().unwrap().len(), reserved_length);
    assert!(recovered.authorize(3, 11, 1, [7; 16]).is_err());
    recovered.complete(3, 11).unwrap();
    recovered.authorize(3, 11, 1, [7; 16]).unwrap();
}

#[test]
fn mixed_completion_and_reservation_share_one_recovery_boundary() {
    let directory = Directory::new();
    let mut authority = NativeStorageAuthority::open(&directory.0).unwrap();
    let pending = OwnerState::from_wire(&owner()).unwrap();
    let previous = (3, 11);
    let next = (3, 12);

    authority.commit_distinct(&[(previous, pending)]).unwrap();
    let reserved_length = authority.anchor.length;
    let transitions = [(previous, pending.ready()), (next, pending)];
    let mut prepared = authority.prepare_ownership_sync(&transitions).unwrap();
    let registry = prepared.start_registry_sync(None, None).unwrap().finish().result;
    prepared.finish_registry_sync(registry).unwrap();
    assert!(!authority.is_ready(previous.0, previous.1));
    assert!(!authority.owners.contains_key(&next));
    drop(prepared);
    drop(authority);

    let mut authority = NativeStorageAuthority::open(&directory.0).unwrap();
    assert_eq!(authority.files.registry.metadata().unwrap().len(), reserved_length);
    assert!(!authority.is_ready(previous.0, previous.1));
    assert!(!authority.owners.contains_key(&next));

    let prepared = authority.prepare_ownership_sync(&transitions).unwrap();
    authority.finish_ownership_sync(&transitions, prepared.sync()).unwrap();
    drop(authority);

    let authority = NativeStorageAuthority::open(&directory.0).unwrap();
    assert!(authority.is_ready(previous.0, previous.1));
    assert_eq!(authority.owners.get(&next).unwrap().state, PENDING);
    assert!(!authority.is_ready(next.0, next.1));
    assert_eq!(authority.anchor.sequence, 3);
}

#[test]
fn fresh_batch_handoff_makes_only_the_completed_batch_readable() {
    use super::super::log_op::{LogOpRequest, FLAG_CREATE_SEALED};

    let directory = Directory::new();
    let mut chunks = store(&directory.0);
    let root = probe_storage(&mut chunks);
    let create = |chunk| {
        let mut request = LogOpRequest::append_published(
            3, chunk, 1, 9, 0, b"data".to_vec(), [3; 16], 4, [7; 16],
        ).for_storage(root, [7; 16]);
        request.flags = FLAG_CREATE_SEALED;
        request
    };
    let first = create(11);
    let next = create(12);
    let mut current = chunks.prepare_fresh_sealed_batch(&[&first]).unwrap().unwrap();
    assert_eq!(chunks.native_anchor_commits(), 1);
    assert!(chunks.prepare_fresh_batch_handoff(&current, &[&next]).is_err());
    current.sync_files(false).unwrap();
    sync_directory(&directory.0).unwrap();
    assert!(chunks.prepare_fresh_batch_handoff(&current, &[&first]).unwrap().is_none());

    let (sync, completed) = chunks.prepare_fresh_batch_handoff(&current, &[&next]).unwrap().unwrap();
    let completed: Vec<_> = chunks.finish_fresh_batch_handoff(current, completed, sync.sync())
        .unwrap().collect();
    assert_eq!(chunks.native_anchor_commits(), 2);
    assert_eq!(completed.len(), 1);
    assert!(completed[0].as_ref().unwrap().sealed);
    assert!(!directory.0.join("0000000000000003-000000000000000c.log").exists());

    let mut staged = chunks.stage_handed_off_reservations(&[&next]);
    staged.sync_files(false).unwrap();
    sync_directory(&directory.0).unwrap();
    let mut replies = chunks.finish_fresh_sealed_batch(staged).unwrap();
    assert!(replies.next().unwrap().unwrap().sealed);
    assert!(replies.next().is_none());
    drop(replies);
    assert_eq!(chunks.native_anchor_commits(), 3);
    drop(chunks);

    let authority = NativeStorageAuthority::open(&directory.0).unwrap();
    assert!(authority.is_ready(3, 11));
    assert!(authority.is_ready(3, 12));
    assert_eq!(authority.anchor.sequence, 4);
}

#[test]
fn fresh_batch_handoff_restarts_before_staging_the_successor() {
    use super::super::log_op::{LogOpRequest, FLAG_CREATE_SEALED};

    let directory = Directory::new();
    let mut chunks = store(&directory.0);
    let root = probe_storage(&mut chunks);
    let create = |chunk| {
        let mut request = LogOpRequest::append_published(
            3, chunk, 1, 9, 0, b"data".to_vec(), [3; 16], 4, [7; 16],
        ).for_storage(root, [7; 16]);
        request.flags = FLAG_CREATE_SEALED;
        request
    };
    let current = create(11);
    let successor = create(12);
    let mut batch = chunks.prepare_fresh_sealed_batch(&[&current]).unwrap().unwrap();
    batch.sync_files(false).unwrap();
    sync_directory(&directory.0).unwrap();
    let (sync, ready) = chunks.prepare_fresh_batch_handoff(&batch, &[&successor]).unwrap().unwrap();
    let mut replies = chunks.finish_fresh_batch_handoff(batch, ready, sync.sync()).unwrap();
    assert!(replies.next().unwrap().unwrap().sealed);
    assert!(replies.next().is_none());
    drop(replies);
    drop(chunks);

    let mut reopened = store(&directory.0);
    let probe = |chunk| LogOpRequest::publication_probe(3, chunk, 1)
        .for_storage(root, [7; 16]);
    assert!(reopened.apply(&probe(11)).unwrap().sealed);
    assert!(reopened.apply(&probe(12)).is_err());
    assert!(reopened.apply(&successor).unwrap().sealed);
    assert!(reopened.apply(&probe(12)).unwrap().sealed);
}

#[test]
fn failed_fresh_batch_handoff_recovers_the_prior_reservation() {
    use super::super::log_op::{LogOpRequest, FLAG_CREATE_SEALED};

    let directory = Directory::new();
    let mut chunks = store(&directory.0);
    let root = probe_storage(&mut chunks);
    let create = |chunk| {
        let mut request = LogOpRequest::append_published(
            3, chunk, 1, 9, 0, b"data".to_vec(), [3; 16], 4, [7; 16],
        ).for_storage(root, [7; 16]);
        request.flags = FLAG_CREATE_SEALED;
        request
    };
    let current = create(11);
    let next = create(12);
    let mut batch = chunks.prepare_fresh_sealed_batch(&[&current]).unwrap().unwrap();
    batch.sync_files(false).unwrap();
    sync_directory(&directory.0).unwrap();
    let (sync, ready_count) = chunks.prepare_fresh_batch_handoff(&batch, &[&next]).unwrap().unwrap();

    let paths = AnchorPaths::new(NativeStorageAuthority::path(&directory.0));
    let saved_pending = paths.pending.with_extension("fixture-saved");
    if paths.pending.exists() {
        std::fs::rename(&paths.pending, &saved_pending).unwrap();
    }
    std::fs::create_dir(&paths.pending).unwrap();
    let synced = sync.sync();
    assert!(synced.is_err());
    assert!(chunks.finish_fresh_batch_handoff(batch, ready_count, synced).is_err());
    std::fs::remove_dir(&paths.pending).unwrap();
    if saved_pending.exists() {
        std::fs::rename(saved_pending, &paths.pending).unwrap();
    }
    drop(chunks);

    let recovered = NativeStorageAuthority::open(&directory.0).unwrap();
    assert_eq!(recovered.owners.get(&(3, 11)).unwrap().state, PENDING);
    assert!(recovered.authorize(3, 11, 1, [7; 16]).is_err());
    assert!(!recovered.owners.contains_key(&(3, 12)));
    assert!(!directory.0.join("0000000000000003-000000000000000c.log").exists());
}

#[cfg(all(target_os = "linux", feature = "metadata-consensus"))]
#[test]
fn warmed_fresh_handoff_preparation_uses_no_heap_allocations() {
    use crate::cluster::meta_server::native_object_path_tests::allocation_measurement;
    use super::super::log_op::{LogOpRequest, FLAG_CREATE_SEALED};

    let directory = Directory::new();
    let mut chunks = store(&directory.0);
    let root = probe_storage(&mut chunks);
    let create = |chunk| {
        let mut request = LogOpRequest::append_published(
            3, chunk, 1, 9, 0, b"data".to_vec(), [3; 16], 4, [7; 16],
        ).for_storage(root, [7; 16]);
        request.flags = FLAG_CREATE_SEALED;
        request
    };
    let first = create(11);
    let second = create(12);
    let third = create(13);
    let mut batch = chunks.prepare_fresh_sealed_batch(&[&first]).unwrap().unwrap();

    for (next, measure) in [(&second, false), (&third, true)] {
        batch.sync_files(false).unwrap();
        sync_directory(&directory.0).unwrap();
        if measure {
            allocation_measurement::start();
        }
        let prepared = chunks.prepare_fresh_batch_handoff(&batch, &[next]);
        if measure {
            assert_eq!(allocation_measurement::finish(), (0, 0));
        }
        let (sync, ready) = prepared.unwrap().unwrap();
        assert!(chunks.finish_fresh_batch_handoff(batch, ready, sync.sync()).unwrap()
            .all(|reply| reply.unwrap().sealed));
        batch = chunks.stage_handed_off_reservations(&[next]);
    }

    batch.sync_files(false).unwrap();
    sync_directory(&directory.0).unwrap();
    assert!(chunks.finish_fresh_sealed_batch(batch).unwrap().all(|reply| reply.unwrap().sealed));
}

#[test]
fn fresh_sealed_batch_commits_distinct_owners_and_preserves_retry_checks() {
    use super::super::log_op::{LogOpRequest, FLAG_CREATE_SEALED};

    let directory = Directory::new();
    let mut initial = store(&directory.0);
    let root = probe_storage(&mut initial);
    let request = |chunk| {
        let mut request = LogOpRequest::append_published(
            3, chunk, 1, 9, 0, b"data".to_vec(), [3; 16], 4, [7; 16],
        ).for_storage(root, [7; 16]);
        request.flags = FLAG_CREATE_SEALED;
        request
    };
    let first = request(11);
    let second = request(12);
    let third = request(13);
    let fourth = request(14);
    assert!(initial.apply_fresh_sealed_batch(&[&first, &first]).unwrap().is_none());
    assert!(!directory.0.join("0000000000000003-000000000000000b.log").exists());
    let mut directory_syncs = 0;
    let replies = initial
        .apply_fresh_sealed_batch_with_sync(&[&first, &second], |path| {
            directory_syncs += 1;
            assert_eq!(path.canonicalize().unwrap(), directory.0.canonicalize().unwrap());
            crate::log_chunk::sync_log_directory(path)
        })
        .unwrap()
        .unwrap();
    assert_eq!(directory_syncs, 1);
    assert_eq!(replies.len(), 2);
    for reply in replies {
        assert!(reply.unwrap().sealed);
    }
    assert!(initial.apply_fresh_sealed_batch_with_sync(&[&third, &fourth], |_| {
        Err(std::io::Error::other("injected directory sync failure"))
    }).is_err());
    drop(initial);
    let authority = NativeStorageAuthority::open(&directory.0).unwrap();
    assert!(authority.is_ready(3, 11));
    assert!(authority.is_ready(3, 12));
    assert!(!authority.is_ready(3, 13));
    assert!(!authority.is_ready(3, 14));
    drop(authority);
    std::fs::remove_file(directory.0.join("0000000000000003-000000000000000e.log")).unwrap();

    let mut reopened = store(&directory.0);
    assert!(reopened.apply_fresh_sealed_batch(&[&first, &second]).unwrap().is_none());
    assert!(reopened.apply(&first).unwrap().sealed);
    assert!(reopened.apply(&second).unwrap().sealed);
    assert!(reopened.apply(&third).unwrap().sealed);
    assert!(reopened.apply(&fourth).unwrap().sealed);
}
#[test]
fn native_batch_fences_pending_chunks_while_committed_probes_can_run() {
    use super::super::log_op::{LogOpRequest, FLAG_CREATE_SEALED};

    let directory = Directory::new();
    let mut store = store(&directory.0);
    let root = probe_storage(&mut store);
    let create = |chunk| {
        let mut request = LogOpRequest::append_published(
            3, chunk, 1, 9, 0, b"data".to_vec(), [3; 16], 4, [7; 16],
        ).for_storage(root, [7; 16]);
        request.flags = FLAG_CREATE_SEALED;
        request
    };
    let probe = |chunk| LogOpRequest::publication_probe(3, chunk, 1)
        .for_storage(root, [7; 16]);
    store.apply(&create(11)).unwrap();

    let requests = [create(12), create(13)];
    let reservation = store.prepare_fresh_batch_reservations(&requests.each_ref())
        .unwrap()
        .unwrap();
    assert!(store.apply(&probe(11)).unwrap().sealed);
    assert!(store.apply(&probe(12)).is_err());
    assert!(store.apply(&create(12)).unwrap_err().to_string().contains("synchronizing"));
    assert!(!directory.0.join("0000000000000003-000000000000000c.log").exists());
    assert!(store.prepare_fresh_batch_reservations(&[&create(14), &create(15)])
        .unwrap().is_none());

    let mut pending = store.finish_fresh_batch_reservations(&requests.each_ref(), reservation.sync())
        .unwrap();
    assert!(store.apply(&probe(11)).unwrap().sealed);
    assert!(store.apply(&probe(12)).is_err());
    assert!(store.apply(&create(12)).unwrap_err().to_string().contains("synchronizing"));
    assert!(store.prepare_fresh_sealed_batch(&[&create(14), &create(15)]).unwrap().is_none());

    assert!(store.prepare_fresh_batch_ready_sync(&pending).is_err());
    let mut ready = store.prepare_fresh_batch_ready_record().unwrap();
    let last_file = pending.last_file_for_worker().unwrap();
    let worker = ready.start_registry_sync(Some(Arc::from(directory.0.as_path())), Some(last_file))
        .unwrap();
    pending.sync_files(true).unwrap();
    assert!(store.note_synced_fresh_files(&pending).is_err());
    let result = worker.finish();
    ready.finish_registry_sync(result.result).unwrap();
    pending.finish_worker_file_sync();
    store.note_synced_fresh_files(&pending).unwrap();
    assert!(store.finish_fresh_batch_ready_sync(pending, Some(ready.sync())).unwrap()
        .into_iter().all(|reply| reply.unwrap().sealed));
    assert!(store.apply(&probe(12)).unwrap().sealed);
    assert!(store.apply(&create(12)).unwrap().sealed);

    let warmed_capacities = store.native_batch_buffer_capacities();
    assert!(warmed_capacities.0 >= 2 && warmed_capacities.1 >= 2 && warmed_capacities.2 > 0);
    let next = create(14);
    assert!(store.prepare_fresh_sealed_batch(&[&next, &next]).unwrap().is_none());
    assert_eq!(store.native_batch_buffer_capacities(), warmed_capacities);
    assert!(store.apply_fresh_sealed_batch(&[&next, &create(15)]).unwrap()
        .unwrap().into_iter().all(|reply| reply.unwrap().sealed));
    assert!(store.apply(&probe(14)).unwrap().sealed);
    assert!(store.apply(&probe(15)).unwrap().sealed);
    assert_eq!(store.native_batch_buffer_capacities(), warmed_capacities);

    let interrupted = [create(16), create(17)];
    let reservation = store.prepare_fresh_batch_reservations(&interrupted.each_ref())
        .unwrap()
        .unwrap();
    let pending = AnchorPaths::new(NativeStorageAuthority::path(&directory.0)).pending;
    if let Err(error) = std::fs::remove_file(&pending) {
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
    }
    std::fs::create_dir(&pending).unwrap();
    let synced = reservation.sync();
    assert!(synced.is_err());
    assert!(store.finish_fresh_batch_reservations(&interrupted.each_ref(), synced).is_err());
    assert!(!directory.0.join("0000000000000003-0000000000000010.log").exists());
    assert!(!directory.0.join("0000000000000003-0000000000000011.log").exists());
    std::fs::remove_dir(&pending).unwrap();
    drop(store);

    let mut reopened = self::store(&directory.0);
    assert_eq!(probe_storage(&mut reopened), root);
    assert!(reopened.apply(&probe(15)).unwrap().sealed);
    assert!(reopened.apply_fresh_sealed_batch(&interrupted.each_ref())
        .unwrap().unwrap().all(|reply| reply.unwrap().sealed));

    let unsynced = [create(18), create(19)];
    reopened.set_syncer(|_| Err(io::Error::other("injected fresh file sync failure")));
    assert!(reopened.apply_fresh_sealed_batch_with_sync(&unsynced.each_ref(), |_| {
        panic!("directory sync must wait for the files");
    }).is_err());
    assert!(reopened.apply(&probe(18)).is_err());
    assert!(reopened.apply(&probe(19)).is_err());
    drop(reopened);

    let authority = NativeStorageAuthority::open(&directory.0).unwrap();
    assert!(!authority.is_ready(3, 18) && !authority.is_ready(3, 19));
    drop(authority);
    let mut recovered = self::store(&directory.0);
    for request in &unsynced {
        let reply = recovered.apply(request).unwrap();
        assert!(reply.sealed && reply.durable_length == 4);
    }
}

#[test]
fn ready_and_retired_namespaces_cannot_be_recreated_or_reassigned() {
    let d = Directory::new();
    let mut a = NativeStorageAuthority::open(&d.0).unwrap();
    a.begin(owner(), false).unwrap();
    a.complete(3, 11).unwrap();
    assert!(a.begin(owner(), false).is_err());
    a.begin(owner(), true).unwrap();
    let mut wrong = owner();
    wrong.generation = 2;
    assert!(a.begin(wrong.clone(), true).is_err());
    let incarnation = a.incarnation().unwrap();
    assert!(a.retire(incarnation, &wrong, true).is_err());
    let mut wrong = owner();
    wrong.epoch += 1;
    assert!(a.retire(incarnation, &wrong, true).is_err());
    let mut wrong = owner();
    wrong.initialization[0] ^= 1;
    assert!(a.retire(incarnation, &wrong, true).is_err());
    let mut replaced = incarnation;
    replaced[0] ^= 1;
    assert!(a.retire(replaced, &owner(), true).is_err());
    a.authorize(3, 11, 1, [7; 16]).unwrap();
    a.retire(incarnation, &owner(), true).unwrap();
    assert!(a.authorize(3, 11, 1, [7; 16]).is_err());
    assert!(a.begin(owner(), false).is_err());
    drop(a);
    let mut a = NativeStorageAuthority::open(&d.0).unwrap();
    assert!(a.begin(owner(), false).is_err());

    // A reservation can reach durable storage before its first file is created.
    let pending = Directory::new();
    let mut a = NativeStorageAuthority::open(&pending.0).unwrap();
    let incarnation = a.incarnation().unwrap();
    a.begin(owner(), false).unwrap();
    drop(a);
    let mut a = NativeStorageAuthority::open(&pending.0).unwrap();
    a.retire(incarnation, &owner(), false).unwrap();
    drop(a);
    let mut a = NativeStorageAuthority::open(&pending.0).unwrap();
    a.retire(incarnation, &owner(), false).unwrap();
    assert!(a.begin(owner(), false).is_err());
    assert!(a.authorize(3, 11, 1, [7; 16]).is_err());

    let missing = Directory::new();
    let mut a = NativeStorageAuthority::open(&missing.0).unwrap();
    let incarnation = a.incarnation().unwrap();
    assert!(a.retire(incarnation, &owner(), true).is_err());
    assert!(!a.contains(3, 11));
    a.retire(incarnation, &owner(), false).unwrap();
    drop(a);
    let mut a = NativeStorageAuthority::open(&missing.0).unwrap();
    assert!(a.begin(owner(), false).is_err());
    a.retire(incarnation, &owner(), false).unwrap();
}
#[test]
fn unowned_existing_files_cannot_be_adopted_as_native_members() {
    let d = Directory::new();
    let mut a = NativeStorageAuthority::open(&d.0).unwrap();
    assert!(a.begin(owner(), true).is_err());
    assert!(!a.contains(3, 11));
}
#[test]
fn new_physical_storage_refuses_an_old_incarnation() {
    let first = Directory::new();
    let old = NativeStorageAuthority::open(&first.0)
        .unwrap()
        .incarnation()
        .unwrap();
    let second = Directory::new();
    let fresh = NativeStorageAuthority::open(&second.0).unwrap();
    assert_ne!(fresh.incarnation().unwrap(), old);
    assert!(fresh.verify_incarnation(old).is_err());
}
#[test]
fn committed_registry_truncation_and_missing_files_fail_closed() {
    for fault in 0..4 {
        let d = Directory::new();
        let mut a = NativeStorageAuthority::open(&d.0).unwrap();
        a.begin(owner(), false).unwrap();
        let pending = a.anchor.length;
        a.complete(3, 11).unwrap();
        drop(a);
        let directory = NativeStorageAuthority::path(&d.0);
        match fault {
            0 => OpenOptions::new()
                .write(true)
                .open(directory.join("owners"))
                .unwrap()
                .set_len(pending)
                .unwrap(),
            1 => std::fs::remove_file(directory.join("owners")).unwrap(),
            2 => std::fs::remove_file(directory.join("anchor")).unwrap(),
            _ => {
                let mut b = std::fs::read(directory.join("owners")).unwrap();
                let n = b.len();
                b[n - 1] ^= 1;
                std::fs::write(directory.join("owners"), b).unwrap();
            }
        }
        assert!(
            NativeStorageAuthority::open(&d.0).is_err(),
            "accepted fault {fault}"
        );
    }
}
#[test]
fn noncanonical_committed_entry_is_rejected_with_matching_checksums() {
    let d = Directory::new();
    let mut authority = NativeStorageAuthority::open(&d.0).unwrap();
    let header_len = authority.anchor.length as usize;
    authority.begin(owner(), false).unwrap();
    let mut anchor = authority.anchor.clone();
    let paths = AnchorPaths::new(NativeStorageAuthority::path(&d.0));
    drop(authority);

    let path = paths.directory.join("owners");
    let mut registry = std::fs::read(&path).unwrap();
    let size_offset = header_len + 4;
    let size = u32::from_be_bytes(registry[header_len..size_offset].try_into().unwrap());
    registry.truncate(size_offset + size as usize);
    registry.extend_from_slice(&[0x78, 1]); // unknown protobuf field 15
    registry[header_len..size_offset].copy_from_slice(&(size + 2).to_be_bytes());
    let checksum = digest(&registry[size_offset..]);
    registry.extend_from_slice(&checksum);
    anchor.length = registry.len() as u64;
    anchor.digest = checksum.to_vec();
    std::fs::write(path, registry).unwrap();
    NativeStorageAuthority::persist_anchor(&paths, &anchor).unwrap();

    assert!(NativeStorageAuthority::open(&d.0).is_err());
}

#[test]
fn unanchored_suffix_is_removed_without_authorizing_a_member() {
    let d = Directory::new();
    let mut a = NativeStorageAuthority::open(&d.0).unwrap();
    a.begin(owner(), false).unwrap();
    let length = a.anchor.length;
    drop(a);
    let path = NativeStorageAuthority::path(&d.0).join("owners");
    OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"unfinished")
        .unwrap();
    let a = NativeStorageAuthority::open(&d.0).unwrap();
    assert_eq!(std::fs::metadata(path).unwrap().len(), length);
    assert!(a.authorize(3, 11, 1, [7; 16]).is_err());
}
#[test]
fn failed_anchor_commit_poisoning_is_recovered_from_the_committed_prefix() {
    let d = Directory::new();
    let mut a = NativeStorageAuthority::open(&d.0).unwrap();
    a.begin(owner(), false).unwrap();
    let pending = NativeStorageAuthority::path(&d.0).join("anchor.pending");
    std::fs::create_dir(&pending).unwrap();
    assert!(a.complete(3, 11).is_err());
    assert!(a.incarnation().is_err());
    assert!(a.authorize(3, 11, 1, [7; 16]).is_err());
    drop(a);
    let mut a = NativeStorageAuthority::open(&d.0).unwrap();
    assert!(a.authorize(3, 11, 1, [7; 16]).is_err());
    std::fs::remove_dir(pending).unwrap();
    a.complete(3, 11).unwrap();
    a.authorize(3, 11, 1, [7; 16]).unwrap();
}
#[test]
fn anchor_unknown_version_and_unknown_fields_are_rejected() {
    for unknown in [false, true] {
        let d = Directory::new();
        let a = NativeStorageAuthority::open(&d.0).unwrap();
        let mut anchor = a.anchor.clone();
        let paths = AnchorPaths::new(NativeStorageAuthority::path(&d.0));
        drop(a);
        if unknown {
            let mut b = ANCHOR_MAGIC.to_vec();
            anchor.encode(&mut b).unwrap();
            b.extend_from_slice(&[0x78, 1]);
            let hash = digest(&b);
            b.extend_from_slice(&hash);
            std::fs::write(&paths.published, b).unwrap();
        } else {
            anchor.version = 2;
            NativeStorageAuthority::persist_anchor(&paths, &anchor).unwrap();
        }
        assert!(NativeStorageAuthority::open(&d.0).is_err());
    }
}

fn store(path: &Path) -> super::super::log_chunk_store::LogChunkStore {
    let mut s = super::super::log_chunk_store::LogChunkStore::open(path).unwrap();
    s.set_publication_writes(true);
    s
}
fn probe(s: &mut super::super::log_chunk_store::LogChunkStore) -> [u8; 16] {
    s.apply(&super::super::log_op::LogOpRequest::storage_probe())
        .unwrap()
        .storage_incarnation()
        .unwrap()
}
fn initialize(root: [u8; 16]) -> super::super::log_op::LogOpRequest {
    super::super::log_op::LogOpRequest::initialize_publication(3, 11, 1, 9, [7; 16])
        .for_storage(root, [7; 16])
}
#[test]
fn native_wire_identity_and_owned_payload_decoders_are_canonical() {
    use super::super::log_op::{LogOpReply, LogOpRequest};
    let request = initialize([8; 16]);
    request.validate().unwrap();
    let encoded = request.encode_to_vec();
    assert_eq!(LogOpRequest::from_payload(&encoded).unwrap(), request);
    assert_eq!(LogOpRequest::from_payload_owned(encoded).unwrap(), request);
    let mut wrong = request.clone();
    wrong.version = 4;
    assert!(wrong.validate().is_err());
    let probe = LogOpRequest::storage_probe();
    assert_eq!(
        LogOpRequest::from_payload(&probe.encode_to_vec()).unwrap(),
        probe
    );
    let d = Directory::new();
    let mut s = store(&d.0);
    let root = probe_storage(&mut s);
    let reply = s.apply(&initialize(root)).unwrap();
    let encoded = reply.encode_to_vec();
    assert_eq!(LogOpReply::from_payload(&encoded).unwrap(), reply);
    assert_eq!(LogOpReply::from_payload_owned(encoded).unwrap(), reply);
}
fn probe_storage(s: &mut super::super::log_chunk_store::LogChunkStore) -> [u8; 16] {
    probe(s)
}
#[test]
fn create_sealed_retries_pending_ownership_but_refuses_lost_ready_files() {
    use super::super::log_op::{LogOpRequest, FLAG_CREATE_SEALED};
    use crate::log_chunk::LogChunk;

    for interrupted in [false, true] {
        let d = Directory::new();
        let path = d.0.join("0000000000000003-000000000000000b.log");
        if interrupted {
            let mut authority = NativeStorageAuthority::open(&d.0).unwrap();
            authority.begin(owner(), false).unwrap();
            let mut chunk = LogChunk::open(&path, 1, 1024).unwrap();
            chunk.initialize_publication(9, [7; 16]).unwrap();
            chunk.append_published(9, 0, b"data", [3; 16], 4).unwrap();
            chunk.commit().unwrap();
        }
        let mut s = store(&d.0);
        let probe = s.apply(&LogOpRequest::create_sealed_storage_probe()).unwrap();
        let root = probe.storage_incarnation().unwrap();
        let mut request = LogOpRequest::append_published(3, 11, 1, 9, 0, b"data".to_vec(), [3; 16], 4, [7; 16])
            .for_storage(root, [7; 16]);
        request.flags = FLAG_CREATE_SEALED;
        let request = LogOpRequest::from_payload_owned(request.encode_to_vec()).unwrap();
        let reply = s.apply_deferred(&request).unwrap();
        assert!(reply.sealed);
        assert_eq!(reply.durable_length, 4);
        assert!(s.take_pending_syncs().unwrap().is_empty());
        drop(s);

        let mut s = store(&d.0);
        assert!(s.apply(&request).unwrap().sealed);
        drop(s);
        std::fs::remove_file(&path).unwrap();
        let mut s = store(&d.0);
        assert!(s.apply(&request).is_err());
        assert!(!path.exists());
    }

    #[cfg(feature = "metadata-consensus")]
    {
        let d = Directory::new();
        let path = d.0.join("0000000000000003-000000000000000b.log");
        let mut s = store(&d.0);
        let root = probe_storage(&mut s);
        s.apply(&initialize(root)).unwrap();
        assert!(path.exists());
        assert!(s.verify_native_retirement(root, &owner()).is_err());

        let mut competing = store(&d.0);
        assert!(competing.retire_confirmed_native_member(root, &owner()).is_err());
        assert!(path.exists());
        drop(competing);

        let mut stale = owner();
        stale.epoch += 1;
        assert!(s.retire_confirmed_native_member(root, &stale).is_err());
        assert!(path.exists());
        s.retire_confirmed_native_member(root, &owner()).unwrap();
        assert!(!path.exists());
        drop(s);

        let mut s = store(&d.0);
        assert!(s.apply(&initialize(root)).is_err());
        assert!(s.verify_native_retirement(root, &stale).is_err());
        let mut other_storage = root;
        other_storage[0] ^= 1;
        assert!(s.verify_native_retirement(other_storage, &owner()).is_err());
        s.verify_native_retirement(root, &owner()).unwrap();
        let status = LogOpRequest::retirement_status(3, 11, 1, 9, root, [7; 16]);
        let status = LogOpRequest::from_payload_owned(status.encode_to_vec()).unwrap();
        let reply = s.apply(&status).unwrap();
        assert!(reply.retirement_confirmed);
        assert_eq!(reply.storage_incarnation(), Some(root));
        assert_eq!(
            super::super::log_op::LogOpReply::from_payload_owned(reply.encode_to_vec()).unwrap(),
            reply,
        );

        // A fence alone cannot acknowledge removal of a file still present.
        std::fs::write(&path, b"retained").unwrap();
        assert!(s.verify_native_retirement(root, &owner()).is_err());
        assert!(s.apply(&status).is_err());
        s.retire_confirmed_native_member(root, &owner()).unwrap();
        assert!(!path.exists());
    }
}

#[test]
fn combined_append_seal_probe_preserves_the_legacy_reply_encoding() {
    use super::super::log_op::{LogOpRequest, FLAG_APPEND_SEAL};
    let d = Directory::new();
    let mut s = store(&d.0);
    let ordinary = s.apply(&LogOpRequest::storage_probe()).unwrap();
    let probe = LogOpRequest::append_seal_storage_probe();
    assert_eq!(LogOpRequest::from_payload(&probe.encode_to_vec()).unwrap(), probe);
    assert_eq!(s.apply(&probe).unwrap().encode_to_vec(), ordinary.encode_to_vec());
    let mut unsupported = probe;
    unsupported.flags |= 4;
    assert!(s.apply(&unsupported).is_err());

    let root = ordinary.storage_incarnation().unwrap();
    s.apply(&initialize(root)).unwrap();
    let mut append = LogOpRequest::append_published(3, 11, 1, 9, 0, b"data".to_vec(), [3; 16], 4, [7; 16])
        .for_storage(root, [7; 16]);
    append.flags = FLAG_APPEND_SEAL;
    let append = LogOpRequest::from_payload_owned(append.encode_to_vec()).unwrap();
    let reply = s.apply_deferred(&append).unwrap();
    assert!(reply.sealed);
    assert_eq!(reply.durable_length, 4);
    assert_eq!(reply.published_length, 4);
    assert!(s.take_pending_syncs().unwrap().is_empty());
    drop(s);
    let mut s = store(&d.0);
    assert!(s.apply(&append).unwrap().sealed);
    let mut changed = append;
    changed.data[0] ^= 1;
    assert!(s.apply(&changed).is_err());
}

#[test]
fn native_wire_prevents_legacy_access_and_preserves_identity_after_restart() {
    use super::super::log_op::LogOpRequest;
    let d = Directory::new();
    let mut s = store(&d.0);
    let root = probe(&mut s);
    s.apply(&initialize(root)).unwrap();
    s.apply(
        &LogOpRequest::append_published(3, 11, 1, 9, 0, b"abcd".to_vec(), [3; 16], 4, [7; 16])
            .for_storage(root, [7; 16]),
    )
    .unwrap();
    let registry = NativeStorageAuthority::path(&d.0).join("owners");
    let size = std::fs::metadata(&registry).unwrap().len();
    for i in 1..=20u64 {
        s.apply(
            &LogOpRequest::append_published(
                3,
                11,
                1,
                9,
                i * 4,
                vec![i as u8; 4],
                [i as u8; 16],
                i * 4 + 4,
                [7; 16],
            )
            .for_storage(root, [7; 16]),
        )
        .unwrap();
    }
    assert_eq!(
        std::fs::metadata(&registry).unwrap().len(),
        size,
        "steady writes must not append ownership receipts"
    );
    assert!(s.apply(&LogOpRequest::publication_tail(3, 11, 1)).is_err());
    drop(s);
    let mut s = store(&d.0);
    assert_eq!(probe(&mut s), root);
    let tail = s
        .apply(&LogOpRequest::publication_tail(3, 11, 1).for_storage(root, [7; 16]))
        .unwrap();
    assert_eq!(tail.published_length, 84);
    assert_eq!(tail.storage_incarnation(), Some(root));
    assert!(s
        .apply(&LogOpRequest::initialize_publication(3, 11, 1, 9, [7; 16]))
        .is_err());
}
#[test]
fn lost_published_file_is_never_reinitialized_as_an_empty_native_vote() {
    use super::super::log_op::LogOpRequest;
    for truncate in [false, true] {
        let d = Directory::new();
        let mut s = store(&d.0);
        let root = probe(&mut s);
        s.apply(&initialize(root)).unwrap();
        drop(s);
        let path = d.0.join("0000000000000003-000000000000000b.log");
        if truncate {
            OpenOptions::new()
                .write(true)
                .open(&path)
                .unwrap()
                .set_len(0)
                .unwrap();
        } else {
            std::fs::remove_file(&path).unwrap();
        }
        let mut s = store(&d.0);
        assert_eq!(probe(&mut s), root);
        assert!(s.apply(&initialize(root)).is_err());
        assert!(s
            .apply(&LogOpRequest::publication_tail(3, 11, 1).for_storage(root, [7; 16]))
            .is_err());
        assert_eq!(path.exists(), truncate);
    }
}
#[test]
fn physical_replacement_rejects_stale_initialization_and_unowned_adoption() {
    use super::super::log_op::LogOpRequest;
    let first = Directory::new();
    let mut old = store(&first.0);
    let root = probe(&mut old);
    old.apply(&initialize(root)).unwrap();
    let replacement = Directory::new();
    let mut fresh = store(&replacement.0);
    let next = probe(&mut fresh);
    assert_ne!(root, next);
    assert!(fresh.apply(&initialize(root)).is_err());
    assert!(fresh
        .apply(&LogOpRequest::publication_tail(3, 11, 1).for_storage(root, [7; 16]))
        .is_err());
    fresh
        .apply(&LogOpRequest::initialize_publication(3, 11, 1, 9, [7; 16]))
        .unwrap();
    assert!(fresh.apply(&initialize(next)).is_err());
    assert!(fresh
        .apply(&LogOpRequest::publication_tail(3, 11, 1).for_storage(next, [7; 16]))
        .is_err());
}

#[cfg(feature = "metadata-consensus")]
#[test]
fn stale_retirement_cannot_remove_a_replacement_chunk() {
    let original = Directory::new();
    let mut old = store(&original.0);
    let old_root = probe(&mut old);
    let owner = owner();
    old.apply(&initialize(old_root)).unwrap();
    old.retire_confirmed_native_member(old_root, &owner).unwrap();

    let replacement = Directory::new();
    let mut fresh = store(&replacement.0);
    let new_root = probe(&mut fresh);
    assert_ne!(old_root, new_root);
    fresh.apply(&initialize(new_root)).unwrap();
    drop(fresh);

    let mut fresh = store(&replacement.0);
    assert!(fresh.retire_confirmed_native_member(old_root, &owner).is_err());
    let tail = super::super::log_op::LogOpRequest::publication_tail(3, 11, 1)
        .for_storage(new_root, [7; 16]);
    assert!(fresh.apply(&tail).is_ok());

    fresh.retire_confirmed_native_member(new_root, &owner).unwrap();
    drop(fresh);

    let mut fresh = store(&replacement.0);
    fresh.retire_confirmed_native_member(new_root, &owner).unwrap();
    fresh.verify_native_retirement(new_root, &owner).unwrap();
    assert!(fresh.apply(&tail).is_err());
}
