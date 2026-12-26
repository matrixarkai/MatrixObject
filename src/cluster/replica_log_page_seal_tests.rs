// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
fn seal(storage: [u8; 16], epoch: u64, sha: bool) -> LogOpRequest {
    LogOpRequest::seal_publication(1, 2, 1, epoch, [8; 16], sha).for_storage(storage, [8; 16])
}
fn syncs(node: &ReplicaNodeServer) -> u64 {
    node.replica
        .lock()
        .unwrap()
        .journal
        .as_ref()
        .unwrap()
        .sync_count()
}
#[test]
fn page_log_seal_without_digest_preserves_pages_receipts_and_cold_reads() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    let data = vec![23; 1024 * 1024 + 73];
    let length = data.len() as u64;
    call(&node, append(storage, 0, data.clone(), 17, length)).unwrap();
    let page = crate::PageId {
        chunk_id: crate::ChunkId::new(1, 2).unwrap(),
        page_index: 0,
    };
    let old = node
        .replica
        .lock()
        .unwrap()
        .resident
        .as_ref()
        .unwrap()
        .backing
        .metadata(&page)
        .unwrap()
        .unwrap();
    let before = syncs(&node);
    let reply = call(&node, seal(storage, 7, false)).unwrap();
    assert!(reply.sealed && reply.sha256.is_empty());
    assert_eq!(reply.crc, crate::log_chunk::crc32c(&data));
    assert_eq!(
        (reply.length, reply.durable_length, reply.published_length),
        (length, length, length)
    );
    assert_eq!(syncs(&node), before + 1);
    {
        let guard = node.replica.lock().unwrap();
        assert_eq!(guard.used_bytes.get(), length);
        assert_eq!(guard.global_page_count(), 2);
        let current = guard
            .resident
            .as_ref()
            .unwrap()
            .backing
            .metadata(&page)
            .unwrap()
            .unwrap();
        assert_eq!(current, old);
    }
    assert_eq!(
        call(&node, identity(storage, 0)).unwrap().attempt_hi,
        u64::from_le_bytes([17; 8])
    );
    drop(node);
    let node = server(&directory, false);
    let tail = call(&node, tail(storage)).unwrap();
    assert!(tail.sealed && tail.sha256.is_empty());
    assert_eq!(tail.crc, reply.crc);
    assert_eq!(
        call(&node, read(storage, 0, data.len() as u32))
            .unwrap()
            .data,
        data
    );
}
#[test]
fn page_log_seal_digest_matches_zero_and_sparse_cross_page_bytes() {
    for sparse in [false, true] {
        let directory = Directory::new();
        let node = server(&directory, true);
        let storage = incarnation(&node);
        call(&node, initialize(storage)).unwrap();
        let mut data = vec![0; 2 * 1024 * 1024 + 113];
        if sparse {
            for i in (0..data.len()).step_by(23) {
                data[i] = 37;
            }
        }
        call(
            &node,
            append(storage, 0, data.clone(), 17, data.len() as u64),
        )
        .unwrap();
        let reply = call(&node, seal(storage, 7, true)).unwrap();
        assert!(reply.sealed);
        assert_eq!(
            reply.sha256,
            ring::digest::digest(&ring::digest::SHA256, &data).as_ref()
        );
        assert_eq!(reply.crc, crate::log_chunk::crc32c(&data));
        drop(node);
        let node = server(&directory, false);
        let tail = call(&node, tail(storage)).unwrap();
        assert_eq!(tail.sha256, reply.sha256);
        assert!(tail.sealed);
        assert_eq!(
            call(&node, read(storage, 0, data.len() as u32))
                .unwrap()
                .data,
            data
        );
    }
}
#[test]
fn page_log_seal_empty_chunk_has_the_requested_footer() {
    for sha in [false, true] {
        let directory = Directory::new();
        let node = server(&directory, true);
        let storage = incarnation(&node);
        call(&node, initialize(storage)).unwrap();
        let reply = call(&node, seal(storage, 7, sha)).unwrap();
        assert!(reply.sealed);
        assert_eq!((reply.length, reply.crc), (0, 0));
        let expected = if sha {
            ring::digest::digest(&ring::digest::SHA256, &[])
                .as_ref()
                .to_vec()
        } else {
            vec![]
        };
        assert_eq!(reply.sha256, expected);
        assert_eq!(node.replica.lock().unwrap().global_page_count(), 0);
        drop(node);
        let node = server(&directory, false);
        assert_eq!(call(&node, tail(storage)).unwrap().sha256, expected);
    }
}
#[test]
fn page_log_seal_repeat_and_later_mutations_are_refused_without_rewriting_footer() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    call(&node, append(storage, 0, b"published".to_vec(), 17, 9)).unwrap();
    let reply = call(&node, seal(storage, 7, false)).unwrap();
    let before = syncs(&node);
    assert!(call(&node, seal(storage, 7, false)).is_err());
    assert!(call(&node, seal(storage, 7, true)).is_err());
    assert!(call(&node, append(storage, 9, b"more".to_vec(), 18, 13)).is_err());
    assert!(call(
        &node,
        LogOpRequest::fence_publication(1, 2, 1, 8, [8; 16]).for_storage(storage, [8; 16])
    )
    .is_err());
    assert_eq!(syncs(&node), before);
    let tail = call(&node, tail(storage)).unwrap();
    assert_eq!(tail.sha256, reply.sha256);
    assert!(tail.sealed);
    assert!(!node.health.failed());
}
#[test]
fn page_log_seal_stale_and_unfenced_epochs_preserve_ready_appends() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    let before = syncs(&node);
    {
        let mut guard = node.replica.lock().unwrap();
        apply_locked(
            &mut guard,
            ReplicaRequest::LogOp(append(storage, 0, b"published".to_vec(), 17, 9)),
            MAX_PAYLOAD_BYTES,
            false,
        )
        .unwrap();
        for epoch in [6, 8] {
            assert!(apply_locked(
                &mut guard,
                ReplicaRequest::LogOp(seal(storage, epoch, true)),
                MAX_PAYLOAD_BYTES,
                false
            )
            .is_err());
            assert!(guard.journal.as_ref().unwrap().has_pending_log_pages());
        }
        assert!(!guard.health.failed());
    }
    assert_eq!(syncs(&node), before);
    assert!(call(&node, seal(storage, 7, false)).unwrap().sealed);
}
#[test]
fn page_log_seal_rejects_unpublished_tail_until_writer_fence_discards_it() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    let before = syncs(&node);
    {
        let mut guard = node.replica.lock().unwrap();
        apply_locked(
            &mut guard,
            ReplicaRequest::LogOp(append(storage, 0, b"incomplete".to_vec(), 17, 0)),
            MAX_PAYLOAD_BYTES,
            false,
        )
        .unwrap();
        assert!(apply_locked(
            &mut guard,
            ReplicaRequest::LogOp(seal(storage, 7, false)),
            MAX_PAYLOAD_BYTES,
            false
        )
        .is_err());
        assert!(guard.journal.as_ref().unwrap().has_pending_log_pages());
    }
    assert_eq!(syncs(&node), before);
    call(
        &node,
        LogOpRequest::fence_publication(1, 2, 1, 8, [8; 16]).for_storage(storage, [8; 16]),
    )
    .unwrap();
    assert_eq!(call(&node, seal(storage, 8, false)).unwrap().length, 0);
}
#[test]
fn page_log_seal_ready_group_is_durable_before_checkpoint_captures_sealed_state() {
    let directory = Directory::new();
    let mut node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    node.enable_journal_checkpoints(1024).unwrap();
    let before = syncs(&node);
    {
        let mut guard = node.replica.lock().unwrap();
        let epoch = guard
            .journal
            .as_ref()
            .unwrap()
            .status()
            .unwrap()
            .started_epoch;
        apply_locked(
            &mut guard,
            ReplicaRequest::LogOp(append(storage, 0, vec![23; 8192], 17, 8192)),
            MAX_PAYLOAD_BYTES,
            false,
        )
        .unwrap();
        apply_locked(
            &mut guard,
            ReplicaRequest::LogOp(seal(storage, 7, true)),
            MAX_PAYLOAD_BYTES,
            false,
        )
        .unwrap();
        assert!(!guard.journal.as_ref().unwrap().has_pending_log_pages());
        assert_eq!(
            guard
                .journal
                .as_ref()
                .unwrap()
                .status()
                .unwrap()
                .started_epoch,
            epoch
        );
        finish_deferred_journal(&mut guard).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let journal = guard.journal.as_mut().unwrap();
            journal.check_health().unwrap();
            let status = journal.status().unwrap();
            if !status.checkpoint_in_flight {
                assert!(status.published_epoch > epoch);
                break;
            }
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }
    assert_eq!(syncs(&node), before + 2);
    drop(node);
    let node = server(&directory, false);
    let tail = call(&node, tail(storage)).unwrap();
    assert!(tail.sealed);
    assert_eq!(tail.length, 8192);
    assert_eq!(
        tail.sha256,
        ring::digest::digest(&ring::digest::SHA256, &[23; 8192]).as_ref()
    );
    assert_eq!(
        call(&node, read(storage, 0, 8192)).unwrap().data,
        vec![23; 8192]
    );
}
#[test]
fn page_log_seal_hashes_a_cold_full_chunk_with_bounded_residency_and_reopens() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    let data = vec![23; 4 * 1024 * 1024];
    let mut expected = ring::digest::Context::new(&ring::digest::SHA256);
    for i in 0..16 {
        call(
            &node,
            append(
                storage,
                i * data.len() as u64,
                data.clone(),
                i as u8 + 17,
                (i + 1) * data.len() as u64,
            ),
        )
        .unwrap();
        expected.update(&data);
    }
    let before = syncs(&node);
    let reply = call(&node, seal(storage, 7, true)).unwrap();
    assert!(reply.sealed);
    assert_eq!(reply.length, 64 * 1024 * 1024);
    assert_eq!(reply.sha256, expected.finish().as_ref());
    assert_eq!(syncs(&node), before + 1);
    {
        let guard = node.replica.lock().unwrap();
        assert_eq!(guard.used_bytes.get(), 64 * 1024 * 1024);
        let capacities: u64 = guard
            .service
            .pages_local()
            .values()
            .map(|page| page.data.capacity() as u64)
            .sum();
        assert!(capacities <= 1024 * 1024);
        assert_eq!(guard.global_page_count(), 64);
    }
    drop(node);
    let node = server(&directory, false);
    let tail = call(&node, tail(storage)).unwrap();
    assert!(tail.sealed);
    assert_eq!(tail.sha256, reply.sha256);
    assert_eq!(tail.crc, reply.crc);
    assert_eq!(
        call(&node, read(storage, 64 * 1024 * 1024 - 4096, 4096))
            .unwrap()
            .data,
        vec![23; 4096]
    );
}
