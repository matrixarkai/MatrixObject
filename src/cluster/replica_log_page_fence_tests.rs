// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
fn fence(storage: [u8; 16], epoch: u64) -> LogOpRequest {
    LogOpRequest::fence_publication(1, 2, 1, epoch, [8; 16]).for_storage(storage, [8; 16])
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
fn append_at_epoch(
    storage: [u8; 16],
    epoch: u64,
    offset: u64,
    data: Vec<u8>,
    tag: u8,
    published: u64,
) -> LogOpRequest {
    let mut request = append(storage, offset, data, tag, published);
    request.epoch = epoch;
    request
}
#[test]
fn page_log_fence_truncates_only_unpublished_pages_and_preserves_retained_reads() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    let prefix = vec![23; 1024 * 1024 + 73];
    let length = prefix.len() as u64;
    call(&node, append(storage, 0, prefix.clone(), 17, length)).unwrap();
    call(
        &node,
        append(storage, length, vec![37; 2 * 1024 * 1024 + 101], 18, length),
    )
    .unwrap();
    let retained = node
        .replica
        .lock()
        .unwrap()
        .capture_page_log_read(&read(storage, 0, prefix.len() as u32), MAX_PAYLOAD_BYTES)
        .unwrap();
    let before = syncs(&node);
    let reply = call(&node, fence(storage, 8)).unwrap();
    assert_eq!(syncs(&node), before + 1);
    assert_eq!(
        (
            reply.length,
            reply.durable_length,
            reply.published_length,
            reply.epoch
        ),
        (length, length, length, 8)
    );
    assert_eq!(reply.crc, crate::log_chunk::crc32c(&prefix));
    match retained.finish().unwrap() {
        ReplicaReply::LogOp(reply) => {
            assert_eq!(reply.data, prefix);
            assert_eq!(reply.epoch, 7);
        }
        _ => panic!("wrong retained reply"),
    }
    assert!(
        !call(&node, identity(storage, length))
            .unwrap()
            .record_present
    );
    assert_eq!(
        call(&node, identity(storage, 0))
            .unwrap()
            .record_published_length,
        length
    );
    {
        let guard = node.replica.lock().unwrap();
        assert_eq!(guard.used_bytes.get(), length);
        assert_eq!(guard.global_page_count(), 4);
        assert!(
            guard
                .service
                .pages_local()
                .values()
                .map(|page| page.data.capacity() as u64)
                .sum::<u64>()
                <= 1024 * 1024
        );
    }
    assert_eq!(
        call(&node, read(storage, 0, prefix.len() as u32 + 100))
            .unwrap()
            .data,
        prefix
    );
    drop(node);
    let node = server(&directory, true);
    assert_eq!(call(&node, tail(storage)).unwrap().epoch, 8);
    assert_eq!(
        call(&node, read(storage, 0, prefix.len() as u32 + 100))
            .unwrap()
            .data,
        prefix
    );
    call(
        &node,
        append_at_epoch(storage, 8, length, b"replacement".to_vec(), 19, length + 11),
    )
    .unwrap();
    assert_eq!(
        call(&node, identity(storage, length)).unwrap().attempt_hi,
        u64::from_le_bytes([19; 8])
    );
    assert_eq!(
        call(&node, read(storage, length, 100)).unwrap().data,
        b"replacement"
    );
    assert_eq!(node.replica.lock().unwrap().global_page_count(), 4);
}
#[test]
fn page_log_fence_at_same_epoch_discards_suffix_and_retries_without_more_syncs() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    call(&node, append(storage, 0, b"published".to_vec(), 17, 9)).unwrap();
    call(&node, append(storage, 9, b"unpublished".to_vec(), 18, 9)).unwrap();
    let reply = call(&node, fence(storage, 7)).unwrap();
    assert_eq!(reply.length, 9);
    let before = syncs(&node);
    assert_eq!(call(&node, fence(storage, 7)).unwrap(), reply);
    assert_eq!(syncs(&node), before);
    assert!(!call(&node, identity(storage, 9)).unwrap().record_present);
    drop(node);
    let node = server(&directory, false);
    assert_eq!(
        call(&node, read(storage, 0, 100)).unwrap().data,
        b"published"
    );
    assert_eq!(call(&node, tail(storage)).unwrap().length, 9);
}
#[test]
fn page_log_fence_advances_epoch_without_rewriting_published_receipts() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    let request = append(storage, 0, b"published".to_vec(), 17, 9);
    call(&node, request.clone()).unwrap();
    let before = syncs(&node);
    let reply = call(&node, fence(storage, 8)).unwrap();
    assert_eq!(syncs(&node), before + 1);
    assert_eq!(reply.length, 9);
    assert_eq!(reply.epoch, 8);
    assert!(call(&node, request.clone()).is_err());
    let mut retry = request;
    retry.epoch = 8;
    call(&node, retry).unwrap();
    let receipt = call(&node, identity(storage, 0)).unwrap();
    assert_eq!(receipt.epoch, 8);
    assert_eq!(receipt.attempt_hi, u64::from_le_bytes([17; 8]));
    let guard = node.replica.lock().unwrap();
    let entry = guard
        .journal
        .as_ref()
        .unwrap()
        .log_page_entry(&crate::ChunkId::new(1, 2).unwrap())
        .unwrap();
    assert_eq!(entry.receipts[&0].epoch, 7);
    assert_eq!(entry.receipts[&0].published_length, 9);
    assert_eq!(guard.used_bytes.get(), 9);
}
#[test]
fn page_log_fence_drains_ready_appends_before_acknowledging() {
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
        assert!(guard.journal.as_ref().unwrap().has_pending_log_pages());
        apply_locked(
            &mut guard,
            ReplicaRequest::LogOp(fence(storage, 7)),
            MAX_PAYLOAD_BYTES,
            false,
        )
        .unwrap();
        assert!(!guard.journal.as_ref().unwrap().has_pending_log_pages());
    }
    assert_eq!(syncs(&node), before + 1);
    drop(node);
    let node = server(&directory, false);
    assert_eq!(
        call(&node, read(storage, 0, 100)).unwrap().data,
        b"published"
    );
}
#[test]
fn page_log_fence_stale_epoch_does_not_drain_projected_appends() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    let before = syncs(&node);
    {
        let mut guard = node.replica.lock().unwrap();
        apply_locked(
            &mut guard,
            ReplicaRequest::LogOp(append(storage, 0, b"unpublished".to_vec(), 17, 0)),
            MAX_PAYLOAD_BYTES,
            false,
        )
        .unwrap();
        assert!(apply_locked(
            &mut guard,
            ReplicaRequest::LogOp(fence(storage, 6)),
            MAX_PAYLOAD_BYTES,
            false
        )
        .is_err());
        assert!(guard.journal.as_ref().unwrap().has_pending_log_pages());
        assert!(!guard.health.failed());
    }
    assert_eq!(syncs(&node), before);
    call(&node, fence(storage, 8)).unwrap();
    assert_eq!(call(&node, tail(storage)).unwrap().length, 0);
}
#[test]
fn page_log_fence_cold_full_chunk_is_one_atomic_transition_and_recovers() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    let data = vec![23; 2 * 1024 * 1024];
    for i in 0..32 {
        call(
            &node,
            append(
                storage,
                i * data.len() as u64,
                data.clone(),
                i as u8 + 17,
                0,
            ),
        )
        .unwrap();
    }
    assert_eq!(node.replica.lock().unwrap().global_page_count(), 64);
    let before = syncs(&node);
    let reply = call(&node, fence(storage, 8)).unwrap();
    assert_eq!(
        (
            reply.length,
            reply.durable_length,
            reply.published_length,
            reply.crc
        ),
        (0, 0, 0, 0)
    );
    assert_eq!(syncs(&node), before + 1);
    {
        let guard = node.replica.lock().unwrap();
        assert_eq!(guard.used_bytes.get(), 0);
        assert_eq!(guard.global_page_count(), 64);
        assert_eq!(
            guard
                .service
                .pages_local()
                .values()
                .map(|page| page.data.capacity() as u64)
                .sum::<u64>(),
            0
        );
    }
    drop(node);
    let node = server(&directory, true);
    assert_eq!(call(&node, tail(storage)).unwrap().epoch, 8);
    assert!(!call(&node, identity(storage, 0)).unwrap().record_present);
    call(
        &node,
        append_at_epoch(storage, 8, 0, b"new".to_vec(), 99, 3),
    )
    .unwrap();
    assert_eq!(call(&node, read(storage, 0, 10)).unwrap().data, b"new");
    assert_eq!(node.replica.lock().unwrap().global_page_count(), 64);
}
#[test]
fn page_log_fence_wrong_physical_owner_preserves_projected_work() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    let before = syncs(&node);
    {
        let mut guard = node.replica.lock().unwrap();
        apply_locked(
            &mut guard,
            ReplicaRequest::LogOp(append(storage, 0, b"unpublished".to_vec(), 17, 0)),
            MAX_PAYLOAD_BYTES,
            false,
        )
        .unwrap();
        let mut wrong = fence(storage, 8);
        wrong.storage_hi ^= 1;
        assert!(apply_locked(
            &mut guard,
            ReplicaRequest::LogOp(wrong),
            MAX_PAYLOAD_BYTES,
            false
        )
        .is_err());
        assert!(guard.journal.as_ref().unwrap().has_pending_log_pages());
        assert!(!guard.health.failed());
    }
    assert_eq!(syncs(&node), before);
    assert_eq!(call(&node, fence(storage, 8)).unwrap().length, 0);
}

#[test]
fn page_log_fence_schedules_checkpoint_after_discarding_the_ready_tail() {
    let directory = Directory::new();
    let mut node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    node.enable_journal_checkpoints(1024).unwrap();
    {
        let mut guard = node.replica.lock().unwrap();
        let baseline = guard.journal.as_ref().unwrap().status().unwrap();
        assert!(!baseline.checkpoint_in_flight);
        let initial_epoch = baseline.started_epoch;
        apply_locked(
            &mut guard,
            ReplicaRequest::LogOp(append(storage, 0, vec![37; 128 * 1024], 17, 0)),
            MAX_PAYLOAD_BYTES,
            false,
        )
        .unwrap();
        assert!(guard.journal.as_ref().unwrap().has_pending_log_pages());
        assert_eq!(
            guard
                .journal
                .as_ref()
                .unwrap()
                .status()
                .unwrap()
                .started_epoch,
            initial_epoch
        );
        apply_locked(
            &mut guard,
            ReplicaRequest::LogOp(fence(storage, 8)),
            MAX_PAYLOAD_BYTES,
            false,
        )
        .unwrap();
        let journal = guard.journal.as_ref().unwrap();
        assert!(!journal.has_pending_log_pages());
        assert_eq!(journal.status().unwrap().started_epoch, initial_epoch);
        assert_eq!(guard.used_bytes.get(), 0);
        assert_eq!(
            guard.resident.as_ref().unwrap().backing.totals().unwrap().1,
            0
        );
        // This is the normal mutation worker's completion boundary.
        finish_deferred_journal(&mut guard).unwrap();
        assert!(
            guard
                .journal
                .as_ref()
                .unwrap()
                .status()
                .unwrap()
                .started_epoch
                > 0
        );
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let journal = guard.journal.as_mut().unwrap();
            journal.check_health().unwrap();
            let status = journal.status().unwrap();
            if !status.checkpoint_in_flight {
                assert!(status.published_epoch > initial_epoch);
                break;
            }
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }
    drop(node);
    let node = server(&directory, false);
    let reply = call(&node, tail(storage)).unwrap();
    assert_eq!(
        (reply.length, reply.published_length, reply.epoch),
        (0, 0, 8)
    );
    assert!(!call(&node, identity(storage, 0)).unwrap().record_present);
    assert!(!node.health.failed());
}
