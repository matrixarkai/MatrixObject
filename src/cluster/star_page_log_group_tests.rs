// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use crate::cluster::{LogOpReply, LogOpRequest};
use std::path::PathBuf;
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "star-page-log-group-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn node(directory: &Directory, enabled: bool) -> ReplicaNodeServer {
    ReplicaNodeServer::bind_with_segmented_journal(
        "127.0.0.1:0",
        ReplicaNodeOptions {
            publication_writes: enabled,
            page_log_storage: enabled,
            local_recovery_sidecar: false,
            resident_payload_bytes: 4096,
            resident_page_entries: 1,
            ..Default::default()
        },
        &directory.0.join("outcomes"),
    )
    .unwrap()
}
fn call(node: &ReplicaNodeServer, op: LogOpRequest) -> Result<LogOpReply, ObjectError> {
    match apply(&node.replica, ReplicaRequest::LogOp(op), MAX_PAYLOAD_BYTES)? {
        ReplicaReply::LogOp(value) => Ok(value),
        _ => panic!("unexpected reply"),
    }
}
fn owner(node: &ReplicaNodeServer) -> [u8; 16] {
    let probe = call(node, LogOpRequest::storage_probe()).unwrap();
    let mut value = [0; 16];
    value[..8].copy_from_slice(&probe.storage_hi.to_le_bytes());
    value[8..].copy_from_slice(&probe.storage_lo.to_le_bytes());
    value
}
fn initialize(node: &ReplicaNodeServer, storage: [u8; 16], chunk: u64) {
    call(
        node,
        LogOpRequest::initialize_publication(1, chunk, 1, 7, [8; 16]).for_storage(storage, [8; 16]),
    )
    .unwrap();
}
fn append(storage: [u8; 16], chunk: u64, offset: u64, data: Vec<u8>, tag: u8) -> ReplicaRequest {
    let end = offset + data.len() as u64;
    ReplicaRequest::LogOp(
        LogOpRequest::append_published(1, chunk, 1, 7, offset, data, [tag; 16], end, [8; 16])
            .for_storage(storage, [8; 16]),
    )
}
fn jobs(requests: Vec<ReplicaRequest>) -> (Vec<Job>, Vec<Receiver<ResultReply>>) {
    let mut jobs = Vec::new();
    let mut receivers = Vec::new();
    for request in requests {
        let (tx, rx) = mpsc::sync_channel(1);
        jobs.push(Job {
            request: Some(request),
            result: None,
            wire_bytes: 256,
            reply: ReplyTarget::Channel(tx),
            offer: None,
            coalescing_deadline: None,
            offered_at: None,
            batch_admission: None,
        });
        receivers.push(rx);
    }
    (jobs, receivers)
}
fn empty(receivers: &[Receiver<ResultReply>]) {
    for rx in receivers {
        assert!(
            matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty)),
            "reply escaped before durable completion"
        );
    }
}
fn receipt(node: &ReplicaNodeServer, storage: [u8; 16], offset: u64) -> LogOpReply {
    call(
        node,
        LogOpRequest::identity_initialized_publication(1, 2, 1, offset, [8; 16])
            .for_storage(storage, [8; 16]),
    )
    .unwrap()
}
#[test]
fn page_log_worker_shares_one_sync_and_releases_receipts_only_after_backing_is_durable() {
    let directory = Directory::new();
    let server = node(&directory, true);
    let storage = owner(&server);
    initialize(&server, storage, 2);
    let before = server
        .replica
        .lock()
        .unwrap()
        .journal
        .as_ref()
        .unwrap()
        .sync_count();
    let (mut queue, receivers) = jobs(vec![
        append(storage, 2, 0, vec![23; 4096], 17),
        append(storage, 2, 4096, vec![0; 4096], 18),
    ]);
    commit_jobs(&server.replica, &mut queue, MAX_PAYLOAD_BYTES, |guard| {
        let journal = guard.journal.as_ref().unwrap();
        assert_eq!(journal.sync_count(), before);
        assert!(journal.has_pending_log_pages());
        let id = crate::PageId {
            chunk_id: crate::ChunkId::new(1, 2).unwrap(),
            page_index: 0,
        };
        assert!(guard
            .resident
            .as_ref()
            .unwrap()
            .backing
            .metadata(&id)
            .unwrap()
            .is_none());
        empty(&receivers);
        finish_deferred_journal(guard)
    });
    for (rx, length) in receivers.iter().zip([4096, 8192]) {
        assert!(
            matches!(rx.recv().unwrap(),Ok(ReplicaReply::LogOp(reply)) if reply.durable_length==length)
        );
    }
    {
        let guard = server.replica.lock().unwrap();
        assert_eq!(guard.journal.as_ref().unwrap().sync_count(), before + 1);
        assert_eq!(guard.used_bytes.get(), 8192);
        assert_eq!(guard.service.page_count(), 0);
    }
    drop(server);
    let server = node(&directory, false);
    let data = call(
        &server,
        LogOpRequest::read_initialized_publication(1, 2, 1, 0, 8192, [8; 16])
            .for_storage(storage, [8; 16]),
    )
    .unwrap()
    .data;
    let mut expected = vec![23; 4096];
    expected.extend_from_slice(&[0; 4096]);
    assert_eq!(data, expected);
    assert_eq!(receipt(&server, storage, 0).record_published_length, 4096);
    assert_eq!(
        receipt(&server, storage, 4096).record_published_length,
        8192
    );
}
#[test]
fn page_log_worker_wrong_attempt_refusal_does_not_split_the_valid_ready_group() {
    let directory = Directory::new();
    let server = node(&directory, true);
    let storage = owner(&server);
    initialize(&server, storage, 2);
    let before = server
        .replica
        .lock()
        .unwrap()
        .journal
        .as_ref()
        .unwrap()
        .sync_count();
    let (mut queue, receivers) = jobs(vec![
        append(storage, 2, 0, vec![23; 4096], 17),
        append(storage, 2, 0, vec![23; 4096], 19),
        append(storage, 2, 4096, vec![37; 4096], 18),
    ]);
    commit_jobs(&server.replica, &mut queue, MAX_PAYLOAD_BYTES, |guard| {
        assert_eq!(guard.journal.as_ref().unwrap().sync_count(), before);
        empty(&receivers);
        finish_deferred_journal(guard)
    });
    assert!(receivers[0].recv().unwrap().is_ok());
    assert!(matches!(
        receivers[1].recv().unwrap(),
        Err(ObjectError::PreconditionFailed(_))
    ));
    assert!(receivers[2].recv().unwrap().is_ok());
    let guard = server.replica.lock().unwrap();
    assert!(!guard.health.failed());
    assert_eq!(guard.journal.as_ref().unwrap().sync_count(), before + 1);
}
#[test]
fn page_log_worker_exact_staged_retry_drains_its_receipt_before_reading_backing() {
    let directory = Directory::new();
    let server = node(&directory, true);
    let storage = owner(&server);
    initialize(&server, storage, 2);
    let before = server
        .replica
        .lock()
        .unwrap()
        .journal
        .as_ref()
        .unwrap()
        .sync_count();
    let first = append(storage, 2, 0, vec![23; 4096], 17);
    let (mut queue, receivers) = jobs(vec![
        first.clone(),
        first,
        append(storage, 2, 4096, vec![37; 4096], 18),
    ]);
    commit_jobs(&server.replica, &mut queue, MAX_PAYLOAD_BYTES, |guard| {
        assert_eq!(guard.journal.as_ref().unwrap().sync_count(), before + 1);
        empty(&receivers);
        finish_deferred_journal(guard)
    });
    for rx in &receivers {
        assert!(rx.recv().unwrap().is_ok());
    }
    {
        let guard = server.replica.lock().unwrap();
        assert_eq!(guard.journal.as_ref().unwrap().sync_count(), before + 2);
        assert_eq!(
            guard
                .journal
                .as_ref()
                .unwrap()
                .log_page_entry(&crate::ChunkId::new(1, 2).unwrap())
                .unwrap()
                .receipts
                .len(),
            2
        );
    }
    drop(server);
    let server = node(&directory, false);
    assert_eq!(
        receipt(&server, storage, 0).attempt_hi,
        u64::from_le_bytes([17; 8])
    );
    assert_eq!(
        receipt(&server, storage, 4096).record_published_length,
        8192
    );
}
#[test]
fn page_log_worker_sync_failure_releases_no_success_and_fences_projected_reads() {
    let directory = Directory::new();
    let server = node(&directory, true);
    let storage = owner(&server);
    initialize(&server, storage, 2);
    let (mut queue, receivers) = jobs(vec![
        append(storage, 2, 0, vec![23; 4096], 17),
        append(storage, 2, 4096, vec![37; 4096], 18),
    ]);
    commit_jobs(&server.replica, &mut queue, MAX_PAYLOAD_BYTES, |_| {
        empty(&receivers);
        Err(ObjectError::Corruption(
            "injected worker sync failure".into(),
        ))
    });
    for rx in &receivers {
        assert!(matches!(
            rx.recv().unwrap(),
            Err(ObjectError::Corruption(_))
        ));
    }
    assert!(call(
        &server,
        LogOpRequest::tail(1, 2, 1).for_storage(storage, [8; 16])
    )
    .is_err());
    assert!(call(
        &server,
        LogOpRequest::read_initialized_publication(1, 2, 1, 0, 1, [8; 16])
            .for_storage(storage, [8; 16])
    )
    .is_err());
    drop(server);
    let server = node(&directory, false);
    assert_eq!(
        call(
            &server,
            LogOpRequest::tail(1, 2, 1).for_storage(storage, [8; 16])
        )
        .unwrap()
        .durable_length,
        0
    );
}
#[test]
fn page_log_worker_bounds_sixty_four_cold_partial_pages_until_shared_sync_and_trim() {
    let directory = Directory::new();
    let server = node(&directory, true);
    let storage = owner(&server);
    let page_bytes = 1024 * 1024usize;
    let prefix = vec![23; page_bytes - 16];
    for chunk in 2..66 {
        initialize(&server, storage, chunk);
        let request = append(storage, chunk, 0, prefix.clone(), 17);
        apply(&server.replica, request, MAX_PAYLOAD_BYTES).unwrap();
    }
    let before = server
        .replica
        .lock()
        .unwrap()
        .journal
        .as_ref()
        .unwrap()
        .sync_count();
    let (mut queue, receivers) = jobs(
        (2..66)
            .map(|chunk| append(storage, chunk, (page_bytes - 16) as u64, vec![37; 32], 18))
            .collect(),
    );
    commit_jobs(&server.replica, &mut queue, MAX_PAYLOAD_BYTES, |guard| {
        assert_eq!(guard.journal.as_ref().unwrap().sync_count(), before);
        empty(&receivers);
        finish_deferred_journal(guard)
    });
    for rx in &receivers {
        assert!(rx.recv().unwrap().is_ok());
    }
    {
        let guard = server.replica.lock().unwrap();
        assert_eq!(guard.journal.as_ref().unwrap().sync_count(), before + 1);
        assert!(guard.service.page_count() <= 1);
        assert_eq!(guard.used_bytes.get(), 64 * (page_bytes as u64 + 16));
    }
    drop(server);
    let server = node(&directory, false);
    {
        let guard = server.replica.lock().unwrap();
        assert_eq!(guard.used_bytes.get(), 64 * (page_bytes as u64 + 16));
        assert_eq!(guard.global_page_count(), 128);
    }
    let mut expected = vec![23; 16];
    expected.extend_from_slice(&[37; 32]);
    for chunk in 2..66 {
        let reply = call(
            &server,
            LogOpRequest::read_initialized_publication(
                1,
                chunk,
                1,
                (page_bytes - 32) as u64,
                48,
                [8; 16],
            )
            .for_storage(storage, [8; 16]),
        )
        .unwrap();
        assert_eq!(reply.data, expected);
    }
}

#[test]
fn page_log_worker_initialization_retry_remains_a_durability_barrier() {
    let directory = Directory::new();
    let server = node(&directory, true);
    let storage = owner(&server);
    initialize(&server, storage, 2);
    let before = server
        .replica
        .lock()
        .unwrap()
        .journal
        .as_ref()
        .unwrap()
        .sync_count();
    let initialize = ReplicaRequest::LogOp(
        LogOpRequest::initialize_publication(1, 2, 1, 7, [8; 16]).for_storage(storage, [8; 16]),
    );
    let (mut queue, receivers) = jobs(vec![
        append(storage, 2, 0, vec![23; 4096], 17),
        initialize,
        append(storage, 2, 4096, vec![37; 4096], 18),
    ]);
    commit_jobs(&server.replica, &mut queue, MAX_PAYLOAD_BYTES, |guard| {
        assert_eq!(guard.journal.as_ref().unwrap().sync_count(), before + 1);
        empty(&receivers);
        finish_deferred_journal(guard)
    });
    for rx in &receivers {
        assert!(rx.recv().unwrap().is_ok());
    }
    assert_eq!(
        server
            .replica
            .lock()
            .unwrap()
            .journal
            .as_ref()
            .unwrap()
            .sync_count(),
        before + 2
    );
}

#[test]
fn page_log_worker_preserves_order_when_ordinary_page_writes_split_log_groups() {
    let directory = Directory::new();
    let server = node(&directory, true);
    let storage = owner(&server);
    initialize(&server, storage, 2);
    let before = server
        .replica
        .lock()
        .unwrap()
        .journal
        .as_ref()
        .unwrap()
        .sync_count();
    let page = crate::PageId {
        chunk_id: crate::ChunkId::new(1, 3).unwrap(),
        page_index: 0,
    };
    let ordinary = ReplicaRequest::WriteChunkIfSequence {
        page_id: page.clone(),
        offset: 0,
        data: vec![37; 4096],
        expected_sequence: 0,
    };
    let (mut queue, receivers) = jobs(vec![
        append(storage, 2, 0, vec![23; 4096], 17),
        ordinary,
        append(storage, 2, 4096, vec![41; 4096], 18),
    ]);
    commit_jobs(&server.replica, &mut queue, MAX_PAYLOAD_BYTES, |guard| {
        empty(&receivers);
        finish_deferred_journal(guard)
    });
    assert!(matches!(
        receivers[0].recv().unwrap(),
        Ok(ReplicaReply::LogOp(_))
    ));
    assert!(matches!(
        receivers[1].recv().unwrap(),
        Ok(ReplicaReply::Applied)
    ));
    assert!(matches!(
        receivers[2].recv().unwrap(),
        Ok(ReplicaReply::LogOp(_))
    ));
    assert_eq!(
        server
            .replica
            .lock()
            .unwrap()
            .journal
            .as_ref()
            .unwrap()
            .sync_count(),
        before + 3
    );
    drop(server);
    let server = node(&directory, false);
    let plan = server
        .replica
        .lock()
        .unwrap()
        .resident
        .as_ref()
        .unwrap()
        .backing
        .capture_page(&page)
        .unwrap()
        .unwrap();
    assert_eq!(*plan.materialize().unwrap().data, vec![37; 4096]);
    let reply = call(
        &server,
        LogOpRequest::read_initialized_publication(1, 2, 1, 0, 8192, [8; 16])
            .for_storage(storage, [8; 16]),
    )
    .unwrap();
    let mut expected = vec![23; 4096];
    expected.extend_from_slice(&[41; 4096]);
    assert_eq!(reply.data, expected);
}
