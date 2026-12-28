// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use crate::cluster::log_op::LogOpRequest;
use std::path::PathBuf;
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "page-log-rpc-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn journal(&self) -> PathBuf {
        self.0.join("outcomes")
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn options(enabled: bool) -> ReplicaNodeOptions {
    ReplicaNodeOptions {
        publication_writes: enabled,
        page_log_storage: enabled,
        local_recovery_sidecar: false,
        resident_payload_bytes: 1024 * 1024,
        resident_page_entries: 8,
        ..Default::default()
    }
}
fn server(directory: &Directory, enabled: bool) -> ReplicaNodeServer {
    ReplicaNodeServer::bind_with_segmented_journal(
        "127.0.0.1:0",
        options(enabled),
        &directory.journal(),
    )
    .unwrap()
}
fn call(server: &ReplicaNodeServer, request: LogOpRequest) -> Result<LogOpReply, ObjectError> {
    match apply(
        &server.replica,
        ReplicaRequest::LogOp(request),
        MAX_PAYLOAD_BYTES,
    )? {
        ReplicaReply::LogOp(reply) => {
            let encoded = prost::Message::encode_to_vec(&reply);
            assert_eq!(LogOpReply::from_payload(&encoded).unwrap(), reply);
            Ok(reply)
        }
        _ => panic!("wrong reply"),
    }
}
fn incarnation(server: &ReplicaNodeServer) -> [u8; 16] {
    let reply = call(server, LogOpRequest::storage_probe()).unwrap();
    let mut result = [0; 16];
    result[..8].copy_from_slice(&reply.storage_hi.to_le_bytes());
    result[8..].copy_from_slice(&reply.storage_lo.to_le_bytes());
    result
}
fn initialize(storage: [u8; 16]) -> LogOpRequest {
    LogOpRequest::initialize_publication(1, 2, 1, 7, [8; 16]).for_storage(storage, [8; 16])
}
fn tail(storage: [u8; 16]) -> LogOpRequest {
    LogOpRequest::tail(1, 2, 1).for_storage(storage, [8; 16])
}
#[test]
fn page_log_rpc_initialization_is_idempotent_and_survives_disabled_writer_restart() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    let first = call(&node, initialize(storage)).unwrap();
    assert_eq!(first, call(&node, initialize(storage)).unwrap());
    assert!(first.initialization_present && first.chunk_present);
    assert_eq!(first.epoch, 7);
    assert_eq!(first.length, 0);
    assert_eq!(first.durable_length, 0);
    assert!(!directory
        .0
        .join("logchunks/0000000000000001-0000000000000002.log")
        .exists());
    assert!(apply(
        &node.replica,
        ReplicaRequest::ReadChunk {
            page_id: crate::PageId {
                chunk_id: crate::ChunkId::new(1, 2).unwrap(),
                page_index: 0
            },
            offset: 0,
            length: 0
        },
        MAX_PAYLOAD_BYTES
    )
    .is_err());
    drop(node);
    let node = server(&directory, false);
    let reopened = call(&node, tail(storage)).unwrap();
    assert_eq!(reopened.epoch, 7);
    assert!(reopened.initialization_present);
    assert!(!reopened.publication_writes_enabled);
    assert!(call(&node, initialize(storage)).is_err());
    assert!(!node.health.failed());
}
#[test]
fn page_log_rpc_rejects_changed_physical_identity_and_unqualified_tail() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    let mut wrong = storage;
    wrong[0] ^= 1;
    assert!(call(&node, tail(wrong)).is_err());
    let mut generation = tail(storage);
    generation.generation += 1;
    assert!(call(&node, generation).is_err());
    let mut initialization = tail(storage);
    initialization.initialization_hi ^= 1;
    assert!(call(&node, initialization).is_err());
    let mut epoch = initialize(storage);
    epoch.epoch += 1;
    assert!(call(&node, epoch).is_err());
    assert!(call(&node, LogOpRequest::tail(1, 2, 1)).is_err());
    assert_eq!(call(&node, tail(storage)).unwrap().epoch, 7);
    assert!(!node.health.failed());
}
#[test]
fn page_log_rpc_pending_physical_owner_recovers_the_same_creation_only() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    let request = initialize(storage);
    node.replica
        .lock()
        .unwrap()
        .log_chunks
        .as_mut()
        .unwrap()
        .authorize_page_log(&request, false)
        .unwrap();
    drop(node);
    let node = server(&directory, true);
    let mut changed = request.clone();
    changed.attempt_hi ^= 1;
    assert!(call(&node, changed).is_err());
    call(&node, request.clone()).unwrap();
    drop(node);
    // A ready owner cannot authorize a new empty journal in the same physical directory.
    let lost = ReplicaNodeServer::bind_with_segmented_journal(
        "127.0.0.1:0",
        options(true),
        &directory.0.join("missing-outcomes"),
    )
    .unwrap();
    assert!(call(&lost, request).is_err());
    assert!(!lost.health.failed());
}
#[test]
fn page_log_rpc_refuses_populated_page_namespace_before_owner_reservation() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    apply(
        &node.replica,
        ReplicaRequest::WriteChunk {
            page_id: crate::PageId {
                chunk_id: crate::ChunkId::new(1, 2).unwrap(),
                page_index: 0,
            },
            offset: 0,
            data: b"ordinary".to_vec(),
        },
        MAX_PAYLOAD_BYTES,
    )
    .unwrap();
    assert!(call(&node, initialize(storage)).is_err());
    let guard = node.replica.lock().unwrap();
    assert!(guard
        .journal
        .as_ref()
        .unwrap()
        .log_page_entry(&crate::ChunkId::new(1, 2).unwrap())
        .is_none());
    assert!(!guard.health.failed());
}
#[test]
fn page_log_rpc_option_requires_segmented_bounded_peer_storage() {
    let directory = Directory::new();
    let mut opt = options(true);
    opt.resident_payload_bytes = 0;
    assert!(ReplicaNodeServer::bind_with_segmented_journal(
        "127.0.0.1:0",
        opt,
        &directory.journal()
    )
    .is_err());
    assert!(ReplicaNodeServer::bind_with_journal(
        "127.0.0.1:0",
        options(true),
        &directory.journal()
    )
    .is_err());
    let mut opt = options(true);
    opt.local_recovery_sidecar = true;
    assert!(ReplicaNodeServer::bind_with_segmented_journal(
        "127.0.0.1:0",
        opt,
        &directory.journal()
    )
    .is_err());
}

#[test]
fn page_log_rpc_refuses_unsynchronized_ordinary_pages_without_claiming_ownership() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    {
        let mut guard = node.replica.lock().unwrap();
        apply_locked(
            &mut guard,
            ReplicaRequest::WriteChunk {
                page_id: crate::PageId {
                    chunk_id: crate::ChunkId::new(1, 2).unwrap(),
                    page_index: 7,
                },
                offset: 0,
                data: b"pending".to_vec(),
            },
            MAX_PAYLOAD_BYTES,
            false,
        )
        .unwrap();
        assert!(
            guard
                .journal
                .as_ref()
                .unwrap()
                .status()
                .unwrap()
                .pending_records
                > 0
        );
        assert!(!guard
            .resident
            .as_ref()
            .unwrap()
            .backing
            .chunk_has_pages(&crate::ChunkId::new(1, 2).unwrap())
            .unwrap());
    }
    assert!(call(&node, initialize(storage)).is_err());
    let mut different = initialize(storage);
    different.attempt_hi ^= 1;
    // A different creation can still reserve the owner: the refused RPC never claimed it.
    node.replica
        .lock()
        .unwrap()
        .log_chunks
        .as_mut()
        .unwrap()
        .authorize_page_log(&different, false)
        .unwrap();
    assert!(!node.health.failed());
}

#[test]
fn page_log_rpc_recovers_journal_initialization_before_owner_ready_commit() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    let request = initialize(storage);
    {
        let mut guard = node.replica.lock().unwrap();
        guard
            .log_chunks
            .as_mut()
            .unwrap()
            .authorize_page_log(&request, false)
            .unwrap();
        let outcome = LogPageOutcome {
            version: 1,
            volume_id: 1,
            chunk_id: 2,
            kind: LOG_PAGE_INITIALIZE,
            before: None,
            after: Some(LogPageState {
                generation: 1,
                writer_epoch: 7,
                initialization: vec![8; 16],
                storage_incarnation: storage.to_vec(),
                length: 0,
                published_length: 0,
                limit: 64 * 1024 * 1024,
                page_bytes: 1024 * 1024,
                crc32c: 0,
                sealed: false,
                seal_sha256: vec![],
            }),
            append: None,
        };
        let context = guard
            .journal
            .as_ref()
            .unwrap()
            .capture_context(&guard.service);
        guard
            .journal
            .as_mut()
            .unwrap()
            .commit_log_pages(vec![], outcome, context)
            .unwrap();
    }
    drop(node);
    let node = server(&directory, true);
    assert!(call(&node, tail(storage)).is_err());
    assert!(!node.health.failed());
    call(&node, request).unwrap();
    assert_eq!(call(&node, tail(storage)).unwrap().epoch, 7);
}
#[test]
fn page_log_rpc_keeps_existing_flat_members_on_their_original_backend() {
    let directory = Directory::new();
    let mut flat_options = options(true);
    flat_options.page_log_storage = false;
    let flat = ReplicaNodeServer::bind_with_segmented_journal(
        "127.0.0.1:0",
        flat_options,
        &directory.journal(),
    )
    .unwrap();
    let storage = incarnation(&flat);
    let original = call(&flat, initialize(storage)).unwrap();
    drop(flat);
    let node = server(&directory, true);
    assert_eq!(call(&node, initialize(storage)).unwrap(), original);
    assert_eq!(call(&node, tail(storage)).unwrap().epoch, 7);
    assert!(directory
        .0
        .join("logchunks/0000000000000001-0000000000000002.log")
        .exists());
    assert!(node
        .replica
        .lock()
        .unwrap()
        .journal
        .as_ref()
        .unwrap()
        .log_page_entry(&crate::ChunkId::new(1, 2).unwrap())
        .is_none());
}

fn append(storage: [u8; 16], offset: u64, data: Vec<u8>, tag: u8, published: u64) -> LogOpRequest {
    LogOpRequest::append_published(1, 2, 1, 7, offset, data, [tag; 16], published, [8; 16])
        .for_storage(storage, [8; 16])
}
fn read(storage: [u8; 16], offset: u64, length: u32) -> LogOpRequest {
    LogOpRequest::read_initialized_publication(1, 2, 1, offset, length, [8; 16])
        .for_storage(storage, [8; 16])
}
fn identity(storage: [u8; 16], offset: u64) -> LogOpRequest {
    LogOpRequest::identity_initialized_publication(1, 2, 1, offset, [8; 16])
        .for_storage(storage, [8; 16])
}
#[test]
fn page_log_rpc_appends_zero_bytes_and_retries_exact_original_receipts() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    let mut data = vec![0; 4209];
    for i in (0..data.len()).step_by(23) {
        data[i] = (i % 251) as u8;
    }
    let request = append(storage, 0, data.clone(), 17, data.len() as u64);
    let reply = call(&node, request.clone()).unwrap();
    assert_eq!(reply.length, 4209);
    assert_eq!(reply.durable_length, 4209);
    assert_eq!(call(&node, read(storage, 0, 5000)).unwrap().data, data);
    call(&node, append(storage, 4209, vec![0; 300], 18, 4509)).unwrap();
    let first = call(&node, identity(storage, 0)).unwrap();
    assert_eq!(first.record_published_length, 4209);
    assert_eq!(first.record_length, 4209);
    assert_eq!(first.attempt_hi, u64::from_le_bytes([17; 8]));
    let syncs = node
        .replica
        .lock()
        .unwrap()
        .journal
        .as_ref()
        .unwrap()
        .sync_count();
    assert_eq!(call(&node, request.clone()).unwrap().durable_length, 4509);
    assert_eq!(
        node.replica
            .lock()
            .unwrap()
            .journal
            .as_ref()
            .unwrap()
            .sync_count(),
        syncs
    );
    let mut wrong = request.clone();
    wrong.attempt_hi ^= 1;
    assert!(call(&node, wrong).is_err());
    let mut wrong = request.clone();
    wrong.data[1] ^= 1;
    assert!(call(&node, wrong).is_err());
    let mut wrong = request;
    wrong.published_length = 0;
    assert!(call(&node, wrong).is_err());
    assert!(!node.health.failed());
    let tip = call(&node, tail(storage)).unwrap();
    assert_eq!(tip.published_prefix().unwrap().length, 4509);
    assert_eq!(tip.record_offset, 4209);
    assert!(!call(&node, identity(storage, 1)).unwrap().record_present);
    drop(node);
    let node = server(&directory, false);
    let mut expected = data;
    expected.extend_from_slice(&[0; 300]);
    assert_eq!(call(&node, read(storage, 0, 5000)).unwrap().data, expected);
    assert_eq!(
        call(&node, identity(storage, 0))
            .unwrap()
            .record_published_length,
        4209
    );
}
#[test]
fn page_log_rpc_cross_page_append_uses_bounded_residency_and_cold_ranges() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    let prefix: Vec<u8> = (0..1024 * 1024 - 17).map(|i| (i % 251) as u8).collect();
    let mut expected = prefix.clone();
    call(&node, append(storage, 0, prefix, 17, expected.len() as u64)).unwrap();
    call(
        &node,
        append(
            storage,
            expected.len() as u64,
            vec![0; 4096],
            18,
            (expected.len() + 4096) as u64,
        ),
    )
    .unwrap();
    expected.extend_from_slice(&[0; 4096]);
    assert_eq!(
        call(&node, read(storage, 0, expected.len() as u32))
            .unwrap()
            .data,
        expected
    );
    assert_eq!(
        call(&node, read(storage, 1024 * 1024 - 64, 128))
            .unwrap()
            .data,
        expected[1024 * 1024 - 64..1024 * 1024 + 64]
    );
    let guard = node.replica.lock().unwrap();
    assert_eq!(guard.global_page_count(), 2);
    assert_eq!(guard.used_bytes.get(), expected.len() as u64);
    assert!(guard
        .service
        .page_write_sequence(&crate::PageId {
            chunk_id: crate::ChunkId::new(1, 2).unwrap(),
            page_index: 0
        })
        .is_none());
    drop(guard);
    drop(node);
    let node = server(&directory, false);
    assert_eq!(
        call(&node, read(storage, 0, expected.len() as u32))
            .unwrap()
            .data,
        expected
    );
}
#[test]
fn page_log_rpc_publishes_complete_prefix_without_changing_original_incomplete_receipt() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    call(&node, append(storage, 0, b"prefix".to_vec(), 17, 0)).unwrap();
    assert!(call(&node, read(storage, 0, 100)).unwrap().data.is_empty());
    assert_eq!(
        call(&node, tail(storage))
            .unwrap()
            .published_prefix()
            .unwrap()
            .length,
        0
    );
    call(&node, append(storage, 6, b"end".to_vec(), 18, 9)).unwrap();
    assert_eq!(
        call(&node, read(storage, 0, 100)).unwrap().data,
        b"prefixend"
    );
    assert_eq!(
        call(&node, identity(storage, 0))
            .unwrap()
            .record_published_length,
        0
    );
    drop(node);
    let node = server(&directory, false);
    assert_eq!(call(&node, tail(storage)).unwrap().record_offset, 6);
    assert_eq!(
        call(&node, identity(storage, 0))
            .unwrap()
            .record_published_length,
        0
    );
}
#[test]
fn page_log_rpc_captured_read_finishes_without_node_lock_after_new_append() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    call(
        &node,
        append(storage, 0, vec![23; 1024 * 1024], 17, 1024 * 1024),
    )
    .unwrap();
    call(
        &node,
        append(storage, 1024 * 1024, vec![91; 4096], 18, 1024 * 1024 + 4096),
    )
    .unwrap();
    let captured = {
        let mut guard = node.replica.lock().unwrap();
        assert!(guard
            .service
            .page_write_sequence(&crate::PageId {
                chunk_id: crate::ChunkId::new(1, 2).unwrap(),
                page_index: 0
            })
            .is_none());
        cold_reads::capture(
            &mut guard,
            &ReplicaRequest::LogOp(read(storage, 0, 4209)),
            MAX_PAYLOAD_BYTES,
        )
        .unwrap()
        .unwrap()
    };
    call(
        &node,
        append(
            storage,
            1024 * 1024 + 4096,
            vec![92; 300],
            19,
            1024 * 1024 + 4396,
        ),
    )
    .unwrap();
    let held = node.replica.lock().unwrap();
    let (send, recv) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        send.send(captured.finish()).unwrap();
    });
    let result = recv
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("captured cold read waited for the node mutex");
    drop(held);
    worker.join().unwrap();
    let ReplicaReply::LogOp(reply) = result.unwrap() else {
        panic!("wrong reply")
    };
    assert_eq!(reply.length, 1024 * 1024 + 4096);
    assert_eq!(reply.data, vec![23; 4209]);
}

#[test]
fn page_log_rpc_append_preflights_epoch_capacity_and_page_identity_limits() {
    let directory = Directory::new();
    let mut limited = options(true);
    limited.capacity_bytes = 4096;
    let node = ReplicaNodeServer::bind_with_segmented_journal(
        "127.0.0.1:0",
        limited,
        &directory.journal(),
    )
    .unwrap();
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    let mut stale = append(storage, 0, vec![23; 4], 17, 4);
    stale.epoch = 6;
    assert!(
        matches!(call(&node,stale),Err(ObjectError::PreconditionFailed(message)) if message.starts_with(crate::cluster::log_chunk_store::STALE_EPOCH_PREFIX))
    );
    let mut future = append(storage, 0, vec![23; 4], 17, 4);
    future.epoch = 8;
    assert!(call(&node, future).is_err());
    assert!(call(&node, append(storage, 0, vec![23; 8192], 17, 8192)).is_err());
    assert_eq!(call(&node, tail(storage)).unwrap().durable_length, 0);
    assert!(!node.health.failed());
    drop(node);
    let directory = Directory::new();
    let mut limited = options(true);
    limited.max_pages = 1;
    let node = ReplicaNodeServer::bind_with_segmented_journal(
        "127.0.0.1:0",
        limited,
        &directory.journal(),
    )
    .unwrap();
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    assert!(call(
        &node,
        append(storage, 0, vec![23; 1024 * 1024 + 1], 17, 1024 * 1024 + 1)
    )
    .is_err());
    assert_eq!(call(&node, tail(storage)).unwrap().durable_length, 0);
    assert!(!node.health.failed());
}

#[path = "replica_log_page_fence_tests.rs"]
mod fence_tests;

#[test]
fn page_log_rpc_crcs_match_portable_checksums_across_tiny_sparse_and_cross_page_records() {
    for pattern in 0..3 {
        let directory = Directory::new();
        let node = server(&directory, true);
        let storage = incarnation(&node);
        call(&node, initialize(storage)).unwrap();
        let mut expected = Vec::new();
        let mut crc = 0;
        for (index, size) in [1, 7, 8, 9, 4095, 65536, 1024 * 1024 + 17]
            .into_iter()
            .enumerate()
        {
            let data: Vec<u8> = (0..size)
                .map(|i| match pattern {
                    0 => 0,
                    1 => ((i * 37 + size) % 251) as u8,
                    _ => {
                        if i % 23 == 0 {
                            37
                        } else {
                            0
                        }
                    }
                })
                .collect();
            let offset = expected.len() as u64;
            let length = offset + data.len() as u64;
            let record_crc = crate::log_chunk::crc32c(&data);
            crc = crate::log_chunk::crc32c_update(crc, &data);
            let request = append(storage, offset, data.clone(), index as u8 + 17, length);
            let reply = call(&node, request.clone()).unwrap();
            assert_eq!(reply.crc, crc);
            assert_eq!(reply.durable_length, length);
            assert_eq!(call(&node, request).unwrap().crc, crc);
            let guard = node.replica.lock().unwrap();
            let entry = guard
                .journal
                .as_ref()
                .unwrap()
                .log_page_entry(&crate::ChunkId::new(1, 2).unwrap())
                .unwrap();
            assert_eq!(
                entry.receipts[&offset].append.as_ref().unwrap().crc32c,
                record_crc
            );
            drop(guard);
            expected.extend_from_slice(&data);
        }
        drop(node);
        let node = server(&directory, false);
        assert_eq!(call(&node, tail(storage)).unwrap().crc, crc);
        assert_eq!(
            call(&node, read(storage, 0, expected.len() as u32))
                .unwrap()
                .data,
            expected
        );
        assert!(!node.health.failed());
    }
}

#[path = "replica_log_page_seal_tests.rs"]
mod seal_tests;

#[test]
fn page_log_rpc_declines_combined_write_probes_without_changing_flat_capabilities() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let files = || {
        std::fs::read_dir(directory.0.join("logchunks"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<std::collections::BTreeSet<_>>()
    };
    let before = files();
    for probe in [
        LogOpRequest::append_seal_storage_probe(),
        LogOpRequest::create_sealed_storage_probe(),
    ] {
        assert!(
            matches!(call(&node, probe), Err(ObjectError::PreconditionFailed(message))
            if message == "page log combined write probes are not enabled")
        );
    }
    assert_eq!(files(), before);
    assert!(
        call(&node, LogOpRequest::storage_probe())
            .unwrap()
            .publication_writes_enabled
    );
    assert!(!node.health.failed());
    let flat_directory = Directory::new();
    let mut flat_options = options(true);
    flat_options.page_log_storage = false;
    let flat = ReplicaNodeServer::bind_with_segmented_journal(
        "127.0.0.1:0",
        flat_options,
        &flat_directory.journal(),
    )
    .unwrap();
    for probe in [
        LogOpRequest::append_seal_storage_probe(),
        LogOpRequest::create_sealed_storage_probe(),
    ] {
        assert!(call(&flat, probe).unwrap().publication_writes_enabled);
    }
}

#[test]
fn page_log_rpc_refuses_combined_writes_before_ownership_or_payload_mutation() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    let request = append(storage, 0, vec![1, 2, 3], 17, 3);
    let mut fresh = request.clone();
    fresh.flags = crate::cluster::log_op::FLAG_CREATE_SEALED;
    assert!(
        matches!(call(&node, fresh), Err(ObjectError::PreconditionFailed(message))
        if message == "page log combined writes are not enabled")
    );
    assert!(!directory
        .0
        .join("logchunks/0000000000000001-0000000000000002.log")
        .exists());
    call(&node, initialize(storage)).unwrap();
    let before = call(&node, tail(storage)).unwrap();
    for flags in [
        crate::cluster::log_op::FLAG_APPEND_SEAL,
        crate::cluster::log_op::FLAG_CREATE_SEALED,
    ] {
        let mut combined = request.clone();
        combined.flags = flags;
        assert!(
            matches!(call(&node, combined), Err(ObjectError::PreconditionFailed(message))
            if message == "page log combined writes are not enabled")
        );
        assert_eq!(call(&node, tail(storage)).unwrap(), before);
        assert!(!node.health.failed());
    }
    assert_eq!(call(&node, request).unwrap().durable_length, 3);
    assert_eq!(
        call(&node, read(storage, 0, 3)).unwrap().data,
        vec![1, 2, 3]
    );
}

#[test]
fn page_log_rpc_cross_page_retry_is_read_only_after_cold_restart() {
    let directory = Directory::new();
    let node = server(&directory, true);
    let storage = incarnation(&node);
    call(&node, initialize(storage)).unwrap();
    let prefix = vec![0x71; 1024 * 1024 - 17];
    let offset = prefix.len() as u64;
    call(&node, append(storage, 0, prefix.clone(), 17, offset)).unwrap();
    let data: Vec<u8> = (0..512 * 1024 + 31).map(|i| (i % 251) as u8).collect();
    let end = offset + data.len() as u64;
    let request = append(storage, offset, data.clone(), 18, end);
    call(&node, request.clone()).unwrap();
    call(&node, append(storage, end, vec![0x32; 29], 19, end + 29)).unwrap();
    let durable_shape = |node: &ReplicaNodeServer| {
        let guard = node.replica.lock().unwrap();
        (
            guard.used_bytes.get(),
            guard.global_page_count(),
            guard.journal.as_ref().unwrap().sync_count(),
        )
    };
    let before = durable_shape(&node);
    assert_eq!(
        call(&node, request.clone()).unwrap().durable_length,
        end + 29
    );
    assert_eq!(durable_shape(&node), before);
    assert_eq!(
        call(&node, read(storage, offset, data.len() as u32))
            .unwrap()
            .data,
        data
    );
    drop(node);
    let node = server(&directory, true);
    let before = durable_shape(&node);
    assert_eq!(
        call(&node, request.clone()).unwrap().durable_length,
        end + 29
    );
    assert_eq!(durable_shape(&node), before);
    let mut expected = prefix;
    expected.extend_from_slice(&data);
    expected.extend_from_slice(&[0x32; 29]);
    assert_eq!(
        call(&node, read(storage, 0, expected.len() as u32))
            .unwrap()
            .data,
        expected
    );
    let mut wrong = request;
    *wrong.data.last_mut().unwrap() ^= 1;
    assert!(call(&node, wrong).is_err());
    assert_eq!(durable_shape(&node), before);
    assert_eq!(
        call(&node, tail(storage))
            .unwrap()
            .published_prefix()
            .unwrap()
            .length,
        end + 29
    );
    assert!(!node.health.failed());
}
