// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::super::super::message::ConditionalChunkWrite;
use super::super::append_outcome_tests::{page, Fixture};
use super::*;

#[test]
fn ownership_dwell_is_opt_in_and_bounded() {
    use std::{ffi::OsStr, time::Duration};

    assert_eq!(parse_ownership_dwell(None).unwrap(), Duration::ZERO);
    for micros in [0, 750, 1000] {
        assert_eq!(
            parse_ownership_dwell(Some(OsStr::new(&micros.to_string()))).unwrap(),
            Duration::from_micros(micros),
        );
    }
    for invalid in ["", "-1", "1.5", "1001"] {
        assert_eq!(
            parse_ownership_dwell(Some(OsStr::new(invalid))).unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput,
        );
    }
}

fn job(request: ReplicaRequest, wire_bytes: usize) -> (Job, Receiver<ResultReply>) {
    let (reply, receive) = mpsc::sync_channel(1);
    (
        Job {
            request: Some(request),
            result: None,
            wire_bytes,
            reply: ReplyTarget::Channel(reply),
            offer: None,
            coalescing_deadline: None,
            offered_at: None,
            batch_admission: None,
        },
        receive,
    )
}

#[test]
fn shared_sync_keeps_buffered_offer_first_when_it_cannot_join_batch() {
    let (first, _) = job(write(1, 0, b"x", 0), 64);
    let (buffered, _) = job(write(2, 0, b"x", 0), 96);
    let (later, _) = job(write(3, 0, b"x", 0), 32);
    let (sender, receiver) = mpsc::sync_channel(1);
    assert!(sender.send(later).is_ok());
    let mut jobs = vec![first];

    let next = collect_ready(&receiver, Some(buffered), &mut jobs, 128).unwrap();

    assert_eq!(jobs.len(), 1);
    assert_eq!(next.wire_bytes, 96);
    assert_eq!(receiver.try_recv().unwrap().wire_bytes, 32);
}

#[test]
fn shared_sync_records_batch_admission_only_for_joined_requests() {
    let (first, _) = job(write(1, 0, b"x", 0), 64);
    let (mut joined, _) = job(write(2, 0, b"x", 0), 32);
    let (mut pending, _) = job(write(3, 0, b"x", 0), 64);
    joined.offered_at = Some(std::time::Instant::now());
    pending.offered_at = joined.offered_at;
    let (sender, receiver) = mpsc::sync_channel(1);
    assert!(sender.send(pending).is_ok());
    let mut jobs = vec![first];

    let pending = collect_ready(&receiver, Some(joined), &mut jobs, 128).unwrap();

    assert_eq!(jobs.len(), 2);
    assert!(jobs[0].batch_admission.is_none());
    assert!(jobs[1].batch_admission.is_some());
    assert!(pending.batch_admission.is_none());
}

fn write(index: u64, offset: u64, data: &[u8], expected_sequence: u64) -> ReplicaRequest {
    let mut page_id = page();
    page_id.page_index = index;
    ReplicaRequest::WriteChunkIfSequence {
        page_id,
        offset,
        data: data.to_vec(),
        expected_sequence,
    }
}

fn base(fixture: &Fixture) {
    fixture
        .request(ReplicaRequest::WriteChunk {
            page_id: page(),
            offset: 0,
            data: b"base".to_vec(),
        })
        .unwrap();
}

#[test]
fn idle_fresh_create_releases_state_but_keeps_the_mutation_turn() {
    use crate::cluster::log_chunk_store::LogChunkStore;
    use crate::cluster::log_op::{LogOpRequest, FLAG_CREATE_SEALED};
    static EXECUTOR: std::sync::OnceLock<std::thread::ThreadId> = std::sync::OnceLock::new();
    static PAUSE: std::sync::OnceLock<(SyncSender<()>, Mutex<Receiver<()>>)> =
        std::sync::OnceLock::new();

    let timeout = Duration::from_secs(5);
    let (entered, wait_for_sync) = mpsc::sync_channel(1);
    let (resume, wait_to_resume) = mpsc::sync_channel(1);
    assert!(PAUSE.set((entered, Mutex::new(wait_to_resume))).is_ok());
    let fixture = Fixture::new();
    base(&fixture);
    let root = {
        let mut guard = fixture.node.lock().unwrap();
        let mut store = LogChunkStore::open(fixture.path.parent().unwrap()).unwrap();
        store.set_publication_writes(true);
        let root = store.apply(&LogOpRequest::storage_probe()).unwrap().storage_incarnation().unwrap();
        store.set_syncer(|file| {
            assert_eq!(EXECUTOR.get(), Some(&std::thread::current().id()));
            let (entered, wait_to_resume) = PAUSE.get().unwrap();
            entered.send(()).unwrap();
            wait_to_resume.lock().unwrap().recv_timeout(Duration::from_secs(5)).unwrap();
            file.sync_data()
        });
        guard.log_chunks = Some(store);
        root
    };
    let mut request = LogOpRequest::append_published(
        3, 11, 1, 9, 0, b"data".to_vec(), [3; 16], 4, [7; 16],
    ).for_storage(root, [7; 16]);
    request.flags = FLAG_CREATE_SEALED;
    let committer = Committer::start(Arc::clone(&fixture.node), MAX_PAYLOAD_BYTES).unwrap();
    std::thread::scope(|scope| {
        let direct = scope.spawn(|| {
            EXECUTOR.set(std::thread::current().id()).unwrap();
            committer.request(ReplicaRequest::LogOp(request), 256)
        });
        wait_for_sync.recv_timeout(timeout).unwrap();
        assert!(matches!(committer.writer.try_lock(), Err(TryLockError::WouldBlock)));
        {
            let mut guard = fixture.node.try_lock().expect("file sync holds the replica state lock");
            let store = guard.log_chunks.as_mut().unwrap();
            assert_eq!(
                store.apply(&LogOpRequest::storage_probe()).unwrap().storage_incarnation(),
                Some(root),
            );
            let pending = LogOpRequest::publication_probe(3, 11, 1).for_storage(root, [7; 16]);
            assert!(store.apply(&pending).is_err());
        }
        let (reply, queued) = mpsc::sync_channel(1);
        committer.submit(
            write(0, 4, b"next", 1),
            256,
            ReplyTarget::TestCallback(Box::new(move |result| {
                reply.send(result).unwrap();
            })),
        );
        assert!(matches!(queued.try_recv(), Err(mpsc::TryRecvError::Empty)));
        resume.send(()).unwrap();
        assert!(matches!(direct.join().unwrap().unwrap(),
            ReplicaReply::LogOp(reply) if reply.sealed && reply.durable_length == 4));
        assert!(matches!(queued.recv_timeout(timeout).unwrap(), Ok(ReplicaReply::Applied)));
    });
}

#[test]
fn pipelined_fresh_acknowledges_current_batch_before_staging_the_successor() {
    use crate::cluster::log_chunk_store::LogChunkStore;
    use crate::cluster::log_op::{LogOpRequest, FLAG_CREATE_SEALED};

    let fixture = Fixture::new();
    let root = {
        let mut guard = fixture.node.lock().unwrap();
        let mut store = LogChunkStore::open(fixture.path.parent().unwrap()).unwrap();
        store.set_publication_writes(true);
        let root = store.apply(&LogOpRequest::storage_probe()).unwrap().storage_incarnation().unwrap();
        guard.log_chunks = Some(store);
        root
    };
    let create = |chunk| {
        let mut request = LogOpRequest::append_published(
            3, chunk, 1, 9, 0, b"data".to_vec(), [3; 16], 4, [7; 16],
        ).for_storage(root, [7; 16]);
        request.flags = FLAG_CREATE_SEALED;
        job(ReplicaRequest::LogOp(request), 256)
    };
    let (first, first_reply) = create(11);
    let (second, second_reply) = create(12);
    let (sender, receiver) = mpsc::sync_channel(1);
    // The first batch was already selected when the successor arrived.
    let mut jobs = vec![first];
    let mut next = Vec::new();
    let mut pending = None;
    let mut replies = Vec::new();
    assert!(sender.send(second).is_ok());

    // Reserve the selected first batch using the stock reservation path before
    // exposing the successor to the handoff stage.
    let first_request = fresh_create(jobs[0].request.as_ref().unwrap()).unwrap();
    let mut guard = fixture.node.lock().unwrap();
    let store = guard.log_chunks.as_mut().unwrap();
    store.reserve_initial_pipeline_test_batch(&[first_request]).unwrap();
    drop(guard);

    assert_eq!(
        commit_pipelined_fresh(&fixture.node, &mut jobs, &mut next, &receiver, &mut pending, true, MAX_PAYLOAD_BYTES, &mut replies).unwrap(),
        Some(true),
    );
    assert!(matches!(first_reply.try_recv(), Ok(Ok(ReplicaReply::LogOp(reply))) if reply.sealed));
    assert!(matches!(second_reply.try_recv(), Err(mpsc::TryRecvError::Empty)));
    assert!(!fixture.path.parent().unwrap().join("0000000000000003-000000000000000c.log").exists());
    assert_eq!(next.len(), 1);
    assert!(jobs.is_empty());

    assert_eq!(
        commit_pipelined_fresh(&fixture.node, &mut next, &mut jobs, &receiver, &mut pending, true, MAX_PAYLOAD_BYTES, &mut replies).unwrap(),
        Some(false),
    );
    assert!(matches!(second_reply.try_recv(), Ok(Ok(ReplicaReply::LogOp(reply))) if reply.sealed));
    assert_eq!(fixture.node.lock().unwrap().log_chunks.as_ref().unwrap().native_anchor_commits(), 3);
}

#[test]
fn queued_native_creates_share_reservation_and_completion_anchors() {
    use crate::cluster::log_chunk_store::LogChunkStore;
    use crate::cluster::log_op::{LogOpRequest, FLAG_CREATE_SEALED};

    let fixture = Fixture::new();
    base(&fixture);
    let root = {
        let mut guard = fixture.node.lock().unwrap();
        let mut store = LogChunkStore::open(fixture.path.parent().unwrap()).unwrap();
        store.set_publication_writes(true);
        let probe = store.apply(&LogOpRequest::storage_probe()).unwrap();
        guard.log_chunks = Some(store);
        probe.storage_incarnation().unwrap()
    };
    let mut jobs = Vec::new();
    let mut receivers = Vec::new();
    for chunk in [11, 12, 13] {
        let mut request = LogOpRequest::append_published(
            3, chunk, 1, 9, 0, b"data".to_vec(), [3; 16], 4, [7; 16],
        ).for_storage(root, [7; 16]);
        request.flags = FLAG_CREATE_SEALED;
        let (job, receive) = job(ReplicaRequest::LogOp(request), 256);
        jobs.push(job);
        receivers.push(receive);
    }
    // A page mutation exercises the journal synchronization callback after the create run.
    let (page_job, page_reply) = job(write(0, 4, b"next", 1), 256);
    jobs.push(page_job);

    let mut reached_sync = false;
    commit_jobs(&fixture.node, &mut jobs, MAX_PAYLOAD_BYTES, |guard| {
        reached_sync = true;
        assert_eq!(guard.log_chunks.as_ref().unwrap().native_anchor_commits(), 2);
        assert!(receivers.iter().all(|receive| {
            matches!(receive.try_recv(), Err(mpsc::TryRecvError::Empty))
        }));
        finish_deferred_journal(guard)
    });
    assert!(reached_sync);
    for receive in receivers {
        assert!(matches!(
            receive.recv_timeout(Duration::from_secs(5)).unwrap(),
            Ok(ReplicaReply::LogOp(reply)) if reply.sealed && reply.durable_length == 4
        ));
    }
    assert!(matches!(
        page_reply.recv_timeout(Duration::from_secs(5)).unwrap(),
        Ok(ReplicaReply::Applied)
    ));
}

#[test]
fn native_batch_sync_allows_committed_probes_and_fences_pending_creates() {
    use crate::cluster::log_chunk_store::LogChunkStore;
    use crate::cluster::log_op::{LogOpRequest, FLAG_CREATE_SEALED};

    for (count, sync_fails, ready_fails) in [
        (1, false, false), (1, true, false), (1, false, true),
        (2, false, false), (2, true, false), (2, false, true),
    ] {
        let fixture = Fixture::new();
        let mut guard = fixture.node.lock().unwrap();
        let mut store = LogChunkStore::open(fixture.path.parent().unwrap()).unwrap();
        store.set_publication_writes(true);
        let root = store.apply(&LogOpRequest::storage_probe()).unwrap().storage_incarnation().unwrap();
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
        guard.log_chunks = Some(store);
        let health = Arc::clone(&guard.health);
        let mut jobs = [12, 13].map(|chunk| job(ReplicaRequest::LogOp(create(chunk)), 256).0);
        let jobs = &mut jobs[..count];
        let result = apply_jobs(&fixture.node, guard, jobs, MAX_PAYLOAD_BYTES, &health, |path| {
            let mut guard = fixture.node.try_lock().expect("directory sync holds the replica lock");
            let store = guard.log_chunks.as_mut().unwrap();
            assert!(store.apply(&probe(11)).unwrap().sealed);
            assert!(store.apply(&probe(12)).is_err());
            assert!(store.apply(&create(12)).unwrap_err().to_string().contains("synchronizing"));
            if sync_fails {
                return Err(std::io::Error::other("injected directory sync failure"));
            }
            crate::log_chunk::sync_log_directory(path)
        }, |ready, timings| {
            let mut guard = fixture.node.try_lock().expect("ready sync holds the replica lock");
            let store = guard.log_chunks.as_mut().unwrap();
            assert_eq!(store.apply(&LogOpRequest::storage_probe()).unwrap().storage_incarnation(), Some(root));
            assert!(store.apply(&probe(11)).unwrap().sealed);
            assert!(store.apply(&probe(12)).is_err());
            assert!(store.apply(&create(12)).unwrap_err().to_string().contains("synchronizing"));
            assert!(store.apply(&create(14)).unwrap_err().to_string().contains("ownership is syncing"));
            drop(guard);
            if ready_fails {
                return Err(std::io::Error::other("injected ready sync failure"));
            }
            ready.sync_with_timings(timings)
        });
        if sync_fails || ready_fails {
            assert!(result.is_err());
            assert!(health.failed());
            assert!(jobs.iter().all(|job| job.result.is_none()));
        } else {
            let mut guard = result.unwrap();
            assert!(jobs.iter().all(|job| matches!(
                &job.result, Some(Ok(ReplicaReply::LogOp(reply))) if reply.sealed
            )));
            assert!(guard.log_chunks.as_mut().unwrap().apply(&probe(12)).unwrap().sealed);
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "release-mode filesystem comparison for ownership batching"]
fn measure_queued_native_create_amplification() {
    use crate::cluster::log_chunk_store::LogChunkStore;
    use crate::cluster::log_op::{LogOpRequest, FLAG_CREATE_SEALED};
    use std::time::Instant;

    const CREATES: u64 = 128;
    const BODY_LEN: usize = 4096;
    let physical_writes = || -> u64 {
        std::fs::read_to_string("/proc/self/io")
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("write_bytes:"))
            .unwrap()
            .trim()
            .parse()
            .unwrap()
    };
    for width in [1, 4, 16] {
        let fixture = Fixture::new();
        let root = {
            let mut guard = fixture.node.lock().unwrap();
            let mut store = LogChunkStore::open(fixture.path.parent().unwrap()).unwrap();
            store.set_publication_writes(true);
            let root = store.apply(&LogOpRequest::storage_probe()).unwrap().storage_incarnation();
            guard.log_chunks = Some(store);
            root.unwrap()
        };
        let block = crate::cluster::benchmark_block_io::BlockWriteSample::start(
            fixture.path.parent().unwrap(),
        );
        let before = physical_writes();
        let start = Instant::now();
        for first in (1..=CREATES).step_by(width) {
            let mut jobs = Vec::with_capacity(width);
            let mut receivers = Vec::with_capacity(width);
            for chunk in first..first + width as u64 {
                let mut request = LogOpRequest::append_published(
                    3, chunk, 1, 9, 0, vec![33; BODY_LEN], [3; 16], BODY_LEN as u64, [7; 16],
                ).for_storage(root, [7; 16]);
                request.flags = FLAG_CREATE_SEALED;
                let (job, receiver) = job(ReplicaRequest::LogOp(request), BODY_LEN + 256);
                jobs.push(job);
                receivers.push(receiver);
            }
            commit_jobs(&fixture.node, &mut jobs, MAX_PAYLOAD_BYTES, finish_deferred_journal);
            for receiver in receivers {
                assert!(matches!(
                    receiver.recv_timeout(Duration::from_secs(5)).unwrap(),
                    Ok(ReplicaReply::LogOp(reply)) if reply.sealed && reply.durable_length == BODY_LEN as u64
                ));
            }
        }
        let elapsed = start.elapsed();
        let physical = physical_writes() - before;
        if let Some(sample) = block {
            let sectors = sample.written_sectors();
            let written = sectors.checked_mul(512).expect("block device write count overflow");
            println!(
                "NATIVE_CREATE_BLOCK width={width} creates={CREATES} sectors_written={sectors} device_write_bytes={written} logical_bytes={}",
                CREATES * BODY_LEN as u64,
            );
        }
        let commits = fixture.node.lock().unwrap().log_chunks.as_ref().unwrap().native_anchor_commits();
        assert_eq!(commits, 2 * CREATES as usize / width);
        println!(
            "NATIVE_CREATE_IO width={width} creates={CREATES} physical_B={physical} elapsed_us={} anchor_commits={commits}",
            elapsed.as_micros(),
        );
    }
}

#[test]
fn shared_sync_preserves_order_batch_digests_refusals_and_recovery() {
    let fixture = Fixture::new();
    base(&fixture);
    let before = fixture
        .node
        .lock()
        .unwrap()
        .journal
        .as_ref()
        .unwrap()
        .sync_count();
    let mut jobs = Vec::new();
    let mut receivers = Vec::new();
    let requests = [
        ReplicaRequest::WriteChunkBatchIfSequence {
            writes: vec![
                ConditionalChunkWrite {
                    page_id: page(),
                    offset: 4,
                    data: b"one".to_vec(),
                    expected_sequence: 1,
                },
                ConditionalChunkWrite {
                    page_id: page(),
                    offset: 7,
                    data: b"two".to_vec(),
                    expected_sequence: 2,
                },
            ],
        },
        ReplicaRequest::WriteChunkBatchIfSequenceDigest {
            writes: vec![ConditionalChunkWrite {
                page_id: page(),
                offset: 10,
                data: b"last".to_vec(),
                expected_sequence: 3,
            }],
        },
        write(0, 14, b"bad", 1),
        write(1, 0, b"other", 0),
    ];
    for request in requests {
        let (job, receive) = job(request, 256);
        jobs.push(job);
        receivers.push(receive);
    }
    commit_jobs(&fixture.node, &mut jobs, MAX_PAYLOAD_BYTES, |guard| {
        assert_eq!(guard.journal.as_ref().unwrap().sync_count(), before);
        for receive in &receivers {
            assert!(
                matches!(receive.try_recv(), Err(mpsc::TryRecvError::Empty)),
                "reply escaped before sync"
            );
        }
        finish_deferred_journal(guard)
    });
    let results = receivers
        .iter()
        .map(|rx| rx.recv_timeout(Duration::from_secs(5)).unwrap())
        .collect::<Vec<_>>();
    assert!(matches!(results[0], Ok(ReplicaReply::Applied)));
    assert!(
        matches!(&results[1], Ok(ReplicaReply::Digests(values)) if values.len() == 1 && values[0].0 == 4 && values[0].1 == 4)
    );
    assert!(matches!(
        results[2],
        Err(ObjectError::PreconditionFailed(_))
    ));
    assert!(matches!(results[3], Ok(ReplicaReply::Applied)));
    {
        let mut guard = fixture.node.lock().unwrap();
        assert_eq!(guard.journal.as_ref().unwrap().sync_count(), before + 1);
        assert_eq!(guard.used_bytes.get(), 19);
        guard.journal = None;
    }
    let mut recovered = MatrixReplicaService::new();
    recovered.set_keep_ec_sidecar(false);
    drop(ReplicaJournal::open(&fixture.path, &mut recovered).unwrap());
    assert_eq!(
        recovered.read_chunk(&page(), 0, 14).unwrap().data,
        b"baseonetwolast"
    );
    assert_eq!(recovered.head_chunk(&page()).unwrap().write_sequence, 4);
    let mut second = page();
    second.page_index = 1;
    assert_eq!(recovered.read_chunk(&second, 0, 5).unwrap().data, b"other");
}

#[test]
fn shared_sync_failure_releases_no_successes_and_fences_later_reads() {
    let fixture = Fixture::new();
    base(&fixture);
    let mut jobs = Vec::new();
    let mut receivers = Vec::new();
    for request in [write(0, 4, b"tail", 1), write(0, 8, b"more", 2)] {
        let (job, receive) = job(request, 128);
        jobs.push(job);
        receivers.push(receive);
    }
    commit_jobs(&fixture.node, &mut jobs, MAX_PAYLOAD_BYTES, |_| {
        assert!(receivers
            .iter()
            .all(|rx| matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty))));
        Err(ObjectError::Corruption(
            "injected synchronization failure".into(),
        ))
    });
    for receive in receivers {
        assert!(matches!(
            receive.recv_timeout(Duration::from_secs(5)).unwrap(),
            Err(ObjectError::Corruption(_))
        ));
    }
    assert!(fixture.node.lock().unwrap().health.failed());
    assert!(fixture.request(ReplicaRequest::Ping).is_err());
}

#[test]
fn shared_sync_append_failure_does_not_flush_or_ack_a_failed_group() {
    let fixture = Fixture::new();
    base(&fixture);
    let disk = std::fs::read(&fixture.path).unwrap();
    fixture.node.lock().unwrap().journal =
        Some(Box::new(ReplicaJournal::read_only_for_test(&fixture.path)));
    let (first, first_reply) = job(write(0, 4, b"tail", 1), 128);
    let (second, second_reply) = job(write(1, 0, b"other", 0), 128);
    commit_jobs(
        &fixture.node,
        &mut vec![first, second],
        MAX_PAYLOAD_BYTES,
        |_| panic!("failed group must not synchronize or checkpoint"),
    );
    for reply in [first_reply, second_reply] {
        assert!(matches!(
            reply.recv_timeout(Duration::from_secs(5)).unwrap(),
            Err(ObjectError::Corruption(_))
        ));
    }
    assert!(fixture.node.lock().unwrap().health.failed());
    assert_eq!(std::fs::read(&fixture.path).unwrap(), disk);
}

#[test]
fn shared_sync_refused_requests_do_not_force_a_journal_sync() {
    let fixture = Fixture::new();
    base(&fixture);
    let before = fixture
        .node
        .lock()
        .unwrap()
        .journal
        .as_ref()
        .unwrap()
        .sync_count();
    let (request, receive) = job(write(0, 4, b"stale", 0), 128);
    commit_jobs(&fixture.node, &mut vec![request], MAX_PAYLOAD_BYTES, |_| {
        panic!("refused request must not sync")
    });
    assert!(matches!(
        receive.recv_timeout(Duration::from_secs(5)).unwrap(),
        Err(ObjectError::PreconditionFailed(_))
    ));
    assert_eq!(
        fixture
            .node
            .lock()
            .unwrap()
            .journal
            .as_ref()
            .unwrap()
            .sync_count(),
        before
    );
}

#[test]
fn shared_sync_groups_bound_request_count_and_payload_bytes() {
    for (count, weight, limit, expected_syncs) in [(70, 1, MAX_PAYLOAD_BYTES, 2), (4, 600, 1024, 4)]
    {
        let fixture = Fixture::new();
        fixture.node.lock().unwrap().max_pages = 100;
        let (send, receive) = mpsc::sync_channel(count);
        let mut replies = Vec::new();
        for index in 0..count {
            let (request, reply) = job(write(index as u64, 0, b"data", 0), weight);
            send.send(request).unwrap();
            replies.push(reply);
        }
        drop(send);
        run(receive, Arc::clone(&fixture.node), Arc::default(), limit);
        for reply in replies {
            assert!(reply.recv_timeout(Duration::from_secs(5)).unwrap().is_ok());
        }
        assert_eq!(
            fixture
                .node
                .lock()
                .unwrap()
                .journal
                .as_ref()
                .unwrap()
                .sync_count(),
            expected_syncs
        );
    }
}

#[test]
fn shared_sync_idle_worker_completes_one_request_and_joins() {
    let fixture = Fixture::new();
    let committer = Committer::start(Arc::clone(&fixture.node), MAX_PAYLOAD_BYTES).unwrap();
    assert!(committer.request(write(0, 0, b"data", 0), 128).is_ok());
    drop(committer);
    assert_eq!(
        fixture
            .node
            .lock()
            .unwrap()
            .journal
            .as_ref()
            .unwrap()
            .sync_count(),
        1
    );
}

#[test]
fn shared_sync_counts_mutations_inside_each_request_batch() {
    let fixture = Fixture::new();
    fixture.node.lock().unwrap().max_pages = 100;
    let (send, receive) = mpsc::sync_channel(3);
    let mut replies = Vec::new();
    for batch in 0..3 {
        let writes = (0..32)
            .map(|index| {
                let mut page_id = page();
                page_id.page_index = batch * 32 + index;
                ConditionalChunkWrite {
                    page_id,
                    offset: 0,
                    data: b"data".to_vec(),
                    expected_sequence: 0,
                }
            })
            .collect();
        let (request, reply) = job(ReplicaRequest::WriteChunkBatchIfSequence { writes }, 2048);
        send.send(request).unwrap();
        replies.push(reply);
    }
    drop(send);
    run(receive, Arc::clone(&fixture.node), Arc::default(), MAX_PAYLOAD_BYTES);
    for reply in replies {
        assert!(reply.recv_timeout(Duration::from_secs(5)).unwrap().is_ok());
    }
    let guard = fixture.node.lock().unwrap();
    assert_eq!(guard.journal.as_ref().unwrap().sync_count(), 2);
    assert_eq!(guard.service.page_count(), 96);
}

#[test]
fn shared_sync_failed_service_cannot_publish_a_checkpoint() {
    let fixture = Fixture::new();
    base(&fixture);
    let disk = std::fs::read(&fixture.path).unwrap();
    let mut guard = fixture.node.lock().unwrap();
    let before = guard.journal.as_ref().unwrap().sync_count();
    guard
        .service
        .write_chunk(page(), 4, b"unjournaled")
        .unwrap();
    guard.journal_checkpoint_after_bytes = 1;
    guard.health.fail();
    assert!(finish_deferred_journal(&mut guard).is_err());
    assert_eq!(guard.journal.as_ref().unwrap().sync_count(), before);
    drop(guard);
    assert_eq!(std::fs::read(&fixture.path).unwrap(), disk);
}

#[test]
fn shared_sync_busy_service_does_not_block_server_startup_shutdown() {
    let fixture = Fixture::new();
    let path = fixture.path.with_file_name("shutdown.journal");
    let server =
        ReplicaNodeServer::bind_with_journal("127.0.0.1:0", ReplicaNodeOptions::default(), &path)
            .unwrap();
    let state = Arc::clone(&server.replica);
    let stop = server.shutdown_handle();
    let guard = state.lock().unwrap();
    let (send, receive) = mpsc::sync_channel(1);
    let worker = std::thread::spawn(move || {
        let result = server.serve();
        send.send(()).unwrap();
        result
    });
    stop.stop();
    let finished = receive.recv_timeout(Duration::from_secs(5)).is_ok();
    drop(guard);
    worker.join().unwrap().unwrap();
    assert!(
        finished,
        "journal worker startup or shutdown waited for service state"
    );
}

#[test]
fn shared_sync_concurrent_conditional_requests_have_one_durable_winner() {
    let fixture = Fixture::new();
    base(&fixture);
    let before = fixture
        .node
        .lock()
        .unwrap()
        .journal
        .as_ref()
        .unwrap()
        .sync_count();
    let committer = Committer::start(Arc::clone(&fixture.node), MAX_PAYLOAD_BYTES).unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(17));
    let (done, results) = mpsc::channel();
    let mut workers = Vec::new();
    for _ in 0..16 {
        let committer = Arc::clone(&committer);
        let barrier = Arc::clone(&barrier);
        let done = done.clone();
        workers.push(std::thread::spawn(move || {
            barrier.wait();
            done.send(committer.request(write(0, 4, b"ok", 1), 128))
                .unwrap();
        }));
    }
    drop(done);
    barrier.wait();
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let values = (0..16)
        .map(|_| {
            results
                .recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()))
                .expect("conditional requests stalled")
        })
        .collect::<Vec<_>>();
    for worker in workers {
        worker.join().unwrap();
    }
    assert_eq!(values.iter().filter(|value| value.is_ok()).count(), 1);
    assert_eq!(
        values
            .iter()
            .filter(|value| matches!(value, Err(ObjectError::PreconditionFailed(_))))
            .count(),
        15
    );
    assert_eq!(committer.offered_requests.load(Ordering::Acquire), 0);
    let guard = fixture.node.lock().unwrap();
    assert_eq!(guard.journal.as_ref().unwrap().sync_count(), before + 1);
    assert_eq!(
        guard.service.read_chunk(&page(), 0, 6).unwrap().data,
        b"baseok"
    );
    assert_eq!(guard.service.head_chunk(&page()).unwrap().write_sequence, 2);
}

#[test]
fn shared_sync_idle_path_refuses_failed_persistence() {
    let fixture = Fixture::new();
    base(&fixture);
    let disk = std::fs::read(&fixture.path).unwrap();
    let committer = Committer::start(Arc::clone(&fixture.node), MAX_PAYLOAD_BYTES).unwrap();
    fixture.node.lock().unwrap().journal =
        Some(Box::new(ReplicaJournal::read_only_for_test(&fixture.path)));
    assert!(matches!(
        committer.request(write(0, 4, b"tail", 1), 128),
        Err(ObjectError::Corruption(_))
    ));
    assert!(fixture.node.lock().unwrap().health.failed());
    assert_eq!(committer.offered_requests.load(Ordering::Acquire), 0);
    assert!(fixture.request(ReplicaRequest::Ping).is_err());
    assert_eq!(std::fs::read(&fixture.path).unwrap(), disk);
}

#[test]
fn shared_sync_stopped_worker_prevents_idle_writes() {
    let fixture = Fixture::new();
    base(&fixture);
    let disk = std::fs::read(&fixture.path).unwrap();
    let mut committer = match Arc::try_unwrap(
        Committer::start(Arc::clone(&fixture.node), MAX_PAYLOAD_BYTES).unwrap(),
    ) {
        Ok(committer) => committer,
        Err(_) => panic!("unexpected committer owner"),
    };
    let (closed_sender, closed_receiver) = mpsc::sync_channel(0);
    drop(closed_receiver);
    drop(committer.sender.replace(closed_sender));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !committer.worker.as_ref().unwrap().is_finished() {
        assert!(
            std::time::Instant::now() < deadline,
            "journal worker did not stop"
        );
        std::thread::yield_now();
    }
    assert!(matches!(
        committer.request(write(0, 4, b"tail", 1), 128),
        Err(ObjectError::Corruption(_))
    ));
    assert!(fixture.node.lock().unwrap().health.failed());
    assert!(fixture.request(ReplicaRequest::Ping).is_err());
    assert_eq!(std::fs::read(&fixture.path).unwrap(), disk);
}

#[cfg(target_os = "linux")]
#[test]
fn shared_sync_includes_requests_offered_while_waiting_for_replica_lock() {
    let fixture = Fixture::new();
    let guard = fixture.node.lock().unwrap();
    let before = guard.journal.as_ref().unwrap().sync_count();
    let (send, receive) = mpsc::sync_channel(8);
    let (first, first_reply) = job(write(0, 0, b"data", 0), 128);
    send.send(first).unwrap();
    let node = Arc::clone(&fixture.node);
    let (started, thread_id) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        let tid = std::fs::read_link("/proc/thread-self").unwrap();
        started.send(tid.file_name().unwrap().to_owned()).unwrap();
        run(receive, node, Arc::default(), MAX_PAYLOAD_BYTES);
    });
    let tid = thread_id.recv_timeout(Duration::from_secs(5)).unwrap();
    let wait_path = std::path::Path::new("/proc/self/task")
        .join(tid)
        .join("wchan");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    // The first request is already queued and no producer is contending on the
    // channel. Its worker can only park here waiting for the held replica lock.
    while !std::fs::read_to_string(&wait_path)
        .unwrap()
        .contains("futex")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "worker did not wait for replica lock"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let mut replies = vec![first_reply];
    for index in 1..4 {
        let (request, reply) = job(write(index, 0, b"data", 0), 128);
        send.send(request).unwrap();
        replies.push(reply);
    }
    drop(send);
    assert!(replies
        .iter()
        .all(|reply| matches!(reply.try_recv(), Err(mpsc::TryRecvError::Empty))));
    assert_eq!(guard.journal.as_ref().unwrap().sync_count(), before);
    drop(guard);
    for reply in replies {
        assert!(matches!(
            reply.recv_timeout(Duration::from_secs(5)).unwrap(),
            Ok(ReplicaReply::Applied)
        ));
    }
    worker.join().unwrap();
    {
        let mut guard = fixture.node.lock().unwrap();
        assert_eq!(guard.journal.as_ref().unwrap().sync_count(), before + 1);
        guard.journal = None;
    }
    let mut recovered = MatrixReplicaService::new();
    recovered.set_keep_ec_sidecar(false);
    drop(ReplicaJournal::open(&fixture.path, &mut recovered).unwrap());
    for index in 0..4 {
        let mut key = page();
        key.page_index = index;
        assert_eq!(recovered.read_chunk(&key, 0, 4).unwrap().data, b"data");
        assert_eq!(recovered.head_chunk(&key).unwrap().write_sequence, 1);
    }
}

#[test]
fn shared_sync_offered_backlog_fails_without_mutation() {
    let fixture = Fixture::new();
    base(&fixture);
    let committer = Committer::start(Arc::clone(&fixture.node), MAX_PAYLOAD_BYTES).unwrap();
    let guard = fixture.node.lock().unwrap();
    let before = guard.journal.as_ref().unwrap().sync_count();
    let (done, results) = mpsc::channel();
    let mut workers = Vec::new();
    for _ in 0..16 {
        let committer = Arc::clone(&committer);
        let done = done.clone();
        workers.push(std::thread::spawn(move || {
            done.send(committer.request(write(0, 4, b"tail", 1), 128))
                .unwrap();
        }));
    }
    drop(done);
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while committer.offered_requests.load(Ordering::Acquire) != 16
        && std::time::Instant::now() < deadline
    {
        std::thread::yield_now();
    }
    let all_offered = committer.offered_requests.load(Ordering::Acquire) == 16;
    guard.health.fail();
    drop(guard);
    assert!(all_offered, "request executors did not offer their backlog");
    for _ in 0..16 {
        assert!(matches!(
            results
                .recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()))
                .expect("failed backlog stalled"),
            Err(ObjectError::Corruption(_))
        ));
    }
    for worker in workers {
        worker.join().unwrap();
    }
    assert_eq!(committer.offered_requests.load(Ordering::Acquire), 0);
    let guard = fixture.node.lock().unwrap();
    assert_eq!(guard.journal.as_ref().unwrap().sync_count(), before);
    assert_eq!(
        guard.service.read_chunk(&page(), 0, 4).unwrap().data,
        b"base"
    );
    assert_eq!(guard.service.head_chunk(&page()).unwrap().write_sequence, 1);
    drop(guard);
    assert!(fixture.request(ReplicaRequest::Ping).is_err());
}

#[test]
fn shared_sync_deferred_admission_groups_more_jobs_than_executors() {
    let fixture = Fixture::new();
    base(&fixture);
    let mut guard = fixture.node.lock().unwrap();
    guard.max_pages = 17;
    let before = guard.journal.as_ref().unwrap().sync_count();
    let committer =
        Committer::start_with_deferred(Arc::clone(&fixture.node), MAX_PAYLOAD_BYTES, true).unwrap();
    let mut receivers = Vec::new();
    for index in 1..=16 {
        let (send, receive) = mpsc::sync_channel(1);
        let offers = Arc::clone(&committer.offered_requests);
        // A single producer can offer all sixteen while the replica lock is busy.
        committer.submit(
            write(index, 0, b"data", 0),
            256,
            ReplyTarget::TestCallback(Box::new(move |result| {
                if index == 16 {
                    assert_eq!(offers.load(Ordering::Acquire), 0);
                }
                let _ = send.send(result);
            })),
        );
        receivers.push(receive);
    }
    assert_eq!(committer.offered_requests.load(Ordering::Acquire), 16);
    for receive in &receivers {
        assert!(matches!(receive.try_recv(), Err(mpsc::TryRecvError::Empty)));
    }
    drop(guard);
    for receive in receivers {
        assert!(matches!(
            receive.recv_timeout(Duration::from_secs(5)).unwrap(),
            Ok(ReplicaReply::Applied)
        ));
    }
    drop(committer);
    let mut guard = fixture.node.lock().unwrap();
    assert_eq!(guard.journal.as_ref().unwrap().sync_count(), before + 1);
    guard.journal = None;
    drop(guard);
    let mut recovered = MatrixReplicaService::new();
    recovered.set_keep_ec_sidecar(false);
    drop(ReplicaJournal::open(&fixture.path, &mut recovered).unwrap());
    for index in 1..=16 {
        let mut id = page();
        id.page_index = index;
        assert_eq!(recovered.read_chunk(&id, 0, 4).unwrap().data, b"data");
    }
}

#[test]
fn shared_sync_deferred_callback_waits_for_sync_and_observes_failure() {
    let fixture = Fixture::new();
    base(&fixture);
    let (send, receive) = mpsc::sync_channel(1);
    let mut jobs = vec![Job {
        request: Some(write(0, 4, b"tail", 1)),
        result: None,
        wire_bytes: 256,
        reply: ReplyTarget::TestCallback(Box::new(move |result| {
            let _ = send.send(result);
        })),
        offer: None,
        coalescing_deadline: None,
        offered_at: None,
        batch_admission: None,
    }];
    commit_jobs(&fixture.node, &mut jobs, MAX_PAYLOAD_BYTES, |_| {
        assert!(matches!(receive.try_recv(), Err(mpsc::TryRecvError::Empty)));
        Err(ObjectError::Corruption(
            "injected journal sync failure".into(),
        ))
    });
    assert!(matches!(
        receive.recv_timeout(Duration::from_secs(5)).unwrap(),
        Err(ObjectError::Corruption(_))
    ));
    assert!(fixture.node.lock().unwrap().health.failed());
}
