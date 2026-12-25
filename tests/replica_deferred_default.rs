// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! The chunk server completes journal requests after the group sync with NO setting present.
//!
//! Every process here is started without `MATRIXOBJECT_REPLICA_DEFERRED_COMPLETION`; the
//! default is what is under test. The single-file journal is pinned because deferred completion
//! already followed the segmented layout; the single-file layout is where the default changes.
#![cfg(all(target_os = "linux", feature = "replica-server"))]

mod node_regime;
use matrixobjectstore_rs::cluster::{RemoteReplicaClient, ReplicaClientOptions};
use matrixobjectstore_rs::{ChunkId, PageId};
use node_regime::processes::{self, NodeProcess};
use std::{path::PathBuf, time::{Duration, Instant}};

const SETTING: &str = "MATRIXOBJECT_REPLICA_DEFERRED_COMPLETION";

struct JournalDir(PathBuf);
impl JournalDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(node_regime::run_token("replica-deferred-default"));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn file(&self) -> PathBuf {
        self.0.join("replica.log")
    }
}
impl Drop for JournalDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn page(index: u64) -> PageId {
    PageId { chunk_id: ChunkId::new(3, 7).unwrap(), page_index: index }
}
fn start(journal: Option<&std::path::Path>, extra: &[(&str, &str)]) -> NodeProcess {
    let mut environment = vec![("MATRIXOBJECT_REPLICA_ADDR", "127.0.0.1:0")];
    if let Some(journal) = journal {
        environment.push(("MATRIXOBJECT_REPLICA_JOURNAL", journal.to_str().unwrap()));
        environment.push(("MATRIXOBJECT_REPLICA_SEGMENTED_OUTCOMES", "false"));
    }
    environment.extend_from_slice(extra);
    processes::start_without_env(env!("CARGO_BIN_EXE_chunkserver"), &environment, &[SETTING])
}
fn client(node: &NodeProcess) -> RemoteReplicaClient {
    RemoteReplicaClient::connect(&node.endpoint, &ReplicaClientOptions::default()).unwrap()
}

#[test]
fn a_single_file_journal_with_no_setting_completes_deferred_and_acknowledged_writes_survive_a_kill() {
    let directory = JournalDir::new();
    let journal = directory.file();
    let node = start(Some(&journal), &[("MATRIXOBJECT_REPLICA_THREADS", "12")]);
    assert!(node.startup_line.contains("storage=journal"), "{}", node.startup_line);
    assert!(node.startup_line.contains("group_commit=true"), "{}", node.startup_line);
    assert!(node.startup_line.contains("deferred_completion=true"), "{}", node.startup_line);
    // Concurrent writers, so requests actually queue into one group.
    std::thread::scope(|scope| {
        for worker in 0..12u64 {
            let node = &node;
            scope.spawn(move || {
                let mut api = client(node);
                for round in 0..20u64 {
                    api.write_chunk(page(worker * 100 + round), 0, format!("w{worker}r{round}").as_bytes()).unwrap();
                }
            });
        }
    });
    drop(node); // NodeProcess kills and reaps this child, without graceful shutdown.

    let node = start(Some(&journal), &[]);
    assert!(node.startup_line.contains("deferred_completion=true"), "{}", node.startup_line);
    let mut api = client(&node);
    for worker in 0..12u64 {
        for round in 0..20u64 {
            let expected = format!("w{worker}r{round}");
            let read = api.read_chunk(&page(worker * 100 + round), 0, expected.len() as u64).unwrap();
            assert_eq!(read.data, expected.as_bytes(), "worker {worker} round {round}");
        }
    }
}

#[test]
fn deferred_completion_can_still_be_turned_off_and_does_not_apply_without_a_journal() {
    let directory = JournalDir::new();
    let node = start(Some(&directory.file()), &[(SETTING, "false")]);
    assert!(node.startup_line.contains("group_commit=true"), "{}", node.startup_line);
    assert!(node.startup_line.contains("deferred_completion=false"), "{}", node.startup_line);
    drop(node);
    let node = start(None, &[]);
    assert!(node.startup_line.contains("storage=memory"), "{}", node.startup_line);
    assert!(node.startup_line.contains("deferred_completion=false"), "{}", node.startup_line);
}

/// `cargo test --all-features --test replica_deferred_default -- --ignored --nocapture`
///
/// Time 4 KiB appends to new pages on a single-file journal node per corpus size
/// (`MEASURE_CORPORA=1000,100000` picks others).
#[test]
#[ignore = "latency measurement"]
fn measure_append_latency_by_corpus_size() {
    let corpora = std::env::var("MEASURE_CORPORA").unwrap_or_else(|_| "1000,10000".into());
    for corpus in corpora.split(',').map(|n| n.parse::<u64>().unwrap()) {
        let directory = JournalDir::new();
        let mut node = start(Some(&directory.file()), &[("MATRIXOBJECT_REPLICA_MAX_PAGES", "400000")]);
        let fill = vec![7u8; 1024];
        let filled = Instant::now();
        std::thread::scope(|scope| {
            let share = corpus / 8;
            for worker in 0..8u64 {
                let (node, fill) = (&node, &fill);
                scope.spawn(move || {
                    let mut api = client(node);
                    let (mut next, end) = (worker * share, (worker + 1) * share);
                    while next < end {
                        let batch: Vec<(PageId, u64, &[u8], u64)> = (next..(next + 8).min(end))
                            .map(|i| (page(i), 0u64, fill.as_slice(), 0u64))
                            .collect();
                        api.write_chunks_if_sequence_pipelined(&batch).unwrap();
                        next += batch.len() as u64;
                    }
                });
            }
        });
        println!("corpus={corpus} filled in {:?}", filled.elapsed());
        let mut api = client(&node);
        let data = vec![9u8; 4096];
        let mut micros = Vec::new();
        for i in 0..2000u64 {
            let started = Instant::now();
            api.write_chunk(page(corpus + i), 0, &data).unwrap();
            micros.push(started.elapsed().as_micros() as u64);
        }
        micros.sort_unstable();
        println!(
            "corpus={corpus} appends=2000 p50_us={} p99_us={} p999_us={} max_us={}",
            micros[micros.len() / 2],
            micros[micros.len() * 99 / 100],
            micros[micros.len() * 999 / 1000],
            micros[micros.len() - 1]
        );
        drop(api);
        node.child.kill().unwrap();
        assert!(processes::reap_within(&mut node.child, Duration::from_secs(5)).is_some());
    }
}
