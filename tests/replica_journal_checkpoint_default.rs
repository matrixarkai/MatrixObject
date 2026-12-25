// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! A standalone single-file chunk journal compacts itself with NO checkpoint setting present.
//!
//! Every process here is started without `MATRIXOBJECT_REPLICA_CHECKPOINT_BYTES`; the default
//! is what is under test.
#![cfg(all(target_os = "linux", feature = "replica-server"))]

mod node_regime;
use matrixobjectstore_rs::cluster::{RemoteReplicaClient, ReplicaClientOptions};
use matrixobjectstore_rs::{ChunkId, PageId};
use node_regime::processes::{self, NodeProcess};
use std::{
    io::Read,
    path::PathBuf,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const SETTING: &str = "MATRIXOBJECT_REPLICA_CHECKPOINT_BYTES";

struct JournalDir(PathBuf);
impl JournalDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(node_regime::run_token("replica-checkpoint-default"));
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
fn start(journal: &std::path::Path, max_pages: &str) -> NodeProcess {
    let mut environment = vec![
        ("MATRIXOBJECT_REPLICA_ADDR", "127.0.0.1:0"),
        ("MATRIXOBJECT_REPLICA_JOURNAL", journal.to_str().unwrap()),
        ("MATRIXOBJECT_REPLICA_MAX_PAGES", max_pages),
        // The single-file layout is one file whose length shows the compaction; the segmented
        // layout keeps data in retained segment files.
        ("MATRIXOBJECT_REPLICA_SEGMENTED_OUTCOMES", "false"),
    ];
    // Measurement only: a smaller interval makes checkpoints fall inside the timed window.
    let measured = std::env::var("MEASURE_CHECKPOINT_BYTES").ok();
    if let Some(bytes) = &measured {
        environment.push((SETTING, bytes.as_str()));
    }
    let node = processes::start_without_env(env!("CARGO_BIN_EXE_chunkserver"), &environment, &[SETTING]);
    assert!(node.startup_line.contains("storage="), "{}", node.startup_line);
    node
}
fn client(node: &NodeProcess) -> RemoteReplicaClient {
    RemoteReplicaClient::connect(&node.endpoint, &ReplicaClientOptions::default()).unwrap()
}
fn stop(node: &mut NodeProcess) {
    node.child.kill().unwrap();
    assert!(processes::reap_within(&mut node.child, Duration::from_secs(5)).is_some());
}

#[test]
fn a_journal_with_no_setting_compacts_itself_and_recovers_after_a_restart() {
    let directory = JournalDir::new();
    let journal = directory.file();
    let mut node = start(&journal, "65536");
    let mut api = client(&node);
    // 96 MiB of outcomes over 8 pages: past the default 64 MiB interval. Without compaction the
    // journal holds all of it; with it, only the live image plus what followed the checkpoint.
    let rounds = 12u8;
    for round in 0..rounds {
        for index in 0..8u64 {
            api.write_chunk(page(index), 0, &vec![round + 1; 1024 * 1024]).unwrap();
        }
    }
    let length = std::fs::metadata(&journal).unwrap().len();
    assert!(length < 64 * 1024 * 1024, "the journal was never compacted: {length} bytes");
    drop(api);
    stop(&mut node);

    let mut node = start(&journal, "65536");
    let mut api = client(&node);
    for index in 0..8u64 {
        let read = api.read_chunk(&page(index), 0, 1024 * 1024).unwrap();
        assert!(read.data.iter().all(|byte| *byte == rounds), "page {index} lost its last write");
        assert_eq!(read.write_sequence, rounds as u64);
    }
    assert!(std::fs::metadata(&journal).unwrap().len() < 64 * 1024 * 1024);
    drop(api);
    stop(&mut node);
}

#[test]
fn a_journal_checkpoint_interval_out_of_range_or_without_a_journal_is_refused_before_serving() {
    let directory = JournalDir::new();
    let journal = directory.file();
    for (value, with_journal, expected) in [
        ("0", true, "interval of 1024..536870912 bytes"),
        ("1023", true, "interval of 1024..536870912 bytes"),
        ("536870913", true, "interval of 1024..536870912 bytes"),
        ("4096", false, "require standalone journal storage"),
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_chunkserver"));
        command.env("MATRIXOBJECT_REPLICA_ADDR", "127.0.0.1:0").env(SETTING, value);
        if with_journal {
            command.env("MATRIXOBJECT_REPLICA_JOURNAL", &journal).env("MATRIXOBJECT_REPLICA_SEGMENTED_OUTCOMES", "false");
        }
        let mut child = command.stdout(Stdio::null()).stderr(Stdio::piped()).spawn().unwrap();
        let status = processes::reap_within(&mut child, Duration::from_secs(10));
        if status.is_none() {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("a checkpoint interval of {value} started a chunk server");
        }
        assert_eq!(status, Some(2), "{value}");
        let mut error = String::new();
        child.stderr.take().unwrap().read_to_string(&mut error).unwrap();
        assert!(error.contains(expected), "{value}: {error}");
        let _ = std::fs::remove_file(&journal);
    }
}

/// `cargo test --release --all-features --test replica_journal_checkpoint_default -- --ignored --nocapture`
///
/// Time 4 KiB appends to new pages on a journal node with the default interval, per corpus size
/// (`MEASURE_CORPORA=1000,100000` picks others; `MEASURE_CHECKPOINT_BYTES` sets a smaller
/// interval so checkpoints fall inside the timed window).
#[test]
#[ignore = "latency measurement"]
fn measure_append_latency_by_corpus_size() {
    let corpora = std::env::var("MEASURE_CORPORA").unwrap_or_else(|_| "1000,10000".into());
    for corpus in corpora.split(',').map(|n| n.parse::<u64>().unwrap()) {
        let directory = JournalDir::new();
        let mut node = start(&directory.file(), "400000");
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
            "corpus={corpus} appends=2000 p50_us={} p99_us={} max_us={}",
            micros[micros.len() / 2],
            micros[micros.len() * 99 / 100],
            micros[micros.len() - 1]
        );
        drop(api);
        stop(&mut node);
    }
}
