// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! The chunk server checkpoints its Raft WAL with NO checkpoint setting present.
//!
//! Every process here is started without `MATRIXOBJECT_CHUNK_RAFT_CHECKPOINT_BYTES`; the
//! default is what is under test.
#![cfg(all(target_os = "linux", feature = "chunk-consensus"))]
#[allow(dead_code)]
mod node_regime;
use matrixobjectstore_rs::cluster::{RemoteReplicaClient, ReplicaClientOptions};
use matrixobjectstore_rs::{ChunkId, PageId};
use node_regime::processes::{self, NodeProcess};
use std::{
    io::Read,
    net::TcpListener,
    path::PathBuf,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const SETTING: &str = "MATRIXOBJECT_CHUNK_RAFT_CHECKPOINT_BYTES";

struct Voter {
    state: PathBuf,
    raft: String,
}
impl Voter {
    fn new(label: &str) -> Self {
        let state = std::env::temp_dir().join(format!("chunk-ckpt-default-{label}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&state);
        std::fs::create_dir_all(&state).unwrap();
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        Self { state, raft: format!("1@127.0.0.1:{port}") }
    }
    fn environment(&self, max_pages: &'static str) -> Vec<(&'static str, String)> {
        vec![
            ("MATRIXOBJECT_REPLICA_ADDR", "127.0.0.1:0".into()),
            ("MATRIXOBJECT_REPLICA_MAX_PAGES", max_pages.into()),
            ("MATRIXOBJECT_CHUNK_RAFT_PEERS", self.raft.clone()),
            ("MATRIXOBJECT_CHUNK_RAFT_NODE_ID", "1".into()),
            ("MATRIXOBJECT_CHUNK_RAFT_STATE_DIR", self.state.to_str().unwrap().into()),
            ("MATRIXOBJECT_CHUNK_RAFT_TIMEOUT_MS", "10000".into()),
        ]
        .into_iter()
        // Measurement only: a smaller interval makes checkpoints fall inside the timed window.
        .chain(std::env::var("MEASURE_CHECKPOINT_BYTES").ok().map(|v| (SETTING, v)))
        .collect()
    }
    fn start(&self, max_pages: &'static str) -> NodeProcess {
        let environment = self.environment(max_pages);
        let borrowed: Vec<(&str, &str)> = environment.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let node = processes::start_without_env(env!("CARGO_BIN_EXE_chunkserver"), &borrowed, &[SETTING]);
        assert!(node.startup_line.contains("storage=raft"), "{}", node.startup_line);
        node
    }
    fn wal(&self) -> PathBuf {
        self.state.join("chunk.peer.wal")
    }
}
impl Drop for Voter {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.state);
    }
}

fn client(node: &NodeProcess) -> RemoteReplicaClient {
    let options = ReplicaClientOptions {
        connect_timeout: Duration::from_secs(2),
        read_timeout: Duration::from_secs(20),
        write_timeout: Duration::from_secs(20),
        ..Default::default()
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(mut client) = RemoteReplicaClient::connect(&node.endpoint, &options) {
            if client.ping().is_ok() {
                return client;
            }
        }
        assert!(Instant::now() < deadline, "the voter never became leader");
        std::thread::sleep(Duration::from_millis(50));
    }
}
fn page(index: u64) -> PageId {
    PageId { chunk_id: ChunkId::new(3, 7).unwrap(), page_index: index }
}
fn stop(node: &mut NodeProcess) {
    node.child.kill().unwrap();
    assert!(processes::reap_within(&mut node.child, Duration::from_secs(5)).is_some());
}

#[test]
fn a_chunk_voter_with_no_setting_checkpoints_its_wal_and_recovers_from_it() {
    let voter = Voter::new("default");
    let mut node = voter.start("1024");
    let mut api = client(&node);
    // Past the default interval of 64 MiB of new WAL history: 80 pages of 1 MiB.
    let pages: Vec<Vec<u8>> = (0..80u64).map(|i| vec![i as u8 + 1; 1024 * 1024]).collect();
    for (index, bytes) in pages.iter().enumerate() {
        api.write_chunk(page(index as u64), 0, bytes).unwrap();
    }
    node_regime::checkpoints::wait_for_checkpoint(&voter.wal(), 4);
    node_regime::checkpoints::wait_for_checkpoint_index(&voter.wal(), 1);
    drop(api);
    stop(&mut node);

    // Restart on the same state: recovery starts from the checkpoint, and every page reads back.
    let mut node = voter.start("1024");
    node_regime::checkpoints::wait_for_checkpoint_index(&voter.wal(), 1);
    let mut api = client(&node);
    for (index, bytes) in pages.iter().enumerate() {
        let read = api.read_chunk(&page(index as u64), 0, bytes.len() as u64).unwrap();
        assert!(read.data == *bytes, "page {index} differs after restart");
    }
    drop(api);
    stop(&mut node);
}

#[test]
fn a_chunk_checkpoint_interval_of_zero_or_out_of_range_is_refused_before_serving() {
    for value in ["0", "1023", "134217729"] {
        let voter = Voter::new("refused");
        let mut command = Command::new(env!("CARGO_BIN_EXE_chunkserver"));
        for (name, setting) in voter.environment("1024") {
            command.env(name, setting);
        }
        let mut child = command
            .env(SETTING, value)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let status = processes::reap_within(&mut child, Duration::from_secs(10));
        if status.is_none() {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("a checkpoint interval of {value} started a chunk server");
        }
        assert_eq!(status, Some(2), "{value}");
        let mut error = String::new();
        child.stderr.take().unwrap().read_to_string(&mut error).unwrap();
        assert!(
            error.contains(SETTING) && error.contains("must be from 1024 to 134217728"),
            "{value}: {error}"
        );
    }
}

/// `cargo test --release --all-features --test chunk_raft_checkpoint_default -- --ignored --nocapture`
///
/// Time 4 KiB appends to new pages on a voter with the default checkpoint interval, once with a
/// corpus of 1,000 pages and once with 10,000 (`MEASURE_CORPORA=1000,100000` picks others). A checkpoint whose cost grew with the corpus
/// would show as a rising p99; a flat p50/p99 is the claim.
#[test]
#[ignore = "release-mode latency measurement"]
fn measure_append_latency_at_one_thousand_and_ten_thousand_pages() {
    let corpora = std::env::var("MEASURE_CORPORA").unwrap_or_else(|_| "1000,10000".into());
    for corpus in corpora.split(',').map(|n| n.parse::<u64>().unwrap()) {
        let voter = Voter::new(&format!("measure-{corpus}"));
        let node = voter.start("400000");
        let mut api = client(&node);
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
        let mut node = node;
        stop(&mut node);
    }
}
