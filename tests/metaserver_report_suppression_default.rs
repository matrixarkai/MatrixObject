// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
#![cfg(all(unix, feature = "meta-server", feature = "metadata-consensus"))]
#[allow(dead_code)]
mod node_regime;
use matrixobjectstore_rs::cluster::{MetaClientOptions, RemoteMetaClient};
use node_regime::processes;
use std::{
    io::{BufRead, BufReader},
    net::TcpListener,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

/// A one-voter metadata group started WITHOUT any report-suppression or liveness setting.
struct Voter {
    state: PathBuf,
    raft: String,
    child: Option<Child>,
    endpoint: String,
    /// Extra settings for the next `start` (the opt-out, in the measurement).
    extra: Vec<(&'static str, &'static str)>,
}
impl Voter {
    fn new(label: &str) -> Self {
        let state = std::env::temp_dir().join(format!("metaserver-{label}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&state);
        std::fs::create_dir_all(&state).unwrap();
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        Self { state, raft: format!("1@127.0.0.1:{port}"), child: None, endpoint: String::new(), // Leader liveness (also the default) decides expiry without the TTL/3 keepalive; this file
            // is about the report-suppression path, so it keeps the replicated stamp.
            extra: vec![("MATRIXOBJECT_METASERVER_LEADER_LIVENESS", "0")] }
    }
    /// `ttl` is `None` for the built-in default.
    fn start(&mut self, ttl: Option<&str>) {
        let mut command = Command::new(env!("CARGO_BIN_EXE_metaserver"));
        command
            .env("MATRIXOBJECT_METASERVER_ADDR", "127.0.0.1:0")
            .env("MATRIXOBJECT_METASERVER_RAFT_PEERS", &self.raft)
            .env("MATRIXOBJECT_METASERVER_RAFT_NODE_ID", "1")
            .env("MATRIXOBJECT_METASERVER_RAFT_STATE_DIR", &self.state)
            .env("MATRIXOBJECT_METASERVER_RAFT_TIMEOUT_MS", "3000")
            .env("MATRIXOBJECT_METASERVER_DATA_ROSTER", "chunk-1@127.0.0.1:9100@rack")
            .env_remove("MATRIXOBJECT_METASERVER_SUPPRESS_UNCHANGED_REPORTS")
            .env_remove("MATRIXOBJECT_METASERVER_LEADER_LIVENESS")
            .env_remove("MATRIXOBJECT_METASERVER_HEARTBEAT_TTL_MS")
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        if let Some(ttl) = ttl {
            command.env("MATRIXOBJECT_METASERVER_HEARTBEAT_TTL_MS", ttl);
        }
        for (name, value) in &self.extra {
            command.env(name, value);
        }
        let mut child = command.spawn().unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).unwrap();
        self.endpoint = processes::field(&line, "listening on ").unwrap_or_else(|| panic!("no startup line: {line:?}"));
        self.child = Some(child);
    }
    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            child.kill().unwrap();
            assert!(processes::reap_within(&mut child, Duration::from_secs(5)).is_some());
        }
    }
    fn client(&self) -> RemoteMetaClient {
        let options = MetaClientOptions {
            read_timeout: Duration::from_secs(3),
            write_timeout: Duration::from_secs(3),
            ..Default::default()
        };
        RemoteMetaClient::connect_catalog(&[self.endpoint.clone()], &options).unwrap()
    }
    fn wal(&self) -> PathBuf {
        self.state.join("metadata.peer.wal")
    }
    fn committed(&self) -> u64 {
        std::thread::sleep(Duration::from_millis(400));
        node_regime::checkpoints::committed_index(&self.wal())
    }
}
impl Drop for Voter {
    fn drop(&mut self) {
        self.stop();
        let _ = std::fs::remove_dir_all(&self.state);
    }
}
/// Wait until the leader has committed its own feature entries (it declares the erasure-stripe bit
/// and then raises it), so that a count of log entries taken afterwards counts only what a test
/// itself writes. The wait is on the entry's kind, not on a number of entries.
fn wait_for_group_features(client: &mut RemoteMetaClient) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !client.read_cluster_features().map(|features| features.has(1 << 20)).unwrap_or(false) {
        assert!(Instant::now() < deadline, "the leader never raised the erasure-stripe bit");
        std::thread::sleep(Duration::from_millis(200));
    }
}
/// Report until the one voter is leader and answers.
fn first_report(client: &mut RemoteMetaClient, used: u64) -> matrixobjectstore_rs::cluster::PlacementNodeSummary {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match client.report_chunk_node("chunk-1", "127.0.0.1:9100", used, 1 << 28, true) {
            Ok(node) => return node,
            Err(error) => assert!(Instant::now() < deadline, "the voter never answered: {error}"),
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}
#[test]
fn unchanged_chunk_reports_add_no_raft_entries_with_no_setting_and_the_node_survives_a_restart() {
    let mut voter = Voter::new("suppress-default");
    voter.start(None);
    let mut client = voter.client();
    let first = first_report(&mut client, 100);
    assert!(first.online);
    wait_for_group_features(&mut client);
    let steady = voter.committed();
    for _ in 0..10 {
        std::thread::sleep(Duration::from_millis(200));
        let reply = client.report_chunk_node("chunk-1", "127.0.0.1:9100", 101, 1 << 28, true).unwrap();
        assert_eq!(reply.last_heartbeat_ms, first.last_heartbeat_ms, "an unchanged report advanced the replicated stamp");
    }
    assert_eq!(voter.committed(), steady, "unchanged reports appended Raft entries");
    // Past a third of the default 15 s TTL the keepalive is replicated.
    std::thread::sleep(Duration::from_millis(3400));
    let refreshed = client.report_chunk_node("chunk-1", "127.0.0.1:9100", 100, 1 << 28, true).unwrap();
    assert!(refreshed.last_heartbeat_ms > first.last_heartbeat_ms);
    assert!(voter.committed() > steady, "the keepalive was not replicated");
    // A change beyond 1% of capacity is replicated at once.
    let before = voter.committed();
    let used = 100 + (1u64 << 28) / 20;
    assert_eq!(client.report_chunk_node("chunk-1", "127.0.0.1:9100", used, 1 << 28, true).unwrap().used_bytes, used);
    assert!(voter.committed() > before, "a real change was not replicated");
    // Restart: the node and its replicated report are still there, and unchanged reports stay free.
    drop(client);
    voter.stop();
    voter.start(None);
    let mut client = voter.client();
    let again = first_report(&mut client, used);
    assert!(again.online && again.used_bytes == used);
    let steady = voter.committed();
    // A freshly elected leader may add one entry of its own; twenty unsuppressed reports would add twenty.
    for _ in 0..20 {
        std::thread::sleep(Duration::from_millis(100));
        client.report_chunk_node("chunk-1", "127.0.0.1:9100", used, 1 << 28, true).unwrap();
    }
    let added = voter.committed() - steady;
    assert!(added <= 1, "unchanged reports appended {added} Raft entries after a restart");
}

/// `cargo test --all-features --test metaserver_report_suppression_default -- --ignored --nocapture`
///
/// 3000 unchanged reports from one node: Raft entries added and the report round-trip, with the
/// default and with the opt-out.
#[test]
#[ignore = "measurement"]
fn measure_entries_and_latency_of_unchanged_reports() {
    for (label, opt_out) in [("default", false), ("opt-out =0", true)] {
        let mut voter = Voter::new("suppress-measure");
        if opt_out {
            voter.extra.push(("MATRIXOBJECT_METASERVER_SUPPRESS_UNCHANGED_REPORTS", "0"));
        }
        voter.start(None);
        let mut client = voter.client();
        first_report(&mut client, 100);
        let before = voter.committed();
        let mut micros = Vec::new();
        for _ in 0..3000 {
            let started = Instant::now();
            client.report_chunk_node("chunk-1", "127.0.0.1:9100", 100, 1 << 28, true).unwrap();
            micros.push(started.elapsed().as_micros() as u64);
        }
        micros.sort_unstable();
        println!(
            "{label}: entries added={} p50_us={} p99_us={} max_us={}",
            voter.committed() - before,
            micros[micros.len() / 2],
            micros[micros.len() * 99 / 100],
            micros[micros.len() - 1]
        );
    }
}
