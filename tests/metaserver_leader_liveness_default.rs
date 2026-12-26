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
}
impl Voter {
    fn new(label: &str) -> Self {
        let state = std::env::temp_dir().join(format!("metaserver-{label}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&state);
        std::fs::create_dir_all(&state).unwrap();
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        Self { state, raft: format!("1@127.0.0.1:{port}"), child: None, endpoint: String::new() }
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
fn a_node_that_reports_on_time_costs_no_raft_entry_and_a_silent_one_expires_with_no_setting() {
    let mut voter = Voter::new("liveness-default");
    // A short TTL makes the 1/3-TTL keepalive that report suppression alone would still replicate
    // fall inside the window: suppression alone would add an entry about every second.
    voter.start(Some("3000"));
    let mut client = voter.client();
    let first = first_report(&mut client, 100);
    assert!(first.online);
    wait_for_group_features(&mut client);
    let steady = voter.committed();
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(9) {
        client.report_chunk_node("chunk-1", "127.0.0.1:9100", 100, 1 << 28, true).unwrap();
        assert!(client.list_placement_nodes().unwrap()[0].online, "a node reporting on time was expired at {:?}", started.elapsed());
        std::thread::sleep(Duration::from_millis(300));
    }
    // The group may add one entry of its own; thirty unsuppressed reports would add thirty.
    let added = voter.committed() - steady;
    assert!(added <= 1, "on-time reports appended {added} Raft entries");
    // A restarted leader gives the node one TTL of grace; it is online at once, then silent.
    drop(client);
    voter.stop();
    voter.start(Some("3000"));
    let mut client = voter.client();
    let deadline = Instant::now() + Duration::from_secs(30);
    let nodes = loop {
        match client.list_placement_nodes() {
            Ok(nodes) => break nodes,
            Err(error) => assert!(Instant::now() < deadline, "no leader after restart: {error}"),
        }
        std::thread::sleep(Duration::from_millis(200));
    };
    assert!(nodes[0].online, "the restarted leader did not give the node its grace period");
    let silent_since = Instant::now();
    loop {
        let nodes = client.list_placement_nodes().unwrap();
        if !nodes[0].online {
            break;
        }
        assert!(silent_since.elapsed() < Duration::from_secs(20), "a silent node never expired");
        std::thread::sleep(Duration::from_millis(300));
    }
}
