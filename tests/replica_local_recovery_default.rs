// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! The chunk server's local recovery profile with NO `MATRIXOBJECT_REPLICA_LOCAL_RECOVERY` present.
//!
//! The default is `peers` when the node has a durable journal and is enrolled with a metadata
//! cluster (repair is then driven from its peers), and `xor` otherwise: a local XOR sidecar is
//! the only recovery a lone node has. `peers` is never the default for a node that has nobody to
//! repair it.
#![cfg(all(target_os = "linux", feature = "replica-server", feature = "meta-server"))]

mod node_regime;
use matrixobjectstore_rs::cluster::{
    PageRepairStatus, RemoteReplicaClient, RemoteReplicaSet, ReplicaClientOptions,
};
use matrixobjectstore_rs::{ChunkId, PageId};
use node_regime::processes::{self, NodeProcess};
use std::{path::PathBuf, time::Duration};

const SETTING: &str = "MATRIXOBJECT_REPLICA_LOCAL_RECOVERY";
/// Nothing listens here: enrolment is configuration, and these tests do not need a metaserver.
const METADATA: &str = "127.0.0.1:1";

struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(node_regime::run_token("replica-local-recovery"));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn page(index: u64) -> PageId {
    PageId { chunk_id: ChunkId::new(3, 7).unwrap(), page_index: index }
}
/// A chunk server without the setting; `journal` and `enrolled` choose the branch under test.
fn start(address: &str, journal: Option<&std::path::Path>, enrolled: Option<&str>, extra: &[(&str, &str)]) -> NodeProcess {
    let mut environment = vec![("MATRIXOBJECT_REPLICA_ADDR", address)];
    if let Some(journal) = journal {
        environment.push(("MATRIXOBJECT_REPLICA_JOURNAL", journal.to_str().unwrap()));
    }
    if let Some(node_id) = enrolled {
        environment.push(("MATRIXOBJECT_CHUNK_NODE_ID", node_id));
        environment.push(("MATRIXOBJECT_CHUNK_METADATA_ENDPOINTS", METADATA));
        environment.push(("MATRIXOBJECT_CHUNK_HEARTBEAT_MS", "60000"));
    }
    environment.extend_from_slice(extra);
    processes::start_without_env(env!("CARGO_BIN_EXE_chunkserver"), &environment, &[SETTING])
}
fn client(node: &NodeProcess) -> RemoteReplicaClient {
    RemoteReplicaClient::connect(&node.endpoint, &ReplicaClientOptions::default()).unwrap()
}

#[test]
fn a_journaled_node_enrolled_with_a_metadata_cluster_defaults_to_peer_recovery() {
    let dir = Dir::new();
    let journal = dir.0.join("replica.log");
    let node = start("127.0.0.1:0", Some(&journal), Some("chunk-0"), &[]);
    assert!(node.startup_line.contains("local_recovery=peers"), "{}", node.startup_line);
    client(&node).write_chunk(page(1), 0, b"durable without a sidecar").unwrap();
    drop(node); // killed without a graceful shutdown
    let node = start("127.0.0.1:0", Some(&journal), Some("chunk-0"), &[]);
    assert!(node.startup_line.contains("local_recovery=peers"), "{}", node.startup_line);
    assert_eq!(client(&node).read_chunk(&page(1), 0, 25).unwrap().data, b"durable without a sidecar");
}

#[test]
fn a_killed_member_of_a_peer_recovery_set_restarts_and_is_repaired_from_its_peers() {
    let dir = Dir::new();
    let paths: Vec<_> = (0..3).map(|i| dir.0.join(format!("member-{i}.log"))).collect();
    let mut nodes: Vec<_> = (0..3)
        .map(|i| Some(start("127.0.0.1:0", Some(&paths[i]), Some(&format!("chunk-{i}")), &[])))
        .collect();
    let endpoints: Vec<_> = nodes.iter().map(|n| n.as_ref().unwrap().endpoint.clone()).collect();
    for node in &nodes {
        assert!(node.as_ref().unwrap().startup_line.contains("local_recovery=peers"));
    }
    let options = ReplicaClientOptions { connect_timeout: Duration::from_millis(200), ..Default::default() };
    let mut set = RemoteReplicaSet::connect(&endpoints, 3, 2, &options).unwrap();
    assert_eq!(set.write_chunk(&page(10), 0, b"first").unwrap(), 3);
    drop(set);
    // Kill -9 one member; the others take a write it misses.
    let mut set = RemoteReplicaSet::connect(&endpoints, 2, 2, &options).unwrap();
    drop(nodes[0].take());
    assert_eq!(set.ping_all(), vec![None, Some(1), Some(1)]);
    assert_eq!(set.write_chunk(&page(10), 0, b"newer").unwrap(), 2);
    nodes[0] = Some(start(&endpoints[0], Some(&paths[0]), Some("chunk-0"), &[]));
    assert!(nodes[0].as_ref().unwrap().startup_line.contains("local_recovery=peers"));
    assert_eq!(set.ping_all(), vec![Some(1); 3]);
    // The restarted member recovered its own journal: it still holds what it acknowledged.
    let mut stale = client(nodes[0].as_ref().unwrap());
    assert_eq!(stale.read_chunk(&page(10), 0, 5).unwrap().data, b"first");
    let report = set.repair_chunk(&page(10)).unwrap();
    assert_eq!(
        report.members,
        vec![PageRepairStatus::Installed, PageRepairStatus::Current, PageRepairStatus::Current]
    );
    assert_eq!(stale.head_chunk(&page(10)).unwrap(), report.source);
    assert_eq!(stale.read_chunk_state(&page(10)).unwrap().data.as_slice(), b"newer");
}

#[test]
fn a_lone_journal_or_an_enrolled_node_without_one_defaults_to_the_xor_sidecar() {
    let dir = Dir::new();
    // A journal and nobody to repair it from.
    let node = start("127.0.0.1:0", Some(&dir.0.join("lone.log")), None, &[]);
    assert!(node.startup_line.contains("local_recovery=xor"), "{}", node.startup_line);
    drop(node);
    // Enrolled, but with no journal there is nothing for peers to rebuild from.
    let node = start("127.0.0.1:0", None, Some("chunk-9"), &[]);
    assert!(node.startup_line.contains("local_recovery=xor"), "{}", node.startup_line);
    assert!(node.startup_line.contains("storage=memory"), "{}", node.startup_line);
    drop(node);
    // An explicit setting still wins in both directions.
    let node = start("127.0.0.1:0", Some(&dir.0.join("explicit.log")), Some("chunk-1"), &[(SETTING, "xor")]);
    assert!(node.startup_line.contains("local_recovery=xor"), "{}", node.startup_line);
}

/// `cargo test --all-features --test replica_local_recovery_default -- --ignored --nocapture`
///
/// Time 4 KiB appends to new pages on a peer-recovery node per corpus size
/// (`MEASURE_CORPORA=1000,100000` picks others).
#[test]
#[ignore = "latency measurement"]
fn measure_append_latency_by_corpus_size() {
    use std::time::Instant;
    let corpora = std::env::var("MEASURE_CORPORA").unwrap_or_else(|_| "1000,10000".into());
    for corpus in corpora.split(',').map(|n| n.parse::<u64>().unwrap()) {
        let dir = Dir::new();
        let mut node = start(
            "127.0.0.1:0",
            Some(&dir.0.join("replica.log")),
            Some("chunk-0"),
            &[("MATRIXOBJECT_REPLICA_MAX_PAGES", "400000")],
        );
        assert!(node.startup_line.contains("local_recovery=peers"));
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
        node.child.kill().unwrap();
        assert!(processes::reap_within(&mut node.child, Duration::from_secs(5)).is_some());
    }
}
