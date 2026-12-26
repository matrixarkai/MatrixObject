// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Erasure-coded pages across three chunk server processes.
//!
//! One page is written as units spread over the members, one member is killed, the page is still
//! read (rebuilt from the others), the member comes back EMPTY and is repaired, and the page
//! survives losing a different member afterwards, which is only true if the repair wrote the right
//! bytes. Every member then restarts from its journal.
#![cfg(all(target_os = "linux", feature = "replica-server", feature = "meta-server"))]

mod node_regime;
use matrixobjectstore_rs::cluster::{RemoteReplicaClient, ReplicaClientOptions, StripedReplicaSet};
use matrixobjectstore_rs::{ChunkId, ObjectError, PageId};
use node_regime::processes::{self, NodeProcess};
use std::{path::PathBuf, time::Duration};

const UNIT: usize = 4096;
/// Nothing listens here: enrolment is configuration, and these tests do not need a metaserver.
const METADATA: &str = "127.0.0.1:1";

struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(node_regime::run_token("striped-pages"));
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

fn start(address: &str, journal: &std::path::Path, member: usize, extra: &[(&str, &str)]) -> NodeProcess {
    let node_id = format!("chunk-{member}");
    let mut environment = vec![
        ("MATRIXOBJECT_REPLICA_ADDR", address),
        ("MATRIXOBJECT_REPLICA_JOURNAL", journal.to_str().unwrap()),
        ("MATRIXOBJECT_CHUNK_NODE_ID", node_id.as_str()),
        ("MATRIXOBJECT_CHUNK_METADATA_ENDPOINTS", METADATA),
        ("MATRIXOBJECT_CHUNK_HEARTBEAT_MS", "60000"),
    ];
    environment.extend_from_slice(extra);
    processes::start_without_env(
        env!("CARGO_BIN_EXE_chunkserver"),
        &environment,
        &["MATRIXOBJECT_REPLICA_LOCAL_RECOVERY"],
    )
}

fn options() -> ReplicaClientOptions {
    ReplicaClientOptions { connect_timeout: Duration::from_millis(300), ..Default::default() }
}

/// A repeatable byte stream, so a wrong byte is attributable to a position.
fn bytes(seed: u64, length: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..length)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

fn stored_on(endpoint: &str, page_id: &PageId) -> u64 {
    let mut client = RemoteReplicaClient::connect(endpoint, &options()).unwrap();
    client.head_chunk(page_id).map(|head| head.logical_length).unwrap_or(0)
}

#[test]
fn an_erasure_coded_page_survives_a_killed_member_is_repaired_and_survives_a_restart() {
    let dir = Dir::new();
    let journals: Vec<_> = (0..3).map(|i| dir.0.join(format!("member-{i}.log"))).collect();
    let mut nodes: Vec<Option<NodeProcess>> =
        (0..3).map(|i| Some(start("127.0.0.1:0", &journals[i], i, &[]))).collect();
    let endpoints: Vec<String> = nodes.iter().map(|n| n.as_ref().unwrap().endpoint.clone()).collect();
    let id = page(11);

    // Write: appends of awkward sizes (mid-unit, mid-group, several groups), then an overwrite
    // that starts in the middle of one group and ends in another.
    let mut set = StripedReplicaSet::connect(&endpoints, 1, UNIT, &options()).unwrap();
    assert_eq!(set.members_up(), vec![true; 3]);
    let mut model: Vec<u8> = Vec::new();
    for (round, size) in [1000usize, 5000, 8192, 20000, 3, 40000, 777].into_iter().enumerate() {
        let data = bytes(round as u64 + 1, size);
        let at = model.len() as u64;
        let length = set.write(&id, at, &data, at).unwrap();
        model.extend_from_slice(&data);
        assert_eq!(length, model.len() as u64);
    }
    let patch = bytes(99, 9000);
    let length = set.write(&id, 6000, &patch, model.len() as u64).unwrap();
    model[6000..15000].copy_from_slice(&patch);
    assert_eq!(length, model.len() as u64);
    let total = model.len() as u64;
    assert_eq!(set.read(&id, 0, total, total).unwrap(), model);
    assert_eq!(set.read(&id, 4090, 20, total).unwrap(), model[4090..4110]);
    assert_eq!(set.reconstructed_units(), 0, "a healthy read never needs redundancy");

    // What the members hold is the layout's promised 1.5x, not three copies.
    let stored: u64 = endpoints.iter().map(|endpoint| stored_on(endpoint, &id)).sum();
    let permille = stored * 1000 / total;
    assert!((1490..=1600).contains(&permille), "stored {stored} for {total} bytes is {permille} permille");
    assert!(
        endpoints.iter().all(|endpoint| stored_on(endpoint, &id) < total),
        "no member holds a whole copy"
    );

    // Kill one member. Reads still succeed, from the others, and say so.
    drop(nodes[1].take());
    assert_eq!(set.members_up(), vec![true, false, true]);
    assert_eq!(set.read(&id, 0, total, total).unwrap(), model);
    let degraded = set.reconstructed_units();
    assert!(degraded > 0, "a read with a member down must rebuild units");
    // A write with a member down is refused, and sends nothing.
    assert!(matches!(
        set.write(&id, total, b"refused", total),
        Err(ObjectError::PreconditionFailed(_))
    ));

    // The member comes back EMPTY (its disk was lost): the page still reads, rebuilt, until repair.
    nodes[1] = Some(start(&endpoints[1], &dir.0.join("member-1-replacement.log"), 1, &[]));
    assert_eq!(set.members_up(), vec![true; 3]);
    assert_eq!(stored_on(&endpoints[1], &id), 0);
    assert_eq!(set.read(&id, 0, total, total).unwrap(), model);
    let report = set.repair(&id, 1, total).unwrap();
    assert!(report.bytes_written > 0 && report.units_reconstructed > 0, "{report:?}");
    assert_eq!(stored_on(&endpoints[1], &id), report.bytes_written);
    let before = set.reconstructed_units();
    assert_eq!(set.read(&id, 0, total, total).unwrap(), model);
    assert_eq!(set.reconstructed_units(), before, "a repaired member serves its own units");

    // The repair is real: lose a DIFFERENT member and everything is still there, which needs the
    // replacement's units to be the right bytes.
    drop(nodes[2].take());
    assert_eq!(set.read(&id, 0, total, total).unwrap(), model);
    assert!(set.reconstructed_units() > before);

    // Two members gone is an error, never wrong bytes.
    drop(nodes[0].take());
    assert!(matches!(set.read(&id, 0, total, total), Err(ObjectError::Corruption(_))));

    // Both come back from their journals (kill -9 restart): nothing needs rebuilding, and writes
    // work again and keep the page consistent.
    nodes[0] = Some(start(&endpoints[0], &journals[0], 0, &[]));
    nodes[2] = Some(start(&endpoints[2], &journals[2], 2, &[]));
    assert_eq!(set.members_up(), vec![true; 3]);
    let steady = set.reconstructed_units();
    assert_eq!(set.read(&id, 0, total, total).unwrap(), model);
    assert_eq!(set.reconstructed_units(), steady);
    let tail = bytes(7, 12_345);
    let grown = set.write(&id, total, &tail, total).unwrap();
    model.extend_from_slice(&tail);
    assert_eq!(grown, model.len() as u64);

    // Restart every member from its journal and read with a brand-new client.
    drop(set);
    nodes.iter_mut().for_each(|node| drop(node.take()));
    let journals = [journals[0].clone(), dir.0.join("member-1-replacement.log"), journals[2].clone()];
    for i in 0..3 {
        nodes[i] = Some(start(&endpoints[i], &journals[i], i, &[]));
    }
    let mut fresh = StripedReplicaSet::connect(&endpoints, 1, UNIT, &options()).unwrap();
    assert_eq!(fresh.read(&id, 0, grown, grown).unwrap(), model);
    assert_eq!(fresh.reconstructed_units(), 0, "a full restart loses nothing");
}

/// A writer that dies part way through a stripe write must never make a degraded read return
/// bytes that were never written.
///
/// A real death is staged with real processes: the write goes to the data members and to a SPARE
/// server standing in for the redundancy member, so the real redundancy member keeps the old
/// unit, exactly as if the writer had died before reaching it. A member that is down is one whose
/// endpoint nothing listens on.
#[test]
fn a_write_that_died_before_the_redundancy_unit_never_decodes_to_wrong_bytes() {
    const DEAD: &str = "127.0.0.1:1";
    let dir = Dir::new();
    let nodes: Vec<NodeProcess> = (0..5)
        .map(|i| start("127.0.0.1:0", &dir.0.join(format!("member-{i}.log")), i, &[]))
        .collect();
    let endpoints: Vec<String> = nodes.iter().map(|node| node.endpoint.clone()).collect();
    let real = endpoints[..3].to_vec();
    let id = page(21);
    let group_bytes = 2 * UNIT;
    let connect = |members: &[&str]| {
        let members: Vec<String> = members.iter().map(|member| member.to_string()).collect();
        StripedReplicaSet::connect(&members, 1, UNIT, &options()).unwrap()
    };
    let old = bytes(1, group_bytes);
    let new = bytes(2, group_bytes);
    let newer = bytes(3, group_bytes);

    let mut healthy = connect(&[&real[0], &real[1], &real[2]]);
    healthy.write(&id, 0, &old, 0).unwrap();
    let len = group_bytes as u64;
    assert_eq!(healthy.read(&id, 0, len, len).unwrap(), old);

    // The writer reaches both data members and dies before the redundancy member: the spare takes
    // the redundancy unit the real one never receives.
    let mut dying = connect(&[&real[0], &real[1], &endpoints[3]]);
    dying.write(&id, 0, &new, len).unwrap();
    let mut all_up = connect(&[&real[0], &real[1], &real[2]]);
    assert_eq!(all_up.read(&id, 0, len, len).unwrap(), new, "both data units are the new write");
    // With a data member down the lost unit would be rebuilt from a stale redundancy unit and the
    // new unit of the other: bytes nobody wrote. It must be refused.
    for down in [0usize, 1] {
        let mut members = [real[0].as_str(), real[1].as_str(), real[2].as_str()];
        members[down] = DEAD;
        let result = connect(&members).read(&id, 0, len, len);
        assert!(
            matches!(result, Err(ObjectError::Corruption(_))),
            "member {down} down, redundancy from an older write: {:?}",
            result.map(|read| read == old || read == new)
        );
    }
    // Repeating the interrupted write brings the group to one version, so every single loss reads.
    healthy.write(&id, 0, &new, len).unwrap();
    for down in 0..3usize {
        let mut members = [real[0].as_str(), real[1].as_str(), real[2].as_str()];
        members[down] = DEAD;
        assert_eq!(connect(&members).read(&id, 0, len, len).unwrap(), new, "member {down} down after the repeat");
    }

    // A writer that dies after ONE data unit leaves the other data unit and the redundancy unit at
    // the old version: the page is the old write, never the new unit joined to the old one.
    let mut dying = connect(&[&real[0], &endpoints[3], &endpoints[4]]);
    dying.write(&id, 0, &newer, len).unwrap();
    assert_eq!(connect(&[&real[0], &real[1], &real[2]]).read(&id, 0, len, len).unwrap(), new);
    assert_eq!(connect(&[DEAD, &real[1], &real[2]]).read(&id, 0, len, len).unwrap(), new);
    // With the other data member down only the redundancy unit remains of the old version, and one
    // unit cannot rebuild a group: refused, not a mix.
    assert!(matches!(
        connect(&[&real[0], DEAD, &real[2]]).read(&id, 0, len, len),
        Err(ObjectError::Corruption(_))
    ));
}

/// `cargo test --all-features --test striped_pages_across_members -- --ignored --nocapture`
///
/// Time 4 KiB writes of NEW pages and 4 KiB appends to them, over three members, per corpus size
/// (`MEASURE_CORPORA=1000,100000` picks others).
#[test]
#[ignore = "latency measurement"]
fn measure_append_latency_by_corpus_size() {
    use std::time::Instant;
    let corpora = std::env::var("MEASURE_CORPORA").unwrap_or_else(|_| "1000,10000".into());
    for corpus in corpora.split(',').map(|n| n.parse::<u64>().unwrap()) {
        let dir = Dir::new();
        let nodes: Vec<NodeProcess> = (0..3)
            .map(|i| {
                start(
                    "127.0.0.1:0",
                    &dir.0.join(format!("member-{i}.log")),
                    i,
                    &[("MATRIXOBJECT_REPLICA_MAX_PAGES", "400000")],
                )
            })
            .collect();
        let endpoints: Vec<String> = nodes.iter().map(|n| n.endpoint.clone()).collect();
        let fill = vec![7u8; 1024];
        let filled = Instant::now();
        std::thread::scope(|scope| {
            let share = corpus / 8;
            for worker in 0..8u64 {
                let (endpoints, fill) = (&endpoints, &fill);
                scope.spawn(move || {
                    let mut set = StripedReplicaSet::connect(endpoints, 1, UNIT, &options()).unwrap();
                    for index in worker * share..(worker + 1) * share {
                        set.write(&page(index), 0, fill, 0).unwrap();
                    }
                });
            }
        });
        println!("corpus={corpus} filled in {:?}", filled.elapsed());
        let mut set = StripedReplicaSet::connect(&endpoints, 1, UNIT, &options()).unwrap();
        let data = vec![9u8; UNIT];
        let (mut first, mut append) = (Vec::new(), Vec::new());
        for i in 0..1000u64 {
            let id = page(corpus + i);
            let started = Instant::now();
            set.write(&id, 0, &data, 0).unwrap();
            first.push(started.elapsed().as_micros() as u64);
            let started = Instant::now();
            set.write(&id, UNIT as u64, &data, UNIT as u64).unwrap();
            append.push(started.elapsed().as_micros() as u64);
        }
        for (label, mut micros) in [("new-page", first), ("append", append)] {
            micros.sort_unstable();
            println!(
                "corpus={corpus} {label} n=1000 p50_us={} p99_us={} max_us={}",
                micros[micros.len() / 2],
                micros[micros.len() * 99 / 100],
                micros[micros.len() - 1]
            );
        }
    }
}
