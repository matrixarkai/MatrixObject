// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use matrixobjectstore_rs::cluster::{
    ChunkGroupCatalog, ChunkGroupConfig, ChunkGroupIdentity, RemoteReplicaClient, RemoteReplicaSet,
    ReplicaClientOptions,
};
use matrixobjectstore_rs::{ChunkId, PageId};
use std::process::{Child, Command, Stdio};

struct RepairWorker(Child);
impl Drop for RepairWorker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn worker_repairs_later_pages_past_a_blocked_page_and_follows_metadata_failover() {
    exercise(3, 2, false);
}

#[test]
fn worker_restarts_after_persisting_a_partial_sweep() {
    exercise(5, 1, true);
}

#[test]
#[ignore = "local multi-process repair scale run"]
fn worker_repairs_256_pages_across_metadata_failover_and_chunk_restart() {
    exercise(256, 16, false);
}

#[test]
fn worker_discovers_two_star_groups_and_repairs_after_metadata_failover() {
    exercise_all_groups(2);
}

#[test]
#[ignore = "local multi-group repair scale run"]
fn worker_repairs_eight_star_groups_across_metadata_failover() {
    exercise_all_groups(8);
}

fn exercise_all_groups(group_count: usize) {
    let pages = 4;
    let reservations: Vec<_> = (0..group_count * 3)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let endpoints: Vec<_> = reservations
        .iter()
        .map(|listener| listener.local_addr().unwrap().to_string())
        .collect();
    let groups: Vec<_> = (0..group_count)
        .map(|group| ChunkGroupConfig {
            placement_id: format!("repair-group-{group}"),
            failure_domain: format!("rack-{group}"),
            identity: Some(ChunkGroupIdentity {
                version: 3,
                group_id: group as u64 + 1,
                node_id: 1,
                capacity_bytes: 1 << 28,
                max_pages: 4096,
                voters: vec![1, 2, 3],
                peer_endpoints: Vec::new(),
                bootstrap_voters: Vec::new(),
                bootstrap_id: 0,
            }),
            api_endpoints: endpoints[group * 3..group * 3 + 3].to_vec(),
            member_ids: (0..3)
                .map(|member| format!("repair-{group}-{member}"))
                .collect(),
        })
        .collect();
    let catalog = ChunkGroupCatalog::new(groups).unwrap();
    let mut metadata = Group::with_catalog(None, None, Some(catalog.to_bytes().unwrap()));
    let journals: Vec<_> = (0..group_count * 3)
        .map(|index| metadata.root.join(format!("repair-all-{index}.log")))
        .collect();
    drop(reservations);
    let start = |index: usize| {
        processes::start(
            env!("CARGO_BIN_EXE_chunkserver"),
            &[
                ("MATRIXOBJECT_REPLICA_ADDR", &endpoints[index]),
                (
                    "MATRIXOBJECT_REPLICA_JOURNAL",
                    journals[index].to_str().unwrap(),
                ),
            ],
        )
    };
    let mut chunks: Vec<_> = (0..group_count * 3).map(start).collect();
    let page = |group: usize, index: u64| PageId {
        chunk_id: ChunkId::new(1, group as u64 + 80).unwrap(),
        page_index: index,
    };
    let options = ReplicaClientOptions::default();
    let write_sources = |group: usize| {
        for member in 0..2 {
            let mut client = RemoteReplicaClient::connect(&endpoints[group * 3 + member], &options).unwrap();
            for index in 0..pages {
                client.write_chunk(page(group, index), 0, &[group as u8 + 10; 64]).unwrap();
            }
        }
    };
    for group in 0..group_count {
        write_sources(group);
    }
    let metadata_endpoints = metadata
        .api_addresses
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let mut worker = RepairWorker(
        Command::new(env!("CARGO_BIN_EXE_star_repaird"))
            .env("MATRIXOBJECT_REPAIR_METADATA_ENDPOINTS", metadata_endpoints)
            .env("MATRIXOBJECT_REPAIR_ALL_GROUPS", "1")
            .env_remove("MATRIXOBJECT_REPAIR_GROUP")
            .env("MATRIXOBJECT_REPAIR_WORKERS", if group_count == 2 { "1" } else { "4" })
            .env("MATRIXOBJECT_REPAIR_ACTIVE_GROUPS", "1")
            .env("MATRIXOBJECT_REPAIR_BATCH_PAGES", "1")
            .env("MATRIXOBJECT_REPAIR_INTERVAL_MS", "100")
            .env("MATRIXOBJECT_REPAIR_SWEEP_INTERVAL_MS", "1000")
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let mut wait_for = |group: usize, through: u64| {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            assert!(
                worker.0.try_wait().unwrap().is_none(),
                "repair worker stopped"
            );
            if let Ok(mut destination) =
                RemoteReplicaClient::connect(&endpoints[group * 3 + 2], &options)
            {
                let complete = (0..=through).all(|index| {
                    destination.read_chunk(&page(group, index), 0, 64).is_ok_and(|read| {
                        assert_eq!(read.data, vec![group as u8 + 10; 64]);
                        true
                    })
                });
                if complete {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "group {group} was not repaired");
            std::thread::sleep(Duration::from_millis(25));
        }
    };
    wait_for(0, 0);
    let leader = metadata.leader();
    metadata.kill(leader);
    for group in 0..group_count {
        wait_for(group, pages - 1);
    }
    let workers = if group_count == 2 { 1 } else { 4 };
    let descriptors: Vec<_> = std::fs::read_dir(format!("/proc/{}/fd", worker.0.id())).unwrap()
        .filter_map(Result::ok)
        .filter_map(|entry| std::fs::read_link(entry.path()).ok())
        .filter(|target| target.to_string_lossy().starts_with("socket:["))
        .collect();
    let sockets = descriptors.iter().collect::<std::collections::BTreeSet<_>>().len();
    // Three chunk sockets per active group; allow two metadata sockets per
    // thread while a new leader connection replaces the previous connection.
    assert!(sockets <= workers * 5, "repair retained {sockets} sockets for {workers} workers");
    assert!(descriptors.len() <= workers * 10, "repair retained too many socket descriptors");
    drop(worker);
    chunks.clear();
    chunks = (0..group_count * 3).map(start).collect();
    for group in 0..group_count {
        for member in 0..3 {
            let mut reader =
                RemoteReplicaClient::connect(&chunks[group * 3 + member].endpoint, &options)
                    .unwrap();
            for index in 0..pages {
                assert_eq!(reader.read_chunk(&page(group, index), 0, 64).unwrap().data,
                    vec![group as u8 + 10; 64]);
            }
        }
    }
    println!(
        "STAR_GROUP_REPAIR groups={group_count} pages_per_group={pages} active_groups_per_worker=1 sockets={sockets} socket_descriptors={} chunk_processes={} verified_copies={}",
        descriptors.len(),
        group_count * 3,
        group_count * 3 * pages as usize
    );
}

fn exercise(pages: u64, batch_pages: usize, restart: bool) {
    let reservations: Vec<_> = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let endpoints: Vec<_> = reservations
        .iter()
        .map(|listener| listener.local_addr().unwrap().to_string())
        .collect();
    let catalog = ChunkGroupCatalog::new(vec![ChunkGroupConfig {
        placement_id: "repair-group".into(),
        failure_domain: "rack-a".into(),
        identity: Some(ChunkGroupIdentity {
            version: 3,
            group_id: 1,
            node_id: 1,
            capacity_bytes: 1 << 28,
            max_pages: 4096,
            voters: vec![1, 2, 3],
            peer_endpoints: Vec::new(),
            bootstrap_voters: Vec::new(),
            bootstrap_id: 0,
        }),
        api_endpoints: endpoints.clone(),
        member_ids: (1..=3).map(|index| format!("repair-{index}")).collect(),
    }])
    .unwrap();
    let mut metadata = Group::with_catalog(None, None, Some(catalog.to_bytes().unwrap()));
    let journals: Vec<_> = (0..3)
        .map(|index| metadata.root.join(format!("repair-{index}.log")))
        .collect();
    drop(reservations);
    let start = |index: usize| {
        processes::start(
            env!("CARGO_BIN_EXE_chunkserver"),
            &[
                ("MATRIXOBJECT_REPLICA_ADDR", &endpoints[index]),
                (
                    "MATRIXOBJECT_REPLICA_JOURNAL",
                    journals[index].to_str().unwrap(),
                ),
            ],
        )
    };
    let mut chunks: Vec<_> = (0..3).map(start).collect();
    let page = |index| PageId {
        chunk_id: ChunkId::new(1, 77).unwrap(),
        page_index: index,
    };
    let options = ReplicaClientOptions::default();
    let mut sources: Vec<_> = endpoints[..2]
        .iter()
        .map(|endpoint| RemoteReplicaClient::connect(endpoint, &options).unwrap())
        .collect();
    for index in 0..pages {
        if index == 1 {
            continue;
        }
        for source in &mut sources {
            source
                .write_chunk(page(index), 0, &[index as u8; 32])
                .unwrap();
        }
    }
    sources[0].write_chunk(page(1), 0, &[1; 32]).unwrap();
    drop(sources);

    let metadata_endpoints = metadata
        .api_addresses
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");
    // The one-step worker waits a full minute on a failed first read.
    // Establish a read barrier and dial the elected leader first.
    let metadata_endpoints = if restart {
        let leader = metadata.leader();
        let mut addresses = metadata_endpoints.split(',').collect::<Vec<_>>();
        addresses.rotate_left(leader);
        addresses.join(",")
    } else {
        metadata_endpoints
    };
    let directory = metadata.root.join("sweep-progress");
    if restart {
        std::fs::create_dir(&directory).unwrap();
    }
    let start_worker = |interval: &str| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_star_repaird"));
        if restart {
            command.env("MATRIXOBJECT_REPAIR_CHECKPOINT_DIR", &directory);
        } else {
            command.env_remove("MATRIXOBJECT_REPAIR_CHECKPOINT_DIR");
        }
        RepairWorker(command
            .env("MATRIXOBJECT_REPAIR_METADATA_ENDPOINTS", &metadata_endpoints)
            .env("MATRIXOBJECT_REPAIR_GROUP", "repair-group")
            .env_remove("MATRIXOBJECT_REPAIR_ALL_GROUPS")
            .env("MATRIXOBJECT_REPAIR_BATCH_PAGES", batch_pages.to_string())
            .env("MATRIXOBJECT_REPAIR_INTERVAL_MS", interval)
            .env("MATRIXOBJECT_REPAIR_SWEEP_INTERVAL_MS", "1000")
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap())
    };
    if restart {
        // With a minute between batches each process can perform only one
        // step before the deadline. The second must advance past the first
        // cursor even though the next page lacks a source quorum.
        let mut previous = None;
        for _ in 0..2 {
            let mut worker = start_worker("60000");
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                let current = std::fs::read_dir(&directory).unwrap().find_map(|entry| {
                    let path = entry.unwrap().path();
                    if path.extension().is_some_and(|s| s == "sweep") {
                        std::fs::read(path).ok()
                    } else {
                        None
                    }
                });
                if current.is_some() && current != previous {
                    previous = current;
                    break;
                }
                assert!(worker.0.try_wait().unwrap().is_none());
                assert!(Instant::now() < deadline, "sweep checkpoint did not advance");
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }
    let mut worker = start_worker("100");
    let mut wait_for = |index: u64| {
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            assert!(
                worker.0.try_wait().unwrap().is_none(),
                "repair worker stopped"
            );
            if let Ok(mut destination) = RemoteReplicaClient::connect(&endpoints[2], &options) {
                if let Ok(read) = destination.read_chunk(&page(index), 0, 32) {
                    assert_eq!(read.data, vec![index as u8; 32]);
                    break;
                }
            }
            assert!(Instant::now() < deadline, "page {index} was not repaired");
            std::thread::sleep(Duration::from_millis(25));
        }
    };
    wait_for(pages - 1);
    let leader = metadata.leader();
    metadata.kill(leader);
    RemoteReplicaClient::connect(&endpoints[1], &options)
        .unwrap()
        .write_chunk(page(1), 0, &[1; 32])
        .unwrap();
    wait_for(1);
    let mut writers = RemoteReplicaSet::connect(&endpoints, 2, 2, &options).unwrap();
    drop(chunks.pop());
    assert_eq!(
        writers
            .write_chunks_if_sequence(&[(page(pages), 0, &[pages as u8; 32], 0)])
            .unwrap(),
        vec![2]
    );
    chunks.push(start(2));
    wait_for(pages);
    drop(writers);
    drop(worker);
    chunks.clear();
    chunks = (0..3).map(start).collect();
    for chunk in &chunks {
        let mut client = RemoteReplicaClient::connect(&chunk.endpoint, &options).unwrap();
        for index in 0..=pages {
            assert_eq!(
                client.read_chunk(&page(index), 0, 32).unwrap().data,
                vec![index as u8; 32]
            );
        }
    }
    println!(
        "STAR_AUTO_REPAIR pages={pages} verified_copies={}",
        (pages + 1) * 3
    );
}
