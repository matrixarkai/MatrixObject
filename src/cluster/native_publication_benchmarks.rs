// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::native_object_path_tests::{cluster_write_bytes, Cluster};
use std::time::{Duration, Instant};

#[test]
fn publication_progresses_while_replica_repair_install_is_held() {
    exercise_publication_during_blocked_repair(false);
}

#[test]
fn independent_placement_publishes_while_a_repair_replica_is_paused() {
    exercise_publication_during_blocked_repair(true);
}

fn exercise_publication_during_blocked_repair(independent_group: bool) {
    use crate::cluster::chunk_log_tests::FaultProxy;
    use crate::cluster::{PageRepairStatus, RemoteReplicaClient, RemoteReplicaSet, ReplicaClientOptions};
    use crate::{ChunkId, PageId};
    use std::sync::{atomic::{AtomicBool, Ordering}, mpsc, Mutex};
    use std::time::Duration;

    let cluster = if independent_group {
        Cluster::with_independent_placement_groups()
    } else {
        Cluster::new()
    };
    let placement = if independent_group { "native-group-2" } else { "native-group" };
    let mut endpoints = cluster.data_endpoints();
    endpoints.truncate(3);
    let options = ReplicaClientOptions {
        max_payload_bytes: 64 * 1024,
        read_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let page = PageId { chunk_id: ChunkId::new(81, 1).unwrap(), page_index: 0 };
    let data = [19; 1024];
    for endpoint in &endpoints[..2] {
        RemoteReplicaClient::connect(endpoint, &options).unwrap()
            .write_chunk(page.clone(), 0, &data).unwrap();
    }

    let (entered, blocked) = mpsc::sync_channel(1);
    let (release, resume) = mpsc::sync_channel(1);
    let resume = Mutex::new(resume);
    let first = AtomicBool::new(true);
    let proxy = FaultProxy::with_state_install_hook(endpoints[2].clone(), move || {
        if first.swap(false, Ordering::Relaxed) {
            entered.send(()).map_err(std::io::Error::other)?;
            resume.lock().unwrap().recv_timeout(Duration::from_secs(10))
                .map_err(std::io::Error::other)?;
        }
        Ok(())
    });
    let destination = std::mem::replace(&mut endpoints[2], proxy.addr.clone());
    let mut repair = RemoteReplicaSet::connect(&endpoints, 2, 2, &options).unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| repair.repair_chunk(&page));
        if let Err(error) = blocked.recv_timeout(Duration::from_secs(5)) {
            let _ = release.try_send(());
            panic!("repair did not reach the destination: {error}; result: {:?}", worker.join().unwrap());
        }
        let paused = independent_group.then(|| cluster.pause_data_replica(2));
        if paused.is_some() {
            release.send(()).expect("repair stopped waiting before the replica was paused");
        }

        let mut client = cluster.client();
        for index in 0..8u8 {
            let key = format!("foreground-during-held-repair-{index}");
            let mut stage = client.begin("bucket", &key, "writer", [index + 1; 32], 4, None, 30_000).unwrap();
            let owned = client.allocate(&mut stage, placement, 4).unwrap();
            assert_eq!(owned.extent.as_ref().unwrap().group, placement);
            client.write_sealed_chunk(&stage, &owned, b"data", [index + 1; 16]).unwrap();
            assert_eq!(client.publish(&stage, false).unwrap().manifest.length, 4);
        }
        assert!(!worker.is_finished(), "repair returned while the install was held");
        drop(paused);
        if !independent_group {
            release.send(()).expect("repair stopped waiting before foreground publications finished");
        }
        assert_eq!(worker.join().unwrap().unwrap().members[2], PageRepairStatus::Installed);
    });

    let mut replica = RemoteReplicaClient::connect(&destination, &options).unwrap();
    assert_eq!(replica.read_chunk(&page, 0, data.len() as u64).unwrap().data, data);
}

#[test]
#[ignore = "release-mode publication and repair interference benchmark"]
fn measure_native_publication_during_repair() {
    use crate::cluster::meta_server::native_object_path_tests::allocation_measurement;
    use crate::cluster::{
        PageRepairStatus, RemoteReplicaClient, RemoteReplicaSet, RepairTransferLimit,
        ReplicaClientOptions,
    };
    use crate::{ChunkId, PageId};
    use std::time::Duration;

    let trace_checkpoints = std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_CHECKPOINTS").is_some();
    let trace_writes = std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_REPAIR_WRITE").is_some();
    let trace_durability = std::env::var_os("MATRIXOBJECT_TEST_TRACE_REPLICA_DURABILITY").is_some();
    assert!(!trace_durability || trace_writes, "durability correlation requires client write tracing");
    let clock = crate::cluster::consensus_checkpoint::checkpoint_clock_ns;
    let extended = std::env::var_os("MATRIXOBJECT_NATIVE_EXTENDED_REPAIR_CATALOG").is_some();
    let (large_corpus, pairs, pages_per_repair) = if extended {
        let pairs = std::env::var("MATRIXOBJECT_NATIVE_EXTENDED_REPAIR_PAIRS")
            .map(|value| value.parse::<usize>().expect("invalid extended repair round count"))
            .unwrap_or(128);
        assert!((128..=512).contains(&pairs), "extended repair rounds must be in 128..=512");
        (16_384, pairs, 2)
    } else {
        (4096, 48, 4)
    };
    const PAYLOAD: [u8; 4096] = [44; 4096];
    let transfer_rate = std::env::var("MATRIXOBJECT_NATIVE_REPAIR_TRANSFER_MIB_PER_SEC")
        .ok()
        .map(|value| value.parse::<std::num::NonZeroU32>().unwrap());
    let interleave = std::env::var_os("MATRIXOBJECT_NATIVE_INTERLEAVE_REPAIR_PACING").is_some();
    assert!(!interleave || transfer_rate.is_some(), "interleaving requires a repair limit");
    let conditions = if interleave { 3 } else { 2 };
    let repair_cases = conditions - 1;
    let seed_writes = if interleave || extended { 8 } else { 1 };
    let minimum_pairs = if extended { pairs * 25 / 32 } else { 1 };
    eprintln!("NATIVE_REPAIR_CONFIGURATION planned_pairs={pairs} minimum_pairs={minimum_pairs}");
    let publish = |client: &mut crate::cluster::native_object_client::NativeObjectClient, index: usize, trace_write: bool| {
        let key = format!("repair-publish-{index:08}");
        let attempt = (index as u128 + 1).to_le_bytes();
        let mut nonce = [0; 32];
        nonce[..16].copy_from_slice(&attempt);
        let started = Instant::now();
        let mut stage = client.begin("bucket", &key, "writer", nonce, PAYLOAD.len() as u64, None, 120_000).unwrap();
        let begun = Instant::now();
        let owned = client.allocate(&mut stage, "native-group", PAYLOAD.len() as u64).unwrap();
        let allocated = Instant::now();
        let mut replica_acks = [Duration::ZERO; 3];
        let write = if trace_write {
            client.measure_sealed_chunk_write(&stage, &owned, &PAYLOAD, attempt, true, Some(&mut replica_acks)).unwrap()
        } else {
            client.write_sealed_chunk(&stage, &owned, &PAYLOAD, attempt).unwrap();
            [Duration::ZERO; 4]
        };
        let written = Instant::now();
        let published = client.publish(&stage, false).unwrap();
        let committed = Instant::now();
        assert_eq!(published.manifest.length, PAYLOAD.len() as u64);
        let [route, initialize, probe, send_wait] = write;
        let [ack0, ack1, ack2] = replica_acks;
        let mut phases = [
            begun - started, allocated - begun, written - allocated, committed - written,
            route, initialize, probe, send_wait, ack0, ack1, ack2, Duration::ZERO, Duration::ZERO,
        ].map(|phase| phase.as_nanos());
        if trace_durability && trace_write {
            let extent = owned.extent.as_ref().unwrap();
            phases[11] = u128::from(extent.volume_id);
            phases[12] = u128::from(extent.chunk_id);
        }
        phases
    };
    let options = ReplicaClientOptions {
        max_payload_bytes: 64 * 1024,
        read_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let page = |index| PageId {
        chunk_id: ChunkId::new(81, 1).unwrap(),
        page_index: index as u64,
    };
    let sizes = [128, large_corpus];
    let prefill_timeout = Cluster::benchmark_prefill_timeout();
    if let Some(timeout) = prefill_timeout {
        eprintln!("NATIVE_REPAIR_PREFILL_TIMEOUT ms={}", timeout.as_millis());
    }
    let clusters = [Cluster::new(), Cluster::new()];
    let seed = vec![19; 32 * 1024];
    let fixtures = std::array::from_fn::<_, 2, _>(|cohort| {
        let corpus = sizes[cohort];
        let cluster = &clusters[cohort];
        let mut client = cluster.benchmark_client_with_replica_timeout(prefill_timeout);
        for index in 0..corpus {
            publish(&mut client, index, false);
            if extended && (index + 1) % 1024 == 0 {
                eprintln!("NATIVE_REPAIR_PREFILL corpus={corpus} objects={}", index + 1);
            }
        }
        let endpoints = cluster.data_endpoints();
        for endpoint in &endpoints[..2] {
            let mut replica = RemoteReplicaClient::connect(endpoint, &options).unwrap();
            for index in 0..2 * pairs * repair_cases * pages_per_repair {
                for part in 0..seed_writes {
                    replica
                        .write_chunk(page(index), (part * seed.len()) as u64, &seed)
                        .unwrap();
                }
            }
        }
        if prefill_timeout.is_some() {
            client = cluster.client();
        }
        (client, endpoints)
    });
    // The large catalog prefill can outlast the idle timeout on a small cohort's repair sockets.
    let mut cohorts = fixtures.map(|(client, endpoints)| {
        (client, RemoteReplicaSet::connect(&endpoints, 2, 2, &options).unwrap())
    });
    let limits = sizes.map(|_| {
        transfer_rate.map(|rate| std::sync::Arc::new(RepairTransferLimit::new(rate)))
    });
    let repair_pages = |repair: &mut RemoteReplicaSet, batch| {
        for index in batch * pages_per_repair..(batch + 1) * pages_per_repair {
            let report = repair.repair_chunk(&page(index)).unwrap();
            assert_eq!(report.members[2], PageRepairStatus::Installed);
        }
    };
    let mut measurements = std::array::from_fn::<_, 2, _>(|_| {
        (
            std::array::from_fn::<Vec<_>, 3, _>(|_| Vec::new()),
            [0; 3],
            [0; 3],
            [0; 3],
            [(0, 0); 3],
            [Duration::ZERO; 3],
        )
    });
    let limit_for = |cohort: usize, condition| {
        if interleave && condition == 1 {
            None
        } else {
            limits[cohort].clone()
        }
    };
    for pair in 0..pairs {
        let order = [pair % 2, 1 - pair % 2];
        let mut reports = [[(0, 0, 0, 0, [0; 13], [0; 2]); 3]; 2];
        let mut overlaps = true;
        for cohort in order {
            let corpus = sizes[cohort];
            let cluster = &clusters[cohort];
            let (client, repair) = &mut cohorts[cohort];
            for offset in 0..conditions {
                let condition = (pair + offset) % conditions;
                let index = corpus + pair * conditions + condition;
                let before = cluster_write_bytes(cluster);
                let measure = |client: &mut _| {
                    let wall_start = if trace_checkpoints { clock() } else { 0 };
                    allocation_measurement::start();
                    let start = Instant::now();
                    let phases = publish(client, index, trace_writes);
                    let end = Instant::now();
                    let calls = allocation_measurement::finish().0;
                    let wall_end = if trace_checkpoints { clock() } else { 0 };
                    (start, end, calls, phases, [wall_start, wall_end])
                };
                let (start, end, calls, phases, wall_span) = if condition == 0 {
                    measure(client)
                } else {
                    repair.set_repair_transfer_limit(limit_for(cohort, condition));
                    let batch = pair * repair_cases + condition - 1;
                    let gate = std::sync::Barrier::new(2);
                    std::thread::scope(|scope| {
                        let worker = scope.spawn(|| {
                            gate.wait();
                            let started = Instant::now();
                            repair_pages(repair, batch);
                            (started, Instant::now())
                        });
                        gate.wait();
                        let publication = measure(client);
                        let (repair_start, repair_end) = worker.join().unwrap();
                        overlaps &= publication.0 < repair_end && repair_start < publication.1;
                        publication
                    })
                };
                let after = cluster_write_bytes(cluster);
                reports[cohort][condition] = ((end - start).as_nanos(), calls, after.0 - before.0, after.1 - before.1, phases, wall_span);
            }
        }
        if overlaps {
            for cohort in order {
                let cluster = &clusters[cohort];
                let (_, repair) = &mut cohorts[cohort];
                let (latency, allocation_calls, storage_writes, metadata_writes,
                    repair_only_writes, repair_only_elapsed) = &mut measurements[cohort];
                for offset in 0..repair_cases {
                    let condition = 1 + (pair + offset) % repair_cases;
                    repair.set_repair_transfer_limit(limit_for(cohort, condition));
                    let before = cluster_write_bytes(cluster);
                    let repair_started = Instant::now();
                    repair_pages(repair, (pairs + pair) * repair_cases + condition - 1);
                    repair_only_elapsed[condition] += repair_started.elapsed();
                    let after = cluster_write_bytes(cluster);
                    repair_only_writes[condition].0 += after.0 - before.0;
                    repair_only_writes[condition].1 += after.1 - before.1;
                }
                for (condition, (elapsed, calls, data, meta, phases, wall_span)) in
                    reports[cohort].into_iter().take(conditions).enumerate()
                {
                    latency[condition].push((elapsed, pair, phases, wall_span));
                    allocation_calls[condition] += calls;
                    storage_writes[condition] += data;
                    metadata_writes[condition] += meta;
                }
            }
        }
    }
    for ((corpus, cluster), (mut latency, allocation_calls, storage_writes, metadata_writes,
        repair_only_writes, repair_only_elapsed)) in sizes.into_iter().zip(&clusters).zip(measurements) {
        assert!(
            latency[0].len() >= minimum_pairs,
            "corpus {corpus} produced only {} overlapping repair comparisons",
            latency[0].len(),
        );
        for index in 1..conditions {
            let (data, meta) = repair_only_writes[index];
            let rate = if interleave && index == 1 { None } else { transfer_rate };
            eprintln!(
                "NATIVE_REPAIR_CONTROL corpus={corpus} batches={} pages_per_batch={pages_per_repair} page_kib={} data_B={data} meta_B={meta} elapsed_ns={} limit_mib_per_sec={}",
                latency[0].len(), seed_writes * seed.len() / 1024,
                repair_only_elapsed[index].as_nanos(), rate.map_or(0, |rate| rate.get()),
            );
        }
        let mut durability_tails = std::collections::BTreeSet::new();
        for (index, condition) in ["idle", "repair", "paced_repair"].into_iter().take(conditions).enumerate() {
            let samples = &mut latency[index];
            samples.sort_unstable();
            let count = samples.len();
            let percentile = |p: usize| samples[(count * p).div_ceil(100) - 1].0;
            eprintln!(
                "NATIVE_PUBLICATION_REPAIR corpus={corpus} condition={condition} pairs={count} p50_ns={} p95_ns={} p99_ns={} max_ns={} allocations={} data_B={} meta_B={} logical_B={}",
                percentile(50), percentile(95), percentile(99), samples[count - 1].0,
                allocation_calls[index], storage_writes[index], metadata_writes[index],
                count * PAYLOAD.len(),
            );
            let p99_tail_count = count - (count * 99).div_ceil(100) + 1;
            for &(total, pair, [begin, allocate, write, commit, route, initialize, probe, send_wait, ack0, ack1, ack2, volume, chunk], _) in samples.iter().rev().take(p99_tail_count.max(5)) {
                eprintln!(
                    "NATIVE_PUBLICATION_REPAIR_TAIL corpus={corpus} condition={condition} pair={pair} total_ns={total} begin_ns={begin} allocate_ns={allocate} write_ns={write} commit_ns={commit}",
                );
                if trace_writes {
                    eprintln!(
                        "NATIVE_PUBLICATION_REPAIR_WRITE_TAIL corpus={corpus} condition={condition} pair={pair} route_ns={route} initialize_ns={initialize} probe_ns={probe} send_wait_ns={send_wait} ack0_ns={ack0} ack1_ns={ack1} ack2_ns={ack2}",
                    );
                }
                if trace_durability {
                    durability_tails.insert((volume, chunk));
                    eprintln!("NATIVE_PUBLICATION_REPLICA_KEY corpus={corpus} condition={condition} pair={pair} volume={volume} chunk={chunk}");
                }
            }
            if trace_checkpoints {
                for &(total, pair, [begin, allocate, write, commit, ..], [start, end]) in samples.iter() {
                    eprintln!(
                        "NATIVE_PUBLICATION_REPAIR_SAMPLE corpus={corpus} condition={condition} pair={pair} total_ns={total} begin_ns={begin} allocate_ns={allocate} write_ns={write} commit_ns={commit} start_ns={start} end_ns={end}",
                    );
                }
            }
        }
        if trace_checkpoints {
            cluster.report_metadata_worker_trace(&format!("repair_corpus={corpus}"), None);
        }
        if trace_durability {
            cluster.report_replica_durability_trace(corpus, &durability_tails, None);
        }
    }
}

#[test]
#[ignore = "release-mode repair pacing with two concurrent destinations"]
fn measure_repair_pacing_across_destinations() {
    use crate::cluster::{
        native_object_client::NativeObjectClient, PageRepairStatus, RemoteReplicaClient,
        RemoteReplicaSet, RepairTransferLimit, ReplicaClientOptions,
    };
    use crate::{ChunkId, PageId};
    use std::{num::NonZeroU32, sync::{Arc, Barrier}, time::Duration};

    const PAGES: usize = 16;
    const PARTS: usize = 8;
    const PART: [u8; 32 * 1024] = [19; 32 * 1024];
    let page = |index: usize| PageId {
        chunk_id: ChunkId::new(81, 1).unwrap(),
        page_index: index as u64,
    };
    let options = ReplicaClientOptions {
        max_payload_bytes: 64 * 1024,
        read_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let publish = |client: &mut NativeObjectClient, index: usize| {
        let payload = [41; 4096];
        let key = format!("repair-pacing-publication-{index:08}");
        let attempt = (index as u128 + 1).to_le_bytes();
        let mut nonce = [0; 32];
        nonce[..16].copy_from_slice(&attempt);
        let mut stage = client.begin("bucket", &key, "writer", nonce, 4096, None, 120_000).unwrap();
        let chunk = client.allocate(&mut stage, "native-group", 4096).unwrap();
        client.write_sealed_chunk(&stage, &chunk, &payload, attempt).unwrap();
        assert_eq!(client.publish(&stage, false).unwrap().manifest.length, 4096);
    };

    let groups = [Cluster::new(), Cluster::new()];
    let mut foreground = groups[0].client();
    for (index, cluster) in groups.iter().enumerate() {
        let endpoints = cluster.data_endpoints();
        for endpoint in &endpoints[..2] {
            let mut node = RemoteReplicaClient::connect(endpoint, &options).unwrap();
            for index in 0..2 * PAGES {
                for part in 0..PARTS {
                    node.write_chunk(page(index), (part * PART.len()) as u64, &PART).unwrap();
                }
            }
        }
        assert_eq!(endpoints.len(), 3, "group {index} is missing a repair destination");
    }
    let rate = NonZeroU32::new(1).unwrap();
    for (case, mode) in ["aggregate", "destination"].into_iter().enumerate() {
        let limit = Arc::new(if case == 0 {
            RepairTransferLimit::new(rate)
        } else {
            RepairTransferLimit::with_destination_limit(None, rate)
        });
        let replica_sets: Vec<_> = groups.iter().map(|cluster| {
            let endpoints = cluster.data_endpoints();
            let mut replicas = RemoteReplicaSet::connect(&endpoints, 2, 2, &options).unwrap();
            replicas.set_repair_transfer_limit(Some(Arc::clone(&limit)));
            replicas
        }).collect();
        let gate = Barrier::new(replica_sets.len() + 1);
        let (repairs, mut publications) = std::thread::scope(|scope| {
            let workers: Vec<_> = replica_sets.into_iter().map(|mut replicas| {
                let gate = &gate;
                scope.spawn(move || {
                    gate.wait();
                    let start = Instant::now();
                    for index in case * PAGES..(case + 1) * PAGES {
                        let report = replicas.repair_chunk(&page(index)).unwrap();
                        assert_eq!(report.members[2], PageRepairStatus::Installed);
                    }
                    (start, Instant::now())
                })
            }).collect();
            gate.wait();
            let publications: Vec<_> = (0..32).map(|index| {
                let start = Instant::now();
                publish(&mut foreground, case * 32 + index);
                (start, Instant::now())
            }).collect();
            let repairs: Vec<_> = workers.into_iter().map(|worker| worker.join().unwrap()).collect();
            (repairs, publications)
        });
        let (first, last) = (
            repairs.iter().map(|(start, _)| *start).min().unwrap(),
            repairs.iter().map(|(_, end)| *end).max().unwrap(),
        );
        let min_slots = if case == 0 { 2 * PAGES - 1 } else { PAGES - 1 };
        assert!(last.duration_since(first) >= Duration::from_millis(250 * min_slots as u64));
        publications.retain(|(start, end)| repairs.iter().all(|(left, right)| start < right && left < end));
        assert!(publications.len() >= 16, "insufficient publications overlapping both destinations");
        let mut elapsed: Vec<_> = publications.iter().map(|(start, end)| end.duration_since(*start)).collect();
        elapsed.sort_unstable();
        let samples = elapsed.len();
        let p95 = elapsed[(samples * 95).div_ceil(100) - 1].as_nanos();
        eprintln!(
            "NATIVE_REPAIR_DESTINATIONS mode={mode} destinations=2 payload_B={} elapsed_ns={} publication_samples={samples} publication_p95_ns={p95}",
            2 * PAGES * PARTS * PART.len(), last.duration_since(first).as_nanos(),
        );
    }
}

#[test]
#[ignore = "release-mode publication benchmark with concurrent network clients"]
fn measure_concurrent_native_publication() {
    use crate::cluster::meta_server::native_object_path_tests::allocation_measurement;
    const PER_CLIENT: usize = 64;
    const PAYLOAD: [u8; 4096] = [63; 4096];
    let trace_publication = std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_CONCURRENT_PUBLICATION").is_some();
    let borrow_allocation = std::env::var("MATRIXOBJECT_NATIVE_BORROW_ALLOCATION").as_deref() == Ok("true");
    let trace_durability = std::env::var_os("MATRIXOBJECT_TEST_TRACE_REPLICA_DURABILITY").is_some();
    assert!(!trace_durability || trace_publication, "durability correlation requires client publication tracing");
    let publisher_timeout = std::env::var("MATRIXOBJECT_NATIVE_PUBLISHER_REPLICA_TIMEOUT_MS")
        .ok().map(|value| {
            let millis: u64 = value.parse().expect("invalid benchmark publisher replica timeout");
            assert!(millis > 0 && millis <= 120_000, "publisher replica timeout must be in 1..=120000 ms");
            eprintln!("NATIVE_CONCURRENT_PUBLISHER_REPLICA_TIMEOUT ms={millis}");
            Duration::from_millis(millis)
        });
    let measure_allocation_phases =
        std::env::var_os("MATRIXOBJECT_NATIVE_MEASURE_CONCURRENT_ALLOCATION_PHASES").is_some();
    let measure_allocations = measure_allocation_phases
        || std::env::var_os("MATRIXOBJECT_NATIVE_MEASURE_CONCURRENT_ALLOCATIONS").is_some();
    let starting_objects = std::env::var("MATRIXOBJECT_NATIVE_CONCURRENT_PREFILL_OBJECTS")
        .map(|value| value.parse::<usize>().expect("invalid concurrent publication prefill count"))
        .unwrap_or(0);
    let prefill_clients = std::env::var("MATRIXOBJECT_NATIVE_CONCURRENT_PREFILL_CLIENTS")
        .map(|value| value.parse::<usize>().expect("invalid concurrent publication prefill client count"))
        .unwrap_or(1);
    assert!((1..=8).contains(&prefill_clients), "expected one to eight prefill clients");
    let widths: &[usize] = match std::env::var("MATRIXOBJECT_NATIVE_CONCURRENT_PUBLISHERS").as_deref() {
        Ok("1") => &[1],
        Ok("8") => &[8],
        Err(std::env::VarError::NotPresent) => &[1, 8],
        _ => panic!("expected one or eight concurrent publishers"),
    };
    let control_clients = std::env::var("MATRIXOBJECT_NATIVE_CONTROL_CLIENTS")
        .map(|value| value.parse::<usize>().expect("invalid metadata client count"))
        .unwrap_or_else(|_| usize::from(
            std::env::var_os("MATRIXOBJECT_NATIVE_MEASURE_CONTROL_LATENCY").is_some(),
        ));
    assert!(control_clients <= 8, "at most eight metadata clients are supported");
    let trace_control = control_clients != 0
        && std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_METADATA_READS").is_some();
    let trace_routes =
        std::env::var("MATRIXOBJECT_NATIVE_TRACE_PUBLICATION_ROUTES").as_deref() == Ok("true");
    let trace_mutations =
        std::env::var("MATRIXOBJECT_NATIVE_TRACE_PUBLICATION_MUTATIONS").as_deref() == Ok("true");
    let clock = crate::cluster::consensus_checkpoint::checkpoint_clock_ns;
    let save_prefill = std::env::var_os("MATRIXOBJECT_NATIVE_SAVE_PREFILL");
    let restore_prefill = std::env::var_os("MATRIXOBJECT_NATIVE_RESTORE_PREFILL");
    let settle_seconds = std::env::var("MATRIXOBJECT_NATIVE_PREFILL_SETTLE_SECONDS")
        .map(|value| value.parse::<u64>().expect("invalid publication prefill settling time"))
        .unwrap_or(0);
    if settle_seconds > 0 {
        assert!(settle_seconds <= 300, "prefill settling time supports up to 300 seconds");
        assert!(starting_objects > 0 && save_prefill.is_none() && restore_prefill.is_none(),
            "prefill settling requires a fresh corpus");
    }
    if save_prefill.is_some() || restore_prefill.is_some() {
        assert!(save_prefill.is_none() || restore_prefill.is_none(), "select save or restore");
        assert!(starting_objects > 0 && widths.len() == 1, "select a corpus and one publisher width");
    }
    for &width in widths {
        let cluster = restore_prefill.as_deref().map_or_else(Cluster::new, |snapshot| {
            Cluster::restore_benchmark_prefill(std::path::Path::new(snapshot), starting_objects)
        });
        if restore_prefill.is_none() && starting_objects != 0 {
            let completed = std::sync::atomic::AtomicUsize::new(0);
            let timeout = Cluster::benchmark_prefill_timeout();
            std::thread::scope(|scope| {
                for writer in 0..prefill_clients {
                    let completed = &completed;
                    let mut prefill = cluster.benchmark_client_with_replica_timeout(timeout);
                    scope.spawn(move || {
                        for index in (writer..starting_objects).step_by(prefill_clients) {
                            let key = format!("prefill-{index:08}");
                            let attempt = (index as u128 + 1).to_le_bytes();
                            let mut nonce = [0; 32];
                            nonce[..16].copy_from_slice(&attempt);
                            let mut stage = prefill.begin(
                                "bucket", &key, "prefill", nonce, PAYLOAD.len() as u64, None, 120_000,
                            ).unwrap();
                            let chunk = prefill.allocate(&mut stage, "native-group", PAYLOAD.len() as u64).unwrap();
                            prefill.write_sealed_chunk(&stage, &chunk, &PAYLOAD, attempt).unwrap();
                            prefill.publish(&stage, false).unwrap();
                            let total = completed.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                            if total % 1024 == 0 || total == starting_objects {
                                eprintln!("NATIVE_CONCURRENT_PREFILL clients={width} objects={total}");
                            }
                        }
                    });
                }
            });
            assert_eq!(completed.into_inner(), starting_objects);
        }
        if let Some(snapshot) = save_prefill.as_deref() {
            cluster.save_benchmark_prefill(std::path::Path::new(snapshot), starting_objects);
            eprintln!("NATIVE_CONCURRENT_PREFILL_SAVED objects={starting_objects}");
            return;
        }
        if restore_prefill.is_some() {
            let mut client = cluster.client();
            for index in [0, starting_objects - 1] {
                let key = format!("prefill-{index:08}");
                let pin = client.pin("bucket", &key, 120_000).unwrap();
                assert_eq!(client.read_range(&pin, 0, PAYLOAD.len()).unwrap(), PAYLOAD);
                client.close_pin(&pin).unwrap();
            }
            eprintln!("NATIVE_CONCURRENT_PREFILL clients={width} objects={starting_objects}");
        }
        if settle_seconds > 0 {
            eprintln!("NATIVE_CONCURRENT_PREFILL_SETTLE_START clients={width} seconds={settle_seconds}");
            std::thread::sleep(std::time::Duration::from_secs(settle_seconds));
            eprintln!("NATIVE_CONCURRENT_PREFILL_SETTLE_END clients={width} seconds={settle_seconds}");
        }
        let clients = (0..width)
            .map(|_| cluster.benchmark_client_with_replica_timeout(publisher_timeout))
            .collect::<Vec<_>>();
        let mut controls: Vec<_> = (0..control_clients).map(|index| {
            (cluster.client(), format!("control-object-{index}"))
        }).collect();
        let measure = |client: &mut crate::cluster::native_object_client::NativeObjectClient, key: &str, control: usize, mode| {
            let wall_start = trace_control.then(clock);
            let start = Instant::now();
            let position = client.metadata_position().unwrap();
            let read_elapsed = start.elapsed();
            if let Some(start) = wall_start {
                eprintln!(
                    "NATIVE_METADATA_CLIENT_READ clients={width} control={control} mode={mode} start_ns={start} end_ns={}",
                    clock(),
                );
            }
            let start = Instant::now();
            let pin = client.pin("bucket", key, 120_000).unwrap();
            client.close_pin(&pin).unwrap();
            (position, [read_elapsed, start.elapsed()])
        };
        let report_control = |control: usize, mode: &str, mut samples: [Vec<std::time::Duration>; 2]| {
            for (phase, times) in ["metadata_position", "pin_open_close"].into_iter().zip(&mut samples) {
                assert!(times.len() >= 16, "insufficient {mode} samples for metadata client {control} at width {width}");
                times.sort_unstable();
                let n = times.len();
                let percentile = |p: usize| times[(n * p).div_ceil(100) - 1].as_nanos();
                eprintln!(
                    "NATIVE_METADATA_CONTROL clients={width} control={control} mode={mode} phase={phase} samples={n} p50_ns={} p95_ns={} p99_ns={}",
                    percentile(50), percentile(95), percentile(99),
                );
            }
        };
        for (control, (client, key)) in controls.iter_mut().enumerate() {
            let marker = control as u8 + 1;
            let mut stage = client.begin(
                "bucket", key, "control", [marker; 32], PAYLOAD.len() as u64, None, 120_000,
            ).unwrap();
            let chunk = client.allocate(&mut stage, "native-group", PAYLOAD.len() as u64).unwrap();
            client.write_sealed_chunk(&stage, &chunk, &PAYLOAD, [marker; 16]).unwrap();
            client.publish(&stage, false).unwrap();
            let mut samples = std::array::from_fn(|_| Vec::with_capacity(PER_CLIENT));
            let idle_start = trace_control.then(clock);
            for _ in 0..PER_CLIENT {
                let (_, times) = measure(client, key, control, "idle");
                for (values, time) in samples.iter_mut().zip(times) {
                    values.push(time);
                }
            }
            if let Some(start) = idle_start {
                eprintln!(
                    "NATIVE_METADATA_WINDOW clients={width} control={control} mode=idle start_ns={start} end_ns={}",
                    clock(),
                );
            }
            report_control(control, "idle", samples);
        }
        let start_gate = std::sync::Barrier::new(width + control_clients);
        let writers_left = std::sync::atomic::AtomicUsize::new(width);
        let ownership_offsets = cluster.ownership_group_offsets();
        let block_sample = cluster.sample_block_writes();
        let before = cluster_write_bytes(&cluster);
        let trace_checkpoints =
            std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_CHECKPOINTS").is_some();
        let trace_metadata = trace_control || trace_routes || trace_mutations || trace_checkpoints;
        let metadata_offsets = trace_metadata.then(|| cluster.metadata_trace_offsets());
        if trace_publication {
            eprintln!("NATIVE_CONCURRENT_PUBLICATION_START clients={width}");
        }
        let started = Instant::now();
        let concurrent_start = trace_metadata.then(clock);
        let (mut samples, control_samples, allocations, phase_allocations) = std::thread::scope(|scope| {
            let controllers: Vec<_> = controls.into_iter().enumerate().map(|(control, (mut client, key))| {
                let start_gate = &start_gate;
                let writers_left = &writers_left;
                scope.spawn(move || {
                    let mut samples = std::array::from_fn(|_| Vec::with_capacity(PER_CLIENT));
                    let mut last_position = 0;
                    start_gate.wait();
                    for _ in 0..PER_CLIENT {
                        let (position, times) = measure(&mut client, &key, control, "concurrent");
                        assert!(position >= last_position);
                        last_position = position;
                        if writers_left.load(std::sync::atomic::Ordering::Acquire) == 0 {
                            break;
                        }
                        for (values, time) in samples.iter_mut().zip(times) {
                            values.push(time);
                        }
                    }
                    samples
                })
            }).collect();
            let requests = clients.into_iter().enumerate().map(|(writer, mut client)| {
                let start_gate = &start_gate;
                let writers_left = &writers_left;
                scope.spawn(move || {
                    let mut timings = Vec::with_capacity(PER_CLIENT);
                    let mut allocations = (0, 0);
                    let mut phase_allocations = [(0, 0); 4];
                    start_gate.wait();
                    for object in 0..PER_CLIENT {
                        let id = writer * PER_CLIENT + object + 1;
                        let key = format!("concurrent-{id:08}");
                        let mut nonce = [0; 32];
                        let attempt = (id as u128).to_le_bytes();
                        nonce[..16].copy_from_slice(&attempt);
                        if measure_allocations {
                            allocation_measurement::start();
                        }
                        let mut previous = (0, 0);
                        let mut record_phase = |index: usize, counts: (u64, u64)| {
                            phase_allocations[index].0 += counts.0 - previous.0;
                            phase_allocations[index].1 += counts.1 - previous.1;
                            previous = counts;
                        };
                        let start = Instant::now();
                        let mut stage = client.begin(
                            "bucket", &key, "writer", nonce, PAYLOAD.len() as u64, None, 120_000,
                        ).unwrap();
                        let begun = trace_publication.then(Instant::now);
                        if measure_allocation_phases {
                            record_phase(0, allocation_measurement::snapshot());
                        }
                        let (index, allocation_phases) = if trace_publication {
                            let (index, phases) = client.measure_allocate_index(
                                &mut stage, Some("native-group"), PAYLOAD.len() as u64,
                            ).unwrap();
                            (index, Some(phases))
                        } else {
                            (client.allocate_index(&mut stage, "native-group", PAYLOAD.len() as u64)
                                .unwrap(), None)
                        };
                        let allocation = &stage.chunks[index];
                        let owned = (!borrow_allocation).then(|| allocation.clone());
                        let owned = owned.as_ref().unwrap_or(allocation);
                        let allocated = trace_publication.then(Instant::now);
                        if measure_allocation_phases {
                            record_phase(1, allocation_measurement::snapshot());
                        }
                        // Member timings are available only for the combined create path.
                        let mut replica_acks = [Duration::ZERO; 3];
                        let write_phases = if trace_publication {
                            client.measure_sealed_chunk_write(
                                &stage, owned, &PAYLOAD, attempt, true, Some(&mut replica_acks),
                            ).unwrap()
                        } else {
                            client.write_sealed_chunk(&stage, owned, &PAYLOAD, attempt).unwrap();
                            [Duration::ZERO; 4]
                        };
                        let written = trace_publication.then(Instant::now);
                        if measure_allocation_phases {
                            record_phase(2, allocation_measurement::snapshot());
                        }
                        let (published, publish_phases) = if trace_publication {
                            let (published, phases) = client.measure_publish(&stage).unwrap();
                            (published, Some(phases))
                        } else {
                            (client.publish(&stage, false).unwrap(), None)
                        };
                        let finished = Instant::now();
                        if measure_allocations {
                            let (calls, bytes) = allocation_measurement::finish();
                            if measure_allocation_phases {
                                record_phase(3, (calls, bytes));
                            }
                            allocations.0 += calls;
                            allocations.1 += bytes;
                        }
                        let phases = trace_publication.then(|| {
                            let (begun, allocated, written) =
                                (begun.unwrap(), allocated.unwrap(), written.unwrap());
                            let chunk = trace_durability.then(|| {
                                let extent = owned.extent.as_ref().unwrap();
                                (extent.volume_id, extent.chunk_id)
                            });
                            (
                                [begun - start, allocated - begun, written - allocated, finished - written],
                                allocation_phases.unwrap(),
                                write_phases,
                                replica_acks,
                                publish_phases.unwrap(),
                                chunk,
                            )
                        });
                        timings.push((finished - start, phases));
                        assert_eq!(published.manifest.length, PAYLOAD.len() as u64);
                    }
                    writers_left.fetch_sub(1, std::sync::atomic::Ordering::Release);
                    (timings, allocations, phase_allocations)
                })
            }).collect::<Vec<_>>();
            let mut samples = Vec::with_capacity(width * PER_CLIENT);
            let mut allocations = (0, 0);
            let mut phase_allocations = [(0, 0); 4];
            for task in requests {
                let (timings, (calls, bytes), per_phase) = task.join().unwrap();
                for (total, (calls, requested)) in phase_allocations.iter_mut().zip(per_phase) {
                    total.0 += calls;
                    total.1 += requested;
                }
                samples.extend(timings);
                allocations.0 += calls;
                allocations.1 += bytes;
            }
            let controls = controllers.into_iter().map(|task| task.join().unwrap()).collect::<Vec<_>>();
            (samples, controls, allocations, phase_allocations)
        });
        let elapsed = started.elapsed();
        let after = cluster_write_bytes(&cluster);
        if trace_publication {
            eprintln!("NATIVE_CONCURRENT_PUBLICATION_END clients={width}");
        }
        let concurrent_end = trace_metadata.then(clock);
        let metadata_end_offsets = trace_metadata.then(|| cluster.metadata_trace_offsets());
        if measure_allocations {
            let (calls, bytes) = allocations;
            eprintln!(
                "NATIVE_CONCURRENT_ALLOC clients={width} corpus={starting_objects} samples={} calls={calls} requested={bytes}",
                samples.len(),
            );
        }
        if measure_allocation_phases {
            assert_eq!(phase_allocations.iter().map(|counter| counter.0).sum::<u64>(), allocations.0);
            assert_eq!(phase_allocations.iter().map(|counter| counter.1).sum::<u64>(), allocations.1);
            for (phase, (calls, requested)) in
                ["begin", "allocate", "write", "publish"].into_iter().zip(phase_allocations)
            {
                eprintln!(
                    "NATIVE_CONCURRENT_ALLOC_PHASE clients={width} corpus={starting_objects} phase={phase} samples={} calls={calls} requested={requested}",
                    samples.len(),
                );
            }
        }
        if let Some(sample) = block_sample {
            let sectors = sample.written_sectors();
            let written = sectors.checked_mul(512).expect("block device write count overflow");
            let batching = std::env::var_os("MATRIXOBJECT_TEST_DISABLE_OWNERSHIP_BATCHING").is_none();
            eprintln!(
                "NATIVE_CONCURRENT_BLOCK clients={width} ownership_batching={batching} objects={} sectors_written={sectors} device_write_bytes={written} logical_bytes={}",
                samples.len(), samples.len() * PAYLOAD.len(),
            );
        }
        if let Some((start, end)) = concurrent_start.zip(concurrent_end) {
            eprintln!(
                "NATIVE_METADATA_WINDOW clients={width} mode=concurrent start_ns={start} end_ns={end}",
            );
            cluster.report_metadata_worker_trace(
                &format!("clients={width}"),
                metadata_offsets.as_deref().zip(metadata_end_offsets.as_deref()),
            );
        }
        for (control, samples) in control_samples.into_iter().enumerate() {
            report_control(control, "concurrent", samples);
        }
        let baseline = std::env::var_os("MATRIXOBJECT_NATIVE_DATA_TEST_BIN").is_some();
        let groups = cluster.ownership_groups_since(&ownership_offsets, width);
        if std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_REPLICA_PROBE_LOCKS").is_some()
            || std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_REPLICA_PROBE_DISPATCH").is_some()
        {
            cluster.report_native_probe_locks(&ownership_offsets, width);
        }
        samples.sort_unstable_by_key(|(total, _)| *total);
        let percentile =
            |percent: usize| samples[(samples.len() * percent).div_ceil(100) - 1].0.as_nanos();
        if trace_publication {
            let phase_names = [
                "begin", "allocate", "write", "publish",
                "allocate_route", "allocate_connect", "allocate_probe", "allocate_extend",
                "publish_route", "publish_verify", "publish_commit",
            ];
            let mut phase_samples = Vec::with_capacity(samples.len());
            for (index, phase) in phase_names.into_iter().enumerate() {
                phase_samples.clear();
                phase_samples.extend(samples.iter().map(|(_, phases)| {
                    let (publication, allocation, _, _, publishing, _) = phases.as_ref().unwrap();
                    publication.iter().chain(allocation).chain(publishing).copied().nth(index).unwrap()
                }));
                phase_samples.sort_unstable();
                let p50 = phase_samples[(phase_samples.len() * 50).div_ceil(100) - 1].as_nanos();
                let p95 = phase_samples[(phase_samples.len() * 95).div_ceil(100) - 1].as_nanos();
                eprintln!(
                    "NATIVE_CONCURRENT_PHASE clients={width} corpus={starting_objects} phase={phase} samples={} p50_ns={p50} p95_ns={p95}",
                    phase_samples.len(),
                );
            }
            let mut durability_tails = std::collections::BTreeSet::new();
            for (total, phases) in samples.iter().rev().take(5) {
                let (publication, allocation, writing, replica_acks, publishing, chunk) = phases.unwrap();
                let [begin, allocate, write, publish] = publication.map(|time| time.as_nanos());
                let [route, connect, probe, extend] = allocation.map(|time| time.as_nanos());
                let [write_route, initialize, write_probe, send_wait] = writing.map(|time| time.as_nanos());
                let [ack0, ack1, ack2] = replica_acks.map(|time| time.as_nanos());
                let [publish_route, verify, commit] = publishing.map(|time| time.as_nanos());
                eprintln!(
                    "NATIVE_CONCURRENT_TAIL clients={width} corpus={starting_objects} total_ns={} begin_ns={begin} allocate_ns={allocate} write_ns={write} publish_ns={publish} route_ns={route} connect_ns={connect} probe_ns={probe} extend_ns={extend} publish_route_ns={publish_route} verify_ns={verify} commit_ns={commit} write_route_ns={write_route} initialize_ns={initialize} write_probe_ns={write_probe} send_wait_ns={send_wait} ack0_ns={ack0} ack1_ns={ack1} ack2_ns={ack2}",
                    total.as_nanos(),
                );
                if let Some((volume, chunk)) = chunk {
                    durability_tails.insert((u128::from(volume), u128::from(chunk)));
                    eprintln!(
                        "NATIVE_CONCURRENT_DURABILITY_TAIL clients={width} corpus={starting_objects} volume={volume} chunk={chunk} ack0_ns={ack0} ack1_ns={ack1} ack2_ns={ack2}",
                    );
                }
            }
            if trace_durability {
                let p95_index = (samples.len() * 95).div_ceil(100) - 1;
                let first = p95_index.saturating_sub(2);
                let last = (p95_index + 2).min(samples.len() - 1);
                for (offset, (total, phases)) in samples[first..=last].iter().enumerate() {
                    let (publication, allocation, writing, acks, publishing, chunk) =
                        phases.as_ref().expect("publication tracing records phases");
                    let (volume, chunk) = chunk.expect("durability tracing records the published chunk");
                    durability_tails.insert((u128::from(volume), u128::from(chunk)));

                    let [begin, allocate, write, publish] = publication.map(|time| time.as_nanos());
                    let [allocate_route, _, _, extend] = allocation.map(|time| time.as_nanos());
                    let [_, _, _, send_wait] = writing.map(|time| time.as_nanos());
                    let [publish_route, _, publish_commit] = publishing.map(|time| time.as_nanos());
                    let [ack0, ack1, ack2] = acks.map(|time| time.as_nanos());
                    let rank = first + offset + 1;
                    eprintln!(
                        "NATIVE_CONCURRENT_P95_COHORT corpus={starting_objects} rank={rank} total_ns={} begin_ns={begin} allocate_ns={allocate} write_ns={write} publish_ns={publish} allocate_route_ns={allocate_route} extend_ns={extend} send_wait_ns={send_wait} publish_route_ns={publish_route} publish_commit_ns={publish_commit} volume={volume} chunk={chunk} ack0_ns={ack0} ack1_ns={ack1} ack2_ns={ack2}",
                        total.as_nanos(),
                    );
                }
                cluster.report_replica_durability_trace(starting_objects, &durability_tails, Some(&ownership_offsets));
            }
        }
        eprintln!(
            "NATIVE_CONCURRENT baseline={baseline} clients={width} objects={} data_B={} meta_B={} logical_B={} elapsed_ms={} p50_ns={} p95_ns={} p99_ns={} groups={groups:?} starting_objects={starting_objects}",
            samples.len(), after.0 - before.0, after.1 - before.1, samples.len() * PAYLOAD.len(),
            elapsed.as_millis(), percentile(50), percentile(95), percentile(99),
        );
    }
}
