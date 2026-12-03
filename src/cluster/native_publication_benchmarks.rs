// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::native_object_path_tests::{cluster_write_bytes, Cluster};
use std::time::Instant;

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

    let extended = std::env::var_os("MATRIXOBJECT_NATIVE_EXTENDED_REPAIR_CATALOG").is_some();
    let (large_corpus, pairs, pages_per_repair) = if extended {
        (16_384, 128, 2)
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
    let publish = |client: &mut crate::cluster::native_object_client::NativeObjectClient, index: usize| {
        let key = format!("repair-publish-{index:08}");
        let attempt = (index as u128 + 1).to_le_bytes();
        let mut nonce = [0; 32];
        nonce[..16].copy_from_slice(&attempt);
        let mut stage = client.begin("bucket", &key, "writer", nonce, PAYLOAD.len() as u64, None, 120_000).unwrap();
        let owned = client.allocate(&mut stage, "native-group", PAYLOAD.len() as u64).unwrap();
        client.write_sealed_chunk(&stage, &owned, &PAYLOAD, attempt).unwrap();
        let published = client.publish(&stage, false).unwrap();
        assert_eq!(published.manifest.length, PAYLOAD.len() as u64);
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
    let clusters = [Cluster::new(), Cluster::new()];
    let seed = vec![19; 32 * 1024];
    let fixtures = std::array::from_fn::<_, 2, _>(|cohort| {
        let corpus = sizes[cohort];
        let cluster = &clusters[cohort];
        let mut client = cluster.client();
        for index in 0..corpus {
            publish(&mut client, index);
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
            std::array::from_fn::<Vec<u128>, 3, _>(|_| Vec::new()),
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
        let mut reports = [[(0, 0, 0, 0); 3]; 2];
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
                    allocation_measurement::start();
                    let start = Instant::now();
                    publish(client, index);
                    let end = Instant::now();
                    let calls = allocation_measurement::finish().0;
                    (start, end, calls)
                };
                let (start, end, calls) = if condition == 0 {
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
                reports[cohort][condition] = ((end - start).as_nanos(), calls, after.0 - before.0, after.1 - before.1);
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
                for (condition, (elapsed, calls, data, meta)) in
                    reports[cohort].into_iter().take(conditions).enumerate()
                {
                    latency[condition].push(elapsed);
                    allocation_calls[condition] += calls;
                    storage_writes[condition] += data;
                    metadata_writes[condition] += meta;
                }
            }
        }
    }
    for (corpus, (mut latency, allocation_calls, storage_writes, metadata_writes,
        repair_only_writes, repair_only_elapsed)) in sizes.into_iter().zip(measurements) {
        let minimum_pairs = if extended { 100 } else { 1 };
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
        for (index, condition) in ["idle", "repair", "paced_repair"].into_iter().take(conditions).enumerate() {
            let samples = &mut latency[index];
            samples.sort_unstable();
            let count = samples.len();
            let percentile = |p: usize| samples[(count * p).div_ceil(100) - 1];
            eprintln!(
                "NATIVE_PUBLICATION_REPAIR corpus={corpus} condition={condition} pairs={count} p50_ns={} p95_ns={} p99_ns={} max_ns={} allocations={} data_B={} meta_B={} logical_B={}",
                percentile(50), percentile(95), percentile(99), samples[count - 1],
                allocation_calls[index], storage_writes[index], metadata_writes[index],
                count * PAYLOAD.len(),
            );
        }
    }
}

#[test]
#[ignore = "release-mode publication benchmark with concurrent network clients"]
fn measure_concurrent_native_publication() {
    const PER_CLIENT: usize = 64;
    const PAYLOAD: [u8; 4096] = [63; 4096];
    let measure_control = std::env::var_os("MATRIXOBJECT_NATIVE_MEASURE_CONTROL_LATENCY").is_some();
    for width in [1, 8] {
        let cluster = Cluster::new();
        let clients = (0..width).map(|_| cluster.client()).collect::<Vec<_>>();
        let mut control = measure_control.then(|| cluster.client());
        let measure = |client: &mut crate::cluster::native_object_client::NativeObjectClient| {
            let start = Instant::now();
            let position = client.metadata_position().unwrap();
            let read_elapsed = start.elapsed();
            let start = Instant::now();
            let pin = client.pin("bucket", "control-object", 120_000).unwrap();
            client.close_pin(&pin).unwrap();
            (position, [read_elapsed, start.elapsed()])
        };
        let report_control = |mode: &str, mut samples: [Vec<std::time::Duration>; 2]| {
            for (phase, times) in ["metadata_position", "pin_open_close"].into_iter().zip(&mut samples) {
                assert!(times.len() >= 16, "insufficient {mode} control samples at width {width}");
                times.sort_unstable();
                let n = times.len();
                let percentile = |p: usize| times[(n * p).div_ceil(100) - 1].as_nanos();
                eprintln!(
                    "NATIVE_METADATA_CONTROL clients={width} mode={mode} phase={phase} samples={n} p50_ns={} p95_ns={} p99_ns={}",
                    percentile(50), percentile(95), percentile(99),
                );
            }
        };
        if let Some(client) = control.as_mut() {
            let mut stage = client.begin(
                "bucket", "control-object", "control", [1; 32], PAYLOAD.len() as u64, None, 120_000,
            ).unwrap();
            let chunk = client.allocate(&mut stage, "native-group", PAYLOAD.len() as u64).unwrap();
            client.write_sealed_chunk(&stage, &chunk, &PAYLOAD, [1; 16]).unwrap();
            client.publish(&stage, false).unwrap();
            let mut samples = std::array::from_fn(|_| Vec::with_capacity(PER_CLIENT));
            for _ in 0..PER_CLIENT {
                let (_, times) = measure(client);
                for (values, time) in samples.iter_mut().zip(times) {
                    values.push(time);
                }
            }
            report_control("idle", samples);
        }
        let start_gate = std::sync::Barrier::new(width + usize::from(measure_control));
        let writers_left = std::sync::atomic::AtomicUsize::new(width);
        let before = cluster_write_bytes(&cluster);
        let started = Instant::now();
        let (mut samples, control_samples) = std::thread::scope(|scope| {
            let controller = control.map(|mut client| {
                let start_gate = &start_gate;
                let writers_left = &writers_left;
                scope.spawn(move || {
                    let mut samples = std::array::from_fn(|_| Vec::with_capacity(PER_CLIENT));
                    let mut last_position = 0;
                    start_gate.wait();
                    for _ in 0..PER_CLIENT {
                        let (position, times) = measure(&mut client);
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
            });
            let requests = clients.into_iter().enumerate().map(|(writer, mut client)| {
                let start_gate = &start_gate;
                let writers_left = &writers_left;
                scope.spawn(move || {
                    let mut timings = Vec::with_capacity(PER_CLIENT);
                    start_gate.wait();
                    for object in 0..PER_CLIENT {
                        let id = writer * PER_CLIENT + object + 1;
                        let key = format!("concurrent-{id:08}");
                        let mut nonce = [0; 32];
                        let attempt = (id as u128).to_le_bytes();
                        nonce[..16].copy_from_slice(&attempt);
                        let start = Instant::now();
                        let mut stage = client.begin(
                            "bucket", &key, "writer", nonce, PAYLOAD.len() as u64, None, 120_000,
                        ).unwrap();
                        let owned = client.allocate(&mut stage, "native-group", PAYLOAD.len() as u64)
                            .unwrap();
                        client.write_sealed_chunk(&stage, &owned, &PAYLOAD, attempt).unwrap();
                        let published = client.publish(&stage, false).unwrap();
                        timings.push(start.elapsed());
                        assert_eq!(published.manifest.length, PAYLOAD.len() as u64);
                    }
                    writers_left.fetch_sub(1, std::sync::atomic::Ordering::Release);
                    timings
                })
            }).collect::<Vec<_>>();
            let samples = requests.into_iter().flat_map(|task| task.join().unwrap()).collect::<Vec<_>>();
            (samples, controller.map(|task| task.join().unwrap()))
        });
        let elapsed = started.elapsed();
        let after = cluster_write_bytes(&cluster);
        if let Some(samples) = control_samples {
            report_control("concurrent", samples);
        }
        let baseline = std::env::var_os("MATRIXOBJECT_NATIVE_DATA_TEST_BIN").is_some();
        let groups = cluster.ownership_groups();
        samples.sort_unstable();
        let percentile =
            |percent: usize| samples[(samples.len() * percent).div_ceil(100) - 1].as_nanos();
        eprintln!(
            "NATIVE_CONCURRENT baseline={baseline} clients={width} objects={} data_B={} meta_B={} logical_B={} elapsed_ms={} p50_ns={} p95_ns={} p99_ns={} groups={groups:?}",
            samples.len(), after.0 - before.0, after.1 - before.1, samples.len() * PAYLOAD.len(),
            elapsed.as_millis(), percentile(50), percentile(95), percentile(99),
        );
    }
}
