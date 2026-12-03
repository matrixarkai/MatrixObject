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

    const PAIRS: usize = 48;
    const PAGES_PER_REPAIR: usize = 4;
    const PAYLOAD: [u8; 4096] = [44; 4096];
    let transfer_rate = std::env::var("MATRIXOBJECT_NATIVE_REPAIR_TRANSFER_MIB_PER_SEC")
        .ok()
        .map(|value| value.parse::<std::num::NonZeroU32>().unwrap());
    for corpus in [128, 4096] {
        let cluster = Cluster::new();
        let mut client = cluster.client();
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
        for index in 0..corpus {
            publish(&mut client, index);
        }
        let endpoints = cluster.data_endpoints();
        let options = ReplicaClientOptions {
            max_payload_bytes: 64 * 1024,
            read_timeout: Duration::from_secs(5),
            ..Default::default()
        };
        let page = |index| PageId {
            chunk_id: ChunkId::new(81, 1).unwrap(),
            page_index: index as u64,
        };
        let seed = vec![19; 32 * 1024];
        for endpoint in &endpoints[..2] {
            let mut replica = RemoteReplicaClient::connect(endpoint, &options).unwrap();
            for index in 0..2 * PAIRS * PAGES_PER_REPAIR {
                replica.write_chunk(page(index), 0, &seed).unwrap();
            }
        }
        let mut repair = RemoteReplicaSet::connect(&endpoints, 2, 2, &options).unwrap();
        if let Some(rate) = transfer_rate {
            repair.set_repair_transfer_limit(Some(std::sync::Arc::new(RepairTransferLimit::new(rate))));
        }
        let mut latency = [Vec::new(), Vec::new()];
        let mut allocation_calls = [0, 0];
        let mut storage_writes = [0, 0];
        let mut metadata_writes = [0, 0];
        let mut repair_only_writes = (0, 0);
        let mut repair_only_elapsed = Duration::ZERO;
        let repair_pages = |repair: &mut RemoteReplicaSet, batch| {
            for index in batch * PAGES_PER_REPAIR..(batch + 1) * PAGES_PER_REPAIR {
                let report = repair.repair_chunk(&page(index)).unwrap();
                assert_eq!(report.members[2], PageRepairStatus::Installed);
            }
        };
        for pair in 0..PAIRS {
            let mut reports = [(0, 0, 0, 0); 2];
            let mut overlaps = false;
            for condition in [pair % 2, 1 - pair % 2] {
                let index = corpus + pair * 2 + condition;
                let before = cluster_write_bytes(&cluster);
                let measure = |client: &mut _| {
                    allocation_measurement::start();
                    let start = Instant::now();
                    publish(client, index);
                    let end = Instant::now();
                    let calls = allocation_measurement::finish().0;
                    (start, end, calls)
                };
                let (start, end, calls) = if condition == 0 {
                    measure(&mut client)
                } else {
                    let gate = std::sync::Barrier::new(2);
                    std::thread::scope(|scope| {
                        let worker = scope.spawn(|| {
                            gate.wait();
                            let started = Instant::now();
                            repair_pages(&mut repair, pair);
                            (started, Instant::now())
                        });
                        gate.wait();
                        let publication = measure(&mut client);
                        let (repair_start, repair_end) = worker.join().unwrap();
                        overlaps = publication.0 < repair_end && repair_start < publication.1;
                        publication
                    })
                };
                let after = cluster_write_bytes(&cluster);
                reports[condition] = ((end - start).as_nanos(), calls, after.0 - before.0, after.1 - before.1);
            }
            if overlaps {
                let before = cluster_write_bytes(&cluster);
                let repair_started = Instant::now();
                repair_pages(&mut repair, PAIRS + pair);
                repair_only_elapsed += repair_started.elapsed();
                let after = cluster_write_bytes(&cluster);
                repair_only_writes.0 += after.0 - before.0;
                repair_only_writes.1 += after.1 - before.1;
                for (condition, (elapsed, calls, data, meta)) in reports.into_iter().enumerate() {
                    latency[condition].push(elapsed);
                    allocation_calls[condition] += calls;
                    storage_writes[condition] += data;
                    metadata_writes[condition] += meta;
                }
            }
        }
        assert!(!latency[0].is_empty(), "no publications overlapped repair");
        eprintln!(
            "NATIVE_REPAIR_CONTROL corpus={corpus} batches={} pages_per_batch={PAGES_PER_REPAIR} data_B={} meta_B={} elapsed_ns={} limit_mib_per_sec={}",
            latency[0].len(), repair_only_writes.0, repair_only_writes.1,
            repair_only_elapsed.as_nanos(), transfer_rate.map_or(0, |rate| rate.get()),
        );
        for (index, condition) in ["idle", "repair"].into_iter().enumerate() {
            let samples = &mut latency[index];
            samples.sort_unstable();
            let count = samples.len();
            let p95 = samples[(count * 95).div_ceil(100) - 1];
            eprintln!(
                "NATIVE_PUBLICATION_REPAIR corpus={corpus} condition={condition} pairs={count} p50_ns={} p95_ns={p95} max_ns={} allocations={} data_B={} meta_B={} logical_B={}",
                samples[(count * 50).div_ceil(100) - 1], samples[count - 1],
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
    for width in [1, 8] {
        let cluster = Cluster::new();
        let clients = (0..width).map(|_| cluster.client()).collect::<Vec<_>>();
        let start_gate = std::sync::Barrier::new(width);
        let before = cluster_write_bytes(&cluster);
        let started = Instant::now();
        let mut samples = std::thread::scope(|scope| {
            let requests = clients.into_iter().enumerate().map(|(writer, mut client)| {
                let start_gate = &start_gate;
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
                    timings
                })
            }).collect::<Vec<_>>();
            requests.into_iter().flat_map(|task| task.join().unwrap()).collect::<Vec<_>>()
        });
        let elapsed = started.elapsed();
        let after = cluster_write_bytes(&cluster);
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
