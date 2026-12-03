// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::native_object_path_tests::{cluster_write_bytes, Cluster};
use std::time::Instant;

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
