// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use crate::cluster::{
    ChunkGroupCatalog, ChunkGroupConfig, ChunkGroupIdentity, MetaClientOptions, MetaRaftOptions,
    RemoteMetaClient, RemoteReplicaClient, ReplicaClientOptions, ReplicaNodeOptions, ReplicaNodeServer,
};
use std::path::Path;
use std::time::{Duration, Instant};

#[path = "../../tests/node_regime/node_regime_tls.rs"]
mod retirement_tls;

#[test]
fn authenticated_retirement_verifies_each_member_before_completion() {
    const CAPACITY: u64 = 1 << 30;
    const MAX_PAGES: usize = 1024;
    use crate::cluster::log_chunk_store::LogChunkStore;
    use crate::cluster::log_op::LogOpRequest;
    use crate::cluster::native_object_commands::{
        NativeObjectRead, NativeObjectRequest, NativeRetirementCheck, NativeRetirementCursor,
    };
    use crate::cluster::{ApiTlsConfig, ApiTlsOptions, ReplicaHeartbeatOptions};
    use crate::native_object_outcome::{
        native_operation::Operation, NativeEmptyStageRetirement, NativeObjectChange, NativeStageExpiry,
    };

    let certificates = retirement_tls::TlsFiles::new();
    let tls = ApiTlsConfig::load(&ApiTlsOptions {
        ca_certificate: certificates.path("ca.pem"),
        certificate: certificates.path("peer.pem"),
        private_key: certificates.path("peer.key"),
    })
    .unwrap();
    let directories: Vec<_> = (0..3)
        .map(|index| certificates.path(format!("member-{index}")))
        .collect();
    let mut stores = Vec::new();
    let mut incarnations = Vec::new();
    for directory in &directories {
        std::fs::create_dir(directory).unwrap();
        let mut store = LogChunkStore::open(&directory.join("logchunks")).unwrap();
        store.set_publication_writes(true);
        incarnations.push(
            store
                .apply(&LogOpRequest::storage_probe())
                .unwrap()
                .storage_incarnation()
                .unwrap(),
        );
        stores.push(store);
    }
    let mut service = crate::native_object_outcome_tests::service();
    service.cluster_features.raised |= crate::cluster_features::FEATURE_NATIVE_PARTIAL_REPLACEMENT;
    for (mut operation, now) in crate::native_object_outcome_tests::commands()
        .into_iter()
        .take(2)
    {
        if let Operation::Extend(extend) = &mut operation {
            let binding = extend
                .chunk
                .as_mut()
                .unwrap()
                .initialization
                .as_mut()
                .unwrap();
            for (member, root) in binding.replicas.iter_mut().zip(&incarnations) {
                member.storage_incarnation = root.to_vec();
            }
        }
        NativeObjectChange::decide(&service, operation, now)
            .unwrap()
            .apply(&mut service)
            .unwrap();
    }
    let owned = service.native_objects.owned_chunks(2).next().unwrap();
    let binding = owned.initialization.as_ref().unwrap();
    let extent = owned.extent.as_ref().unwrap();
    let mut checks = Vec::new();
    let mut paths = Vec::new();
    for (((mut store, root), directory), member) in stores
        .into_iter()
        .zip(incarnations)
        .zip(&directories)
        .zip(&binding.replicas)
    {
        let init = member.initialization.as_slice().try_into().unwrap();
        let initialize = LogOpRequest::initialize_publication(
            extent.volume_id,
            extent.chunk_id,
            binding.chunk_generation,
            binding.writer_epoch,
            init,
        )
        .for_storage(root, init);
        store.apply(&initialize).unwrap();
        paths.push(directory.join(format!(
            "logchunks/{:016x}-{:016x}.log",
            extent.volume_id, extent.chunk_id,
        )));
        checks.push(NativeRetirementCheck {
            retirement_position: service.placement_commit_index + 1,
            allocation_id: owned.allocation_id,
            member: Some(member.clone()),
            chunk_generation: binding.chunk_generation,
            writer_epoch: binding.writer_epoch,
        });
    }
    let group_name = extent.group.clone();
    let members = binding
        .replicas
        .iter()
        .map(|member| member.member_id.clone())
        .collect();
    let expiry = service.native_objects.stage_start(2).unwrap().expires_at_ms;
    let revision = service.native_objects.stage_revision(2).unwrap();
    NativeObjectChange::decide(
        &service,
        Operation::ExpireStage(NativeStageExpiry {
            stage_id: 2,
            expected_revision: revision,
            expected_expiry: expiry,
        }),
        expiry,
    )
    .unwrap()
    .apply(&mut service)
    .unwrap();

    let bind_replica = |address: &str, directory: &Path| {
        ReplicaNodeServer::bind_with_journal(
            address,
            ReplicaNodeOptions {
                tls: Some(tls.clone()),
                capacity_bytes: CAPACITY,
                max_pages: MAX_PAGES,
                publication_writes: true,
                ..Default::default()
            },
            &directory.join("replica.journal"),
        )
        .unwrap()
    };
    let mut replicas: Vec<_> = directories
        .iter()
        .map(|directory| bind_replica("127.0.0.1:0", directory))
        .collect();
    let replica_endpoints: Vec<_> = replicas
        .iter()
        .map(|replica| replica.local_addr().unwrap().to_string())
        .collect();

    let replacement_group = "replacement-group";
    let replacement_members: Vec<_> = (0..3).map(|index| format!("replacement-{index}")).collect();
    let replacement_replicas: Vec<_> = replacement_members.iter().map(|member| {
        let directory = certificates.path(member);
        std::fs::create_dir(&directory).unwrap();
        bind_replica("127.0.0.1:0", &directory)
    }).collect();
    let replacement_endpoints = replacement_replicas.iter()
        .map(|replica| replica.local_addr().unwrap().to_string())
        .collect();

    let mut metadata = MetaNodeServer::bind(
        "127.0.0.1:0",
        MetaNodeOptions {
            tls: Some(tls.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    metadata.meta.lock().unwrap().service = service;
    metadata
        .seed_chunk_groups(
            ChunkGroupCatalog::new(vec![ChunkGroupConfig {
                placement_id: group_name.clone(),
                failure_domain: "local".into(),
                identity: Some(ChunkGroupIdentity {
                    version: 3,
                    group_id: 11,
                    node_id: 1,
                    voters: vec![1, 2, 3],
                    capacity_bytes: CAPACITY,
                    max_pages: MAX_PAGES as u64,
                    peer_endpoints: Vec::new(),
                    bootstrap_id: 0,
                    bootstrap_voters: Vec::new(),
                }),
                api_endpoints: replica_endpoints.clone(),
                member_ids: members,
            }, ChunkGroupConfig {
                placement_id: replacement_group.into(),
                failure_domain: "replacement".into(),
                identity: Some(ChunkGroupIdentity {
                    version: 3,
                    group_id: 12,
                    node_id: 1,
                    voters: vec![1, 2, 3],
                    capacity_bytes: CAPACITY,
                    max_pages: MAX_PAGES as u64,
                    peer_endpoints: Vec::new(),
                    bootstrap_id: 0,
                    bootstrap_voters: Vec::new(),
                }),
                api_endpoints: replacement_endpoints,
                member_ids: replacement_members.clone(),
            }])
            .unwrap(),
        )
        .unwrap();
    let raft_directory = certificates.path("raft");
    std::fs::create_dir(&raft_directory).unwrap();
    let peer = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let peer_address = peer.local_addr().unwrap();
    drop(peer);
    let raft_options = MetaRaftOptions {
        node_id: 1,
        group_id: 71,
        peers: [(1, peer_address)].into(),
        directory: raft_directory,
        request_timeout: Duration::from_secs(3),
        checkpoint_after_bytes: 0,
        bootstrap_voters: None,
        peer_tls: None,
        wal_zero_fill_bytes: None,
    };
    metadata.enable_raft(raft_options.clone()).unwrap();
    let endpoint = metadata.local_addr().unwrap();
    let stop = metadata.shutdown_handle();
    let worker = std::thread::spawn(move || metadata.serve().unwrap());
    let options = MetaClientOptions {
        tls: Some(tls.clone()),
        ..Default::default()
    };
    let identity = RemoteMetaClient::connect(&endpoint.to_string(), &options)
        .unwrap()
        .metadata_group_identity()
        .unwrap();
    let configure = |replica: &mut ReplicaNodeServer, check: &NativeRetirementCheck| {
        replica
            .enable_heartbeats(ReplicaHeartbeatOptions {
                placement_id: None,
                tls: Some(tls.clone()),
                node_id: check.member.as_ref().unwrap().member_id.clone(),
                advertised_endpoint: replica.local_addr().unwrap(),
                metadata_endpoints: vec![endpoint],
                interval: Duration::from_secs(1),
                expected_metadata_identity: Some(identity.clone()),
            })
            .unwrap();
    };

    // Wait for a quorum-confirmed catalog read before exercising retirement.
    let mut client = RemoteMetaClient::connect(&endpoint.to_string(), &options).unwrap();
    let until = Instant::now() + Duration::from_secs(5);
    let query = NativeObjectRequest::query(NativeObjectRead {
        kind: 5,
        stage_id: 2,
        retirement: Some(checks[0].clone()),
        ..Default::default()
    });
    while client.native_object(query.clone()).is_err() {
        assert!(
            Instant::now() < until,
            "metadata leader did not become ready"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    let discovered = client
        .next_native_retirement(NativeRetirementCursor::default())
        .unwrap()
        .unwrap();
    let cursor = discovered.cursor.unwrap();
    assert_eq!(cursor.stage_id, 2);
    assert_eq!(cursor.allocation_id, checks[0].allocation_id);
    assert_eq!(
        discovered.retirement_position,
        checks[0].retirement_position
    );
    assert!(client.next_native_retirement(cursor).unwrap().is_none());
    for (replica, check) in replicas.iter_mut().zip(&checks) {
        configure(replica, check);
    }
    for (replica, check) in replicas.iter_mut().zip(&checks).take(2) {
        replica.retire_native_allocation(2, check.clone()).unwrap();
    }
    assert!(!paths[0].exists() && !paths[1].exists() && paths[2].exists());
    let serve_replica = |replica: ReplicaNodeServer| {
        let stop = replica.shutdown_handle();
        let worker = std::thread::spawn(move || replica.serve().unwrap());
        (stop, worker)
    };
    let servers: Vec<_> = replicas.into_iter().map(serve_replica).collect();
    let replica_options = ReplicaClientOptions {
        tls: Some(tls.clone()),
        ..Default::default()
    };
    if let Some(binary) = std::env::var_os("MATRIXOBJECT_TEST_RETIREMENT_DAEMON") {
        use crate::cluster::native_object_client::NativeObjectClient;
        use prost::Message;
        use std::process::{Child, Command};

        struct Daemon(Child);
        impl Drop for Daemon {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }

        const BACKLOG: u8 = 16;
        let mut foreground = NativeObjectClient::new(
            RemoteMetaClient::connect(&endpoint.to_string(), &options).unwrap(),
            replica_options.clone(),
        );
        let mut backlog_paths = Vec::new();
        for index in 0..BACKLOG {
            let key = format!("retirement-backlog-{index}");
            let mut stage = foreground.begin("bucket", &key, "writer", [index + 16; 32], 4, None, 5_000).unwrap();
            let owned = foreground.allocate(&mut stage, &group_name, 4).unwrap();
            foreground.write_sealed_chunk(&stage, &owned, b"data", [index + 16; 16]).unwrap();
            let extent = owned.extent.as_ref().unwrap();
            for directory in &directories {
                let path = directory.join(format!(
                    "logchunks/{:016x}-{:016x}.log", extent.volume_id, extent.chunk_id,
                ));
                assert!(path.exists(), "missing seeded allocation at {path:?}");
                backlog_paths.push(path);
            }
        }
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let mut cursor = NativeRetirementCursor::default();
            let mut ready = 0;
            while let Some(entry) = client.next_native_retirement(cursor).unwrap() {
                cursor = entry.cursor.unwrap();
                ready += 1;
            }
            if ready == usize::from(BACKLOG) + 1 {
                break;
            }
            assert!(Instant::now() < deadline, "only {ready} retirements became ready");
            std::thread::sleep(Duration::from_millis(50));
        }

        let obstructed_path = &paths[2];
        let saved_path = obstructed_path.with_extension("saved-chunk");
        let obstruct_first_stage = std::env::var_os("MATRIXOBJECT_TEST_RETIREMENT_BLOCKED_STAGE").is_some();
        if obstruct_first_stage {
            let first = client.next_native_retirement(NativeRetirementCursor::default()).unwrap().unwrap();
            assert_eq!(first.cursor.unwrap().stage_id, 2);
            std::fs::rename(obstructed_path, &saved_path).unwrap();
            std::fs::create_dir(obstructed_path).unwrap();
        }

        let identity_path = certificates.path("retirement-identity.pb");
        std::fs::write(&identity_path, identity.encode_to_vec()).unwrap();
        let start_daemon = || {
            Daemon(Command::new(&binary)
                .env("MATRIXOBJECT_REPAIR_METADATA_ENDPOINTS", endpoint.to_string())
                .env("MATRIXOBJECT_REPAIR_ALL_GROUPS", "1")
                .env_remove("MATRIXOBJECT_REPAIR_GROUP")
                .env("MATRIXOBJECT_REPAIR_INTERVAL_MS", "500")
                .env("MATRIXOBJECT_REPAIR_RETIREMENT_IDENTITY_FILE", &identity_path)
                .env("MATRIXOBJECT_CLIENT_TLS_CA_CERT", certificates.path("ca.pem"))
                .env("MATRIXOBJECT_CLIENT_TLS_CERT", certificates.path("peer.pem"))
                .env("MATRIXOBJECT_CLIENT_TLS_KEY", certificates.path("peer.key"))
                .spawn().unwrap())
        };
        if obstruct_first_stage {
            let mut daemon = start_daemon();
            let deadline = Instant::now() + Duration::from_secs(30);
            let after_blocked = NativeRetirementCursor { stage_id: 2, allocation_id: u64::MAX };
            while client.next_native_retirement(after_blocked).unwrap().is_some() {
                assert!(Instant::now() < deadline, "independent retirement backlog did not drain");
                assert!(daemon.0.try_wait().unwrap().is_none(), "retirement daemon exited early");
                std::thread::sleep(Duration::from_millis(50));
            }
            assert!(backlog_paths.iter().all(|path| !path.exists()));
            let first = client.next_native_retirement(NativeRetirementCursor::default()).unwrap().unwrap();
            assert_eq!(first.cursor.unwrap().stage_id, 2);
            assert!(obstructed_path.is_dir());
            drop(daemon);
            std::fs::remove_dir(obstructed_path).unwrap();
            std::fs::rename(saved_path, obstructed_path).unwrap();
            eprintln!("NATIVE_RETIREMENT_INDEPENDENT_BACKLOG retired={BACKLOG} blocked_stage=2");
        }
        let started = Instant::now();
        let mut daemon = start_daemon();
        const FOREGROUND_WINDOW: Duration = Duration::from_secs(30);
        let mut drained_at = None;
        let mut latency = Vec::new();
        while started.elapsed() < FOREGROUND_WINDOW {
            assert!(daemon.0.try_wait().unwrap().is_none(), "retirement daemon exited early");
            let pending = client.next_native_retirement(NativeRetirementCursor::default()).unwrap();
            if drained_at.is_none() && pending.is_none() {
                drained_at = Some(started.elapsed());
            }
            if started.elapsed() >= FOREGROUND_WINDOW {
                break;
            }
            let key = format!("retirement-foreground-{}", latency.len());
            let mut nonce = [0; 32];
            nonce[..8].copy_from_slice(&(latency.len() as u64).to_le_bytes());
            nonce[8] = 1;
            let start = Instant::now();
            let mut stage = foreground.begin("bucket", &key, "writer", nonce, 4, None, 120_000).unwrap();
            let owned = foreground.allocate(&mut stage, &group_name, 4).unwrap();
            foreground.write_sealed_chunk(&stage, &owned, b"data", nonce[..16].try_into().unwrap()).unwrap();
            assert_eq!(foreground.publish(&stage, false).unwrap().manifest.length, 4);
            latency.push(start.elapsed().as_nanos());
        }
        let drained_at = drained_at.expect("retirement backlog did not drain within the foreground window");
        assert!(!latency.is_empty());
        assert!(backlog_paths.iter().all(|path| !path.exists()));
        assert!(paths.iter().all(|path| !path.exists()));
        latency.sort_unstable();
        eprintln!(
            "NATIVE_RETIREMENT_DAEMON retired={} elapsed_ns={} foreground_samples={} foreground_p95_ns={} foreground_window_ns={}",
            if obstruct_first_stage { 1 } else { usize::from(BACKLOG) + 1 },
            drained_at.as_nanos(), latency.len(),
            latency[(latency.len() * 95).div_ceil(100) - 1],
            FOREGROUND_WINDOW.as_nanos(),
        );
        drop(daemon);
        for (stop, thread) in servers {
            stop.stop();
            thread.join().unwrap();
        }
        stop.stop();
        worker.join().unwrap();
        return;
    }
    let verify = || NativeObjectRequest::mutation(
        Operation::VerifyStageRetirement(NativeEmptyStageRetirement {
            stage_id: 2,
            expected_retirement: checks[0].retirement_position,
        }),
        0,
    );
    assert!(matches!(
        client.verify_native_retirement_members(&discovered, &replica_options),
        Err(ObjectError::PreconditionFailed(message))
            if message.contains("exact native retirement fence is missing")
    ));
    assert!(client.native_object(verify()).is_err());

    let mut last = RemoteReplicaClient::connect(&replica_endpoints[2], &replica_options).unwrap();
    let mut stale = checks[2].clone();
    stale.writer_epoch += 1;
    assert!(last.retire_native_allocation(2, &stale).is_err());
    assert!(paths[2].exists());
    last.retire_native_allocation(2, &checks[2]).unwrap();
    last.retire_native_allocation(2, &checks[2]).unwrap();
    drop(last);

    // A published extent stays reachable until the old generation's pin closes.
    let mut object_client = crate::cluster::native_object_client::NativeObjectClient::new(
        RemoteMetaClient::connect(&endpoint.to_string(), &options).unwrap(),
        replica_options.clone(),
    );
    let mut stage = object_client.begin(
        "bucket", "retirement-range", "writer", [2; 32], 12, None, 120_000,
    ).unwrap();
    for (index, data) in [b"left", b"prev", b"last"].into_iter().enumerate() {
        let chunk = object_client.allocate(&mut stage, &group_name, 4).unwrap();
        object_client.write_sealed_chunk(&stage, &chunk, data, [index as u8 + 2; 16]).unwrap();
    }
    let previous = object_client.publish(&stage, false).unwrap();
    let pin = object_client.pin("bucket", "retirement-range", 120_000).unwrap();
    let mut stage = object_client.begin_partial_replacement(
        &previous.manifest, 4..8, "writer", [3; 32], 120_000,
    ).unwrap();
    let replacement_servers: Vec<_> = replacement_replicas.into_iter().map(serve_replica).collect();
    for member in &replacement_members {
        let record = client.heartbeat_placement_node(member, 0, CAPACITY, false, true, 1).unwrap();
        assert!(record.online && !record.draining);
    }
    let draining_member = &checks[0].member.as_ref().unwrap().member_id;
    let now = crate::cluster::staged_lease_sweeper::now_ms().unwrap();
    let record = client.heartbeat_placement_node(draining_member, 0, CAPACITY, true, true, now).unwrap();
    assert!(record.draining);
    let revision = stage.revision;
    let refused = object_client.allocate(&mut stage, &group_name, 4).unwrap_err();
    assert!(refused.to_string().contains("allocation group is draining"));
    assert_eq!(stage.revision, revision);
    let swapped = object_client.allocate_placed(&mut stage, 4).unwrap();
    assert_eq!(swapped.extent.as_ref().unwrap().group, replacement_group);
    object_client.write_sealed_chunk(&stage, &swapped, b"next", [5; 16]).unwrap();
    let replacement = object_client.publish_partial_replacement(&stage, &previous.manifest).unwrap();
    let recovered = object_client.confirm_partial_replacement(&stage, &previous.manifest).unwrap();
    assert_eq!(recovered, replacement.manifest);
    assert_eq!(replacement.manifest.extents[1].group, replacement_group);

    assert!(client.next_native_retirement(cursor).unwrap().is_none());
    assert_eq!(object_client.read_range(&pin, 0, 12).unwrap(), b"leftprevlast");
    object_client.close_pin(&pin).unwrap();
    let published = client.next_native_retirement(cursor).unwrap().unwrap();
    let retired = published.cursor.unwrap();
    assert_eq!(retired.stage_id, retired.allocation_id);
    let old_middle = &previous.manifest.extents[1];
    assert_eq!(
        crate::object_manifest::chunk_identity_of_index(retired.allocation_id),
        (old_middle.volume_id, old_middle.chunk_id),
    );
    assert!(client.advance_native_retirement(retired.stage_id, published.retirement_position).is_err());
    client.apply_native_retirement_members(&published, &replica_options).unwrap();
    assert!(!client.advance_native_retirement(retired.stage_id, published.retirement_position).unwrap());
    assert!(client.advance_native_retirement(retired.stage_id, published.retirement_position).unwrap());
    assert!(client.next_native_retirement(cursor).unwrap().is_none());
    for directory in &directories {
        for (index, extent) in previous.manifest.extents.iter().enumerate() {
            let path = directory.join(format!(
                "logchunks/{:016x}-{:016x}.log", extent.volume_id, extent.chunk_id,
            ));
            assert_eq!(path.exists(), index != 1, "unexpected retirement at extent {index}");
        }
    }
    let pin = object_client.pin("bucket", "retirement-range", 120_000).unwrap();
    assert_eq!(object_client.read_range(&pin, 0, 12).unwrap(), b"leftnextlast");
    object_client.close_pin(&pin).unwrap();
    drop(object_client);

    // All members have fenced the original staged allocation. Restart the metadata server
    // before committing completion, then rediscover and verify the same work.
    drop(client);
    stop.stop();
    worker.join().unwrap();
    let mut metadata = MetaNodeServer::bind(
        "127.0.0.1:0",
        MetaNodeOptions {
            tls: Some(tls.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    metadata.enable_raft(raft_options).unwrap();
    let endpoint = metadata.local_addr().unwrap();
    let stop = metadata.shutdown_handle();
    let worker = std::thread::spawn(move || metadata.serve().unwrap());
    let mut client = RemoteMetaClient::connect(&endpoint.to_string(), &options).unwrap();
    assert_eq!(client.metadata_group_identity().unwrap(), identity);
    let until = Instant::now() + Duration::from_secs(15);
    let recovered = loop {
        match client.next_native_retirement(NativeRetirementCursor::default()) {
            Ok(entry) => break entry.expect("retired allocation is missing after restart"),
            Err(error) => {
                assert!(Instant::now() < until, "metadata restart failed: {error}");
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    };
    assert_eq!(recovered, discovered);
    client
        .verify_native_retirement_members(&recovered, &replica_options)
        .unwrap();
    assert!(paths.iter().all(|path| !path.exists()));
    assert!(client.native_object(verify()).unwrap().retirement_entry.is_some());
    assert!(client.native_object(verify()).unwrap().retirement_entry.is_none());
    assert!(client.next_native_retirement(NativeRetirementCursor::default()).unwrap().is_none());

    let mut object_client = crate::cluster::native_object_client::NativeObjectClient::new(
        RemoteMetaClient::connect(&endpoint.to_string(), &options).unwrap(),
        replica_options,
    );
    let pin = object_client.pin("bucket", "retirement-range", 120_000).unwrap();
    assert_eq!(object_client.read_range(&pin, 0, 12).unwrap(), b"leftnextlast");
    object_client.close_pin(&pin).unwrap();
    drop(object_client);

    for (stop, worker) in servers.into_iter().chain(replacement_servers) {
        stop.stop();
        worker.join().unwrap();
    }
    stop.stop();
    worker.join().unwrap();
}

#[test]
fn authenticated_retirement_removes_only_the_confirmed_allocation() {
    use crate::cluster::log_chunk_store::LogChunkStore;
    use crate::cluster::log_op::LogOpRequest;
    use crate::cluster::native_object_commands::{
        NativeObjectRead, NativeObjectRequest, NativeRetirementCheck, NativeRetirementCursor,
    };
    use crate::cluster::{ApiTlsConfig, ApiTlsOptions, ReplicaHeartbeatOptions};
    use crate::native_object_outcome::{
        native_operation::Operation, NativeObjectChange, NativeStageExpiry,
    };

    let certificates = retirement_tls::TlsFiles::new();
    let tls = ApiTlsConfig::load(&ApiTlsOptions {
        ca_certificate: certificates.path("ca.pem"),
        certificate: certificates.path("peer.pem"),
        private_key: certificates.path("peer.key"),
    })
    .unwrap();
    let mut store = LogChunkStore::open(&certificates.path("logchunks")).unwrap();
    store.set_publication_writes(true);
    let root = store
        .apply(&LogOpRequest::storage_probe())
        .unwrap()
        .storage_incarnation()
        .unwrap();
    let mut service = crate::native_object_outcome_tests::service();
    for (mut operation, now) in crate::native_object_outcome_tests::commands()
        .into_iter()
        .take(2)
    {
        if let Operation::Extend(extend) = &mut operation {
            extend
                .chunk
                .as_mut()
                .unwrap()
                .initialization
                .as_mut()
                .unwrap()
                .replicas[0]
                .storage_incarnation = root.to_vec();
        }
        NativeObjectChange::decide(&service, operation, now)
            .unwrap()
            .apply(&mut service)
            .unwrap();
    }
    let owned = service.native_objects.owned_chunks(2).next().unwrap();
    let binding = owned.initialization.as_ref().unwrap();
    let extent = owned.extent.as_ref().unwrap();
    let member = binding.replicas[0].clone();
    let init = member.initialization.as_slice().try_into().unwrap();
    let initialize = LogOpRequest::initialize_publication(
        extent.volume_id,
        extent.chunk_id,
        binding.chunk_generation,
        binding.writer_epoch,
        init,
    )
    .for_storage(root, init);
    store.apply(&initialize).unwrap();
    drop(store);
    let path = certificates.path(format!(
        "logchunks/{:016x}-{:016x}.log",
        extent.volume_id, extent.chunk_id,
    ));
    let check = NativeRetirementCheck {
        retirement_position: service.placement_commit_index + 1,
        allocation_id: owned.allocation_id,
        member: Some(member.clone()),
        chunk_generation: binding.chunk_generation,
        writer_epoch: binding.writer_epoch,
    };
    let expiry = service.native_objects.stage_start(2).unwrap().expires_at_ms;
    let revision = service.native_objects.stage_revision(2).unwrap();
    NativeObjectChange::decide(
        &service,
        Operation::ExpireStage(NativeStageExpiry {
            stage_id: 2,
            expected_revision: revision,
            expected_expiry: expiry,
        }),
        expiry,
    )
    .unwrap()
    .apply(&mut service)
    .unwrap();

    let mut metadata = MetaNodeServer::bind(
        "127.0.0.1:0",
        MetaNodeOptions {
            tls: Some(tls.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    metadata.meta.lock().unwrap().service = service;
    let raft_directory = certificates.path("raft");
    std::fs::create_dir(&raft_directory).unwrap();
    let peer = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let peer_address = peer.local_addr().unwrap();
    drop(peer);
    metadata
        .enable_raft(MetaRaftOptions {
            node_id: 1,
            group_id: 71,
            peers: [(1, peer_address)].into(),
            directory: raft_directory,
            request_timeout: Duration::from_secs(3),
            checkpoint_after_bytes: 0,
            bootstrap_voters: None,
            peer_tls: None,
            wal_zero_fill_bytes: None,
        })
        .unwrap();
    let endpoint = metadata.local_addr().unwrap();
    let stop = metadata.shutdown_handle();
    let worker = std::thread::spawn(move || metadata.serve().unwrap());
    let options = MetaClientOptions {
        tls: Some(tls.clone()),
        ..Default::default()
    };
    let identity = RemoteMetaClient::connect(&endpoint.to_string(), &options)
        .unwrap()
        .metadata_group_identity()
        .unwrap();
    let mut replica = ReplicaNodeServer::bind_with_journal(
        "127.0.0.1:0",
        ReplicaNodeOptions {
            publication_writes: true,
            tls: Some(tls.clone()),
            ..Default::default()
        },
        &certificates.path("replica.journal"),
    )
    .unwrap();
    replica
        .enable_heartbeats(ReplicaHeartbeatOptions {
            placement_id: None,
            tls: Some(tls.clone()),
            node_id: member.member_id,
            advertised_endpoint: replica.local_addr().unwrap(),
            metadata_endpoints: vec![endpoint],
            interval: Duration::from_secs(1),
            expected_metadata_identity: Some(identity),
        })
        .unwrap();

    // Wait for a quorum-confirmed catalog read before exercising retirement.
    let mut client = RemoteMetaClient::connect(&endpoint.to_string(), &options).unwrap();
    let until = Instant::now() + Duration::from_secs(5);
    let query = NativeObjectRequest::query(NativeObjectRead {
        kind: 5,
        stage_id: 2,
        retirement: Some(check.clone()),
        ..Default::default()
    });
    while client.native_object(query.clone()).is_err() {
        assert!(
            Instant::now() < until,
            "metadata leader did not become ready"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    let discovered = client
        .next_native_retirement(NativeRetirementCursor::default())
        .unwrap()
        .unwrap();
    let cursor = discovered.cursor.unwrap();
    assert_eq!(cursor.stage_id, 2);
    assert_eq!(cursor.allocation_id, check.allocation_id);
    assert_eq!(discovered.retirement_position, check.retirement_position);
    assert!(client.next_native_retirement(cursor).unwrap().is_none());
    let mut stale = check.clone();
    stale.writer_epoch += 1;
    assert!(replica.retire_native_allocation(2, stale).is_err());
    assert!(path.exists());
    replica.retire_native_allocation(2, check.clone()).unwrap();
    replica.retire_native_allocation(2, check).unwrap();
    assert!(!path.exists());
    drop(replica);
    let mut store = LogChunkStore::open(&certificates.path("logchunks")).unwrap();
    store.set_publication_writes(true);
    assert!(store.apply(&initialize).is_err());
    assert!(!path.exists());
    drop(store);

    let reopened = ReplicaNodeServer::bind_with_journal(
        "127.0.0.1:0",
        ReplicaNodeOptions {
            tls: Some(tls.clone()),
            ..Default::default()
        },
        &certificates.path("replica.journal"),
    )
    .unwrap();
    let replica_endpoint = reopened.local_addr().unwrap();
    let replica_stop = reopened.shutdown_handle();
    let replica_worker = std::thread::spawn(move || reopened.serve().unwrap());
    let mut witness = RemoteReplicaClient::connect(
        &replica_endpoint.to_string(),
        &ReplicaClientOptions {
            tls: Some(tls),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(witness
        .log_retirement_status(
            initialize.volume,
            initialize.chunk,
            initialize.generation,
            initialize.epoch + 1,
            root,
            init,
        )
        .is_err());
    witness
        .log_retirement_status(
            initialize.volume,
            initialize.chunk,
            initialize.generation,
            initialize.epoch,
            root,
            init,
        )
        .unwrap();
    drop(witness);
    replica_stop.stop();
    replica_worker.join().unwrap();
    stop.stop();
    worker.join().unwrap();
}
