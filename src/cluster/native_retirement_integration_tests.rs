// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use crate::cluster::{
    MetaClientOptions, MetaRaftOptions, RemoteMetaClient, RemoteReplicaClient,
    ReplicaClientOptions, ReplicaNodeOptions, ReplicaNodeServer,
};
use std::time::{Duration, Instant};

#[path = "../../tests/node_regime/node_regime_tls.rs"]
mod retirement_tls;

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
