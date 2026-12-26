// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! A new object is written as erasure-coded stripes across the three members of its group and
//! published with the erasure-stripe bit raised; it is then read whole, with a member down, and
//! after every member restarts. Overwrite and append of such an object stay refused.
use super::*;
use matrixobjectstore_rs::cluster::{
    ChunkGroupCatalog, ChunkGroupConfig, ChunkGroupIdentity, ObjectWriteOptions, ReplicaClientOptions,
};
use matrixobjectstore_rs::ObjectError;

const UNIT: usize = 1024;
const PAGE: usize = 4096;

fn bytes(length: usize, salt: usize) -> Vec<u8> {
    (0..length).map(|index| (index * 31 + salt) as u8).collect()
}

#[test]
fn a_new_object_is_written_erasure_coded_published_and_read_back_degraded() {
    // the leader raises the bit by itself once every voter declares it
    ERASURE_AUTO_RAISE.with(|flag| flag.set(1));
    let reservations: Vec<_> = (0..3).map(|_| TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let endpoints: Vec<String> =
        reservations.iter().map(|listener| listener.local_addr().unwrap().to_string()).collect();
    let members: Vec<String> = (1..=3).map(|id| format!("stripe-{id}")).collect();
    let catalog = ChunkGroupCatalog::new(vec![ChunkGroupConfig {
        placement_id: "stripe-group".into(),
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
        member_ids: members.clone(),
    }])
    .unwrap();
    let metadata = Group::with_catalog(None, None, Some(catalog.to_bytes().unwrap()));
    ERASURE_AUTO_RAISE.with(|flag| flag.set(0));
    let journals: Vec<_> = (0..3).map(|index| metadata.root.join(format!("stripe-{index}.log"))).collect();
    drop(reservations);
    let start = |index: usize| {
        processes::start(
            env!("CARGO_BIN_EXE_chunkserver"),
            &[("MATRIXOBJECT_REPLICA_ADDR", &endpoints[index]), ("MATRIXOBJECT_REPLICA_JOURNAL", journals[index].to_str().unwrap())],
        )
    };
    let mut chunks: Vec<Option<NodeProcess>> = (0..3).map(|index| Some(start(index))).collect();
    let mut client = metadata.client(metadata.leader());
    for member in &members {
        client.heartbeat_placement_node(member, 0, 1 << 28, false, true, wall_ms()).unwrap();
    }
    wait_for_bit(&metadata, 1 << 20, Duration::from_secs(40));

    let replica = ReplicaClientOptions {
        read_timeout: Duration::from_secs(10),
        write_timeout: Duration::from_secs(10),
        connect_timeout: Duration::from_millis(500),
        ..Default::default()
    };
    let coded = ObjectWriteOptions {
        page_bytes: PAGE,
        target_groups: 1,
        erasure_unit_bytes: Some(UNIT),
        replica: replica.clone(),
        ..Default::default()
    };
    let stripe = 4 * PAGE as u64;
    let object = bytes(2 * PAGE + 777, 5);
    let manifest = client.write_chunk_object("chunk", "coded", None, &object, &coded, stripe).unwrap();
    assert!(manifest.has_erasure_coded_extent());
    assert!(manifest.extents.iter().all(|extent| extent.erasure_unit_bytes() == Some(UNIT as u64)));

    // the member pages are the layout's 1.5x, never three copies
    let stored: u64 = endpoints
        .iter()
        .map(|endpoint| {
            let mut member = matrixobjectstore_rs::cluster::RemoteReplicaClient::connect(endpoint, &replica).unwrap();
            let extent = &manifest.extents[0];
            let chunk = matrixobjectstore_rs::ChunkId::new(extent.volume_id, extent.chunk_id).unwrap();
            (0..4)
                .map(|page| {
                    member
                        .head_chunk(&matrixobjectstore_rs::PageId { chunk_id: chunk.clone(), page_index: page })
                        .map(|head| head.logical_length)
                        .unwrap_or(0)
                })
                .sum::<u64>()
        })
        .sum();
    assert!(stored < 2 * (object.len() as u64 + 128), "members hold {stored} bytes for {} object bytes", object.len());

    // read it back from the catalog: whole, then with a member down
    let (published, whole) = client.read_chunk_object("chunk", "coded", &coded).unwrap();
    assert_eq!(published.generation, manifest.generation);
    assert_eq!(whole, object);
    drop(chunks[2].take());
    assert_eq!(client.read_chunk_object("chunk", "coded", &coded).unwrap().1, object);

    // restart every member from its journal
    drop(chunks[0].take());
    drop(chunks[1].take());
    for index in 0..3 {
        chunks[index] = Some(start(index));
    }
    assert_eq!(client.read_chunk_object("chunk", "coded", &coded).unwrap().1, object);

    // overwrite and append stay refused, with the object untouched
    let copies = ObjectWriteOptions { erasure_unit_bytes: None, ..coded.clone() };
    assert!(client.overwrite_chunk_object_range(&manifest, 0, b"patch", &copies).is_err());
    assert!(client.append_chunk_object(&manifest, b"more", &copies, stripe).is_err());
    assert!(client.append_chunk_object(&manifest, b"more", &coded, stripe).is_err());
    let refused = client.overwrite_chunk_object_range(&manifest, 0, b"patch", &coded).unwrap_err();
    assert!(matches!(refused.into_error(), ObjectError::InvalidArgument(_)));
    assert_eq!(client.read_chunk_object("chunk", "coded", &coded).unwrap().1, object);
}
