// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! An object whose extent is erasure-coded is read back through the metadata catalog's route to
//! its three-member group: whole, with one member killed, and after the members restart.
//!
//! The pages are written with the striped client (the write path is a later change), the manifest
//! is built the way a writer would build it, and the read is the ordinary object read.
use super::*;
use matrixobjectstore_rs::chunk_integrity::digest_extent;
use matrixobjectstore_rs::chunk_manifest::{erasure_flags, ChunkExtent, CHUNK_FLAG_SEALED, CHUNK_KIND_PAGED};
use matrixobjectstore_rs::cluster::{
    ChunkGroupCatalog, ChunkGroupConfig, ChunkGroupIdentity, ObjectWriteOptions, ReplicaClientOptions,
    StripedReplicaSet,
};
use matrixobjectstore_rs::{ChunkId, PageId};

const UNIT: usize = 1024;
const PAGE: usize = 4096;

fn stream(length: usize) -> Vec<u8> {
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    (0..length)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

#[test]
fn an_erasure_coded_object_is_read_whole_with_a_member_down_and_after_a_restart() {
    let reservations: Vec<_> = (0..3).map(|_| TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let endpoints: Vec<String> =
        reservations.iter().map(|listener| listener.local_addr().unwrap().to_string()).collect();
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
        member_ids: (1..=3).map(|index| format!("stripe-{index}")).collect(),
    }])
    .unwrap();
    let metadata = Group::with_catalog(None, None, Some(catalog.to_bytes().unwrap()));
    let journals: Vec<_> = (0..3).map(|index| metadata.root.join(format!("stripe-{index}.log"))).collect();
    drop(reservations);
    let start = |index: usize| {
        processes::start(
            env!("CARGO_BIN_EXE_chunkserver"),
            &[("MATRIXOBJECT_REPLICA_ADDR", &endpoints[index]), ("MATRIXOBJECT_REPLICA_JOURNAL", journals[index].to_str().unwrap())],
        )
    };
    let mut members: Vec<Option<NodeProcess>> = (0..3).map(|index| Some(start(index))).collect();

    // An object of two whole pages and a short third, with its digest page after the data pages.
    let object = stream(2 * PAGE + 808);
    let commitment = digest_extent(&object, PAGE).unwrap();
    let chunk = ChunkId::new(1, 77).unwrap();
    let page = |index: u64| PageId { chunk_id: chunk.clone(), page_index: index };
    let options = ReplicaClientOptions { connect_timeout: Duration::from_millis(300), ..Default::default() };
    {
        let mut set = StripedReplicaSet::connect(&endpoints, 1, UNIT, &options).unwrap();
        for (index, bytes) in object.chunks(PAGE).enumerate() {
            set.write(&page(index as u64), 0, bytes, 0).unwrap();
        }
        set.write(&page(3), 0, commitment.digest_page.as_deref().unwrap(), 0).unwrap();
    }
    let manifest = matrixobjectstore_rs::chunk_object::build_manifest(
        "bucket",
        "striped",
        1,
        PAGE as u64,
        vec![ChunkExtent {
            group: "stripe-group".into(),
            volume_id: 1,
            chunk_id: 77,
            length: object.len() as u64,
            kind: CHUNK_KIND_PAGED,
            flags: CHUNK_FLAG_SEALED | erasure_flags(UNIT as u64).unwrap(),
            digest: commitment.digest.to_vec(),
            ..Default::default()
        }],
    )
    .unwrap();
    let object_options = ObjectWriteOptions { replica: options.clone(), ..Default::default() };
    let mut client = metadata.client(metadata.leader());
    let total = object.len() as u64;
    let read_all = |client: &mut RemoteMetaClient| client.read_chunk_object_range(&manifest, 0, total, &object_options);

    // Healthy: the whole object, a range inside a page, and the integrity check.
    assert_eq!(read_all(&mut client).unwrap(), object);
    assert_eq!(client.read_chunk_object_range(&manifest, 1000, 3500, &object_options).unwrap(), object[1000..4500]);
    client.verify_chunk_object_range(&manifest, 0, total, &object_options).unwrap();

    // One member killed: the bytes are the same, rebuilt from the other two.
    drop(members[1].take());
    assert_eq!(read_all(&mut client).unwrap(), object);
    assert_eq!(client.read_chunk_object_range(&manifest, 1000, 3500, &object_options).unwrap(), object[1000..4500]);
    client.verify_chunk_object_range(&manifest, 0, total, &object_options).unwrap();

    // Two members gone is an error, never other bytes.
    drop(members[2].take());
    assert!(read_all(&mut client).is_err());

    // Both come back from their journals: the object reads again and nothing was lost.
    members[1] = Some(start(1));
    members[2] = Some(start(2));
    assert_eq!(read_all(&mut client).unwrap(), object);
    client.verify_chunk_object_range(&manifest, 0, total, &object_options).unwrap();
}
