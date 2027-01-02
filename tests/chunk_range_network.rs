// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
#[cfg(all(feature = "meta-server", feature = "chunk-consensus"))]
mod network {
    use matrixobjectstore_rs::{cluster::*, chunk_manifest::*, chunk_integrity::*, ChunkId, PageId};
    use std::{collections::BTreeMap, net::TcpListener, time::{Duration, SystemTime, UNIX_EPOCH}};

    struct Cleanup(Option<Box<dyn FnOnce()>>);
    impl Drop for Cleanup {
        fn drop(&mut self) { if let Some(cleanup) = self.0.take() { cleanup(); } }
    }

    fn check_route(raft: bool) {
        let root = std::env::temp_dir().join(format!("chunk-range-{}-{}",
            std::process::id(), SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()));
        std::fs::create_dir(&root).unwrap();
        let remove_root = root.clone();
        let _directory = Cleanup(Some(Box::new(move || { let _ = std::fs::remove_dir_all(remove_root); })));
        let mut node = ReplicaNodeServer::bind("127.0.0.1:0", ReplicaNodeOptions {
            capacity_bytes: 1024 * 1024, max_pages: 64, ..Default::default()
        }).unwrap();
        let endpoint = node.local_addr().unwrap().to_string();
        let peer = TcpListener::bind("127.0.0.1:0").unwrap();
        let peer_address = peer.local_addr().unwrap();
        if raft {
            drop(peer);
            node.enable_consensus(ChunkRaftOptions {
                node_id: 1, group_id: 1, peers: BTreeMap::from([(1, peer_address)]),
                directory: root.clone(), request_timeout: Duration::from_secs(3),
                checkpoint_after_bytes: 0, wal_zero_fill_bytes: None,
                bootstrap_voters: None, peer_tls: None,
            }).unwrap();
        }
        let stop = node.shutdown_handle();
        let worker = std::thread::spawn(move || node.serve().unwrap());
        let _node = Cleanup(Some(Box::new(move || { stop.stop(); worker.join().unwrap(); })));
        let options = ReplicaClientOptions { read_timeout: Duration::from_secs(5),
            write_timeout: Duration::from_secs(5), ..Default::default() };
        let mut writer = if raft {
            RemoteReplicaClient::connect_raft_catalog(&[endpoint.clone()], 1, &options).unwrap()
        } else {
            RemoteReplicaClient::connect(&endpoint, &options).unwrap()
        };
        let identity = Some(if raft { writer.chunk_group_identity().unwrap() } else {
            ChunkGroupIdentity { version: 3, group_id: 1, node_id: 1,
                capacity_bytes: 1024 * 1024, max_pages: 64, voters: vec![1],
                peer_endpoints: vec![], bootstrap_voters: vec![], bootstrap_id: 0 }
        });
        let metadata = MetaNodeServer::bind("127.0.0.1:0", MetaNodeOptions::default()).unwrap();
        metadata.seed_chunk_groups(ChunkGroupCatalog::new(vec![ChunkGroupConfig {
            placement_id: "group-one".into(), failure_domain: "local".into(), identity,
            api_endpoints: vec![endpoint], member_ids: vec!["member-one".into()],
        }]).unwrap()).unwrap();
        let meta_endpoint = metadata.local_addr().unwrap().to_string();
        let stop = metadata.shutdown_handle();
        let worker = std::thread::spawn(move || metadata.serve().unwrap());
        let _metadata = Cleanup(Some(Box::new(move || { stop.stop(); worker.join().unwrap(); })));
        let mut client = RemoteMetaClient::connect(&meta_endpoint, &MetaClientOptions::default()).unwrap();
        let object_options = ObjectWriteOptions { replica: options, ..Default::default() };
        let bytes: Vec<_> = (0..513).map(|at| (at * 17) as u8).collect();
        let commitment = digest_extent(&bytes, 256).unwrap();
        let chunk = ChunkId::new(1, 1).unwrap();
        let page = |index| PageId { chunk_id: chunk.clone(), page_index: index };
        if raft {
            let deadline = std::time::Instant::now() + Duration::from_secs(15);
            loop {
                match writer.digest_chunk(&page(63), 0, 1) {
                    Err(matrixobjectstore_rs::ObjectError::NotFound(_)) => break,
                    Err(matrixobjectstore_rs::ObjectError::PreconditionFailed(message))
                        if message == "chunk request was not admitted by a leader"
                            && std::time::Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    result => panic!("confirmed missing-page readiness probe failed: {result:?}"),
                }
            }
        }
        for (index, data) in bytes.chunks(256).enumerate() {
            writer.write_chunk_if_sequence(page(index as u64), 0, data, 0).unwrap();
        }
        writer.write_chunk_if_sequence(page(3), 0, commitment.digest_page.as_deref().unwrap(), 0).unwrap();
        let manifest = matrixobjectstore_rs::chunk_object::build_manifest("bucket", "key", 1, 256, vec![ChunkExtent {
            group: "group-one".into(), volume_id: 1, chunk_id: 1, length: bytes.len() as u64,
            kind: CHUNK_KIND_PAGED, flags: CHUNK_FLAG_SEALED, digest: commitment.digest.to_vec(),
            ..Default::default()
        }]).unwrap();
        client.verify_chunk_object_range(&manifest, 19, 490, &object_options).unwrap();
        assert_eq!(client.read_chunk_object_range(&manifest, 19, 490, &object_options).unwrap(), bytes[19..509]);
        let tail = b"second extent";
        let tail_page = PageId { chunk_id: ChunkId::new(1, 2).unwrap(), page_index: 0 };
        writer.write_chunk_if_sequence(tail_page, 0, tail, 0).unwrap();
        let mut extents = manifest.extents.clone();
        extents.push(ChunkExtent {
            object_offset: manifest.length, chunk_id: 2, length: tail.len() as u64, digest: digest_extent(tail, 256).unwrap().digest.to_vec(),
            ..manifest.extents[0].clone()
        });
        let joined = matrixobjectstore_rs::chunk_object::build_manifest("bucket", "joined", 1, 256, extents).unwrap();
        let expected = [&bytes[500..], &tail[..]].concat();
        let count = expected.len() as u64;
        assert_eq!(client.read_chunk_object_range(&joined, 500, count, &object_options).unwrap(), expected);
        client.verify_chunk_object_range(&joined, 500, count, &object_options).unwrap();
        // The manifest stays unchanged while an actual stored page changes.
        let (sequence, _, _) = writer.digest_chunk(&page(1), 0, 256).unwrap();
        let mut wrong = bytes[256..512].to_vec();
        wrong[7] ^= 1;
        writer.write_chunk_if_sequence(page(1), 0, &wrong, sequence).unwrap();
        assert!(client.verify_chunk_object_range(&joined, 256, joined.length - 256, &object_options).is_err());
        assert!(client.read_chunk_object_range(&joined, 256, joined.length - 256, &object_options).is_err());
        assert!(client.verify_chunk_object_range(&manifest, 19, 490, &object_options).is_err());
        assert!(client.read_chunk_object_range(&manifest, 19, 490, &object_options).is_err());
        let (sequence, _, _) = writer.digest_chunk(&page(1), 0, 256).unwrap();
        writer.write_chunk_if_sequence(page(1), 0, &bytes[256..512], sequence).unwrap();
        client.verify_chunk_object_range(&manifest, 19, 490, &object_options).unwrap();
        assert_eq!(client.read_chunk_object_range(&manifest, 0, bytes.len() as u64, &object_options).unwrap(), bytes);
    }

    #[test]
    fn fresh_raft_digest_reads_refuse_a_changed_page_and_allow_exact_repair() { check_route(true); }

    #[test]
    fn star_byte_fallback_refuses_a_changed_page_and_allows_exact_repair() { check_route(false); }
}
