// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
#[cfg(all(feature = "meta-server", feature = "chunk-consensus", feature = "metadata-consensus"))]
mod network {
    use matrixobjectstore_rs::{cluster::*, ChunkId, ObjectError, PageId};
    use matrixobjectstore_rs::net::RequestHandler;
    use std::{collections::BTreeMap, net::TcpListener, time::{Duration, SystemTime, UNIX_EPOCH}};

    struct Cleanup(Option<Box<dyn FnOnce()>>);
    impl Drop for Cleanup {
        fn drop(&mut self) { if let Some(cleanup) = self.0.take() { cleanup(); } }
    }

    fn check_append(raft: bool, tcp: bool) {
        let root = std::env::temp_dir().join(format!("chunk-append-receipt-{}-{}",
            std::process::id(), SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()));
        std::fs::create_dir(&root).unwrap();
        let remove_root = root.clone();
        let _directory = Cleanup(Some(Box::new(move || { let _ = std::fs::remove_dir_all(remove_root); })));
        let mut node = ReplicaNodeServer::bind("127.0.0.1:0", ReplicaNodeOptions {
            capacity_bytes: 1024 * 1024, max_pages: 64, ..Default::default()
        }).unwrap();
        let endpoint = node.local_addr().unwrap().to_string();
        let peer = TcpListener::bind("127.0.0.1:0").unwrap();
        if raft {
            let peer_address = peer.local_addr().unwrap();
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
        } else { RemoteReplicaClient::connect(&endpoint, &options).unwrap() };
        let identity = Some(if raft { writer.chunk_group_identity().unwrap() } else {
            ChunkGroupIdentity { version: 3, group_id: 1, node_id: 1,
                capacity_bytes: 1024 * 1024, max_pages: 64, voters: vec![1],
                peer_endpoints: vec![], bootstrap_voters: vec![], bootstrap_id: 0 }
        });
        std::fs::create_dir(root.join("metadata")).unwrap();
        let mut metadata = MetaNodeServer::bind("127.0.0.1:0", MetaNodeOptions::default()).unwrap();
        metadata.seed_chunk_groups(ChunkGroupCatalog::new(vec![ChunkGroupConfig {
            placement_id: "group-one".into(), failure_domain: "local".into(), identity,
            api_endpoints: vec![endpoint.clone()], member_ids: vec!["member-one".into()],
        }]).unwrap()).unwrap();
        let meta_peer = TcpListener::bind("127.0.0.1:0").unwrap();
        let meta_peer_address = meta_peer.local_addr().unwrap();
        drop(meta_peer);
        metadata.enable_raft(MetaRaftOptions {
            node_id: 1, group_id: 71, peers: BTreeMap::from([(1, meta_peer_address)]),
            directory: root.join("metadata"), request_timeout: Duration::from_secs(3),
            checkpoint_after_bytes: 0, bootstrap_voters: None, peer_tls: None, wal_zero_fill_bytes: None,
        }).unwrap();
        let meta_endpoint = metadata.local_addr().unwrap().to_string();
        let stop = metadata.shutdown_handle();
        let worker = std::thread::spawn(move || metadata.serve().unwrap());
        let _metadata = Cleanup(Some(Box::new(move || { stop.stop(); worker.join().unwrap(); })));
        let mut client = RemoteMetaClient::connect_raft_catalog(
            &[meta_endpoint.clone()], 71, &MetaClientOptions::default(),
        ).unwrap();
        if raft {
            let page = PageId { chunk_id: ChunkId::new(1, 1).unwrap(), page_index: 63 };
            let deadline = std::time::Instant::now() + Duration::from_secs(15);
            loop {
                match writer.digest_chunk(&page, 0, 1) {
                    Err(ObjectError::NotFound(_)) => break,
                    Err(ObjectError::PreconditionFailed(message))
                        if message == "chunk request was not admitted by a leader"
                            && std::time::Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    other => panic!("confirmed missing-page readiness failed: {other:?}"),
                }
            }
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            match client.report_chunk_node("member-one", &endpoint, 0, 1024 * 1024, true) {
                Ok(_) => break,
                Err(ObjectError::PreconditionFailed(message))
                    if message == "metadata request was not admitted by a leader"
                        && std::time::Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                other => panic!("member health was not committed: {other:?}"),
            }
        }
        let placement = client.plan_object_placement("bucket", "key", 513, 1).unwrap();
        assert_eq!(placement.node_ids, vec!["group-one"]);
        let object_options = ObjectWriteOptions { replica: options, page_bytes: 256,
            page_allocation_lease_pages: 16, target_groups: 1, ..Default::default() };
        let seed = vec![31; 17];
        let base = client.write_chunk_object("bucket", "key", None, &seed, &object_options, 4096).unwrap();
        let bytes: Vec<_> = (0..513).map(|at| (at * 17) as u8).collect();
        let receipt = client.append_chunk_object_with_receipt(&base, &bytes, &object_options, 4096).unwrap();
        assert_eq!(receipt.manifest().generation, base.generation + 1);
        assert_eq!(receipt.start_offset(), seed.len() as u64);
        assert_eq!(receipt.end_offset(), (seed.len() + bytes.len()) as u64);
        assert_eq!(receipt.bytes_written(), bytes.len() as u64);
        let start = receipt.start_offset();
        let verify = |client: &mut RemoteMetaClient| {
            client.verify_chunk_append_range(&receipt, "bucket", "key", start + 19, 490, &object_options)
        };
        verify(&mut client).unwrap();
        for (bucket, key, offset, length) in [
            ("other", "key", start, 1), ("bucket", "other", start, 1),
            ("bucket", "key", 0, 1), ("bucket", "key", start, 0),
            ("bucket", "key", receipt.end_offset(), 1),
            ("bucket", "key", u64::MAX, 2),
        ] {
            assert!(matches!(client.verify_chunk_append_range(&receipt, bucket, key, offset, length, &object_options),
                Err(ObjectError::InvalidArgument(_))));
        }
        let later = client.append_chunk_object(receipt.manifest(), b"later", &object_options, 4096).unwrap();
        verify(&mut client).unwrap();
        let extent = receipt.manifest().extents.last().unwrap();
        let page = PageId { chunk_id: ChunkId::new(extent.volume_id, extent.chunk_id).unwrap(),
            page_index: extent.chunk_offset / receipt.manifest().page_bytes + 1 };
        let (sequence, _, _) = writer.digest_chunk(&page, 0, 256).unwrap();
        let mut wrong = bytes[256..512].to_vec();
        wrong[7] ^= 1;
        writer.write_chunk_if_sequence(page.clone(), 0, &wrong, sequence).unwrap();
        assert!(verify(&mut client).is_err());
        let newest = client.append_chunk_object_with_receipt(&later, b"still later", &object_options, 4096).unwrap();
        client.verify_chunk_append_range(&newest, "bucket", "key", newest.start_offset(), newest.bytes_written(), &object_options).unwrap();
        assert!(verify(&mut client).is_err(), "a later accepted append must not bless an older changed page");
        assert!(client.append_chunk_object_with_receipt(receipt.manifest(), b"stale", &object_options, 4096).is_err());
        let (sequence, _, _) = writer.digest_chunk(&page, 0, 256).unwrap();
        writer.write_chunk_if_sequence(page, 0, &bytes[256..512], sequence).unwrap();
        verify(&mut client).unwrap();
        let mut expected = seed;
        expected.extend_from_slice(&bytes);
        assert_eq!(client.read_chunk_object_range(receipt.manifest(), 0, receipt.end_offset(), &object_options).unwrap(), expected);

        let gateway = matrixobjectstore_rs::net::cluster_gateway::ClusterGateway::over_chunk_objects(
            move || RemoteMetaClient::connect_raft_catalog(&[meta_endpoint.clone()], 71, &MetaClientOptions::default()),
            matrixobjectstore_rs::net::cluster_gateway::GatewayOptions {
                write: object_options.clone(), replica: object_options.replica.clone(), ..Default::default()
            }, "bucket");
        let created_bucket = gateway.handle(&matrixobjectstore_rs::net::request_from_target(
            "PUT", "/bucket", &[], b""));
        assert_eq!(created_bucket.status, 200, "bucket creation refused: {:?}", created_bucket.body);
        let gateway = std::sync::Arc::new(gateway);
        let (door, _http): (std::sync::Arc<dyn matrixobject_client::Transport>, Option<Cleanup>) = if tcp {
            let server = matrixobjectstore_rs::net::ObjectHttpServer::bind_handler(
                "127.0.0.1:0", gateway, Default::default()).unwrap().spawn().unwrap();
            let transport = matrixobject_client::TcpTransport::new(server.local_addr.to_string());
            (std::sync::Arc::new(transport), Some(Cleanup(Some(Box::new(move || {
                server.shutdown_within(Duration::from_secs(5));
            })))))
        } else {
            (std::sync::Arc::new(matrixobjectstore_rs::net::InProcessDoor::new(gateway)), None)
        };
        let sdk = matrixobject_client::S3Client::new(door, "bucket");
        let (created, observation) = sdk.append_with_observation("door", b"seed").unwrap();
        assert_eq!(created.end_offset, 4);
        assert!(observation.is_none(), "object creation keeps the checked fallback");
        let (appended, observation) = sdk.append_with_observation("door", b"bridge").unwrap();
        let original = observation.expect("the actual accepted gateway append must return its receipt");
        assert_eq!((appended.start_offset, appended.end_offset), (4, 10));
        if !tcp {
            let typed = original.downcast_ref::<OriginalAppendRange>().expect("the original typed append range");
            assert_eq!((typed.start_offset(), typed.end_offset()), (4, 10));
            assert_eq!(typed.bytes_written(), 6);
            assert_eq!(typed.extents().len(), 1);
        }
        assert!(sdk.verify_append_observation(original.as_ref(), "door", 4, 6).unwrap());
        assert!(sdk.verify_append_observation(original.as_ref(), "other", 4, 6).is_err());
        assert!(sdk.verify_append_observation(original.as_ref(), "door", 0, 1).is_err());
        assert!(!sdk.verify_append_observation(&17u64, "door", 4, 6).unwrap());
        let (next, second) = sdk.append_with_observation("door", b"next").unwrap();
        assert_eq!((next.start_offset, next.end_offset), (10, 14));
        let second = second.expect("second accepted append must carry an observation");
        let observations = [
            matrixobject_client::AppendObservationRange { observation: second.as_ref(), offset: 10, length: 4 },
            matrixobject_client::AppendObservationRange { observation: original.as_ref(), offset: 4, length: 6 },
        ];
        assert_eq!(sdk.verify_append_observations("door", &observations).unwrap(), !tcp);
        let batch = if tcp { None } else { Some([
            (second.downcast_ref::<OriginalAppendRange>().unwrap(), 10, 4),
            (original.downcast_ref::<OriginalAppendRange>().unwrap(), 4, 6),
        ]) };
        if let Some(ranges) = &batch {
            let opaque = matrixobject_client::AppendObservationRange { observation: &17u64, offset: 4, length: 6 };
            assert!(!sdk.verify_append_observations("door", &[observations[0], opaque]).unwrap());
            assert!(sdk.verify_append_observations("other", &observations).is_err());
            assert!(sdk.verify_append_observations("door", &[]).is_err());
            assert!(sdk.verify_append_observations("door", &[observations[0]; 17]).is_err());
            assert!(client.verify_original_append_ranges("bucket", "door", ranges, &object_options).unwrap());
            assert!(matches!(client.verify_original_append_ranges("bucket", "other", ranges, &object_options),
                Err(ObjectError::InvalidArgument(_))));
            assert!(matches!(client.verify_original_append_ranges("bucket", "door", &[], &object_options),
                Err(ObjectError::InvalidArgument(_))));
            assert!(matches!(client.verify_original_append_ranges("bucket", "door", &[ranges[0]; 17], &object_options),
                Err(ObjectError::InvalidArgument(_))));
            let mut crossed = *ranges;
            crossed[1].1 = 10;
            assert!(matches!(client.verify_original_append_ranges("bucket", "door", &crossed, &object_options),
                Err(ObjectError::InvalidArgument(_))));
        }
        assert!(sdk.verify_append_observation(original.as_ref(), "door", 4, 6).unwrap());
        let accepted = client.read_chunk_manifest("bucket", "door").unwrap();
        let extent = accepted.extents.iter().find(|extent| extent.object_offset == 4).unwrap();
        let page = PageId { chunk_id: ChunkId::new(extent.volume_id, extent.chunk_id).unwrap(),
            page_index: extent.chunk_offset / accepted.page_bytes };
        let (sequence, _, original_digest) = writer.digest_chunk(&page, 0, 6).unwrap();
        writer.write_chunk_if_sequence(page.clone(), 0, b"broken", sequence).unwrap();
        assert!(sdk.verify_append_observation(original.as_ref(), "door", 4, 6).is_err());
        if let Some(ranges) = &batch {
            assert!(sdk.verify_append_observations("door", &observations).is_err());
            assert!(client.verify_original_append_ranges("bucket", "door", &ranges[..1], &object_options).unwrap());
            assert!(client.verify_original_append_ranges("bucket", "door", ranges, &object_options).is_err(),
                "a healthy member must not hide a corrupt member");
        }
        let (sequence, _, _) = writer.digest_chunk(&page, 0, 6).unwrap();
        writer.write_chunk_if_sequence(page.clone(), 0, b"bridge", sequence).unwrap();
        assert!(sdk.verify_append_observation(original.as_ref(), "door", 4, 6).unwrap());
        if let Some(ranges) = &batch {
            assert!(sdk.verify_append_observations("door", &observations).unwrap());
            assert!(client.verify_original_append_ranges("bucket", "door", ranges, &object_options).unwrap());
        }
        assert_eq!(sdk.get("door").unwrap(), b"seedbridgenext");
        let current = client.read_chunk_manifest("bucket", "door").unwrap();
        let replacement = vec![19; current.length as usize];
        client.write_chunk_object("bucket", "door", Some(&current), &replacement, &object_options, 4096).unwrap();
        assert_eq!(sdk.get("door").unwrap(), replacement);
        assert_eq!(writer.digest_chunk(&page, 0, 6).unwrap().2, original_digest,
            "replacement must leave the original physical bytes intact");
        assert!(!sdk.verify_append_observation(original.as_ref(), "door", 4, 6).unwrap(),
            "old pages being intact must not certify a key that now names different pages");
        if let Some(ranges) = &batch {
            assert!(!sdk.verify_append_observations("door", &observations).unwrap());
            assert!(!client.verify_original_append_ranges("bucket", "door", ranges, &object_options).unwrap(),
                "replacement must invalidate the whole group even when the original pages survive");
        }
    }

    #[test]
    fn raft_append_receipt_keeps_its_original_range_and_refuses_older_page_changes() { check_append(true, false); }
    #[test]
    fn star_append_receipt_keeps_its_original_range_and_refuses_older_page_changes() { check_append(false, false); }
    #[test]
    fn raft_tcp_append_receipt_refuses_changed_pages_and_replaced_keys() { check_append(true, true); }
    #[test]
    fn star_tcp_append_receipt_refuses_changed_pages_and_replaced_keys() { check_append(false, true); }
}
