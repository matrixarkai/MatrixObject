// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use crate::chunk_catalog::ChunkOutcome;
use crate::chunk_manifest::{ChunkExtent, ChunkManifest, CHUNK_FLAG_SEALED, CHUNK_KIND_PAGED, CHUNK_MANIFEST_FORMAT};
use crate::cluster::ChunkWriteFailure;
use std::net::TcpListener;

fn manifest() -> ChunkManifest {
    ChunkManifest {
        format_version: CHUNK_MANIFEST_FORMAT,
        bucket: "bucket".into(), key: "retained-publication".into(), generation: 1,
        length: 256 * 4096, kind: CHUNK_KIND_PAGED, page_bytes: 4096,
        extents: (0..256).map(|index| ChunkExtent {
            group: "group-a".into(), volume_id: 1, chunk_id: index + 1,
            kind: CHUNK_KIND_PAGED, object_offset: index * 4096,
            length: 4096, flags: CHUNK_FLAG_SEALED, digest: vec![7; 32],
            ..Default::default()
        }).collect(),
        ..Default::default()
    }
}

fn receive(socket: &mut TcpStream, expected: &[u8]) {
    let mut bytes = vec![0; expected.len()];
    socket.read_exact(&mut bytes).unwrap();
    assert_eq!(bytes, expected);
}

#[test]
fn publication_keeps_owned_manifests_after_a_lost_reply() {
    let before = manifest();
    let mut after = before.clone(); after.generation += 1;
    let outcome = ChunkOutcome::decide(Some(before), after).unwrap();
    let key_address = outcome.after().unwrap().key.as_ptr();
    let extents_address = outcome.after().unwrap().extents.as_ptr();
    let expected = encode_meta_request(&MetaRequest::PublishChunkManifest(outcome.clone()));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut client = RemoteMetaClient::connect(&listener.local_addr().unwrap().to_string(), &MetaClientOptions::default()).unwrap();
    let worker = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        receive(&mut socket, &expected);
    });
    let expected_outcome = outcome.clone();
    let (_, retained) = client.publish_chunk_manifest_retaining(outcome).unwrap_err();
    assert_eq!(retained.after().unwrap().key.as_ptr(), key_address);
    assert_eq!(retained.after().unwrap().extents.as_ptr(), extents_address);
    assert_eq!(*retained, expected_outcome);
    worker.join().unwrap();
}

#[test]
fn publication_recovery_preserves_confirmation_and_refusal_semantics() {
    for mode in 0..5 {
        let before = manifest();
        let mut after = before.clone(); after.generation += 1;
        let outcome = ChunkOutcome::decide(Some(before.clone()), after.clone()).unwrap();
        let expected = encode_meta_request(&MetaRequest::PublishChunkManifest(outcome.clone()));
        let read = encode_meta_request(&MetaRequest::ReadChunkManifest { bucket: before.bucket.clone(), key: before.key.clone() });
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = RemoteMetaClient::connect(&listener.local_addr().unwrap().to_string(), &MetaClientOptions::default()).unwrap();
        let reply_manifest = after.clone();
        let worker = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            receive(&mut socket, &expected);
            if mode == 0 {
                socket.write_all(&super::super::meta_message::encode_meta_reply(&MetaReply::ChunkManifest(reply_manifest))).unwrap();
            } else if mode == 3 {
                socket.write_all(&super::super::message::encode_failure(StatusCode::PreconditionFailed, "stale publication")).unwrap();
            } else if mode != 4 {
                socket.write_all(&super::super::message::encode_failure(StatusCode::Corruption, "publication reply unavailable")).unwrap();
                receive(&mut socket, &read);
                if mode == 1 {
                    socket.write_all(&super::super::meta_message::encode_meta_reply(&MetaReply::ChunkManifest(reply_manifest))).unwrap();
                }
            }
        });
        match client.republish_chunk_manifest(&before) {
            Ok(actual) => { assert!(mode <= 1); assert_eq!(actual, after); }
            Err(ChunkWriteFailure::PublicationUnconfirmed { outcome: retained, .. }) => {
                assert_eq!(mode, 2); assert_eq!(*retained, outcome);
            }
            Err(ChunkWriteFailure::BeforePublication(ObjectError::PreconditionFailed(_))) => assert!(mode == 3 || mode == 4),
            other => panic!("unexpected publication result for mode {mode}: {other:?}"),
        }
        worker.join().unwrap();
    }
}
