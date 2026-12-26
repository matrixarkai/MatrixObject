// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use crate::chunk_manifest::{
    erasure_flags, ChunkExtent, CHUNK_FLAG_SEALED, CHUNK_KIND_PAGED, CHUNK_MANIFEST_FORMAT,
};
use crate::cluster_features::FEATURE_ERASURE_STRIPES;

const PAGE: u64 = 4096;

fn manifest(generation: u64, coded: bool) -> ChunkManifest {
    ChunkManifest {
        format_version: CHUNK_MANIFEST_FORMAT,
        bucket: "bucket".into(),
        key: "object".into(),
        generation,
        length: PAGE,
        extents: vec![ChunkExtent {
            group: "group-a".into(),
            volume_id: 1,
            chunk_id: 1,
            kind: CHUNK_KIND_PAGED,
            object_offset: 0,
            chunk_offset: 0,
            length: PAGE,
            flags: if coded { erasure_flags(512).unwrap() } else { CHUNK_FLAG_SEALED },
            digest: vec![7; 32],
            ..Default::default()
        }],
        kind: CHUNK_KIND_PAGED,
        page_bytes: PAGE,
        ..Default::default()
    }
}

#[test]
fn an_erasure_coded_publication_is_refused_until_the_group_raises_the_bit() {
    let mut service = MatrixMetaService::new();
    let coded = ChunkOutcome::decide(None, manifest(1, true)).unwrap();
    let before = service.export_snapshot().to_bytes().unwrap();
    let error = prepare(&service, &coded).err().expect("refused while the bit is low").to_string();
    assert!(error.contains("erasure-coded"), "{error}");
    assert_eq!(service.export_snapshot().to_bytes().unwrap(), before, "a refusal changes nothing");
    // a replicated object is not affected by the bit
    let plain = ChunkOutcome::decide(None, manifest(1, false)).unwrap();
    assert!(matches!(prepare(&service, &plain).unwrap(), Decision::Change(..)));
    // once the group raises it the same publication is admitted
    service.cluster_features.raised |= FEATURE_ERASURE_STRIPES;
    assert!(matches!(prepare(&service, &coded).unwrap(), Decision::Change(..)));
    assert!(apply(&mut service, &coded).unwrap());
    assert!(service.chunk_catalog.iter().next().unwrap().1.extents[0].is_erasure_coded());
}

#[test]
fn an_entry_that_was_committed_is_applied_whatever_the_bit_says_now() {
    let mut service = MatrixMetaService::new();
    service.cluster_features.raised |= FEATURE_ERASURE_STRIPES;
    let coded = ChunkOutcome::decide(None, manifest(1, true)).unwrap();
    // the check is made when a publication is decided, never when a committed entry is applied
    service.cluster_features.raised = 0;
    assert!(apply(&mut service, &coded).unwrap());
}
