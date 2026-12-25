// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;

fn object(extents: usize) -> ObjectManifest {
    ObjectManifest {
        format_version: 2, bucket: "bucket".into(), key: "key".into(),
        generation: 129, length: extents as u64,
        extents: (0..extents).map(|index| ObjectExtent {
            group: "group".into(), chunk_id: index as u64 + 1,
            object_offset: index as u64, length: 1, write_sequence: 1,
            data_sha256: vec![1; 32], ..Default::default()
        }).collect(), ..Default::default()
    }
}
fn original_image(catalog: &ManifestCatalog) -> Vec<u8> {
    frame(b"MOMC", &CatalogImage {
        format_version: CATALOG_FORMAT_VERSION,
        objects: catalog.objects.values().map(|entry| entry.manifest.to_manifest()).collect(),
    }, MAX_SNAPSHOT).unwrap()
}
fn catalog(extents: usize) -> ManifestCatalog {
    let live = object(extents);
    let mut tombstone = object(0);
    tombstone.key = "tombstone".into(); tombstone.deleted = true;
    let image = CatalogImage {
        format_version: CATALOG_FORMAT_VERSION,
        objects: vec![live, tombstone],
    };
    ManifestCatalog::from_bytes(&frame(b"MOMC", &image, MAX_SNAPSHOT).unwrap()).unwrap()
}
fn collect(catalog: &ManifestCatalog) -> (Vec<u8>, Vec<usize>) {
    let mut bytes = Vec::new(); let mut chunks = Vec::new();
    catalog.visit_encoded(&mut |part| {
        chunks.push(part.len()); bytes.extend_from_slice(part);
        Ok::<(), std::convert::Infallible>(())
    }).unwrap();
    (bytes, chunks)
}
#[test]
fn the_catalog_keeps_its_protobuf_frame_and_checksum() {
    for extents in [0, 1, 127, 128, 512, 4096] {
        let catalog = catalog(extents);
        let expected = original_image(&catalog);
        let (streamed, chunks) = collect(&catalog);
        assert_eq!(streamed, expected);
        assert_eq!(catalog.to_bytes().unwrap(), expected);
        assert_eq!(catalog.encoded_size(), expected.len());
        assert_eq!(ManifestCatalog::from_bytes(&streamed).unwrap(), catalog);
        assert_eq!(chunks[0], 4); assert_eq!(*chunks.last().unwrap(), 8);
    }
}
#[test]
fn a_catalog_sink_failure_stops_at_exactly_the_failing_chunk() {
    let catalog = catalog(128);
    let (expected, chunks) = collect(&catalog);
    for failed_chunk in 0..chunks.len() {
        let mut calls = 0; let mut emitted = Vec::new();
        let result = catalog.visit_encoded(&mut |part| {
            let position = calls; calls += 1;
            if position == failed_chunk { return Err(position); }
            emitted.extend_from_slice(part); Ok(())
        });
        assert_eq!(result, Err(failed_chunk));
        assert_eq!(calls, failed_chunk + 1);
        let accepted: usize = chunks[..failed_chunk].iter().sum();
        assert_eq!(emitted, expected[..accepted]);
    }
}
#[test]
fn a_catalog_image_of_an_older_format_is_refused_by_name() {
    let image = CatalogImage { format_version: CATALOG_FORMAT_VERSION - 1, objects: vec![object(1)] };
    let error = ManifestCatalog::from_bytes(&frame(b"MOMC", &image, MAX_SNAPSHOT).unwrap()).unwrap_err();
    assert!(error.to_string().contains("manifest catalog version or count mismatch"), "{error}");
}
#[test]
fn catalog_output_chunks_are_per_record_as_the_object_count_grows() {
    let mut catalog = ManifestCatalog::default();
    let mut next = 0;
    for size in [1, 512, 8192] {
        while next < size {
            let value = ObjectManifest { format_version: 2, bucket: "b".into(),
                key: format!("object_{next:08}"), generation: 1, ..Default::default() };
            assert!(catalog.apply(&ManifestOutcome::decide(None, value).unwrap()).unwrap()); next += 1;
        }
        let (bytes, chunks) = collect(&catalog);
        assert_eq!(bytes, original_image(&catalog));
        assert_eq!(chunks.len(), size + 3);
        assert!(chunks.iter().all(|length| *length <= 32));
    }
}
#[test]
fn an_empty_catalog_keeps_its_frame() {
    let catalog = ManifestCatalog::default();
    let expected = original_image(&catalog);
    assert_eq!(collect(&catalog).0, expected);
    assert_eq!(catalog.to_bytes().unwrap(), expected);
    assert_eq!(ManifestCatalog::from_bytes(&expected).unwrap(), catalog);
}
#[test]
fn chunked_extents_keep_page_authentication_and_sealed_footer_fields() {
    let page = ObjectExtent { group: "g".into(), volume_id: 1, chunk_id: 1,
        length: 4, write_sequence: 1, data_checksum: 7, data_sha256: vec![9; 32],
        ..Default::default() };
    let sealed = ObjectExtent { group: "g".into(), volume_id: 2, chunk_id: 10,
        object_offset: 4, length: 64 * 1024 * 1024, write_sequence: 1,
        kind: EXTENT_KIND_LOG_CHUNK, flags: EXTENT_FLAG_SEALED | EXTENT_FLAG_FOOTER_SHA256,
        footer_crc: 0xdead_beef, footer_sha256: vec![5; 32], ..Default::default() };
    let tail = ObjectExtent { group: "g".into(), volume_id: 2, chunk_id: 11,
        object_offset: 4 + 64 * 1024 * 1024, length: 100, write_sequence: 1,
        kind: EXTENT_KIND_LOG_CHUNK, flags: EXTENT_FLAG_TAIL, ..Default::default() };
    let value = ObjectManifest { format_version: 3, bucket: "b".into(), key: "k".into(),
        generation: 1, length: 104 + 64 * 1024 * 1024, extents: vec![page, sealed, tail],
        deleted: false };
    // This fixture exercises restore and encoding, not a publication entry point.
    let image = CatalogImage { format_version: CATALOG_FORMAT_VERSION, objects: vec![value] };
    let catalog = ManifestCatalog::from_bytes(&frame(b"MOMC", &image, MAX_SNAPSHOT).unwrap()).unwrap();
    let expected = original_image(&catalog);
    assert_eq!(collect(&catalog).0, expected);
    assert_eq!(catalog.to_bytes().unwrap(), expected);
    assert_eq!(ManifestCatalog::from_bytes(&expected).unwrap(), catalog);
}
