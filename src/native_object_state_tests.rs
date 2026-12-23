// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use crate::chunk_catalog::{ChunkCatalog, ChunkOutcome};
use crate::chunk_manifest::*;
use crate::initialized_log_manifest::*;
use crate::native_object_state::*;

#[test]
fn replacement_identity_preserves_the_durable_digest_without_allocating() {
    let stage = NativeStageStart {
        stage_id: 77,
        request_nonce: vec![9; 32],
        header: Some(ChunkManifest {
            bucket: "bucket".into(),
            key: "storage-é".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    #[cfg(all(target_os = "linux", feature = "metadata-consensus"))]
    use crate::cluster::meta_server::native_object_path_tests::allocation_measurement;
    #[cfg(all(target_os = "linux", feature = "metadata-consensus"))]
    allocation_measurement::start();
    let actual = stage.replacement_incarnation().unwrap();
    #[cfg(all(target_os = "linux", feature = "metadata-consensus"))]
    assert_eq!(allocation_measurement::finish(), (0, 0));
    assert_eq!(
        actual,
        [
            0xcf, 0xf9, 0xc1, 0xd0, 0xa3, 0x72, 0xbc, 0x45, 0x87, 0x93, 0x3a, 0x55, 0x7a, 0x02,
            0x5f, 0xfa,
        ],
    );
}

pub(crate) fn hash(m: &ChunkManifest) -> Vec<u8> {
    crate::chunk_integrity::sha256(&m.to_bytes().unwrap()).to_vec()
}
fn old_manifest() -> ChunkManifest {
    let mut m = crate::initialized_log_manifest_tests::fixture();
    m.extents[0].volume_id = 0;
    m.initialized_log.as_mut().unwrap().chunks[0].writer_epoch = 5;
    m
}
fn catalog() -> ChunkCatalog {
    let mut c = ChunkCatalog::default();
    c.apply(&ChunkOutcome::decide(None, old_manifest()).unwrap())
        .unwrap();
    c
}
pub(crate) fn start(id: u64, before: Option<&ChunkManifest>, target: u64) -> NativeStageStart {
    let mut header = old_manifest();
    header.generation = before.map_or(1, |m| m.generation + 1);
    header.length = 0;
    header.extents.clear();
    header.initialized_log.as_mut().unwrap().chunks.clear();
    let mut s = NativeStageStart {
        stage_id: id,
        kind: STAGE_REPLACE,
        header: Some(header),
        expected_generation: before.map_or(0, |m| m.generation),
        expected_manifest_digest: before.map_or_else(Vec::new, hash),
        holder: "writer".into(),
        writer_epoch: id,
        created_ms: 1000,
        expires_at_ms: 10000,
        request_nonce: vec![9; 32],
        target_length: target,
        base_length: 0,
        replace_end: 0,
    };
    let birth = s.replacement_incarnation().unwrap();
    s.header
        .as_mut()
        .unwrap()
        .initialized_log
        .as_mut()
        .unwrap()
        .object_incarnation = birth.to_vec();
    s.validate().unwrap();
    s
}
pub(crate) fn chunk(
    s: &NativeStageStart,
    allocation: u64,
    offset: u64,
    length: u64,
    extent_index: u32,
) -> NativeOwnedChunk {
    let (volume_id, chunk_id) = crate::object_manifest::chunk_identity_of_index(allocation);
    NativeOwnedChunk {
        allocation_id: allocation,
        extent: Some(ChunkExtent {
            group: "data-a".into(),
            volume_id,
            chunk_id,
            kind: CHUNK_KIND_LOG,
            object_offset: offset,
            length,
            ..Default::default()
        }),
        initialization: Some(InitializedChunk {
            extent_index,
            chunk_generation: 1,
            writer_epoch: s.writer_epoch,
            replicas: (0..3)
                .map(|i| InitializedReplica {
                    member_id: format!("member-{i}"),
                    storage_incarnation: if s.header.as_ref().unwrap().format_version
                        == CHUNK_MANIFEST_PHYSICAL_FORMAT
                    {
                        vec![40 + i; 16]
                    } else {
                        Vec::new()
                    },
                    initialization: vec![(allocation as u8).wrapping_mul(3).wrapping_add(i); 16],
                })
                .collect(),
        }),
    }
}
pub(crate) fn publication(s: &NativeStageStart, owned: &[NativeOwnedChunk]) -> ChunkManifest {
    let mut m = s.header.clone().unwrap();
    m.length = s.target_length;
    for (i, c) in owned.iter().enumerate() {
        let mut extent = c.extent.clone().unwrap();
        extent.flags = if i + 1 == owned.len() {
            CHUNK_FLAG_TAIL
        } else {
            CHUNK_FLAG_SEALED
        };
        m.extents.push(extent);
        m.initialized_log
            .as_mut()
            .unwrap()
            .chunks
            .push(c.initialization.clone().unwrap());
    }
    m.validate().unwrap();
    m
}
fn assert_same(state: &NativeObjectState, before: &[u8]) {
    assert_eq!(state.to_bytes().unwrap(), before);
}

#[cfg(all(target_os = "linux", feature = "metadata-consensus"))]
#[test]
#[ignore = "allocation measurement for metadata publication apply"]
fn measure_native_publication_apply_allocations() {
    use crate::cluster::meta_server::native_object_path_tests::allocation_measurement;

    let physical = || {
        let mut manifest = old_manifest();
        manifest.format_version = CHUNK_MANIFEST_PHYSICAL_FORMAT;
        for (index, replica) in manifest.initialized_log.as_mut().unwrap().chunks[0].replicas.iter_mut().enumerate() {
            replica.storage_incarnation = vec![40 + index as u8; 16];
        }
        manifest
    };
    for corpus in [128, 8192] {
        for replace in [false, true] {
            let mut catalog = ChunkCatalog::default();
            for index in 0..corpus {
                let mut manifest = physical();
                manifest.key = format!("prefill-{index:08}");
                catalog.apply(&ChunkOutcome::decide(None, manifest).unwrap()).unwrap();
            }
            let prior = replace.then(physical);
            if let Some(prior) = &prior {
                catalog.apply(&ChunkOutcome::decide(None, prior.clone()).unwrap()).unwrap();
            }
            let mut stage = start(10, prior.as_ref(), 4096);
            stage.header.as_mut().unwrap().format_version = CHUNK_MANIFEST_PHYSICAL_FORMAT;
            let owned = chunk(&stage, 11, 0, 4096, 0);
            let mut after = publication(&stage, std::slice::from_ref(&owned));
            after.extents[0].flags = CHUNK_FLAG_SEALED;
            let mut state = NativeObjectState::default();
            allocation_measurement::start();
            state.begin(stage, &catalog, 1000).unwrap();
            let (begin_calls, begin_bytes) = allocation_measurement::finish();
            allocation_measurement::start();
            state.extend(10, 10, "writer", 1001, owned).unwrap();
            let (extend_calls, extend_bytes) = allocation_measurement::finish();
            eprintln!(
                "NATIVE_METADATA_STAGE_ALLOCATIONS corpus={corpus} replace={replace} begin_calls={begin_calls} begin_bytes={begin_bytes} extend_calls={extend_calls} extend_bytes={extend_bytes}"
            );
            let (mut min_calls, mut max_calls) = (u64::MAX, 0);
            let (mut min_bytes, mut max_bytes) = (u64::MAX, 0);
            for _ in 0..128 {
                // Keep the original shallow roots alive as on the leader draft path.
                let mut draft = state.clone();
                let mut draft_catalog = catalog.clone();
                let proposed = after.clone();
                allocation_measurement::start();
                let result = draft.publish(10, 11, "writer", 1002, 12, proposed, &mut draft_catalog);
                let (calls, bytes) = allocation_measurement::finish();
                result.unwrap();
                assert_eq!(draft_catalog.get(&after.object_id()).unwrap().as_ref(), &after);
                min_calls = min_calls.min(calls);
                max_calls = max_calls.max(calls);
                min_bytes = min_bytes.min(bytes);
                max_bytes = max_bytes.max(bytes);
            }
            eprintln!("NATIVE_METADATA_ALLOCATIONS corpus={corpus} replace={replace} samples=128 calls={min_calls}..{max_calls} bytes={min_bytes}..{max_bytes}");
        }
    }
}

#[test]
fn staged_chunks_remain_unpublished_and_recover_before_atomic_publication() {
    let mut c = ChunkCatalog::default();
    let mut state = NativeObjectState::default();
    let s = start(10, None, 4);
    assert!(state.begin(s.clone(), &c, 1000).unwrap());
    assert!(!state.begin(s.clone(), &c, 1000).unwrap());
    let owned = chunk(&s, 11, 0, 4, 0);
    state.extend(10, 10, "writer", 1001, owned.clone()).unwrap();
    assert!(c.is_empty());
    assert_eq!(state.owned_chunks(10).count(), 1);
    let saved = state.to_bytes().unwrap();
    let mut restored = NativeObjectState::from_bytes(&saved).unwrap();
    assert_eq!(state, restored);
    let after = publication(&s, &[owned]);
    restored
        .publish(10, 11, "writer", 1002, 12, after.clone(), &mut c)
        .unwrap();
    assert_eq!(**c.get(&after.object_id()).unwrap(), after);
    assert_eq!(restored.stage_count(), 0);
    assert!(restored
        .publish(10, 11, "writer", 1002, 13, after, &mut c)
        .is_err());
}
#[test]
fn object_stage_ownership_and_expected_version_reject_conflicts_without_mutation() {
    let c = ChunkCatalog::default();
    let mut state = NativeObjectState::default();
    let s = start(10, None, 4);
    state.begin(s, &c, 1000).unwrap();
    let before = state.to_bytes().unwrap();
    assert!(state.begin(start(12, None, 4), &c, 1000).is_err());
    assert_same(&state, &before);
    let c = catalog();
    let mut empty = NativeObjectState::default();
    assert!(empty.begin(start(10, None, 4), &c, 1000).is_err());
    let mut wrong = start(20, Some(&old_manifest()), 4);
    wrong.expected_manifest_digest[0] ^= 1;
    assert!(empty.begin(wrong, &c, 1000).is_err());
    assert!(empty.is_default());
}
#[test]
fn allocation_offsets_epoch_and_initializations_are_checked_before_state_changes() {
    let c = ChunkCatalog::default();
    let mut state = NativeObjectState::default();
    let s = start(10, None, 4);
    state.begin(s.clone(), &c, 1000).unwrap();
    let before = state.to_bytes().unwrap();
    for field in 0..6 {
        let mut owned = chunk(&s, 11, 0, 4, 0);
        match field {
            0 => owned.extent.as_mut().unwrap().chunk_id += 1,
            1 => owned.extent.as_mut().unwrap().object_offset = 1,
            2 => owned.extent.as_mut().unwrap().length = 5,
            3 => owned.initialization.as_mut().unwrap().writer_epoch = 9,
            4 => {
                let init = owned.initialization.as_mut().unwrap();
                init.replicas[1] = init.replicas[0].clone();
            }
            _ => owned.extent.as_mut().unwrap().flags = CHUNK_FLAG_TAIL,
        }
        assert!(state.extend(10, 10, "writer", 1001, owned).is_err());
        assert_same(&state, &before);
    }
}
#[test]
fn expiration_releases_the_mutation_slot_but_preserves_durable_cleanup_ownership() {
    let c = ChunkCatalog::default();
    let mut state = NativeObjectState::default();
    let s = start(10, None, 8);
    state.begin(s.clone(), &c, 1000).unwrap();
    state
        .extend(10, 10, "writer", 1001, chunk(&s, 11, 0, 4, 0))
        .unwrap();
    state
        .extend(10, 11, "writer", 1002, chunk(&s, 13, 4, 4, 1))
        .unwrap();
    let before = state.to_bytes().unwrap();
    assert!(state.abort(10, 13, "writer", 10000, 14).is_err());
    assert!(state.expire_stage(10, 13, 10000, 9999, 14).is_err());
    assert_same(&state, &before);
    state.expire_stage(10, 13, 10000, 10000, 14).unwrap();
    assert_eq!(state.stage_count(), 0);
    assert_eq!(state.retired_stage_count(), 1);
    let recovered = NativeObjectState::from_bytes(&state.to_bytes().unwrap()).unwrap();
    assert_eq!(recovered.retired_allocation(10, 14, 11).unwrap().allocation_id, 11);
    assert_eq!(recovered.retired_allocation(10, 14, 13).unwrap().allocation_id, 13);
    assert!(recovered.retired_allocation(10, 14, 12).is_none());
    assert!(recovered.retired_allocation(10, 15, 13).is_none());
    let (_, position, first) = recovered.next_retired_allocation(0, 0).unwrap();
    assert_eq!(position, 14);
    assert_eq!(first.unwrap().allocation_id, 11);
    let (_, _, second) = recovered.next_retired_allocation(10, 11).unwrap();
    assert_eq!(second.unwrap().allocation_id, 13);
    assert!(recovered.next_retired_allocation(10, 13).is_none());
    state.begin(start(15, None, 4), &c, 10000 - 1).unwrap();
    assert_eq!(state.stage_count(), 1);
    assert_eq!(state.retired_stage_count(), 1);
}
#[test]
fn abort_cleanup_and_recovery_never_reuse_consumed_metadata_positions() {
    let c = ChunkCatalog::default();
    let mut state = NativeObjectState::default();
    let s = start(10, None, 4);
    state.begin(s.clone(), &c, 1000).unwrap();
    state
        .extend(10, 10, "writer", 1001, chunk(&s, 11, 0, 4, 0))
        .unwrap();
    state.abort(10, 11, "writer", 1002, 12).unwrap();
    let before = state.to_bytes().unwrap();
    assert!(state.forget_retired_stage(10, 11, 13).is_err());
    assert_same(&state, &before);
    state.forget_retired_stage(10, 12, 13).unwrap();
    let mut recovered = NativeObjectState::from_bytes(&state.to_bytes().unwrap()).unwrap();
    assert!(!recovered.is_default());
    assert_eq!(recovered.stage_count(), 0);
    assert_eq!(recovered.retired_stage_count(), 0);
    assert!(recovered.begin(s, &c, 1000).is_err());
}
#[test]
fn publication_checks_owner_deadline_identity_and_current_catalog_atomically() {
    let mut c = ChunkCatalog::default();
    let mut state = NativeObjectState::default();
    let s = start(10, None, 4);
    state.begin(s.clone(), &c, 1000).unwrap();
    let owned = chunk(&s, 11, 0, 4, 0);
    state.extend(10, 10, "writer", 1001, owned.clone()).unwrap();
    let after = publication(&s, &[owned]);
    let before = state.to_bytes().unwrap();
    assert!(state
        .publish(10, 11, "other", 1002, 12, after.clone(), &mut c)
        .is_err());
    assert!(state
        .publish(10, 10, "writer", 1002, 12, after.clone(), &mut c)
        .is_err());
    assert!(state
        .publish(10, 11, "writer", 10000, 12, after.clone(), &mut c)
        .is_err());
    let mut wrong = after.clone();
    wrong.initialized_log.as_mut().unwrap().chunks[0].replicas[0].initialization = vec![77; 16];
    assert!(state
        .publish(10, 11, "writer", 1002, 12, wrong, &mut c)
        .is_err());
    assert!(c.is_empty());
    assert_same(&state, &before);
    c.apply(&ChunkOutcome::decide(None, old_manifest()).unwrap())
        .unwrap();
    let catalog_before = c.to_bytes().unwrap();
    assert!(state
        .publish(10, 11, "writer", 1002, 12, after, &mut c)
        .is_err());
    assert_eq!(c.to_bytes().unwrap(), catalog_before);
    assert_same(&state, &before);
}
#[test]
fn read_pins_share_retention_and_survive_overwrite_with_expected_deadline_removal() {
    let mut c = catalog();
    let old = old_manifest();
    let mut state = NativeObjectState::default();
    for id in [20, 21] {
        state
            .open_pin(
                NativeReadPin {
                    pin_id: id,
                    bucket: old.bucket.clone(),
                    key: old.key.clone(),
                    generation: old.generation,
                    manifest_digest: hash(&old),
                    expires_at_ms: 10000,
                },
                &c,
                1000,
            )
            .unwrap();
    }
    assert_eq!(state.retained_count(), 1);
    assert!(std::sync::Arc::ptr_eq(
        &state.pinned_manifest(20, 2000).unwrap(),
        &state.pinned_manifest(21, 2000).unwrap()
    ));
    let mut restored = NativeObjectState::from_bytes(&state.to_bytes().unwrap()).unwrap();
    let mut after_restart = restored.pin(21).unwrap().clone();
    after_restart.pin_id = 22;
    after_restart.manifest_digest[0] ^= 1;
    assert!(restored.open_pin(after_restart.clone(), &c, 2000).is_err());
    after_restart.manifest_digest[0] ^= 1;
    restored.open_pin(after_restart, &c, 2000).unwrap();
    assert_eq!(restored.retained_count(), 1);
    assert_eq!(restored.pin_count(), 3);

    let captured = state.clone();
    let s = start(30, Some(&old), 4);
    state.begin(s.clone(), &c, 1000).unwrap();
    let owned = chunk(&s, 31, 0, 4, 0);
    state.extend(30, 30, "writer", 1001, owned.clone()).unwrap();
    let after = publication(&s, &[owned]);
    state
        .publish(30, 31, "writer", 1002, 32, after, &mut c)
        .unwrap();
    assert_eq!(*state.pinned_manifest(20, 2000).unwrap(), old);
    assert_eq!(captured.pin_count(), 2);
    let mut recovered = NativeObjectState::from_bytes(&state.to_bytes().unwrap()).unwrap();
    assert_eq!(recovered.expired_pins(9999).count(), 0);
    assert_eq!(
        recovered.expired_pins(10000).collect::<Vec<_>>(),
        vec![(20, 10000), (21, 10000)]
    );
    recovered.renew_pin(20, 10000, 11000, 2000, 33).unwrap();
    assert_eq!(
        recovered.expired_pins(11000).collect::<Vec<_>>(),
        vec![(21, 10000), (20, 11000)]
    );
    assert!(recovered.close_pin(20, 10000, 34).is_err());
    recovered.close_pin(20, 11000, 34).unwrap();
    assert_eq!(recovered.retained_count(), 1);
    recovered.close_pin(21, 10000, 35).unwrap();
    assert_eq!(recovered.expired_pins(u64::MAX).count(), 0);
    assert_eq!(recovered.retained_count(), 0);
    assert!(recovered.pinned_manifest(20, 2000).is_err());
    assert_eq!(captured.pin_count(), 2);
}
#[test]
fn read_pin_admission_expiry_and_damaged_images_fail_closed() {
    let c = catalog();
    let old = old_manifest();
    let mut state = NativeObjectState::default();
    let pin = NativeReadPin {
        pin_id: 20,
        bucket: old.bucket.clone(),
        key: old.key.clone(),
        generation: 1,
        manifest_digest: hash(&old),
        expires_at_ms: 10000,
    };
    let mut wrong = pin.clone();
    wrong.manifest_digest[0] ^= 1;
    assert!(state.open_pin(wrong, &c, 1000).is_err());
    state.open_pin(pin, &c, 1000).unwrap();
    assert!(state.pinned_manifest(20, 10000).is_err());
    let before = state.to_bytes().unwrap();
    assert!(state.expire_pin(20, 10000, 9999, 21).is_err());
    assert_same(&state, &before);
    state.expire_pin(20, 10000, 10000, 21).unwrap();
    assert_eq!(state.expired_pins(u64::MAX).count(), 0);
    assert_eq!(state.retained_count(), 0);
    let mut bytes = before;
    let i = bytes.len() - 1;
    bytes[i] ^= 1;
    assert!(NativeObjectState::from_bytes(&bytes).is_err());
}
#[test]
fn multi_chunk_stages_recover_and_reject_cross_chunk_nonce_reuse() {
    let mut c = ChunkCatalog::default();
    let mut state = NativeObjectState::default();
    let s = start(10, None, 8);
    state.begin(s.clone(), &c, 1000).unwrap();
    let first = chunk(&s, 11, 0, 4, 0);
    state.extend(10, 10, "writer", 1001, first.clone()).unwrap();
    let mut wrong = chunk(&s, 12, 4, 4, 1);
    wrong.initialization.as_mut().unwrap().replicas =
        first.initialization.as_ref().unwrap().replicas.clone();
    assert!(state.extend(10, 11, "writer", 1001, wrong).is_err());
    let last = chunk(&s, 12, 4, 4, 1);
    state.extend(10, 11, "writer", 1001, last.clone()).unwrap();
    let mut recovered = NativeObjectState::from_bytes(&state.to_bytes().unwrap()).unwrap();
    recovered
        .publish(
            10,
            12,
            "writer",
            1002,
            13,
            publication(&s, &[first, last]),
            &mut c,
        )
        .unwrap();
    assert_eq!(c.iter().next().unwrap().1.length, 8);
}
#[test]
fn rollover_preserves_old_bytes_and_seals_only_the_tail_under_the_admitted_epoch() {
    let mut c = catalog();
    let old = old_manifest();
    let mut state = NativeObjectState::default();
    let mut s = start(20, Some(&old), 10);
    s.kind = STAGE_ADD_TAIL;
    s.base_length = 6;
    s.header
        .as_mut()
        .unwrap()
        .initialized_log
        .as_mut()
        .unwrap()
        .object_incarnation = old
        .initialized_log
        .as_ref()
        .unwrap()
        .object_incarnation
        .clone();
    let mut stale = s.clone();
    stale.expected_manifest_digest[0] ^= 1;
    assert!(state.begin(stale, &c, 1000).is_err());
    state.begin(s.clone(), &c, 1000).unwrap();
    let owned = chunk(&s, 21, 6, 4, 1);
    state.extend(20, 20, "writer", 1001, owned.clone()).unwrap();
    let mut after = old.clone();
    after.generation = 2;
    after.length = 10;
    after.extents[0].length = 6;
    after.extents[0].flags = CHUNK_FLAG_SEALED;
    after.initialized_log.as_mut().unwrap().chunks[0].writer_epoch = 20;
    let mut extent = owned.extent.clone().unwrap();
    extent.flags = CHUNK_FLAG_TAIL;
    after.extents.push(extent);
    after
        .initialized_log
        .as_mut()
        .unwrap()
        .chunks
        .push(owned.initialization.clone().unwrap());
    after.validate().unwrap();
    let before = state.to_bytes().unwrap();
    let reopened = NativeObjectState::from_bytes(&before).unwrap();
    assert_eq!(reopened, state);
    let mut wrong = after.clone();
    wrong.extents[0].chunk_id += 1;
    assert!(state
        .publish(20, 21, "writer", 1002, 22, wrong, &mut c)
        .is_err());
    assert_same(&state, &before);
    state
        .publish(20, 21, "writer", 1002, 22, after.clone(), &mut c)
        .unwrap();
    assert_eq!(**c.get(&old.object_id()).unwrap(), after);
}

fn native_service() -> crate::MatrixMetaService {
    let mut service = crate::MatrixMetaService::new();
    service.cluster_features.raised = crate::cluster_features::FEATURE_UNIFIED_LOG_WRITERS
        | crate::cluster_features::FEATURE_NATIVE_OBJECT_STATE;
    service
}
#[test]
fn metadata_snapshot_26_preserves_staged_ownership_and_immutable_captures() {
    let mut service = native_service();
    let s = start(10, None, 4);
    let owned = chunk(&s, 11, 0, 4, 0);
    service
        .native_objects
        .begin(s.clone(), &service.chunk_catalog, 1000)
        .unwrap();
    service
        .native_objects
        .extend(10, 10, "writer", 1001, owned.clone())
        .unwrap();
    service.placement_commit_index = 11;
    let captured = service.export_snapshot();
    let bytes = captured.to_bytes().unwrap();
    assert!(bytes.windows(11).any(|b| b == b"MOSRSMETA26"));
    let decoded = crate::MetaSnapshot::from_bytes(&bytes).unwrap();
    assert_eq!(decoded, captured);
    let streamed =
        crate::MetaSnapshot::read_from(&mut std::io::Cursor::new(&bytes), bytes.len() as u64)
            .unwrap();
    assert_eq!(streamed, decoded);
    let mut restored = crate::MatrixMetaService::new();
    restored.install_snapshot(decoded).unwrap();
    assert_eq!(
        restored.native_objects.owned_chunks(10).next().unwrap(),
        &owned
    );
    restored
        .native_objects
        .publish(
            10,
            11,
            "writer",
            1002,
            12,
            publication(&s, &[owned]),
            &mut restored.chunk_catalog,
        )
        .unwrap();
    restored.placement_commit_index = 12;
    restored.export_snapshot().to_bytes().unwrap();
    assert_eq!(captured.to_bytes().unwrap(), bytes);
    assert!(captured.chunk_catalog.is_empty());
}
#[test]
fn snapshot_floor_requires_activation_dependencies_and_committed_native_positions() {
    let mut service = crate::MatrixMetaService::new();
    let s = start(10, None, 4);
    service
        .native_objects
        .begin(s, &service.chunk_catalog, 1000)
        .unwrap();
    service.placement_commit_index = 10;
    assert!(service.export_snapshot().to_bytes().is_err());
    service.cluster_features.raised = crate::cluster_features::FEATURE_NATIVE_OBJECT_STATE;
    assert!(service.export_snapshot().to_bytes().is_err());
    service.cluster_features.raised |= crate::cluster_features::FEATURE_UNIFIED_LOG_WRITERS;
    service.placement_commit_index = 9;
    assert!(service.export_snapshot().to_bytes().is_err());
    service.placement_commit_index = 10;
    service.export_snapshot().to_bytes().unwrap();
    assert_ne!(
        crate::cluster_features::SUPPORTED_FEATURES
            & crate::cluster_features::FEATURE_NATIVE_OBJECT_STATE,
        0
    );
}
#[test]
fn native_snapshot_checksum_binds_contents_even_when_revisions_match() {
    let mut first = native_service();
    let s = start(10, None, 4);
    first
        .native_objects
        .begin(s, &first.chunk_catalog, 1000)
        .unwrap();
    first.placement_commit_index = 10;
    let mut snapshot = first.export_snapshot();
    let mut alternate = start(10, None, 4);
    alternate.request_nonce = vec![8; 32];
    let birth = alternate.replacement_incarnation().unwrap();
    alternate
        .header
        .as_mut()
        .unwrap()
        .initialized_log
        .as_mut()
        .unwrap()
        .object_incarnation = birth.to_vec();
    let mut other = NativeObjectState::default();
    other.begin(alternate, &first.chunk_catalog, 1000).unwrap();
    assert_eq!(other.revision(), first.native_objects.revision());
    snapshot.native_objects = other;
    assert!(snapshot.to_bytes().is_err());
    snapshot.checksum = snapshot.checksum_material_hash();
    snapshot.to_bytes().unwrap();
}
#[test]
fn native_snapshot_rejects_downgraded_and_future_floor_and_corrupted_state_blob() {
    let mut service = native_service();
    service
        .native_objects
        .begin(start(10, None, 4), &service.chunk_catalog, 1000)
        .unwrap();
    service.placement_commit_index = 10;
    let bytes = service.export_snapshot().to_bytes().unwrap();
    let magic = bytes.windows(11).position(|b| b == b"MOSRSMETA26").unwrap();
    for last in [b'4', b'5', b'7'] {
        let mut bad = bytes.clone();
        bad[magic + 10] = last;
        assert!(crate::MetaSnapshot::from_bytes(&bad).is_err());
    }
    let at = bytes.windows(4).position(|b| b == b"MONS").unwrap();
    let mut bad = bytes;
    bad[at + 12] ^= 1;
    assert!(crate::MetaSnapshot::from_bytes(&bad).is_err());
}
#[test]
fn native_snapshot_cache_changes_for_pin_mutations_without_catalog_changes() {
    let mut service = native_service();
    service.next_commit_index = 2;
    let s = start(10, None, 4);
    let owned = chunk(&s, 11, 0, 4, 0);
    service
        .native_objects
        .begin(s.clone(), &service.chunk_catalog, 1000)
        .unwrap();
    service
        .native_objects
        .extend(10, 10, "writer", 1001, owned.clone())
        .unwrap();
    let after = publication(&s, &[owned]);
    service
        .native_objects
        .publish(
            10,
            11,
            "writer",
            1002,
            12,
            after.clone(),
            &mut service.chunk_catalog,
        )
        .unwrap();
    service.placement_commit_index = 20;
    let first = service.export_snapshot_chunk(0, 1 << 20).unwrap();
    let revision = service.chunk_catalog.revision();
    service
        .native_objects
        .open_pin(
            NativeReadPin {
                pin_id: 13,
                bucket: after.bucket.clone(),
                key: after.key.clone(),
                generation: 1,
                manifest_digest: hash(&after),
                expires_at_ms: 10000,
            },
            &service.chunk_catalog,
            1000,
        )
        .unwrap();
    let next = service.export_snapshot_chunk(0, 1 << 20).unwrap();
    assert_eq!(service.chunk_catalog.revision(), revision);
    assert_ne!(first.full_checksum, next.full_checksum);
    let decoded = crate::MetaSnapshot::from_bytes(&next.payload).unwrap();
    assert_eq!(decoded.native_objects.pin_count(), 1);
}
#[test]
fn snapshot_validation_rejects_shared_native_storage_and_live_retirement_overlap() {
    let mut c = ChunkCatalog::default();
    let mut state = NativeObjectState::default();
    let s = start(10, None, 4);
    let owned = chunk(&s, 11, 0, 4, 0);
    state.begin(s.clone(), &c, 1000).unwrap();
    state.extend(10, 10, "writer", 1001, owned.clone()).unwrap();
    state.abort(10, 11, "writer", 1002, 12).unwrap();
    let first = publication(&s, &[owned]);
    c.apply(&ChunkOutcome::decide(None, first.clone()).unwrap())
        .unwrap();
    assert!(state.validate_snapshot(&c, 12).is_err());
    let mut other = first;
    other.key = "other".into();
    c.apply(&ChunkOutcome::decide(None, other).unwrap())
        .unwrap();
    assert!(NativeObjectState::default()
        .validate_snapshot(&c, 12)
        .is_err());
}

#[test]
fn snapshot_keeps_shared_extents_readable_in_a_pinned_generation() {
    let mut catalog = ChunkCatalog::default();
    let mut state = NativeObjectState::default();
    let stage = start(10, None, 8);
    let prefix = chunk(&stage, 11, 0, 4, 0);
    let suffix = chunk(&stage, 12, 4, 4, 1);
    let first = publication(&stage, &[prefix.clone(), suffix]);
    catalog
        .apply(&ChunkOutcome::decide(None, first.clone()).unwrap())
        .unwrap();
    state
        .open_pin(
            NativeReadPin {
                pin_id: 13,
                bucket: first.bucket.clone(),
                key: first.key.clone(),
                generation: first.generation,
                manifest_digest: hash(&first),
                expires_at_ms: 10000,
            },
            &catalog,
            1000,
        )
        .unwrap();

    let update = start(14, Some(&first), first.length);
    let replacement = chunk(&update, 15, 4, 4, 1);
    let mut second = publication(&update, &[prefix, replacement]);
    second.initialized_log.as_mut().unwrap().object_incarnation =
        first.initialized_log.as_ref().unwrap().object_incarnation.clone();
    catalog
        .apply(&ChunkOutcome::decide(Some(first.clone()), second.clone()).unwrap())
        .unwrap();
    let catalog = ChunkCatalog::from_bytes(&catalog.to_bytes().unwrap()).unwrap();
    let restored = NativeObjectState::from_bytes(&state.to_bytes().unwrap()).unwrap();
    restored.validate_snapshot(&catalog, 16).unwrap();
    let pinned = restored.pinned_manifest(13, 1001).unwrap();
    let current = catalog.get(&second.object_id()).unwrap();
    assert_eq!(pinned.as_ref(), &first);
    assert_eq!(current.as_ref(), &second);
    assert_eq!(pinned.extents[0], current.extents[0]);
    assert_ne!(pinned.extents[1].chunk_id, current.extents[1].chunk_id);
}

#[test]
fn sealed_partial_replacement_preserves_prefix_suffix_and_pinned_view() {
    let initial = start(10, None, 12);
    let mut old = publication(&initial, &[
        chunk(&initial, 11, 0, 4, 0),
        chunk(&initial, 12, 4, 4, 1),
        chunk(&initial, 13, 8, 4, 2),
    ]);
    old.extents.last_mut().unwrap().flags = CHUNK_FLAG_SEALED;
    let mut catalog = ChunkCatalog::default();
    catalog.apply(&ChunkOutcome::decide(None, old.clone()).unwrap()).unwrap();
    let mut state = NativeObjectState::default();
    state.open_pin(NativeReadPin {
        pin_id: 14,
        bucket: old.bucket.clone(),
        key: old.key.clone(),
        generation: old.generation,
        manifest_digest: hash(&old),
        expires_at_ms: 10_000,
    }, &catalog, 1000).unwrap();

    let mut stage = start(15, Some(&old), old.length);
    stage.kind = STAGE_REPLACE_RANGE;
    stage.base_length = 4;
    stage.replace_end = 8;
    stage.header.as_mut().unwrap().initialized_log.as_mut().unwrap().object_incarnation =
        old.initialized_log.as_ref().unwrap().object_incarnation.clone();
    let mut unaligned = stage.clone();
    unaligned.replace_end = 9;
    assert!(state.begin(unaligned, &catalog, 1000).is_err());
    state.begin(stage.clone(), &catalog, 1000).unwrap();
    let oversized = chunk(&stage, 16, 4, 5, 1);
    assert!(state.extend(15, 15, "writer", 1001, oversized).is_err());
    let left = chunk(&stage, 16, 4, 2, 1);
    let right = chunk(&stage, 17, 6, 2, 2);
    state.extend(15, 15, "writer", 1001, left.clone()).unwrap();
    state.extend(15, 16, "writer", 1002, right.clone()).unwrap();
    let mut state = NativeObjectState::from_bytes(&state.to_bytes().unwrap()).unwrap();

    let mut next = old.clone();
    next.generation += 1;
    next.extents.splice(1..2, [&left, &right].map(|part| {
        let mut extent = part.extent.clone().unwrap();
        extent.flags = CHUNK_FLAG_SEALED;
        extent
    }));
    let bindings = &mut next.initialized_log.as_mut().unwrap().chunks;
    bindings.splice(1..2, [&left, &right].map(|part| part.initialization.clone().unwrap()));
    bindings[3].extent_index = 3;

    let mut changed_suffix = next.clone();
    changed_suffix.extents[3].chunk_id += 1;
    assert!(state.publish(15, 17, "writer", 1003, 18, changed_suffix, &mut catalog).is_err());
    let publication = state.prepare_publish(15, 17, "writer", 1003, 18,
        next.clone(), &catalog, None, false, true).unwrap().unwrap();
    catalog.install_publication(publication);
    assert_eq!(catalog.get(&old.object_id()).unwrap().as_ref(), &next);
    assert_eq!(state.pinned_manifest(14, 1004).unwrap().as_ref(), &old);
    let mut state = NativeObjectState::from_bytes(&state.to_bytes().unwrap()).unwrap();
    state.validate_snapshot(&catalog, 18).unwrap();
    assert_eq!(state.partial_publication_receipt(15, 17, &stage.request_nonce),
        Some((next.generation, 18)));
    assert_eq!(state.partial_publication_receipt(15, 16, &stage.request_nonce), None);
    assert_eq!(state.partial_publication_receipt(15, 17, &[0; 32]), None);
    assert!(state.eligible_published_retirement(12, &catalog).is_none());
    assert!(state.next_published_retirement(0, false, &catalog).is_none());
    assert!(state.complete_published_retirement(12, 18, &catalog, 19).is_err());
    state.close_pin(14, 10_000, 19).unwrap();
    let retired = state.eligible_published_retirement(12, &catalog).unwrap();
    assert_eq!(retired.position, 18);
    assert_eq!(retired.chunk.as_ref().unwrap().extent.as_ref(), Some(&old.extents[1]));
    assert!(state.eligible_published_retirement(11, &catalog).is_none());
    assert!(state.eligible_published_retirement(13, &catalog).is_none());
    assert_eq!(state.next_published_retirement(0, false, &catalog).unwrap().0, 12);
    assert!(state.next_published_retirement(12, false, &catalog).is_none());
    assert!(state.complete_published_retirement(12, 17, &catalog, 20).is_err());
    state.complete_published_retirement(12, 18, &catalog, 20).unwrap();
    let mut restored = NativeObjectState::from_bytes(&state.to_bytes().unwrap()).unwrap();
    assert!(restored.next_published_retirement(0, false, &catalog).is_none());
    let mut current = next;
    for index in 0..32 {
        let id = 21 + 3 * index;
        let mut replacement = start(id, Some(&current), current.length);
        replacement.kind = STAGE_REPLACE_RANGE;
        replacement.replace_end = 4;
        replacement.header.as_mut().unwrap().initialized_log.as_mut().unwrap().object_incarnation =
            current.initialized_log.as_ref().unwrap().object_incarnation.clone();
        let mut allocation = chunk(&replacement, id + 1, 0, 4, 0);
        for (member, replica) in allocation.initialization.as_mut().unwrap().replicas.iter_mut().enumerate() {
            replica.initialization.fill(0);
            replica.initialization[..8].copy_from_slice(&id.to_le_bytes());
            replica.initialization[8] = member as u8;
        }
        restored.begin(replacement, &catalog, 1000).unwrap();
        restored.extend(id, id, "writer", 1001, allocation.clone()).unwrap();
        current.generation += 1;
        current.extents[0] = allocation.extent.unwrap();
        current.extents[0].flags = CHUNK_FLAG_SEALED;
        current.initialized_log.as_mut().unwrap().chunks[0] = allocation.initialization.unwrap();
        let publication = restored.prepare_publish(id, id + 1, "writer", 1002, id + 2,
            current.clone(), &catalog, None, false, true).unwrap().unwrap();
        catalog.install_publication(publication);
        assert_eq!(restored.partial_publication_receipt(15, 17, &stage.request_nonce),
            (index < 31).then_some((current.generation - index - 1, 18)));
    }
    let restored = NativeObjectState::from_bytes(&restored.to_bytes().unwrap()).unwrap();
    assert_eq!(restored.partial_publication_receipt(15, 17, &stage.request_nonce), None);
    assert_eq!(restored.partial_publication_receipt(114, 115, &stage.request_nonce),
        Some((current.generation, 116)));
}

#[test]
fn full_native_replacement_retires_sealed_storage_after_the_pin_closes() {
    let initial = start(10, None, 4);
    let mut original = publication(&initial, &[chunk(&initial, 11, 0, 4, 0)]);
    original.extents[0].flags = CHUNK_FLAG_SEALED;
    let mut catalog = ChunkCatalog::default();
    catalog.apply(&ChunkOutcome::decide(None, original.clone()).unwrap()).unwrap();
    let mut state = NativeObjectState::default();
    state.open_pin(NativeReadPin {
        pin_id: 12,
        bucket: original.bucket.clone(),
        key: original.key.clone(),
        generation: original.generation,
        manifest_digest: hash(&original),
        expires_at_ms: 10_000,
    }, &catalog, 1000).unwrap();
    let stage = start(13, Some(&original), 4);
    let replacement = chunk(&stage, 14, 0, 4, 0);
    state.begin(stage.clone(), &catalog, 1000).unwrap();
    state.extend(13, 13, "writer", 1001, replacement.clone()).unwrap();
    let next = publication(&stage, &[replacement]);
    let outcome = state.prepare_publish(13, 14, "writer", 1002, 15, next,
        &catalog, None, true, false).unwrap().unwrap();
    catalog.install_publication(outcome);
    assert_eq!(state.pinned_manifest(12, 1003).unwrap().as_ref(), &original);
    assert!(state.eligible_published_retirement(11, &catalog).is_none());
    let mut state = NativeObjectState::from_bytes(&state.to_bytes().unwrap()).unwrap();
    state.validate_snapshot(&catalog, 15).unwrap();
    state.close_pin(12, 10_000, 16).unwrap();
    assert_eq!(state.next_published_retirement(0, false, &catalog).unwrap().0, 11);
    assert!(state.eligible_published_retirement(14, &catalog).is_none());
}

#[test]
fn final_native_name_unlink_retires_sealed_storage_after_the_pin_closes() {
    let initial = start(10, None, 8);
    let mut manifest = publication(&initial, &[
        chunk(&initial, 11, 0, 4, 0),
        chunk(&initial, 12, 4, 4, 1),
    ]);
    manifest.extents[1].flags = CHUNK_FLAG_SEALED;
    let id = manifest.object_id();
    let mut catalog = ChunkCatalog::default();
    catalog.apply(&ChunkOutcome::decide(None, manifest.clone()).unwrap()).unwrap();
    let mut state = NativeObjectState::default();
    let binding = state.register_object_name(id.clone(), &catalog, 13).unwrap();
    let mut held = manifest.clone();
    held.legal_hold = true;
    let mut held_catalog = ChunkCatalog::default();
    held_catalog.apply(&ChunkOutcome::decide(None, held).unwrap()).unwrap();
    let before_unlink = state.to_bytes().unwrap();
    assert!(matches!(state.unlink_object_name(&id, binding, 14, 1000, &held_catalog),
        Err(crate::ObjectError::PreconditionFailed(_))));
    assert_eq!(state.to_bytes().unwrap(), before_unlink);
    assert_eq!(state.resolve_object_name(id.clone()).unwrap(), id);
    state.open_pin(NativeReadPin {
        pin_id: 14,
        bucket: manifest.bucket.clone(),
        key: manifest.key.clone(),
        generation: manifest.generation,
        manifest_digest: hash(&manifest),
        expires_at_ms: 10_000,
    }, &catalog, 1000).unwrap();

    let canonical = state.unlink_object_name(&id, binding, 15, 1001, &catalog).unwrap().unwrap();
    assert_eq!(canonical, id);
    catalog.restore_entry(&canonical, None, catalog.revision() + 1);
    let mut restored = NativeObjectState::from_bytes(&state.to_bytes().unwrap()).unwrap();
    restored.validate_snapshot(&catalog, 15).unwrap();
    assert!(restored.is_retired_object_anchor(&id));
    assert!(restored.resolve_object_name(id.clone()).is_err());
    assert_eq!(restored.pinned_manifest(14, 1001).unwrap().as_ref(), &manifest);
    assert!(restored.eligible_published_retirement(11, &catalog).is_none());
    assert!(restored.eligible_published_retirement(12, &catalog).is_none());
    restored.close_pin(14, 10_000, 16).unwrap();
    assert!(!restored.is_retired_object_anchor(&id));
    assert_eq!(restored.resolve_object_name(id.clone()).unwrap(), id);
    assert_eq!(restored.next_published_retirement(0, false, &catalog).unwrap().0, 11);
    assert_eq!(restored.next_published_retirement(11, false, &catalog).unwrap().0, 12);
    let replacement = start(17, None, 4);
    let extent = chunk(&replacement, 18, 0, 4, 0);
    restored.begin(replacement.clone(), &catalog, 1002).unwrap();
    restored.extend(17, 17, "writer", 1003, extent.clone()).unwrap();
    restored.publish(17, 18, "writer", 1004, 19, publication(&replacement, &[extent]), &mut catalog).unwrap();
    let next_binding = restored.register_object_name(id.clone(), &catalog, 20).unwrap();
    assert_ne!(next_binding.object_identity, binding.object_identity);
    assert!(restored.unlink_object_name(&id, binding, 21, 1005, &catalog).is_err());
    assert!(restored.eligible_published_retirement(11, &catalog).is_some());
    assert!(restored.eligible_published_retirement(18, &catalog).is_none());
}

#[test]
fn native_names_roundtrip_with_native_snapshot_and_keep_their_anchor() {
    let catalog = catalog();
    let canonical = old_manifest().object_id();
    let alias = crate::ObjectId::new(canonical.bucket.clone(), "alternate");
    let mut state = NativeObjectState::default();
    let primary = state.register_object_name(canonical.clone(), &catalog, 10).unwrap();
    let binding = state.link_object_name(&canonical, primary, alias.clone(), 11).unwrap();
    assert!(state.unlink_object_name(&canonical, primary, 12, 1001, &catalog).unwrap().is_none());
    let encoded = state.to_bytes().unwrap();
    assert!(state.image_size_bound() >= encoded.len());
    let reopened = NativeObjectState::from_bytes(&encoded).unwrap();
    reopened.validate_snapshot(&catalog, 12).unwrap();
    assert!(reopened.resolve_object_name(canonical.clone()).is_err());
    assert_eq!(reopened.resolve_registered_name(&alias), Some((binding, &canonical)));
    assert_eq!(reopened.resolve_object_name(alias.clone()).unwrap(), canonical);
    assert!(reopened.validate_snapshot(&ChunkCatalog::default(), 12).is_err());
    assert_eq!(reopened.to_bytes().unwrap(), encoded);
    let mut service = native_service();
    service.chunk_catalog = catalog;
    service.native_objects = reopened;
    service.placement_commit_index = 12;
    assert!(service.export_snapshot().to_bytes().is_err());
    service.cluster_features.raised |= crate::cluster_features::FEATURE_NATIVE_OBJECT_NAMES;
    service.export_snapshot().to_bytes().unwrap();
}

pub(crate) fn many_extent_manifest() -> ChunkManifest {
    let mut m = old_manifest();
    m.extents.clear();
    m.initialized_log.as_mut().unwrap().chunks.clear();
    for i in 0..1024u32 {
        m.extents.push(ChunkExtent {
            group: "data-a".into(),
            volume_id: 0,
            chunk_id: u64::from(i) + 1,
            kind: CHUNK_KIND_LOG,
            object_offset: u64::from(i) * 4,
            length: 4,
            flags: if i == 1023 {
                CHUNK_FLAG_TAIL
            } else {
                CHUNK_FLAG_SEALED
            },
            ..Default::default()
        });
        m.initialized_log
            .as_mut()
            .unwrap()
            .chunks
            .push(InitializedChunk {
                extent_index: i,
                chunk_generation: 1,
                writer_epoch: 1,
                replicas: (0..3u32)
                    .map(|slot| {
                        let mut key = i.to_le_bytes().to_vec();
                        key.extend_from_slice(&slot.to_le_bytes());
                        InitializedReplica {
                            member_id: format!("member-{slot}"),
                            storage_incarnation: Vec::new(),
                            initialization: crate::chunk_integrity::sha256(&key)[..16].to_vec(),
                        }
                    })
                    .collect(),
            });
    }
    m.length = 4096;
    m.validate().unwrap();
    m
}

#[test]
fn many_read_pins_encode_one_large_retained_manifest_per_generation() {
    let m = many_extent_manifest();
    let digest = hash(&m);
    let mut c = ChunkCatalog::default();
    c.apply(&ChunkOutcome::decide(None, m.clone()).unwrap())
        .unwrap();
    let mut state = NativeObjectState::default();
    let mut first_len = 0;
    for pin_id in 5000..5128 {
        state
            .open_pin(
                NativeReadPin {
                    pin_id,
                    bucket: m.bucket.clone(),
                    key: m.key.clone(),
                    generation: 1,
                    manifest_digest: digest.clone(),
                    expires_at_ms: 10000,
                },
                &c,
                1000,
            )
            .unwrap();
        if pin_id == 5000 {
            first_len = state.to_bytes().unwrap().len();
        }
    }
    let bytes = state.to_bytes().unwrap();
    assert!(bytes.len() - first_len < 128 * 128);
    let restored = NativeObjectState::from_bytes(&bytes).unwrap();
    assert_eq!(restored.retained_count(), 1);
    assert_eq!(restored.pin_count(), 128);
    restored.validate_snapshot(&c, 5128).unwrap();
    assert!(std::sync::Arc::ptr_eq(
        &restored.pinned_manifest(5000, 2000).unwrap(),
        &restored.pinned_manifest(5127, 2000).unwrap()
    ));
}

#[test]
fn native_state_images_reject_future_versions_and_unknown_semantics() {
    #[derive(Clone, PartialEq, Eq, prost::Message)]
    struct Candidate {
        #[prost(uint32, tag = "1")]
        version: u32,
        #[prost(uint64, tag = "99")]
        unknown_semantics: u64,
    }
    let encode = |version, unknown_semantics| {
        crate::object_manifest::frame(
            b"MONS",
            &Candidate {
                version,
                unknown_semantics,
            },
            1024,
        )
        .unwrap()
    };
    assert_eq!(
        NativeObjectState::from_bytes(&encode(1, 0)).unwrap(),
        NativeObjectState::default()
    );
    assert!(NativeObjectState::from_bytes(&encode(2, 0)).is_err());
    assert!(NativeObjectState::from_bytes(&encode(1, 1)).is_err());
}
