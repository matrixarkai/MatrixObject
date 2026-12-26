// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use crate::{ChunkId, PageId, PageState};
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "segmented-record-group-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn path(&self) -> PathBuf {
        self.0.join("outcomes")
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn page(size: usize, tag: u8) -> PageOutcome {
    let data = vec![tag; size];
    PageOutcome::between(
        &PageId {
            chunk_id: ChunkId::new(1, u64::from(tag)).unwrap(),
            page_index: 0,
        },
        None,
        &PageState {
            logical_length: size as u64,
            write_sequence: 1,
            checksum_fnv1a64: crate::fnv1a64(&data),
            data: Arc::new(data),
            ec_parity_fragment: None,
            ec_fragment_digests: None,
            discarded_ranges: Vec::new(),
        },
    )
    .unwrap()
}
#[test]
fn segmented_record_group_preserves_independent_frames_and_statistics_after_reopen() {
    let dir = Directory::new();
    let log = SegmentedOutcomeLog::open(dir.path(), MIN_SEGMENT_BYTES).unwrap();
    let a = page(4096, 11);
    let b = page(4096, 12);
    let ma = [DecidedMutation::Page(&a)];
    let mb = [DecidedMutation::Page(&b)];
    let mut syncs = 0;
    let before = log.logical_length().unwrap();
    let records = log
        .append_record_group_with(
            &[
                StoredOutcomeInput {
                    mutations: &ma,
                    metadata: None,
                },
                StoredOutcomeInput {
                    mutations: &mb,
                    metadata: None,
                },
            ],
            |file| {
                syncs += 1;
                file.sync_data()
            },
            publish_rollover,
        )
        .unwrap();
    assert_eq!(syncs, 1);
    assert_eq!(records.len(), 2);
    let statistics = log.write_statistics().unwrap();
    assert_eq!(statistics.foreground_batches, 2);
    assert_eq!(statistics.foreground_decisions, 2);
    assert_eq!(
        statistics.foreground_record_bytes,
        records.iter().map(|r| r.position.length).sum::<u64>()
    );
    assert_eq!(
        log.logical_length().unwrap(),
        before + statistics.foreground_record_bytes
    );
    drop(log);
    let reopened = SegmentedOutcomeLog::open(dir.path(), MIN_SEGMENT_BYTES).unwrap();
    for (record, original) in records.iter().zip([&a, &b]) {
        let values = reopened.read_outcomes(&record.position).unwrap();
        assert_eq!(values.len(), 1);
        assert_eq!(
            values[0].to_payload().unwrap(),
            original.to_payload().unwrap()
        );
    }
}
#[test]
fn segmented_record_group_rolls_before_writing_any_frame_and_reopens_exactly() {
    let dir = Directory::new();
    let log = SegmentedOutcomeLog::open(dir.path(), MIN_SEGMENT_BYTES).unwrap();
    for tag in 1..=5 {
        log.append_page(&page(4 * 1024 * 1024, tag)).unwrap();
    }
    assert_eq!(log.segment_count().unwrap(), 1);
    let old = log.writer.lock().unwrap().active.store_id().to_vec();
    let outcomes: Vec<_> = (11..=14).map(|tag| page(1536 * 1024, tag)).collect();
    let mutations: Vec<_> = outcomes
        .iter()
        .map(|value| [DecidedMutation::Page(value)])
        .collect();
    let input: Vec<_> = mutations
        .iter()
        .map(|mutations| StoredOutcomeInput {
            mutations,
            metadata: None,
        })
        .collect();
    let mut syncs = 0;
    let records = log
        .append_record_group_with(
            &input,
            |file| {
                syncs += 1;
                file.sync_data()
            },
            publish_rollover,
        )
        .unwrap();
    assert_eq!(syncs, 1);
    assert_eq!(log.segment_count().unwrap(), 2);
    assert_ne!(records[0].position.store_id, old);
    assert_eq!(records[0].position.offset, SECTOR_BYTES as u64);
    assert!(records
        .iter()
        .all(|record| record.position.store_id == records[0].position.store_id));
    assert_eq!(log.write_statistics().unwrap().foreground_batches, 9);
    drop(log);
    let reopened = SegmentedOutcomeLog::open(dir.path(), MIN_SEGMENT_BYTES).unwrap();
    for (record, original) in records.iter().zip(&outcomes) {
        let values = reopened.read_outcomes(&record.position).unwrap();
        assert_eq!(
            values[0].to_payload().unwrap(),
            original.to_payload().unwrap()
        );
    }
}
#[test]
fn segmented_record_group_rollover_publication_failure_prevents_sync_and_fences_writer() {
    let dir = Directory::new();
    let log = SegmentedOutcomeLog::open(dir.path(), MIN_SEGMENT_BYTES).unwrap();
    for tag in 1..=5 {
        log.append_page(&page(4 * 1024 * 1024, tag)).unwrap();
    }
    let outcomes: Vec<_> = (11..=14).map(|tag| page(1536 * 1024, tag)).collect();
    let mutations: Vec<_> = outcomes
        .iter()
        .map(|value| [DecidedMutation::Page(value)])
        .collect();
    let input: Vec<_> = mutations
        .iter()
        .map(|mutations| StoredOutcomeInput {
            mutations,
            metadata: None,
        })
        .collect();
    let mut syncs = 0;
    let mut publications = 0;
    assert!(log
        .append_record_group_with(
            &input,
            |file| {
                syncs += 1;
                file.sync_data()
            },
            |_, _| {
                publications += 1;
                Err(io::Error::other("injected group manifest failure"))
            }
        )
        .is_err());
    assert_eq!(publications, 1);
    assert_eq!(syncs, 0);
    assert!(log.logical_length().is_err());
    assert!(log.append_page(&page(32, 33)).is_err());
}
