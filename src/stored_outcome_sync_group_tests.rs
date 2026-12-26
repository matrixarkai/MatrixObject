// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use crate::{ChunkId, PageId, PageState};
use std::sync::Arc;
struct Directory(std::path::PathBuf);
impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "outcome-sync-group-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn path(&self) -> std::path::PathBuf {
        self.0.join("outcomes.data")
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn decision(size: usize, value: u8) -> PageOutcome {
    let data = vec![value; size];
    let state = PageState {
        logical_length: size as u64,
        write_sequence: 1,
        checksum_fnv1a64: crate::fnv1a64(&data),
        data: Arc::new(data),
        ec_parity_fragment: None,
        ec_fragment_digests: None,
        discarded_ranges: Vec::new(),
    };
    PageOutcome::between(
        &PageId {
            chunk_id: ChunkId::new(1, u64::from(value)).unwrap(),
            page_index: 0,
        },
        None,
        &state,
    )
    .unwrap()
}
#[test]
fn stored_record_group_hides_every_frame_until_its_single_sync_finishes() {
    let dir = Directory::new();
    let log = DurableOutcomeLog::open(dir.path(), 1024 * 1024).unwrap();
    let a = decision(4096, 11);
    let b = decision(4096, 12);
    let ma = [DecidedMutation::Page(&a)];
    let mb = [DecidedMutation::Page(&b)];
    let input = [
        StoredOutcomeInput {
            mutations: &ma,
            metadata: Some(b"first-context"),
        },
        StoredOutcomeInput {
            mutations: &mb,
            metadata: Some(b"second-context"),
        },
    ];
    let before = log.length();
    let mut syncs = 0;
    let records = log
        .append_record_group_with_sync(&input, |file| {
            syncs += 1;
            assert!(file.metadata()?.len() > before);
            assert_eq!(log.length(), before);
            assert!(log.next_metadata(before)?.is_none());
            file.sync_data()
        })
        .unwrap();
    assert_eq!(syncs, 1);
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].position.offset, before);
    assert_eq!(
        records[1].position.offset,
        before + records[0].position.length
    );
    assert_eq!(
        log.length(),
        records[1].position.offset + records[1].position.length
    );
    drop(log);
    let reopened = DurableOutcomeLog::open(dir.path(), 1024 * 1024).unwrap();
    for ((record, original), metadata) in records
        .iter()
        .zip([&a, &b])
        .zip([b"first-context".as_slice(), b"second-context".as_slice()])
    {
        assert_eq!(record.batch.version, 3);
        let (outcomes, context) = reopened
            .read_outcomes_with_metadata(&record.position)
            .unwrap();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(
            outcomes[0].to_payload().unwrap(),
            original.to_payload().unwrap()
        );
        assert_eq!(context, metadata);
    }
}
#[test]
fn stored_record_group_capacity_refusal_does_not_write_an_earlier_frame() {
    let dir = Directory::new();
    let log = DurableOutcomeLog::open(dir.path(), 8192).unwrap();
    let a = decision(4096, 11);
    let ma = [DecidedMutation::Page(&a)];
    let input = [
        StoredOutcomeInput {
            mutations: &ma,
            metadata: None,
        },
        StoredOutcomeInput {
            mutations: &ma,
            metadata: None,
        },
    ];
    let before = log.length();
    let error = log.append_record_group(&input).unwrap_err();
    assert!(error.get_ref().is_some_and(|e| e.is::<CapacityExhausted>()));
    assert_eq!(log.length(), before);
    assert_eq!(log.store.file.metadata().unwrap().len(), before);
    log.append_decided_batch(&ma).unwrap();
}
#[test]
fn stored_record_group_invalid_later_frame_leaves_the_log_healthy_and_unmodified() {
    let dir = Directory::new();
    let log = DurableOutcomeLog::open(dir.path(), 1024 * 1024).unwrap();
    let a = decision(4096, 11);
    let mut invalid = decision(4096, 12);
    invalid.version = 77;
    let ma = [DecidedMutation::Page(&a)];
    let mb = [DecidedMutation::Page(&invalid)];
    let before = log.length();
    assert!(log
        .append_record_group(&[
            StoredOutcomeInput {
                mutations: &ma,
                metadata: None
            },
            StoredOutcomeInput {
                mutations: &mb,
                metadata: None
            },
        ])
        .is_err());
    assert_eq!(log.length(), before);
    assert_eq!(log.store.file.metadata().unwrap().len(), before);
    log.append_decided_batch(&ma).unwrap();
}
#[test]
fn stored_record_group_rejects_empty_and_excessive_record_counts_before_writing() {
    let dir = Directory::new();
    let log = DurableOutcomeLog::open(dir.path(), 1024 * 1024).unwrap();
    let a = decision(32, 11);
    let ma = [DecidedMutation::Page(&a)];
    let before = log.length();
    assert!(log.append_record_group(&[]).is_err());
    let many: Vec<_> = (0..MAX_RECORD_GROUP + 1)
        .map(|_| StoredOutcomeInput {
            mutations: &ma,
            metadata: None,
        })
        .collect();
    assert!(log.append_record_group(&many).is_err());
    assert_eq!(log.length(), before);
    assert_eq!(log.store.file.metadata().unwrap().len(), before);
    log.append_decided_batch(&ma).unwrap();
}
#[test]
fn stored_record_group_bounds_aggregate_bytes_before_any_frame_is_written() {
    let dir = Directory::new();
    let log = DurableOutcomeLog::open(dir.path(), 32 * 1024 * 1024).unwrap();
    let a = decision(MAX_BATCH_BYTES / 2, 11);
    let ma = [DecidedMutation::Page(&a)];
    let before = log.length();
    let error = log
        .append_record_group(&[
            StoredOutcomeInput {
                mutations: &ma,
                metadata: None,
            },
            StoredOutcomeInput {
                mutations: &ma,
                metadata: None,
            },
        ])
        .unwrap_err();
    assert!(error.to_string().contains("byte bound"));
    assert_eq!(log.length(), before);
    assert_eq!(log.store.file.metadata().unwrap().len(), before);
    log.append_decided_batch(&ma).unwrap();
}
#[test]
fn stored_record_group_failed_sync_keeps_the_tail_unpublished_and_fences_the_handle() {
    let dir = Directory::new();
    let log = DurableOutcomeLog::open(dir.path(), 1024 * 1024).unwrap();
    let a = decision(4096, 11);
    let ma = [DecidedMutation::Page(&a)];
    let before = log.length();
    let mut syncs = 0;
    assert!(log
        .append_record_group_with_sync(
            &[
                StoredOutcomeInput {
                    mutations: &ma,
                    metadata: None
                },
                StoredOutcomeInput {
                    mutations: &ma,
                    metadata: None
                },
            ],
            |_| {
                syncs += 1;
                Err(io::Error::other("injected group sync failure"))
            }
        )
        .is_err());
    assert_eq!(syncs, 1);
    assert_eq!(log.length(), before);
    assert!(log.healthy().is_err());
    assert!(log.next_metadata(before).is_err());
    assert!(log.append_decided_batch(&ma).is_err());
    drop(log);
    // No acknowledgement was returned. Reopening may recover the complete
    // unacknowledged frames; every recovered decision must retain its identity.
    let reopened = DurableOutcomeLog::open(dir.path(), 1024 * 1024).unwrap();
    let mut offset = before;
    let mut count = 0;
    while let Some(record) = reopened.next_metadata(offset).unwrap() {
        let values = reopened.read_outcomes(&record.position).unwrap();
        assert_eq!(values[0].to_payload().unwrap(), a.to_payload().unwrap());
        offset += record.position.length;
        count += 1;
    }
    assert_eq!(count, 2);
}
