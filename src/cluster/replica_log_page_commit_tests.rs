// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use crate::log_page_outcome::{LogPageAppendIdentity, LogPageState};
use crate::{ChunkId, PageId, PageState};
struct Directory(std::path::PathBuf);
impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "log-page-commit-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn page(index: u64) -> PageId {
    PageId {
        chunk_id: ChunkId::new(1, 2).unwrap(),
        page_index: index,
    }
}
fn init() -> LogPageOutcome {
    LogPageOutcome {
        version: 1,
        volume_id: 1,
        chunk_id: 2,
        kind: LOG_PAGE_INITIALIZE,
        before: None,
        after: Some(LogPageState {
            generation: 1,
            writer_epoch: 7,
            initialization: vec![8; 16],
            storage_incarnation: vec![9; 16],
            length: 0,
            published_length: 0,
            limit: 64 * 1024 * 1024,
            page_bytes: 4096,
            crc32c: 0,
            sealed: false,
            seal_sha256: vec![],
        }),
        append: None,
    }
}
fn state(data: Vec<u8>, sequence: u64) -> PageState {
    PageState {
        logical_length: data.len() as u64,
        write_sequence: sequence,
        checksum_fnv1a64: crate::fnv1a64(&data),
        data: Arc::new(data),
        ec_parity_fragment: None,
        ec_fragment_digests: None,
        discarded_ranges: vec![],
    }
}
fn journal(directory: &Directory, service: &mut MatrixReplicaService) -> SegmentedReplicaJournal {
    service.set_keep_ec_sidecar(false);
    SegmentedReplicaJournal::open_with_page_backing(
        &directory.0.join("outcomes"),
        service,
        256,
        32 * 1024 * 1024,
        16,
    )
    .unwrap()
}
fn commit(
    journal: &mut SegmentedReplicaJournal,
    service: &MatrixReplicaService,
    pages: Vec<PageOutcome>,
    outcome: LogPageOutcome,
) -> io::Result<()> {
    let context = journal.capture_context(service);
    journal.commit_log_pages(pages, outcome, context)
}
#[test]
fn log_page_journal_full_chunk_fence_is_atomic_and_preserves_captured_read() {
    let directory = Directory::new();
    let mut service = MatrixReplicaService::new();
    let mut journal = journal(&directory, &mut service);
    commit(&mut journal, &service, vec![], init()).unwrap();
    let bytes = vec![23; 64 * 4096];
    let mut after = init().after.unwrap();
    after.length = bytes.len() as u64;
    after.crc32c = crate::log_chunk::crc32c(&bytes);
    let append = LogPageOutcome {
        version: 1,
        volume_id: 1,
        chunk_id: 2,
        kind: LOG_PAGE_APPEND,
        before: init().after,
        after: Some(after.clone()),
        append: Some(LogPageAppendIdentity {
            attempt: vec![17; 16],
            offset: 0,
            length: bytes.len() as u32,
            crc32c: after.crc32c,
        }),
    };
    let full = state(vec![23; 4096], 1);
    let pages = (0..64)
        .map(|i| PageOutcome::between(&page(i), None, &full).unwrap())
        .collect();
    let syncs = journal.sync_count();
    commit(&mut journal, &service, pages, append).unwrap();
    assert_eq!(journal.sync_count(), syncs + 1);
    let stored = journal
        .log
        .read_outcomes_with_metadata(journal.cut.as_ref().unwrap())
        .unwrap();
    assert_eq!(stored.0.len(), 65);
    let retained = journal
        .backing
        .as_ref()
        .unwrap()
        .capture_range(&page(50), 0, 4096)
        .unwrap()
        .unwrap();
    let mut final_state = init().after.unwrap();
    final_state.writer_epoch = 8;
    let fence = LogPageOutcome {
        version: 1,
        volume_id: 1,
        chunk_id: 2,
        kind: LOG_PAGE_FENCE,
        before: Some(after),
        after: Some(final_state),
        append: None,
    };
    let before = journal.log.logical_length().unwrap();
    assert!(commit(&mut journal, &service, vec![], fence.clone()).is_err());
    assert_eq!(journal.log.logical_length().unwrap(), before);
    journal.check_health().unwrap();
    let empty = state(vec![], 2);
    let pages = (0..64)
        .map(|i| PageOutcome::between(&page(i), Some(&full), &empty).unwrap())
        .collect();
    let syncs = journal.sync_count();
    commit(&mut journal, &service, pages, fence).unwrap();
    assert_eq!(journal.sync_count(), syncs + 1);
    assert_eq!(
        journal
            .log
            .read_outcomes_with_metadata(journal.cut.as_ref().unwrap())
            .unwrap()
            .0
            .len(),
        65
    );
    assert_eq!(retained.read().unwrap(), vec![23; 4096]);
    drop(retained);
    drop(journal);
    let mut recovered = MatrixReplicaService::new();
    let reopened = journal_open(&directory, &mut recovered);
    let entry = reopened.log_page_entry(&page(0).chunk_id).unwrap();
    assert_eq!(entry.state.length, 0);
    assert_eq!(entry.state.writer_epoch, 8);
    assert!(entry.receipts.is_empty());
    assert_eq!(
        reopened
            .backing
            .as_ref()
            .unwrap()
            .metadata(&page(63))
            .unwrap()
            .unwrap()
            .data_length,
        0
    );
}
fn journal_open(
    directory: &Directory,
    service: &mut MatrixReplicaService,
) -> SegmentedReplicaJournal {
    journal(directory, service)
}
#[test]
fn log_page_journal_rejects_populated_empty_namespace_without_claiming_it() {
    let directory = Directory::new();
    let mut service = MatrixReplicaService::new();
    let mut journal = journal(&directory, &mut service);
    let outcome = PageOutcome::between(&page(0), None, &state(vec![], 1)).unwrap();
    let context = journal.capture_context(&service);
    journal.append_owned(outcome, context, true).unwrap();
    let before = journal.log.logical_length().unwrap();
    assert!(commit(&mut journal, &service, vec![], init()).is_err());
    assert_eq!(journal.log.logical_length().unwrap(), before);
    assert!(journal.log_page_entry(&page(0).chunk_id).is_none());
    journal.check_health().unwrap();
}
#[test]
fn log_page_journal_rejects_wrong_page_identity_without_durable_transition() {
    let directory = Directory::new();
    let mut service = MatrixReplicaService::new();
    let mut journal = journal(&directory, &mut service);
    commit(&mut journal, &service, vec![], init()).unwrap();
    let mut after = init().after.unwrap();
    after.length = 4;
    after.published_length = 4;
    after.crc32c = crate::log_chunk::crc32c(b"data");
    let append = LogPageOutcome {
        version: 1,
        volume_id: 1,
        chunk_id: 2,
        kind: LOG_PAGE_APPEND,
        before: init().after,
        after: Some(after.clone()),
        append: Some(LogPageAppendIdentity {
            attempt: vec![17; 16],
            offset: 0,
            length: 4,
            crc32c: after.crc32c,
        }),
    };
    let wrong = PageOutcome::between(
        &PageId {
            chunk_id: ChunkId::new(1, 3).unwrap(),
            page_index: 0,
        },
        None,
        &state(b"data".to_vec(), 1),
    )
    .unwrap();
    let before = journal.log.logical_length().unwrap();
    assert!(commit(&mut journal, &service, vec![wrong], append).is_err());
    assert_eq!(journal.log.logical_length().unwrap(), before);
    assert_eq!(
        journal
            .log_page_entry(&page(0).chunk_id)
            .unwrap()
            .state
            .length,
        0
    );
    journal.check_health().unwrap();
}

fn queue_append(
    journal: &mut SegmentedReplicaJournal,
    service: &mut MatrixReplicaService,
    before: LogPageState,
    bytes: &[u8],
    tag: u8,
) -> LogPageState {
    let mut after = before.clone();
    after.length += bytes.len() as u64;
    after.published_length = after.length;
    after.crc32c = crate::log_chunk::crc32c_update(before.crc32c, bytes);
    let page_bytes = u64::from(before.page_bytes);
    let mut pages = Vec::new();
    let mut offset = before.length;
    while offset < after.length {
        let id = page(offset / page_bytes);
        let old = service.read_chunk_state(&id).ok();
        let take = (after.length - offset).min(page_bytes - offset % page_bytes) as usize;
        let from = (offset - before.length) as usize;
        service
            .write_chunk(id.clone(), offset % page_bytes, &bytes[from..from + take])
            .unwrap();
        let current = service.read_chunk_state(&id).unwrap();
        let mut outcome = PageOutcome::between(&id, old.as_ref(), &current).unwrap();
        outcome.patches = vec![crate::outcome::BytePatch {
            offset: offset % page_bytes,
            data: bytes[from..from + take].to_vec(),
        }];
        pages.push(outcome);
        offset += take as u64;
    }
    let outcome = LogPageOutcome {
        version: 1,
        volume_id: 1,
        chunk_id: 2,
        kind: LOG_PAGE_APPEND,
        before: Some(before.clone()),
        after: Some(after.clone()),
        append: Some(LogPageAppendIdentity {
            attempt: vec![tag; 16],
            offset: before.length,
            length: bytes.len() as u32,
            crc32c: crate::log_chunk::crc32c(bytes),
        }),
    };
    let context = journal.capture_context(service);
    journal.queue_log_pages(pages, outcome, context).unwrap();
    after
}
#[test]
fn queued_page_log_frames_share_sync_without_publishing_backing_or_authority_early() {
    let directory = Directory::new();
    let mut service = MatrixReplicaService::new();
    let mut journal = journal(&directory, &mut service);
    let initial = init();
    let initial_state = initial.after.clone().unwrap();
    commit(&mut journal, &service, vec![], initial).unwrap();
    let syncs = journal.sync_count();
    let bytes = journal.log.logical_length().unwrap();
    let first = queue_append(&mut journal, &mut service, initial_state, &[11; 4096], 17);
    let final_state = queue_append(&mut journal, &mut service, first, &[0; 4096], 18);
    assert!(journal.has_pending_log_pages());
    assert_eq!(journal.sync_count(), syncs);
    assert_eq!(journal.log.logical_length().unwrap(), bytes);
    assert_eq!(
        journal
            .log_authority
            .chunks
            .get(&page(0).chunk_id)
            .unwrap()
            .state
            .length,
        0
    );
    assert_eq!(
        journal.log_page_entry(&page(0).chunk_id).unwrap().state,
        final_state
    );
    assert!(journal
        .backing
        .as_ref()
        .unwrap()
        .metadata(&page(0))
        .unwrap()
        .is_none());
    assert!(journal
        .backing
        .as_ref()
        .unwrap()
        .metadata(&page(1))
        .unwrap()
        .is_none());
    assert_eq!(journal.status().unwrap().pending_records, 4);
    journal.sync_deferred().unwrap();
    assert_eq!(journal.sync_count(), syncs + 1);
    assert!(!journal.has_pending_log_pages());
    assert_eq!(
        journal
            .log_authority
            .chunks
            .get(&page(0).chunk_id)
            .unwrap()
            .state,
        final_state
    );
    drop(journal);
    let mut restored = MatrixReplicaService::new();
    let reopened = self::journal(&directory, &mut restored);
    assert_eq!(
        reopened.log_page_entry(&page(0).chunk_id).unwrap().state,
        final_state
    );
    for (index, data) in [(0, vec![11; 4096]), (1, vec![0; 4096])] {
        let value = reopened
            .backing
            .as_ref()
            .unwrap()
            .capture_page(&page(index))
            .unwrap()
            .unwrap()
            .materialize()
            .unwrap();
        assert_eq!(*value.data, data);
    }
}
#[test]
fn queued_page_log_predecessor_refusal_does_not_drain_an_earlier_valid_frame() {
    let directory = Directory::new();
    let mut service = MatrixReplicaService::new();
    let mut journal = journal(&directory, &mut service);
    let initial = init();
    let initial_state = initial.after.clone().unwrap();
    commit(&mut journal, &service, vec![], initial).unwrap();
    let syncs = journal.sync_count();
    let first = queue_append(&mut journal, &mut service, initial_state, &[11; 4096], 17);
    let old = service.read_chunk_state(&page(0)).unwrap();
    let mut bad = PageOutcome::between(&page(0), Some(&old), &old).unwrap();
    bad.before_checksum = "wrong".into();
    let mut after = first.clone();
    after.length += 1;
    after.published_length = after.length;
    after.crc32c = crate::log_chunk::crc32c_update(first.crc32c, &[23]);
    let outcome = LogPageOutcome {
        version: 1,
        volume_id: 1,
        chunk_id: 2,
        kind: LOG_PAGE_APPEND,
        before: Some(first.clone()),
        after: Some(after),
        append: Some(LogPageAppendIdentity {
            attempt: vec![18; 16],
            offset: first.length,
            length: 1,
            crc32c: crate::log_chunk::crc32c(&[23]),
        }),
    };
    let context = journal.capture_context(&service);
    assert!(journal
        .queue_log_pages(vec![bad], outcome, context)
        .is_err());
    assert_eq!(journal.sync_count(), syncs);
    assert_eq!(journal.log_pending.len(), 1);
    assert_eq!(
        journal.log_page_entry(&page(0).chunk_id).unwrap().state,
        first
    );
    journal.sync_deferred().unwrap();
    assert_eq!(journal.sync_count(), syncs + 1);
}
#[test]
fn queued_page_log_frame_limit_drains_a_complete_prefix_before_the_next_frame() {
    let directory = Directory::new();
    let mut service = MatrixReplicaService::new();
    let mut journal = journal(&directory, &mut service);
    let initial = init();
    let mut state = initial.after.clone().unwrap();
    commit(&mut journal, &service, vec![], initial).unwrap();
    let syncs = journal.sync_count();
    for index in 0..65 {
        state = queue_append(&mut journal, &mut service, state, &[11; 32], index + 1);
    }
    assert_eq!(journal.sync_count(), syncs + 1);
    assert_eq!(journal.log_pending.len(), 1);
    assert_eq!(
        journal
            .log_authority
            .chunks
            .get(&page(0).chunk_id)
            .unwrap()
            .state
            .length,
        64 * 32
    );
    assert_eq!(
        journal.log_page_entry(&page(0).chunk_id).unwrap().state,
        state
    );
    journal.sync_deferred().unwrap();
    assert_eq!(journal.sync_count(), syncs + 2);
}
#[test]
fn queued_page_log_byte_limit_synchronizes_only_complete_independent_frames() {
    let directory = Directory::new();
    let mut service = MatrixReplicaService::new();
    let mut journal = journal(&directory, &mut service);
    let mut initial = init();
    initial.after.as_mut().unwrap().page_bytes = 1024 * 1024;
    let mut state = initial.after.clone().unwrap();
    commit(&mut journal, &service, vec![], initial).unwrap();
    let syncs = journal.sync_count();
    let data = vec![11; 1024 * 1024];
    for index in 0..9 {
        state = queue_append(&mut journal, &mut service, state, &data, index + 1);
    }
    assert_eq!(journal.sync_count(), syncs + 1);
    assert_eq!(journal.log_pending.len(), 2);
    assert!(journal.log_pending_bytes <= MAX_BATCH_BYTES);
    journal.sync_deferred().unwrap();
    assert_eq!(journal.sync_count(), syncs + 2);
    assert_eq!(
        journal.log_page_entry(&page(0).chunk_id).unwrap().state,
        state
    );
}

#[test]
fn queued_page_log_lifecycle_transitions_remain_synchronous_barriers() {
    let directory = Directory::new();
    let mut service = MatrixReplicaService::new();
    let mut journal = journal(&directory, &mut service);
    let syncs = journal.sync_count();
    let initial = init();
    let state = initial.after.clone().unwrap();
    let context = journal.capture_context(&service);
    journal.queue_log_pages(vec![], initial, context).unwrap();
    assert_eq!(journal.sync_count(), syncs + 1);
    assert!(!journal.has_pending_log_pages());
    let before = queue_append(&mut journal, &mut service, state, &[11; 4096], 17);
    let mut after = before.clone();
    after.writer_epoch += 1;
    let fence = LogPageOutcome {
        version: 1,
        volume_id: 1,
        chunk_id: 2,
        kind: LOG_PAGE_FENCE,
        before: Some(before),
        after: Some(after.clone()),
        append: None,
    };
    let context = journal.capture_context(&service);
    journal.queue_log_pages(vec![], fence, context).unwrap();
    assert_eq!(journal.sync_count(), syncs + 3);
    assert!(!journal.has_pending_log_pages());
    assert_eq!(
        journal.log_page_entry(&page(0).chunk_id).unwrap().state,
        after
    );
}
