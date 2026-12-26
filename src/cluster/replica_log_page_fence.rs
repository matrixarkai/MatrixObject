// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Writer fencing with bounded prefix reads and metadata-only discarded pages.
use super::*;
use crate::cluster::{log_op::LogOpRequest, log_page_catalog::LogPageEntry};
use crate::log_page_outcome::{LogPageOutcome, LOG_PAGE_FENCE};
use crate::outcome::PageOutcome;
use crate::{PageId, PageState};
fn corrupt(error: impl ToString) -> ObjectError {
    ObjectError::Corruption(error.to_string())
}
impl NodeReplica {
    pub(super) fn fence_page_log(
        &mut self,
        request: &LogOpRequest,
        entry: &LogPageEntry,
    ) -> Result<(), ObjectError> {
        let before = &entry.state;
        if request.epoch < before.writer_epoch {
            return Err(super::super::log_chunk_store::to_object_error(
                crate::log_chunk::LogError::Fenced {
                    current: before.writer_epoch,
                },
            ));
        }
        if before.sealed {
            return Err(super::super::log_chunk_store::to_object_error(
                crate::log_chunk::LogError::Sealed,
            ));
        }
        let chunk = crate::ChunkId::new(request.volume, request.chunk)?;
        let page_bytes = u64::from(before.page_bytes);
        let length = before.published_length;
        let first = length / page_bytes;
        let end = before.length.div_ceil(page_bytes);
        let affected = if before.length == length {
            0
        } else {
            end - first
        };
        if affected + 1 > crate::durable_payload::outcome_log::MAX_LOG_BATCH_DECISIONS as u64 {
            return Err(ObjectError::PreconditionFailed(
                "log fence spans too many pages".into(),
            ));
        }
        let used = self
            .used_bytes
            .get()
            .checked_sub(before.length - length)
            .ok_or_else(|| corrupt("page log fence byte accounting underflow"))?;
        if length != 0 {
            let receipt = entry
                .receipts
                .range(..length)
                .next_back()
                .map(|(_, receipt)| receipt)
                .ok_or_else(|| corrupt("page log fence lost the published receipt"))?;
            let append = receipt
                .append
                .as_ref()
                .ok_or_else(|| corrupt("page log fence receipt omits identity"))?;
            if append.offset + u64::from(append.length) != length
                || receipt.published_length != length
            {
                return Err(corrupt("page log fence cuts through a publication"));
            }
        }
        // Reject stale owners before draining pending work. A valid fence is a
        // durability barrier even when its epoch and published length are unchanged.
        // A checkpoint of this cut would copy data which the fence is about
        // to discard. The worker schedules maintenance after the transition.
        sync_deferred_journal(self)?;
        if request.epoch == before.writer_epoch && before.length == length {
            return self.trim_residency();
        }
        let mut after = before.clone();
        after.writer_epoch = request.epoch;
        after.length = length;
        if before.length != length {
            let mut crc = 0;
            for plan in self.page_log_read_plans(&chunk, entry, 0, length as usize)? {
                crc = crate::log_chunk::crc32c_update_stored(crc, &plan.read().map_err(corrupt)?);
            }
            after.crc32c = crc;
        }
        let mut prepared = Vec::with_capacity(affected as usize);
        let backing = &self.resident.as_ref().unwrap().backing;
        for index in first..first + affected {
            let id = PageId {
                chunk_id: chunk.clone(),
                page_index: index,
            };
            let metadata = backing
                .metadata(&id)
                .map_err(corrupt)?
                .ok_or_else(|| corrupt("page log fence lost a suffix page"))?;
            let start = index * page_bytes;
            let previous = before.length.saturating_sub(start).min(page_bytes);
            if metadata.data_length != previous
                || metadata.logical_length != previous
                || !metadata.discarded_ranges.is_empty()
            {
                return Err(corrupt("page log fence page differs from chunk state"));
            }
            let keep = length.saturating_sub(start).min(page_bytes);
            // Entire discarded pages need only their durable metadata. Only the
            // one partial boundary page owns retained payload during preparation.
            let data = if keep == 0 {
                Vec::new()
            } else {
                backing
                    .capture_range(&id, 0, keep)
                    .map_err(corrupt)?
                    .ok_or_else(|| corrupt("page log fence lost the retained page prefix"))?
                    .read()
                    .map_err(corrupt)?
            };
            let state = PageState {
                logical_length: keep,
                write_sequence: metadata.write_sequence.saturating_add(1),
                checksum_fnv1a64: crate::fnv1a64(&data),
                data: Arc::new(data),
                ec_parity_fragment: None,
                ec_fragment_digests: None,
                discarded_ranges: vec![],
            };
            let page = PageOutcome {
                version: 1,
                volume_id: request.volume,
                chunk_id: request.chunk,
                page_index: index,
                before_checksum: metadata.state_checksum,
                logical_length: keep,
                write_sequence: state.write_sequence,
                data_checksum: state.checksum_fnv1a64,
                patches: vec![],
                discarded_ranges: vec![],
                after_checksum: crate::chunk_local_state_checksum(&state),
                data_length: keep,
                physical_deltas: vec![0; 4],
            };
            prepared.push((id, page, state));
        }
        let outcome = LogPageOutcome {
            version: 1,
            volume_id: request.volume,
            chunk_id: request.chunk,
            kind: LOG_PAGE_FENCE,
            before: Some(before.clone()),
            after: Some(after),
            append: None,
        };
        outcome.validate()?;
        let result = (|| -> Result<(), ObjectError> {
            let mut pages = Vec::with_capacity(prepared.len());
            for (id, page, state) in prepared {
                self.service.install_chunk_state(id.clone(), state)?;
                self.service.mark_metadata_mutation();
                // These identities already exist in durable backing, including
                // those which were cold before their payload was discarded.
                self.track_resident_mutation(&id, true)?;
                if self.service.resident_page_stamp(&id).as_deref()
                    != Some(page.after_checksum.as_str())
                {
                    return Err(corrupt(
                        "page log fence resulting state differs from decision",
                    ));
                }
                pages.push(page);
            }
            self.used_bytes.set(used);
            let journal = self.journal.as_mut().unwrap();
            let context = journal.capture_context(&self.service);
            journal
                .commit_log_pages(pages, outcome, context)
                .map_err(corrupt)?;
            self.trim_residency()?;
            Ok(())
        })();
        if result.is_err() {
            self.health.fail();
        }
        result
    }
}
