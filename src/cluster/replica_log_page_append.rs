// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Record-sized page preparation and atomic durable append, with no chunk-prefix copy.
use super::*;
use crate::cluster::{log_op::LogOpRequest, log_page_catalog::LogPageEntry};
use crate::log_page_outcome::{LogPageAppendIdentity, LogPageOutcome, LOG_PAGE_APPEND};
use crate::{
    outcome::{BytePatch, PageOutcome},
    PageId, PageState,
};
fn corrupt(error: impl ToString) -> ObjectError {
    ObjectError::Corruption(error.to_string())
}
fn refused(message: &str) -> ObjectError {
    ObjectError::PreconditionFailed(message.into())
}
impl NodeReplica {
    pub(super) fn append_page_log(
        &mut self,
        request: &LogOpRequest,
        entry: &LogPageEntry,
        sync_journal: bool,
    ) -> Result<(), ObjectError> {
        let state = &entry.state;
        if request.epoch < state.writer_epoch {
            return Err(super::super::log_chunk_store::to_object_error(
                crate::log_chunk::LogError::Fenced {
                    current: state.writer_epoch,
                },
            ));
        }
        if request.epoch != state.writer_epoch {
            return Err(refused(
                "publication mutation requires the current fenced epoch",
            ));
        }
        if state.sealed {
            return Err(refused(super::super::log_chunk_store::SEALED_MESSAGE));
        }
        let chunk = crate::ChunkId::new(request.volume, request.chunk)?;
        let end = request
            .offset
            .checked_add(request.data.len() as u64)
            .filter(|end| *end <= state.limit)
            .ok_or_else(|| ObjectError::InvalidArgument("log chunk bound: chunk full".into()))?;
        let identity = LogPageAppendIdentity {
            offset: request.offset,
            length: request.data.len() as u32,
            attempt: request.attempt_tag().unwrap().to_vec(),
            crc32c: crate::log_chunk::crc32c_update_stored(0, &request.data),
        };
        if request.offset < state.length {
            let same = entry.receipts.get(&request.offset).is_some_and(|receipt| {
                receipt.append.as_ref() == Some(&identity)
                    && receipt.published_length == request.published_length
            });
            if !same || end > state.length {
                return Err(refused(
                    "log chunk append identity differs from durable receipt",
                ));
            }
            // Projected receipts must become durable before the existing byte
            // identity check consults immutable backing plans.
            if self
                .journal
                .as_ref()
                .is_some_and(|journal| journal.has_pending_log_pages())
            {
                finish_deferred_journal(self)?;
            }
            let mut read_at = 0usize;
            // Every plan still validates its backing bytes, including after a mismatch.
            let mut same_bytes = true;
            for plan in
                self.page_log_read_plans(&chunk, entry, request.offset, request.data.len())?
            {
                let bytes = plan.read().map_err(corrupt)?;
                let end = read_at
                    .checked_add(bytes.len())
                    .ok_or_else(|| corrupt("page log retry read length overflow"))?;
                same_bytes &= request.data.get(read_at..end) == Some(bytes.as_slice());
                read_at = end;
            }
            if !same_bytes || read_at != request.data.len() {
                return Err(refused("log chunk bytes differ from durable receipt"));
            }
            return Ok(());
        }
        if request.offset != state.length {
            return Err(refused("page log reordered fragments are not enabled"));
        }
        if ![state.published_length, end].contains(&request.published_length) {
            return Err(refused(
                "log publication boundary differs from complete prefix",
            ));
        }
        let new_used = self
            .used_bytes
            .get()
            .checked_add(request.data.len() as u64)
            .filter(|used| *used <= self.service.capacity_bytes())
            .ok_or_else(|| self.service.reject_global_capacity_write())?;
        let page_bytes = u64::from(state.page_bytes);
        let first = request.offset / page_bytes;
        let last = (end - 1) / page_bytes;
        if last - first + 1 >= crate::durable_payload::outcome_log::MAX_LOG_BATCH_DECISIONS as u64 {
            return Err(ObjectError::InvalidArgument(
                "log record spans too many pages".into(),
            ));
        }
        let mut pages = Vec::with_capacity((last - first + 1) as usize);
        let mut prepared = Vec::with_capacity((last - first + 1) as usize);
        let mut at = request.offset;
        // The ready worker group bounds records and partial-page working data.
        // Its durable completion trims residency after pending pages are backed.
        for index in first..=last {
            let id = PageId {
                chunk_id: chunk.clone(),
                page_index: index,
            };
            if self.service.page_write_sequence(&id).is_none() {
                let plan = self
                    .resident
                    .as_ref()
                    .unwrap()
                    .backing
                    .capture_page(&id)
                    .map_err(corrupt)?;
                if let Some(plan) = plan {
                    self.service
                        .admit_resident_page(id.clone(), plan.materialize().map_err(corrupt)?)?;
                    self.resident.as_mut().unwrap().touch(&self.service, &id)?;
                }
            }
        }
        let mut new_pages = 0usize;
        for index in first..=last {
            let id = PageId {
                chunk_id: chunk.clone(),
                page_index: index,
            };
            let local = at % page_bytes;
            let take = (end - at).min(page_bytes - local) as usize;
            let from = (at - request.offset) as usize;
            let suffix = &request.data[from..from + take];
            let existed = self.service.page_write_sequence(&id).is_some();
            if !existed {
                new_pages += 1;
            }
            let mut outcome = if let Some(outcome) = self
                .service
                .prepare_log_journal_append(&id, local, suffix)?
            {
                outcome
            } else {
                let before = match self.service.read_chunk_state(&id) {
                    Ok(state) => Some(state),
                    Err(ObjectError::NotFound(_)) => None,
                    Err(error) => return Err(error),
                };
                if local != 0 || before.as_ref().is_some_and(|state| !state.data.is_empty()) {
                    return Err(corrupt(
                        "page log append predecessor is not an exact suffix",
                    ));
                }
                let data = suffix.to_vec();
                let after = PageState {
                    logical_length: data.len() as u64,
                    write_sequence: before
                        .as_ref()
                        .map_or(1, |state| state.write_sequence.saturating_add(1)),
                    checksum_fnv1a64: crate::fnv1a64(&data),
                    data: Arc::new(data),
                    ec_parity_fragment: None,
                    ec_fragment_digests: None,
                    discarded_ranges: vec![],
                };
                PageOutcome::between(&id, before.as_ref(), &after)?
            };
            // Log identity covers zero bytes too; ordinary sparse page encoding
            // remains available to non-log callers.
            if !matches!(outcome.patches.as_slice(), [patch]
                if patch.offset == local && patch.data == suffix)
            {
                outcome.patches = vec![BytePatch {
                    offset: local,
                    data: suffix.to_vec(),
                }];
            }
            prepared.push((
                id,
                local,
                from,
                take,
                existed,
                outcome.after_checksum.clone(),
            ));
            pages.push(outcome);
            at += take as u64;
        }
        if self
            .global_page_count()
            .checked_add(new_pages)
            .is_none_or(|count| count > self.max_pages)
        {
            return Err(refused("replica page identity limit exceeded"));
        }
        let mut after = state.clone();
        after.length = end;
        after.published_length = request.published_length;
        after.crc32c = crate::log_chunk::crc32c_update_stored(state.crc32c, &request.data);
        let outcome = LogPageOutcome {
            version: 1,
            volume_id: request.volume,
            chunk_id: request.chunk,
            kind: LOG_PAGE_APPEND,
            before: Some(state.clone()),
            after: Some(after),
            append: Some(identity),
        };
        outcome.validate()?;
        // No clone of a resident PageState is retained across the mutation.
        // Any failure after the first change fences the node until journal recovery.
        let result = (|| -> Result<(), ObjectError> {
            for (id, local, from, take, existed, stamp) in &prepared {
                self.service.write_chunk(
                    id.clone(),
                    *local,
                    &request.data[*from..*from + *take],
                )?;
                self.track_resident_mutation(id, *existed)?;
                if self.service.resident_page_stamp(id).as_deref() != Some(stamp.as_str()) {
                    return Err(corrupt("page log resulting state differs from decision"));
                }
            }
            self.used_bytes.set(new_used);
            let journal = self.journal.as_mut().unwrap();
            let context = journal.capture_context(&self.service);
            if sync_journal {
                journal
                    .commit_log_pages(pages, outcome, context)
                    .map_err(corrupt)?;
                self.trim_residency()?;
            } else {
                journal
                    .queue_log_pages(pages, outcome, context)
                    .map_err(corrupt)?;
            }
            Ok(())
        })();
        if result.is_err() {
            self.health.fail();
        }
        result
    }
}
