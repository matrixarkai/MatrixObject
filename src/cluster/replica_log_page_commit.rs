// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Atomic page/log admission over the segmented replica journal.
use super::*;
use crate::log_page_outcome::{
    LogPageOutcome, LOG_PAGE_APPEND, LOG_PAGE_FENCE, LOG_PAGE_INITIALIZE,
};
use std::collections::BTreeSet;
pub(super) struct LogPacket {
    pages: Vec<PageOutcome>,
    outcome: LogPageOutcome,
    metadata: Vec<u8>,
}
impl LogPacket {
    pub(super) fn decision_count(&self) -> usize {
        self.pages.len() + 1
    }
}
impl SegmentedReplicaJournal {
    pub(super) fn commit_page_transition(
        &mut self,
        pages: Vec<PageOutcome>,
        outcome: LogPageOutcome,
        context: Option<ReplicaServiceSnapshot>,
    ) -> io::Result<()> {
        self.stage_page_transition(pages, outcome, context, true)
    }
    pub(super) fn stage_page_transition(
        &mut self,
        pages: Vec<PageOutcome>,
        outcome: LogPageOutcome,
        context: Option<ReplicaServiceSnapshot>,
        sync: bool,
    ) -> io::Result<()> {
        self.health()?;
        outcome.validate().map_err(invalid)?;
        let context =
            context.ok_or_else(|| invalid("log page transition has no scalar context"))?;
        // Scalar metadata must be admissible before any pending foreground group is drained.
        let metadata = replica_checkpoint_recovery::encode_scalars(context.clone())?;
        let chunk = crate::ChunkId::new(outcome.volume_id, outcome.chunk_id).map_err(invalid)?;
        let backing = self
            .backing
            .as_ref()
            .ok_or_else(|| invalid("log page transitions require bounded page backing"))?
            .clone();
        if pages.len() + 1 > crate::durable_payload::outcome_log::MAX_LOG_BATCH_DECISIONS {
            return Err(invalid("log page transition exceeds its decision limit"));
        }
        let mut length = 12usize
            .checked_add(outcome.encoded_len())
            .ok_or_else(|| invalid("log group size overflow"))?;
        let mut ids = BTreeSet::new();
        for page in &pages {
            let id = page.page_id().map_err(invalid)?;
            if id.chunk_id != chunk || !ids.insert(id) {
                return Err(invalid(
                    "log transition pages must be unique and owned by its chunk",
                ));
            }
            length = length
                .checked_add(12 + page.encoded_len())
                .ok_or_else(|| invalid("log group size overflow"))?;
        }
        if length > MAX_BATCH_BYTES {
            return Err(invalid("log page transition exceeds its byte limit"));
        }
        // Lifecycle transitions remain separate durability barriers.
        // A valid single frame may use the full decision budget plus context.
        // Such a frame keeps its synchronous path instead of narrowing admission.
        let sync =
            sync || outcome.kind != LOG_PAGE_APPEND || length + metadata.len() > MAX_BATCH_BYTES;
        if sync || !self.pending.is_empty() {
            self.flush()?;
        }
        let mut authority = self
            .log_pending_authority
            .as_ref()
            .unwrap_or(&self.log_authority)
            .clone();
        authority.fold(&outcome)?;
        if outcome.kind == LOG_PAGE_INITIALIZE && backing.chunk_has_pages(&chunk)? {
            return Err(invalid(
                "log initialization reuses a populated page namespace",
            ));
        }
        let after = outcome.after.as_ref().unwrap();
        let page_bytes = u64::from(after.page_bytes);
        let mut parts = Vec::new();
        for page in &pages {
            let id = page.page_id().map_err(invalid)?;
            let projected = self.log_pending_heads.get(&id);
            let prior = if projected.is_none() {
                backing.metadata(&id)?
            } else {
                None
            };
            let checksum = projected
                .map(|(checksum, _)| checksum.as_str())
                .or_else(|| prior.as_ref().map(|page| page.state_checksum.as_str()))
                .unwrap_or("");
            let prior_length = projected
                .map(|(_, length)| *length)
                .or_else(|| prior.as_ref().map(|page| page.data_length));
            if checksum != page.before_checksum {
                return Err(invalid("log page predecessor differs from durable backing"));
            }
            let start = page
                .page_index
                .checked_mul(page_bytes)
                .ok_or_else(|| invalid("log page index overflow"))?;
            let want = after.length.saturating_sub(start).min(page_bytes);
            if page.data_length != want
                || page.logical_length != want
                || !page.discarded_ranges.is_empty()
            {
                return Err(invalid("log page length differs from chunk transition"));
            }
            match outcome.kind {
                LOG_PAGE_APPEND => {
                    for patch in &page.patches {
                        let offset = start
                            .checked_add(patch.offset)
                            .ok_or_else(|| invalid("log patch offset overflow"))?;
                        parts.push((offset, patch.data.as_slice()));
                    }
                }
                LOG_PAGE_FENCE
                    if page.patches.is_empty()
                        && prior_length.is_some_and(|length| page.data_length <= length) => {}
                _ => return Err(invalid("log transition cannot replace page contents")),
            }
        }
        if outcome.kind == LOG_PAGE_APPEND {
            let append = outcome.append.as_ref().unwrap();
            parts.sort_unstable_by_key(|(offset, _)| *offset);
            let mut next = append.offset;
            for (offset, bytes) in &parts {
                if *offset != next {
                    return Err(invalid("log append page patches are not contiguous"));
                }
                next = next
                    .checked_add(bytes.len() as u64)
                    .ok_or_else(|| invalid("log patch end overflow"))?;
            }
            if next != after.length {
                return Err(invalid("log append page coverage differs from identity"));
            }
            outcome
                .check_append_parts(parts.into_iter().map(|(_, data)| data))
                .map_err(invalid)?;
        } else if outcome.kind == LOG_PAGE_FENCE {
            let before = outcome.before.as_ref().unwrap();
            let first = after.length / page_bytes;
            let end = before.length.div_ceil(page_bytes);
            let required = if before.length == after.length {
                0
            } else {
                end - first
            };
            if ids.len() as u64 != required
                || ids
                    .iter()
                    .enumerate()
                    .any(|(i, id)| id.page_index != first + i as u64)
            {
                return Err(invalid(
                    "log fence does not cover the incomplete page suffix",
                ));
            }
        } else if !pages.is_empty() {
            return Err(invalid("log state transition unexpectedly changes pages"));
        }
        if !sync {
            let bytes = length + metadata.len();
            if self.log_pending.len() == 64 || self.log_pending_bytes + bytes > MAX_BATCH_BYTES {
                self.flush_log_packets()?;
            }
            self.revision = self
                .revision
                .checked_add(1)
                .ok_or_else(|| invalid("replica mutation revision overflow"))?;
            for page in &pages {
                self.log_pending_heads.insert(
                    page.page_id().map_err(invalid)?,
                    (page.after_checksum.clone(), page.data_length),
                );
            }
            self.log_pending_authority = Some(authority);
            self.log_pending_bytes += bytes;
            self.log_pending.push(LogPacket {
                pages,
                outcome,
                metadata,
            });
            return Ok(());
        }
        // Queue the entire validated packet without an intermediate size-triggered flush.
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| invalid("replica mutation revision overflow"))?;
        self.pending.extend(pages.into_iter().map(Pending::Page));
        self.pending.push(Pending::Log(outcome));
        self.pending_bytes = length;
        self.context = Some(context);
        self.flush()
    }
    pub(super) fn flush_log_packets(&mut self) -> io::Result<()> {
        if self.log_pending.is_empty() {
            return Ok(());
        }
        self.health()?;
        let result = self.persist_log_packets();
        if let Err(error) = &result {
            *self
                .failure
                .lock()
                .map_err(|_| invalid("journal failure state is poisoned"))? =
                Some(error.to_string());
        }
        result
    }
    fn persist_log_packets(&mut self) -> io::Result<()> {
        if self.log_pending.len() == 1 {
            let packet = &self.log_pending[0];
            let mutations: Vec<_> = packet
                .pages
                .iter()
                .map(DecidedMutation::Page)
                .chain(std::iter::once(DecidedMutation::LogPage(&packet.outcome)))
                .collect();
            let record = self
                .log
                .append_decided_batch_with_metadata(&mutations, &packet.metadata)?;
            drop(mutations);
            self.install_log_records(std::iter::once(record))
        } else {
            let mutations: Vec<Vec<_>> = self
                .log_pending
                .iter()
                .map(|packet| {
                    packet
                        .pages
                        .iter()
                        .map(DecidedMutation::Page)
                        .chain(std::iter::once(DecidedMutation::LogPage(&packet.outcome)))
                        .collect()
                })
                .collect();
            let inputs: Vec<_> = mutations
                .iter()
                .zip(&self.log_pending)
                .map(|(mutations, packet)| {
                    crate::durable_payload::outcome_log::StoredOutcomeInput {
                        mutations,
                        metadata: Some(&packet.metadata),
                    }
                })
                .collect();
            let records = self.log.append_record_group(&inputs)?;
            drop(inputs);
            drop(mutations);
            self.install_log_records(records)
        }
    }
    fn install_log_records(
        &mut self,
        records: impl IntoIterator<Item = crate::durable_payload::outcome_log::StoredRecordMetadata>,
    ) -> io::Result<()> {
        for record in records {
            if let Some(backing) = &self.backing {
                backing.fold(&record)?;
            }
            self.bytes_since_checkpoint = self
                .bytes_since_checkpoint
                .checked_add(record.position.length)
                .ok_or_else(|| invalid("checkpoint accounting overflow"))?;
            self.cut = Some(record.position);
        }
        self.log_authority = self
            .log_pending_authority
            .take()
            .ok_or_else(|| invalid("log group has no projected authority"))?;
        self.log_pending.clear();
        self.log_pending_bytes = 0;
        self.log_pending_heads.clear();
        #[cfg(test)]
        {
            self.syncs += 1;
        }
        Ok(())
    }
}

#[cfg(all(test, unix))]
#[path = "replica_log_page_commit_tests.rs"]
mod tests;
