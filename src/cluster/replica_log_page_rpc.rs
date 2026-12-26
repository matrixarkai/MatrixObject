// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Qualified log operations over the node-local page catalog.
use super::*;
use crate::cluster::log_op::{
    LogOpReply, LogOpRequest, OP_APPEND, OP_FENCE, OP_IDENTITY, OP_INITIALIZE, OP_READ, OP_SEAL,
    OP_TAIL,
};
use crate::log_page_outcome::{LogPageOutcome, LogPageState, LOG_PAGE_INITIALIZE};
use prost::Message;
fn refused(message: &str) -> ObjectError {
    ObjectError::PreconditionFailed(message.into())
}
impl NodeReplica {
    pub(super) fn apply_page_log(
        &mut self,
        request: &LogOpRequest,
        max_payload: usize,
        sync_journal: bool,
    ) -> Result<LogOpReply, ObjectError> {
        request.validate()?;
        if request.version != 5 {
            return Err(refused(
                "page-backed logs require physical storage qualification",
            ));
        }
        if request.op == OP_APPEND && request.flags != 0 {
            return Err(refused("page log combined writes are not enabled"));
        }
        if request.is_mutation() && (self.health.maintenance() || !self.page_log_storage) {
            return Err(refused("page log mutations are disabled"));
        }
        if !matches!(
            request.op,
            OP_INITIALIZE | OP_TAIL | OP_APPEND | OP_FENCE | OP_SEAL | OP_READ | OP_IDENTITY
        ) {
            return Err(refused("page log operation is not enabled"));
        }
        let chunk = crate::ChunkId::new(request.volume, request.chunk)?;
        let entry = self
            .journal
            .as_ref()
            .and_then(|journal| journal.log_page_entry(&chunk));
        if let Some(entry) = &entry {
            let state = &entry.state;
            if state.generation != request.generation
                || Some(state.initialization.as_slice())
                    != request
                        .initialization_tag()
                        .as_ref()
                        .map(|tag| tag.as_slice())
                || Some(state.storage_incarnation.as_slice())
                    != request
                        .storage_incarnation()
                        .as_ref()
                        .map(|tag| tag.as_slice())
            {
                return Err(refused("page log physical ownership differs"));
            }
            if request.op == OP_INITIALIZE && request.epoch != state.writer_epoch {
                return Err(refused("page log initialization epoch differs"));
            }
        } else if request.op != OP_INITIALIZE {
            return Err(refused("page log member is absent"));
        }
        // Refuse populated ordinary page namespaces before reserving durable ownership.
        if entry.is_none() {
            let backing = &self
                .resident
                .as_ref()
                .ok_or_else(|| refused("page logs require bounded page residency"))?
                .backing;
            let first = crate::PageId {
                chunk_id: chunk.clone(),
                page_index: 0,
            };
            let resident_page = self.service.page_write_sequence(&first).is_some()
                || self
                    .service
                    .page_write_sequences_after(Some(&first), 1)
                    .first()
                    .is_some_and(|(id, _)| id.chunk_id == chunk);
            if resident_page
                || backing
                    .chunk_has_pages(&chunk)
                    .map_err(|e| ObjectError::Corruption(e.to_string()))?
            {
                return Err(refused(
                    "page log initialization reuses a populated page namespace",
                ));
            }
        }
        let store = self
            .log_chunks
            .as_mut()
            .ok_or_else(|| refused("page logs require durable physical ownership"))?;
        store.authorize_page_log(request, entry.is_some())?;
        if request.op == OP_INITIALIZE
            && self
                .journal
                .as_ref()
                .is_some_and(|journal| journal.has_pending_log_pages())
        {
            finish_deferred_journal(self)?;
        }
        if request.op == OP_INITIALIZE && entry.is_none() {
            let outcome = LogPageOutcome {
                version: 1,
                volume_id: request.volume,
                chunk_id: request.chunk,
                kind: LOG_PAGE_INITIALIZE,
                before: None,
                after: Some(LogPageState {
                    generation: request.generation,
                    writer_epoch: request.epoch,
                    initialization: request.initialization_tag().unwrap().to_vec(),
                    storage_incarnation: request.storage_incarnation().unwrap().to_vec(),
                    length: 0,
                    published_length: 0,
                    limit: 64 * 1024 * 1024,
                    page_bytes: 1024 * 1024,
                    crc32c: 0,
                    sealed: false,
                    seal_sha256: vec![],
                }),
                append: None,
            };
            let journal = self
                .journal
                .as_mut()
                .ok_or_else(|| refused("page logs require a segmented journal"))?;
            let context = journal.capture_context(&self.service);
            if let Err(error) = journal.commit_log_pages(vec![], outcome, context) {
                self.health.fail();
                return Err(ObjectError::Corruption(error.to_string()));
            }
        }
        if request.op == OP_APPEND {
            self.append_page_log(request, entry.as_ref().unwrap(), sync_journal)?;
        }
        if request.op == OP_FENCE {
            self.fence_page_log(request, entry.as_ref().unwrap())?;
        }
        if request.op == OP_SEAL {
            self.seal_page_log(request, entry.as_ref().unwrap())?;
        }
        if request.op == OP_READ {
            return match self.capture_page_log_read(request, max_payload)?.finish()? {
                ReplicaReply::LogOp(reply) => Ok(reply),
                _ => unreachable!(),
            };
        }
        if request.op == OP_INITIALIZE {
            if let Err(error) = self
                .log_chunks
                .as_mut()
                .unwrap()
                .complete_page_log(request.volume, request.chunk)
            {
                self.health.fail();
                return Err(error);
            }
        }
        let entry = self
            .journal
            .as_ref()
            .and_then(|journal| journal.log_page_entry(&chunk))
            .ok_or_else(|| ObjectError::Corruption("committed page log state is missing".into()))?;
        self.page_log_reply(&entry, request, max_payload)
    }
    pub(super) fn page_log_reply(
        &self,
        entry: &super::super::log_page_catalog::LogPageEntry,
        request: &LogOpRequest,
        max_payload: usize,
    ) -> Result<LogOpReply, ObjectError> {
        let state = &entry.state;
        let initialization: [u8; 16] = state.initialization.as_slice().try_into().unwrap();
        let storage: [u8; 16] = state.storage_incarnation.as_slice().try_into().unwrap();
        let mut reply = LogOpReply {
            length: state.length,
            durable_length: state.length,
            epoch: state.writer_epoch,
            sealed: state.sealed,
            crc: state.crc32c,
            sha256: state.seal_sha256.clone(),
            published_length: state.published_length,
            publication_mode: true,
            publication_supported: true,
            chunk_present: true,
            initialization_present: true,
            initialization_hi: u64::from_le_bytes(initialization[..8].try_into().unwrap()),
            initialization_lo: u64::from_le_bytes(initialization[8..].try_into().unwrap()),
            storage_hi: u64::from_le_bytes(storage[..8].try_into().unwrap()),
            storage_lo: u64::from_le_bytes(storage[8..].try_into().unwrap()),
            publication_protocol: 5,
            publication_writes_enabled: self.page_log_storage && !self.health.maintenance(),
            publication_payload_limit: max_payload as u64,
            ..Default::default()
        };
        let receipt = if request.op == OP_IDENTITY {
            entry.receipts.get(&request.offset)
        } else if request.op == OP_TAIL && state.published_length != 0 {
            let receipt = entry
                .receipts
                .range(..state.published_length)
                .next_back()
                .map(|(_, receipt)| receipt)
                .ok_or_else(|| {
                    ObjectError::Corruption("published page log tip is missing".into())
                })?;
            let append = receipt.append.as_ref().unwrap();
            if append.offset + u64::from(append.length) != state.published_length
                || receipt.published_length != state.published_length
            {
                return Err(ObjectError::Corruption(
                    "published page log tip differs from its receipt".into(),
                ));
            }
            Some(receipt)
        } else {
            None
        };
        if let Some(receipt) = receipt {
            let append = receipt.append.as_ref().unwrap();
            reply.record_offset = append.offset;
            reply.record_length = append.length;
            reply.record_present = true;
            reply.record_identified = true;
            reply.attempt_hi = u64::from_le_bytes(append.attempt[..8].try_into().unwrap());
            reply.attempt_lo = u64::from_le_bytes(append.attempt[8..].try_into().unwrap());
            reply.record_publication = true;
            reply.record_published_length = receipt.published_length;
        }
        crate::cluster::message::check_reply_size(reply.encoded_len(), max_payload)?;
        Ok(reply)
    }
}

#[cfg(all(test, unix))]
#[path = "replica_log_page_rpc_tests.rs"]
mod tests;
