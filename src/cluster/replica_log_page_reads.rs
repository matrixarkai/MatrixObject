// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Capture qualified durable page ranges without holding payload I/O under the node lock.
use super::*;
use crate::cluster::{
    log_op::{LogOpRequest, OP_READ},
    log_page_catalog::LogPageEntry,
    replica_page_backing::PageReadPlan,
};
use prost::Message;
fn corrupt(error: impl ToString) -> ObjectError {
    ObjectError::Corruption(error.to_string())
}
impl NodeReplica {
    pub(super) fn page_log_read_plans(
        &self,
        chunk: &crate::ChunkId,
        entry: &LogPageEntry,
        offset: u64,
        length: usize,
    ) -> Result<Vec<PageReadPlan>, ObjectError> {
        let end = offset
            .checked_add(length as u64)
            .ok_or_else(|| corrupt("page log read range overflow"))?;
        if end > entry.state.length {
            return Err(corrupt("page log read exceeds durable data"));
        }
        let backing = &self
            .resident
            .as_ref()
            .ok_or_else(|| corrupt("page log has no backing"))?
            .backing;
        let page_bytes = u64::from(entry.state.page_bytes);
        let mut plans = Vec::with_capacity(length.div_ceil(page_bytes as usize) + 1);
        let mut at = offset;
        while at < end {
            let index = at / page_bytes;
            let local = at % page_bytes;
            let take = (end - at).min(page_bytes - local);
            plans.push(
                backing
                    .capture_range(
                        &crate::PageId {
                            chunk_id: chunk.clone(),
                            page_index: index,
                        },
                        local,
                        take,
                    )
                    .map_err(corrupt)?
                    .ok_or_else(|| corrupt("page log read lost a durable page"))?,
            );
            at += take;
        }
        Ok(plans)
    }
    pub(super) fn capture_page_log_read(
        &mut self,
        request: &LogOpRequest,
        max_payload: usize,
    ) -> Result<cold_reads::Captured, ObjectError> {
        request.validate()?;
        if self.health.failed() {
            return Err(corrupt("replica journal failed; restart required"));
        }
        if let Some(journal) = &mut self.journal {
            if let Err(error) = journal.check_health() {
                self.health.fail();
                return Err(corrupt(error));
            }
        }
        if request.version != 5 || request.op != OP_READ {
            return Err(ObjectError::PreconditionFailed(
                "page-backed log reads require physical storage qualification".into(),
            ));
        }
        let chunk = crate::ChunkId::new(request.volume, request.chunk)?;
        let entry = self
            .journal
            .as_ref()
            .and_then(|journal| journal.log_page_entry(&chunk))
            .ok_or_else(|| corrupt("page log read authority is missing"))?;
        if entry.state.generation != request.generation
            || Some(entry.state.initialization.as_slice())
                != request
                    .initialization_tag()
                    .as_ref()
                    .map(|tag| tag.as_slice())
            || Some(entry.state.storage_incarnation.as_slice())
                != request
                    .storage_incarnation()
                    .as_ref()
                    .map(|tag| tag.as_slice())
        {
            return Err(ObjectError::PreconditionFailed(
                "page log physical ownership differs".into(),
            ));
        }
        self.log_chunks
            .as_mut()
            .ok_or_else(|| corrupt("page log physical authority is missing"))?
            .authorize_page_log(request, true)?;
        let reply = self.page_log_reply(&entry, request, max_payload)?;
        let wanted = u64::from(request.length)
            .min(entry.state.published_length.saturating_sub(request.offset))
            as usize;
        crate::cluster::message::check_reply_size(
            reply.encoded_len().saturating_add(if wanted == 0 {
                0
            } else {
                wanted.saturating_add(5)
            }),
            max_payload,
        )?;
        let mut parts = Vec::new();
        let page_bytes = u64::from(entry.state.page_bytes);
        let end = request.offset + wanted as u64;
        let mut at = request.offset;
        while at < end {
            let local = at % page_bytes;
            let take = (end - at).min(page_bytes - local);
            parts.push(cold_reads::part(
                self,
                &crate::PageId {
                    chunk_id: chunk.clone(),
                    page_index: at / page_bytes,
                },
                local,
                take,
            )?);
            at += take;
        }
        Ok(cold_reads::Captured::LogPage(reply, parts, wanted))
    }
}
