// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Metadata-only chunk sealing with bounded optional digest reads.
use super::*;
use crate::cluster::{
    log_op::{LogOpRequest, FLAG_SEAL_SHA256},
    log_page_catalog::LogPageEntry,
};
use crate::log_page_outcome::{LogPageOutcome, LOG_PAGE_SEAL};
fn corrupt(error: impl ToString) -> ObjectError {
    ObjectError::Corruption(error.to_string())
}
impl NodeReplica {
    pub(super) fn seal_page_log(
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
        if request.epoch != before.writer_epoch {
            return Err(ObjectError::PreconditionFailed(
                "publication mutation requires the current fenced epoch".into(),
            ));
        }
        if before.sealed {
            return Err(super::super::log_chunk_store::to_object_error(
                crate::log_chunk::LogError::Sealed,
            ));
        }
        if before.length != before.published_length {
            return Err(super::super::log_chunk_store::to_object_error(
                crate::log_chunk::LogError::SealMismatch,
            ));
        }
        // A ready group's complete prefix must be durable before its footer.
        // Maintenance captures the resulting sealed cut at worker completion.
        sync_deferred_journal(self)?;
        let mut after = before.clone();
        after.sealed = true;
        if request.flags & FLAG_SEAL_SHA256 != 0 {
            let chunk = crate::ChunkId::new(request.volume, request.chunk)?;
            let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
            let length = usize::try_from(before.length).map_err(corrupt)?;
            for plan in self.page_log_read_plans(&chunk, entry, 0, length)? {
                digest.update(&plan.read().map_err(corrupt)?);
            }
            after.seal_sha256 = digest.finish().as_ref().to_vec();
        }
        let outcome = LogPageOutcome {
            version: 1,
            volume_id: request.volume,
            chunk_id: request.chunk,
            kind: LOG_PAGE_SEAL,
            before: Some(before.clone()),
            after: Some(after),
            append: None,
        };
        outcome.validate()?;
        let journal = self.journal.as_mut().unwrap();
        let context = journal.capture_context(&self.service);
        if let Err(error) = journal.commit_log_pages(vec![], outcome, context) {
            self.health.fail();
            return Err(corrupt(error));
        }
        self.trim_residency()?;
        Ok(())
    }
}
