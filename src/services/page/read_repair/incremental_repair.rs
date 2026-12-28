// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

/// In-memory progress for rebuilding a missing page. Dropping the handle
/// cancels the copy. Partial data never enters the replica or its snapshots.
pub struct MissingPageRepair {
    page: PageId,
    source: usize,
    target: usize,
    original: PageState,
    staged: std::sync::Arc<Vec<u8>>,
    installed: bool,
}

impl MissingPageRepair {
    pub fn copied_len(&self) -> usize {
        self.staged.len()
    }
}

impl MatrixChunkService {
    /// Pin a validated source with current quorum support.
    pub fn begin_missing_page_repair(
        &self,
        page: PageId,
        source: usize,
        target: usize,
    ) -> Result<MissingPageRepair, ObjectError> {
        if source == target || source >= self.replicas.len() || target >= self.replicas.len() {
            return Err(ObjectError::InvalidArgument(
                "invalid repair endpoints".into(),
            ));
        }
        let repair = MissingPageRepair {
            original: self.replicas[source].read_chunk_state_validated(&page)?,
            page,
            source,
            target,
            staged: Default::default(),
            installed: false,
        };
        self.check_missing_page_repair(&repair)?;
        Ok(repair)
    }

    fn check_missing_page_repair(&self, repair: &MissingPageRepair) -> Result<(), ObjectError> {
        if repair.source >= self.replicas.len()
            || repair.target >= self.replicas.len()
            || !self.repair_source_eligible(repair.source)
            || !self.replica_writable(repair.target)
            || self.replicas[repair.target]
                .page_write_sequence(&repair.page)
                .is_some()
        {
            return Err(ObjectError::PreconditionFailed(
                "repair endpoints unavailable or target occupied".into(),
            ));
        }
        let mut votes = 0;
        for (index, replica) in self.replicas.iter().enumerate() {
            let agrees = self.repair_source_eligible(index)
                && replica
                    .read_chunk_state_validated(&repair.page)
                    .is_ok_and(|state| state == repair.original);
            if index == repair.source && !agrees {
                return Err(ObjectError::PreconditionFailed(
                    "repair source changed".into(),
                ));
            }
            votes += usize::from(agrees);
        }
        if votes < self.read_quorum {
            return Err(ObjectError::PreconditionFailed(
                "repair lost quorum agreement".into(),
            ));
        }
        Ok(())
    }

    /// Copy at most the requested payload length. Returns true after installation.
    /// A rejected installation retains the staged data for a later retry.
    pub fn advance_missing_page_repair(
        &mut self,
        repair: &mut MissingPageRepair,
        limit: usize,
    ) -> Result<bool, ObjectError> {
        if limit == 0 {
            return Err(ObjectError::InvalidArgument(
                "repair limit must be positive".into(),
            ));
        }
        if repair.installed {
            return Ok(true);
        }
        self.check_missing_page_repair(repair)?;
        let start = repair.copied_len();
        let data = &repair.original.data;
        let end = start.saturating_add(limit).min(data.len());
        std::sync::Arc::make_mut(&mut repair.staged).extend_from_slice(&data[start..end]);
        if end < data.len() {
            return Ok(false);
        }
        let mut state = repair.original.clone();
        state.data = repair.staged.clone();
        self.replicas[repair.target].install_chunk_state(repair.page.clone(), state)?;
        repair.installed = true;
        self.record_repair_stats(&RepairStats {
            checked_chunks: 1,
            degraded_chunks: 1,
            repaired_replicas: 1,
            ..Default::default()
        });
        Ok(true)
    }
}

#[cfg(test)]
mod incremental_repair_tests {
    use super::*;
    fn fixture() -> (MatrixChunkService, PageId) {
        let mut service = MatrixChunkService::new(64, 3, 2).unwrap();
        let page = PageId {
            chunk_id: ChunkId::new(1, 1).unwrap(),
            page_index: 0,
        };
        for replica in &mut service.replicas[..2] {
            replica.write_chunk(page.clone(), 0, b"hello").unwrap();
        }
        (service, page)
    }

    #[test]
    fn partial_copy_is_invisible_and_completion_is_idempotent() {
        let (mut service, page) = fixture();
        let mut job = service
            .begin_missing_page_repair(page.clone(), 0, 2)
            .unwrap();
        assert!(service.advance_missing_page_repair(&mut job, 0).is_err());
        for expected in [2, 4] {
            assert!(!service.advance_missing_page_repair(&mut job, 2).unwrap());
            assert_eq!(job.copied_len(), expected);
            assert!(service.replicas[2].read_chunk_state(&page).is_err());
        }
        for _ in 0..2 {
            assert!(service
                .advance_missing_page_repair(&mut job, usize::MAX)
                .unwrap());
        }
        assert_eq!(
            service.replicas[2]
                .read_chunk_state_validated(&page)
                .unwrap(),
            job.original
        );
        assert_eq!(service.cumulative_repaired_replicas, 1);
    }

    #[test]
    fn rejected_install_can_resume_on_a_stale_target() {
        let (mut service, page) = fixture();
        service.stale_replicas.insert(2);
        service.replicas[2].set_capacity_bytes(3).unwrap();
        let mut job = service
            .begin_missing_page_repair(page.clone(), 0, 2)
            .unwrap();
        assert!(service.advance_missing_page_repair(&mut job, 5).is_err());
        assert_eq!(job.copied_len(), 5);
        assert!(service.replicas[2].read_chunk_state(&page).is_err());
        service.replicas[2].set_capacity_bytes(10).unwrap();
        assert!(service.advance_missing_page_repair(&mut job, 1).unwrap());
        assert!(!service.replica_current(2));
        assert_eq!(service.cumulative_repaired_replicas, 1);
    }

    #[test]
    fn concurrent_writes_fence_installation() {
        for changed in 0..3 {
            let (mut service, page) = fixture();
            let mut job = service
                .begin_missing_page_repair(page.clone(), 0, 2)
                .unwrap();
            service.advance_missing_page_repair(&mut job, 1).unwrap();
            service.replicas[changed]
                .write_chunk(page.clone(), 0, b"newer")
                .unwrap();
            let before = service.replicas[2].read_chunk_state(&page);
            assert!(service.advance_missing_page_repair(&mut job, 10).is_err());
            assert_eq!(service.replicas[2].read_chunk_state(&page), before);
        }
    }

    #[test]
    fn stale_members_cannot_supply_a_repair_vote() {
        let (mut service, page) = fixture();
        service.stale_replicas.insert(1);
        assert!(service
            .begin_missing_page_repair(page.clone(), 0, 2)
            .is_err());
        assert!(service
            .prepare_chunk_state_handoffs(&page.chunk_id, 0, 5, 1, 0)
            .is_err());
        assert_eq!(
            service
                .inspect_chunk_repair(&page)
                .unwrap()
                .unrepaired_chunks,
            1
        );
        assert!(service.repair_chunk_from_quorum(&page).is_err());
        assert!(service.replicas[2].read_chunk_state(&page).is_err());
    }
}
