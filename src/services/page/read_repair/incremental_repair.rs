// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

/// A missing-page copy. Dropping the handle releases any checkpoint lock.
/// Staged data stays outside the replica and its snapshots.
pub struct MissingPageRepair {
    page: PageId,
    source: usize,
    target: usize,
    original: PageState,
    staged: std::sync::Arc<Vec<u8>>,
    installed: bool,
    checkpoint: Option<RepairCheckpoint>,
}

impl MissingPageRepair {
    /// The validated prefix for caller-managed checkpoint storage. Persist
    /// only the suffix since the last successful sync, outside live pages.
    /// Treat the checkpoint as sensitive object data.
    pub fn staged_prefix(&self) -> &[u8] {
        &self.staged
    }

    /// The current source, including any switch after a successful quorum check.
    pub fn source_index(&self) -> usize {
        self.source
    }

    pub fn copied_len(&self) -> usize {
        self.staged.len()
    }
}

impl MatrixChunkService {
    /// Advance a page of discovered repairs in key order, once per target.
    /// Pass the last returned key as the exclusive cursor. Restart with None
    /// after an empty page to retry blocked and unfinished jobs. The limits
    /// bound job attempts and newly copied payload, not directory scanning.
    /// Each result is true on installation, false on partial progress, or
    /// the job's error. An individual failure does not stop later jobs.
    pub fn sweep_checkpointed_repairs(
        &mut self,
        after: Option<&(PageId, usize)>,
        max_jobs: usize,
        limit_per_job: usize,
    ) -> Result<BTreeMap<(PageId, usize), Result<bool, ObjectError>>, ObjectError> {
        if max_jobs == 0 || limit_per_job == 0 {
            return Err(ObjectError::InvalidArgument(
                "repair sweep limits must be positive".into(),
            ));
        }
        let mut results = BTreeMap::new();
        for key in self
            .repair_checkpoint_candidates()?
            .into_iter()
            .filter(|key| after.is_none_or(|cursor| key > cursor))
            .take(max_jobs)
        {
            let result = self.step_checkpointed_page_repair(key.0.clone(), key.1, limit_per_job);
            results.insert(key, result);
        }
        Ok(results)
    }

    /// Run one durable repair step without retaining a job between calls.
    /// The limit bounds newly staged payload, not quorum validation reads.
    /// Returns true once the target is installed and cleanup succeeds.
    /// Callers must preserve replica ordering across restarts.
    pub fn step_checkpointed_page_repair(
        &mut self,
        page: PageId,
        target: usize,
        limit: usize,
    ) -> Result<bool, ObjectError> {
        if limit == 0 {
            return Err(ObjectError::InvalidArgument(
                "repair limit must be positive".into(),
            ));
        }
        if self.repair_directory.is_none() {
            return Err(ObjectError::PreconditionFailed(
                "repair directory is not configured".into(),
            ));
        }
        if let Some(replica) = self.replicas.get(target) {
            if replica.page_write_sequence(&page).is_some() {
                let (_, agreed) = self.repair_quorum_state(&page, target)?;
                if !self.replica_writable(target)
                    || replica.read_chunk_state_validated(&page)? != agreed
                {
                    return Err(ObjectError::PreconditionFailed(
                        "installed page does not match repair quorum".into(),
                    ));
                }
                let directory = self.repair_directory.as_ref().expect("checked above");
                RepairCheckpoint::finish_installed(directory, &page, target, &agreed.data)?;
                return Ok(true);
            }
        }
        let mut job = self.begin_missing_page_repair_from_quorum(page, target)?;
        self.advance_missing_page_repair(&mut job, limit)
    }

    /// Start or resume a missing-page copy without a caller-selected source.
    /// Exactly one validated page state must meet the configured read quorum.
    /// A checkpoint is opened only after agreement and target validation.
    pub fn begin_missing_page_repair_from_quorum(
        &self,
        page: PageId,
        target: usize,
    ) -> Result<MissingPageRepair, ObjectError> {
        let (source, _) = self.repair_quorum_state(&page, target)?;
        self.begin_missing_page_repair(page, source, target)
    }

    fn repair_quorum_state(
        &self,
        page: &PageId,
        target: usize,
    ) -> Result<(usize, PageState), ObjectError> {
        if target >= self.replicas.len() {
            return Err(ObjectError::InvalidArgument("invalid repair target".into()));
        }
        let mut groups: Vec<(PageState, usize, usize)> = Vec::new();
        for (index, replica) in self.replicas.iter().enumerate() {
            if index == target || !self.repair_source_eligible(index) {
                continue;
            }
            let Ok(state) = replica.read_chunk_state_validated(page) else {
                continue;
            };
            if let Some(group) = groups.iter_mut().find(|group| group.0 == state) {
                group.2 += 1;
            } else {
                groups.push((state, index, 1));
            }
        }
        let mut sources = groups
            .into_iter()
            .filter(|(_, _, votes)| *votes >= self.read_quorum);
        let Some((state, source, _)) = sources.next() else {
            return Err(ObjectError::PreconditionFailed(
                "no repair source has quorum agreement".into(),
            ));
        };
        if sources.next().is_some() {
            return Err(ObjectError::PreconditionFailed(
                "conflicting repair quorums".into(),
            ));
        }
        Ok((source, state))
    }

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
        let mut repair = MissingPageRepair {
            original: self.replicas[source].read_chunk_state_validated(&page)?,
            page,
            source,
            target,
            staged: Default::default(),
            installed: false,
            checkpoint: None,
        };
        self.check_missing_page_repair(&mut repair, false)?;
        if let Some(directory) = &self.repair_directory {
            let (checkpoint, prefix) = RepairCheckpoint::open(directory, &repair)?;
            repair.staged = std::sync::Arc::new(prefix);
            repair.checkpoint = Some(checkpoint);
        }
        Ok(repair)
    }

    /// Resume from a saved prefix after restart or source replacement.
    /// The checkpoint is only a data cache. The current quorum supplies all
    /// metadata, including the write sequence and discard map. Even a torn
    /// prefix is reusable if every supplied octet matches the current page.
    pub fn resume_missing_page_repair(
        &self,
        page: PageId,
        source: usize,
        target: usize,
        checkpoint: impl std::io::Read,
    ) -> Result<MissingPageRepair, ObjectError> {
        use std::io::Read;
        let mut repair = self.begin_missing_page_repair(page, source, target)?;
        let mut prefix = Vec::new();
        checkpoint
            .take((repair.original.data.len() as u64).saturating_add(1))
            .read_to_end(&mut prefix)
            .map_err(|err| {
                ObjectError::PreconditionFailed(format!("cannot read repair checkpoint: {err}"))
            })?;
        if !repair.original.data.starts_with(&prefix) {
            return Err(ObjectError::Corruption(
                "repair checkpoint diverges from current page".into(),
            ));
        }
        if prefix.len() > repair.copied_len() {
            if let Some(checkpoint) = &mut repair.checkpoint {
                checkpoint.persist(&prefix)?;
            }
            repair.staged = std::sync::Arc::new(prefix);
        }
        Ok(repair)
    }

    fn check_missing_page_repair(
        &self,
        repair: &mut MissingPageRepair,
        allow_switch: bool,
    ) -> Result<(), ObjectError> {
        if repair.source >= self.replicas.len()
            || repair.target >= self.replicas.len()
            || (!allow_switch && !self.repair_source_eligible(repair.source))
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
        let mut replacement = None;
        let mut source_confirmed = false;
        for (index, replica) in self.replicas.iter().enumerate() {
            if !self.repair_source_eligible(index) {
                continue;
            }
            let Ok(state) = replica.read_chunk_state_validated(&repair.page) else {
                continue;
            };
            if state != repair.original {
                // A readable source that advanced is a write fence, even
                // when other members still agree on the old contents.
                if index == repair.source {
                    return Err(ObjectError::PreconditionFailed(
                        "repair source changed".into(),
                    ));
                }
                continue;
            }
            votes += 1;
            if index == repair.source {
                source_confirmed = true;
            } else if replacement.is_none() {
                replacement = Some((index, state));
            }
        }
        if votes < self.read_quorum {
            return Err(ObjectError::PreconditionFailed(
                "repair lost quorum agreement".into(),
            ));
        }
        if !source_confirmed {
            let Some((index, state)) = replacement.filter(|_| allow_switch) else {
                return Err(ObjectError::PreconditionFailed(
                    "repair source unavailable".into(),
                ));
            };
            repair.source = index;
            repair.original = state;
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
            return repair.finish_checkpoint();
        }
        self.check_missing_page_repair(repair, true)?;
        let start = repair.copied_len();
        let data = &repair.original.data;
        let end = start.saturating_add(limit).min(data.len());
        std::sync::Arc::make_mut(&mut repair.staged).extend_from_slice(&data[start..end]);
        if let Some(checkpoint) = &mut repair.checkpoint {
            if let Err(error) = checkpoint.persist(&repair.staged) {
                std::sync::Arc::make_mut(&mut repair.staged).truncate(start);
                return Err(error);
            }
        }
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
        repair.finish_checkpoint()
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
    fn automatic_source_requires_unique_agreement_before_opening_checkpoint() {
        let dir = Scratch::new();
        let mut service = MatrixChunkService::new(64, 5, 3).unwrap();
        let page = PageId {
            chunk_id: ChunkId::new(1, 10).unwrap(),
            page_index: 0,
        };
        service.set_repair_checkpoint_directory(&dir.0).unwrap();
        for (index, replica) in service.replicas[..4].iter_mut().enumerate() {
            let data = if index < 2 { b"old" } else { b"new" };
            replica.write_chunk(page.clone(), 0, data).unwrap();
        }
        assert!(service
            .begin_missing_page_repair_from_quorum(page.clone(), 4)
            .is_err());
        service.configure_quorums(4, 2).unwrap();
        assert!(service
            .begin_missing_page_repair_from_quorum(page.clone(), 4)
            .is_err());
        assert!(std::fs::read_dir(&dir.0).unwrap().next().is_none());
        service.stale_replicas.insert(0);
        let mut job = service
            .begin_missing_page_repair_from_quorum(page.clone(), 4)
            .unwrap();
        assert_eq!(job.source_index(), 2);
        assert!(!service.advance_missing_page_repair(&mut job, 1).unwrap());
        drop(job);
        let mut resumed = service
            .begin_missing_page_repair_from_quorum(page.clone(), 4)
            .unwrap();
        assert_eq!(resumed.staged_prefix(), b"n");
        assert!(service
            .advance_missing_page_repair(&mut resumed, 2)
            .unwrap());
        assert!(service
            .begin_missing_page_repair_from_quorum(page, 4)
            .is_err());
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

    #[test]
    fn restart_can_resume_from_another_current_member() {
        let (mut service, page) = fixture();
        let mut job = service
            .begin_missing_page_repair(page.clone(), 0, 2)
            .unwrap();
        assert!(!service.advance_missing_page_repair(&mut job, 3).unwrap());
        let saved = job.staged_prefix().to_vec();
        let snapshot = service.export_snapshot();
        drop(job);
        drop(service);
        let mut restored = MatrixChunkService::new(64, 3, 2).unwrap();
        restored.install_snapshot(snapshot).unwrap();
        let mut resumed = restored
            .resume_missing_page_repair(page.clone(), 1, 2, &saved[..2])
            .unwrap();
        assert_eq!(resumed.copied_len(), 2);
        assert!(restored.replicas[2].read_chunk_state(&page).is_err());
        assert!(restored
            .advance_missing_page_repair(&mut resumed, 3)
            .unwrap());
        assert_eq!(
            restored.replicas[2]
                .read_chunk_state_validated(&page)
                .unwrap(),
            resumed.original
        );
        assert!(restored
            .resume_missing_page_repair(page, 1, 2, &saved[..])
            .is_err());
    }

    #[test]
    fn checkpoint_is_bounded_and_cannot_supply_a_vote() {
        let (mut service, page) = fixture();
        let mut input = std::io::Cursor::new(b"hello excess");
        assert!(service
            .resume_missing_page_repair(page.clone(), 0, 2, &mut input)
            .is_err());
        assert_eq!(input.position(), 6);
        assert!(service
            .resume_missing_page_repair(page.clone(), 0, 2, &b"hex"[..])
            .is_err());
        service.stale_replicas.insert(1);
        assert!(service
            .resume_missing_page_repair(page.clone(), 0, 2, &b"hello"[..])
            .is_err());
        assert!(service.replicas[2].read_chunk_state(&page).is_err());
    }

    struct Scratch(std::path::PathBuf);
    impl Scratch {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "repair-{}-{:?}-{}",
                std::process::id(),
                std::thread::current().id(),
                now_millis()
            ));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }
        fn checkpoint(&self) -> std::path::PathBuf {
            std::fs::read_dir(&self.0)
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .path()
        }
    }
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir(&self.0);
        }
    }

    #[test]
    fn discovery_only_lists_canonical_regular_files_for_current_targets() {
        let dir = Scratch::new();
        let (mut service, page) = fixture();
        assert!(service.repair_checkpoint_candidates().is_err());
        service.set_repair_checkpoint_directory(&dir.0).unwrap();
        for name in [
            "repair-1-1-0-2.part",
            "repair-1-1-0-0.part",
            "repair-1-1-0-3.part",
            "repair-1-1-0-01.part",
            "repair-1-1-0-1-1.part",
            "repair-1-1-0-1.part.tmp",
            "repair-1-1-18446744073709551616-1.part",
        ] {
            std::fs::write(dir.0.join(name), b"unchanged").unwrap();
        }
        std::fs::create_dir(dir.0.join("repair-1-1-0-1.part")).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink("repair-1-1-0-2.part", dir.0.join("repair-1-1-1-1.part"))
            .unwrap();
        assert_eq!(
            service.repair_checkpoint_candidates().unwrap(),
            vec![(page.clone(), 0), (page, 2)]
        );
        for entry in std::fs::read_dir(&dir.0).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                std::fs::remove_dir(entry.path()).unwrap();
            } else {
                std::fs::remove_file(entry.path()).unwrap();
            }
        }
    }

    #[test]
    fn installed_checkpoint_requires_lock_quorum_and_exact_payload() {
        let (mut service, page) = fixture();
        let dir = Scratch::new();
        service.set_repair_checkpoint_directory(&dir.0).unwrap();
        let mut job = service
            .begin_missing_page_repair_from_quorum(page.clone(), 2)
            .unwrap();
        job.checkpoint.as_mut().unwrap().persist(b"hello").unwrap();
        service.replicas[2]
            .install_chunk_state(page.clone(), job.original.clone())
            .unwrap();
        let attempt =
            |s: &mut MatrixChunkService| s.step_checkpointed_page_repair(page.clone(), 2, 1);
        assert!(attempt(&mut service).is_err());
        drop(job);
        service.stale_replicas.insert(0);
        assert!(attempt(&mut service).is_err());
        service.stale_replicas.remove(&0);
        let path = dir.checkpoint();
        std::fs::write(&path, b"hell").unwrap();
        assert!(attempt(&mut service).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"hell");
        std::fs::write(&path, b"hello").unwrap();
        assert!(attempt(&mut service).unwrap());
        assert!(!path.exists());
        assert!(attempt(&mut service).is_err());
        assert!(!path.exists());
    }

    #[test]
    fn sweep_skips_locked_work_and_resumes_past_removed_cursor() {
        let (mut service, first) = fixture();
        let dir = Scratch::new();
        service.set_repair_checkpoint_directory(&dir.0).unwrap();
        let mut second = first.clone();
        second.page_index = 1;
        for replica in &mut service.replicas[..2] {
            replica.write_chunk(second.clone(), 0, b"world").unwrap();
        }
        for page in [&first, &second] {
            assert!(!service
                .step_checkpointed_page_repair(page.clone(), 2, 1)
                .unwrap());
        }
        let locked = service
            .begin_missing_page_repair_from_quorum(first.clone(), 2)
            .unwrap();
        assert!(service.sweep_checkpointed_repairs(None, 0, 1).is_err());
        assert!(service.sweep_checkpointed_repairs(None, 1, 0).is_err());
        let pass = service.sweep_checkpointed_repairs(None, 2, 1).unwrap();
        assert!(pass[&(first.clone(), 2)].is_err());
        assert!(matches!(pass[&(second.clone(), 2)], Ok(false)));
        drop(locked);
        let pass = service.sweep_checkpointed_repairs(None, 1, 4).unwrap();
        assert_eq!(pass.len(), 1);
        let (cursor, result) = pass.last_key_value().unwrap();
        assert!(matches!(result, Ok(true)));
        let rest = service
            .sweep_checkpointed_repairs(Some(cursor), 1, 3)
            .unwrap();
        assert!(matches!(rest[&(second, 2)], Ok(true)));
        assert!(service
            .sweep_checkpointed_repairs(None, 2, 1)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn durable_steps_resume_without_a_live_job_and_stop_on_quorum_loss() {
        let (mut service, page) = fixture();
        let dir = Scratch::new();
        assert!(service
            .step_checkpointed_page_repair(page.clone(), 2, 2)
            .is_err());
        service.set_repair_checkpoint_directory(&dir.0).unwrap();
        assert!(service
            .step_checkpointed_page_repair(page.clone(), 2, 0)
            .is_err());
        assert!(service.repair_checkpoint_candidates().unwrap().is_empty());
        assert!(!service
            .step_checkpointed_page_repair(page.clone(), 2, 2)
            .unwrap());
        assert_eq!(std::fs::read(dir.checkpoint()).unwrap(), b"he");
        let snapshot = service.export_snapshot();
        drop(service);
        let mut restored = MatrixChunkService::new(64, 3, 2).unwrap();
        restored.install_snapshot(snapshot).unwrap();
        restored.set_repair_checkpoint_directory(&dir.0).unwrap();
        let (pending, target) = restored
            .repair_checkpoint_candidates()
            .unwrap()
            .pop()
            .unwrap();
        restored.stale_replicas.insert(0);
        assert!(restored
            .step_checkpointed_page_repair(pending.clone(), target, 2)
            .is_err());
        assert_eq!(std::fs::read(dir.checkpoint()).unwrap(), b"he");
        restored.stale_replicas.remove(&0);
        assert!(!restored
            .step_checkpointed_page_repair(pending.clone(), target, 2)
            .unwrap());
        assert_eq!(std::fs::read(dir.checkpoint()).unwrap(), b"hell");
        assert!(restored
            .step_checkpointed_page_repair(pending, target, 2)
            .unwrap());
        assert!(restored.repair_checkpoint_candidates().unwrap().is_empty());
        assert_eq!(
            restored.replicas[2]
                .read_chunk_state_validated(&page)
                .unwrap(),
            restored.replicas[0]
                .read_chunk_state_validated(&page)
                .unwrap()
        );
    }

    #[test]
    fn automatic_checkpoint_survives_restart_and_source_change() {
        let dir = Scratch::new();
        let (mut service, page) = fixture();
        service.set_repair_checkpoint_directory(&dir.0).unwrap();
        let mut job = service
            .begin_missing_page_repair(page.clone(), 0, 2)
            .unwrap();
        assert!(service
            .begin_missing_page_repair(page.clone(), 1, 2)
            .is_err());
        assert!(!service.advance_missing_page_repair(&mut job, 3).unwrap());
        assert_eq!(std::fs::read(dir.checkpoint()).unwrap(), b"hel");
        let snapshot = service.export_snapshot();
        drop(job);
        drop(service);
        let mut restored = MatrixChunkService::new(64, 3, 2).unwrap();
        restored.install_snapshot(snapshot).unwrap();
        restored.set_repair_checkpoint_directory(&dir.0).unwrap();
        let candidates = restored.repair_checkpoint_candidates().unwrap();
        assert_eq!(candidates, vec![(page.clone(), 2)]);
        let (pending, target) = candidates.into_iter().next().unwrap();
        restored.stale_replicas.insert(0);
        assert!(restored
            .begin_missing_page_repair(pending.clone(), 1, target)
            .is_err());
        restored.stale_replicas.remove(&0);
        let mut resumed = restored
            .begin_missing_page_repair(pending, 1, target)
            .unwrap();
        assert_eq!(resumed.copied_len(), 3);
        assert!(restored
            .advance_missing_page_repair(&mut resumed, 2)
            .unwrap());
        assert_eq!(
            restored.replicas[2]
                .read_chunk_state_validated(&page)
                .unwrap(),
            resumed.original
        );
        assert!(std::fs::read_dir(&dir.0).unwrap().next().is_none());
    }

    #[test]
    fn automatic_checkpoint_recovers_damage_and_failed_install() {
        let dir = Scratch::new();
        let (mut service, page) = fixture();
        service.set_repair_checkpoint_directory(&dir.0).unwrap();
        let mut job = service
            .begin_missing_page_repair(page.clone(), 0, 2)
            .unwrap();
        service.advance_missing_page_repair(&mut job, 2).unwrap();
        drop(job);
        std::fs::write(dir.checkpoint(), b"wrong prefix").unwrap();
        service.stale_replicas.insert(1);
        assert!(service
            .begin_missing_page_repair(page.clone(), 0, 2)
            .is_err());
        assert_eq!(std::fs::read(dir.checkpoint()).unwrap(), b"wrong prefix");
        service.stale_replicas.clear();
        service.replicas[2].set_capacity_bytes(3).unwrap();
        let mut job = service
            .begin_missing_page_repair(page.clone(), 0, 2)
            .unwrap();
        assert_eq!(job.copied_len(), 0);
        assert!(service.advance_missing_page_repair(&mut job, 5).is_err());
        drop(job);
        assert_eq!(std::fs::read(dir.checkpoint()).unwrap(), b"hello");
        service.replicas[2].set_capacity_bytes(10).unwrap();
        let mut job = service.begin_missing_page_repair(page, 1, 2).unwrap();
        assert_eq!(job.copied_len(), 5);
        assert!(service.advance_missing_page_repair(&mut job, 1).unwrap());
        assert!(std::fs::read_dir(&dir.0).unwrap().next().is_none());
    }

    #[test]
    fn interrupted_copy_switches_only_with_current_agreement() {
        let mut service = MatrixChunkService::new(64, 5, 3).unwrap();
        let page = PageId {
            chunk_id: ChunkId::new(1, 8).unwrap(),
            page_index: 0,
        };
        for replica in &mut service.replicas[..4] {
            replica.write_chunk(page.clone(), 0, b"payload").unwrap();
        }
        let mut job = service
            .begin_missing_page_repair(page.clone(), 0, 4)
            .unwrap();
        assert!(!service.advance_missing_page_repair(&mut job, 3).unwrap());
        service.quarantined_replicas.insert(0);
        service.stale_replicas.insert(1);
        assert!(service.advance_missing_page_repair(&mut job, 2).is_err());
        assert_eq!((job.source_index(), job.copied_len()), (0, 3));
        service.stale_replicas.remove(&1);
        assert!(!service.advance_missing_page_repair(&mut job, 2).unwrap());
        assert_eq!((job.source_index(), job.copied_len()), (1, 5));
        assert!(service.advance_missing_page_repair(&mut job, 2).unwrap());
        assert_eq!(
            service.replicas[4]
                .read_chunk_state_validated(&page)
                .unwrap(),
            job.original
        );
    }

    #[test]
    fn readable_source_change_still_fences_a_majority_of_old_copies() {
        let mut service = MatrixChunkService::new(64, 5, 3).unwrap();
        let page = PageId {
            chunk_id: ChunkId::new(1, 9).unwrap(),
            page_index: 0,
        };
        for replica in &mut service.replicas[..4] {
            replica.write_chunk(page.clone(), 0, b"old").unwrap();
        }
        let mut job = service
            .begin_missing_page_repair(page.clone(), 0, 4)
            .unwrap();
        service.replicas[0]
            .write_chunk(page.clone(), 0, b"new")
            .unwrap();
        assert!(service.advance_missing_page_repair(&mut job, 3).is_err());
        assert_eq!(job.copied_len(), 0);
        assert!(service.replicas[4].read_chunk_state(&page).is_err());
    }
}
