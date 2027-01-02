// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
#[cfg(test)]
mod group_check_in_tests {
    use super::*;

    #[test]
    fn returning_members_require_validation_before_any_admission() {
        let mut service = MatrixChunkService::new(64, 5, 3).unwrap();
        for index in [0, 1] {
            service.set_replica_frozen(index, true).unwrap();
            service.set_replica_frozen(index, false).unwrap();
        }
        let members = BTreeSet::from([0, 1]);
        assert!(service.check_in_replicas(&[0, 5]).is_err());
        assert_eq!(service.stale_replicas, members);
        service.set_replica_frozen(1, true).unwrap();
        assert!(service.check_in_replicas(&[0, 1]).is_err());
        assert_eq!(service.stale_replicas, members);
        service.set_replica_frozen(1, false).unwrap();
        service.check_in_replicas(&[1, 0, 1]).unwrap();
        assert!(service.stale_replicas.is_empty());
        service.check_in_replicas(&[0, 1]).unwrap();
    }
}

impl MatrixChunkService {
    pub fn write_quorum(&self) -> usize {
        self.write_quorum
    }

    pub fn read_quorum(&self) -> usize {
        self.read_quorum
    }

    pub fn configure_write_quorum(&mut self, write_quorum: usize) -> Result<(), ObjectError> {
        self.validate_runtime_quorum(write_quorum, self.read_quorum)?;
        self.write_quorum = write_quorum;
        Ok(())
    }

    pub fn configure_read_quorum(&mut self, read_quorum: usize) -> Result<(), ObjectError> {
        self.validate_runtime_quorum(self.write_quorum, read_quorum)?;
        self.read_quorum = read_quorum;
        Ok(())
    }

    pub fn configure_quorums(
        &mut self,
        write_quorum: usize,
        read_quorum: usize,
    ) -> Result<(), ObjectError> {
        self.validate_runtime_quorum(write_quorum, read_quorum)?;
        self.write_quorum = write_quorum;
        self.read_quorum = read_quorum;
        Ok(())
    }

    fn validate_runtime_quorum(
        &self,
        write_quorum: usize,
        read_quorum: usize,
    ) -> Result<(), ObjectError> {
        if write_quorum == 0 || write_quorum > self.replicas.len() {
            return Err(ObjectError::InvalidArgument(
                "write_quorum must be 1..replica_count".to_string(),
            ));
        }
        if read_quorum == 0 || read_quorum > self.replicas.len() {
            return Err(ObjectError::InvalidArgument(
                "read_quorum must be 1..replica_count".to_string(),
            ));
        }
        let active_replicas = self
            .replicas
            .len()
            .saturating_sub(self.quarantined_replicas.len())
            .saturating_sub(self.disabled_chunk_endpoints.len());
        let writable_replicas = self
            .replicas
            .iter()
            .enumerate()
            .filter(|(index, _)| self.replica_writable(*index))
            .count();
        if write_quorum > writable_replicas {
            return Err(ObjectError::PreconditionFailed(
                "page write quorum exceeds writable replica count".to_string(),
            ));
        }
        if read_quorum > active_replicas {
            return Err(ObjectError::PreconditionFailed(
                "page quorum exceeds active replica count".to_string(),
            ));
        }
        Ok(())
    }

    pub fn quarantined_replica_indices(&self) -> Vec<usize> {
        self.quarantined_replicas.iter().copied().collect()
    }

    pub fn frozen_replica_indices(&self) -> Vec<usize> {
        self.replicas
            .iter()
            .enumerate()
            .filter_map(|(index, replica)| replica.is_frozen().then_some(index))
            .collect()
    }

    pub fn set_replica_frozen(
        &mut self,
        replica_index: usize,
        frozen: bool,
    ) -> Result<(), ObjectError> {
        self.set_replicas_frozen(&[replica_index], frozen)
    }

    /// Freeze or thaw an entire maintenance set, or leave every member
    /// unchanged. Duplicate indices are harmless. Thawing still requires
    /// check-in before a replica can be trusted as a repair source.
    pub fn set_replicas_frozen(
        &mut self,
        indices: &[usize],
        frozen: bool,
    ) -> Result<(), ObjectError> {
        if indices.iter().any(|&index| index >= self.replicas.len()) {
            return Err(ObjectError::InvalidArgument(
                "replica index is out of range".to_string(),
            ));
        }
        let changing: BTreeSet<_> = indices
            .iter()
            .copied()
            .filter(|&index| self.replicas[index].is_frozen() != frozen)
            .collect();
        if frozen && !changing.is_empty() {
            let writable_after = (0..self.replicas.len())
                .filter(|index| !changing.contains(index) && self.replica_writable(*index))
                .count();
            if writable_after < self.write_quorum {
                return Err(ObjectError::PreconditionFailed(
                    "replica freeze would violate page write quorum".to_string(),
                ));
            }
            self.record_replica_membership_change(&changing);
        }
        for index in changing {
            self.replicas[index].set_frozen(frozen);
        }
        Ok(())
    }

    /// Record that these replicas have stopped receiving writes, so nothing may be
    /// concluded from what they hold until each is checked back in.
    ///
    /// Only the leaving replicas are touched. A replica that stayed is believable because
    /// it stayed, and one that was ALREADY stale must not be cleared by somebody else's
    /// membership change -- both of which fall out of adding rather than of comparing,
    /// which is the second reason the epoch arithmetic went: its first version advanced
    /// nobody, and quarantining one replica of three made all three unbelievable.
    pub(crate) fn record_replica_membership_change(&mut self, leaving: &BTreeSet<usize>) {
        for index in leaving {
            if *index < self.replicas.len() {
                self.stale_replicas.insert(*index);
            }
        }
    }

    /// The replicas the authority will not believe, so they do not count in a read.
    pub fn stale_replica_indices(&self) -> Vec<usize> {
        self.stale_replicas.iter().copied().collect()
    }

    /// Declare a replica current again -- but only once its pages say so.
    ///
    /// # WHY THIS VERIFIES INSTEAD OF BEING TOLD
    ///
    /// The epoch exists so that a returning replica cannot be mistaken for current. An
    /// entry point that simply set it would hand that mistake straight back to whichever
    /// caller felt confident. So this reads the evidence: for every page any believable
    /// replica holds, the candidate must match the highest observed write sequence and
    /// the complete page head: length, payload checksum, state checksum, and discards.
    /// Current sources at that sequence must agree. Unverified extra pages, newer local
    /// sequences, and an absence of current sources all keep the candidate stale.
    ///
    /// # WHAT IT DOES NOT DO
    ///
    /// It repairs nothing and deletes nothing. A refused check-in leaves the replica
    /// exactly as it was, still holding its bytes -- which is the one case the design this
    /// follows is explicit about: a stale copy is kept, never dropped, because it may be
    /// the last copy of something.
    pub fn check_in_replica(&mut self, replica_index: usize) -> Result<(), ObjectError> {
        self.check_in_replicas(&[replica_index])
    }

    /// Validate the entire set before admission so returning members
    /// cannot vouch for one another.
    pub fn check_in_replicas(&mut self, indices: &[usize]) -> Result<(), ObjectError> {
        let members: BTreeSet<_> = indices.iter().copied().collect();
        for &index in &members {
            self.validate_replica_check_in(index)?;
        }
        for index in members {
            self.stale_replicas.remove(&index);
        }
        Ok(())
    }

    fn validate_replica_check_in(&self, replica_index: usize) -> Result<(), ObjectError> {
        if replica_index >= self.replicas.len() {
            return Err(ObjectError::InvalidArgument(
                "replica index is out of range".to_string(),
            ));
        }
        if !self.replica_writable(replica_index) || !self.replicas[replica_index].accepting_writes() {
            return Err(ObjectError::PreconditionFailed(
                "a quarantined, disabled, frozen, draining, or write-disabled replica cannot be checked in"
                    .to_string(),
            ));
        }
        if !self.stale_replicas.contains(&replica_index) {
            return Ok(());
        }
        let current: Vec<usize> = (0..self.replicas.len())
            .filter(|index| *index != replica_index && self.replica_current(*index)
                && self.replica_writable(*index) && self.replicas[*index].accepting_writes())
            .collect();
        if current.is_empty() {
            return Err(ObjectError::PreconditionFailed(
                "replica check-in requires a current source".to_string(),
            ));
        }
        // Keep a source index alongside each maximum sequence. Inventory stays small;
        // full heads are compared one page at a time after collecting all maxima.
        let mut best: BTreeMap<PageId, (u64, usize)> = BTreeMap::new();
        for &index in &current {
            for (page_id, sequence) in self.replicas[index].page_write_sequences() {
                let entry = best.entry(page_id).or_insert((sequence, index));
                if sequence > entry.0 { *entry = (sequence, index); }
            }
        }
        let candidate = &self.replicas[replica_index];
        for (page_id, (required, source)) in &best {
            let held = candidate.page_write_sequence(page_id).unwrap_or_default();
            if held != *required {
                return Err(ObjectError::PreconditionFailed(format!(
                    "replica {replica_index} cannot be checked in: page {page_id:?} is at write sequence {held} and a current replica holds {required}",
                )));
            }
            let expected = self.replicas[*source].head_chunk(page_id)?;
            for &index in &current {
                if self.replicas[index].page_write_sequence(page_id) == Some(*required)
                    && self.replicas[index].head_chunk(page_id)? != expected
                {
                    return Err(ObjectError::PreconditionFailed(format!(
                        "replica check-in has conflicting current states for page {page_id:?} at write sequence {required}",
                    )));
                }
            }
            if candidate.head_chunk(page_id).ok().as_ref() != Some(&expected) {
                return Err(ObjectError::PreconditionFailed(format!(
                    "replica {replica_index} cannot be checked in: page {page_id:?} does not match current page state",
                )));
            }
        }
        if candidate.page_count() != best.len() {
            return Err(ObjectError::PreconditionFailed(
                "replica check-in found unverified extra pages".to_string(),
            ));
        }
        Ok(())
    }

}

#[cfg(test)]
mod group_isolation_tests {
    use super::*;

    #[test]
    fn refused_isolation_keeps_membership_and_freshness() {
        let mut service = MatrixChunkService::new(64, 5, 3).unwrap();
        service.set_replica_frozen(4, true).unwrap();
        assert!(service.quarantine_replicas(&[0, 5]).is_err());
        assert!(service.quarantine_replicas(&[0, 1]).is_err());
        assert!(service.quarantined_replica_indices().is_empty());
        assert_eq!(service.stale_replicas, BTreeSet::from([4]));
        service.quarantine_replicas(&[0, 4, 0]).unwrap();
        service.quarantine_replicas(&[0, 4]).unwrap();
        assert_eq!(service.quarantined_replica_indices(), vec![0, 4]);
        assert_eq!(service.stale_replicas, BTreeSet::from([0, 4]));
    }
}

impl MatrixChunkService {
    /// Isolate a maintenance set only if both quorums survive. Count each
    /// unavailable endpoint once, even when multiple exclusions overlap.
    pub fn quarantine_replicas(&mut self, indices: &[usize]) -> Result<(), ObjectError> {
        let members: BTreeSet<_> = indices.iter().copied().collect();
        if members.iter().any(|&i| i >= self.replicas.len()) {
            return Err(ObjectError::InvalidArgument("invalid replica index".into()));
        }
        if members.is_subset(&self.quarantined_replicas) {
            return Ok(());
        }
        let remaining = (0..self.replicas.len())
            .filter(|i| !members.contains(i) && self.replica_active(*i));
        let writable = remaining
            .clone()
            .filter(|&i| self.replica_writable(i) && self.replicas[i].accepting_writes())
            .count();
        if remaining.count() < self.read_quorum || writable < self.write_quorum {
            return Err(ObjectError::PreconditionFailed(
                "group quarantine would violate page quorum".into(),
            ));
        }
        self.record_replica_membership_change(&members);
        self.quarantined_replicas.extend(members);
        Ok(())
    }

    pub fn set_replica_quarantine(
        &mut self,
        replica_index: usize,
        quarantined: bool,
    ) -> Result<(), ObjectError> {
        if replica_index >= self.replicas.len() {
            return Err(ObjectError::InvalidArgument(
                "replica index is out of range".to_string(),
            ));
        }
        if quarantined {
            let active_after = self
                .replicas
                .len()
                .saturating_sub(self.quarantined_replicas.len())
                .saturating_sub(self.disabled_chunk_endpoints.len())
                .saturating_sub(if self.quarantined_replicas.contains(&replica_index) {
                    0
                } else {
                    1
                });
            if active_after < self.write_quorum || active_after < self.read_quorum {
                return Err(ObjectError::PreconditionFailed(
                    "replica quarantine would violate page quorum".to_string(),
                ));
            }
            let writable_after = self
                .replicas
                .iter()
                .enumerate()
                .filter(|(index, replica)| {
                    *index != replica_index && self.replica_active(*index) && !replica.is_frozen()
                })
                .count();
            if writable_after < self.write_quorum {
                return Err(ObjectError::PreconditionFailed(
                    "replica quarantine would violate page write quorum".to_string(),
                ));
            }
            // AFTER THE PRECONDITIONS, NOT BEFORE. Quarantine stops both reads and
            // writes to this replica, so from here it is behind whatever happens next --
            // but a quarantine the quorum checks above REFUSED did not happen, and the
            // first version of this marked the replica stale anyway. An existing test
            // caught that, by failing a read it had always been able to serve.
            self.record_replica_membership_change(&BTreeSet::from([replica_index]));
            self.quarantined_replicas.insert(replica_index);
        } else {
            // Coming back does NOT clear the record: that is the moment this whole
            // mechanism exists for. `check_in_replica` is the way out.
            self.quarantined_replicas.remove(&replica_index);
        }
        Ok(())
    }
}

#[cfg(test)]
mod maintenance_freeze_tests {
    use super::*;

    #[test]
    fn batch_freeze_validates_every_member_before_changing_state() {
        let mut service = MatrixChunkService::new(64, 5, 3).unwrap();
        assert!(service.set_replicas_frozen(&[0, 5], true).is_err());
        assert!(service.set_replicas_frozen(&[0, 1, 2], true).is_err());
        assert!(service.frozen_replica_indices().is_empty());
        assert!(service.stale_replicas.is_empty());
        service.set_replicas_frozen(&[1, 0, 1], true).unwrap();
        service.set_replicas_frozen(&[0, 1], true).unwrap();
        assert!(service.set_replica_frozen(2, true).is_err());
        assert!(service.set_replicas_frozen(&[0, 5], false).is_err());
        assert_eq!(service.frozen_replica_indices(), vec![0, 1]);
        service.set_replicas_frozen(&[0, 1], false).unwrap();
        assert!(service.frozen_replica_indices().is_empty());
        assert_eq!(service.stale_replicas, BTreeSet::from([0, 1]));
    }

    #[test]
    fn quarantined_replica_cannot_supply_the_remaining_write_quorum() {
        let mut service = MatrixChunkService::new(64, 5, 3).unwrap();
        service.set_replica_quarantine(4, true).unwrap();
        assert!(service.set_replicas_frozen(&[0, 1], true).is_err());
        assert!(service.frozen_replica_indices().is_empty());
        assert_eq!(service.stale_replicas, BTreeSet::from([4]));
    }
}
