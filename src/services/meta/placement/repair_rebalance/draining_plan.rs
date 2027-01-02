// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
impl MatrixMetaService {
    fn finalize_placement_repair_report(report: &mut PlacementRepairReport) {
        report.repair_needed = report.repair_objects > 0 || report.failed_repairs > 0;
        report.repair_can_apply =
            report.repair_needed && !report.has_more && report.failed_repairs == 0;
        report.repair_reason = if !report.repair_needed {
            "no_root_placement_repair_needed".to_string()
        } else if report.has_more {
            "root_placement_repair_plan_truncated".to_string()
        } else if report.failed_repairs > 0 {
            "root_placement_repair_plan_errors".to_string()
        } else {
            "root_placement_repair_ready".to_string()
        };
    }

    fn finalize_placement_capacity_rebalance_report(report: &mut PlacementCapacityRebalanceReport) {
        report.rebalance_needed = report.rebalance_objects > 0 || report.failed_rebalances > 0;
        report.rebalance_can_apply =
            report.rebalance_needed && !report.has_more && report.failed_rebalances == 0;
        report.rebalance_reason = if !report.rebalance_needed {
            "no_root_capacity_rebalance_needed".to_string()
        } else if report.has_more {
            "root_capacity_rebalance_plan_truncated".to_string()
        } else if report.failed_rebalances > 0 {
            "root_capacity_rebalance_plan_errors".to_string()
        } else {
            "root_capacity_rebalance_ready".to_string()
        };
    }

    pub fn plan_draining_placement_repairs(&self, max_objects: usize) -> PlacementRepairReport {
        self.plan_drain_batch(None, max_objects)
    }

    /// Scope maintenance to one draining node. Other draining members remain
    /// in place. Manifest groups must move through membership changes.
    pub fn plan_node_drain(
        &self,
        node_id: &str,
        max_objects: usize,
    ) -> Result<PlacementRepairReport, ObjectError> {
        self.plan_node_drains(&[node_id], max_objects)
    }

    /// Share one destination capacity budget across selected draining nodes.
    /// Plan at most one move per object in placement order. Replan after
    /// committing moves to evacuate additional replicas of the same object.
    pub fn plan_node_drains(
        &self,
        node_ids: &[&str],
        max_objects: usize,
    ) -> Result<PlacementRepairReport, ObjectError> {
        let scope: BTreeSet<_> = node_ids.iter().copied().collect();
        if scope.is_empty() {
            return Err(ObjectError::InvalidArgument("empty drain scope".into()));
        }
        for id in &scope {
            self.require_draining_node(id)?;
        }
        Ok(self.plan_drain_batch(Some(&scope), max_objects))
    }

    fn require_draining_node(&self, node_id: &str) -> Result<&PlacementNode, ObjectError> {
        validate_node_id(node_id)?;
        let node = self
            .nodes
            .get(node_id)
            .ok_or_else(|| ObjectError::NotFound("drain node missing".into()))?;
        if !node.draining || !Self::is_data_service_node(node) {
            return Err(ObjectError::PreconditionFailed(
                "expected a draining data node".into(),
            ));
        }
        Ok(node)
    }

    /// Validate final migrations and removal against a disposable snapshot.
    /// This reserves no capacity. Completion rechecks the live roster.
    pub fn preview_node_drain_completion(
        &self,
        node_ids: &[&str],
        completed: &[(PlacementMigrationPlan, String)],
    ) -> Result<Vec<ObjectPlacement>, ObjectError> {
        self.clone().apply_drain_completion(node_ids, completed)
    }

    /// Publish the last completed copies and retire their source nodes
    /// together. Pending charges, references or cancelled drains abort the
    /// entire update. Copy the payloads before calling this method.
    pub fn complete_node_drains(
        &mut self,
        node_ids: &[&str],
        completed: &[(PlacementMigrationPlan, String)],
    ) -> Result<Vec<ObjectPlacement>, ObjectError> {
        let mut draft = self.clone();
        let placements = draft.apply_drain_completion(node_ids, completed)?;
        *self = draft;
        Ok(placements)
    }

    fn apply_drain_completion(
        &mut self,
        node_ids: &[&str],
        completed: &[(PlacementMigrationPlan, String)],
    ) -> Result<Vec<ObjectPlacement>, ObjectError> {
        let mut placements = Vec::with_capacity(completed.len());
        for (plan, checksum) in completed {
            if !node_ids.contains(&plan.source_node_id.as_str()) {
                return Err(ObjectError::InvalidArgument(
                    "migration source outside drain scope".into(),
                ));
            }
            placements.push(self.commit_node_drain_migration(plan.clone(), checksum)?);
        }
        self.finish_node_drains(node_ids)?;
        Ok(placements)
    }

    /// Publish a set of completed copies together. Each checksum must be
    /// the one recorded when the caller started that copy. A stale plan,
    /// cancelled drain or capacity conflict leaves all placements unchanged.
    pub fn commit_node_drain_batch(
        &mut self,
        completed: &[(PlacementMigrationPlan, String)],
    ) -> Result<Vec<ObjectPlacement>, ObjectError> {
        if completed.is_empty() {
            return Ok(Vec::new());
        }
        let mut draft = self.clone();
        let mut placements = Vec::with_capacity(completed.len());
        for (plan, checksum) in completed {
            placements.push(draft.commit_node_drain_migration(plan.clone(), checksum)?);
        }
        *self = draft;
        Ok(placements)
    }

    /// Commit only after the caller has copied the data. A cancelled drain
    /// or changed placement invalidates this operation.
    pub fn commit_node_drain_migration(
        &mut self,
        plan: PlacementMigrationPlan,
        expected_plan_checksum: &str,
    ) -> Result<ObjectPlacement, ObjectError> {
        self.require_draining_node(&plan.source_node_id)?;
        self.commit_placement_migration(plan, expected_plan_checksum)
    }

    /// Retire a maintenance set in one placement commit. Validate every
    /// charge and reference, including zero-length placements, before removal.
    pub fn finish_node_drains(&mut self, node_ids: &[&str]) -> Result<usize, ObjectError> {
        let ids: BTreeSet<_> = node_ids.iter().copied().collect();
        if ids.is_empty() {
            return Err(ObjectError::InvalidArgument("empty drain scope".into()));
        }
        for id in &ids {
            if self.require_draining_node(id)?.committed_bytes != 0 {
                return Err(ObjectError::PreconditionFailed(format!(
                    "drain has outstanding charges for {id}"
                )));
            }
        }
        for placement in self.placements.values() {
            if let Some(id) = placement.node_ids.iter().find(|id| ids.contains(id.as_str())) {
                return Err(ObjectError::PreconditionFailed(format!(
                    "drain has outstanding placements for {id}"
                )));
            }
        }
        for &id in &ids {
            self.nodes.remove(id);
        }
        self.advance_commit_index();
        Ok(ids.len())
    }

    /// Recheck both accounting and the full placement roster at removal.
    pub fn finish_node_drain(
        &mut self,
        node_id: &str,
    ) -> Result<PlacementNodeRemoveReport, ObjectError> {
        if self.require_draining_node(node_id)?.committed_bytes != 0 {
            return Err(ObjectError::PreconditionFailed(
                "drain has outstanding charges".into(),
            ));
        }
        self.remove_node(node_id, false)
    }

    fn plan_drain_batch(
        &self,
        scope: Option<&BTreeSet<&str>>,
        max_objects: usize,
    ) -> PlacementRepairReport {
        let limit = if max_objects == 0 {
            usize::MAX
        } else {
            max_objects
        };
        let mut report = PlacementRepairReport::default();
        let mut reserved_bytes = BTreeMap::<String, u64>::new();
        for placement in self.placements.values() {
            report.scanned_objects = report.scanned_objects.saturating_add(1);
            let selected = scope.and_then(|ids| {
                placement.node_ids.iter().find(|id| ids.contains(id.as_str()))
            });
            if scope.is_some() && selected.is_none() {
                continue;
            }
            if self.object_manifests.get(&placement.object_id).is_some() {
                if scope.is_some() {
                    report.failed_repairs = report.failed_repairs.saturating_add(1);
                    if report.errors.len() < limit {
                        report.errors.push(format!(
                            "{}/{} requires a group membership change",
                            placement.object_id.bucket, placement.object_id.key
                        ));
                    }
                    continue;
                }
                report.skipped_objects = report.skipped_objects.saturating_add(1);
                continue;
            }
            let Some(source_node_id) = selected
                .cloned()
                .or_else(|| self.repair_source_for_placement(placement))
            else {
                continue;
            };
            if report.items.len() >= limit {
                report.skipped_objects = report.skipped_objects.saturating_add(1);
                report.has_more = true;
                continue;
            }
            match self.plan_repair_target_for_placement(placement, &source_node_id, &reserved_bytes)
            {
                Ok(plan) => {
                    let reserved = reserved_bytes
                        .entry(plan.target_node_id.clone())
                        .or_default();
                    *reserved = reserved.saturating_add(plan.length);
                    report.repair_objects = report.repair_objects.saturating_add(1);
                    report.bytes_to_repair = report.bytes_to_repair.saturating_add(plan.length);
                    report.items.push(PlacementRepairItem { plan });
                }
                Err(err) => {
                    report.failed_repairs = report.failed_repairs.saturating_add(1);
                    report.errors.push(format!(
                        "{}/{}: {}",
                        placement.object_id.bucket, placement.object_id.key, err
                    ));
                }
            }
        }
        Self::finalize_placement_repair_report(&mut report);
        report
    }

    pub fn repair_draining_placements(&mut self, max_objects: usize) -> PlacementRepairReport {
        let mut report = self.plan_draining_placement_repairs(max_objects);
        let planned = report.items.clone();
        for item in planned {
            match self.commit_placement_migration(item.plan.clone(), &item.plan.plan_checksum) {
                Ok(placement) => {
                    report.repaired_objects = report.repaired_objects.saturating_add(1);
                    report.bytes_repaired = report.bytes_repaired.saturating_add(placement.length);
                }
                Err(err) => {
                    report.failed_repairs = report.failed_repairs.saturating_add(1);
                    report.errors.push(format!(
                        "{}/{}: {}",
                        item.plan.object_id.bucket, item.plan.object_id.key, err
                    ));
                }
            }
        }
        report
    }

    pub fn prepare_draining_placement_repair_raft_entry(
        &self,
        max_objects: usize,
    ) -> PreparedPlacementRepair {
        let report = self.plan_draining_placement_repairs(max_objects);
        let request_checksum = placement_repair_request_checksum(max_objects);
        let mut prepared = PreparedPlacementRepair {
            max_objects,
            report,
            before_state_fingerprint: self.placement_state_fingerprint(),
            request_checksum,
            expected_previous_commit_index: self.placement_commit_index.saturating_sub(1),
            prepared_commit_index: self.placement_commit_index,
            raft_entry_checksum: String::new(),
        };
        prepared.raft_entry_checksum = prepared_placement_repair_checksum(&prepared);
        prepared
    }
}

#[cfg(test)]
mod node_drain_tests {
    use super::*;

    #[test]
    fn scoped_drains_share_destination_capacity_and_exclude_other_sources() {
        let mut meta = MatrixMetaService::new();
        for id in ["a", "b", "c"] {
            meta.register_node(crate::test_fixtures::placement_node(id, id, 100))
                .unwrap();
            let object_id = ObjectId::new("bucket", id);
            let plan = meta.plan_object_placement(object_id.clone(), 60, 1).unwrap();
            meta.commit_object_placement(
                ObjectPlacement {
                    object_id,
                    length: 60,
                    node_ids: plan.node_ids,
                    version: 1,
                    group_bytes: Vec::new(),
                    update_time_ms: 1,
                },
                &plan.plan_checksum,
            )
            .unwrap();
            meta.heartbeat_node(id, 60, 100, true, true, 2).unwrap();
        }
        meta.register_node(crate::test_fixtures::placement_node("d", "d", 100))
            .unwrap();
        assert!(meta.plan_node_drains(&[], 0).is_err());
        assert!(meta.plan_node_drains(&["b", "d"], 0).is_err());
        assert!(meta.plan_node_drains(&["b", "missing"], 0).is_err());
        let report = meta.plan_node_drains(&["c", "b", "c"], 0).unwrap();
        assert_eq!(report.items.len(), 1);
        assert_eq!(report.items[0].plan.source_node_id, "b");
        assert_eq!(report.items[0].plan.target_node_id, "d");
        assert_eq!(report.failed_repairs, 1);
        assert!(!report.repair_can_apply);
        assert_eq!(meta.nodes["d"].committed_bytes, 0);
        let limited = meta.plan_node_drains(&["b", "c"], 1).unwrap();
        assert!(limited.has_more);
        assert_eq!(limited.failed_repairs, 0);
    }

    #[test]
    fn scoped_drain_reports_manifest_membership_work_without_moving_it() {
        let (mut meta, create, _) = crate::test_fixtures::manifest_publication_fixture();
        create.apply(&mut meta).unwrap();
        meta.heartbeat_node("group-a", 4, 1000, true, true, 30).unwrap();
        let report = meta.plan_node_drain("group-a", 1).unwrap();
        assert!(report.repair_needed);
        assert!(!report.repair_can_apply);
        assert_eq!(report.failed_repairs, 1);
        assert_eq!(report.errors.len(), 1);
        assert!(report.items.is_empty());
        assert!(meta.finish_node_drain("group-a").is_err());
        let preview = meta.preview_node_removal("group-a").unwrap();
        assert_eq!(preview.referencing_object_count, 1);
        assert_eq!(preview.referencing_bytes, 4);
        assert_eq!(meta.nodes["group-a"].committed_bytes, 4);
    }

    #[test]
    fn scoped_drain_rechecks_cancellation_and_zero_length_references() {
        let mut meta = MatrixMetaService::new();
        for name in ["a", "b"] {
            meta.register_node(crate::test_fixtures::placement_node(name, name, 100))
                .unwrap();
        }
        for (key, length) in [("data", 10), ("empty", 0)] {
            let object_id = ObjectId::new("bucket", key);
            let plan = meta
                .plan_object_placement(object_id.clone(), length, 2)
                .unwrap();
            meta.commit_object_placement(
                ObjectPlacement {
                    object_id,
                    length,
                    node_ids: plan.node_ids,
                    version: 1,
                    group_bytes: Vec::new(),
                    update_time_ms: 1,
                },
                &plan.plan_checksum,
            )
            .unwrap();
        }
        meta.register_node(crate::test_fixtures::placement_node("c", "c", 100))
            .unwrap();
        assert!(meta.plan_node_drain("b", 1).is_err());
        let before = meta.placement_commit_index;
        let preview = meta.preview_node_removal("b").unwrap();
        assert_eq!(preview.node_count, 3);
        assert_eq!(preview.referencing_object_count, 2);
        assert_eq!(preview.referencing_bytes, 10);
        assert!(!preview.removed && !preview.force);
        assert_eq!(meta.placement_commit_index, before);
        assert!(meta.remove_node("b", false).is_err());
        for id in ["a", "b"] {
            meta.heartbeat_node(id, 10, 100, true, true, 2).unwrap();
        }
        let batch = meta.plan_node_drain("b", 1).unwrap();
        assert!(batch.has_more);
        assert_eq!(batch.items.len(), 1);
        let plan = batch.items[0].plan.clone();
        assert_eq!(plan.source_node_id, "b");
        assert!(meta.finish_node_drain("b").is_err());
        meta.heartbeat_node("b", 10, 100, false, true, 3).unwrap();
        assert!(meta
            .commit_node_drain_migration(plan.clone(), &plan.plan_checksum)
            .is_err());
        meta.heartbeat_node("b", 10, 100, true, true, 4).unwrap();
        let complete = meta.plan_node_drain("b", 0).unwrap();
        let mut copies: Vec<_> = complete.items.into_iter().map(|item| {
            let checksum = item.plan.plan_checksum.clone();
            (item.plan, checksum)
        }).collect();
        assert_eq!(copies.len(), 2);
        let before = meta.placement_state_fingerprint();
        let checksum = std::mem::take(&mut copies[1].1);
        assert!(meta.commit_node_drain_batch(&copies).is_err());
        assert_eq!(meta.placement_state_fingerprint(), before);
        copies[1].1 = checksum;
        assert!(meta.preview_node_drain_completion(&["b"], &copies[..1]).is_err());
        let preview = meta.preview_node_drain_completion(&["b"], &copies).unwrap();
        assert_eq!(preview.len(), 2);
        assert_eq!(meta.placement_state_fingerprint(), before);
        let mut cancelled = meta.clone();
        cancelled.heartbeat_node("b", 10, 100, false, true, 5).unwrap();
        assert!(cancelled.complete_node_drains(&["b"], &copies).is_err());
        assert!(meta.complete_node_drains(&["a"], &copies).is_err());
        assert!(meta.complete_node_drains(&["b"], &copies[..1]).is_err());
        assert_eq!(meta.placement_state_fingerprint(), before);
        let mut retired = meta.clone();
        assert_eq!(
            retired.complete_node_drains(&["b"], &copies).unwrap().len(),
            2
        );
        assert!(!retired.nodes.contains_key("b"));
        assert_eq!(retired.nodes["c"].committed_bytes, 10);
        let mut grouped = meta.clone();
        assert_eq!(grouped.commit_node_drain_batch(&copies).unwrap().len(), 2);
        assert!(grouped.finish_node_drain("b").unwrap().removed);
        for _ in 0..2 {
            let batch = meta.plan_node_drain("b", 1).unwrap();
            let plan = &batch.items[0].plan;
            assert!(meta.finish_node_drain("b").is_err());
            assert!(meta.finish_node_drains(&["b"]).is_err());
            meta.commit_node_drain_migration(plan.clone(), &plan.plan_checksum)
                .unwrap();
        }
        let ready = meta.preview_node_removal("b").unwrap();
        assert_eq!(ready.referencing_object_count, 0);
        assert_eq!(ready.referencing_bytes, 0);
        assert!(meta.finish_node_drain("b").unwrap().removed);
        assert!(meta.preview_node_removal("b").is_err());
        assert_eq!(meta.nodes["a"].committed_bytes, 10);
        assert_eq!(meta.nodes["c"].committed_bytes, 10);
    }

    #[test]
    fn grouped_retirement_rechecks_references_and_commits_once() {
        let mut meta = MatrixMetaService::new();
        for id in ["a", "b", "c"] {
            meta.register_node(crate::test_fixtures::placement_node(id, id, 100))
                .unwrap();
            meta.heartbeat_node(id, 0, 100, id != "c", true, 2).unwrap();
        }
        let before = meta.placement_commit_index;
        assert!(meta.finish_node_drains(&[]).is_err());
        assert!(meta.finish_node_drains(&["a", "missing"]).is_err());
        assert!(meta.finish_node_drains(&["a", "c"]).is_err());
        assert_eq!(meta.nodes.len(), 3);
        assert_eq!(meta.placement_commit_index, before);
        assert_eq!(meta.finish_node_drains(&["b", "a", "b"]).unwrap(), 2);
        assert_eq!(meta.placement_commit_index, before + 1);
        assert_eq!(meta.nodes.len(), 1);
        assert!(meta.nodes.contains_key("c"));
    }
}
