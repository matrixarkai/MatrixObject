// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
impl MatrixMetaService {
    pub fn plan_placement_migration(
        &self,
        object_id: &ObjectId,
        source_node_id: &str,
        target_node_id: &str,
    ) -> Result<PlacementMigrationPlan, ObjectError> {
        validate_node_id(source_node_id)?;
        validate_node_id(target_node_id)?;
        if source_node_id == target_node_id {
            return Err(ObjectError::InvalidArgument(
                "root placement migration source and target must differ".to_string(),
            ));
        }
        let placement = self.object_placement(object_id)?;
        // Extents name their data group. Changing that name here would leave their pages behind.
        if self.object_manifests.get(object_id).is_some() {
            return Err(ObjectError::PreconditionFailed(
                "manifest data groups require chunk membership changes".into(),
            ));
        }
        if !placement.node_ids.iter().any(|node| node == source_node_id) {
            return Err(ObjectError::PreconditionFailed(
                "root placement migration source is not a current replica".to_string(),
            ));
        }
        if placement.node_ids.iter().any(|node| node == target_node_id) {
            return Err(ObjectError::PreconditionFailed(
                "root placement migration target is already a current replica".to_string(),
            ));
        }
        self.require_online_copy(&placement)?;
        let source = self.nodes.get(source_node_id).ok_or_else(|| {
            ObjectError::NotFound("root placement migration source missing".to_string())
        })?;
        let target = self.nodes.get(target_node_id).ok_or_else(|| {
            ObjectError::NotFound("root placement migration target missing".to_string())
        })?;
        if !Self::node_accepts_new_placement(target) {
            return Err(ObjectError::PreconditionFailed(
                "root placement migration target is not writable".to_string(),
            ));
        }
        if target.committed_bytes.saturating_add(placement.length)
            > Self::node_effective_capacity_bytes(target)
        {
            return Err(ObjectError::PreconditionFailed(
                "root placement migration target lacks capacity".to_string(),
            ));
        }
        let reason = if source.draining {
            "draining".to_string()
        } else if !source.online {
            "offline".to_string()
        } else if source.committed_bytes > source.capacity_bytes {
            "capacity".to_string()
        } else {
            "manual".to_string()
        };
        let mut after_node_ids = placement.node_ids.clone();
        if let Some(index) = after_node_ids
            .iter()
            .position(|node| node == source_node_id)
        {
            after_node_ids[index] = target_node_id.to_string();
        }
        let mut plan = PlacementMigrationPlan {
            object_id: placement.object_id.clone(),
            version: placement.version,
            length: placement.length,
            source_node_id: source_node_id.to_string(),
            target_node_id: target_node_id.to_string(),
            before_node_ids: placement.node_ids.clone(),
            after_node_ids,
            reason,
            plan_checksum: String::new(),
        };
        plan.plan_checksum = placement_migration_plan_checksum(&plan);
        Ok(plan)
    }

    pub fn commit_placement_migration(
        &mut self,
        plan: PlacementMigrationPlan,
        expected_plan_checksum: &str,
    ) -> Result<ObjectPlacement, ObjectError> {
        self.commit_placement_migration_with_min_free(plan, expected_plan_checksum, 0)
    }

    pub fn commit_placement_migration_with_min_free(
        &mut self,
        plan: PlacementMigrationPlan,
        expected_plan_checksum: &str,
        min_free_bytes: u64,
    ) -> Result<ObjectPlacement, ObjectError> {
        if plan.plan_checksum != expected_plan_checksum
            || placement_migration_plan_checksum(&plan) != expected_plan_checksum
        {
            return Err(ObjectError::PreconditionFailed(
                "root placement migration plan checksum mismatch".to_string(),
            ));
        }
        let current = self.object_placement(&plan.object_id)?;
        self.require_online_copy(&current)?;
        if self.object_manifests.get(&plan.object_id).is_some() {
            return Err(ObjectError::PreconditionFailed(
                "manifest data groups require chunk membership changes".into(),
            ));
        }
        if current.version != plan.version
            || current.length != plan.length
            || current.node_ids != plan.before_node_ids
        {
            return Err(ObjectError::PreconditionFailed(
                "root placement migration object fence mismatch".to_string(),
            ));
        }
        if plan.after_node_ids.len() != plan.before_node_ids.len()
            || !plan
                .before_node_ids
                .iter()
                .any(|node| node == &plan.source_node_id)
            || plan
                .before_node_ids
                .iter()
                .any(|node| node == &plan.target_node_id)
            || plan
                .before_node_ids
                .iter()
                .zip(&plan.after_node_ids)
                .any(|(before, after)| {
                    let expected = if before == &plan.source_node_id {
                        &plan.target_node_id
                    } else {
                        before
                    };
                    after != expected
                })
            || plan.after_node_ids.iter().collect::<BTreeSet<_>>().len()
                != plan.after_node_ids.len()
        {
            return Err(ObjectError::PreconditionFailed(
                "root placement migration replica set is invalid".to_string(),
            ));
        }
        if !self.nodes.contains_key(&plan.source_node_id) {
            return Err(ObjectError::NotFound(
                "root placement migration source missing".to_string(),
            ));
        }
        let target = self.nodes.get(&plan.target_node_id).ok_or_else(|| {
            ObjectError::NotFound("root placement migration target missing".to_string())
        })?;
        if !Self::node_accepts_new_placement(target) {
            return Err(ObjectError::PreconditionFailed(
                "root placement migration target is not writable".to_string(),
            ));
        }
        if target.committed_bytes.saturating_add(plan.length)
            > Self::node_effective_capacity_bytes(target)
        {
            return Err(ObjectError::PreconditionFailed(
                "root placement migration target lacks capacity".to_string(),
            ));
        }
        if min_free_bytes > 0
            && Self::node_effective_free_bytes(target) < plan.length.saturating_add(min_free_bytes)
        {
            return Err(ObjectError::PreconditionFailed(
                "root placement migration target lacks capacity floor".to_string(),
            ));
        }
        if !current
            .node_ids
            .iter()
            .any(|node| node == &plan.source_node_id)
            || current
                .node_ids
                .iter()
                .any(|node| node == &plan.target_node_id)
        {
            return Err(ObjectError::PreconditionFailed(
                "root placement migration replica set fence mismatch".to_string(),
            ));
        }
        self.release_committed_bytes(&current);
        let migrated = ObjectPlacement {
            object_id: current.object_id.clone(),
            version: current.version,
            length: current.length,
            node_ids: plan.after_node_ids,
            group_bytes: Vec::new(),
            update_time_ms: current.update_time_ms,
        };
        for node_id in &migrated.node_ids {
            if let Some(node) = self.nodes.get_mut(node_id) {
                node.committed_bytes = node.committed_bytes.saturating_add(migrated.length);
            }
        }
        self.placements
            .insert(migrated.object_id.clone(), migrated.clone());
        self.advance_commit_index();
        Ok(migrated)
    }
}

#[cfg(test)]
mod placement_migration_tests {
    use super::*;
    use crate::test_fixtures::placement_node;

    #[test]
    fn migration_preserves_replica_order_and_accounting() {
        let mut service = MatrixMetaService::new();
        let members = ["node-a", "node-b", "node-c", "node-d"];
        for member in members {
            let mut node = placement_node(member, member, 1000);
            node.chunk_health.accepting_writes = true;
            node.chunk_health.raft_writable = true;
            service.register_node(node).unwrap();
        }
        let object_id = ObjectId::new("migration", "object");
        let placement = service
            .plan_object_placement(object_id.clone(), 10, 3)
            .unwrap();
        let current = service
            .commit_object_placement(
                ObjectPlacement {
                    object_id: object_id.clone(),
                    version: 1,
                    length: placement.length,
                    node_ids: placement.node_ids,
                    group_bytes: Vec::new(),
                    update_time_ms: 1,
                },
                &placement.plan_checksum,
            )
            .unwrap();
        let source = &current.node_ids[1];
        let target = members
            .into_iter()
            .find(|member| current.node_ids.iter().all(|node| node != *member))
            .unwrap();
        service.nodes.get_mut(source).unwrap().draining = true;
        let plan = service
            .plan_placement_migration(&object_id, source, target)
            .unwrap();
        assert_eq!(plan.reason, "draining");
        let mut reordered = plan.clone();
        reordered.after_node_ids.swap(0, 2);
        reordered.plan_checksum = placement_migration_plan_checksum(&reordered);
        let checksum = reordered.plan_checksum.clone();
        assert!(service
            .commit_placement_migration(reordered, &checksum)
            .is_err());
        assert_eq!(service.object_placement(&object_id).unwrap(), current);

        let checksum = plan.plan_checksum.clone();
        let updated = service.commit_placement_migration(plan, &checksum).unwrap();
        assert_eq!(
            updated.node_ids,
            [current.node_ids[0].as_str(), target, current.node_ids[2].as_str()]
        );
        assert_eq!(service.nodes[source].committed_bytes, 0);
        for member in &updated.node_ids {
            assert_eq!(service.nodes[member].committed_bytes, current.length);
        }
    }

    #[test]
    fn loss_of_last_source_blocks_replacement_until_recovery() {
        let mut meta = MatrixMetaService::new();
        for member in ["a", "b", "c"] {
            meta.register_node(placement_node(member, member, 1000))
                .unwrap();
        }
        let id = ObjectId::new("bucket", "lost");
        let plan = meta.plan_object_placement(id.clone(), 10, 2).unwrap();
        let original = meta
            .commit_object_placement(
                ObjectPlacement {
                    object_id: id.clone(),
                    version: 1,
                    length: 10,
                    node_ids: plan.node_ids,
                    group_bytes: Vec::new(),
                    update_time_ms: 1,
                },
                &plan.plan_checksum,
            )
            .unwrap();
        let target = ["a", "b", "c"]
            .into_iter()
            .find(|n| !original.node_ids.iter().any(|id| id.as_str() == *n))
            .unwrap();
        let old = meta
            .plan_placement_migration(&id, &original.node_ids[0], target)
            .unwrap();
        meta.expire_nodes(&original.node_ids);
        assert!(meta
            .commit_placement_migration(old.clone(), &old.plan_checksum)
            .is_err());
        assert!(meta
            .plan_placement_migration(&id, &original.node_ids[0], target)
            .is_err());
        for report in [
            meta.repair_draining_placements(1),
            meta.repair_unhealthy_placements(None, 1, 2, 0, 0).unwrap(),
        ] {
            assert_eq!(report.failed_repairs, 1);
            assert_eq!(report.repaired_objects, 0);
            assert!(report.repair_needed);
            assert!(!report.repair_can_apply);
        }
        assert_eq!(meta.object_placement(&id).unwrap(), original);
        assert_eq!(meta.nodes[target].committed_bytes, 0);
        meta.heartbeat_node(&original.node_ids[1], 10, 1000, true, true, 2)
            .unwrap();
        let prepared = meta
            .prepare_unhealthy_placement_repair_raft_entry(None, 1, 2, 0, 0)
            .unwrap();
        let report = meta
            .apply_prepared_unhealthy_placement_repair(prepared)
            .unwrap();
        assert_eq!(report.repaired_objects, 1);
        assert_eq!(meta.nodes[target].committed_bytes, 10);
        assert_eq!(
            meta.object_placement(&id).unwrap().node_ids[1],
            original.node_ids[1]
        );
    }
}
