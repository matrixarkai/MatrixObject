// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
impl MatrixMetaService {
    pub fn plan_capacity_rebalance(
        &self,
        max_objects: usize,
        min_free_bytes: u64,
    ) -> PlacementCapacityRebalanceReport {
        self.plan_capacity_rebalance_after(max_objects, min_free_bytes, None)
    }

    pub(crate) fn plan_capacity_rebalance_after(
        &self,
        max_objects: usize,
        min_free_bytes: u64,
        marker: Option<&ObjectId>,
    ) -> PlacementCapacityRebalanceReport {
        let limit = if max_objects == 0 {
            usize::MAX
        } else {
            max_objects
        };
        let pressure_nodes: BTreeSet<String> = self
            .nodes
            .values()
            .filter(|node| {
                Self::is_data_service_node(node)
                    && node.online
                    && Self::node_effective_free_bytes(node) < min_free_bytes
            })
            .map(|node| node.node_id.clone())
            .collect();
        let mut report = PlacementCapacityRebalanceReport {
            pressure_node_count: pressure_nodes.len() as u64,
            ..PlacementCapacityRebalanceReport::default()
        };
        if pressure_nodes.is_empty() {
            Self::finalize_placement_capacity_rebalance_report(&mut report);
            return report;
        }
        // Reserve incoming bytes across the batch. Do not spend space released
        // by another move until that move has actually been committed.
        let mut budget_nodes = self.nodes.clone();
        for placement in self.placements.values() {
            if marker.is_some_and(|marker| &placement.object_id <= marker) {
                continue;
            }
            report.scanned_objects = report.scanned_objects.saturating_add(1);
            if self.object_manifests.get(&placement.object_id).is_some() {
                report.skipped_objects = report.skipped_objects.saturating_add(1);
                continue;
            }
            let Some(source_node_id) = placement
                .node_ids
                .iter()
                .find(|node_id| pressure_nodes.contains(*node_id))
                .cloned()
            else {
                continue;
            };
            if report.items.len() >= limit {
                report.skipped_objects = report.skipped_objects.saturating_add(1);
                report.has_more = true;
                continue;
            }
            match self.plan_capacity_rebalance_target(
                placement,
                &source_node_id,
                min_free_bytes,
                &budget_nodes,
            ) {
                Ok(plan) => {
                    let target = budget_nodes
                        .get_mut(&plan.target_node_id)
                        .expect("planned capacity target exists");
                    target.committed_bytes = target.committed_bytes.saturating_add(plan.length);
                    report.rebalance_objects = report.rebalance_objects.saturating_add(1);
                    report.bytes_to_rebalance =
                        report.bytes_to_rebalance.saturating_add(plan.length);
                    report.items.push(PlacementCapacityRebalanceItem {
                        plan,
                        pressure_node_id: source_node_id,
                    });
                }
                Err(err) => {
                    report.failed_rebalances = report.failed_rebalances.saturating_add(1);
                    report.errors.push(format!(
                        "{}/{}: {}",
                        placement.object_id.bucket, placement.object_id.key, err
                    ));
                }
            }
        }
        Self::finalize_placement_capacity_rebalance_report(&mut report);
        report
    }

    pub fn rebalance_capacity(
        &mut self,
        max_objects: usize,
        min_free_bytes: u64,
    ) -> PlacementCapacityRebalanceReport {
        let mut report = self.plan_capacity_rebalance(max_objects, min_free_bytes);
        let planned = report.items.clone();
        for item in planned {
            match self.commit_placement_migration_with_min_free(
                item.plan.clone(),
                &item.plan.plan_checksum,
                min_free_bytes,
            ) {
                Ok(placement) => {
                    report.rebalanced_objects = report.rebalanced_objects.saturating_add(1);
                    report.bytes_rebalanced =
                        report.bytes_rebalanced.saturating_add(placement.length);
                }
                Err(err) => {
                    report.failed_rebalances = report.failed_rebalances.saturating_add(1);
                    report.errors.push(format!(
                        "{}/{}: {}",
                        item.plan.object_id.bucket, item.plan.object_id.key, err
                    ));
                }
            }
        }
        Self::finalize_placement_capacity_rebalance_report(&mut report);
        report
    }

    pub fn prepare_capacity_rebalance_raft_entry(
        &self,
        max_objects: usize,
        min_free_bytes: u64,
    ) -> PreparedPlacementCapacityRebalance {
        let report = self.plan_capacity_rebalance(max_objects, min_free_bytes);
        let request_checksum =
            placement_capacity_rebalance_request_checksum(max_objects, min_free_bytes);
        let mut prepared = PreparedPlacementCapacityRebalance {
            max_objects,
            min_free_bytes,
            report,
            before_state_fingerprint: self.placement_state_fingerprint(),
            request_checksum,
            expected_previous_commit_index: self.placement_commit_index.saturating_sub(1),
            prepared_commit_index: self.placement_commit_index,
            raft_entry_checksum: String::new(),
        };
        prepared.raft_entry_checksum = prepared_placement_capacity_rebalance_checksum(&prepared);
        prepared
    }
}

#[cfg(test)]
mod capacity_blocker_tests {
    use super::*;

    #[test]
    fn blocked_capacity_work_stays_visible_until_a_target_is_available() {
        let mut meta = MatrixMetaService::new();
        meta.register_node(crate::test_fixtures::placement_node("a", "a", 100))
            .unwrap();
        let object_id = ObjectId::new("bucket", "large");
        let plan = meta
            .plan_object_placement(object_id.clone(), 80, 1)
            .unwrap();
        meta.commit_object_placement(
            ObjectPlacement {
                object_id,
                length: 80,
                node_ids: plan.node_ids,
                version: 1,
                group_bytes: Vec::new(),
                update_time_ms: 1,
            },
            &plan.plan_checksum,
        )
        .unwrap();
        let before = meta.placement_commit_index;
        let prepared = meta.prepare_capacity_rebalance_raft_entry(1, 30);
        for blocked in [prepared.report, meta.rebalance_capacity(1, 30)] {
            assert_eq!(blocked.failed_rebalances, 1);
            assert!(blocked.items.is_empty());
            assert!(blocked.rebalance_needed);
            assert!(!blocked.rebalance_can_apply);
            assert_eq!(
                blocked.rebalance_reason,
                "root_capacity_rebalance_plan_errors"
            );
        }
        assert_eq!(meta.placement_commit_index, before);
        meta.register_node(crate::test_fixtures::placement_node("b", "b", 200))
            .unwrap();
        let ready = meta.plan_capacity_rebalance(1, 30);
        assert!(ready.rebalance_can_apply);
        assert_eq!(ready.items.len(), 1);
        assert_eq!(meta.rebalance_capacity(1, 30).rebalanced_objects, 1);
        assert!(!meta.plan_capacity_rebalance(1, 30).rebalance_needed);
    }
}
