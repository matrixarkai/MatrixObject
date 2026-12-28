// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
const UNHEALTHY_REPAIR_PRIORITY_LOOKAHEAD: usize = 8;

impl MatrixMetaService {
    pub fn plan_unhealthy_placement_repairs(
        &self,
        marker: Option<&ObjectId>,
        max_objects: usize,
        expected_replica_count: usize,
        min_free_bytes: u64,
        max_payload_bytes: u64,
    ) -> Result<PlacementRepairReport, ObjectError> {
        let repair_limit = if max_objects == 0 {
            usize::MAX
        } else {
            max_objects
        };
        let scan_limit = if max_objects == 0 {
            0
        } else {
            max_objects.saturating_mul(UNHEALTHY_REPAIR_PRIORITY_LOOKAHEAD)
        };
        let mut health = self.audit_placement_health(
            marker,
            scan_limit,
            expected_replica_count,
            min_free_bytes,
            true,
            max_payload_bytes,
        )?;
        let mut skipped_manifests = 0u64;
        health.items.retain(|item| {
            let repairable = self
                .object_manifests
                .get(&item.placement.object_id)
                .is_none();
            if !repairable {
                skipped_manifests = skipped_manifests.saturating_add(1);
            }
            repairable
        });
        health.items.sort_by(|left, right| {
            Self::compare_health_repair_priority(left, right, expected_replica_count)
        });
        let mut report = PlacementRepairReport {
            marker: marker.cloned(),
            next_marker: health.next_marker,
            has_more: health.has_more,
            scanned_objects: health.scanned_objects,
            skipped_objects: health.skipped_objects.saturating_add(skipped_manifests),
            ..PlacementRepairReport::default()
        };
        let mut reserved_bytes = BTreeMap::<String, u64>::new();
        // A failed target search consumes scan budget, but leaves a repair
        // slot for the next candidate in this bounded priority window.
        let mut candidates = health.items.into_iter();
        while report.items.len() < repair_limit {
            let Some(item) = candidates.next() else { break };
            match self.plan_health_repair_for_item(
                &item,
                expected_replica_count,
                min_free_bytes,
                &reserved_bytes,
            ) {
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
                        item.placement.object_id.bucket, item.placement.object_id.key, err
                    ));
                }
            }
        }
        if candidates.len() > 0 {
            report.has_more = true;
            report.next_marker = marker.cloned();
            report.skipped_objects = report
                .skipped_objects
                .saturating_add(candidates.len() as u64);
        }
        Self::finalize_placement_repair_report(&mut report);
        Ok(report)
    }

    pub fn repair_unhealthy_placements(
        &mut self,
        marker: Option<&ObjectId>,
        max_objects: usize,
        expected_replica_count: usize,
        min_free_bytes: u64,
        max_payload_bytes: u64,
    ) -> Result<PlacementRepairReport, ObjectError> {
        let mut report = self.plan_unhealthy_placement_repairs(
            marker,
            max_objects,
            expected_replica_count,
            min_free_bytes,
            max_payload_bytes,
        )?;
        let planned = report.items.clone();
        for item in planned {
            match self.commit_placement_health_repair(item.plan.clone(), &item.plan.plan_checksum) {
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
        Ok(report)
    }

    pub fn prepare_unhealthy_placement_repair_raft_entry(
        &self,
        marker: Option<&ObjectId>,
        max_objects: usize,
        expected_replica_count: usize,
        min_free_bytes: u64,
        max_payload_bytes: u64,
    ) -> Result<PreparedUnhealthyPlacementRepair, ObjectError> {
        let report = self.plan_unhealthy_placement_repairs(
            marker,
            max_objects,
            expected_replica_count,
            min_free_bytes,
            max_payload_bytes,
        )?;
        let request_checksum = unhealthy_placement_repair_request_checksum(
            marker,
            max_objects,
            expected_replica_count,
            min_free_bytes,
            max_payload_bytes,
        );
        let mut prepared = PreparedUnhealthyPlacementRepair {
            marker: marker.cloned(),
            max_objects,
            expected_replica_count,
            min_free_bytes,
            max_payload_bytes,
            report,
            before_state_fingerprint: self.placement_state_fingerprint(),
            request_checksum,
            expected_previous_commit_index: self.placement_commit_index.saturating_sub(1),
            prepared_commit_index: self.placement_commit_index,
            raft_entry_checksum: String::new(),
        };
        prepared.raft_entry_checksum = prepared_unhealthy_placement_repair_checksum(&prepared);
        Ok(prepared)
    }
}

#[cfg(test)]
mod repair_window_tests {
    use super::*;

    #[test]
    fn blocked_placement_does_not_starve_smaller_repairs() {
        let mut meta = MatrixMetaService::new();
        meta.register_node(crate::test_fixtures::placement_node("a", "east", 1000))
            .unwrap();
        for (key, length) in [("large", 100), ("small", 5)] {
            let id = ObjectId::new("bucket", key);
            let plan = meta.plan_object_placement(id.clone(), length, 1).unwrap();
            let placement = ObjectPlacement {
                object_id: id,
                version: 1,
                length,
                node_ids: plan.node_ids,
                group_bytes: Vec::new(),
                update_time_ms: 1,
            };
            meta.commit_object_placement(placement, &plan.plan_checksum)
                .unwrap();
        }
        meta.register_node(crate::test_fixtures::placement_node("b", "west", 10))
            .unwrap();
        let prepared = meta
            .prepare_unhealthy_placement_repair_raft_entry(None, 1, 2, 0, 0)
            .unwrap();
        assert_eq!(prepared.report.failed_repairs, 1);
        assert_eq!(prepared.report.repair_objects, 1);
        assert_eq!(prepared.report.bytes_to_repair, 5);
        assert!(!prepared.report.has_more);
        let applied = meta
            .apply_prepared_unhealthy_placement_repair(prepared)
            .unwrap();
        assert_eq!(applied.repaired_objects, 1);
        let remaining = meta
            .plan_unhealthy_placement_repairs(None, 1, 2, 0, 0)
            .unwrap();
        assert_eq!(remaining.failed_repairs, 1);
        assert_eq!(remaining.repair_objects, 0);
        assert!(!remaining.has_more);
    }
}
