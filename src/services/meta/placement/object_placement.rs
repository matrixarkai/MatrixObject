// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
/// Per-request placement constraints. An empty preferred node means no preference.
/// A zero domain limit preserves the default best-effort spread.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PlacementConstraints {
    pub max_per_domain: u64,
    pub preferred_node: String,
    pub excluded_nodes: BTreeSet<String>,
}

impl PlacementConstraints {
    pub(crate) fn validate(&self) -> Result<(), ObjectError> {
        if self.excluded_nodes.len() > 1024 {
            return Err(ObjectError::InvalidArgument("too many excluded nodes".into()));
        }
        for id in &self.excluded_nodes {
            validate_node_id(id)?;
        }
        if !self.preferred_node.is_empty() {
            validate_node_id(&self.preferred_node)?;
            if self.excluded_nodes.contains(&self.preferred_node) {
                return Err(ObjectError::InvalidArgument("preferred node is excluded".into()));
            }
        }
        Ok(())
    }
}

impl MatrixMetaService {
    pub fn plan_object_placement(
        &self,
        object_id: ObjectId,
        length: u64,
        replica_count: usize,
    ) -> Result<PlacementPlan, ObjectError> {
        self.plan_constrained_placement(object_id, length, replica_count, &PlacementConstraints::default())
    }

    /// Prefer the requested node only when eligible. Exclusions and the domain
    /// cap are mandatory even when they prevent a full placement.
    pub fn plan_constrained_placement(
        &self,
        object_id: ObjectId,
        length: u64,
        replica_count: usize,
        constraints: &PlacementConstraints,
    ) -> Result<PlacementPlan, ObjectError> {
        constraints.validate()?;
        if replica_count == 0 {
            return Err(ObjectError::InvalidArgument(
                "root placement replica_count must be positive".to_string(),
            ));
        }
        let mut skipped_draining = 0u64;
        let mut skipped_offline = 0u64;
        let mut skipped_capacity = 0u64;
        let mut candidates = Vec::new();
        let previous = self.placements.get(&object_id);
        for node in self.nodes.values() {
            if !Self::is_data_service_node(node) || constraints.excluded_nodes.contains(&node.node_id) {
                continue;
            }
            if !node.online {
                skipped_offline = skipped_offline.saturating_add(1);
                continue;
            }
            if !Self::node_accepts_new_placement(node) {
                skipped_draining = skipped_draining.saturating_add(1);
                continue;
            }
            let previous_bytes = previous.map_or(0, |old| old.charged_bytes(&node.node_id));
            let projected = node
                .committed_bytes
                .saturating_sub(previous_bytes)
                .saturating_add(length);
            if projected > Self::node_effective_capacity_bytes(node) {
                skipped_capacity = skipped_capacity.saturating_add(1);
                continue;
            }
            candidates.push(node);
        }
        candidates.sort_by(|left, right| Self::compare_placement_target_nodes(left, right));
        if let Some(index) = candidates.iter().position(|n| n.node_id == constraints.preferred_node) {
            candidates[..=index].rotate_right(1);
        }
        let mut selected = Vec::new();
        let mut used_domains = BTreeMap::new();
        for node in &candidates {
            if selected.len() >= replica_count {
                break;
            }
            if constraints.max_per_domain != 0 && node.failure_domain.trim().is_empty() {
                continue;
            }
            if used_domains.insert(&node.failure_domain, 1u64).is_none() {
                selected.push(node.node_id.clone());
            }
        }
        for node in &candidates {
            if selected.len() >= replica_count {
                break;
            }
            let Some(count) = used_domains.get_mut(&node.failure_domain) else {
                continue;
            };
            if !selected.contains(&node.node_id)
                && (constraints.max_per_domain == 0 || *count < constraints.max_per_domain)
            {
                *count += 1;
                selected.push(node.node_id.clone());
            }
        }
        if selected.len() < replica_count {
            return Err(ObjectError::PreconditionFailed(
                "root placement could not satisfy replica count".to_string(),
            ));
        }
        let mut plan = PlacementPlan {
            object_id,
            length,
            node_ids: selected,
            skipped_draining,
            skipped_offline,
            skipped_capacity,
            plan_checksum: String::new(),
        };
        plan.plan_checksum = placement_plan_checksum(&plan);
        Ok(plan)
    }

    pub fn commit_object_placement(
        &mut self,
        placement: ObjectPlacement,
        expected_plan_checksum: &str,
    ) -> Result<ObjectPlacement, ObjectError> {
        if !placement.group_bytes.is_empty() {
            return Err(ObjectError::InvalidArgument("standalone placement cannot carry group charges".into()));
        }
        if self.object_manifests.get(&placement.object_id).is_some() {
            return Err(ObjectError::PreconditionFailed(
                "manifest-backed objects require atomic publication".into(),
            ));
        }
        let plan = PlacementPlan {
            object_id: placement.object_id.clone(),
            length: placement.length,
            node_ids: placement.node_ids.clone(),
            skipped_draining: 0,
            skipped_offline: 0,
            skipped_capacity: 0,
            plan_checksum: String::new(),
        };
        let mut normalized = plan;
        normalized.plan_checksum = placement_plan_checksum(&normalized);
        if normalized.plan_checksum != expected_plan_checksum {
            return Err(ObjectError::PreconditionFailed(
                "root placement plan checksum mismatch".to_string(),
            ));
        }
        let previous = self.placements.get(&placement.object_id).cloned();
        for node_id in &placement.node_ids {
            let node = self
                .nodes
                .get(node_id)
                .ok_or_else(|| ObjectError::NotFound("root placement node missing".to_string()))?;
            if !Self::node_accepts_new_placement(node) {
                return Err(ObjectError::PreconditionFailed(
                    "root placement node is not writable".to_string(),
                ));
            }
            let previous_bytes = previous.as_ref().map_or(0, |old| old.charged_bytes(node_id));
            if node
                .committed_bytes
                .saturating_sub(previous_bytes)
                .saturating_add(placement.length)
                > Self::node_effective_capacity_bytes(node)
            {
                return Err(ObjectError::PreconditionFailed(
                    "root placement node lacks capacity".to_string(),
                ));
            }
        }
        if let Some(previous) = previous {
            self.release_committed_bytes(&previous);
        }
        for node_id in &placement.node_ids {
            if let Some(node) = self.nodes.get_mut(node_id) {
                node.committed_bytes = node.committed_bytes.saturating_add(placement.length);
            }
        }
        self.placements
            .insert(placement.object_id.clone(), placement.clone());
        self.advance_commit_index();
        Ok(placement)
    }

    pub fn release_object_placement(
        &mut self,
        object_id: &ObjectId,
    ) -> Result<ObjectPlacement, ObjectError> {
        if self.object_manifests.get(object_id).is_some() {
            return Err(ObjectError::PreconditionFailed(
                "manifest-backed objects require atomic publication".into(),
            ));
        }
        let placement = self
            .placements
            .remove(object_id)
            .ok_or_else(|| ObjectError::NotFound("root placement missing".to_string()))?;
        self.release_committed_bytes(&placement);
        self.advance_commit_index();
        Ok(placement)
    }
}

#[cfg(test)]
mod constrained_placement_tests {
    use super::*;

    #[test]
    fn strict_domains_exclusions_and_local_preference_compose() {
        let mut meta = MatrixMetaService::new();
        for (id, domain) in [("a","east"),("b","east"),("c","west"),("d","east")] {
            meta.register_node(crate::test_fixtures::placement_node(id,domain,100)).unwrap();
        }
        let id = ObjectId::new("bucket","key");
        let mut policy = PlacementConstraints {
            preferred_node: "b".into(), excluded_nodes: ["a".into()].into(), max_per_domain: 1
        };
        let plan = meta.plan_constrained_placement(id.clone(),10,2,&policy).unwrap();
        assert_eq!(plan.node_ids, ["b","c"]);
        assert!(meta.plan_constrained_placement(id.clone(),10,3,&policy).is_err());
        policy.max_per_domain = 2;
        assert_eq!(meta.plan_constrained_placement(id.clone(),10,3,&policy).unwrap().node_ids,["b","c","d"]);
        meta.expire_nodes(&["b".into()]);
        assert_eq!(meta.plan_constrained_placement(id.clone(),10,2,&policy).unwrap().node_ids.len(),2);
        policy.excluded_nodes.insert("b".into());
        assert!(meta.plan_constrained_placement(id.clone(),10,1,&policy).is_err());
        assert_eq!(meta.plan_object_placement(id,10,3).unwrap().node_ids.len(),3);
    }
}
