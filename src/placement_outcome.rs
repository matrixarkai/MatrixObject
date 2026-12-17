// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Binary outcomes for the metaserver placement API.
use crate::object_manifest::{ManifestOutcome, ObjectManifest};
use crate::{MatrixMetaService, ObjectError, ObjectId, ObjectPlacement, PlacementNode};
use prost::Message;
use std::collections::BTreeSet;
pub const PLACEMENT_OUTCOME_MAGIC: &[u8; 4] = b"MOMP";
const LIMIT: usize = 8 * 1024 * 1024;
#[derive(Clone, PartialEq, Message)]
pub struct NodeUsage {
    #[prost(string, tag = "1")]
    pub node_id: String,
    #[prost(uint64, tag = "2")]
    pub used_bytes: u64,
    #[prost(uint64, tag = "3")]
    pub capacity_bytes: u64,
    #[prost(uint64, tag = "4")]
    pub committed_bytes: u64,
    #[prost(bool, tag = "5")]
    pub draining: bool,
    #[prost(bool, tag = "6")]
    pub online: bool,
    #[prost(uint64, tag = "7")]
    pub last_heartbeat_ms: u64,
}
impl NodeUsage {
    fn from_node(n: &PlacementNode) -> Self {
        Self {
            node_id: n.node_id.clone(),
            used_bytes: n.used_bytes,
            capacity_bytes: n.capacity_bytes,
            committed_bytes: n.committed_bytes,
            draining: n.draining,
            online: n.online,
            last_heartbeat_ms: n.last_heartbeat_ms,
        }
    }
}
#[derive(Clone, PartialEq, Message)]
pub struct PlacementValue {
    #[prost(string, tag = "1")]
    pub bucket: String,
    #[prost(string, tag = "2")]
    pub key: String,
    #[prost(uint64, tag = "3")]
    pub version: u64,
    #[prost(uint64, tag = "4")]
    pub length: u64,
    #[prost(string, repeated, tag = "5")]
    pub node_ids: Vec<String>,
    #[prost(uint64, tag = "6")]
    pub update_time_ms: u64,
    /// Aligned with `node_ids`; empty keeps the older full-length charge.
    #[prost(uint64, repeated, tag = "7")]
    pub group_bytes: Vec<u64>,
}
impl PlacementValue {
    fn from_value(v: &ObjectPlacement) -> Self {
        Self {
            bucket: v.object_id.bucket.to_string(),
            key: v.object_id.key.to_string(),
            version: v.version,
            length: v.length,
            node_ids: v.node_ids.clone(),
            update_time_ms: v.update_time_ms,
            group_bytes: v.group_bytes.clone(),
        }
    }
    fn id(&self) -> ObjectId {
        ObjectId::new(self.bucket.clone(), self.key.clone())
    }
    fn value(&self) -> ObjectPlacement {
        ObjectPlacement {
            object_id: self.id(),
            version: self.version,
            length: self.length,
            node_ids: self.node_ids.clone(),
            group_bytes: self.group_bytes.clone(),
            update_time_ms: self.update_time_ms,
        }
    }

    fn charges(&self) -> std::collections::BTreeMap<&str, u64> {
        self.node_ids
            .iter()
            .enumerate()
            .map(|(index, id)| {
                (id.as_str(), self.group_bytes.get(index).copied().unwrap_or(self.length))
            })
            .collect()
    }
}
#[derive(Clone, PartialEq, Message)]
pub struct NodeChange {
    #[prost(message, optional, tag = "1")]
    pub before: Option<NodeUsage>,
    #[prost(message, optional, tag = "2")]
    pub after: Option<NodeUsage>,
}
#[derive(Clone, PartialEq, Message)]
pub struct PlacementChange {
    #[prost(message, optional, tag = "1")]
    pub before: Option<PlacementValue>,
    #[prost(message, optional, tag = "2")]
    pub after: Option<PlacementValue>,
}
/// One voter's declared feature bits.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct FeatureDeclaration {
    #[prost(uint64, tag = "1")]
    pub voter: u64,
    #[prost(uint64, tag = "2")]
    pub bits: u64,
}
/// The cluster feature set as it is carried by an outcome.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct FeatureTable {
    #[prost(uint64, tag = "1")]
    pub raised: u64,
    /// Ordered by voter id, one entry per voter.
    #[prost(message, repeated, tag = "2")]
    pub declared: Vec<FeatureDeclaration>,
}
impl FeatureTable {
    pub(crate) fn from_features(features: &crate::cluster_features::ClusterFeatures) -> Self {
        Self {
            raised: features.raised,
            declared: features.declared.iter().map(|(voter, bits)| FeatureDeclaration { voter: *voter, bits: *bits }).collect(),
        }
    }
    pub(crate) fn to_features(&self) -> Result<crate::cluster_features::ClusterFeatures, ObjectError> {
        let mut declared = std::collections::BTreeMap::new();
        for entry in &self.declared {
            if declared.insert(entry.voter, entry.bits).is_some() {
                return Err(invalid("feature table repeats a voter"));
            }
        }
        let features = crate::cluster_features::ClusterFeatures { raised: self.raised, declared };
        features.validate()?;
        Ok(features)
    }
}
/// A change of the cluster feature set: either one voter declares its bits, or the raised bits
/// grow. Applied only against exactly the set it was decided from.
#[derive(Clone, PartialEq, Message)]
pub struct FeaturesChange {
    #[prost(message, optional, tag = "1")]
    pub before: Option<FeatureTable>,
    #[prost(message, optional, tag = "2")]
    pub after: Option<FeatureTable>,
}
impl FeaturesChange {
    fn validate(&self) -> Result<(), ObjectError> {
        let before = self.before.as_ref().ok_or_else(|| invalid("feature change lacks its prior set"))?.to_features()?;
        let after = self.after.as_ref().ok_or_else(|| invalid("feature change lacks its resulting set"))?.to_features()?;
        let raised_changed = after.raised != before.raised;
        let declared_changed = after.declared != before.declared;
        // a bit never goes down, and this build refuses a bit it cannot read itself
        if after.raised & before.raised != before.raised
            || after.raised & !crate::cluster_features::SUPPORTED_FEATURES != 0
            || raised_changed == declared_changed
        {
            return Err(invalid("invalid cluster feature change"));
        }
        if declared_changed {
            // exactly one voter is added or changed, none is removed
            let changed = after.declared.iter().filter(|(voter, bits)| before.declared.get(voter) != Some(bits)).count();
            if changed != 1 || before.declared.keys().any(|voter| !after.declared.contains_key(voter)) {
                return Err(invalid("a feature change declares one voter at a time"));
            }
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Message)]
pub struct PlacementOutcome {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(uint64, tag = "2")]
    pub before_index: u64,
    #[prost(uint64, tag = "3")]
    pub after_index: u64,
    #[prost(message, repeated, tag = "4")]
    pub nodes: Vec<NodeChange>,
    #[prost(message, repeated, tag = "5")]
    pub placements: Vec<PlacementChange>,
    #[prost(message, optional, tag = "6")]
    pub manifest: Option<ManifestOutcome>,
    #[prost(message, optional, tag = "7")]
    pub retention: Option<crate::manifest_retention::ManifestRetentionChange>,
    #[prost(message, optional, tag = "8")]
    pub staging: Option<crate::staged_allocation::StagedAllocationChange>,
    #[prost(message, optional, tag = "9")]
    pub publication_fence: Option<crate::staged_allocation::PublicationFenceChange>,
    #[prost(message, optional, tag = "10")]
    pub copy_source: Option<crate::manifest_copy::LiveCopySource>,
    #[prost(message, optional, tag = "11")]
    pub retention_deadline: Option<crate::manifest_retention::RetentionDeadlineChange>,
    #[prost(message, optional, tag = "12")]
    pub read_session_open: Option<crate::read_session_outcome::ReadSessionOpen>,
    #[prost(message, optional, tag = "13")]
    pub read_session_removal: Option<crate::read_session_outcome::ReadSessionRemoval>,
    #[prost(message, optional, tag = "14")]
    pub manifest_append: Option<crate::manifest_append::ManifestAppend>,
    /// The next append's allocation, created by the commit that publishes this one.
    #[prost(message, optional, tag = "15")]
    pub reserved: Option<crate::staged_allocation::StagedAllocation>,
    /// Version 14 only: a change of the cluster feature set and nothing else.
    #[prost(message, optional, tag = "16")]
    pub features: Option<FeaturesChange>,
    /// Version 15 only: a writer lease grant or a chunk switch, with the manifest change it makes.
    #[prost(message, optional, tag = "17")]
    pub log_chunk: Option<crate::log_chunk_outcome::LogChunkChange>,
    /// Version 16 only: many leases renewed or dropped at once, and nothing else.
    #[prost(message, optional, tag = "18")]
    pub lease_batch: Option<crate::log_chunk_outcome::LeaseBatch>,
    /// The leader's decision on the delete of a live object, version 2 only: once the tombstone is applied, drop
    /// it and the placement record. Emitted ONLY when the cluster has raised `FEATURE_FORGET_PREFIX`, the key lies
    /// under a configured never-reused prefix, and nothing in state names it. A voter that does not know the field
    /// refuses the entry (the canonical re-encoding differs), which is why the bit gates every emission.
    #[prost(bool, tag = "20")]
    pub forget: bool,
    /// Version 17: one atomic unified LOG catalog and writer-lease transition.
    #[prost(message, optional, tag = "21")]
    pub chunk_writer: Option<crate::chunk_writer_outcome::ChunkWriterChange>,
    /// Version 18: one deterministic native stage, publication, pin or lease transition.
    #[prost(message, optional, tag = "22")]
    pub native: Option<crate::native_object_outcome::NativeObjectChange>,
}
fn invalid(s: &str) -> ObjectError {
    ObjectError::Corruption(s.to_string())
}

/// A publication whose expected prior state is no longer the stored one: the writer lost a race.
fn stale_expected() -> ObjectError {
    ObjectError::PreconditionFailed("object manifest changed before publication".into())
}

/// The leader's decision, taken while it prepares a delete: forget the tombstone only when ALL hold. The cluster has
/// raised `FEATURE_FORGET_PREFIX` (every voter reads the field); the delete is the plain one of a LIVE object (no
/// staging, no copy); its key lies under a configured never-reused prefix; and nothing in state (a retained
/// manifest, a read session, a staged allocation) names the key. Otherwise the delete is the ordinary tombstone:
/// a refusal to forget is never an error. Decided here and carried in the outcome; apply never re-decides.
fn forget_decided(service: &MatrixMetaService, outcome: &PlacementOutcome) -> bool {
    let Some(manifest) = &outcome.manifest else { return false };
    let (Some(before), Some(after)) = (manifest.before.as_ref(), manifest.after.as_ref()) else { return false };
    if !after.deleted || before.deleted || outcome.staging.is_some() || outcome.copy_source.is_some() {
        return false;
    }
    if !service.cluster_features.has(crate::cluster_features::FEATURE_FORGET_PREFIX) {
        return false;
    }
    if !crate::object_manifest::forget_prefix_matches(&after.bucket, &after.key) {
        return false;
    }
    !service.object_manifests.names_key(&after.object_id())
}

/// The manifest side of an outcome being applied.
enum Published<'a> {
    /// The outcome publishes nothing.
    None,
    /// It carries the manifests (before and after) of a full publication.
    Outcome(&'a ManifestOutcome),
    /// It is a compact append whose resulting manifest has been built from the stored one and
    /// checked; `bytes` is the catalog size once it is stored.
    Append { after: crate::extent_list::StoredManifest, bytes: usize },
}

/// Whether `placement` describes exactly the stored manifest.
fn matches_stored(placement: &PlacementValue, manifest: &crate::extent_list::StoredManifest) -> bool {
    placement.id() == manifest.object_id()
        && placement.version == manifest.generation
        && placement.length == manifest.length
        && placement.node_ids == groups_of(manifest.extents.iter())
        && (placement.group_bytes.is_empty()
            || placement.group_bytes == group_bytes_of(manifest.extents.iter(), &placement.node_ids))
}

#[cfg(test)]
thread_local! {
    static FULL_DERIVATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
/// Placement bookkeeping passes over a whole extent list on this thread (tests only).
#[cfg(all(test, feature = "metadata-consensus"))]
pub(crate) fn full_derivations() -> usize {
    FULL_DERIVATIONS.with(|count| count.get())
}

fn manifest_groups(manifest: &ObjectManifest) -> Vec<String> {
    groups_of(manifest.extents.iter())
}
fn groups_of<'a>(extents: impl Iterator<Item = &'a crate::object_manifest::ObjectExtent>) -> Vec<String> {
    #[cfg(test)]
    FULL_DERIVATIONS.with(|count| count.set(count.get() + 1));
    extents
        .map(|e| e.group.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}
fn manifest_group_bytes(manifest: &ObjectManifest, groups: &[String]) -> Vec<u64> {
    group_bytes_of(manifest.extents.iter(), groups)
}
fn group_bytes_of<'a>(extents: impl Iterator<Item = &'a crate::object_manifest::ObjectExtent>, groups: &[String]) -> Vec<u64> {
    #[cfg(test)]
    FULL_DERIVATIONS.with(|count| count.set(count.get() + 1));
    let mut totals = std::collections::BTreeMap::<&str, u64>::new();
    for extent in extents {
        *totals.entry(extent.group.as_str()).or_default() += extent.length;
    }
    groups
        .iter()
        .map(|group| totals.get(group.as_str()).copied().unwrap_or(0))
        .collect()
}
/// The groups and per-group bytes of a manifest that extends the one `before` describes by
/// `suffix`: the prior record's totals plus the new extents, groups sorted without duplicates, as
/// `manifest_groups` and `manifest_group_bytes` give for the whole manifest. O(groups + suffix)
/// instead of O(extents). `None` when the prior record carries no per-group bytes (an older
/// record, or an object without extents yet): the caller then derives from the whole manifest.
fn extended_placement(before: &PlacementValue, suffix: &[crate::object_manifest::ObjectExtent]) -> Option<(Vec<String>, Vec<u64>)> {
    if before.group_bytes.is_empty() || before.group_bytes.len() != before.node_ids.len() {
        return None;
    }
    let mut totals: std::collections::BTreeMap<&str, u64> = before
        .node_ids
        .iter()
        .map(String::as_str)
        .zip(before.group_bytes.iter().copied())
        .collect();
    for extent in suffix {
        *totals.entry(extent.group.as_str()).or_default() += extent.length;
    }
    Some((totals.keys().map(|group| group.to_string()).collect(), totals.values().copied().collect()))
}

/// Whether the placement change binds the publication's manifests. When the publication extends
/// the stored manifest by a validated suffix, the resulting record is checked against the prior
/// record extended by that suffix, and the prior record by identity, generation and length: it must
/// equal the record the state already holds, which the publication that wrote it bound to its
/// manifest in full. Otherwise both records are derived from their manifests.
fn placement_binds_manifest(change: &PlacementChange, manifest: &ManifestOutcome, extends_prior: bool) -> bool {
    let (Some(after_manifest), Some(after_placement)) = (manifest.after.as_ref(), change.after.as_ref()) else {
        return false;
    };
    if extends_prior {
        if let (Some(before_placement), Some(before_manifest)) = (&change.before, &manifest.before) {
            let prefix = before_manifest.extents.len();
            if after_manifest.extents.len() >= prefix {
                if let Some((groups, bytes)) = extended_placement(before_placement, &after_manifest.extents[prefix..]) {
                    return before_placement.id() == before_manifest.object_id()
                        && before_placement.version == before_manifest.generation
                        && before_placement.length == before_manifest.length
                        && after_placement.id() == after_manifest.object_id()
                        && after_placement.version == after_manifest.generation
                        && after_placement.length == after_manifest.length
                        && after_placement.node_ids == groups
                        && (after_placement.group_bytes.is_empty() || after_placement.group_bytes == bytes);
                }
            }
        }
    }
    matches_manifest(after_placement, after_manifest)
        && match (&change.before, &manifest.before) {
            (None, None) => true,
            (Some(placement), Some(prior)) => matches_manifest(placement, prior),
            _ => false,
        }
}
fn matches_manifest(placement: &PlacementValue, manifest: &ObjectManifest) -> bool {
    placement.id() == manifest.object_id()
        && placement.version == manifest.generation
        && placement.length == manifest.length
        && placement.node_ids == manifest_groups(manifest)
        && (placement.group_bytes.is_empty()
            || placement.group_bytes == manifest_group_bytes(manifest, &placement.node_ids))
}
impl PlacementOutcome {
    pub(crate) fn check_legacy_namespace(
        &self,
        service: &MatrixMetaService,
    ) -> Result<(), ObjectError> {
        if self.native.is_some()
            || !service
                .cluster_features
                .has(crate::cluster_features::FEATURE_NATIVE_OBJECT_STATE)
        {
            return Ok(());
        }
        let mut names = BTreeSet::new();
        for change in &self.placements {
            for value in change.before.iter().chain(change.after.iter()) {
                names.insert(value.id());
            }
        }
        if let Some(manifest) = &self.manifest {
            for value in manifest.before.iter().chain(manifest.after.iter()) {
                names.insert(value.object_id());
            }
        }
        if let Some(append) = &self.manifest_append {
            names.insert(ObjectId::new(&append.bucket, &append.key));
        }
        if let Some(staging) = &self.staging {
            for value in staging.before.iter().chain(staging.after.iter()) {
                names.insert(ObjectId::new(&value.bucket, &value.key));
            }
        }
        if let Some(reserved) = &self.reserved {
            names.insert(ObjectId::new(&reserved.bucket, &reserved.key));
        }
        if let Some(change) = &self.log_chunk {
            names.insert(ObjectId::new(&change.bucket, &change.key));
        }
        if let Some(change) = &self.chunk_writer {
            let lease = change.lease()?;
            names.insert(ObjectId::new(&lease.bucket, &lease.key));
        }
        if let Some(batch) = &self.lease_batch {
            for value in batch.renewed.iter().chain(batch.dropped.iter()) {
                names.insert(ObjectId::new(&value.bucket, &value.key));
            }
        }
        for id in names {
            crate::native_object_outcome::reject_legacy_write(service, &id)?;
        }
        Ok(())
    }
    fn validate_manifest_binding(&self) -> Result<(), ObjectError> {
        self.validate_manifest_binding_with(false)
    }
    /// `manifest_validated` says the publication's manifests were validated by the caller
    /// (the expansion of a compact append), so they are not walked again.
    fn validate_manifest_binding_with(&self, manifest_validated: bool) -> Result<(), ObjectError> {
        if self.native.is_some() || matches!(self.version, 18..=20) {
            let change = self.native.as_ref().filter(|change| {
                matches!((self.version, change.version, change.stage_quota.is_some()),
                    (18, 1, false) | (19, 2, false) | (20, 2, true))
            })
                .ok_or_else(|| invalid("native outcome version and change version must agree"))?;
            change.validate(self.before_index, self.after_index)?;
            if self.manifest.is_some() || self.retention.is_some() || self.staging.is_some()
                || self.publication_fence.is_some() || self.copy_source.is_some() || self.retention_deadline.is_some()
                || self.read_session_open.is_some() || self.read_session_removal.is_some() || self.manifest_append.is_some()
                || self.reserved.is_some() || self.features.is_some() || self.log_chunk.is_some() || self.lease_batch.is_some()
                || self.chunk_writer.is_some() || self.forget || !self.nodes.is_empty() || !self.placements.is_empty() {
                return Err(invalid("native metadata outcome changes unrelated state"));
            }
            return Ok(());
        }
        if self.chunk_writer.is_some() || self.version == 17 {
            let change = self
                .chunk_writer
                .as_ref()
                .filter(|_| self.version == 17)
                .ok_or_else(|| {
                    invalid("a unified chunk writer outcome is version 17 and carries its change")
                })?;
            change.validate(self.before_index, self.after_index)?;
            if self.manifest.is_some()
                || self.retention.is_some()
                || self.staging.is_some()
                || self.publication_fence.is_some()
                || self.copy_source.is_some()
                || self.retention_deadline.is_some()
                || self.read_session_open.is_some()
                || self.read_session_removal.is_some()
                || self.manifest_append.is_some()
                || self.reserved.is_some()
                || self.features.is_some()
                || self.log_chunk.is_some()
                || self.lease_batch.is_some()
                || self.forget
                || !self.nodes.is_empty()
                || !self.placements.is_empty()
            {
                return Err(invalid(
                    "a unified chunk writer outcome changes unrelated state",
                ));
            }
            return Ok(());
        }
        if self.forget {
            let sound = self.version == 2
                && self.staging.is_none()
                && self.copy_source.is_none()
                && self.placements.len() == 1
                && self.manifest.as_ref().is_some_and(|manifest| {
                    manifest.after.as_ref().is_some_and(|after| after.deleted)
                        && manifest.before.as_ref().is_some_and(|before| !before.deleted)
                });
            if !sound {
                return Err(invalid("a forget outcome must be the plain delete of a live object"));
            }
        }
        if self.features.is_some() || self.version == 14 {
            let change = self.features.as_ref().filter(|_| self.version == 14)
                .ok_or_else(|| invalid("a feature outcome is version 14 and carries its change"))?;
            change.validate()?;
            if self.before_index.checked_add(1) != Some(self.after_index)
                || self.manifest.is_some() || self.retention.is_some() || self.staging.is_some()
                || self.retention_deadline.is_some() || self.copy_source.is_some()
                || self.publication_fence.is_some() || self.manifest_append.is_some() || self.reserved.is_some()
                || self.read_session_open.is_some() || self.read_session_removal.is_some()
                || !self.nodes.is_empty() || !self.placements.is_empty() {
                return Err(invalid("a feature outcome changes unrelated state"));
            }
            return Ok(());
        }
        if self.lease_batch.is_some() || self.version == 16 {
            let batch = self.lease_batch.as_ref().filter(|_| self.version == 16)
                .ok_or_else(|| invalid("a lease batch outcome is version 16 and carries its batch"))?;
            batch.validate(self.before_index, self.after_index)?;
            if self.manifest.is_some() || self.retention.is_some() || self.staging.is_some()
                || self.retention_deadline.is_some() || self.copy_source.is_some()
                || self.publication_fence.is_some() || self.manifest_append.is_some() || self.reserved.is_some()
                || self.read_session_open.is_some() || self.read_session_removal.is_some()
                || self.features.is_some() || self.log_chunk.is_some()
                || !self.nodes.is_empty() || !self.placements.is_empty() {
                return Err(invalid("a lease batch outcome changes unrelated state"));
            }
            return Ok(());
        }
        if self.log_chunk.is_some() || self.version == 15 {
            let change = self.log_chunk.as_ref().filter(|_| self.version == 15)
                .ok_or_else(|| invalid("a log chunk outcome is version 15 and carries its change"))?;
            change.validate(self.before_index, self.after_index)?;
            if self.retention.is_some() || self.staging.is_some() || self.retention_deadline.is_some()
                || self.copy_source.is_some() || self.publication_fence.is_some() || self.manifest_append.is_some()
                || self.reserved.is_some() || self.read_session_open.is_some() || self.read_session_removal.is_some()
                || self.features.is_some() {
                return Err(invalid("a log chunk outcome changes unrelated state"));
            }
            match &self.manifest {
                Some(manifest) => {
                    if !manifest_validated {
                        manifest.validate()?;
                    }
                    let after = manifest.after.as_ref().ok_or_else(|| invalid("a log chunk outcome lacks its manifest"))?;
                    if !change.changes_manifest_for(manifest.before.as_ref()) {
                        return Err(invalid("a chunk is already open: a grant then changes no manifest"));
                    }
                    change.check_manifest(self.after_index, manifest.before.as_ref(), after)?;
                    if self.placements.len() != 1 || !placement_binds_manifest(&self.placements[0], manifest, manifest_validated) {
                        return Err(invalid("log chunk placement binding mismatch"));
                    }
                }
                None => {
                    if change.action != crate::log_chunk_outcome::ACTION_GRANT || !self.nodes.is_empty() || !self.placements.is_empty() {
                        return Err(invalid("only a grant to an open chunk changes no manifest, and it changes no placement"));
                    }
                }
            }
            return Ok(());
        }
        if self.reserved.is_some() && !(self.version == 13 || (self.version == 4 && self.manifest.is_some())) {
            return Err(invalid("a reservation belongs to a publication"));
        }
        if let Some(append) = &self.manifest_append {
            append.validate()?;
            let record = self.staging.as_ref().and_then(|change|
                if change.after.is_none() { change.before.as_ref() } else { None })
                .ok_or_else(|| invalid("compact append must consume staged ownership"))?;
            record.validate()?;
            if !matches!(self.version, 12 | 13) || (self.version == 13) != self.reserved.is_some()
                || self.before_index.checked_add(1) != Some(self.after_index)
                || self.manifest.is_some() || self.retention.is_some() || self.retention_deadline.is_some()
                || self.publication_fence.is_some() || self.copy_source.is_some()
                || self.read_session_open.is_some() || self.read_session_removal.is_some()
                || !record.append || record.bucket != append.bucket || record.key != append.key
                || record.expected_generation != append.before_generation
                || record.allocation_id > self.before_index || self.placements.len() != 1 {
                return Err(invalid("invalid compact append outcome binding"));
            }
            if let Some(reserved) = &self.reserved {
                reserved.validate()?;
                if reserved.version != 2 || !reserved.append || reserved.allocation_id != self.after_index
                    || reserved.bucket != append.bucket || reserved.key != append.key
                    || reserved.expected_generation != append.before_generation.wrapping_add(1) {
                    return Err(invalid("invalid compact append reservation binding"));
                }
            }
            let placement = &self.placements[0];
            let before = placement.before.as_ref().ok_or_else(|| invalid("compact append lacks prior placement"))?;
            let after = placement.after.as_ref().ok_or_else(|| invalid("compact append lacks resulting placement"))?;
            if before.bucket != append.bucket || before.key != append.key
                || before.version != append.before_generation || before.length != append.before_length
                || after.bucket != append.bucket || after.key != append.key
                || after.version != append.before_generation + 1 || after.length != append.after_length
                || append.suffix.len() > record.page_count as usize {
                return Err(invalid("compact append placement differs from suffix decision"));
            }
            let allocation = record.allocation()?;
            for (index, extent) in append.suffix.iter().enumerate() {
                let page = allocation.page(index as u32)?;
                if extent.volume_id != page.chunk_id.volume_id() || extent.chunk_id != page.chunk_id.id()
                    || extent.page_index != page.page_index {
                    return Err(invalid("compact append uses an unowned page"));
                }
            }
            return Ok(());
        } else if matches!(self.version, 12 | 13) { return Err(invalid("compact append outcome lacks suffix")); }
        if self.read_session_open.is_some() || self.read_session_removal.is_some() {
            if self.before_index.checked_add(1) != Some(self.after_index)
                || self.manifest.is_some() || self.retention.is_some() || self.staging.is_some()
                || self.retention_deadline.is_some() || self.copy_source.is_some()
                || self.publication_fence.is_some() || !self.nodes.is_empty() || !self.placements.is_empty() {
                return Err(invalid("compact read session changes unrelated state"));
            }
            match (self.version, &self.read_session_open, &self.read_session_removal) {
                (9, Some(open), None) if open.retention_id == self.after_index => open.validate()?,
                (10, None, Some(removal)) if removal.retention_id <= self.before_index => removal.validate()?,
                _ => return Err(invalid("invalid compact read session outcome binding")),
            }
            return Ok(());
        } else if matches!(self.version, 9 | 10) { return Err(invalid("compact read session outcome lacks a decision")); }
        if let Some(change) = &self.retention_deadline {
            change.validate()?;
            if self.version != 8 || change.retention_id > self.before_index
                || self.before_index.checked_add(1) != Some(self.after_index)
                || self.manifest.is_some() || self.retention.is_some() || self.staging.is_some()
                || self.copy_source.is_some() || self.publication_fence.is_some()
                || !self.nodes.is_empty() || !self.placements.is_empty() {
                return Err(invalid("invalid read session renewal outcome"));
            }
            return Ok(());
        } else if self.version == 8 { return Err(invalid("read session renewal lacks deadline")); }
        if let Some(fence) = &self.publication_fence {
            if self.version != 5 || fence.before != 0 || fence.after != self.after_index || fence.after == 0
                || self.before_index.checked_add(1) != Some(self.after_index)
                || self.manifest.is_some() || self.staging.is_some() || self.retention.is_some()
                || self.copy_source.is_some() || !self.nodes.is_empty() || !self.placements.is_empty() {
                return Err(invalid("invalid publication fence outcome"));
            }
            return Ok(());
        } else if self.version == 5 { return Err(invalid("publication fence outcome lacks transition")); }
        if let Some(source) = &self.copy_source {
            source.validate()?;
            let after = self.manifest.as_ref().and_then(|outcome| outcome.after.as_ref())
                .ok_or_else(|| invalid("copy outcome lacks publication"))?;
            if self.version != 6 || after.deleted || self.staging.is_some() || self.retention.is_some() {
                return Err(invalid("invalid live copy source binding"));
            }
        } else if self.version == 6 { return Err(invalid("copy outcome lacks live source")); }
        if let Some(change) = &self.staging {
            let renewal = change.before.is_some() && change.after.is_some();
            if self.version != if renewal { 7 } else { 4 } || self.retention.is_some()
                || self.before_index.checked_add(1) != Some(self.after_index) {
                return Err(invalid("invalid staged outcome binding"));
            }
            match (&change.before, &change.after, &self.manifest) {
                (None, Some(record), None) if record.allocation_id == self.after_index => record.validate()?,
                (Some(record), None, None) if record.allocation_id <= self.before_index => record.validate()?,
                (Some(before), Some(after), None) if before.allocation_id <= self.before_index && after.renews(before) => {
                    before.validate()?;
                    after.validate()?;
                }
                (Some(record), None, Some(manifest)) if record.allocation_id <= self.before_index => {
                    record.check_publication(manifest)?
                }
                _ => return Err(invalid("invalid staged outcome transition")),
            }
            if self.manifest.is_none() {
                if !self.nodes.is_empty() || !self.placements.is_empty() { return Err(invalid("staging changed unrelated records")); }
                return Ok(());
            }
        } else if matches!(self.version, 4 | 7) { return Err(invalid("staged outcome lacks ownership change")); }
        if let Some(change) = &self.retention {
            if self.version != 3 || self.staging.is_some() || self.manifest.is_some() || !self.nodes.is_empty() || !self.placements.is_empty()
                || self.before_index.checked_add(1) != Some(self.after_index) {
                return Err(invalid("invalid retention outcome binding"));
            }
            match (&change.before, &change.after) {
                (None, Some(after)) if after.retention_id == self.after_index => after.validate(),
                (Some(before), None) if before.retention_id <= self.before_index => before.validate(),
                _ => Err(invalid("invalid retention outcome transition")),
            }?;
            return Ok(());
        }
        match (self.version, &self.manifest) {
            (1, None) => Ok(()),
            (2 | 4 | 6, Some(manifest)) => {
                if !manifest_validated {
                    manifest.validate()?;
                }
                if let Some(reserved) = &self.reserved {
                    let after = manifest.after.as_ref().unwrap();
                    reserved.validate()?;
                    if reserved.version != 2 || !reserved.append || reserved.allocation_id != self.after_index
                        || after.deleted || after.format_version != 2 || reserved.bucket != after.bucket
                        || reserved.key != after.key || reserved.expected_generation != after.generation {
                        return Err(invalid("invalid reservation binding"));
                    }
                }
                if self.placements.len() != 1 {
                    return Err(invalid("manifest publication needs one placement change"));
                }
                if !placement_binds_manifest(&self.placements[0], manifest, manifest_validated) {
                    return Err(invalid("manifest publication placement binding mismatch"));
                }
                Ok(())
            }
            _ => Err(invalid("unsupported placement outcome version or manifest")),
        }
    }

    /// A compact append outcome that also reserves the next append's allocation: one durable
    /// record publishes the append, removes the allocation it consumed and creates the
    /// reservation, so they become durable together or not at all.
    pub(crate) fn with_reservation(mut self, reserved: crate::staged_allocation::StagedAllocation) -> Result<Self, ObjectError> {
        if self.version != 12 || self.manifest_append.is_none() {
            return Err(invalid("only a compact append outcome can reserve the next allocation"));
        }
        self.version = 13;
        self.reserved = Some(reserved);
        self.validate_manifest_binding()?;
        Ok(self)
    }
    /// Decide one atomic placement and manifest transition without changing service state.
    /// The caller must verify configured group identities and durable data extents before
    /// proposing this outcome; structural validation alone cannot establish either fact.
    pub fn publish_manifest(
        service: &MatrixMetaService,
        manifest: ManifestOutcome,
        update_time_ms: u64,
    ) -> Result<Self, ObjectError> {
        Self::publish_manifest_with_staging(service, manifest, update_time_ms, None, None)
    }
    pub(crate) fn publish_staged_manifest(
        service: &MatrixMetaService,
        manifest: ManifestOutcome,
        update_time_ms: u64,
        allocation: crate::staged_allocation::StagedAllocation,
    ) -> Result<Self, ObjectError> {
        Self::publish_manifest_with_staging(service, manifest, update_time_ms,
            Some(crate::staged_allocation::StagedAllocationChange { before: Some(allocation), after: None }), None)
    }
    /// The outcome that publishes a compact append: `after` is `before`, the stored manifest,
    /// plus the new extents of `append` (see `ManifestAppend::expand_shared`). The outcome
    /// carries the decision, not the manifests; everything it must be bound to is read from
    /// `before` and `after` here, and again when it is applied.
    pub(crate) fn publish_staged_append(
        service: &MatrixMetaService,
        before_manifest: &crate::extent_list::StoredManifest,
        after_manifest: &crate::extent_list::StoredManifest,
        update_time_ms: u64,
        allocation: crate::staged_allocation::StagedAllocation,
        append: crate::manifest_append::ManifestAppend,
    ) -> Result<Self, ObjectError> {
        let before = service
            .placements
            .get(&after_manifest.object_id())
            .map(PlacementValue::from_value);
        // The placement is the prior record extended by the suffix, not a pass over every extent.
        let extended = before
            .as_ref()
            .and_then(|prior| extended_placement(prior, &append.suffix));
        let (node_ids, group_bytes) = extended.unwrap_or_else(|| {
            let node_ids = groups_of(after_manifest.extents.iter());
            let group_bytes = group_bytes_of(after_manifest.extents.iter(), &node_ids);
            (node_ids, group_bytes)
        });
        let placement = PlacementValue {
            bucket: after_manifest.bucket.clone(),
            key: after_manifest.key.clone(),
            version: after_manifest.generation,
            length: after_manifest.length,
            group_bytes,
            node_ids,
            update_time_ms,
        };
        let nodes = Self::capacity_changes(service, &before, &placement)?;
        let outcome = Self {
            version: 12,
            before_index: service.placement_commit_index,
            after_index: service
                .placement_commit_index
                .checked_add(1)
                .ok_or_else(|| invalid("placement index exhausted"))?,
            nodes,
            placements: vec![PlacementChange {
                before,
                after: Some(placement),
            }],
            manifest: None,
            retention: None,
            staging: Some(crate::staged_allocation::StagedAllocationChange { before: Some(allocation), after: None }),
            publication_fence: None,
            copy_source: None,
            retention_deadline: None,
            read_session_open: None,
            read_session_removal: None,
            manifest_append: Some(append),
            reserved: None,
            features: None,
            log_chunk: None,
            lease_batch: None,
            chunk_writer: None,
            native: None,
            forget: false,
        };
        outcome.validate_manifest_binding()?;
        outcome.validate_append_publication(service, true, before_manifest, after_manifest)?;
        outcome.to_payload()?;
        Ok(outcome)
    }
    /// The capacity changes the move from `before` to `placement` makes on the groups it names.
    fn capacity_changes(
        service: &MatrixMetaService,
        before: &Option<PlacementValue>,
        placement: &PlacementValue,
    ) -> Result<Vec<NodeChange>, ObjectError> {
        let ids: BTreeSet<_> = before
            .iter()
            .flat_map(|p| p.node_ids.iter())
            .chain(placement.node_ids.iter())
            .cloned()
            .collect();
        let before_charges = before.as_ref().map(PlacementValue::charges).unwrap_or_default();
        let after_charges = placement.charges();
        let mut nodes = Vec::new();
        for id in ids {
            let current = service
                .nodes
                .get(&id)
                .ok_or_else(|| invalid("manifest group is missing"))?;
            let prior = NodeUsage::from_node(current);
            let mut next = prior.clone();
            let released = before_charges.get(id.as_str()).copied().unwrap_or(0);
            let added = after_charges.get(id.as_str()).copied().unwrap_or(0);
            next.committed_bytes = prior
                .committed_bytes
                .checked_sub(released)
                .and_then(|v| v.checked_add(added))
                .ok_or_else(|| invalid("manifest capacity accounting overflow"))?;
            if next != prior {
                nodes.push(NodeChange {
                    before: Some(prior),
                    after: Some(next),
                });
            }
        }
        Ok(nodes)
    }
    fn publish_manifest_with_staging(
        service: &MatrixMetaService,
        manifest: ManifestOutcome,
        update_time_ms: u64,
        staging: Option<crate::staged_allocation::StagedAllocationChange>,
        copy_source: Option<crate::manifest_copy::LiveCopySource>,
    ) -> Result<Self, ObjectError> {
        manifest.validate()?;
        let after = manifest.after.as_ref().unwrap();
        // THE EXPECTED STATE FIRST. A writer that read the object before another writer published it holds a
        // stale `before`; the placement record in `service` already follows the NEWER manifest, so the binding
        // check below would fail and call a lost race "placement binding mismatch" (a Corruption, which the
        // SDK cannot tell from a publication that might have landed: an unconfirmed 503). A lost race is a
        // precondition failure, in the SDK's "not admitted" list, so the writer re-reads and retries.
        if !service.object_manifests.matches_expected(&after.object_id(), manifest.before.as_ref()) { return Err(stale_expected()); }
        let before = service
            .placements
            .get(&after.object_id())
            .map(PlacementValue::from_value);
        let node_ids = manifest_groups(after);
        let group_bytes = manifest_group_bytes(after, &node_ids);
        let placement = PlacementValue {
            bucket: after.bucket.clone(),
            key: after.key.clone(),
            version: after.generation,
            length: after.length,
            group_bytes,
            node_ids,
            update_time_ms,
        };
        let nodes = Self::capacity_changes(service, &before, &placement)?;
        let mut outcome = Self {
            version: if copy_source.is_some() { 6 } else if staging.is_some() { 4 } else { 2 },
            before_index: service.placement_commit_index,
            after_index: service
                .placement_commit_index
                .checked_add(1)
                .ok_or_else(|| invalid("placement index exhausted"))?,
            nodes,
            placements: vec![PlacementChange {
                before,
                after: Some(placement),
            }],
            manifest: Some(manifest),
            retention: None,
            staging,
            publication_fence: None,
            copy_source,
            retention_deadline: None,
            read_session_open: None,
            read_session_removal: None,
            manifest_append: None,
            reserved: None,
            features: None,
            log_chunk: None,
            lease_batch: None,
            chunk_writer: None,
            native: None,
            forget: false,
        };
        outcome.forget = forget_decided(service, &outcome);
        outcome.validate_manifest_binding()?;
        outcome.validate_publication(service, true)?;
        outcome.to_payload()?;
        Ok(outcome)
    }

    /// The checks `validate_publication` makes for a compact append, against `before`, the
    /// stored manifest, and `after`, which extends it by the decision's suffix. Returns the
    /// catalog size once `after` is stored.
    fn validate_append_publication(
        &self,
        service: &MatrixMetaService,
        admit: bool,
        before: &crate::extent_list::StoredManifest,
        after: &crate::extent_list::StoredManifest,
    ) -> Result<usize, ObjectError> {
        self.check_legacy_namespace(service)?;
        let allocation_id = self.staging.as_ref().and_then(|change| change.before.as_ref()).map(|record| record.allocation_id);
        let body_bytes = service.object_manifests.check_append_publication(before, after, allocation_id)?;
        let change = &self.placements[0];
        let (Some(before_placement), Some(after_placement)) = (&change.before, &change.after) else {
            return Err(invalid("manifest publication placement binding mismatch"));
        };
        let suffix = after.extents.tail_from(before.extents.len());
        let bound = match extended_placement(before_placement, &suffix) {
            Some((groups, bytes)) => {
                before_placement.id() == before.object_id()
                    && before_placement.version == before.generation
                    && before_placement.length == before.length
                    && after_placement.id() == after.object_id()
                    && after_placement.version == after.generation
                    && after_placement.length == after.length
                    && after_placement.node_ids == groups
                    && (after_placement.group_bytes.is_empty() || after_placement.group_bytes == bytes)
            }
            None => matches_stored(after_placement, after) && matches_stored(before_placement, before),
        };
        if !bound {
            return Err(invalid("manifest publication placement binding mismatch"));
        }
        self.check_placement_and_capacity(service, &after.object_id(), admit)?;
        Ok(body_bytes)
    }

    fn validate_publication(
        &self,
        service: &MatrixMetaService,
        admit: bool,
    ) -> Result<Option<usize>, ObjectError> {
        self.check_legacy_namespace(service)?;
        let manifest = self.manifest.as_ref().unwrap();
        let after = manifest.after.as_ref().unwrap();
        if !service.object_manifests.matches_expected(&after.object_id(), manifest.before.as_ref()) {
            return Err(invalid("manifest publication prior state mismatch"));
        }
        // ADMISSION ONLY (`admit` is true where the leader decides, before the proposal): the configured limit
        // on creating a new object. Apply and restore keep the ceiling, which is the same on every voter.
        if admit {
            let limit = crate::object_manifest::admission_cap();
            if service.object_manifests.get(&after.object_id()).is_none() && service.object_manifests.len() >= limit {
                return Err(crate::object_manifest::catalog_full(limit));
            }
        }
        let allocation_id = self.staging.as_ref().and_then(|change| change.before.as_ref()).map(|record| record.allocation_id);
        let body_bytes = service.object_manifests.check_outcome_with_admission(manifest, allocation_id, self.copy_source.as_ref())?;
        self.check_placement_and_capacity(service, &after.object_id(), admit)?;
        Ok(body_bytes)
    }

    /// The placement change must start from the placement the state holds, and the capacity
    /// changes must be exactly those the move makes; with `admit`, the groups it adds bytes to
    /// must be writable.
    fn check_placement_and_capacity(
        &self,
        service: &MatrixMetaService,
        object: &ObjectId,
        admit: bool,
    ) -> Result<(), ObjectError> {
        let change = &self.placements[0];
        if service
            .placements
            .get(object)
            .map(PlacementValue::from_value)
            != change.before
        {
            return Err(invalid("manifest publication prior placement mismatch"));
        }
        let placement = change.after.as_ref().unwrap();
        let ids: BTreeSet<_> = change
            .before
            .iter()
            .flat_map(|p| p.node_ids.iter())
            .chain(placement.node_ids.iter())
            .cloned()
            .collect();
        let before_charges = change.before.as_ref().map(PlacementValue::charges).unwrap_or_default();
        let after_charges = placement.charges();
        let mut expected = Vec::new();
        for id in ids {
            let node = service
                .nodes
                .get(&id)
                .ok_or_else(|| invalid("manifest group is missing"))?;
            let before = NodeUsage::from_node(node);
            let mut after = before.clone();
            let released = before_charges.get(id.as_str()).copied().unwrap_or(0);
            let added = after_charges.get(id.as_str()).copied().unwrap_or(0);
            after.committed_bytes = before
                .committed_bytes
                .checked_sub(released)
                .and_then(|v| v.checked_add(added))
                .ok_or_else(|| invalid("manifest capacity accounting overflow"))?;
            // Only a group this publication adds bytes to or newly names must be writable.
            // An append that moves on to another group keeps the older extents on a group
            // that may since have stopped, and must not be refused for them.
            let newly_charged = added > released
                || !change.before.as_ref().is_some_and(|p| p.node_ids.contains(&id));
            if admit
                && placement.node_ids.contains(&id)
                && newly_charged
                && ((if self.copy_source.is_some() { node.draining } else { !MatrixMetaService::node_accepts_new_placement(node) })
                    // Verified staged pages already consume reported free space.
                    || after.committed_bytes > node.capacity_bytes)
            {
                return Err(invalid("manifest group is not writable or lacks capacity"));
            }
            if before != after {
                expected.push(NodeChange {
                    before: Some(before),
                    after: Some(after),
                });
            }
        }
        if self.nodes != expected {
            return Err(invalid("manifest publication capacity changes mismatch"));
        }
        Ok(())
    }
}
impl PlacementOutcome {
    /// Capture only records the operation can change, before executing it once.
    pub fn capture(
        service: &MatrixMetaService,
        nodes: Vec<String>,
        object: Option<ObjectId>,
    ) -> Result<Self, ObjectError> {
        if let Some(id) = &object { crate::native_object_outcome::reject_legacy_write(service, id)?; }
        let mut changes = Vec::new();
        for id in nodes.into_iter().collect::<BTreeSet<_>>() {
            let before = NodeUsage::from_node(
                service
                    .nodes
                    .get(&id)
                    .ok_or_else(|| ObjectError::NotFound("outcome node missing".to_string()))?,
            );
            changes.push(NodeChange {
                before: Some(before.clone()),
                after: Some(before),
            });
        }
        let placements = object
            .into_iter()
            .map(|id| {
                let before = service.placements.get(&id).map(PlacementValue::from_value);
                let after = before.clone().unwrap_or(PlacementValue {
                    bucket: id.bucket.to_string(),
                    key: id.key.to_string(),
                    ..Default::default()
                });
                PlacementChange {
                    before,
                    after: Some(after),
                }
            })
            .collect();
        Ok(Self {
            version: 1,
            before_index: service.placement_commit_index,
            after_index: service.placement_commit_index,
            nodes: changes,
            placements,
            manifest: None,
            retention: None,
            staging: None,
            publication_fence: None,
            copy_source: None,
            retention_deadline: None,
            read_session_open: None,
            read_session_removal: None,
            manifest_append: None,
            reserved: None,
            features: None,
            log_chunk: None,
            lease_batch: None,
            chunk_writer: None,
            native: None,
            forget: false,
        })
    }
    pub fn finish(mut self, service: &MatrixMetaService) -> Result<Self, ObjectError> {
        self.after_index = service.placement_commit_index;
        for change in &mut self.nodes {
            let id = &change
                .before
                .as_ref()
                .ok_or_else(|| ObjectError::NotFound("outcome node missing".to_string()))?
                .node_id;
            change.after = Some(NodeUsage::from_node(
                service
                    .nodes
                    .get(id)
                    .ok_or_else(|| invalid("outcome node removed"))?,
            ));
        }
        for change in &mut self.placements {
            let id = change
                .after
                .as_ref()
                .ok_or_else(|| invalid("outcome placement missing"))?
                .id();
            change.after = Some(PlacementValue::from_value(
                service
                    .placements
                    .get(&id)
                    .ok_or_else(|| invalid("outcome placement missing"))?,
            ));
        }
        self.nodes.retain(|c| c.before != c.after);
        self.placements.retain(|c| c.before != c.after);
        self.to_payload()?;
        Ok(self)
    }
    /// The version 15 outcome for `change`, with the manifest change `manifest` makes.
    pub(crate) fn log_chunk_decision(
        service: &MatrixMetaService,
        change: crate::log_chunk_outcome::LogChunkChange,
        manifest: Option<ManifestOutcome>,
    ) -> Result<Self, ObjectError> {
        let (placements, nodes) = match &manifest {
            Some(outcome) => {
                let after = outcome.after.as_ref().unwrap();
                let before = service.placements.get(&after.object_id()).map(PlacementValue::from_value);
                let node_ids = manifest_groups(after);
                let group_bytes = manifest_group_bytes(after, &node_ids);
                let placement = PlacementValue {
                    bucket: after.bucket.clone(),
                    key: after.key.clone(),
                    version: after.generation,
                    length: after.length,
                    group_bytes,
                    node_ids,
                    update_time_ms: 0,
                };
                let nodes = Self::capacity_changes(service, &before, &placement)?;
                (vec![PlacementChange { before, after: Some(placement) }], nodes)
            }
            None => (Vec::new(), Vec::new()),
        };
        let outcome = Self {
            version: 15,
            before_index: service.placement_commit_index,
            after_index: service.placement_commit_index + 1,
            nodes,
            placements,
            manifest,
            log_chunk: Some(change),
            ..Default::default()
        };
        outcome.to_payload()?;
        Ok(outcome)
    }
    /// The outcome that records one voter's declaration or raises bits: `after` is the whole
    /// set the service will hold. The caller has decided the change is allowed.
    pub(crate) fn features_change(
        service: &MatrixMetaService,
        after: &crate::cluster_features::ClusterFeatures,
    ) -> Result<Self, ObjectError> {
        let outcome = Self {
            version: 14,
            before_index: service.placement_commit_index,
            after_index: service.placement_commit_index + 1,
            features: Some(FeaturesChange {
                before: Some(FeatureTable::from_features(&service.cluster_features)),
                after: Some(FeatureTable::from_features(after)),
            }),
            ..Default::default()
        };
        outcome.to_payload()?;
        Ok(outcome)
    }
    pub fn to_payload(&self) -> Result<Vec<u8>, ObjectError> {
        self.validate_manifest_binding()?;
        const ENVELOPE_LEN: usize = PLACEMENT_OUTCOME_MAGIC.len() + 8;
        let encoded_len = self.encoded_len();
        if encoded_len > LIMIT - ENVELOPE_LEN {
            return Err(invalid("placement outcome exceeds size limit"));
        }
        let mut payload = Vec::with_capacity(encoded_len + ENVELOPE_LEN);
        payload.extend_from_slice(PLACEMENT_OUTCOME_MAGIC);
        self.encode(&mut payload)
            .map_err(|_| invalid("placement outcome encoding failed"))?;
        payload.extend_from_slice(&crate::fnv1a64(&payload).to_be_bytes());
        Ok(payload)
    }
    pub fn from_payload(payload: &[u8]) -> Result<Self, ObjectError> {
        if payload.len() < 12 || payload.len() > LIMIT || !payload.starts_with(PLACEMENT_OUTCOME_MAGIC) {
            return Err(invalid("invalid placement outcome envelope"));
        }
        let end = payload.len() - 8;
        if crate::fnv1a64(&payload[..end]) != u64::from_be_bytes(payload[end..].try_into().unwrap()) {
            return Err(invalid("placement outcome checksum mismatch"));
        }
        let body = &payload[PLACEMENT_OUTCOME_MAGIC.len()..end];
        let outcome = Self::decode(body)
            .map_err(|_| invalid("invalid placement outcome protobuf"))?;
        outcome.validate_manifest_binding()?;
        if outcome.encoded_len() != body.len() {
            return Err(invalid("unsupported placement outcome encoding"));
        }
        const INLINE_CAPACITY: usize = 1024;
        let canonical = if body.len() <= INLINE_CAPACITY {
            let mut storage = [0; INLINE_CAPACITY];
            let encoded = &mut storage[..body.len()];
            let mut output = &mut encoded[..];
            outcome.encode_raw(&mut output);
            debug_assert!(output.is_empty());
            encoded == body
        } else {
            outcome.encode_to_vec() == body
        };
        if !canonical {
            return Err(invalid("unsupported placement outcome encoding"));
        }
        Ok(outcome)
    }
    pub fn apply(&self, service: &mut MatrixMetaService) -> Result<(), ObjectError> {
        self.apply_with(service, false)
    }
    /// `manifest_validated`: the publication's manifests come from the expansion of a compact
    /// append against the stored manifest, which validated them.
    fn apply_with(&self, service: &mut MatrixMetaService, manifest_validated: bool) -> Result<(), ObjectError> {
        self.validate_manifest_binding_with(manifest_validated)?;
        if let Some(change) = &self.native {
            return change.apply(service, self.before_index, self.after_index);
        }
        self.check_legacy_namespace(service)?;
        if let Some(change) = &self.chunk_writer {
            return change.apply(service, self.before_index, self.after_index);
        }
        if let Some(change) = &self.features {
            // checked against exactly the state it was decided from; never skipped
            let before = change.before.as_ref().unwrap().to_features()?;
            if self.before_index != service.placement_commit_index || before != service.cluster_features {
                return Err(invalid("cluster feature outcome does not match the current set"));
            }
            service.cluster_features = change.after.as_ref().unwrap().to_features()?;
            service.placement_commit_index = self.after_index;
            service.invalidate_snapshot_export_cache();
            return Ok(());
        }
        if let Some(batch) = &self.lease_batch {
            // checked against exactly the state it was decided from; never skipped
            if self.before_index != service.placement_commit_index {
                return Err(invalid("lease batch outcome does not follow the current state"));
            }
            batch.check_leases(&service.writer_leases)?;
            batch.apply_leases(&mut service.writer_leases);
            service.placement_commit_index = self.after_index;
            service.invalidate_snapshot_export_cache();
            return Ok(());
        }
        if let Some(change) = &self.log_chunk {
            // checked against exactly the state it was decided from; never skipped
            change.check_leases(&service.writer_leases)?;
            if self.manifest.is_none() {
                let open = service.object_manifests.get(&ObjectId::new(change.bucket.clone(), change.key.clone()))
                    .is_some_and(|stored| {
                        // `ExtentList::last` exists only in tests; read the final entry through `iter_from`
                        let count = stored.extents.len();
                        !stored.deleted
                            && count > 0
                            && stored.extents.iter_from(count - 1).next().is_some_and(crate::log_chunk_outcome::is_open_tail)
                    });
                if !open {
                    return Err(invalid("a grant that changes no manifest needs a chunk being written"));
                }
            }
            let published = match &self.manifest {
                Some(manifest) => Published::Outcome(manifest),
                None => Published::None,
            };
            self.apply_checked(service, published)?;
            change.apply_leases(&mut service.writer_leases);
            service.invalidate_snapshot_export_cache();
            return Ok(());
        }
        if let Some(append) = &self.manifest_append {
            let (before, stored) = service.object_manifests.get_with_digest(&ObjectId::new(append.bucket.clone(), append.key.clone()))?
                .ok_or_else(|| invalid("compact append prior manifest missing"))?;
            let after = append.expand_shared(before, stored)?;
            let record = self.staging.as_ref().and_then(|change| change.before.as_ref())
                .ok_or_else(|| invalid("compact append must consume staged ownership"))?;
            record.check_append_publication(before, &after)?;
            let bytes = self.validate_append_publication(service, false, before, &after)?;
            return self.apply_checked(service, Published::Append { after, bytes });
        }
        let published = match &self.manifest {
            Some(manifest) => Published::Outcome(manifest),
            None => Published::None,
        };
        self.apply_checked(service, published)
    }
    /// Apply the outcome once `published`, its manifest side, has been decided and checked.
    fn apply_checked(
        &self,
        service: &mut MatrixMetaService,
        published: Published<'_>,
    ) -> Result<(), ObjectError> {
        if self.before_index != service.placement_commit_index
            || !(self.before_index.checked_add(1) == Some(self.after_index)
                || (self.after_index == self.before_index
                    && self.nodes.is_empty()
                    && self.placements.is_empty()
                    && self.manifest.is_none()
                    && self.retention.is_none()
                    && self.staging.is_none()
                    && self.publication_fence.is_none()
                    && self.copy_source.is_none()
                    && self.retention_deadline.is_none()
                    && self.read_session_open.is_none() && self.read_session_removal.is_none()))
        {
            return Err(invalid("placement outcome index mismatch"));
        }
        let mut nodes = BTreeSet::new();
        for change in &self.nodes {
            let before = change
                .before
                .as_ref()
                .ok_or_else(|| invalid("placement outcome lacks prior node"))?;
            let after = change
                .after
                .as_ref()
                .ok_or_else(|| invalid("placement outcome lacks resulting node"))?;
            let existing = service
                .nodes
                .get(&before.node_id)
                .ok_or_else(|| invalid("placement outcome node missing"))?;
            if before.node_id != after.node_id
                || !nodes.insert(before.node_id.clone())
                || NodeUsage::from_node(existing) != *before
                || after.used_bytes > after.capacity_bytes
                || after.last_heartbeat_ms < before.last_heartbeat_ms
            {
                return Err(invalid("placement outcome node state mismatch"));
            }
        }
        let mut objects = BTreeSet::new();
        for change in &self.placements {
            let after = change
                .after
                .as_ref()
                .ok_or_else(|| invalid("placement outcome lacks resulting placement"))?;
            let id = after.id();
            if (service.object_manifests.get(&id).is_some() && matches!(published, Published::None))
                || !objects.insert(id.clone())
                || service.placements.get(&id).map(PlacementValue::from_value) != change.before
                || change.before.as_ref().is_some_and(|v| v.id() != id)
                || after
                    .node_ids
                    .iter()
                    .any(|id| !service.nodes.contains_key(id))
            {
                return Err(invalid("placement outcome object state mismatch"));
            }
        }
        if let Some(staging) = &self.staging {
            service.object_manifests.check_staging(staging)?;
        }
        if let Some(fence) = &self.publication_fence {
            service.object_manifests.check_publication_fence(fence.before, fence.after)?;
        }
        if let Some(change) = &self.retention_deadline {
            service.object_manifests.check_retention_deadline(change)?;
        }
        let read_session = if let Some(open) = &self.read_session_open {
            let (manifest, bytes) = service.object_manifests.check_read_session_open(open)?;
            Some((crate::manifest_retention::RetainedManifest { retention_id: open.retention_id,
                manifest: Some(manifest), expires_at_ms: open.expires_at_ms }, bytes))
        } else { None };
        let read_session_removal = if let Some(removal) = &self.read_session_removal {
            Some((removal.retention_id, service.object_manifests.check_read_session_removal(removal)?))
        } else { None };
        let publication_bytes = match &published {
            Published::Outcome(_) => self.validate_publication(service, false)?,
            Published::Append { bytes, .. } => Some(*bytes),
            Published::None => None,
        };
        if let (Some(reserved), Some(bytes)) = (&self.reserved, publication_bytes) {
            let consumed = self.staging.as_ref().and_then(|change| change.before.as_ref())
                .ok_or_else(|| invalid("reservation without the consumed allocation"))?;
            match &published {
                Published::Outcome(manifest) => {
                    service.object_manifests.check_reservation(reserved, manifest.after.as_ref().unwrap(), bytes, consumed)?;
                }
                Published::Append { after, .. } => {
                    service.object_manifests.check_reservation_for(
                        reserved, &after.bucket, &after.key, after.generation, after.deleted, after.format_version,
                        bytes, consumed,
                    )?;
                }
                Published::None => return Err(invalid("reservation without a publication")),
            }
        }
        if let Some(staging) = &self.staging {
            service.object_manifests.apply_staging(staging)?;
        }
        if let Some(retention) = &self.retention {
            service.object_manifests.apply_retention(retention)?;
        }
        if let Some(change) = &self.retention_deadline {
            service.object_manifests.apply_retention_deadline(change)?;
        }
        if let Some((record, bytes)) = read_session { service.object_manifests.commit_checked_read_session(record, bytes); }
        if let Some((id, bytes)) = read_session_removal { service.object_manifests.commit_checked_read_session_removal(id, bytes); }
        if let Some(fence) = &self.publication_fence {
            service.object_manifests.restore_publication_fence(fence.after);
        }
        // Catalog capacity and expected-state checks happen before any other writes.
        match published {
            Published::Outcome(manifest) => {
                if let Some(bytes) = publication_bytes { service.object_manifests.commit_checked_manifest(manifest, bytes); }
            }
            Published::Append { after, bytes } => service.object_manifests.commit_append(after, bytes),
            Published::None => {}
        }
        if let (Some(reserved), Some(_)) = (&self.reserved, publication_bytes) {
            service.object_manifests.restore_staging(reserved.allocation_id, Some(reserved.clone()));
        }
        // All checks precede mutation; replay never invokes placement planning or heartbeat expiry.
        for change in &self.nodes {
            let after = change.after.as_ref().unwrap();
            let node = service.nodes.get_mut(&after.node_id).unwrap();
            node.used_bytes = after.used_bytes;
            node.capacity_bytes = after.capacity_bytes;
            node.committed_bytes = after.committed_bytes;
            node.draining = after.draining;
            node.online = after.online;
            node.last_heartbeat_ms = after.last_heartbeat_ms;
        }
        for change in &self.placements {
            let after = change.after.as_ref().unwrap();
            service.placements.insert(after.id(), after.value());
        }
        // The leader decided to forget this delete: the tombstone and the placement record go, exactly as the undo
        // of a speculative draft removes an entry (`revision` and `body_bytes` follow the entry).
        if self.forget {
            if let Some(id) = self.manifest.as_ref().and_then(|manifest| manifest.after.as_ref()).map(|after| after.object_id()) {
                service.object_manifests.forget_entry(&id);
                service.placements.remove(&id);
            }
        }
        service.placement_commit_index = self.after_index;
        service.invalidate_snapshot_export_cache();
        Ok(())
    }
}

#[cfg(test)]
mod forget_prefix_tests {
    use super::*;
    use crate::cluster_features::FEATURE_FORGET_PREFIX;
    use crate::object_manifest::{with_forget_prefixes, ManifestCatalog};
    use std::sync::Arc;

    fn manifest(bucket: &str, key: &str, generation: u64, deleted: bool) -> ObjectManifest {
        ObjectManifest { format_version: 2, bucket: bucket.into(), key: key.into(), generation, deleted, ..Default::default() }
    }

    fn service(raised: bool) -> MatrixMetaService {
        let mut service = MatrixMetaService::new();
        if raised {
            service.cluster_features.raised |= FEATURE_FORGET_PREFIX;
        }
        service
    }

    fn create(service: &mut MatrixMetaService, bucket: &str, key: &str) -> (ObjectManifest, PlacementOutcome) {
        let created = manifest(bucket, key, 1, false);
        let outcome = ManifestOutcome::decide(None, created.clone()).unwrap();
        let placement = PlacementOutcome::publish_manifest(service, outcome, 0).unwrap();
        placement.apply(service).unwrap();
        (created, placement)
    }

    fn delete(service: &mut MatrixMetaService, before: &ObjectManifest) -> PlacementOutcome {
        let after = ObjectManifest { generation: before.generation + 1, deleted: true, ..before.clone() };
        let outcome = ManifestOutcome::decide(Some(before.clone()), after).unwrap();
        let placement = PlacementOutcome::publish_manifest(service, outcome, 0).unwrap();
        placement.apply(service).unwrap();
        placement
    }

    /// DEFAULT BEHAVIOUR IS UNCHANGED: with no prefix configured nothing is forgotten, whether or not the bit is
    /// raised, and the outcomes and the catalog image are byte for byte what a service without the bit produces.
    #[test]
    fn without_a_configured_prefix_nothing_is_forgotten_and_the_bytes_are_identical() {
        with_forget_prefixes(&[], || {
            let (mut plain, mut raised) = (service(false), service(true));
            let (a, created_a) = create(&mut plain, "wal", "seg_1");
            let (b, created_b) = create(&mut raised, "wal", "seg_1");
            assert_eq!(created_a.to_payload().unwrap(), created_b.to_payload().unwrap());
            let (deleted_a, deleted_b) = (delete(&mut plain, &a), delete(&mut raised, &b));
            assert!(!deleted_a.forget && !deleted_b.forget);
            assert_eq!(deleted_a.to_payload().unwrap(), deleted_b.to_payload().unwrap());
            assert_eq!(plain.object_manifests.to_bytes().unwrap(), raised.object_manifests.to_bytes().unwrap());
            assert_eq!(raised.object_manifests.len(), 1, "the tombstone stays");
        });
    }

    /// Forget needs all of: the bit raised, a key under a configured prefix, a live object and a plain delete.
    #[test]
    fn forget_needs_the_bit_the_prefix_and_a_live_plain_delete() {
        with_forget_prefixes(&["wal/seg_"], || {
            // the bit is not raised: an ordinary tombstone, whatever the prefix says
            let mut off = service(false);
            let (made, _) = create(&mut off, "wal", "seg_1");
            assert!(!delete(&mut off, &made).forget);
            assert_eq!(off.object_manifests.len(), 1);
            // raised, but the key is outside the prefix: ordinary tombstone
            let mut on = service(true);
            let (other, _) = create(&mut on, "ordinary", "seg_1");
            assert!(!delete(&mut on, &other).forget);
            assert_eq!(on.object_manifests.len(), 1);
            // raised and under the prefix: forgotten, with its placement record
            let (seg, _) = create(&mut on, "wal", "seg_2");
            assert_eq!(on.object_manifests.len(), 2);
            let forgotten = delete(&mut on, &seg);
            assert!(forgotten.forget);
            assert_eq!(on.object_manifests.len(), 1, "only the ordinary tombstone is left");
            assert!(on.object_manifests.get(&ObjectId::new("wal", "seg_2")).is_none());
            assert!(on.placements.get(&ObjectId::new("wal", "seg_2")).is_none());
            // the outcome says what it is, and an old voter would refuse it: the canonical re-encoding differs
            let decoded = PlacementOutcome::from_payload(&forgotten.to_payload().unwrap()).unwrap();
            assert!(decoded.forget);
        });
    }

    /// Under the contract a forgotten key can be created again at generation 1; a kept tombstone refuses that
    /// create (the stale-creator fence the tombstone provides for every other key).
    #[test]
    fn a_forgotten_key_can_be_created_again_and_a_kept_tombstone_refuses_it() {
        with_forget_prefixes(&["wal/seg_"], || {
            let mut on = service(true);
            let (seg, _) = create(&mut on, "wal", "seg_1");
            assert!(delete(&mut on, &seg).forget);
            create(&mut on, "wal", "seg_1");
            assert_eq!(on.object_manifests.get(&ObjectId::new("wal", "seg_1")).unwrap().generation, 1);
            let mut kept = service(false);
            let (seg, _) = create(&mut kept, "wal", "seg_1");
            delete(&mut kept, &seg);
            let stale = ManifestOutcome::decide(None, manifest("wal", "seg_1", 1, false)).unwrap();
            assert!(PlacementOutcome::publish_manifest(&kept, stale, 0).is_err(), "the tombstone refuses a create that names no generation");
        });
    }

    /// The leader never forgets a key that something in state still names (a retained manifest, which is also
    /// what a read session is, or a staged allocation): the delete degrades to the ordinary tombstone, never an
    /// error. A gateway's or a client's cache is not visible to the leader; the never-reused contract covers it.
    #[test]
    fn a_key_that_state_still_names_is_not_forgotten_and_the_delete_still_succeeds() {
        with_forget_prefixes(&["wal/seg_"], || {
            let mut held = service(true);
            let (seg, _) = create(&mut held, "wal", "seg_1");
            held.object_manifests.restore_retention_arc(
                1,
                Some(Arc::new(crate::manifest_retention::RetainedManifest {
                    retention_id: 1,
                    manifest: Some(seg.clone()),
                    expires_at_ms: 0,
                })),
            );
            let outcome = delete(&mut held, &seg);
            assert!(!outcome.forget, "a read session names the key");
            assert!(held.object_manifests.get(&ObjectId::new("wal", "seg_1")).unwrap().deleted);

            let mut staged = service(true);
            let (seg, _) = create(&mut staged, "wal", "seg_2");
            staged.object_manifests.restore_staging(
                7,
                Some(crate::staged_allocation::StagedAllocation {
                    version: 2,
                    allocation_id: 7,
                    page_count: 1,
                    bucket: "wal".into(),
                    key: "seg_2".into(),
                    expected_generation: 1,
                    ..Default::default()
                }),
            );
            assert!(!delete(&mut staged, &seg).forget, "a staged allocation names the key");
        });
    }

    /// Determinism: a second voter that applies the leader's outcome payloads ends with a catalog equal to the
    /// leader's (that equality includes `revision` and `body_bytes`), and so does a catalog restored from the
    /// leader's snapshot bytes, which rebuilds both from the entries present.
    #[test]
    fn a_forget_applies_identically_on_a_second_voter_and_after_a_restore() {
        with_forget_prefixes(&["wal/seg_"], || {
            let mut leader = service(true);
            let mut payloads = Vec::new();
            let mut live = Vec::new();
            for index in 0..6 {
                let (made, outcome) = create(&mut leader, "wal", &format!("seg_{index}"));
                payloads.push(outcome.to_payload().unwrap());
                live.push(made);
            }
            let (ordinary, outcome) = create(&mut leader, "ordinary", "k");
            payloads.push(outcome.to_payload().unwrap());
            for made in live.iter().take(4) {
                payloads.push(delete(&mut leader, made).to_payload().unwrap());
            }
            payloads.push(delete(&mut leader, &ordinary).to_payload().unwrap());
            assert_eq!(leader.object_manifests.len(), 3, "two live segments and one ordinary tombstone");

            let mut follower = service(true);
            for payload in &payloads {
                PlacementOutcome::from_payload(payload).unwrap().apply(&mut follower).unwrap();
            }
            assert_eq!(follower.object_manifests, leader.object_manifests);
            assert_eq!(follower.placements.len(), leader.placements.len());
            let restored = ManifestCatalog::from_bytes(&leader.object_manifests.to_bytes().unwrap()).unwrap();
            assert_eq!(restored, leader.object_manifests, "revision and body_bytes equal a rebuild");
        });
    }
}

#[cfg(test)]
mod catalog_admission_tests {
    use super::*;
    use crate::object_manifest::{admission_cap, catalog_full_refusal, with_admission_cap, MAX_OBJECTS};

    /// A service with one online node per group the manifests name, so that publishing is decided on its
    /// merits and the only thing under test is the object count.
    fn publish(service: &mut MatrixMetaService, key: &str, generation: u64, deleted: bool, before: Option<ObjectManifest>) -> Result<(), ObjectError> {
        let after = ObjectManifest {
            format_version: 2,
            bucket: "b".into(),
            key: key.into(),
            generation,
            deleted,
            ..Default::default()
        };
        let outcome = ManifestOutcome::decide(before, after)?;
        PlacementOutcome::publish_manifest(service, outcome, 0)?.apply(service)
    }

    fn current(service: &MatrixMetaService, key: &str) -> Option<ObjectManifest> {
        service.object_manifests.get(&ObjectId::new("b", key)).map(|stored| stored.to_manifest())
    }

    /// At a configured limit of 4: the fifth CREATE is refused with the typed message, and everything
    /// that does not add a name is still admitted: overwrite, append-shaped republish, delete (the
    /// tombstone keeps its slot), and re-creating the deleted key. A delete does NOT free a slot for a
    /// different key, because the catalog keeps tombstones so that a recreation must name the deleted
    /// generation; this pins that behaviour so a change to it is a decision, not an accident.
    #[test]
    fn the_configured_limit_refuses_only_the_create_that_would_add_a_name() {
        with_admission_cap(4, || {
            let mut service = MatrixMetaService::new();
            for index in 0..4 {
                publish(&mut service, &format!("k{index}"), 1, false, None).unwrap();
            }
            assert_eq!(service.object_manifests.len(), 4);
            let error = publish(&mut service, "k4", 1, false, None).unwrap_err();
            assert!(catalog_full_refusal(&error), "{error:?}");
            assert!(matches!(error, ObjectError::InvalidArgument(_)), "never corruption: {error:?}");
            assert!(error.to_string().contains("catalog full"), "{error}");
            assert_eq!(service.object_manifests.len(), 4, "a refusal changes nothing");
            // overwrite
            let before = current(&service, "k0");
            publish(&mut service, "k0", 2, false, before).unwrap();
            // delete: the tombstone stays
            let before = current(&service, "k1");
            publish(&mut service, "k1", 2, true, before).unwrap();
            assert_eq!(service.object_manifests.len(), 4, "a tombstone keeps its slot");
            let still = publish(&mut service, "k4", 1, false, None).unwrap_err();
            assert!(catalog_full_refusal(&still), "a delete does not free a slot for another key: {still:?}");
            // re-creating the deleted key names the tombstone's generation and is admitted
            let before = current(&service, "k1");
            publish(&mut service, "k1", 3, false, before).unwrap();
            assert_eq!(service.object_manifests.len(), 4);
        });
    }

    /// The limit is read where the leader decides (`admit`), never where an outcome is applied: an
    /// outcome decided under a higher limit applies on a voter configured with a lower one, so the
    /// voters cannot diverge on a committed publication.
    #[test]
    fn a_decided_outcome_applies_whatever_limit_the_applying_voter_has() {
        let mut leader = MatrixMetaService::new();
        let mut voter = MatrixMetaService::new();
        let mut decided = Vec::new();
        with_admission_cap(10, || {
            for index in 0..6 {
                let after = ObjectManifest { format_version: 2, bucket: "b".into(), key: format!("k{index}"), generation: 1, ..Default::default() };
                let outcome = ManifestOutcome::decide(None, after).unwrap();
                let placement = PlacementOutcome::publish_manifest(&leader, outcome, 0).unwrap();
                placement.apply(&mut leader).unwrap();
                decided.push(placement);
            }
        });
        with_admission_cap(2, || {
            for placement in &decided {
                placement.apply(&mut voter).unwrap();
            }
        });
        assert_eq!(voter.object_manifests.len(), 6);
    }

    #[test]
    fn the_default_limit_is_the_ceiling() {
        // (the process-wide setter is not exercised here: tests share the process and a changed limit would
        // leak into the others; its range is enforced by the metaserver's startup check and by the clamp)
        assert_eq!(admission_cap(), MAX_OBJECTS);
    }
}

#[cfg(test)]
mod incremental_placement_tests {
    use super::*;
    use crate::object_manifest::ObjectExtent;

    fn next(state: &mut u64) -> u64 {
        *state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        *state >> 33
    }

    fn extent(group: &str, length: u64) -> ObjectExtent {
        ObjectExtent { group: group.into(), length, ..Default::default() }
    }

    /// For random sequences of appends of 0..4 extents over five groups, each given a random length
    /// (zero included), the record extended from the previous one equals the record derived from the
    /// whole manifest: the same groups in the same order and the same bytes, so the encoded record
    /// (and the snapshot that carries it) is unchanged.
    #[test]
    fn the_extended_record_equals_the_record_derived_from_the_whole_manifest() {
        for seed in 1..=20u64 {
            let mut state = seed;
            let mut manifest = ObjectManifest { format_version: 2, bucket: "b".into(), key: "k".into(), generation: 1, ..Default::default() };
            let mut record: Option<PlacementValue> = None;
            let mut extended_steps = 0;
            for step in 0..300 {
                let count = (next(&mut state) % 5) as usize;
                let suffix: Vec<ObjectExtent> = (0..count)
                    .map(|_| extent(&format!("group-{}", next(&mut state) % 5), next(&mut state) % 10))
                    .collect();
                manifest.extents.extend(suffix.iter().cloned());
                manifest.generation += 1;
                let whole_groups = manifest_groups(&manifest);
                let whole_bytes = manifest_group_bytes(&manifest, &whole_groups);
                let derived = record.as_ref().and_then(|prior| extended_placement(prior, &suffix));
                if let Some((groups, bytes)) = &derived {
                    assert_eq!(groups, &whole_groups, "seed {seed} step {step}: groups");
                    assert_eq!(bytes, &whole_bytes, "seed {seed} step {step}: bytes");
                    extended_steps += 1;
                }
                record = Some(PlacementValue {
                    bucket: "b".into(),
                    key: "k".into(),
                    version: manifest.generation,
                    length: manifest.length,
                    node_ids: whole_groups,
                    update_time_ms: 0,
                    group_bytes: whole_bytes,
                });
            }
            assert!(extended_steps > 250, "seed {seed}: the extension ran on {extended_steps} of 300 steps");
        }
    }

    /// A prior record without per-group bytes (an object without extents, or an older record) is not
    /// extended: the caller derives it from the whole manifest.
    #[test]
    fn a_prior_record_without_group_bytes_is_not_extended() {
        let prior = PlacementValue { bucket: "b".into(), key: "k".into(), node_ids: vec!["g".into()], group_bytes: vec![], ..Default::default() };
        assert!(extended_placement(&prior, &[extent("g", 1)]).is_none());
        let shaped_wrong = PlacementValue { node_ids: vec!["g".into()], group_bytes: vec![1, 2], ..prior };
        assert!(extended_placement(&shaped_wrong, &[extent("g", 1)]).is_none());
    }
}
