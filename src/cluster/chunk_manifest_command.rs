// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! The metadata-plane request that publishes one chunk manifest.
//!
//! The client decides an outcome from the manifest it read (the generation it read and the manifest
//! it wants, one generation later) and sends it. The leader checks the outcome against its own
//! state, adding the one limit only a leader applies (how many objects the group may name), and
//! proposes it as an entry of its own. Every voter checks the same outcome against its own state
//! when it applies the entry, with the same rules, so a failing apply is a defect and never a
//! normal answer: whatever [`prepare`] accepts, [`apply`] accepts on every voter that applied the
//! same prefix.

#[cfg(feature = "metadata-consensus")]
use std::sync::Arc;

use crate::chunk_catalog::ChunkOutcome;
use crate::chunk_manifest::ChunkManifest;
#[cfg(feature = "metadata-consensus")]
use crate::ObjectId;
use crate::{MatrixMetaService, ObjectError};

/// What the leader decides for one publication.
pub(super) enum Decision<'a> {
    /// The catalog changes: the outcome is proposed, and the reply is the manifest it publishes.
    Change(&'a ChunkOutcome, ChunkManifest),
    /// The catalog already holds this manifest, so this is a replay: nothing is proposed.
    Unchanged(ChunkManifest),
}

/// Decide one publication against `service`.
///
/// This runs every check [`apply`] runs (the generation it was decided from, the manifest's own
/// validity, the object and image bounds) and, on top of them, the leader's admission limit on new
/// objects, which a voter never applies to a committed entry.
pub(super) fn prepare<'a>(
    service: &MatrixMetaService,
    outcome: &'a ChunkOutcome,
) -> Result<Decision<'a>, ObjectError> {
    reject_initialized(outcome)?;
    crate::native_object_outcome::reject_legacy_write(service, &outcome.object_id()?)?;
    let after = outcome.after()?.clone();
    // Decided here and never at apply: an entry already committed is always applied, so a group
    // that raised the bit and later restarts replays what it committed.
    if after.extents.iter().any(|extent| extent.is_erasure_coded())
        && !service.cluster_features.has(crate::cluster_features::FEATURE_ERASURE_STRIPES)
    {
        return Err(ObjectError::PreconditionFailed(
            "erasure-coded extents are not enabled for this cluster".into(),
        ));
    }
    if service.chunk_catalog.check(outcome, Some(crate::object_manifest::admission_cap()))? {
        Ok(Decision::Change(outcome, after))
    } else {
        Ok(Decision::Unchanged(after))
    }
}

/// Apply a committed outcome. Returns whether the catalog changed.
pub(super) fn apply(service: &mut MatrixMetaService, outcome: &ChunkOutcome) -> Result<bool, ObjectError> {
    check_legacy_write(service, outcome)?;
    let changed = service.chunk_catalog.apply(outcome)?;
    if changed {
        service.invalidate_snapshot_export_cache();
    }
    Ok(changed)
}

/// Install the decoded manifest directly when applying a committed log entry.
#[cfg(feature = "metadata-consensus")]
pub(super) fn apply_owned(service: &mut MatrixMetaService, outcome: ChunkOutcome) -> Result<bool, ObjectError> {
    check_legacy_write(service, &outcome)?;
    let changed = service.chunk_catalog.apply_owned(outcome)?;
    if changed {
        service.invalidate_snapshot_export_cache();
    }
    Ok(changed)
}

fn check_legacy_write(service: &MatrixMetaService, outcome: &ChunkOutcome) -> Result<(), ObjectError> {
    reject_initialized(outcome)?;
    crate::native_object_outcome::reject_legacy_write(service, &outcome.object_id()?)
}

// Initialized objects need the staged publication and read-pin protocol. Older publication
// commands cannot create them, mutate them or drop their storage identities.
fn reject_initialized(outcome: &ChunkOutcome) -> Result<(), ObjectError> {
    if outcome.before.iter().chain(outcome.after.iter()).any(|m| m.initialized_log.is_some()) {
        return Err(ObjectError::PreconditionFailed("initialized LOG publication requires native staging".into()));
    }
    Ok(())
}

/// A leader applies each outcome of a batch to the live catalog so the next is prepared against
/// it, and puts the catalog back, object by object and in the reverse order, before anything is
/// committed. Dropping the draft is what restores it, so no early return can leave it applied.
#[cfg(feature = "metadata-consensus")]
pub(super) struct ChunkDraft<'a> {
    service: &'a mut MatrixMetaService,
    undo: Vec<(ObjectId, Option<Arc<ChunkManifest>>, u64)>,
}

#[cfg(feature = "metadata-consensus")]
impl<'a> ChunkDraft<'a> {
    pub(super) fn new(service: &'a mut MatrixMetaService) -> Self {
        Self { service, undo: Vec::new() }
    }

    pub(super) fn service(&self) -> &MatrixMetaService {
        self.service
    }

    /// Apply `outcome` to the draft. An outcome that fails changes nothing.
    pub(super) fn apply(&mut self, outcome: &ChunkOutcome) -> Result<bool, ObjectError> {
        let id = outcome.object_id()?;
        let entry = self.service.chunk_catalog.entry(&id);
        let revision = self.service.chunk_catalog.revision();
        let changed = apply(self.service, outcome)?;
        if changed {
            self.undo.push((id, entry, revision));
        }
        Ok(changed)
    }
}

#[cfg(feature = "metadata-consensus")]
impl Drop for ChunkDraft<'_> {
    fn drop(&mut self) {
        if self.undo.is_empty() {
            return;
        }
        while let Some((id, entry, revision)) = self.undo.pop() {
            self.service.chunk_catalog.restore_entry(&id, entry, revision);
        }
        self.service.invalidate_snapshot_export_cache();
    }
}

#[cfg(test)]
#[path = "initialized_manifest_admission_tests.rs"]
mod initialized_admission_tests;

#[cfg(test)]
#[path = "erasure_publication_admission_tests.rs"]
mod erasure_admission_tests;
