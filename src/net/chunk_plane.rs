// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! The gateway's view of the cluster when objects are stored as chunk manifests.
//!
//! The gateway reasons about an object through its generation (the ETag and every precondition), its
//! length, whether it is deleted, and, for an append that may have landed, the extents an attempt
//! published, which are that attempt's identity. [`ChunkPlane`] answers the gateway's [`ObjectPlane`]
//! with those, carried in the manifest type the gateway already holds, so no handler changes: a
//! chunk extent is shown as an extent of that manifest whose fields name the same pages and carry the
//! chunk extent's digest, so two attempts never share one.
//!
//! An append adds extents after the last one (see `append_chunk_object`); it is refused when the
//! manifest could not name them, and the object is then rewritten. The append resolve of the gateway
//! works unchanged: the attempt's extents are in the committed manifest if and only if it landed, and
//! the fence republishes the manifest one generation later.
//!
//! Bytes move through `RemoteMetaClient::write_chunk_object`, `read_chunk_object_range` and
//! `delete_chunk_object`, which verify every page they read against the manifest's digests.

use crate::chunk_manifest::{ChunkAttributes, ChunkExtent, ChunkManifest};
use crate::chunk_object::DEFAULT_STRIPE_BYTES;
use crate::cluster::{ChunkWriteFailure, ObjectWriteOptions, RemoteMetaClient, ReplicaClientOptions};
use crate::object_manifest::{ManifestListPage, ManifestListRequest, ObjectExtent, ObjectManifest};
use crate::ObjectError;
use std::time::Instant;

use super::cluster_gateway::{AppendContext, ClusterGateway, GatewayOptions, ObjectPlane, PlaneFailure, WholeObjectRead};

/// One connection's worth of cluster operations over chunk manifests.
pub struct ChunkPlane {
    client: RemoteMetaClient,
    options: GatewayOptions,
}

/// A chunk extent as the gateway's extent type: the pages it names, where it sits in the object, and
/// its digest, which covers the bytes of every page of the run. Pages are allocated per write, so the
/// identity of an extent is unique to the write that made it.
pub(crate) fn identity_extent(extent: &ChunkExtent, page_bytes: u64) -> ObjectExtent {
    ObjectExtent {
        group: extent.group.clone(),
        volume_id: extent.volume_id,
        chunk_id: extent.chunk_id,
        page_index: if page_bytes == 0 { 0 } else { extent.chunk_offset / page_bytes },
        object_offset: extent.object_offset,
        page_offset: 0,
        length: extent.length,
        write_sequence: 1,
        data_checksum: 0,
        data_sha256: extent.digest.clone(),
        ..Default::default()
    }
}

/// A chunk manifest as the gateway sees it.
fn head(manifest: &ChunkManifest) -> ObjectManifest {
    ObjectManifest {
        format_version: 2,
        bucket: manifest.bucket.clone(),
        key: manifest.key.clone(),
        generation: manifest.generation,
        length: manifest.length,
        extents: manifest.extents.iter().map(|extent| identity_extent(extent, manifest.page_bytes)).collect(),
        deleted: manifest.deleted,
    }
}

impl ChunkPlane {
    pub fn new(client: RemoteMetaClient, options: GatewayOptions) -> Self {
        Self { client, options }
    }

    fn replica_options(&self) -> ReplicaClientOptions {
        let mut replica = self.options.replica.clone();
        let operation_deadline = Instant::now() + self.options.operation_timeout;
        replica.deadline = Some(replica.deadline.map_or(operation_deadline, |limit| limit.min(operation_deadline)));
        replica
    }

    fn write_options(&self) -> ObjectWriteOptions {
        let mut options = self.options.write.clone();
        options.max_object_bytes = self.options.max_object_bytes;
        options.replica = self.replica_options();
        options
    }

    /// The manifest the catalog holds now, or `None` for a key that was never published.
    fn current(&mut self, bucket: &str, key: &str) -> Result<Option<ChunkManifest>, ObjectError> {
        match self.client.read_chunk_manifest(bucket, key) {
            Ok(manifest) => Ok(Some(manifest)),
            Err(ObjectError::NotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn routed_payload(
        &mut self,
        manifest: &ChunkManifest,
        offset: u64,
        length: u64,
        route: Option<crate::cluster::ChunkGroupRoute>,
    ) -> Result<Vec<u8>, ObjectError> {
        if length > self.options.max_object_bytes as u64 {
            return Err(ObjectError::InvalidArgument("range exceeds the gateway's size limit".into()));
        }
        let options = self.write_options();
        self.client.read_chunk_object_range_routed(manifest, offset, length, &options, route)
    }

    fn read_payload(&mut self, manifest: &ChunkManifest) -> Result<Vec<u8>, ObjectError> {
        if manifest.length > self.options.max_object_bytes as u64 {
            return Err(ObjectError::InvalidArgument("object exceeds the gateway's size limit".into()));
        }
        let options = self.write_options();
        self.client.read_chunk_object_range(manifest, 0, manifest.length, &options)
    }

    fn live(&mut self, bucket: &str, key: &str) -> Result<ChunkManifest, ObjectError> {
        match self.current(bucket, key)? {
            Some(manifest) if !manifest.deleted => Ok(manifest),
            _ => Err(ObjectError::NotFound(format!("{bucket}/{key} does not exist"))),
        }
    }
}

/// `kept` is how many extents the attempt started from: the ones after it are the attempt's own.
fn failure(failure: ChunkWriteFailure, kept: usize) -> PlaneFailure {
    match failure {
        ChunkWriteFailure::BeforePublication(error) => PlaneFailure { error, unconfirmed: false, attempted: Vec::new() },
        ChunkWriteFailure::PublicationUnconfirmed { error, outcome } => {
            let attempted = outcome
                .after()
                .map(|after| after.extents.iter().skip(kept).map(|extent| identity_extent(extent, after.page_bytes)).collect())
                .unwrap_or_default();
            PlaneFailure { error, unconfirmed: true, attempted }
        }
    }
}

impl ObjectPlane for ChunkPlane {
    fn encode_append_observation(&mut self, observation: &(dyn std::any::Any + Send + Sync)) -> Option<Vec<u8>> {
        observation.downcast_ref::<crate::cluster::OriginalAppendRange>()?.encode()
    }

    fn verify_append_observation_wire(
        &mut self, bytes: &[u8], bucket: &str, key: &str, offset: u64, length: u64,
    ) -> Result<Option<bool>, ObjectError> {
        let original = crate::cluster::OriginalAppendRange::decode(bytes)?;
        let options = self.write_options();
        self.client.verify_original_append_range(&original, bucket, key, offset, length, &options).map(Some)
    }

    fn verify_append_observation(
        &mut self,
        observation: &(dyn std::any::Any + Send + Sync),
        bucket: &str,
        key: &str,
        offset: u64,
        length: u64,
    ) -> Result<bool, ObjectError> {
        if let Some(original) = observation.downcast_ref::<crate::cluster::OriginalAppendRange>() {
            let options = self.write_options();
            return self.client.verify_original_append_range(original, bucket, key, offset, length, &options);
        }
        let Some(receipt) = observation.downcast_ref::<crate::cluster::ChunkAppendReceipt>() else {
            return Ok(false);
        };
        let options = self.write_options();
        self.client.verify_current_chunk_append_range(receipt, bucket, key, offset, length, &options)
    }

    fn verify_append_observations(
        &mut self,
        bucket: &str,
        key: &str,
        ranges: &[matrixobject_client::AppendObservationRange<'_>],
    ) -> Result<bool, ObjectError> {
        if ranges.is_empty() || ranges.len() > crate::cluster::OriginalAppendRange::MAX_GROUP_SIZE {
            return Err(ObjectError::InvalidArgument("invalid original append range count".into()));
        }
        let Some(typed) = ranges.iter().map(|range| {
            range.observation.downcast_ref::<crate::cluster::OriginalAppendRange>()
                .map(|original| (original, range.offset, range.length))
        }).collect::<Option<Vec<_>>>() else {
            // Older or opaque receipt types still use the existing caller fallback.
            return Ok(false);
        };
        let options = self.write_options();
        self.client.verify_original_append_ranges(bucket, key, &typed, &options)
    }

    fn read_manifest(&mut self, bucket: &str, key: &str) -> Result<ObjectManifest, ObjectError> {
        self.client.read_chunk_manifest(bucket, key).map(|manifest| head(&manifest))
    }

    fn read_manifest_with_attributes(&mut self, bucket: &str, key: &str) -> Result<(ObjectManifest, ChunkAttributes), ObjectError> {
        let manifest = self.client.read_chunk_manifest(bucket, key)?;
        Ok((head(&manifest), ChunkAttributes::of(&manifest)))
    }

    fn write(
        &mut self,
        bucket: &str,
        key: &str,
        expected: Option<ObjectManifest>,
        data: &[u8],
    ) -> Result<ObjectManifest, PlaneFailure> {
        self.write_with(bucket, key, expected, data, &ChunkAttributes::default())
    }

    fn update_attributes(&mut self, expected: &ObjectManifest, attributes: &ChunkAttributes) -> Result<ObjectManifest, PlaneFailure> {
        let current = self.live(&expected.bucket, &expected.key)?;
        if current.generation != expected.generation {
            return Err(ObjectError::PreconditionFailed("object manifest changed before the attributes were set".into()).into());
        }
        self.client
            .update_chunk_attributes(&current, attributes)
            .map(|manifest| head(&manifest))
            .map_err(|error| failure(error, current.extents.len()))
    }

    fn write_with(
        &mut self,
        bucket: &str,
        key: &str,
        expected: Option<ObjectManifest>,
        data: &[u8],
        attributes: &ChunkAttributes,
    ) -> Result<ObjectManifest, PlaneFailure> {
        let current = self.current(bucket, key)?;
        // The caller decided from the manifest it read. If the catalog holds another generation the
        // object moved since, and nothing is written.
        if expected.as_ref().map(|manifest| manifest.generation) != current.as_ref().map(|manifest| manifest.generation) {
            return Err(ObjectError::PreconditionFailed("object manifest changed before write".into()).into());
        }
        let options = self.write_options();
        self.client
            .write_chunk_object_with(bucket, key, current.as_ref(), data, &options, DEFAULT_STRIPE_BYTES, attributes)
            .map(|manifest| head(&manifest))
            .map_err(|error| failure(error, usize::MAX))
    }

    fn append(&mut self, expected: ObjectManifest, data: &[u8]) -> Result<ObjectManifest, PlaneFailure> {
        let current = self.live(&expected.bucket, &expected.key)?;
        // The caller decided from the manifest it read; another generation means the object moved.
        if current.generation != expected.generation || current.length != expected.length {
            return Err(ObjectError::PreconditionFailed("object manifest changed before append".into()).into());
        }
        let options = self.write_options();
        let kept = current.extents.len();
        self.client
            .append_chunk_object(&current, data, &options, DEFAULT_STRIPE_BYTES)
            .map(|manifest| head(&manifest))
            .map_err(|error| failure(error, kept))
    }

    fn append_with_attempt_observation(
        &mut self,
        bucket: &str,
        key: &str,
        expected: Option<ObjectManifest>,
        data: &[u8],
        attributes: &ChunkAttributes,
        context: AppendContext,
    ) -> Result<(ObjectManifest, Option<matrixobject_client::AppendObservation>), PlaneFailure> {
        let expected = match expected {
            Some(manifest) if !manifest.deleted => manifest,
            other => return self.append_with_attempt(bucket, key, other, data, attributes, context)
                .map(|manifest| (manifest, None)),
        };
        let current = self.live(&expected.bucket, &expected.key)?;
        if current.generation != expected.generation || current.length != expected.length {
            return Err(ObjectError::PreconditionFailed("object manifest changed before append".into()).into());
        }
        let options = self.write_options();
        let kept = current.extents.len();
        self.client.append_chunk_object_with_receipt(&current, data, &options, DEFAULT_STRIPE_BYTES)
            .map(|receipt| {
                let manifest = head(receipt.manifest());
                let original = receipt.into_range().map(|range|
                    Box::new(range) as matrixobject_client::AppendObservation);
                (manifest, original)
            })
            .map_err(|error| failure(error, kept))
    }

    fn publish_unchanged(&mut self, expected: &ObjectManifest) -> Result<ObjectManifest, PlaneFailure> {
        // a tombstone is fenced too: the resolve of an append to a deleted object publishes it again
        let current = self
            .current(&expected.bucket, &expected.key)?
            .ok_or_else(|| ObjectError::NotFound(format!("{}/{} does not exist", expected.bucket, expected.key)))?;
        if current.generation != expected.generation {
            return Err(ObjectError::PreconditionFailed("object manifest changed before the fence".into()).into());
        }
        self.client
            .republish_chunk_manifest(&current)
            .map(|manifest| head(&manifest))
            .map_err(|error| failure(error, current.extents.len()))
    }

    fn read(&mut self, bucket: &str, key: &str) -> Result<(ObjectManifest, Vec<u8>), ObjectError> {
        let manifest = self.live(bucket, key)?;
        let data = self.read_payload(&manifest)?;
        Ok((head(&manifest), data))
    }

    fn read_whole(&mut self, bucket: &str, key: &str) -> Result<Option<WholeObjectRead>, ObjectError> {
        let (manifest, route) = self.client.read_routed_manifest(bucket, key)?;
        if manifest.deleted {
            return Err(ObjectError::NotFound(format!("{bucket}/{key} does not exist")));
        }
        let data = self.routed_payload(&manifest, 0, manifest.length, route)?;
        Ok(Some(WholeObjectRead {
            manifest: head(&manifest),
            attributes: ChunkAttributes::of(&manifest),
            data,
        }))
    }

    fn read_http_range(
        &mut self,
        bucket: &str,
        key: &str,
        header: &str,
    ) -> Result<Option<(super::http::ResolvedRange, WholeObjectRead)>, ObjectError> {
        use super::http::{resolve_range, ResolvedRange};

        let (manifest, route) = self.client.read_routed_manifest(bucket, key)?;
        if manifest.deleted {
            return Err(ObjectError::NotFound(format!("{bucket}/{key} does not exist")));
        }
        let range = resolve_range(Some(header), manifest.length);
        let data = match range {
            ResolvedRange::Whole => self.routed_payload(&manifest, 0, manifest.length, route)?,
            ResolvedRange::Partial { offset, length } => self.routed_payload(&manifest, offset, length, route)?,
            ResolvedRange::Unsatisfiable => Vec::new(),
        };
        Ok(Some((range, WholeObjectRead {
            manifest: head(&manifest),
            attributes: ChunkAttributes::of(&manifest),
            data,
        })))
    }

    fn read_range(
        &mut self,
        bucket: &str,
        key: &str,
        offset: u64,
        length: u64,
    ) -> Result<(ObjectManifest, Vec<u8>), ObjectError> {
        let manifest = self.live(bucket, key)?;
        let data = self.routed_payload(&manifest, offset, length, None)?;
        Ok((head(&manifest), data))
    }

    fn alias(&mut self, bucket: &str, from_key: &str, to_key: &str, expected: Option<&ObjectManifest>) -> Result<ObjectManifest, PlaneFailure> {
        let source = self
            .current(bucket, from_key)?
            .ok_or_else(|| ObjectError::NotFound(format!("{bucket}/{from_key} does not exist")))?;
        let existing = self.current(bucket, to_key)?;
        // the caller decided from the manifest it read: another generation, or a key that exists, means it moved
        if expected.map(|manifest| manifest.generation) != existing.as_ref().map(|manifest| manifest.generation) {
            return Err(ObjectError::PreconditionFailed("object manifest changed before the version was kept".into()).into());
        }
        self.client
            .alias_chunk_manifest(&source, to_key, existing.as_ref())
            .map(|manifest| head(&manifest))
            .map_err(|error| failure(error, source.extents.len()))
    }

    fn delete_at(&mut self, expected: &ObjectManifest) -> Result<ObjectManifest, ObjectError> {
        let current = self.live(&expected.bucket, &expected.key)?;
        if current.generation != expected.generation {
            return Err(ObjectError::PreconditionFailed("object manifest changed before delete".into()));
        }
        self.client
            .delete_chunk_manifest(&current)
            .map(|manifest| head(&manifest))
            .map_err(ChunkWriteFailure::into_error)
    }

    fn delete(&mut self, bucket: &str, key: &str) -> Result<ObjectManifest, ObjectError> {
        self.client
            .delete_chunk_object(bucket, key)
            .map(|manifest| head(&manifest))
            .map_err(ChunkWriteFailure::into_error)
    }

    fn list(&mut self, bucket: &str, after: Option<&str>, limit: u32) -> Result<ManifestListPage, ObjectError> {
        self.client.list_chunk_manifests(ManifestListRequest {
            version: 1,
            bucket: bucket.to_string(),
            after: after.unwrap_or_default().to_string(),
            limit,
            expected_revision: Vec::new(),
            after_bucket: String::new(),
        })
    }
}

impl ClusterGateway {
    /// The constructor of the retired page plane, kept so a caller written against it still builds: the
    /// gateway it returns stores objects as chunk manifests, exactly as [`Self::over_chunk_objects`] does.
    #[deprecated(note = "the gateway stores chunk objects only; use over_chunk_objects")]
    pub fn over_sdk<F>(open: F, options: GatewayOptions, bucket_hint: impl Into<String>) -> Self
    where
        F: Fn() -> Result<RemoteMetaClient, ObjectError> + Send + Sync + 'static,
    {
        Self::over_chunk_objects(open, options, bucket_hint)
    }

    /// The constructor of the retired compact page plane. Chunk objects need no publication fence, so this
    /// only checks that a connection can be opened and returns the same gateway as [`Self::over_chunk_objects`].
    #[deprecated(note = "the gateway stores chunk objects only; use over_chunk_objects")]
    pub fn over_sdk_with_publication_fence<F>(
        open: F,
        options: GatewayOptions,
        bucket_hint: impl Into<String>,
    ) -> Result<Self, ObjectError>
    where
        F: Fn() -> Result<RemoteMetaClient, ObjectError> + Send + Sync + 'static,
    {
        open()?;
        Ok(Self::over_chunk_objects(open, options, bucket_hint))
    }
}

impl ClusterGateway {
    /// A gateway whose connections are metadata clients opened with `open`, storing objects as chunk
    /// manifests. The default `copy` of [`ObjectPlane`] reads and writes the bytes, which is the copy
    /// a chunk object has (no extent is shared, so no page is ever owned by two objects).
    pub fn over_chunk_objects<F>(open: F, options: GatewayOptions, bucket_hint: impl Into<String>) -> Self
    where
        F: Fn() -> Result<RemoteMetaClient, ObjectError> + Send + Sync + 'static,
    {
        let plane_options = options.clone();
        Self::new(
            move || Ok(Box::new(ChunkPlane::new(open()?, plane_options.clone())) as Box<dyn ObjectPlane>),
            options,
            bucket_hint,
        )
    }

    /// A gateway over independent metadata groups using an immutable shard map.
    /// Every connection owns one ordinary chunk plane per group. Key-routed
    /// buckets have a bounded, ordered LIST across all their groups; the existing
    /// per-group catalog limits and chunk/page wire formats remain in force.
    /// The factory must return clients in the map's shard order. Retained-version
    /// aliases that would cross group ownership are refused rather than sharing
    /// extents with an independent page reclaimer.
    pub fn over_partitioned_chunk_objects<F>(
        open: F,
        map: std::sync::Arc<super::shard_router::ShardMap>,
        options: GatewayOptions,
        bucket_hint: impl Into<String>,
    ) -> Result<Self, ObjectError>
    where
        F: Fn() -> Result<Vec<RemoteMetaClient>, ObjectError> + Send + Sync + 'static,
    {
        if map.shards().len() > 64 {
            return Err(ObjectError::InvalidArgument("a partitioned gateway supports at most 64 metadata groups".into()));
        }
        let plane_options = options.clone();
        Ok(Self::new(
            move || {
                let clients = open()?;
                let planes = clients.into_iter().map(|client| {
                    Box::new(ChunkPlane::new(client, plane_options.clone())) as Box<dyn ObjectPlane>
                }).collect();
                Ok(Box::new(super::partitioned_chunk_plane::PartitionedChunkPlane::new(
                    std::sync::Arc::clone(&map), planes,
                )?) as Box<dyn ObjectPlane>)
            },
            options,
            bucket_hint,
        ))
    }

}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunk_manifest::{CHUNK_FLAG_SEALED, CHUNK_KIND_PAGED};
    use crate::chunk_object::build_manifest;

    fn extent(chunk_id: u64, object_offset: u64, length: u64, digest_byte: u8) -> ChunkExtent {
        ChunkExtent {
            group: "group-a".into(),
            volume_id: 0,
            chunk_id,
            kind: CHUNK_KIND_PAGED,
            object_offset,
            chunk_offset: 3 * 4096,
            length,
            flags: CHUNK_FLAG_SEALED,
            digest: vec![digest_byte; 32],
            footer_crc: 0,
            footer_sha256: Vec::new(),
        }
    }

    #[test]
    fn a_chunk_manifest_is_shown_with_one_identity_per_extent_and_two_writes_never_share_one() {
        let manifest = build_manifest("b", "k", 4, 4096, vec![extent(7, 0, 100, 1), extent(8, 100, 50, 2)]).unwrap();
        let shown = head(&manifest);
        assert_eq!((shown.generation, shown.length, shown.deleted, shown.extents.len()), (4, 150, false, 2));
        assert_eq!(shown.extents[0].page_index, 3, "the first page of the run");
        assert_eq!((shown.extents[1].object_offset, shown.extents[1].length), (100, 50));
        // the same extent is the same identity wherever it is read from, which is what the resolve relies on
        assert_eq!(shown.extents[1], identity_extent(&manifest.extents[1], 4096));
        // an append that adds an extent leaves the earlier identities as they were
        let grown = build_manifest("b", "k", 5, 4096, vec![extent(7, 0, 100, 1), extent(8, 100, 50, 2), extent(9, 150, 10, 3)]).unwrap();
        assert_eq!(head(&grown).extents[..2], shown.extents[..]);
        // two writes of the same bytes at the same offset allocate their own pages, so they differ
        let twin = identity_extent(&extent(9, 150, 10, 3), 4096);
        let other = identity_extent(&extent(10, 150, 10, 3), 4096);
        assert_ne!(twin, other);
        // and a deleted object shows none
        let tombstone = ChunkManifest { format_version: 1, bucket: "b".into(), key: "k".into(), generation: 6, deleted: true, ..Default::default() };
        assert!(head(&tombstone).extents.is_empty() && head(&tombstone).deleted);
    }
}
