// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! A single gateway over independent, bounded metadata groups.
//!
//! Object operations keep the configured stable hash placement. Listing merges
//! at most one bounded page from each group and retains only the requested page,
//! so its scratch space does not grow with the resident namespace. The map is
//! immutable for the lifetime of the store; this is not an online migration API.

use super::cluster_gateway::{AppendContext, ObjectPlane, PlaneFailure, WholeObjectRead};
use super::shard_router::{RouteMode, ShardMap};
use crate::chunk_manifest::ChunkAttributes;
use crate::object_manifest::{ManifestListPage, ManifestSummary, ObjectManifest};
use crate::ObjectError;
use matrixobject_client::AppendObservation;
use std::collections::BTreeMap;
use std::sync::Arc;

pub(crate) struct PartitionedChunkPlane {
    map: Arc<ShardMap>,
    planes: Vec<Box<dyn ObjectPlane>>,
}

impl PartitionedChunkPlane {
    pub(crate) fn new(map: Arc<ShardMap>, planes: Vec<Box<dyn ObjectPlane>>) -> Result<Self, ObjectError> {
        if planes.is_empty() || planes.len() != map.shards().len() {
            return Err(ObjectError::InvalidArgument(
                "one chunk plane is required per metadata shard".into(),
            ));
        }
        Ok(Self { map, planes })
    }

    fn plane(&mut self, bucket: &str, key: &str) -> &mut dyn ObjectPlane {
        let shard = self.map.shard_of(bucket, key);
        &mut *self.planes[shard]
    }

    fn merged_list(&mut self, bucket: &str, after: Option<&str>, limit: u32) -> Result<ManifestListPage, ObjectError> {
        crate::validate_bucket(bucket)?;
        if !(1..=32).contains(&limit) {
            return Err(ObjectError::InvalidArgument(
                "partitioned listing limit must be 1..=32".into(),
            ));
        }
        if let Some(after) = after.filter(|key| !key.is_empty()) {
            crate::validate_key(after)?;
        }
        let mut entries: BTreeMap<String, ManifestSummary> = BTreeMap::new();
        let mut has_more = false;
        for (index, plane) in self.planes.iter_mut().enumerate() {
            // Fetch every shard, including ones whose first key sorts after this
            // page: a failed shard must never be reported as an empty shard.
            let page = plane.list(bucket, after, limit)?;
            if page.bucket != bucket
                || page.entries.len() > limit as usize
                || (page.has_more && page.entries.is_empty())
                || page.entries.windows(2).any(|pair| pair[0].key >= pair[1].key)
            {
                return Err(ObjectError::Corruption("invalid partitioned listing page".into()));
            }
            has_more |= page.has_more;
            for summary in page.entries {
                crate::validate_key(&summary.key)?;
                if summary.generation == 0
                    || (summary.deleted && summary.length != 0)
                    || !summary.bucket.is_empty()
                    || after.is_some_and(|after| summary.key.as_str() <= after)
                    || self.map.shard_of(bucket, &summary.key) != index
                {
                    return Err(ObjectError::Corruption(
                        "partitioned listing entry violates its route or cursor".into(),
                    ));
                }
                if entries.insert(summary.key.clone(), summary).is_some() {
                    return Err(ObjectError::Corruption("duplicate partitioned listing entry".into()));
                }
                if entries.len() > limit as usize {
                    entries.pop_last();
                    has_more = true;
                }
            }
        }
        Ok(ManifestListPage {
            version: 1,
            bucket: bucket.into(),
            entries: entries.into_values().collect(),
            has_more,
            revision: Vec::new(),
        })
    }
}

impl ObjectPlane for PartitionedChunkPlane {
    fn encode_append_observation(&mut self, observation: &(dyn std::any::Any + Send + Sync)) -> Option<Vec<u8>> {
        // Every member is a ChunkPlane; its evidence encoding is independent of
        // the metadata connection. Verification below always selects the owner.
        self.planes[0].encode_append_observation(observation)
    }

    fn verify_append_observation_wire(
        &mut self,
        bytes: &[u8],
        bucket: &str,
        key: &str,
        offset: u64,
        length: u64,
    ) -> Result<Option<bool>, ObjectError> {
        self.plane(bucket, key)
            .verify_append_observation_wire(bytes, bucket, key, offset, length)
    }

    fn verify_append_observation(
        &mut self,
        observation: &(dyn std::any::Any + Send + Sync),
        bucket: &str,
        key: &str,
        offset: u64,
        length: u64,
    ) -> Result<bool, ObjectError> {
        self.plane(bucket, key)
            .verify_append_observation(observation, bucket, key, offset, length)
    }

    fn verify_append_observations(
        &mut self,
        bucket: &str,
        key: &str,
        ranges: &[matrixobject_client::AppendObservationRange<'_>],
    ) -> Result<bool, ObjectError> {
        self.plane(bucket, key).verify_append_observations(bucket, key, ranges)
    }

    fn read_manifest(&mut self, bucket: &str, key: &str) -> Result<ObjectManifest, ObjectError> {
        self.plane(bucket, key).read_manifest(bucket, key)
    }

    fn read_manifest_with_attributes(
        &mut self,
        bucket: &str,
        key: &str,
    ) -> Result<(ObjectManifest, ChunkAttributes), ObjectError> {
        self.plane(bucket, key).read_manifest_with_attributes(bucket, key)
    }

    fn write(
        &mut self,
        bucket: &str,
        key: &str,
        expected: Option<ObjectManifest>,
        data: &[u8],
    ) -> Result<ObjectManifest, PlaneFailure> {
        self.plane(bucket, key).write(bucket, key, expected, data)
    }

    fn write_with(
        &mut self,
        bucket: &str,
        key: &str,
        expected: Option<ObjectManifest>,
        data: &[u8],
        attributes: &ChunkAttributes,
    ) -> Result<ObjectManifest, PlaneFailure> {
        self.plane(bucket, key)
            .write_with(bucket, key, expected, data, attributes)
    }

    fn append(&mut self, expected: ObjectManifest, data: &[u8]) -> Result<ObjectManifest, PlaneFailure> {
        self.plane(&expected.bucket, &expected.key).append(expected, data)
    }

    fn append_best(&mut self, expected: ObjectManifest, data: &[u8]) -> Result<ObjectManifest, PlaneFailure> {
        self.plane(&expected.bucket, &expected.key).append_best(expected, data)
    }

    fn append_with_attempt(
        &mut self,
        bucket: &str,
        key: &str,
        expected: Option<ObjectManifest>,
        data: &[u8],
        attributes: &ChunkAttributes,
        context: AppendContext,
    ) -> Result<ObjectManifest, PlaneFailure> {
        self.plane(bucket, key)
            .append_with_attempt(bucket, key, expected, data, attributes, context)
    }

    fn append_with_attempt_observation(
        &mut self,
        bucket: &str,
        key: &str,
        expected: Option<ObjectManifest>,
        data: &[u8],
        attributes: &ChunkAttributes,
        context: AppendContext,
    ) -> Result<(ObjectManifest, Option<AppendObservation>), PlaneFailure> {
        self.plane(bucket, key)
            .append_with_attempt_observation(bucket, key, expected, data, attributes, context)
    }

    fn read(&mut self, bucket: &str, key: &str) -> Result<(ObjectManifest, Vec<u8>), ObjectError> {
        self.plane(bucket, key).read(bucket, key)
    }

    fn read_whole(&mut self, bucket: &str, key: &str) -> Result<Option<WholeObjectRead>, ObjectError> {
        self.plane(bucket, key).read_whole(bucket, key)
    }

    fn read_http_range(
        &mut self,
        bucket: &str,
        key: &str,
        header: &str,
    ) -> Result<Option<(super::http::ResolvedRange, WholeObjectRead)>, ObjectError> {
        self.plane(bucket, key).read_http_range(bucket, key, header)
    }

    fn read_range(
        &mut self,
        bucket: &str,
        key: &str,
        offset: u64,
        length: u64,
    ) -> Result<(ObjectManifest, Vec<u8>), ObjectError> {
        self.plane(bucket, key).read_range(bucket, key, offset, length)
    }

    fn delete(&mut self, bucket: &str, key: &str) -> Result<ObjectManifest, ObjectError> {
        self.plane(bucket, key).delete(bucket, key)
    }

    fn delete_at(&mut self, expected: &ObjectManifest) -> Result<ObjectManifest, ObjectError> {
        self.plane(&expected.bucket, &expected.key).delete_at(expected)
    }

    fn update_attributes(
        &mut self,
        expected: &ObjectManifest,
        attributes: &ChunkAttributes,
    ) -> Result<ObjectManifest, PlaneFailure> {
        self.plane(&expected.bucket, &expected.key)
            .update_attributes(expected, attributes)
    }

    fn publish_unchanged(&mut self, expected: &ObjectManifest) -> Result<ObjectManifest, PlaneFailure> {
        self.plane(&expected.bucket, &expected.key).publish_unchanged(expected)
    }

    fn alias(
        &mut self,
        bucket: &str,
        from_key: &str,
        to_key: &str,
        expected: Option<&ObjectManifest>,
    ) -> Result<ObjectManifest, PlaneFailure> {
        if self.map.shard_of(bucket, from_key) != self.map.shard_of(bucket, to_key) {
            // Sharing chunk extents across independent metadata ownership domains
            // would let one group's reclaimer free another group's live pages.
            return Err(
                ObjectError::InvalidArgument("a retained-version alias cannot cross metadata shards".into()).into(),
            );
        }
        self.plane(bucket, from_key).alias(bucket, from_key, to_key, expected)
    }

    fn list(&mut self, bucket: &str, after: Option<&str>, limit: u32) -> Result<ManifestListPage, ObjectError> {
        if self.map.mode_of(bucket) == RouteMode::Bucket {
            self.plane(bucket, "").list(bucket, after, limit)
        } else {
            self.merged_list(bucket, after, limit)
        }
    }
}

#[cfg(test)]
#[path = "partitioned_chunk_plane_tests.rs"]
mod tests;
