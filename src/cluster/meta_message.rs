// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! One encoder and one decoder per metaserver message, shared by both ends.
//!
//! # WHY THE CLIENT AND THE SERVER DO NOT EACH HAVE THEIR OWN
//!
//! A wire format written twice is two formats that happen to agree today. So the request is
//! built here and parsed here, the reply is built here and parsed here, and
//! [`crate::cluster::meta_client`] and [`crate::cluster::meta_server`] are both callers.
//!
//! # THE VERBS ARE THE ONES THE CONTROL PLANE ALREADY HAS
//!
//! Every request here names a method that already exists on this store's control plane:
//! `heartbeat_placement_node`, `expire_placement_node_heartbeats`, `plan_object_placement`,
//! `commit_object_placement`. The facade in `src/store/core/readiness_catalog/` has been
//! request-shaped since before there was a socket -- register, heartbeat, plan, commit,
//! resolve, discover -- and inventing a parallel vocabulary beside it would leave two names
//! for every operation and a reader with no way to tell which one the store believes.
//!
//! # WHAT A NODE LOOKS LIKE ON THE WIRE, AND WHAT IS LEFT OFF
//!
//! A node in the roster is a `PlacementNode`: nineteen fields, three of which are health
//! structures carrying about a hundred fields of telemetry between them -- `NodePageHealth`
//! alone has thirty-eight, and `NodeMetaHealth` nests a control proof and a route-cache
//! status.
//!
//! [`PlacementNodeSummary`] carries the sixteen that are not telemetry, and **registration is not
//! a verb here at all**. Both of those are deliberate:
//!
//! * Writing a hundred-and-ten-field wire codec by hand is a hundred and ten chances to drop
//!   a field silently, and the only existing byte encoding for `PlacementNode` is inlined in
//!   `PlacementSnapshot::to_bytes` -- a durable format with thirty-two readable versions and
//!   fourteen checksum-material functions behind it. Sharing that is the right move and it is
//!   a change to a durable encoder, which is its own piece of work.
//! * So a node joins this metaserver's roster in the metaserver's own process, at startup,
//!   and the socket carries the operations that keep it current and place objects on it.
//!   That is the honest shape of this slice rather than a registration verb that drops the
//!   telemetry placement decides on.
//!
//! The narrowing is enforced by the compiler, not by this comment:
//! [`PlacementNodeSummary::from_placement_node`] destructures `PlacementNode` naming **every** field, so a
//! field added to it does not compile until it is either carried or discarded by name.

use crate::cluster::meta_wire::{put_bool, take_bool, MetaRequestCode};
use crate::cluster::wire::{put_str, put_u64, Cursor, StatusCode};
use crate::{ObjectError, ObjectId, ObjectPlacement, PlacementNode, PlacementPlan};
use prost::Message;

/// A node in the roster, as the wire reports it: everything except the telemetry.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PlacementNodeSummary {
    pub node_id: String,
    pub endpoint: String,
    pub service_kind: String,
    pub failure_domain: String,
    pub metadata_eligible: bool,
    pub data_eligible: bool,
    pub gateway_eligible: bool,
    pub draining: bool,
    pub online: bool,
    pub metadata_value_bytes: u64,
    pub capacity_bytes: u64,
    pub used_bytes: u64,
    /// Bytes charged to this node by placements the metaserver has committed.
    pub committed_bytes: u64,
    pub last_heartbeat_ms: u64,
    pub allocator_shard_index: u64,
    pub allocator_shard_count: u64,
}

impl PlacementNodeSummary {
    /// The wire view of a roster node.
    ///
    /// DESTRUCTURED WITHOUT `..` ON PURPOSE. A field added to `PlacementNode` breaks this
    /// function, which is the only form of this narrowing that cannot quietly become an
    /// accident.
    pub fn from_placement_node(node: &PlacementNode) -> Self {
        let PlacementNode {
            node_id,
            endpoint,
            service_kind,
            failure_domain,
            metadata_eligible,
            data_eligible,
            gateway_eligible,
            metadata_value_bytes,
            capacity_bytes,
            used_bytes,
            committed_bytes,
            draining,
            online,
            last_heartbeat_ms,
            page_allocator_shard_index,
            page_allocator_shard_count,
            // DISCARDED ON PURPOSE. The wire view keeps its shape: this field is not sent,
            // and a receiver derives it from the kind in the same way the snapshot decoder
            // does for a record that predates the field. Named rather than swept into `..`
            // so that the next field added here has to be thought about too.
            serves_page_tier: _,
            // DISCARDED, NAMED, AND THE REASON IS THE MODULE NOTE. About a hundred fields of
            // telemetry between the three. A reader of this wire gets a node's identity,
            // eligibility, capacity and clock; it does not get the health the placement
            // policy consults, because that is read where the policy runs.
            meta_health: _,
            page_health: _,
            chunk_health: _,
        } = node;
        Self {
            node_id: node_id.clone(),
            endpoint: endpoint.clone(),
            service_kind: service_kind.clone(),
            failure_domain: failure_domain.clone(),
            metadata_eligible: *metadata_eligible,
            data_eligible: *data_eligible,
            gateway_eligible: *gateway_eligible,
            draining: *draining,
            online: *online,
            metadata_value_bytes: *metadata_value_bytes,
            capacity_bytes: *capacity_bytes,
            used_bytes: *used_bytes,
            committed_bytes: *committed_bytes,
            last_heartbeat_ms: *last_heartbeat_ms,
            allocator_shard_index: *page_allocator_shard_index,
            allocator_shard_count: *page_allocator_shard_count,
        }
    }
}

/// Nodes chosen for an object, and what was skipped choosing them.
///
/// The three skip counts are carried rather than dropped because they are the difference
/// between "this store has nowhere to put your object" and "this store has nowhere to put
/// your object *because four nodes are offline*". A planner that returned only a refusal
/// would make the second question a log-reading exercise on the metaserver's host.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlacementAssignment {
    pub bucket: String,
    pub key: String,
    pub length: u64,
    pub node_ids: Vec<String>,
    pub skipped_draining: u64,
    pub skipped_offline: u64,
    pub skipped_capacity: u64,
    /// What a commit must hand back to prove it is committing this plan.
    pub plan_checksum: String,
}

impl PlacementAssignment {
    pub fn from_plan(plan: &PlacementPlan) -> Self {
        Self {
            bucket: plan.object_id.bucket.as_str().to_string(),
            key: plan.object_id.key.as_str().to_string(),
            length: plan.length,
            node_ids: plan.node_ids.clone(),
            skipped_draining: plan.skipped_draining,
            skipped_offline: plan.skipped_offline,
            skipped_capacity: plan.skipped_capacity,
            plan_checksum: plan.plan_checksum.clone(),
        }
    }
}

/// A placement the metaserver has committed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommittedPlacement {
    pub bucket: String,
    pub key: String,
    pub version: u64,
    pub length: u64,
    pub node_ids: Vec<String>,
    pub update_time_ms: u64,
}

impl CommittedPlacement {
    pub fn from_placement(placement: &ObjectPlacement) -> Self {
        Self {
            bucket: placement.object_id.bucket.as_str().to_string(),
            key: placement.object_id.key.as_str().to_string(),
            version: placement.version,
            length: placement.length,
            node_ids: placement.node_ids.clone(),
            update_time_ms: placement.update_time_ms,
        }
    }

    pub fn into_placement(self) -> ObjectPlacement {
        ObjectPlacement {
            object_id: object_id(&self.bucket, &self.key),
            version: self.version,
            length: self.length,
            node_ids: self.node_ids,
            group_bytes: Vec::new(),
            update_time_ms: self.update_time_ms,
        }
    }
}

/// An object's identity from its two names.
pub fn object_id(bucket: &str, key: &str) -> ObjectId {
    ObjectId {
        bucket: bucket.into(),
        key: key.into(),
    }
}

/// A request as both ends understand it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MetaRequest {
    Features(super::features_commands::FeaturesRequest),
    LogChunk(super::log_chunk_commands::LogChunkRequest),
    NativeObject(super::native_object_commands::NativeObjectRequest),
    PublishChunkManifest(crate::chunk_catalog::ChunkOutcome),
    ReadChunkManifest {
        bucket: String,
        key: String,
    },
    ListChunkManifests(crate::object_manifest::ManifestListRequest),
    PlanAppendRoutes(super::append_plan::AppendPlanRequest),
    StagedAllocation(crate::staged_allocation::StagedAllocationRequest),
    ManifestRetention(crate::manifest_retention::ManifestRetentionRequest),
    ListManifests(crate::object_manifest::ManifestListRequest),
    Membership(super::MembershipRequest),
    ChunkCatalog(super::ChunkCatalogCommand),
    ReadChunkRoute { placement_id: String },
    ReadChunkRoutes { placement_ids: Vec<String> },
    ReadChunkRoutesWide { placement_ids: Vec<String> },
    ListChunkRoutes { after: String, limit: u32 },
    AllocateObjectPages {
        page_count: u32,
    },
    ReadManifest {
        bucket: String,
        key: String,
    },
    ReadManifestRoutes {
        bucket: String,
        key: String,
    },
    ReadManifestRoutesWide {
        bucket: String,
        key: String,
    },
    ReadManifestRoutesBatch {
        objects: Vec<(String, String)>,
    },
    /// The extents overlapping `offset..offset + length`, the cached digest, and their routes.
    ReadManifestRange {
        bucket: String,
        key: String,
        offset: u64,
        length: u64,
    },
    PublishManifest {
        outcome: crate::object_manifest::ManifestOutcome,
        update_time_ms: u64,
    },
    GroupIdentity,
    CommitObjectPlacementIfCurrent {
        placement: CommittedPlacement,
        expected: Option<CommittedPlacement>,
        expected_plan_checksum: String,
    },
    ReportChunkNode {
        node_id: String,
        expected_endpoint: String,
        used_bytes: u64,
        capacity_bytes: u64,
        online: bool,
    },
    HeartbeatChunkNode {
        node_id: String,
        expected_endpoint: String,
        used_bytes: u64,
        capacity_bytes: u64,
        online: bool,
        now_ms: u64,
    },
    HeartbeatRootNode {
        node_id: String,
        used_bytes: u64,
        capacity_bytes: u64,
        draining: bool,
        online: bool,
        now_ms: u64,
    },
    ExpireRootNodeHeartbeats {
        ttl_ms: u64,
        now_ms: u64,
    },
    ListRootNodes,
    ReadChunkGroup {
        placement_id: String,
    },
    PlanObjectPlacement {
        bucket: String,
        key: String,
        length: u64,
        replica_count: u64,
    },
    PlanObjectPlacementRoutes {
        bucket: String,
        key: String,
        length: u64,
        replica_count: u64,
    },
    PlanObjectWriteRoutes {
        bucket: String,
        key: String,
        length: u64,
        replica_count: u64,
    },
    PlanObjectWriteRoutesWide {
        bucket: String,
        key: String,
        length: u64,
        replica_count: u64,
    },
    CommitObjectPlacement {
        placement: CommittedPlacement,
        expected_plan_checksum: String,
    },
    ReadObjectRootPlacement {
        bucket: String,
        key: String,
    },
    Ping,
}

impl MetaRequest {
    pub fn code(&self) -> MetaRequestCode {
        match self {
            MetaRequest::AllocateObjectPages { .. } => MetaRequestCode::AllocateObjectPages,
            MetaRequest::ReadManifest { .. } => MetaRequestCode::ReadManifest,
            MetaRequest::ReadManifestRoutes { .. } => MetaRequestCode::ReadManifestRoutes,
            MetaRequest::ReadManifestRoutesWide { .. } => MetaRequestCode::ReadManifestRoutesWide,
            MetaRequest::ReadManifestRoutesBatch { .. } => MetaRequestCode::ReadManifestRoutesBatch,
            MetaRequest::ReadManifestRange { .. } => MetaRequestCode::ReadManifestRange,
            MetaRequest::PublishManifest { .. } => MetaRequestCode::PublishManifest,
            MetaRequest::Membership(_) => MetaRequestCode::Membership,
            MetaRequest::ChunkCatalog(_) => MetaRequestCode::ChunkCatalog,
            MetaRequest::ReadChunkRoute { .. } => MetaRequestCode::ReadChunkRoute,
            MetaRequest::ReadChunkRoutes { .. } => MetaRequestCode::ReadChunkRoutes,
            MetaRequest::ReadChunkRoutesWide { .. } => MetaRequestCode::ReadChunkRoutesWide,
            MetaRequest::ListChunkRoutes { .. } => MetaRequestCode::ListChunkRoutes,
            MetaRequest::ListManifests(_) => MetaRequestCode::ListManifests,
            MetaRequest::ManifestRetention(_) => MetaRequestCode::ManifestRetention,
            MetaRequest::StagedAllocation(_) => MetaRequestCode::StagedAllocation,
            MetaRequest::Features(_) => MetaRequestCode::Features,
            MetaRequest::LogChunk(_) => MetaRequestCode::LogChunk,
            MetaRequest::NativeObject(_) => MetaRequestCode::NativeObject,
            MetaRequest::PublishChunkManifest(_) => MetaRequestCode::PublishChunkManifest,
            MetaRequest::ReadChunkManifest { .. } => MetaRequestCode::ReadChunkManifest,
            MetaRequest::ListChunkManifests(_) => MetaRequestCode::ListChunkManifests,
            MetaRequest::PlanAppendRoutes(_) => MetaRequestCode::PlanAppendRoutes,
            MetaRequest::GroupIdentity => MetaRequestCode::GroupIdentity,
            MetaRequest::HeartbeatRootNode { .. } => MetaRequestCode::HeartbeatRootNode,
            MetaRequest::ReportChunkNode { .. } => MetaRequestCode::ReportChunkNode,
            MetaRequest::HeartbeatChunkNode { .. } => MetaRequestCode::HeartbeatChunkNode,
            MetaRequest::ExpireRootNodeHeartbeats { .. } => {
                MetaRequestCode::ExpireRootNodeHeartbeats
            }
            MetaRequest::ListRootNodes => MetaRequestCode::ListRootNodes,
            MetaRequest::ReadChunkGroup { .. } => MetaRequestCode::ReadChunkGroup,
            MetaRequest::PlanObjectPlacement { .. } => MetaRequestCode::PlanObjectPlacement,
            MetaRequest::PlanObjectPlacementRoutes { .. } => MetaRequestCode::PlanObjectPlacementRoutes,
            MetaRequest::PlanObjectWriteRoutes { .. } => MetaRequestCode::PlanObjectWriteRoutes,
            MetaRequest::PlanObjectWriteRoutesWide { .. } => MetaRequestCode::PlanObjectWriteRoutesWide,
            MetaRequest::CommitObjectPlacement { .. } => MetaRequestCode::CommitObjectPlacement,
            MetaRequest::CommitObjectPlacementIfCurrent { .. } => {
                MetaRequestCode::CommitObjectPlacementIfCurrent
            }
            MetaRequest::ReadObjectRootPlacement { .. } => MetaRequestCode::ReadObjectRootPlacement,
            MetaRequest::Ping => MetaRequestCode::Ping,
        }
    }

    pub fn encode_payload(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            MetaRequest::AllocateObjectPages { page_count } => {
                return super::conditional_requests::AllocateObjectPages {
                    version: 1,
                    page_count: *page_count,
                }
                .encode_to_vec();
            }
            MetaRequest::ReadManifest { bucket, key }
            | MetaRequest::ReadChunkManifest { bucket, key }
            | MetaRequest::ReadManifestRoutes { bucket, key }
            | MetaRequest::ReadManifestRoutesWide { bucket, key } => {
                return super::conditional_requests::ManifestRead {
                    version: 1,
                    bucket: bucket.clone(),
                    key: key.clone(),
                }
                .encode_to_vec();
            }
            MetaRequest::ReadManifestRange { bucket, key, offset, length } => {
                return manifest_range_read::ManifestRangeRead::new(bucket, key, *offset, *length)
                    .encode_to_vec();
            }
            MetaRequest::ReadManifestRoutesBatch { objects } => {
                return super::conditional_requests::ManifestReads {
                    version: 1,
                    reads: objects.iter().map(|(bucket, key)| {
                        super::conditional_requests::ManifestRead {
                            version: 1,
                            bucket: bucket.clone(),
                            key: key.clone(),
                        }
                    }).collect(),
                }.encode_to_vec();
            }
            MetaRequest::PublishManifest {
                outcome,
                update_time_ms,
            } => {
                return super::conditional_requests::ManifestPublish {
                    version: 1,
                    outcome: Some(outcome.clone()),
                    update_time_ms: *update_time_ms,
                }
                .encode_to_vec();
            }
            MetaRequest::Membership(value) => return value.encode_to_vec(),
            MetaRequest::ChunkCatalog(value) => return value.encode_to_vec(),
            MetaRequest::ReadChunkRoute { placement_id } => return super::chunk_group_route::RouteRead { version: 1, placement_id: placement_id.clone() }.encode_to_vec(),
            MetaRequest::ReadChunkRoutes { placement_ids }
            | MetaRequest::ReadChunkRoutesWide { placement_ids } => return super::chunk_group_route::RouteReads { version: 1, placement_ids: placement_ids.clone() }.encode_to_vec(),
            MetaRequest::ListChunkRoutes { after, limit } => return super::chunk_group_route::RoutePageRead { version: 1, after: after.clone(), limit: *limit }.encode_to_vec(),
            MetaRequest::ListManifests(request) | MetaRequest::ListChunkManifests(request) => return request.encode_to_vec(),
            MetaRequest::ManifestRetention(request) => return request.encode_to_vec(),
            MetaRequest::StagedAllocation(request) => return request.encode_to_vec(),
            MetaRequest::Features(request) => return request.encode_to_vec(),
            MetaRequest::LogChunk(request) => return request.encode_to_vec(),
            MetaRequest::NativeObject(request) => return request.encode_to_vec(),
            // An outcome that cannot be framed encodes to nothing, which the server refuses by name.
            MetaRequest::PublishChunkManifest(outcome) => return outcome.to_bytes().unwrap_or_default(),
            MetaRequest::PlanAppendRoutes(request) => return request.encode_to_vec(),
            MetaRequest::GroupIdentity => {}
            MetaRequest::CommitObjectPlacementIfCurrent {
                placement,
                expected,
                expected_plan_checksum,
            } => {
                return super::conditional_requests::PlacementCommit {
                    version: 1,
                    placement: Some(placement.into()),
                    expected: expected.as_ref().map(Into::into),
                    plan_checksum: expected_plan_checksum.clone(),
                }
                .encode_to_vec();
            }
            MetaRequest::ReportChunkNode {
                node_id,
                expected_endpoint,
                used_bytes,
                capacity_bytes,
                online,
            } => {
                return super::health_report::HealthReport {
                    version: 1,
                    node_id: node_id.clone(),
                    expected_endpoint: expected_endpoint.clone(),
                    used_bytes: *used_bytes,
                    capacity_bytes: *capacity_bytes,
                    online: *online,
                }
                .encode_to_vec();
            }
            MetaRequest::ReadChunkGroup { placement_id } => put_str(&mut out, placement_id),
            MetaRequest::HeartbeatChunkNode {
                node_id,
                expected_endpoint,
                used_bytes,
                capacity_bytes,
                online,
                now_ms,
            } => {
                put_str(&mut out, node_id);
                put_str(&mut out, expected_endpoint);
                put_u64(&mut out, *used_bytes);
                put_u64(&mut out, *capacity_bytes);
                put_bool(&mut out, *online);
                put_u64(&mut out, *now_ms);
            }
            MetaRequest::HeartbeatRootNode {
                node_id,
                used_bytes,
                capacity_bytes,
                draining,
                online,
                now_ms,
            } => {
                put_str(&mut out, node_id);
                put_u64(&mut out, *used_bytes);
                put_u64(&mut out, *capacity_bytes);
                put_bool(&mut out, *draining);
                put_bool(&mut out, *online);
                put_u64(&mut out, *now_ms);
            }
            MetaRequest::ExpireRootNodeHeartbeats { ttl_ms, now_ms } => {
                put_u64(&mut out, *ttl_ms);
                put_u64(&mut out, *now_ms);
            }
            MetaRequest::ListRootNodes | MetaRequest::Ping => {}
            MetaRequest::PlanObjectPlacement {
                bucket,
                key,
                length,
                replica_count,
            } | MetaRequest::PlanObjectPlacementRoutes {
                bucket,
                key,
                length,
                replica_count,
            } | MetaRequest::PlanObjectWriteRoutes {
                bucket,
                key,
                length,
                replica_count,
            } | MetaRequest::PlanObjectWriteRoutesWide {
                bucket,
                key,
                length,
                replica_count,
            } => {
                put_str(&mut out, bucket);
                put_str(&mut out, key);
                put_u64(&mut out, *length);
                put_u64(&mut out, *replica_count);
            }
            MetaRequest::CommitObjectPlacement {
                placement,
                expected_plan_checksum,
            } => {
                put_placement(&mut out, placement);
                put_str(&mut out, expected_plan_checksum);
            }
            MetaRequest::ReadObjectRootPlacement { bucket, key } => {
                put_str(&mut out, bucket);
                put_str(&mut out, key);
            }
        }
        out
    }

    /// Read a request from a payload, REFUSING a payload with bytes left over.
    ///
    /// Bytes to spare mean the sender laid the fields out differently from this reader, and
    /// every field this reader did take came out of the wrong place -- a node id read one
    /// field short still parses into a valid string, naming a node nobody asked about.
    pub fn decode(code: MetaRequestCode, payload: &[u8]) -> Result<Self, ObjectError> {
        if code == MetaRequestCode::Membership {
            if payload.len() > 128 {
                return Err(ObjectError::Corruption(
                    "membership request exceeds bound".into(),
                ));
            }
            let value: super::MembershipRequest = super::conditional_requests::decode(payload)?;
            value.validate()?;
            return Ok(Self::Membership(value));
        }
        if code == MetaRequestCode::ReadChunkRoute {
            let request = super::chunk_group_route::RouteRead::from_payload(payload)?;
            return Ok(Self::ReadChunkRoute { placement_id: request.placement_id });
        }
        if code == MetaRequestCode::ReadChunkRoutes {
            let request = super::chunk_group_route::RouteReads::from_payload(payload)?;
            return Ok(Self::ReadChunkRoutes { placement_ids: request.placement_ids });
        }
        if code == MetaRequestCode::ReadChunkRoutesWide {
            let request = super::chunk_group_route::RouteReads::from_wide_payload(payload)?;
            return Ok(Self::ReadChunkRoutesWide { placement_ids: request.placement_ids });
        }
        if code == MetaRequestCode::ListManifests {
            return crate::object_manifest::ManifestListRequest::from_payload(payload).map(Self::ListManifests);
        }
        if code == MetaRequestCode::ListChunkManifests {
            return crate::object_manifest::ManifestListRequest::from_payload(payload).map(Self::ListChunkManifests);
        }
        if code == MetaRequestCode::ReadChunkManifest {
            if payload.len() > 8192 {
                return Err(ObjectError::Corruption("chunk manifest read exceeds bound".into()));
            }
            let value: super::conditional_requests::ManifestRead = super::conditional_requests::decode(payload)?;
            if value.version != 1 {
                return Err(ObjectError::Corruption("chunk manifest read version mismatch".into()));
            }
            crate::validate_bucket(&value.bucket)?;
            crate::validate_key(&value.key)?;
            return Ok(Self::ReadChunkManifest { bucket: value.bucket, key: value.key });
        }
        if code == MetaRequestCode::ManifestRetention {
            return crate::manifest_retention::ManifestRetentionRequest::from_payload(payload).map(Self::ManifestRetention);
        }
        if code == MetaRequestCode::StagedAllocation {
            return crate::staged_allocation::StagedAllocationRequest::from_payload(payload).map(Self::StagedAllocation);
        }
        if code == MetaRequestCode::PlanAppendRoutes {
            return super::append_plan::AppendPlanRequest::from_payload(payload).map(Self::PlanAppendRoutes);
        }
        if code == MetaRequestCode::Features {
            return super::features_commands::FeaturesRequest::from_payload(payload).map(Self::Features);
        }
        if code == MetaRequestCode::NativeObject {
            return super::native_object_commands::NativeObjectRequest::from_payload(payload).map(Self::NativeObject);
        }
        if code == MetaRequestCode::LogChunk {
            return super::log_chunk_commands::LogChunkRequest::from_payload(payload).map(Self::LogChunk);
        }
        if code == MetaRequestCode::ListChunkRoutes {
            let request = super::chunk_group_route::RoutePageRead::from_payload(payload)?;
            return Ok(Self::ListChunkRoutes { after: request.after, limit: request.limit });
        }
        if code == MetaRequestCode::ChunkCatalog {
            return super::ChunkCatalogCommand::from_payload(payload).map(Self::ChunkCatalog);
        }
        if code == MetaRequestCode::ReportChunkNode {
            return super::health_report::decode(payload);
        }
        if code == MetaRequestCode::AllocateObjectPages {
            if payload.len() > 32 {
                return Err(ObjectError::Corruption(
                    "allocation request exceeds bound".into(),
                ));
            }
            let value: super::conditional_requests::AllocateObjectPages =
                super::conditional_requests::decode(payload)?;
            if value.version != 1 || !(1..=4096).contains(&value.page_count) {
                return Err(ObjectError::InvalidArgument(
                    "invalid allocation request".into(),
                ));
            }
            return Ok(Self::AllocateObjectPages {
                page_count: value.page_count,
            });
        }
        if matches!(code, MetaRequestCode::ReadManifest | MetaRequestCode::ReadManifestRoutes
            | MetaRequestCode::ReadManifestRoutesWide) {
            if payload.len() > 8192 {
                return Err(ObjectError::Corruption(
                    "manifest read exceeds bound".into(),
                ));
            }
            let value: super::conditional_requests::ManifestRead =
                super::conditional_requests::decode(payload)?;
            if value.version != 1 {
                return Err(ObjectError::Corruption(
                    "manifest read version mismatch".into(),
                ));
            }
            crate::validate_bucket(&value.bucket)?;
            crate::validate_key(&value.key)?;
            return Ok(match code {
                MetaRequestCode::ReadManifestRoutes => Self::ReadManifestRoutes {
                    bucket: value.bucket, key: value.key,
                },
                MetaRequestCode::ReadManifestRoutesWide => Self::ReadManifestRoutesWide {
                    bucket: value.bucket, key: value.key,
                },
                _ => Self::ReadManifest { bucket: value.bucket, key: value.key },
            });
        }
        if code == MetaRequestCode::ReadManifestRange {
            let value = manifest_range_read::ManifestRangeRead::decode(payload)?;
            return Ok(Self::ReadManifestRange {
                bucket: value.bucket, key: value.key, offset: value.offset, length: value.length,
            });
        }
        if code == MetaRequestCode::ReadManifestRoutesBatch {
            if payload.len() > 256 * 1024 {
                return Err(ObjectError::Corruption(
                    "manifest route batch request exceeds bound".into(),
                ));
            }
            let value: super::conditional_requests::ManifestReads =
                super::conditional_requests::decode(payload)?;
            if value.version != 1 || value.reads.is_empty() || value.reads.len() > 32 {
                return Err(ObjectError::InvalidArgument(
                    "invalid manifest route batch request".into(),
                ));
            }
            let mut objects = Vec::with_capacity(value.reads.len());
            for read in value.reads {
                if read.version != 1 {
                    return Err(ObjectError::Corruption(
                        "manifest route batch entry version mismatch".into(),
                    ));
                }
                crate::validate_bucket(&read.bucket)?;
                crate::validate_key(&read.key)?;
                objects.push((read.bucket, read.key));
            }
            return Ok(Self::ReadManifestRoutesBatch { objects });
        }
        if code == MetaRequestCode::PublishChunkManifest {
            if payload.len() > 2 * 1024 * 1024 + 256 {
                return Err(ObjectError::Corruption(
                    "chunk manifest publication exceeds bound".into(),
                ));
            }
            return Ok(Self::PublishChunkManifest(crate::chunk_catalog::ChunkOutcome::from_bytes(payload)?));
        }
        if code == MetaRequestCode::PublishManifest {
            if payload.len() > 2 * 1024 * 1024 + 256 {
                return Err(ObjectError::Corruption(
                    "manifest publication exceeds bound".into(),
                ));
            }
            let value: super::conditional_requests::ManifestPublish =
                super::conditional_requests::decode(payload)?;
            if value.version != 1 {
                return Err(ObjectError::Corruption(
                    "manifest publication version mismatch".into(),
                ));
            }
            let outcome = value
                .outcome
                .ok_or_else(|| ObjectError::Corruption("manifest outcome missing".into()))?;
            outcome.validate()?;
            return Ok(Self::PublishManifest {
                outcome,
                update_time_ms: value.update_time_ms,
            });
        }

        if code == MetaRequestCode::CommitObjectPlacementIfCurrent {
            let value: super::conditional_requests::PlacementCommit =
                super::conditional_requests::decode(payload)?;
            if value.version != 1 {
                return Err(ObjectError::Corruption(
                    "unsupported conditional placement version".into(),
                ));
            }
            return Ok(Self::CommitObjectPlacementIfCurrent {
                placement: value
                    .placement
                    .ok_or_else(|| {
                        ObjectError::Corruption("conditional placement is missing".into())
                    })?
                    .into(),
                expected: value.expected.map(Into::into),
                expected_plan_checksum: value.plan_checksum,
            });
        }
        let mut cursor = Cursor::new(payload);
        let request = match code {
            MetaRequestCode::Membership
            | MetaRequestCode::ChunkCatalog
            | MetaRequestCode::ReadChunkRoute
            | MetaRequestCode::ReadChunkRoutes
            | MetaRequestCode::ReadChunkRoutesWide
            | MetaRequestCode::ListChunkRoutes
            | MetaRequestCode::ListManifests
            | MetaRequestCode::ManifestRetention
            | MetaRequestCode::StagedAllocation
            | MetaRequestCode::Features
            | MetaRequestCode::LogChunk
            | MetaRequestCode::NativeObject
            | MetaRequestCode::PlanAppendRoutes
            | MetaRequestCode::ReportChunkNode
            | MetaRequestCode::AllocateObjectPages
            | MetaRequestCode::ReadManifest
            | MetaRequestCode::ReadManifestRoutes
            | MetaRequestCode::ReadManifestRoutesWide
            | MetaRequestCode::ReadManifestRoutesBatch
            | MetaRequestCode::ReadManifestRange
            | MetaRequestCode::PublishManifest
            | MetaRequestCode::PublishChunkManifest
            | MetaRequestCode::ReadChunkManifest
            | MetaRequestCode::ListChunkManifests
            | MetaRequestCode::CommitObjectPlacementIfCurrent => unreachable!(),
            MetaRequestCode::ReadChunkGroup => MetaRequest::ReadChunkGroup {
                placement_id: cursor.take_str()?,
            },
            MetaRequestCode::HeartbeatChunkNode => MetaRequest::HeartbeatChunkNode {
                node_id: cursor.take_str()?,
                expected_endpoint: cursor.take_str()?,
                used_bytes: cursor.take_u64()?,
                capacity_bytes: cursor.take_u64()?,
                online: take_bool(&mut cursor)?,
                now_ms: cursor.take_u64()?,
            },
            MetaRequestCode::HeartbeatRootNode => MetaRequest::HeartbeatRootNode {
                node_id: cursor.take_str()?,
                used_bytes: cursor.take_u64()?,
                capacity_bytes: cursor.take_u64()?,
                draining: take_bool(&mut cursor)?,
                online: take_bool(&mut cursor)?,
                now_ms: cursor.take_u64()?,
            },
            MetaRequestCode::ExpireRootNodeHeartbeats => MetaRequest::ExpireRootNodeHeartbeats {
                ttl_ms: cursor.take_u64()?,
                now_ms: cursor.take_u64()?,
            },
            MetaRequestCode::ListRootNodes => MetaRequest::ListRootNodes,
            MetaRequestCode::PlanObjectPlacement | MetaRequestCode::PlanObjectPlacementRoutes
            | MetaRequestCode::PlanObjectWriteRoutes
            | MetaRequestCode::PlanObjectWriteRoutesWide => {
                let bucket = cursor.take_str()?;
                let key = cursor.take_str()?;
                let length = cursor.take_u64()?;
                let replica_count = cursor.take_u64()?;
                if code == MetaRequestCode::PlanObjectWriteRoutesWide {
                    MetaRequest::PlanObjectWriteRoutesWide { bucket, key, length, replica_count }
                } else if code == MetaRequestCode::PlanObjectWriteRoutes {
                    MetaRequest::PlanObjectWriteRoutes { bucket, key, length, replica_count }
                } else if code == MetaRequestCode::PlanObjectPlacementRoutes {
                    MetaRequest::PlanObjectPlacementRoutes { bucket, key, length, replica_count }
                } else {
                    MetaRequest::PlanObjectPlacement { bucket, key, length, replica_count }
                }
            },
            MetaRequestCode::CommitObjectPlacement => MetaRequest::CommitObjectPlacement {
                placement: take_placement(&mut cursor)?,
                expected_plan_checksum: cursor.take_str()?,
            },
            MetaRequestCode::ReadObjectRootPlacement => MetaRequest::ReadObjectRootPlacement {
                bucket: cursor.take_str()?,
                key: cursor.take_str()?,
            },
            MetaRequestCode::Ping => MetaRequest::Ping,
            MetaRequestCode::GroupIdentity => MetaRequest::GroupIdentity,
        };
        if cursor.remaining() != 0 {
            return Err(ObjectError::Corruption(format!(
                "a metaserver request of kind {code:?} left {} byte(s) unread, so the sender \
                 laid its fields out differently from this reader",
                cursor.remaining()
            )));
        }
        Ok(request)
    }
}

#[path = "manifest_route_encoding.rs"]
mod manifest_route_encoding;

#[path = "manifest_range_read.rs"]
mod manifest_range_read;
pub use manifest_range_read::ManifestRangeEntry;

#[derive(Clone, PartialEq, Message)]
struct ManifestRoutesPayload {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(message, optional, tag = "2")]
    manifest: Option<crate::object_manifest::ObjectManifest>,
    #[prost(message, repeated, tag = "3")]
    routes: Vec<super::ChunkGroupRoute>,
    #[prost(uint64, tag = "4")]
    publication_fence: u64,
}

#[derive(Clone, PartialEq, Message)]
struct ManifestRoutesBatchPayload {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(message, repeated, tag = "2")]
    objects: Vec<ManifestRoutesPayload>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManifestRouteEntry {
    /// Nonzero requires a leased read of this exact generation before payload I/O.
    pub publication_fence: u64,
    pub manifest: crate::object_manifest::ObjectManifest,
    pub routes: Vec<super::ChunkGroupRoute>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct PlanRoutesPayload {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(bytes, tag = "2")]
    plan: Vec<u8>,
    #[prost(message, repeated, tag = "3")]
    routes: Vec<super::ChunkGroupRoute>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct WritePlanRoutesPayload {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(bytes, tag = "2")]
    plan: Vec<u8>,
    #[prost(message, repeated, tag = "3")]
    routes: Vec<super::ChunkGroupRoute>,
    #[prost(message, optional, tag = "4")]
    current: Option<crate::object_manifest::ObjectManifest>,
}

pub(super) const MAX_PLAN_ROUTE_REPLY_BYTES: usize = 4 * 65536 + 8192;

pub(super) const MAX_MANIFEST_ROUTE_REPLY_BYTES: usize =
    1024 * 1024 + 4 * 65536 + 256;

pub(super) const MAX_MANIFEST_ROUTE_WIDE_REPLY_BYTES: usize =
    1024 * 1024 + 8 * 65536 + 256;

pub(super) const MAX_WRITE_PLAN_REPLY_BYTES: usize = super::MAX_PAYLOAD_BYTES;

pub(super) fn manifest_route_names(
    manifest: &crate::object_manifest::ObjectManifest,
    max_routes: usize,
) -> Vec<String> {
    manifest.extents.iter().map(|extent| extent.group.as_str())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter().take(max_routes).map(str::to_owned).collect()
}

fn validate_manifest_route_payload(
    value: ManifestRoutesPayload,
    max_routes: usize,
) -> Result<ManifestRouteEntry, ObjectError> {
    let manifest = value.manifest.ok_or_else(||
        ObjectError::Corruption("manifest route reply missing manifest".into()))?;
    manifest.validate()?;
    let names = manifest_route_names(&manifest, max_routes);
    if !matches!((value.version, value.publication_fence), (1, 0) | (2, 1..)) || value.routes.len() > max_routes
        || value.routes.iter().any(|route| route.membership_fence().is_err())
        || (!value.routes.is_empty() && names.len() != value.routes.len())
        || value.routes.iter().zip(&names).any(|(route, name)|
            route.group.as_ref().is_none_or(|group| &group.placement_id != name))
    {
        return Err(ObjectError::Corruption("invalid manifest route reply".into()));
    }
    Ok(ManifestRouteEntry { manifest, routes: value.routes, publication_fence: value.publication_fence })
}

/// Reply contents, including a pre-admission leader-routing response.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MetaReply {
    StagedAllocation(crate::staged_allocation::StagedAllocationReply),
    Features(crate::placement_outcome::FeatureTable),
    LogChunk(super::log_chunk_commands::LogChunkReply),
    NativeObject(super::native_object_commands::NativeObjectReply),
    /// The manifest a chunk publication left in the catalog.
    ChunkManifest(crate::chunk_manifest::ChunkManifest),
    AppendPlan(super::append_plan::AppendPlanReply),
    ManifestRetention(crate::manifest_retention::ManifestRetentionReply),
    Manifests(crate::object_manifest::ManifestListPage),
    Membership(super::MembershipStatus),
    ObjectPages(crate::object_manifest::ObjectPageAllocation),
    Manifest(crate::object_manifest::ObjectManifest),
    ManifestRoutes {
        publication_fence: u64,
        manifest: crate::object_manifest::ObjectManifest,
        routes: Vec<super::ChunkGroupRoute>,
    },
    ManifestRoutesBatch {
        objects: Vec<ManifestRouteEntry>,
    },
    /// The answer to a ranged manifest read.
    ManifestRange(ManifestRangeEntry),
    PlanRoutes {
        plan: PlacementAssignment,
        routes: Vec<super::ChunkGroupRoute>,
    },
    WritePlanRoutes {
        current: Option<crate::object_manifest::ObjectManifest>,
        plan: PlacementAssignment,
        routes: Vec<super::ChunkGroupRoute>,
    },
    GroupIdentity(super::MetaGroupIdentity),
    ChunkGroup(super::ChunkGroupConfig),
    ChunkRoute(super::ChunkGroupRoute),
    ChunkRoutes(super::ChunkRouteBatch),
    ChunkRoutePage(super::ChunkRoutePage),
    /// A routing response: this request was not proposed or applied.
    NotLeader,
    PlacementNode(PlacementNodeSummary),
    RootNodes(Vec<PlacementNodeSummary>),
    /// How many nodes this call took offline.
    Expired {
        offline_count: u64,
    },
    Plan(PlacementAssignment),
    Placement(CommittedPlacement),
    /// The metaserver is answering, and this is what it holds.
    Pong {
        node_count: u64,
        placement_count: u64,
        commit_index: u64,
    },
}

impl MetaReply {
    pub(crate) fn payload_len(&self) -> usize {
        let strings = |values: &[String]| {
            values
                .iter()
                .fold(0usize, |n, v| n.saturating_add(4).saturating_add(v.len()))
        };
        match self {
            Self::Membership(value) => value.encoded_len(),
            Self::NotLeader => 0,
            Self::GroupIdentity(identity) => identity.encoded_len(),
            Self::ChunkGroup(group) => group.encoded_len(),
            Self::ChunkRoute(route) => route.encoded_len(),
            Self::ChunkRoutes(routes) => routes.encoded_len(),
            Self::ChunkRoutePage(page) => page.encoded_len(),
            Self::Manifests(page) => page.encoded_len(),
            Self::ManifestRetention(reply) => reply.encoded_len(),
            Self::StagedAllocation(reply) => reply.encoded_len(),
            Self::Features(reply) => reply.encoded_len(),
            Self::LogChunk(reply) => reply.encoded_len(),
            Self::NativeObject(reply) => reply.encoded_len(),
            Self::ChunkManifest(manifest) => manifest.to_bytes().map_or(0, |bytes| bytes.len()),
            Self::AppendPlan(reply) => reply.encoded_len(),
            Self::PlacementNode(node) => node_payload_len(
                &node.node_id,
                &node.endpoint,
                &node.service_kind,
                &node.failure_domain,
            ),
            Self::RootNodes(nodes) => nodes.iter().fold(8usize, |n, node| {
                n.saturating_add(node_payload_len(
                    &node.node_id,
                    &node.endpoint,
                    &node.service_kind,
                    &node.failure_domain,
                ))
            }),
            Self::ObjectPages(value) => value.encoded_len(),
            Self::Manifest(value) => value.encoded_len(),
            Self::ManifestRoutes { manifest, routes, publication_fence } =>
                manifest_route_encoding::single_len(manifest, routes, *publication_fence),
            Self::ManifestRoutesBatch { objects } => manifest_route_encoding::batch_len(objects),
            Self::ManifestRange(entry) => entry.encoded_len(),
            Self::PlanRoutes { plan, routes } => PlanRoutesPayload {
                version: 1, plan: Self::Plan(plan.clone()).encode_payload(), routes: routes.clone(),
            }.encoded_len(),
            Self::WritePlanRoutes { current, plan, routes } => WritePlanRoutesPayload {
                version: 1, plan: Self::Plan(plan.clone()).encode_payload(),
                routes: routes.clone(), current: current.clone(),
            }.encoded_len(),
            Self::Expired { .. } => 8,
            Self::Plan(plan) => 52usize
                .saturating_add(plan.bucket.len())
                .saturating_add(plan.key.len())
                .saturating_add(plan.plan_checksum.len())
                .saturating_add(strings(&plan.node_ids)),
            Self::Placement(placement) => placement_payload_len(placement),
            Self::Pong { .. } => 24,
        }
    }

    pub fn encode_payload(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            MetaReply::ObjectPages(value) => return value.encode_to_vec(),
            MetaReply::Manifest(value) => return value.encode_to_vec(),
            MetaReply::ManifestRoutes { manifest, routes, publication_fence } =>
                return manifest_route_encoding::encode_single(manifest, routes, *publication_fence),
            MetaReply::ManifestRoutesBatch { objects } =>
                return manifest_route_encoding::encode_batch(objects),
            MetaReply::ManifestRange(entry) => return entry.encode(),
            MetaReply::PlanRoutes { plan, routes } => return PlanRoutesPayload {
                version: 1, plan: MetaReply::Plan(plan.clone()).encode_payload(), routes: routes.clone(),
            }.encode_to_vec(),
            MetaReply::WritePlanRoutes { current, plan, routes } => return WritePlanRoutesPayload {
                version: 1, plan: MetaReply::Plan(plan.clone()).encode_payload(),
                routes: routes.clone(), current: current.clone(),
            }.encode_to_vec(),
            MetaReply::Membership(value) => return value.encode_to_vec(),
            MetaReply::NotLeader => {}
            MetaReply::GroupIdentity(identity) => return identity.encode_to_vec(),
            MetaReply::ChunkGroup(group) => return group.encode_to_vec(),
            MetaReply::ChunkRoute(route) => return route.encode_to_vec(),
            MetaReply::ChunkRoutes(routes) => return routes.encode_to_vec(),
            MetaReply::ChunkRoutePage(page) => return page.encode_to_vec(),
            MetaReply::Manifests(page) => return page.encode_to_vec(),
            MetaReply::ManifestRetention(reply) => return reply.encode_to_vec(),
            MetaReply::StagedAllocation(reply) => return reply.encode_to_vec(),
            MetaReply::Features(reply) => return reply.encode_to_vec(),
            MetaReply::LogChunk(reply) => return reply.encode_to_vec(),
            MetaReply::NativeObject(reply) => return reply.encode_to_vec(),
            MetaReply::ChunkManifest(manifest) => return manifest.to_bytes().unwrap_or_default(),
            MetaReply::AppendPlan(reply) => return reply.encode_to_vec(),
            MetaReply::PlacementNode(node) => put_node(&mut out, node),
            MetaReply::RootNodes(nodes) => {
                put_u64(&mut out, nodes.len() as u64);
                for node in nodes {
                    put_node(&mut out, node);
                }
            }
            MetaReply::Expired { offline_count } => put_u64(&mut out, *offline_count),
            MetaReply::Plan(plan) => {
                put_str(&mut out, &plan.bucket);
                put_str(&mut out, &plan.key);
                put_u64(&mut out, plan.length);
                put_u64(&mut out, plan.node_ids.len() as u64);
                for node_id in &plan.node_ids {
                    put_str(&mut out, node_id);
                }
                put_u64(&mut out, plan.skipped_draining);
                put_u64(&mut out, plan.skipped_offline);
                put_u64(&mut out, plan.skipped_capacity);
                put_str(&mut out, &plan.plan_checksum);
            }
            MetaReply::Placement(placement) => put_placement(&mut out, placement),
            MetaReply::Pong {
                node_count,
                placement_count,
                commit_index,
            } => {
                put_u64(&mut out, *node_count);
                put_u64(&mut out, *placement_count);
                put_u64(&mut out, *commit_index);
            }
        }
        out
    }

    /// Read a reply, given the request it answers.
    ///
    /// The request kind is an argument rather than a byte on the reply, because a reply whose
    /// shape is read from the reply itself can be read as the wrong shape. The caller knows
    /// what it asked.
    pub fn decode(code: MetaRequestCode, payload: &[u8]) -> Result<Self, ObjectError> {
        if code == MetaRequestCode::Membership {
            if payload.len() > 2048 {
                return Err(ObjectError::Corruption(
                    "membership reply exceeds bound".into(),
                ));
            }
            let value: super::MembershipStatus = super::conditional_requests::decode(payload)?;
            value.validate()?;
            return Ok(Self::Membership(value));
        }
        if matches!(code, MetaRequestCode::PublishChunkManifest | MetaRequestCode::ReadChunkManifest) {
            if payload.len() > 1024 * 1024 + 64 {
                return Err(ObjectError::Corruption(
                    "chunk manifest reply exceeds bound".into(),
                ));
            }
            return Ok(Self::ChunkManifest(crate::chunk_manifest::ChunkManifest::from_bytes(payload)?));
        }
        if code == MetaRequestCode::AllocateObjectPages {
            if payload.len() > 32 {
                return Err(ObjectError::Corruption(
                    "allocation reply exceeds bound".into(),
                ));
            }
            let value: crate::object_manifest::ObjectPageAllocation =
                super::conditional_requests::decode(payload)?;
            value.validate()?;
            return Ok(Self::ObjectPages(value));
        }
        if matches!(
            code,
            MetaRequestCode::ReadManifest | MetaRequestCode::PublishManifest
        ) {
            if payload.len() > 1024 * 1024 {
                return Err(ObjectError::Corruption(
                    "manifest reply exceeds bound".into(),
                ));
            }
            let value: crate::object_manifest::ObjectManifest =
                super::conditional_requests::decode(payload)?;
            value.validate()?;
            return Ok(Self::Manifest(value));
        }
        if matches!(code, MetaRequestCode::ReadManifestRoutes | MetaRequestCode::ReadManifestRoutesWide) {
            let max_bytes = if code == MetaRequestCode::ReadManifestRoutesWide {
                MAX_MANIFEST_ROUTE_WIDE_REPLY_BYTES
            } else {
                MAX_MANIFEST_ROUTE_REPLY_BYTES
            };
            if payload.len() > max_bytes {
                return Err(ObjectError::Corruption("manifest route reply exceeds bound".into()));
            }
            let value: ManifestRoutesPayload = super::conditional_requests::decode(payload)?;
            let max_routes = if code == MetaRequestCode::ReadManifestRoutesWide { 8 } else { 4 };
            let object = validate_manifest_route_payload(value, max_routes)?;
            return Ok(Self::ManifestRoutes {
                manifest: object.manifest,
                routes: object.routes,
                publication_fence: object.publication_fence,
            });
        }
        if code == MetaRequestCode::ReadManifestRange {
            return Ok(Self::ManifestRange(manifest_range_read::ManifestRangeEntry::decode(payload)?));
        }
        if code == MetaRequestCode::ReadManifestRoutesBatch {
            if payload.len() > super::MAX_PAYLOAD_BYTES {
                return Err(ObjectError::Corruption(
                    "manifest route batch reply exceeds bound".into(),
                ));
            }
            let value: ManifestRoutesBatchPayload =
                super::conditional_requests::decode(payload)?;
            if value.version != 1 || value.objects.is_empty() || value.objects.len() > 32
                || value.objects.iter().any(|entry| entry.publication_fence != value.objects[0].publication_fence) {
                return Err(ObjectError::Corruption(
                    "invalid manifest route batch reply".into(),
                ));
            }
            let objects = value.objects.into_iter()
                .map(|value| validate_manifest_route_payload(value, 4))
                .collect::<Result<Vec<_>, _>>()?;
            return Ok(Self::ManifestRoutesBatch { objects });
        }
        if code == MetaRequestCode::PlanObjectPlacementRoutes {
            if payload.len() > MAX_PLAN_ROUTE_REPLY_BYTES {
                return Err(ObjectError::Corruption("plan route reply exceeds bound".into()));
            }
            let value: PlanRoutesPayload = super::conditional_requests::decode(payload)?;
            if value.version != 1 || value.encode_to_vec() != payload || value.routes.len() > 4 {
                return Err(ObjectError::Corruption("invalid plan route reply".into()));
            }
            let plan = match Self::decode(MetaRequestCode::PlanObjectPlacement, &value.plan)? {
                Self::Plan(plan) => plan,
                _ => unreachable!(),
            };
            if plan.node_ids.len() != value.routes.len()
                || value.routes.iter().zip(&plan.node_ids).any(|(route, id)|
                    route.group.as_ref().is_none_or(|group| &group.placement_id != id)
                    || route.membership_fence().is_err()) {
                return Err(ObjectError::Corruption("plan routes do not match selected groups".into()));
            }
            return Ok(Self::PlanRoutes { plan, routes: value.routes });
        }
        if matches!(code, MetaRequestCode::PlanObjectWriteRoutes | MetaRequestCode::PlanObjectWriteRoutesWide) {
            if payload.len() > MAX_WRITE_PLAN_REPLY_BYTES {
                return Err(ObjectError::Corruption("write plan reply exceeds bound".into()));
            }
            let value: WritePlanRoutesPayload = super::conditional_requests::decode(payload)?;
            let max_routes = if code == MetaRequestCode::PlanObjectWriteRoutesWide { 32 } else { 4 };
            if value.version != 1 || value.encode_to_vec() != payload || value.routes.len() > max_routes {
                return Err(ObjectError::Corruption("invalid write plan reply".into()));
            }
            let plan = match Self::decode(MetaRequestCode::PlanObjectPlacement, &value.plan)? {
                Self::Plan(plan) => plan,
                _ => unreachable!(),
            };
            if plan.node_ids.len() != value.routes.len()
                || value.routes.iter().zip(&plan.node_ids).any(|(route, id)|
                    route.group.as_ref().is_none_or(|group| &group.placement_id != id)
                    || route.membership_fence().is_err()) {
                return Err(ObjectError::Corruption("write plan routes do not match selected groups".into()));
            }
            if let Some(current) = &value.current {
                current.validate()?;
                if current.bucket != plan.bucket || current.key != plan.key {
                    return Err(ObjectError::Corruption("write plan manifest names another object".into()));
                }
            }
            return Ok(Self::WritePlanRoutes {
                current: value.current, plan, routes: value.routes,
            });
        }

        if code == MetaRequestCode::GroupIdentity {
            if payload.len() > 16384 {
                return Err(ObjectError::Corruption(
                    "metadata identity exceeds size bound".into(),
                ));
            }
            let identity: super::MetaGroupIdentity = super::conditional_requests::decode(payload)?;
            identity.validate()?;
            return Ok(Self::GroupIdentity(identity));
        }
        if code == MetaRequestCode::ReadChunkRoute {
            return super::ChunkGroupRoute::from_payload(payload).map(Self::ChunkRoute);
        }
        if code == MetaRequestCode::ReadChunkRoutes {
            return super::chunk_group_route::RouteBatch::from_payload(payload)
                .map(Self::ChunkRoutes);
        }
        if code == MetaRequestCode::ReadChunkRoutesWide {
            return super::chunk_group_route::RouteBatch::from_wide_payload(payload)
                .map(Self::ChunkRoutes);
        }
        if matches!(code, MetaRequestCode::ListManifests | MetaRequestCode::ListChunkManifests) {
            return crate::object_manifest::ManifestListPage::from_payload(payload).map(Self::Manifests);
        }
        if code == MetaRequestCode::ManifestRetention {
            return crate::manifest_retention::ManifestRetentionReply::from_payload(payload).map(Self::ManifestRetention);
        }
        if code == MetaRequestCode::PlanAppendRoutes {
            return super::append_plan::AppendPlanReply::from_payload(payload).map(Self::AppendPlan);
        }
        if code == MetaRequestCode::StagedAllocation {
            return crate::staged_allocation::StagedAllocationReply::from_payload(payload).map(Self::StagedAllocation);
        }
        if code == MetaRequestCode::Features {
            return super::features_commands::reply_from_payload(payload).map(Self::Features);
        }
        if code == MetaRequestCode::NativeObject {
            return super::native_object_commands::NativeObjectReply::from_payload(payload).map(Self::NativeObject);
        }
        if code == MetaRequestCode::LogChunk {
            return super::log_chunk_commands::reply_from_payload(payload).map(Self::LogChunk);
        }
        if code == MetaRequestCode::ListChunkRoutes {
            return super::chunk_group_route::RoutePage::from_payload(payload)
                .map(Self::ChunkRoutePage);
        }
        if code == MetaRequestCode::ReadChunkGroup {
            if payload.len() > 32768 {
                return Err(ObjectError::Corruption(
                    "chunk group response exceeds size bound".into(),
                ));
            }
            let group = super::ChunkGroupConfig::decode(payload).map_err(|_| {
                ObjectError::Corruption("invalid chunk group response protobuf".into())
            })?;
            let normalized = group.normalized_inventory()?;
            if normalized.encode_to_vec() != payload {
                return Err(ObjectError::Corruption(
                    "noncanonical chunk group response".into(),
                ));
            }
            return Ok(MetaReply::ChunkGroup(normalized));
        }
        let mut cursor = Cursor::new(payload);
        let reply = match code {
            MetaRequestCode::Membership
            | MetaRequestCode::AllocateObjectPages
            | MetaRequestCode::ReadManifest
            | MetaRequestCode::ReadManifestRoutes
            | MetaRequestCode::ReadManifestRoutesWide
            | MetaRequestCode::ReadManifestRoutesBatch
            | MetaRequestCode::ReadManifestRange
            | MetaRequestCode::PublishManifest
            | MetaRequestCode::ReadChunkGroup
            | MetaRequestCode::PlanObjectPlacementRoutes
            | MetaRequestCode::PlanObjectWriteRoutes
            | MetaRequestCode::PlanObjectWriteRoutesWide
            | MetaRequestCode::ReadChunkRoute
            | MetaRequestCode::ReadChunkRoutes
            | MetaRequestCode::ReadChunkRoutesWide
            | MetaRequestCode::ListChunkRoutes
            | MetaRequestCode::ListManifests
            | MetaRequestCode::ManifestRetention
            | MetaRequestCode::StagedAllocation
            | MetaRequestCode::Features
            | MetaRequestCode::LogChunk
            | MetaRequestCode::NativeObject
            | MetaRequestCode::PublishChunkManifest
            | MetaRequestCode::ReadChunkManifest
            | MetaRequestCode::ListChunkManifests
            | MetaRequestCode::PlanAppendRoutes
            | MetaRequestCode::GroupIdentity => unreachable!(),
            MetaRequestCode::ChunkCatalog
            | MetaRequestCode::ReportChunkNode
            | MetaRequestCode::HeartbeatRootNode
            | MetaRequestCode::HeartbeatChunkNode => {
                MetaReply::PlacementNode(take_node(&mut cursor)?)
            }
            MetaRequestCode::ListRootNodes => {
                let count = cursor.take_u64()?;
                // BOUNDED BEFORE ANYTHING IS RESERVED. A node is at least this many bytes on
                // the wire even with every string empty, so a count past what is left is a
                // frame to refuse rather than a `Vec` to try to allocate.
                let floor = (count as usize).saturating_mul(MIN_NODE_BYTES);
                if floor > cursor.remaining() {
                    return Err(ObjectError::Corruption(format!(
                        "a metaserver roster claims {count} node(s), which need at least \
                         {floor} byte(s), with only {} left in the frame",
                        cursor.remaining()
                    )));
                }
                let mut nodes = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    nodes.push(take_node(&mut cursor)?);
                }
                MetaReply::RootNodes(nodes)
            }
            MetaRequestCode::ExpireRootNodeHeartbeats => MetaReply::Expired {
                offline_count: cursor.take_u64()?,
            },
            MetaRequestCode::PlanObjectPlacement => {
                let bucket = cursor.take_str()?;
                let key = cursor.take_str()?;
                let length = cursor.take_u64()?;
                let count = cursor.take_u64()?;
                let floor = (count as usize).saturating_mul(4);
                if floor > cursor.remaining() {
                    return Err(ObjectError::Corruption(format!(
                        "a placement plan claims {count} node(s), which need at least {floor} \
                         byte(s), with only {} left in the frame",
                        cursor.remaining()
                    )));
                }
                let mut node_ids = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    node_ids.push(cursor.take_str()?);
                }
                MetaReply::Plan(PlacementAssignment {
                    bucket,
                    key,
                    length,
                    node_ids,
                    skipped_draining: cursor.take_u64()?,
                    skipped_offline: cursor.take_u64()?,
                    skipped_capacity: cursor.take_u64()?,
                    plan_checksum: cursor.take_str()?,
                })
            }
            MetaRequestCode::CommitObjectPlacement
            | MetaRequestCode::CommitObjectPlacementIfCurrent
            | MetaRequestCode::ReadObjectRootPlacement => {
                MetaReply::Placement(take_placement(&mut cursor)?)
            }
            MetaRequestCode::Ping => MetaReply::Pong {
                node_count: cursor.take_u64()?,
                placement_count: cursor.take_u64()?,
                commit_index: cursor.take_u64()?,
            },
        };
        if cursor.remaining() != 0 {
            return Err(ObjectError::Corruption(format!(
                "a metaserver reply to {code:?} left {} byte(s) unread",
                cursor.remaining()
            )));
        }
        Ok(reply)
    }
}

/// The smallest a node summary can be on the wire: four empty strings and the rest.
///
/// A floor, not an estimate, and used only to bound a roster count before a `Vec` is reserved
/// for it: four 4-byte string headers, five 8-byte booleans and seven 8-byte numbers.
const MIN_NODE_BYTES: usize = 4 * 4 + 5 * 8 + 7 * 8;

pub(crate) fn node_payload_len(id: &str, endpoint: &str, kind: &str, domain: &str) -> usize {
    [id, endpoint, kind, domain]
        .iter()
        .fold(MIN_NODE_BYTES, |n, text| n.saturating_add(text.len()))
}

pub(crate) fn placement_payload_len(placement: &CommittedPlacement) -> usize {
    placement.node_ids.iter().fold(
        40usize
            .saturating_add(placement.bucket.len())
            .saturating_add(placement.key.len()),
        |n, id| n.saturating_add(4).saturating_add(id.len()),
    )
}

fn put_node(out: &mut Vec<u8>, node: &PlacementNodeSummary) {
    put_str(out, &node.node_id);
    put_str(out, &node.endpoint);
    put_str(out, &node.service_kind);
    put_str(out, &node.failure_domain);
    put_bool(out, node.metadata_eligible);
    put_bool(out, node.data_eligible);
    put_bool(out, node.gateway_eligible);
    put_bool(out, node.draining);
    put_bool(out, node.online);
    put_u64(out, node.metadata_value_bytes);
    put_u64(out, node.capacity_bytes);
    put_u64(out, node.used_bytes);
    put_u64(out, node.committed_bytes);
    put_u64(out, node.last_heartbeat_ms);
    put_u64(out, node.allocator_shard_index);
    put_u64(out, node.allocator_shard_count);
}

fn take_node(cursor: &mut Cursor<'_>) -> Result<PlacementNodeSummary, ObjectError> {
    Ok(PlacementNodeSummary {
        node_id: cursor.take_str()?,
        endpoint: cursor.take_str()?,
        service_kind: cursor.take_str()?,
        failure_domain: cursor.take_str()?,
        metadata_eligible: take_bool(cursor)?,
        data_eligible: take_bool(cursor)?,
        gateway_eligible: take_bool(cursor)?,
        draining: take_bool(cursor)?,
        online: take_bool(cursor)?,
        metadata_value_bytes: cursor.take_u64()?,
        capacity_bytes: cursor.take_u64()?,
        used_bytes: cursor.take_u64()?,
        committed_bytes: cursor.take_u64()?,
        last_heartbeat_ms: cursor.take_u64()?,
        allocator_shard_index: cursor.take_u64()?,
        allocator_shard_count: cursor.take_u64()?,
    })
}

fn put_placement(out: &mut Vec<u8>, placement: &CommittedPlacement) {
    put_str(out, &placement.bucket);
    put_str(out, &placement.key);
    put_u64(out, placement.version);
    put_u64(out, placement.length);
    put_u64(out, placement.node_ids.len() as u64);
    for node_id in &placement.node_ids {
        put_str(out, node_id);
    }
    put_u64(out, placement.update_time_ms);
}

fn take_placement(cursor: &mut Cursor<'_>) -> Result<CommittedPlacement, ObjectError> {
    let bucket = cursor.take_str()?;
    let key = cursor.take_str()?;
    let version = cursor.take_u64()?;
    let length = cursor.take_u64()?;
    let count = cursor.take_u64()?;
    let floor = (count as usize).saturating_mul(4);
    if floor > cursor.remaining() {
        return Err(ObjectError::Corruption(format!(
            "a placement claims {count} node(s), which need at least {floor} byte(s), with \
             only {} left in the frame",
            cursor.remaining()
        )));
    }
    let mut node_ids = Vec::with_capacity(count as usize);
    for _ in 0..count {
        node_ids.push(cursor.take_str()?);
    }
    Ok(CommittedPlacement {
        bucket,
        key,
        version,
        length,
        node_ids,
        update_time_ms: cursor.take_u64()?,
    })
}

/// Lay out a complete request frame: header then payload.
pub fn encode_meta_request(request: &MetaRequest) -> Vec<u8> {
    if let MetaRequest::NativeObject(native) = request {
        let length = native.encoded_len();
        let mut frame = Vec::with_capacity(crate::cluster::wire::HEADER_BYTES + length);
        encode_native_request_frame(native, length, &mut frame);
        return frame;
    }
    let payload = request.encode_payload();
    let mut frame = Vec::with_capacity(crate::cluster::wire::HEADER_BYTES + payload.len());
    crate::cluster::wire::put_header(&mut frame, request.code() as u8, payload.len());
    frame.extend_from_slice(&payload);
    frame
}

pub(super) fn encode_native_request_frame(
    request: &super::native_object_commands::NativeObjectRequest,
    payload_len: usize,
    frame: &mut Vec<u8>,
) {
    frame.clear();
    frame.reserve(crate::cluster::wire::HEADER_BYTES + payload_len);
    crate::cluster::wire::put_header(frame, MetaRequestCode::NativeObject as u8, payload_len);
    request.encode_raw(frame);
}

#[cfg(test)]
#[test]
fn reusable_native_request_frame_matches_fresh_payload_encoding() {
    use super::native_object_commands::{NativeObjectRead, NativeObjectRequest};
    let request = NativeObjectRequest::query(NativeObjectRead { kind: 4, ..Default::default() });
    let payload = request.encode_to_vec();
    let mut expected = Vec::new();
    crate::cluster::wire::put_header(&mut expected, MetaRequestCode::NativeObject as u8, payload.len());
    expected.extend_from_slice(&payload);

    let mut reused = vec![0xaa; 4096];
    let capacity = reused.capacity();
    encode_native_request_frame(&request, payload.len(), &mut reused);
    assert_eq!(reused.capacity(), capacity);
    assert_eq!(reused, expected);
    assert_eq!(encode_meta_request(&MetaRequest::NativeObject(request)), expected);
}

/// Encode a single route lookup without cloning its placement ID.
pub(super) fn encode_chunk_route_request_frame(placement_id: &String, frame: &mut Vec<u8>) {
    use prost::encoding::{string, uint32};

    let version = 1u32;
    let has_placement_id = !placement_id.is_empty();
    let payload_len = uint32::encoded_len(1, &version)
        + if has_placement_id { string::encoded_len(2, placement_id) } else { 0 };
    frame.clear();
    frame.reserve(crate::cluster::wire::HEADER_BYTES + payload_len);
    crate::cluster::wire::put_header(frame, MetaRequestCode::ReadChunkRoute as u8, payload_len);
    uint32::encode(1, &version, frame);
    if has_placement_id {
        string::encode(2, placement_id, frame);
    }
}

#[cfg(test)]
#[test]
fn reusable_chunk_route_request_frame_matches_fresh_payload_encoding() {
    let mut reused = vec![0xaa; 4096];
    let capacity = reused.capacity();
    for placement_id in ["native-group".into(), "λ".repeat(70), String::new()] {
        encode_chunk_route_request_frame(&placement_id, &mut reused);
        assert_eq!(reused.capacity(), capacity);
        assert_eq!(reused, encode_meta_request(&MetaRequest::ReadChunkRoute { placement_id }));
    }
}

/// Lay out a complete success frame.
pub fn encode_meta_reply(reply: &MetaReply) -> Vec<u8> {
    match reply {
        MetaReply::NativeObject(native) => return encode_protobuf_success_frame(native),
        MetaReply::ChunkRoute(route) => return encode_protobuf_success_frame(route),
        MetaReply::ChunkRoutes(routes) => return encode_protobuf_success_frame(routes),
        MetaReply::ChunkRoutePage(page) => return encode_protobuf_success_frame(page),
        _ => {}
    }
    let manifest_length = match reply {
        MetaReply::ManifestRoutes { manifest, routes, publication_fence } =>
            Some(manifest_route_encoding::single_len(manifest, routes, *publication_fence)),
        MetaReply::ManifestRoutesBatch { objects } => Some(manifest_route_encoding::batch_len(objects)),
        _ => None,
    };
    if let Some(length) = manifest_length {
        let mut frame = Vec::with_capacity(crate::cluster::wire::HEADER_BYTES + length);
        crate::cluster::wire::put_header(&mut frame, StatusCode::Ok as u8, length);
        match reply {
            MetaReply::ManifestRoutes { manifest, routes, publication_fence } =>
                manifest_route_encoding::write_single(manifest, routes, *publication_fence, &mut frame),
            MetaReply::ManifestRoutesBatch { objects } =>
                manifest_route_encoding::write_batch(objects, &mut frame),
            _ => unreachable!(),
        }
        return frame;
    }
    let payload = reply.encode_payload();
    let mut frame = Vec::with_capacity(crate::cluster::wire::HEADER_BYTES + payload.len());
    let status = if matches!(reply, MetaReply::NotLeader) {
        StatusCode::NotLeader
    } else {
        StatusCode::Ok
    };
    crate::cluster::wire::put_header(&mut frame, status as u8, payload.len());
    frame.extend_from_slice(&payload);
    frame
}

fn encode_protobuf_success_frame(reply: &impl Message) -> Vec<u8> {
    let length = reply.encoded_len();
    let mut frame = Vec::with_capacity(crate::cluster::wire::HEADER_BYTES + length);
    crate::cluster::wire::put_header(&mut frame, StatusCode::Ok as u8, length);
    reply.encode_raw(&mut frame);
    frame
}

#[cfg(test)]
#[test]
fn native_reply_frame_matches_fresh_payload_encoding() {
    let reply = MetaReply::NativeObject(super::native_object_commands::NativeObjectReply {
        commit_index: 42,
        ..Default::default()
    });
    let payload = reply.encode_payload();
    let mut expected = Vec::new();
    crate::cluster::wire::put_header(&mut expected, StatusCode::Ok as u8, payload.len());
    expected.extend_from_slice(&payload);
    assert_eq!(encode_meta_reply(&reply), expected);
}

#[cfg(test)]
#[test]
fn chunk_route_reply_frames_encode_directly_and_preserve_the_wire() {
    use super::chunk_group_route::{RouteBatch, RoutePage};
    #[cfg(all(target_os = "linux", feature = "metadata-consensus"))]
    use super::meta_server::native_object_path_tests::allocation_measurement;
    use crate::cluster::wire::HEADER_BYTES;

    let group = super::chunk_groups::tests::config();
    let placement_id = group.placement_id.clone();
    let routes = super::ChunkGroupCatalog::new(vec![group]).unwrap();
    let route = routes.routing_view(&placement_id).unwrap();
    let mut other = route.clone();
    other.group.as_mut().unwrap().placement_id = "group-b".into();
    for (code, reply) in [
        (MetaRequestCode::ReadChunkRoute, MetaReply::ChunkRoute(route.clone())),
        (MetaRequestCode::ReadChunkRoutes, MetaReply::ChunkRoutes(RouteBatch {
            version: 1, routes: vec![route.clone(), other.clone()],
        })),
        (MetaRequestCode::ListChunkRoutes, MetaReply::ChunkRoutePage(RoutePage {
            version: 1, routes: vec![route, other], has_more: false,
        })),
    ] {
        #[cfg(all(target_os = "linux", feature = "metadata-consensus"))]
        allocation_measurement::start();
        let payload = reply.encode_payload();
        let mut expected = Vec::with_capacity(HEADER_BYTES + payload.len());
        crate::cluster::wire::put_header(&mut expected, StatusCode::Ok as u8, payload.len());
        expected.extend_from_slice(&payload);
        #[cfg(all(target_os = "linux", feature = "metadata-consensus"))]
        let baseline = allocation_measurement::finish();

        #[cfg(all(target_os = "linux", feature = "metadata-consensus"))]
        allocation_measurement::start();
        let encoded = encode_meta_reply(&reply);
        #[cfg(all(target_os = "linux", feature = "metadata-consensus"))]
        {
            assert_eq!(allocation_measurement::finish(), (1, expected.len() as u64));
            assert_eq!(baseline, (2, (expected.len() + payload.len()) as u64));
        }
        assert_eq!(encoded, expected);
        assert_eq!(MetaReply::decode(code, &encoded[HEADER_BYTES..]).unwrap(), reply);
    }
}

#[cfg(test)]
#[path = "ordinary_read_protection_wire_tests.rs"]
mod ordinary_read_protection;
