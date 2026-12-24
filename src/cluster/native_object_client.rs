// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Recoverable initialized object I/O. This client does not select the gateway backend.
use super::native_object_commands::{NativeObjectRead, NativeObjectReply, NativeObjectRequest};
use super::{
    AppendIdentity, ChunkGroupConfig, ChunkLogError, ChunkLogReader, LogCallError, LogOpReply,
    LogOpRequest, MetaCallOutcome, MetaReply, MetaRequest, RemoteMetaClient, RemoteReplicaClient,
    ReplicaClientOptions, SealedFooter,
};
use crate::chunk_manifest::{
    ChunkExtent, ChunkManifest, CHUNK_FLAG_SEALED, CHUNK_FLAG_TAIL, CHUNK_KIND_LOG,
    MAX_CHUNK_EXTENTS,
};
use crate::initialized_log_manifest::{
    InitializedChunk, InitializedLogManifest, InitializedReplica, PhysicalMemberBinding,
    CHUNK_MANIFEST_PHYSICAL_FORMAT,
};
use crate::log_chunk_outcome::{WriterLease, MAX_LEASE_TTL_MS};
use crate::native_object_outcome::{
    native_operation::Operation, NativeBegin, NativeExtend, NativePublish, NativeStageRef,
    NativeWriterRenewal,
};
use crate::native_object_state::{
    NativeOwnedChunk, NativeReadPin, NativeStageStart, STAGE_REPLACE, STAGE_REPLACE_RANGE,
};
use crate::ObjectError;
use std::borrow::Cow;
use std::time::{Duration, Instant};

#[cfg(test)]
fn trace_overlapped_route_start<T>(timings: Option<&T>) -> Option<Instant> {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    timings.filter(|_| *ENABLED.get_or_init(|| {
        std::env::var("MATRIXOBJECT_NATIVE_TRACE_PUBLICATION_ROUTES").as_deref() == Ok("true")
    })).map(|_| Instant::now())
}

#[cfg(test)]
fn trace_overlapped_route(operation: &str, start: Option<Instant>, route: Option<Duration>) {
    if let Some((start, route)) = start.zip(route) {
        let replies = start.elapsed().saturating_sub(route);
        eprintln!(
            "NATIVE_CLIENT_ROUTE_OVERLAP operation={operation} metadata_ns={} remaining_probe_ns={}",
            route.as_nanos(), replies.as_nanos(),
        );
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NativeObjectError {
    Refused(ObjectError),
    Data(ChunkLogError),
    /// Keep the original nonce, stage and append identity. Do not create a new attempt.
    Unknown(ObjectError),
}
impl std::fmt::Display for NativeObjectError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(error) => write!(formatter, "{error}"),
            Self::Data(error) => write!(formatter, "{error}"),
            Self::Unknown(error) => {
                write!(formatter, "native operation outcome is unknown: {error}")
            }
        }
    }
}
impl std::error::Error for NativeObjectError {}
impl From<ObjectError> for NativeObjectError {
    fn from(e: ObjectError) -> Self {
        Self::Refused(e)
    }
}
impl From<ChunkLogError> for NativeObjectError {
    fn from(e: ChunkLogError) -> Self {
        Self::Data(e)
    }
}
impl From<LogCallError> for NativeObjectError {
    fn from(e: LogCallError) -> Self {
        match e {
            LogCallError::Transport(e) => Self::Unknown(e),
            e => Self::Data(e.into()),
        }
    }
}
fn invalid(message: &str) -> ObjectError {
    ObjectError::InvalidArgument(message.into())
}

fn unproven_grant(message: &str) -> NativeObjectError {
    NativeObjectError::Unknown(ObjectError::Corruption(message.into()))
}
fn writer_deadline(
    lease: &WriterLease,
    now_ms: u64,
    sent: Instant,
) -> Result<Instant, NativeObjectError> {
    lease
        .validate()
        .map_err(|_| unproven_grant("native reply contains an invalid writer grant"))?;
    let remaining = lease
        .expires_at_ms
        .checked_sub(now_ms)
        .filter(|remaining| now_ms != 0 && *remaining != 0 && *remaining <= MAX_LEASE_TTL_MS)
        .ok_or_else(|| unproven_grant("native writer grant has an invalid remaining deadline"))?;
    let deadline = sent
        .checked_add(Duration::from_millis(remaining))
        .ok_or_else(|| unproven_grant("native writer deadline overflow"))?;
    if deadline <= Instant::now() {
        return Err(unproven_grant(
            "native writer grant expired before confirmation",
        ));
    }
    Ok(deadline)
}

#[derive(Clone, Debug)]
pub struct NativeStageHandle {
    pub start: NativeStageStart,
    pub revision: u64,
    pub chunks: Vec<NativeOwnedChunk>,
}
#[derive(Clone, Debug)]
pub struct NativePublishedObject {
    pub manifest: ChunkManifest,
    writer_start: Option<NativeStageStart>,
    deadline: Instant,
    lease: Option<WriterLease>,
}
#[derive(Clone, Debug)]
pub struct NativePinnedObject {
    pub manifest: ChunkManifest,
    pin: NativeReadPin,
}
/// Metadata is contacted at object/chunk transitions and read-pin boundaries, not for
/// every append to a leased initialized tail.
pub struct NativeObjectClient {
    meta: RemoteMetaClient,
    replica: ReplicaClientOptions,
    chunk_bytes: u64,
    origin: std::sync::Arc<()>,
    admitted_write_route: Option<AdmittedWriteRoute>,
    sealed_write_connections: Option<SealedWriteConnections>,
    publication_connections: Option<PublicationConnections>,
    stage_holder_scratch: String,
    stage_nonce_scratch: Vec<u8>,
    extend_replica_scratch: Vec<InitializedReplica>,
    publish_binding_scratch: Vec<InitializedChunk>,
    publish_extent_scratch: Vec<ChunkExtent>,
}

struct PublicationConnections {
    group: InlineRouteString,
    clients: [Option<RemoteReplicaClient>; 3],
}

struct AdmittedWriteRoute {
    stage_id: u64,
    allocation_id: u64,
    group: InlineRouteString,
    endpoints: [InlineRouteString; 3],
    clients: [RemoteReplicaClient; 3],
    create_capacity: Option<usize>,
}

struct SealedWriteConnections {
    allocation_id: u64,
    clients: [Option<RemoteReplicaClient>; 3],
}

enum InlineRouteString {
    Inline { bytes: [u8; 64], len: usize },
    Owned(String),
}

impl InlineRouteString {
    fn capture(endpoint: &str) -> Self {
        let mut bytes = [0; 64];
        let len = endpoint.len();
        if len > bytes.len() {
            return Self::Owned(endpoint.to_owned());
        }
        bytes[..len].copy_from_slice(endpoint.as_bytes());
        Self::Inline { bytes, len }
    }
}

impl AsRef<str> for InlineRouteString {
    fn as_ref(&self) -> &str {
        match self {
            Self::Inline { bytes, len } => std::str::from_utf8(&bytes[..*len]).unwrap(),
            Self::Owned(endpoint) => endpoint,
        }
    }
}

impl NativeObjectClient {
    pub fn new(meta: RemoteMetaClient, replica: ReplicaClientOptions) -> Self {
        Self {
            meta,
            replica,
            chunk_bytes: 64 * 1024 * 1024,
            origin: std::sync::Arc::new(()),
            admitted_write_route: None,
            sealed_write_connections: None,
            publication_connections: None,
            stage_holder_scratch: String::new(),
            stage_nonce_scratch: Vec::new(),
            extend_replica_scratch: Vec::new(),
            publish_binding_scratch: Vec::new(),
            publish_extent_scratch: Vec::new(),
        }
    }
    pub fn with_chunk_bytes(mut self, bytes: u64) -> Result<Self, ObjectError> {
        if bytes == 0 || bytes > 512 * 1024 * 1024 {
            return Err(invalid("native chunk capacity is out of range"));
        }
        self.chunk_bytes = bytes;
        Ok(self)
    }
    fn call(
        &mut self,
        request: NativeObjectRequest,
    ) -> Result<(NativeObjectReply, Instant), NativeObjectError> {
        self.call_native_request(&MetaRequest::NativeObject(request))
    }

    fn call_native_request(
        &mut self,
        request: &MetaRequest,
    ) -> Result<(NativeObjectReply, Instant), NativeObjectError> {
        let MetaRequest::NativeObject(native) = request else { unreachable!() };
        native.validate()?;
        let sent = Instant::now();
        let read = native.is_read();
        match self.meta.try_call_admission(request).0 {
            MetaCallOutcome::Answered(MetaReply::NativeObject(reply)) => Ok((reply, sent)),
            MetaCallOutcome::Answered(_) => Err(NativeObjectError::Unknown(
                ObjectError::Corruption("unexpected native object reply".into()),
            )),
            MetaCallOutcome::Refused(e) if read => Err(NativeObjectError::Refused(e)),
            MetaCallOutcome::Refused(e) | MetaCallOutcome::Unreachable(e) => {
                Err(NativeObjectError::Unknown(e))
            }
        }
    }

    fn call_stage_mutation(
        &mut self,
        stage: &NativeStageHandle,
        build: impl FnOnce(NativeStageRef) -> Operation,
    ) -> Result<(NativeObjectReply, Instant), NativeObjectError> {
        let mut holder = std::mem::take(&mut self.stage_holder_scratch);
        holder.clone_from(&stage.start.holder);
        let operation = build(NativeStageRef {
            stage_id: stage.start.stage_id,
            expected_revision: stage.revision,
            holder,
        });
        let request = MetaRequest::NativeObject(NativeObjectRequest::mutation(operation, 0));
        let result = self.call_native_request(&request);
        let MetaRequest::NativeObject(native) = request else { unreachable!() };
        let stage = match native.operation {
            Some(Operation::Extend(command)) => {
                self.extend_replica_scratch =
                    command.chunk.unwrap().initialization.unwrap().replicas;
                command.stage
            }
            Some(Operation::Publish(mut command)) => {
                if let Some(manifest) = command.manifest.as_mut().filter(|manifest| manifest.extents.len() == 1) {
                    if let Some(log) = manifest.initialized_log.as_mut().filter(|log| log.chunks.len() == 1) {
                        manifest.extents.clear();
                        self.publish_extent_scratch = std::mem::take(&mut manifest.extents);
                        self.publish_binding_scratch = std::mem::take(&mut log.chunks);
                    }
                }
                command.stage
            }
            _ => unreachable!(),
        };
        if let Some(stage) = stage.filter(|stage| stage.holder.len() <= 256) {
            self.stage_holder_scratch = stage.holder;
        }
        result
    }
    pub fn metadata_position(&mut self) -> Result<u64, NativeObjectError> {
        Ok(self
            .call(NativeObjectRequest::query(NativeObjectRead {
                kind: 4,
                ..Default::default()
            }))?
            .0
            .commit_index)
    }
    /// Begin a replacement in an explicitly owned chunk-catalog namespace. The original
    /// nonce identifies recovery; publication keeps any current object visible until commit.
    pub fn begin(
        &mut self,
        bucket: &str,
        key: &str,
        holder: &str,
        nonce: [u8; 32],
        length: u64,
        expected: Option<&ChunkManifest>,
        ttl_ms: u64,
    ) -> Result<NativeStageHandle, NativeObjectError> {
        let generation = expected
            .map_or(0, |m| m.generation)
            .checked_add(1)
            .ok_or_else(|| invalid("object generation exhausted"))?;
        if expected.is_some_and(|m| m.bucket != bucket) {
            return Err(invalid("expected object belongs to a different bucket").into());
        }
        let mut header = ChunkManifest {
            format_version: CHUNK_MANIFEST_PHYSICAL_FORMAT,
            bucket: bucket.into(),
            key: key.into(),
            generation,
            kind: CHUNK_KIND_LOG,
            initialized_log: Some(InitializedLogManifest::default()),
            ..Default::default()
        };
        if let Some(before) = expected {
            crate::chunk_manifest::ChunkAttributes::of(before).put_on(&mut header);
        }
        let start = NativeStageStart {
            kind: STAGE_REPLACE,
            header: Some(header),
            target_length: length,
            expected_generation: generation - 1,
            expected_manifest_digest: expected
                .map(|m| self.meta.native_manifest_digest(m).map(|digest| digest.to_vec()))
                .transpose()?
                .unwrap_or_default(),
            ..Default::default()
        };
        self.begin_stage(start, holder, nonce, ttl_ms)
    }

    /// Begin replacing an extent-aligned range of a sealed object at its expected generation.
    pub fn begin_partial_replacement(
        &mut self,
        base: &ChunkManifest,
        range: std::ops::Range<u64>,
        holder: &str,
        nonce: [u8; 32],
        ttl_ms: u64,
    ) -> Result<NativeStageHandle, NativeObjectError> {
        if base.format_version != CHUNK_MANIFEST_PHYSICAL_FORMAT || base.deleted {
            return Err(invalid("native partial replacement requires a physical object").into());
        }
        let mut header = ChunkManifest {
            format_version: base.format_version,
            bucket: base.bucket.clone(),
            key: base.key.clone(),
            generation: base.generation.checked_add(1)
                .ok_or_else(|| invalid("object generation exhausted"))?,
            kind: CHUNK_KIND_LOG,
            initialized_log: Some(InitializedLogManifest::default()),
            ..Default::default()
        };
        crate::chunk_manifest::ChunkAttributes::of(base).put_on(&mut header);
        let manifest_digest = self.meta.native_manifest_digest(base)?.to_vec();
        header.initialized_log.as_mut().unwrap().object_incarnation =
            base.initialized_log.as_ref().unwrap().object_incarnation.clone();
        let start = NativeStageStart {
            kind: STAGE_REPLACE_RANGE,
            header: Some(header),
            target_length: base.length,
            base_length: range.start,
            replace_end: range.end,
            expected_generation: base.generation,
            expected_manifest_digest: manifest_digest,
            ..Default::default()
        };
        start.replacement_span(base)?;
        self.begin_stage(start, holder, nonce, ttl_ms)
    }

    /// Admit a fixed-length overwrite of a pinned sealed object. The stage covers every extent
    /// touched by the range, including the original portions of its boundary extents.
    pub fn begin_sealed_overwrite(
        &mut self,
        pinned: &NativePinnedObject,
        offset: u64,
        length: usize,
        holder: &str,
        nonce: [u8; 32],
        ttl_ms: u64,
    ) -> Result<NativeStageHandle, NativeObjectError> {
        let (range, _) = Self::sealed_overwrite_span(&pinned.manifest, offset, length)?;
        self.check_pin(&pinned.pin)?;
        self.begin_partial_replacement(&pinned.manifest, range, holder, nonce, ttl_ms)
    }

    /// Write or resume the exact overwrite admitted by `begin_sealed_overwrite`. A retry uses
    /// the same pinned generation, stage nonce, offset and payload.
    pub fn write_sealed_overwrite(
        &mut self,
        pinned: &NativePinnedObject,
        stage: &mut NativeStageHandle,
        offset: u64,
        payload: &[u8],
        group: &str,
    ) -> Result<(), NativeObjectError> {
        let (range, indexes) = Self::sealed_overwrite_span(&pinned.manifest, offset, payload.len())?;
        let header = stage.start.header()?;
        if stage.start.kind != STAGE_REPLACE_RANGE
            || stage.start.base_length != range.start || stage.start.replace_end != range.end
            || stage.start.expected_manifest_digest != pinned.pin.manifest_digest
            || header.bucket != pinned.manifest.bucket || header.key != pinned.manifest.key
            || stage.chunks.len() > indexes.len()
        {
            return Err(invalid("native overwrite does not match its admitted range").into());
        }
        self.check_pin(&pinned.pin)?;
        let end = offset + payload.len() as u64;
        for (part, index) in indexes.enumerate() {
            let extent = &pinned.manifest.extents[index];
            let extent_end = extent.object_offset + extent.length;
            let start = offset.max(extent.object_offset);
            let stop = end.min(extent_end);
            let patch = &payload[(start - offset) as usize..(stop - offset) as usize];
            let body = if start == extent.object_offset && stop == extent_end {
                Cow::Borrowed(patch)
            } else {
                let length = usize::try_from(extent.length)
                    .map_err(|_| invalid("native overwrite extent exceeds addressable length"))?;
                let mut original = self.read_range(pinned, extent.object_offset, length)?;
                original[(start - extent.object_offset) as usize..(stop - extent.object_offset) as usize]
                    .copy_from_slice(patch);
                Cow::Owned(original)
            };
            let chunk_index = match stage.chunks.get(part) {
                Some(chunk) => {
                    let destination = chunk.extent.as_ref().ok_or_else(|| invalid("native overwrite allocation is incomplete"))?;
                    if destination.object_offset != extent.object_offset || destination.length != extent.length {
                        return Err(invalid("native overwrite allocation does not match its source extent").into());
                    }
                    part
                }
                None => self.allocate_inner(stage, Some(group), extent.length, #[cfg(test)] None)?,
            };
            let chunk = &stage.chunks[chunk_index];
            let write_nonce = u128::from(chunk.allocation_id).to_le_bytes();
            self.write_sealed_chunk(stage, chunk, &body, write_nonce)?;
        }
        Ok(())
    }

    fn sealed_overwrite_span(
        manifest: &ChunkManifest,
        offset: u64,
        length: usize,
    ) -> Result<(std::ops::Range<u64>, std::ops::Range<usize>), ObjectError> {
        let end = offset.checked_add(length as u64).filter(|&end| end <= manifest.length && end > offset)
            .ok_or_else(|| invalid("native overwrite must fit a nonempty sealed object range"))?;
        let first = manifest.extents.partition_point(|extent| extent.object_offset <= offset)
            .checked_sub(1).ok_or_else(|| invalid("native overwrite range has no source extent"))?;
        let after = manifest.extents.partition_point(|extent| extent.object_offset < end);
        let extents = manifest.extents.get(first..after)
            .ok_or_else(|| invalid("native overwrite range is inconsistent with its source extents"))?;
        let last = extents.last().ok_or_else(|| invalid("native overwrite range has no source extent"))?;
        if extents.iter().any(|extent| extent.flags & CHUNK_FLAG_SEALED == 0) {
            return Err(invalid("native overwrite requires sealed source extents"));
        }
        let extent_end = last.object_offset.checked_add(last.length)
            .ok_or_else(|| invalid("native overwrite source extent exceeds object range"))?;
        Ok((extents[0].object_offset..extent_end, first..after))
    }

    fn begin_stage(
        &mut self,
        mut start: NativeStageStart,
        holder: &str,
        nonce: [u8; 32],
        ttl_ms: u64,
    ) -> Result<NativeStageHandle, NativeObjectError> {
        start.holder = std::mem::take(&mut self.stage_holder_scratch);
        start.holder.clear();
        start.holder.push_str(holder);
        start.request_nonce = std::mem::take(&mut self.stage_nonce_scratch);
        start.request_nonce.clear();
        start.request_nonce.extend_from_slice(&nonce);
        let request = MetaRequest::NativeObject(NativeObjectRequest::mutation(
            Operation::Begin(NativeBegin {
                start: Some(start),
                ..Default::default()
            }),
            ttl_ms,
        ));
        let result = self.call_native_request(&request);
        let MetaRequest::NativeObject(native) = request else { unreachable!() };
        let Some(Operation::Begin(NativeBegin { start: Some(start), .. })) = native.operation else {
            unreachable!();
        };
        if start.holder.len() <= 256 {
            self.stage_holder_scratch = start.holder;
        }
        self.stage_nonce_scratch = start.request_nonce;
        let (reply, _) = result?;
        Ok(NativeStageHandle {
            start: reply
                .start
                .ok_or_else(|| invalid("native begin omitted its stage"))?,
            revision: reply.stage_revision,
            chunks: reply.chunks,
        })
    }
    /// Query the committed identity and binding position for a registered native name.
    pub fn resolve_name(
        &mut self,
        bucket: &str,
        key: &str,
    ) -> Result<super::native_object_commands::NativeNameResolution, NativeObjectError> {
        self.call(NativeObjectRequest::query(NativeObjectRead {
            kind: 8,
            bucket: bucket.into(),
            key: key.into(),
            ..Default::default()
        }))?.0.name.ok_or_else(|| invalid("native name lookup omitted the binding").into())
    }

    /// Register a live object as the canonical record for shared names.
    pub fn register_name(&mut self, bucket: &str, key: &str) -> Result<(), NativeObjectError> {
        self.change_name(crate::native_object_outcome::NativeNameMutation {
            action: 1, bucket: bucket.into(), key: key.into(),
            ..Default::default()
        })
    }

    /// Link an unused name to the exact resolved source binding.
    pub fn link_name(
        &mut self,
        bucket: &str,
        source: &str,
        target: &str,
        expected: &super::native_object_commands::NativeNameResolution,
    ) -> Result<(), NativeObjectError> {
        self.change_name(crate::native_object_outcome::NativeNameMutation {
            action: 2,
            bucket: bucket.into(),
            key: source.into(),
            target_key: target.into(),
            expected_identity: expected.object_identity,
            expected_binding: expected.binding_position,
        })
    }

    /// Remove exactly the named binding without disturbing another name or an existing read pin.
    pub fn unlink_name(
        &mut self,
        bucket: &str,
        name: &str,
        expected: &super::native_object_commands::NativeNameResolution,
    ) -> Result<(), NativeObjectError> {
        self.change_name(crate::native_object_outcome::NativeNameMutation {
            action: 3,
            bucket: bucket.into(),
            key: name.into(),
            expected_identity: expected.object_identity,
            expected_binding: expected.binding_position,
            ..Default::default()
        })
    }

    fn change_name(
        &mut self,
        command: crate::native_object_outcome::NativeNameMutation,
    ) -> Result<(), NativeObjectError> {
        self.call(NativeObjectRequest::mutation(Operation::Name(command), 0))?;
        Ok(())
    }

    pub fn recover_stage(
        &mut self,
        bucket: &str,
        key: &str,
        holder: &str,
        nonce: [u8; 32],
    ) -> Result<NativeStageHandle, NativeObjectError> {
        let reply = self
            .call(NativeObjectRequest::query(NativeObjectRead {
                kind: 1,
                bucket: bucket.into(),
                key: key.into(),
                holder: holder.into(),
                request_nonce: nonce.to_vec(),
                ..Default::default()
            }))?
            .0;
        Ok(NativeStageHandle {
            start: reply
                .start
                .ok_or_else(|| invalid("native query omitted its stage"))?,
            revision: reply.stage_revision,
            chunks: reply.chunks,
        })
    }
    fn group(&mut self, id: &str) -> Result<ChunkGroupConfig, NativeObjectError> {
        // The route decoder already checked the inventory and fence. Star
        // membership is fixed, so use its endpoints in their validated order.
        let route = self.meta.read_chunk_route(id)?;
        Self::native_group(route)
    }

    fn native_group(
        route: super::chunk_group_route::ChunkGroupRoute,
    ) -> Result<ChunkGroupConfig, NativeObjectError> {
        let group = route.group.ok_or_else(|| invalid("native allocation route has no group"))?;
        if !group.identity.as_ref().is_some_and(|identity| identity.is_standalone_star()) {
            return Err(invalid("native object writes require a Star group").into());
        }
        if group.api_endpoints.len() != 3 || group.member_ids.len() != 3 {
            return Err(invalid("native object writes require three durable members").into());
        }
        Ok(group)
    }
    pub fn allocate(
        &mut self,
        stage: &mut NativeStageHandle,
        group_id: &str,
        length: u64,
    ) -> Result<NativeOwnedChunk, NativeObjectError> {
        let index = self.allocate_index(stage, group_id, length)?;
        Ok(stage.chunks[index].clone())
    }

    /// Allocate in the named group and return the index in `stage.chunks`.
    /// Borrow that entry while writing to avoid cloning the allocation.
    pub fn allocate_index(
        &mut self,
        stage: &mut NativeStageHandle,
        group_id: &str,
        length: u64,
    ) -> Result<usize, NativeObjectError> {
        self.allocate_inner(stage, Some(group_id), length, #[cfg(test)] None)
    }

    /// Select an eligible native chunk group using quorum-confirmed metadata.
    pub fn allocate_placed(
        &mut self,
        stage: &mut NativeStageHandle,
        length: u64,
    ) -> Result<NativeOwnedChunk, NativeObjectError> {
        let index = self.allocate_placed_index(stage, length)?;
        Ok(stage.chunks[index].clone())
    }

    /// Select an eligible group and return the allocated entry's index in `stage.chunks`.
    pub fn allocate_placed_index(
        &mut self,
        stage: &mut NativeStageHandle,
        length: u64,
    ) -> Result<usize, NativeObjectError> {
        self.allocate_inner(stage, None, length, #[cfg(test)] None)
    }

    fn placed_group(
        &mut self,
        stage: &NativeStageHandle,
        length: u64,
    ) -> Result<ChunkGroupConfig, NativeObjectError> {
        let mut holder = std::mem::take(&mut self.stage_holder_scratch);
        holder.clone_from(&stage.start.holder);
        let mut request_nonce = std::mem::take(&mut self.stage_nonce_scratch);
        request_nonce.clone_from(&stage.start.request_nonce);
        let request = MetaRequest::NativeObject(NativeObjectRequest::query(NativeObjectRead {
            kind: 7,
            stage_id: stage.start.stage_id,
            holder,
            request_nonce,
            placement_length: length,
            ..Default::default()
        }));
        let result = self.call_native_request(&request);
        let MetaRequest::NativeObject(NativeObjectRequest { read: Some(read), .. }) = request else {
            unreachable!();
        };
        if read.holder.len() <= 256 {
            self.stage_holder_scratch = read.holder;
        }
        self.stage_nonce_scratch = read.request_nonce;
        let route = result?.0.placement_route
            .ok_or_else(|| invalid("native placement reply omitted its route"))?;
        route.membership_fence()?;
        Self::native_group(route)
    }

    #[cfg(all(test, feature = "metadata-consensus"))]
    pub(crate) fn measure_allocate(
        &mut self,
        stage: &mut NativeStageHandle,
        group_id: Option<&str>,
        length: u64,
    ) -> Result<(NativeOwnedChunk, [Duration; 4]), NativeObjectError> {
        let (index, timings) = self.measure_allocate_index(stage, group_id, length)?;
        Ok((stage.chunks[index].clone(), timings))
    }

    #[cfg(all(test, feature = "metadata-consensus"))]
    pub(crate) fn measure_allocate_index(
        &mut self,
        stage: &mut NativeStageHandle,
        group_id: Option<&str>,
        length: u64,
    ) -> Result<(usize, [Duration; 4]), NativeObjectError> {
        let mut timings = [Duration::ZERO; 4];
        let index = self.allocate_inner(stage, group_id, length, Some(&mut timings))?;
        Ok((index, timings))
    }

    fn allocate_inner(
        &mut self,
        stage: &mut NativeStageHandle,
        group_id: Option<&str>,
        length: u64,
        #[cfg(test)] timings: Option<&mut [Duration; 4]>,
    ) -> Result<usize, NativeObjectError> {
        if length == 0 || length > self.chunk_bytes {
            return Err(invalid("allocation exceeds configured native chunk capacity").into());
        }
        let probe_create = length <= super::log_op::MAX_OP_DATA as u64;
        let request = if probe_create {
            LogOpRequest::create_sealed_storage_probe()
        } else {
            LogOpRequest::storage_probe()
        };
        let mut cached = self.publication_connections.take();
        let mut replies = std::array::from_fn(|_| None);
        #[cfg(test)]
        let routing = timings.as_ref().map(|_| Instant::now());
        let group = if let Some(group_id) = group_id {
            if let Some(cached) = cached.as_mut().filter(|cached| cached.group.as_ref() == group_id) {
                // These probes are read-only. Accept their replies only for the
                // endpoints in the freshly confirmed route.
                let endpoints = cached.clients.each_ref().map(|client| {
                    client.as_ref().map(|client| InlineRouteString::capture(client.endpoint()))
                });
                let mut pending = std::array::from_fn(|_| None);
                for (index, slot) in cached.clients.iter_mut().enumerate() {
                    if let Some(client) = slot.as_mut()
                        .filter(|client| client.reusable_standalone_socket())
                    {
                        if client.prepare_direct_for_reuse(&self.replica, &self.replica) {
                            match client.begin_log_control(&request) {
                                Ok(mut reply) => match reply.poll() {
                                    Some(result) => replies[index] = Some(result),
                                    None => pending[index] = Some(reply),
                                },
                                Err(error) => replies[index] = Some(Err(error)),
                            }
                        }
                    }
                }
                #[cfg(test)]
                let route_start = trace_overlapped_route_start(timings.as_ref());
                let group = self.group(group_id)?;
                #[cfg(test)]
                let route_elapsed = route_start.map(|start| start.elapsed());
                for (index, endpoint) in group.api_endpoints.iter().enumerate() {
                    if endpoints[index].as_ref().is_some_and(|old| old.as_ref() != endpoint.as_str()) {
                        pending[index] = None;
                        replies[index] = None;
                    }
                }
                collect_member_replies(&mut pending, &mut replies, #[cfg(test)] None);
                #[cfg(test)]
                trace_overlapped_route("allocate", route_start, route_elapsed);
                group
            } else {
                self.group(group_id)?
            }
        } else {
            self.placed_group(stage, length)?
        };
        #[cfg(test)]
        let routing = routing.map(|start| start.elapsed());
        self.allocate_in_group(
            stage, group, length, &request, probe_create, cached, replies,
            #[cfg(test)] timings.zip(routing),
        )
    }

    fn allocate_in_group(
        &mut self,
        stage: &mut NativeStageHandle,
        group: ChunkGroupConfig,
        length: u64,
        request: &LogOpRequest,
        probe_create: bool,
        cached: Option<PublicationConnections>,
        mut replies: [Option<Result<super::message::ReplicaReply, ObjectError>>; 3],
        #[cfg(test)] timings: Option<(&mut [Duration; 4], Duration)>,
    ) -> Result<usize, NativeObjectError> {
        #[cfg(test)]
        let connecting = timings.as_ref().map(|_| Instant::now());
        let mut reused = [false; 3];
        let mut cached = cached.map_or_else(|| std::array::from_fn(|_| None), |cached| cached.clients);
        let mut connect_member = |index: usize, endpoint: String| {
            if let Some(mut client) = cached[index].take() {
                if client.endpoint() == endpoint
                    && (replies[index].is_some()
                        || (client.prepare_direct_for_reuse(&self.replica, &self.replica)
                            && client.reusable_standalone_socket()))
                {
                    reused[index] = true;
                    return Ok(client);
                }
            }
            replies[index] = None;
            RemoteReplicaClient::connect_for_native_control(endpoint, &self.replica)
        };
        let [first, second, third]: [String; 3] = group.api_endpoints.try_into().unwrap();
        let mut clients = [
            connect_member(0, first)?,
            connect_member(1, second)?,
            connect_member(2, third)?,
        ];
        #[cfg(test)]
        let probing = connecting.map(|_| Instant::now());
        {
            let mut pending = std::array::from_fn(|_| None);
            for (i, client) in clients.iter_mut().enumerate() {
                if replies[i].is_some() {
                    continue;
                }
                match client.begin_log_control(request) {
                    Ok(reply) => pending[i] = Some(reply),
                    Err(error) => replies[i] = Some(Err(error)),
                }
            }
            collect_member_replies(&mut pending, &mut replies, #[cfg(test)] None);
        }
        let mut identities: [(String, [u8; 16]); 3] = Default::default();
        let mut create_capacity = probe_create.then_some(super::log_op::MAX_OP_DATA);
        for (index, ((client, result), member_id)) in
            clients.iter_mut().zip(replies).zip(group.member_ids).enumerate()
        {
            let result = result.unwrap();
            let probe = match member_log_reply(result, client) {
                Ok(probe) if !probe_create || probe.storage_incarnation()
                    .is_some_and(|root| probe.has_storage_write_protocol(root)) => probe,
                _ if probe_create || (reused[index] && client.needs_standalone_reconnect()) => {
                    create_capacity = None;
                    if client.needs_standalone_reconnect() {
                        *client = RemoteReplicaClient::connect_for_native_control(client.endpoint(), &self.replica)?;
                    }
                    // Older replicas may reject the capability flag. The ordinary read-only
                    // probe still admits an allocation against those replicas.
                    client.log_call(LogOpRequest::storage_probe())?
                }
                result => result?,
            };
            let root = probe
                .storage_incarnation()
                .ok_or_else(|| invalid("storage probe omitted its incarnation"))?;
            if !probe.has_storage_write_protocol(root) {
                return Err(invalid("storage publication writes are unavailable").into());
            }
            create_capacity = create_capacity.and_then(|limit| {
                capacity_of(&probe, &self.replica).ok().map(|capacity| limit.min(capacity))
            });
            identities[index] = (member_id, root);
        }
        #[cfg(test)]
        let probe_time = probing.map(|start| start.elapsed());
        let offset = stage
            .chunks
            .last()
            .map_or(Ok(stage.start.base_length), |c| {
                c.extent
                    .as_ref()
                    .unwrap()
                    .object_offset
                    .checked_add(c.extent.as_ref().unwrap().length)
                    .ok_or_else(|| invalid("stage offset overflow"))
            })?;
        let extent_index = stage.chunks.len().try_into()
            .map_err(|_| invalid("too many chunks"))?;
        let mut replicas = std::mem::take(&mut self.extend_replica_scratch);
        replicas.resize_with(identities.len(), InitializedReplica::default);
        for (replica, (member_id, root)) in replicas.iter_mut().zip(identities) {
            replica.member_id = member_id;
            replica.storage_incarnation.clear();
            replica.storage_incarnation.extend_from_slice(&root);
        }
        let route_group = InlineRouteString::capture(&group.placement_id);
        let owned = NativeOwnedChunk {
            extent: Some(ChunkExtent {
                group: group.placement_id,
                kind: CHUNK_KIND_LOG,
                object_offset: offset,
                length,
                ..Default::default()
            }),
            initialization: Some(InitializedChunk {
                extent_index,
                replicas,
                ..Default::default()
            }),
            ..Default::default()
        };
        #[cfg(test)]
        let committing = connecting.map(|_| Instant::now());
        let reply = self
            .call_stage_mutation(stage, |reference| {
                Operation::Extend(NativeExtend {
                    stage: Some(reference),
                    chunk: Some(owned),
                })
            })?
            .0;
        #[cfg(test)]
        if let Some((timings, route)) = timings {
            *timings = [route, probing.unwrap() - connecting.unwrap(), probe_time.unwrap(), committing.unwrap().elapsed()];
        }
        let mut allocated = reply.chunks;
        let allocation_id = allocated
            .first()
            .ok_or_else(|| invalid("native extension omitted its allocation"))?
            .allocation_id;
        allocated.truncate(1);
        let index = stage.chunks.len();
        if stage.chunks.is_empty() {
            stage.chunks = allocated;
        } else {
            stage.chunks.append(&mut allocated);
        }
        stage.revision = reply.stage_revision;
        self.admitted_write_route = Some(AdmittedWriteRoute {
            stage_id: stage.start.stage_id,
            allocation_id,
            group: route_group,
            endpoints: clients.each_ref().map(|client| InlineRouteString::capture(client.endpoint())),
            clients,
            create_capacity,
        });
        Ok(index)
    }
    pub fn write_chunk(
        &mut self,
        stage: &NativeStageHandle,
        owned: &NativeOwnedChunk,
        data: &[u8],
        attempt: [u8; 16],
    ) -> Result<(), NativeObjectError> {
        self.write_chunk_inner(stage, owned, data, attempt, false, #[cfg(test)] None, #[cfg(test)] None)
    }

    /// Write a staged chunk that will be published sealed, including a stage's final chunk.
    pub fn write_sealed_chunk(
        &mut self,
        stage: &NativeStageHandle,
        owned: &NativeOwnedChunk,
        data: &[u8],
        attempt: [u8; 16],
    ) -> Result<(), NativeObjectError> {
        self.write_chunk_inner(stage, owned, data, attempt, true, #[cfg(test)] None, #[cfg(test)] None)
    }

    #[cfg(all(test, feature = "metadata-consensus"))]
    pub(crate) fn measure_sealed_chunk_write(
        &mut self,
        stage: &NativeStageHandle,
        owned: &NativeOwnedChunk,
        data: &[u8],
        attempt: [u8; 16],
        one_flush: bool,
        replica_acks: Option<&mut [Duration; 3]>,
    ) -> Result<[Duration; 4], NativeObjectError> {
        let mut timings = [Duration::ZERO; 4];
        self.write_chunk_inner(stage, owned, data, attempt, one_flush, Some(&mut timings), replica_acks)?;
        Ok(timings)
    }

    fn write_chunk_inner(
        &mut self,
        stage: &NativeStageHandle,
        owned: &NativeOwnedChunk,
        data: &[u8],
        attempt: [u8; 16],
        seal: bool,
        #[cfg(test)] mut timings: Option<&mut [Duration; 4]>,
        #[cfg(test)] replica_acks: Option<&mut [Duration; 3]>,
    ) -> Result<(), NativeObjectError> {
        #[cfg(test)]
        let started = timings.as_ref().map(|_| Instant::now());
        let extent = owned
            .extent
            .as_ref()
            .ok_or_else(|| invalid("chunk range is missing"))?;
        let binding = owned.initialization.as_ref()
            .ok_or_else(|| invalid("chunk initialization is missing"))?;
        let stage_index = if stage.start.kind == STAGE_REPLACE_RANGE {
            stage.chunks.first().and_then(|chunk| chunk.initialization.as_ref())
                .and_then(|first| binding.extent_index.checked_sub(first.extent_index))
        } else {
            Some(binding.extent_index)
        };
        if extent.length != data.len() as u64
            || binding.replicas.len() != 3
            || stage_index.and_then(|index| stage.chunks.get(index as usize)) != Some(owned)
        {
            return Err(invalid("payload does not name an owned stage range").into());
        }
        let create_sealed = seal && data.len() <= super::log_op::MAX_OP_DATA;
        let seal = seal || extent.object_offset.checked_add(extent.length)
            .ok_or_else(|| invalid("stage range overflow"))? < stage.start.target_length;
        // Admission has already checked this fixed route. Reuse it once for
        // the matching allocation, while still probing each storage incarnation.
        let (endpoints, mut clients, create_capacity) = match self.admitted_write_route.take() {
            Some(route) if route.stage_id == stage.start.stage_id
                && route.allocation_id == owned.allocation_id
                && route.group.as_ref() == extent.group => (
                    route.endpoints,
                    route.clients.map(|client| client.reusable_standalone_socket().then_some(client)),
                    route.create_capacity,
                ),
            _ => {
                let endpoints: [String; 3] = self.group(&extent.group)?.api_endpoints.try_into().unwrap();
                (endpoints.map(InlineRouteString::Owned), std::array::from_fn(|_| None), None)
            }
        };
        let reuse_create_probe = create_capacity.is_some_and(|capacity| data.len() <= capacity)
            && clients.iter().all(Option::is_some);
        let mut identities = [([0; 16], [0; 16]); 3];
        let mut capacity = super::log_op::MAX_OP_DATA;
        let mut sealed = [false; 3];
        let mut expected_crc = None;
        let mut expected_digest = None;
        for (i, endpoint) in endpoints.iter().enumerate() {
            let root: [u8; 16] = binding.replicas[i]
                .storage_incarnation
                .as_slice()
                .try_into()
                .map_err(|_| invalid("invalid storage incarnation"))?;
            let init: [u8; 16] = binding.replicas[i]
                .initialization
                .as_slice()
                .try_into()
                .map_err(|_| invalid("invalid storage initialization"))?;
            if clients[i].is_none() {
                clients[i] = Some(RemoteReplicaClient::connect_for_native_control(endpoint.as_ref(), &self.replica)?);
            }
            identities[i] = (root, init);
        }
        let identity = AppendIdentity {
            object_incarnation: stage
                .start
                .header()?
                .initialized_log
                .as_ref()
                .unwrap()
                .object_incarnation
                .as_slice()
                .try_into()
                .map_err(|_| invalid("invalid object incarnation"))?,
            attempt_id: attempt,
            request_offset: 0,
            request_length: stage.start.target_length,
        };
        let append_target = AppendTarget {
            volume_id: extent.volume_id,
            chunk_id: extent.chunk_id,
            generation: binding.chunk_generation,
            writer_epoch: binding.writer_epoch,
            storage_incarnations: identities.map(|(root, _)| root),
            initializations: identities.map(|(_, init)| init),
        };
        #[cfg(test)]
        let create_probe = started.map(|_| Instant::now());
        if create_sealed && (reuse_create_probe || supports_combined_seal(
            &mut clients, &identities, LogOpRequest::create_sealed_storage_probe(),
            Some((data.len(), &self.replica)),
        )) {
            #[cfg(test)]
            let creating = started.map(|_| Instant::now());
            let tag = identity.record_tag(extent.volume_id, extent.chunk_id, binding.chunk_generation,
                0, extent.object_offset, data.len() as u32)?;
            append_to_members(&append_target, &endpoints, &self.replica, &mut clients, data, 0, tag,
                extent.length, Some((super::log_op::FLAG_CREATE_SEALED, crate::log_chunk::crc32c(data))), None,
                #[cfg(test)] replica_acks.zip(creating),
            )?;
            self.sealed_write_connections = Some(SealedWriteConnections {
                allocation_id: owned.allocation_id,
                clients,
            });
            #[cfg(test)]
            if let Some(timings) = timings.take() {
                let [started, probing, creating] = [started, create_probe, creating].map(Option::unwrap);
                *timings = [probing - started, Duration::ZERO, creating - probing, creating.elapsed()];
            }
            return Ok(());
        }
        for (slot, endpoint) in clients.iter_mut().zip(&endpoints) {
            if slot.is_none() {
                *slot = Some(RemoteReplicaClient::connect_for_native_control(endpoint.as_ref(), &self.replica)?);
            }
        }
        let mut initializations = std::array::from_fn(|_| None);
        #[cfg(test)]
        let initializing = started.map(|_| Instant::now());
        {
            let mut pending = std::array::from_fn(|_| None);
            for (i, (client, (root, init))) in clients.iter_mut().zip(identities).enumerate() {
                let request = LogOpRequest::initialize_publication(
                    extent.volume_id,
                    extent.chunk_id,
                    binding.chunk_generation,
                    binding.writer_epoch,
                    init,
                )
                .for_storage(root, init);
                match client.as_mut().unwrap().begin_log_control(&request) {
                    Ok(reply) => pending[i] = Some(reply),
                    Err(error) => initializations[i] = Some(Err(error)),
                }
            }
            collect_member_replies(&mut pending, &mut initializations, #[cfg(test)] None);
        }
        for (i, result) in initializations.into_iter().enumerate() {
            let (root, init) = identities[i];
            let reply = member_log_reply(result.unwrap(), clients[i].as_ref().unwrap())?;
            check_member(&reply, root, init, binding.writer_epoch)?;
            if reply.sealed {
                let length = data.len() as u64;
                if reply.length != length
                    || reply.durable_length != length
                    || reply.published_length != length
                    || reply.crc
                        != *expected_crc.get_or_insert_with(|| crate::log_chunk::crc32c(data))
                    || (!reply.sha256.is_empty()
                        && reply.sha256.as_slice()
                            != expected_digest
                                .get_or_insert_with(|| crate::chunk_integrity::sha256(data))
                                .as_slice())
                {
                    return Err(ChunkLogError::AttemptMismatch { offset: 0 }.into());
                }
            }
            capacity = capacity.min(capacity_of(&reply, &self.replica)?);
            sealed[i] = reply.sealed;
        }
        let shared_writes = sealed.iter().all(|member| !member);
        #[cfg(test)]
        let probing = started.map(|_| Instant::now());
        let combined = seal && shared_writes && supports_combined_seal(
            &mut clients, &identities, LogOpRequest::append_seal_storage_probe(), None,
        );
        #[cfg(test)]
        let appending = started.map(|_| Instant::now());
        for (part, body) in data.chunks(capacity).enumerate() {
            let offset = (part * capacity) as u64;
            let end = offset + body.len() as u64;
            let tag = identity.record_tag(
                extent.volume_id,
                extent.chunk_id,
                binding.chunk_generation,
                offset,
                extent.object_offset + offset,
                body.len() as u32,
            )?;
            if shared_writes {
                append_to_members(
                    &append_target,
                    &endpoints,
                    &self.replica,
                    &mut clients,
                    body,
                    offset,
                    tag,
                    end,
                    (combined && end == extent.length).then(|| (super::log_op::FLAG_APPEND_SEAL, crate::log_chunk::crc32c(data))),
                    None,
                    #[cfg(test)] None,
                )?;
                continue;
            }
            for (i, slot) in clients.iter_mut().enumerate() {
                let client = slot.as_mut().unwrap();
                let root = binding.replicas[i]
                    .storage_incarnation
                    .as_slice()
                    .try_into()
                    .unwrap();
                let init = binding.replicas[i]
                    .initialization
                    .as_slice()
                    .try_into()
                    .unwrap();
                let op = if sealed[i] {
                    LogOpRequest::identity_initialized_publication(
                        extent.volume_id,
                        extent.chunk_id,
                        binding.chunk_generation,
                        offset,
                        init,
                    )
                } else {
                    LogOpRequest::append_published(
                        extent.volume_id,
                        extent.chunk_id,
                        binding.chunk_generation,
                        binding.writer_epoch,
                        offset,
                        body.to_vec(),
                        tag,
                        end,
                        init,
                    )
                };
                let reply = client.log_call(op.for_storage(root, init))?;
                if sealed[i] {
                    check_member(&reply, root, init, binding.writer_epoch)?;
                    // A sealed footer binds the bytes, while each stored tag binds this
                    // original request. Equal payloads alone never acknowledge ownership.
                    if !reply.sealed
                        || reply.durable_length < end
                        || reply.published_length < end
                        || reply.record_identity()
                            != Some(crate::log_chunk::AppendRecordIdentity {
                                offset,
                                length: body.len() as u32,
                                attempt_tag: Some(tag),
                            })
                    {
                        return Err(ChunkLogError::AttemptMismatch { offset }.into());
                    }
                    let read = client.log_call(
                        LogOpRequest::read_initialized_publication(
                            extent.volume_id,
                            extent.chunk_id,
                            binding.chunk_generation,
                            offset,
                            body.len() as u32,
                            init,
                        )
                        .for_storage(root, init),
                    )?;
                    check_member(&read, root, init, binding.writer_epoch)?;
                    if !read.sealed || read.data.as_slice() != body {
                        return Err(ChunkLogError::AttemptMismatch { offset }.into());
                    }
                    continue;
                }
                check_append(
                    &reply,
                    root,
                    init,
                    binding.writer_epoch,
                    offset,
                    body.len() as u32,
                    tag,
                    end,
                )?;
            }
        }
        if seal && !combined {
            self.complete_chunk(owned, false, &mut None, false, #[cfg(test)] None)?;
        }
        #[cfg(test)]
        if let Some(timings) = timings.take() {
            let [started, initializing, probing, appending] =
                [started, initializing, probing, appending].map(Option::unwrap);
            *timings = [initializing - started, probing - initializing, appending - probing, appending.elapsed()];
        }
        Ok(())
    }
    fn complete_chunk(
        &mut self,
        owned: &NativeOwnedChunk,
        tail: bool,
        last_route: &mut Option<ChunkGroupConfig>,
        retain_route: bool,
        #[cfg(test)] timings: Option<&mut [Duration; 3]>,
    ) -> Result<ChunkExtent, NativeObjectError> {
        let source_extent = owned.extent.as_ref().unwrap();
        let binding = owned.initialization.as_ref().unwrap();
        #[cfg(test)]
        let routing = timings.as_ref().map(|_| Instant::now());
        let identities: [([u8; 16], [u8; 16]); 3] = std::array::from_fn(|index| {
            let member = &binding.replicas[index];
            (
                member.storage_incarnation.as_slice().try_into().unwrap(),
                member.initialization.as_slice().try_into().unwrap(),
            )
        });
        let (volume, chunk) = (source_extent.volume_id, source_extent.chunk_id);
        let publication_probe = |root, init| {
            LogOpRequest::publication_probe(volume, chunk, binding.chunk_generation)
                .for_storage(root, init)
        };
        let mut previous = self.sealed_write_connections.take()
            .filter(|connections| connections.allocation_id == owned.allocation_id)
            .map_or_else(|| std::array::from_fn(|_| None), |connections| connections.clients);
        let mut probes = std::array::from_fn(|_| None);
        let mut confirmed_group_name = None;
        // Fixed Star routes are immutable for this catalog. Reuse only the
        // last route within this publication, and still probe each member.
        if !last_route.as_ref().is_some_and(|group| group.placement_id == source_extent.group) {
            let group = if retain_route {
                self.group(&source_extent.group)?
            } else {
                let mut group = if !tail && previous.iter().all(|client| {
                    client.as_ref().is_some_and(RemoteReplicaClient::reusable_standalone_socket)
                }) {
                    // Start read-only probes on the sockets from this allocation's sealed write.
                    // Confirm the current route before using any reply.
                    let endpoints = previous.each_ref().map(|client| {
                        InlineRouteString::capture(client.as_ref().unwrap().endpoint())
                    });
                    let mut pending = std::array::from_fn(|_| None);
                    for (index, (client, (root, init))) in
                        previous.iter_mut().zip(identities).enumerate()
                    {
                        match client.as_mut().unwrap().begin_log_control(&publication_probe(root, init)) {
                            Ok(mut reply) => match reply.poll() {
                                Some(result) => probes[index] = Some(result),
                                None => pending[index] = Some(reply),
                            },
                            Err(error) => probes[index] = Some(Err(error)),
                        }
                    }
                    #[cfg(test)]
                    let route_start = trace_overlapped_route_start(timings.as_ref());
                    let group = self.group(&source_extent.group)?;
                    #[cfg(test)]
                    let route_elapsed = route_start.map(|start| start.elapsed());
                    // A reply from an old endpoint cannot verify the current route.
                    for (index, endpoint) in group.api_endpoints.iter().enumerate() {
                        if endpoints[index].as_ref() != endpoint.as_str() {
                            pending[index] = None;
                            probes[index] = None;
                        }
                    }
                    collect_member_replies(&mut pending, &mut probes, #[cfg(test)] None);
                    #[cfg(test)]
                    trace_overlapped_route("publish", route_start, route_elapsed);
                    group
                } else {
                    self.group(&source_extent.group)?
                };
                // The route reply was checked against the request. Move its name into the
                // completed extent while consuming the final endpoint strings below.
                confirmed_group_name = Some(std::mem::take(&mut group.placement_id));
                group
            };
            *last_route = Some(group);
        }
        let mut extent = ChunkExtent {
            group: confirmed_group_name.unwrap_or_else(|| source_extent.group.clone()),
            volume_id: volume,
            chunk_id: chunk,
            kind: source_extent.kind,
            object_offset: source_extent.object_offset,
            chunk_offset: source_extent.chunk_offset,
            length: source_extent.length,
            flags: source_extent.flags,
            digest: source_extent.digest.clone(),
            footer_crc: source_extent.footer_crc,
            footer_sha256: source_extent.footer_sha256.clone(),
        };
        let endpoints: [Cow<'_, str>; 3] = if retain_route {
            let group = last_route.as_ref().unwrap();
            let [first, second, third] = group.api_endpoints.as_slice() else {
                unreachable!("native group must contain exactly three durable endpoints");
            };
            [first, second, third].map(|endpoint| Cow::Borrowed(endpoint.as_str()))
        } else {
            // The final chunk can take the strings directly, including the
            // common single-chunk publication.
            let endpoints: [String; 3] = last_route.take().unwrap().api_endpoints.try_into().unwrap();
            endpoints.map(Cow::Owned)
        };
        #[cfg(test)]
        let verifying = routing.map(|_| Instant::now());
        let mut reused = [false; 3];
        let mut connect_member = |i: usize, endpoint: Cow<'_, str>| -> Result<_, NativeObjectError> {
            let (root, init) = identities[i];
            let client = match previous[i].take() {
                Some(client) if client.endpoint() == endpoint.as_ref()
                    && (probes[i].is_some() || client.reusable_standalone_socket()) => {
                    reused[i] = true;
                    client
                },
                _ => RemoteReplicaClient::connect_for_native_control(endpoint, &self.replica)?,
            };
            Ok((client, root, init, None))
        };
        let [first, second, third] = endpoints;
        let mut members = [
            connect_member(0, first)?,
            connect_member(1, second)?,
            connect_member(2, third)?,
        ];
        {
            let mut pending = std::array::from_fn(|_| None);
            for (index, (client, root, init, _)) in members.iter_mut().enumerate() {
                if probes[index].is_some() {
                    continue;
                }
                let request = publication_probe(*root, *init);
                match client.begin_log_control(&request) {
                    Ok(reply) => pending[index] = Some(reply),
                    Err(error) => probes[index] = Some(Err(error)),
                }
            }
            collect_member_replies(&mut pending, &mut probes, #[cfg(test)] None);
        }
        for (index, ((client, root, init, slot), result)) in members.iter_mut().zip(probes).enumerate() {
            let result = result.unwrap();
            let probe = if reused[index] && result.is_err() && client.needs_standalone_reconnect() {
                // The peer closed after the liveness check. Retry only the probe,
                // before any seal or metadata mutation can enter the transport.
                *client = RemoteReplicaClient::connect_for_native_control(client.endpoint(), &self.replica)?;
                client.log_call(publication_probe(*root, *init))?
            } else {
                member_log_reply(result, client)?
            };
            check_member(&probe, *root, *init, binding.writer_epoch)?;
            *slot = Some(probe);
        }

        let mut seals: [Option<Result<super::message::ReplicaReply, ObjectError>>; 3] =
            std::array::from_fn(|_| None);
        if !tail {
            let mut pending = std::array::from_fn(|_| None);
            for (index, (client, root, init, probe)) in members.iter_mut().enumerate() {
                if probe.as_ref().unwrap().sealed {
                    continue;
                }
                let request = LogOpRequest::seal_publication(
                        extent.volume_id,
                        extent.chunk_id,
                        binding.chunk_generation,
                        binding.writer_epoch,
                        *init,
                        false,
                    )
                    .for_storage(*root, *init);
                match client.begin_log_control(&request) {
                    Ok(reply) => pending[index] = Some(reply),
                    Err(error) => seals[index] = Some(Err(error)),
                }
            }
            collect_member_replies(&mut pending, &mut seals, #[cfg(test)] None);
        }
        let mut footer = None;
        let mut validated_connections = std::array::from_fn(|_| None);
        for (index, (client, root, init, probe)) in members.into_iter().enumerate() {
            let reply = match seals[index].take() {
                Some(result) => member_log_reply(result, &client)?,
                None => probe.unwrap(),
            };
            check_member(&reply, root, init, binding.writer_epoch)?;
            if reply.published_length != extent.length
                || reply.durable_length != extent.length
                || (!tail && !reply.sealed)
                || (tail && reply.sealed)
            {
                return Err(invalid("stage publication lacks every durable complete chunk").into());
            }
            if !tail {
                let current = SealedFooter {
                    length: reply.length,
                    crc: reply.crc,
                    sha256: reply.sha256,
                };
                if footer.as_ref().is_some_and(|f| f != &current) {
                    return Err(invalid("sealed stage footers differ").into());
                }
                footer = Some(current);
            }
            validated_connections[index] = Some(client);
        }
        self.publication_connections = Some(PublicationConnections {
            group: InlineRouteString::capture(&extent.group),
            clients: validated_connections,
        });
        extent.flags = if tail {
            CHUNK_FLAG_TAIL
        } else {
            CHUNK_FLAG_SEALED
        };
        if let Some(footer) = footer {
            extent.footer_crc = footer.crc;
            extent.footer_sha256 = footer.sha256;
        }
        #[cfg(test)]
        if let Some(timings) = timings {
            let verifying = verifying.unwrap();
            timings[0] += verifying - routing.unwrap();
            timings[1] += verifying.elapsed();
        }
        Ok(extent)
    }
    pub fn publish(
        &mut self,
        stage: &NativeStageHandle,
        open_tail: bool,
    ) -> Result<NativePublishedObject, NativeObjectError> {
        self.publish_inner(stage, open_tail, None, #[cfg(test)] None)
    }

    /// Publish a sealed partial replacement using the exact manifest used to start it.
    pub fn publish_partial_replacement(
        &mut self,
        stage: &NativeStageHandle,
        base: &ChunkManifest,
    ) -> Result<NativePublishedObject, NativeObjectError> {
        self.publish_inner(stage, false, Some(base), #[cfg(test)] None)
    }

    #[cfg(all(test, feature = "metadata-consensus"))]
    pub(crate) fn measure_publish(
        &mut self,
        stage: &NativeStageHandle,
    ) -> Result<(NativePublishedObject, [Duration; 3]), NativeObjectError> {
        let mut timings = [Duration::ZERO; 3];
        let published = self.publish_inner(stage, false, None, Some(&mut timings))?;
        Ok((published, timings))
    }

    fn publish_inner(
        &mut self,
        stage: &NativeStageHandle,
        open_tail: bool,
        base: Option<&ChunkManifest>,
        #[cfg(test)] mut timings: Option<&mut [Duration; 3]>,
    ) -> Result<NativePublishedObject, NativeObjectError> {
        let mut manifest = stage.start.header()?.clone();
        manifest.length = stage.start.target_length;
        let replacement = match (stage.start.kind, base) {
            (STAGE_REPLACE_RANGE, Some(base)) if !open_tail => {
                if base.generation != stage.start.expected_generation
                    || base.bucket != manifest.bucket || base.key != manifest.key
                    || self.meta.native_manifest_digest(base)?.as_slice()
                        != stage.start.expected_manifest_digest
                {
                    return Err(invalid("native partial publication base changed").into());
                }
                Some((base, stage.start.replacement_span(base)?))
            }
            (STAGE_REPLACE_RANGE, _) | (_, Some(_)) =>
                return Err(invalid("native partial publication requires its sealed base").into()),
            _ => None,
        };
        let untouched = replacement.as_ref().map_or(0, |(base, range)| base.extents.len() - range.len());
        let expected_extents = untouched + stage.chunks.len();
        if expected_extents > MAX_CHUNK_EXTENTS {
            return Err(invalid("native publication exceeds the extent limit").into());
        }
        let log = manifest.initialized_log.as_mut().unwrap();
        let mut retained_binding =
            if expected_extents == 1 && manifest.extents.is_empty() && log.chunks.is_empty() {
                manifest.extents = std::mem::take(&mut self.publish_extent_scratch);
                log.chunks = std::mem::take(&mut self.publish_binding_scratch);
                log.chunks.pop()
            } else {
                None
            };
        manifest.extents.reserve_exact(expected_extents);
        log.chunks.reserve_exact(expected_extents);
        if let Some((base, range)) = &replacement {
            manifest.extents.extend_from_slice(&base.extents[..range.start]);
            log.chunks.extend_from_slice(&base.initialized_log.as_ref().unwrap().chunks[..range.start]);
        }
        let mut last_route = None;
        for (index, owned) in stage.chunks.iter().enumerate() {
            let tail = open_tail && index + 1 == stage.chunks.len();
            let retain_route = stage.chunks.get(index + 1)
                .and_then(|next| next.extent.as_ref())
                .is_some_and(|next| next.group == owned.extent.as_ref().unwrap().group);
            manifest.extents.push(self.complete_chunk(
                owned, tail, &mut last_route, retain_route, #[cfg(test)] timings.as_deref_mut(),
            )?);
            let source = owned.initialization.as_ref().unwrap();
            let binding = if expected_extents == 1 {
                let mut binding = retained_binding.take().unwrap_or_default();
                let InitializedChunk { extent_index, chunk_generation, writer_epoch, replicas } = source;
                binding.extent_index = *extent_index;
                binding.chunk_generation = *chunk_generation;
                binding.writer_epoch = *writer_epoch;
                binding.replicas.resize_with(replicas.len(), InitializedReplica::default);
                for (target, source) in binding.replicas.iter_mut().zip(replicas) {
                    let InitializedReplica { member_id, initialization, storage_incarnation } = source;
                    target.member_id.clone_from(member_id);
                    target.initialization.clone_from(initialization);
                    target.storage_incarnation.clone_from(storage_incarnation);
                }
                binding
            } else {
                source.clone()
            };
            manifest.initialized_log.as_mut().unwrap().chunks.push(binding);
        }
        if let Some((base, range)) = replacement {
            manifest.extents.extend_from_slice(&base.extents[range.end..]);
            let next = &mut manifest.initialized_log.as_mut().unwrap().chunks;
            for binding in &base.initialized_log.as_ref().unwrap().chunks[range.end..] {
                let mut binding = binding.clone();
                binding.extent_index = next.len() as u32;
                next.push(binding);
            }
        }
        manifest.validate()?;
        #[cfg(test)]
        let committing = timings.as_ref().map(|_| Instant::now());
        let (reply, sent) = self.call_stage_mutation(stage, |reference| {
            Operation::Publish(NativePublish {
                stage: Some(reference),
                manifest: Some(manifest),
                expected_lease: None,
            })
        })?;
        #[cfg(test)]
        if let Some(timings) = timings {
            timings[2] = committing.unwrap().elapsed();
        }
        if reply.version != 1 || reply.commit_index == 0 {
            return Err(unproven_grant(
                "native publication omitted its committed reply identity",
            ));
        }
        let manifest = reply
            .manifest
            .ok_or_else(|| unproven_grant("native publication omitted its object"))?;
        manifest
            .validate()
            .map_err(|_| unproven_grant("native publication returned an invalid object"))?;
        let expected = stage.start.header()?;
        if manifest.bucket != expected.bucket
            || manifest.key != expected.key
            || manifest.generation != expected.generation
            || manifest.length != stage.start.target_length
            || manifest.extents.len() != expected_extents
            || manifest
                .initialized_log
                .as_ref()
                .map(|log| &log.object_incarnation)
                != expected
                    .initialized_log
                    .as_ref()
                    .map(|log| &log.object_incarnation)
        {
            return Err(unproven_grant("native publication returned another object"));
        }
        let tail = manifest
            .extents
            .last()
            .is_some_and(|extent| extent.flags == CHUNK_FLAG_TAIL);
        if tail != (open_tail && !stage.chunks.is_empty()) {
            return Err(unproven_grant(
                "native publication changed its tail boundary",
            ));
        }
        let (writer_start, deadline) = if tail {
            let lease = reply
                .lease
                .as_ref()
                .ok_or_else(|| unproven_grant("native publication omitted its writer grant"))?;
            let binding = manifest
                .initialized_log
                .as_ref()
                .unwrap()
                .physical_binding(&manifest, manifest.extents.len() - 1)
                .map_err(|_| {
                    unproven_grant("native publication returned invalid tail authority")
                })?;
            if !open_tail
                || lease.holder != stage.start.holder
                || lease.epoch != binding.writer_epoch
            {
                return Err(unproven_grant(
                    "native publication writer grant does not own its tail",
                ));
            }
            let mut start = stage.start.clone();
            start.writer_epoch = lease.epoch;
            start.expires_at_ms = lease.expires_at_ms;
            (Some(start), writer_deadline(lease, reply.now_ms, sent)?)
        } else {
            if reply.lease.is_some() {
                return Err(unproven_grant(
                    "sealed native publication returned a writer grant",
                ));
            }
            (None, sent)
        };
        Ok(NativePublishedObject {
            manifest,
            writer_start,
            deadline,
            lease: reply.lease,
        })
    }
    /// Confirm that the current generation is the exact publication from a partial stage.
    /// Use after an uncertain publication reply. A superseding generation leaves the
    /// original operation uncertain. Confirmation uses a catalog read.
    pub fn confirm_partial_replacement(
        &mut self,
        stage: &NativeStageHandle,
        base: &ChunkManifest,
    ) -> Result<ChunkManifest, NativeObjectError> {
        let header = stage.start.header()?;
        let manifest = self.meta.read_chunk_manifest(&header.bucket, &header.key)
            .map_err(NativeObjectError::Unknown)?;
        crate::native_object_state::verify_partial_publication(
            &stage.start, stage.revision, &stage.chunks, base, &manifest,
        ).map_err(NativeObjectError::Unknown)?;
        Ok(manifest)
    }

    /// Confirm a committed partial replacement even if a later generation is current.
    /// Returns the confirmed generation and its metadata commit position. An unavailable
    /// or evicted receipt leaves the earlier operation uncertain.
    pub fn confirm_partial_publication_receipt(
        &mut self,
        stage: &NativeStageHandle,
    ) -> Result<(u64, u64), NativeObjectError> {
        if stage.start.kind != crate::native_object_state::STAGE_REPLACE_RANGE {
            return Err(invalid("confirmation requires a partial replacement stage").into());
        }
        let response = self.meta.native_object(NativeObjectRequest::query(NativeObjectRead {
            kind: 9,
            stage_id: stage.start.stage_id,
            stage_revision: stage.revision,
            request_nonce: stage.start.request_nonce.clone(),
            ..Default::default()
        })).map_err(NativeObjectError::Unknown)?;
        if response.published_generation != stage.start.header()?.generation
            || response.publication_position <= stage.revision
            || response.publication_position > response.commit_index
        {
            return Err(NativeObjectError::Unknown(invalid("native publication receipt does not match its stage")));
        }
        Ok((response.published_generation, response.publication_position))
    }

    pub fn writer(
        &mut self,
        published: &NativePublishedObject,
    ) -> Result<NativeTailWriter, NativeObjectError> {
        let manifest = &published.manifest;
        let start = published
            .writer_start
            .as_ref()
            .ok_or_else(|| invalid("object has no writer grant"))?;
        let original = start.header()?;
        if manifest.bucket != original.bucket
            || manifest.key != original.key
            || manifest.generation != original.generation
            || manifest
                .initialized_log
                .as_ref()
                .map(|log| &log.object_incarnation)
                != original
                    .initialized_log
                    .as_ref()
                    .map(|log| &log.object_incarnation)
        {
            return Err(invalid("published writer object identity changed").into());
        }
        let lease = published
            .lease
            .as_ref()
            .ok_or_else(|| invalid("object has no writer grant"))?;
        if Instant::now() >= published.deadline {
            return Err(invalid("published writer grant has expired").into());
        }
        let index = manifest
            .extents
            .len()
            .checked_sub(1)
            .ok_or_else(|| invalid("empty object has no tail"))?;
        let extent = &manifest.extents[index];
        if extent.flags != CHUNK_FLAG_TAIL {
            return Err(invalid("object has no open tail").into());
        }
        let binding = manifest
            .initialized_log
            .as_ref()
            .unwrap()
            .physical_binding(manifest, index)?;
        if lease.epoch != binding.writer_epoch || lease.holder != start.holder {
            return Err(invalid("published writer grant does not match its tail").into());
        }
        let group = self.group(&extent.group)?;
        if binding.member_ids.as_slice() != group.member_ids {
            return Err(invalid("tail route members changed").into());
        }
        let mut clients = std::array::from_fn(|_| None);
        let mut capacity = super::log_op::MAX_OP_DATA;
        for (i, endpoint) in group.api_endpoints.iter().enumerate() {
            let mut client = RemoteReplicaClient::connect(endpoint, &self.replica)?;
            let reply = client.log_call(
                LogOpRequest::publication_probe(
                    binding.volume_id,
                    binding.chunk_id,
                    binding.generation,
                )
                .for_storage(binding.storage_incarnations[i], binding.initializations[i]),
            )?;
            check_member(
                &reply,
                binding.storage_incarnations[i],
                binding.initializations[i],
                binding.writer_epoch,
            )?;
            if reply.published_length != extent.length {
                return Err(invalid("tail advanced before this creation writer opened").into());
            }
            capacity = capacity.min(capacity_of(&reply, &self.replica)?);
            clients[i] = Some(client);
        }
        Ok(NativeTailWriter {
            binding,
            group,
            options: self.replica.clone(),
            clients,
            capacity,
            chunk_bytes: self.chunk_bytes,
            deadline: published.deadline,
            length: extent.length,
            object_offset: extent.object_offset,
            incarnation: manifest
                .initialized_log
                .as_ref()
                .unwrap()
                .object_incarnation
                .as_slice()
                .try_into()
                .unwrap(),
            pending: None,
            seal_state: TailSealState::Open,
            bucket: original.bucket.clone(),
            key: original.key.clone(),
            lease: lease.clone(),
            origin: std::sync::Arc::clone(&self.origin),
        })
    }
    /// Renew through the client that opened this writer, at a metadata boundary. An uncertain reply never extends
    /// the prior local grant or replaces an unresolved data append attempt.
    pub fn renew_writer(
        &mut self,
        writer: &mut NativeTailWriter,
        ttl_ms: u64,
    ) -> Result<(), NativeObjectError> {
        if !std::sync::Arc::ptr_eq(&self.origin, &writer.origin) {
            return Err(invalid("renewal requires the client that opened this writer").into());
        }
        if Instant::now() >= writer.deadline {
            return Err(invalid("native writer is expired or fenced").into());
        }
        let (reply, sent) = self.call(NativeObjectRequest::mutation(
            Operation::RenewWriter(NativeWriterRenewal {
                bucket: writer.bucket.clone(),
                key: writer.key.clone(),
                before: Some(writer.lease.clone()),
                after: None,
            }),
            ttl_ms,
        ))?;
        let lease = reply
            .lease
            .as_ref()
            .ok_or_else(|| unproven_grant("native renewal omitted its writer grant"))?;
        if reply.version != 1
            || reply.commit_index == 0
            || lease.holder != writer.lease.holder
            || lease.epoch != writer.lease.epoch
            || lease.epoch != writer.binding.writer_epoch
            || lease.expires_at_ms <= writer.lease.expires_at_ms
            || reply.now_ms >= writer.lease.expires_at_ms
            || lease.expires_at_ms.checked_sub(reply.now_ms) != Some(ttl_ms)
        {
            return Err(unproven_grant(
                "native renewal does not extend the same live writer",
            ));
        }
        let deadline = writer_deadline(lease, reply.now_ms, sent)?;
        writer.lease = lease.clone();
        writer.deadline = deadline;
        Ok(())
    }
    pub fn pin(
        &mut self,
        bucket: &str,
        key: &str,
        ttl_ms: u64,
    ) -> Result<NativePinnedObject, NativeObjectError> {
        let reply = self
            .call(NativeObjectRequest::mutation(
                Operation::OpenPin(NativeReadPin {
                    bucket: bucket.into(),
                    key: key.into(),
                    ..Default::default()
                }),
                ttl_ms,
            ))?
            .0;
        Ok(NativePinnedObject {
            manifest: reply
                .manifest
                .ok_or_else(|| invalid("native pin omitted its manifest"))?,
            pin: reply
                .pin
                .ok_or_else(|| invalid("native pin omitted its identity"))?,
        })
    }
    fn check_pin(&mut self, pin: &NativeReadPin) -> Result<(), NativeObjectError> {
        let reply = self
            .call(NativeObjectRequest::query(NativeObjectRead {
                kind: 3,
                pin_id: pin.pin_id,
                ..Default::default()
            }))?
            .0;
        if reply.pin.as_ref() != Some(pin) {
            return Err(invalid("read pin changed").into());
        }
        Ok(())
    }
    pub fn close_pin(&mut self, pinned: &NativePinnedObject) -> Result<(), NativeObjectError> {
        self.call(NativeObjectRequest::mutation(
            Operation::ClosePin(crate::native_object_outcome::NativePinRelease {
                pin_id: pinned.pin.pin_id,
                expected_expiry: pinned.pin.expires_at_ms,
            }),
            0,
        ))?;
        Ok(())
    }
    fn reader(
        &mut self,
        pinned: &NativePinnedObject,
        index: usize,
    ) -> Result<(ChunkLogReader, PhysicalMemberBinding), NativeObjectError> {
        let manifest = &pinned.manifest;
        let extent = &manifest.extents[index];
        let group = self.group(&extent.group)?;
        let binding = manifest
            .initialized_log
            .as_ref()
            .ok_or_else(|| invalid("pin lacks initialized chunks"))?
            .physical_binding(manifest, index)?;
        if binding.member_ids.as_slice() != group.member_ids {
            return Err(invalid("pinned route members changed").into());
        }
        Ok((
            ChunkLogReader::new(
                &group.api_endpoints,
                binding.volume_id,
                binding.chunk_id,
                binding.generation,
                self.replica.clone(),
            ),
            binding,
        ))
    }
    pub fn length(&mut self, pinned: &NativePinnedObject) -> Result<u64, NativeObjectError> {
        self.check_pin(&pinned.pin)?;
        let manifest = &pinned.manifest;
        if !manifest
            .extents
            .last()
            .is_some_and(|e| e.flags == CHUNK_FLAG_TAIL)
        {
            return Ok(manifest.length);
        }
        let index = manifest.extents.len() - 1;
        let (mut reader, binding) = self.reader(pinned, index)?;
        let mut error = None;
        let length = reader
            .physical_published_length(&binding, || self.pin_callback(&pinned.pin, &mut error));
        if let Some(error) = error {
            return Err(error);
        }
        Ok(manifest.extents[index].object_offset + length?)
    }
    fn pin_callback(
        &mut self,
        pin: &NativeReadPin,
        error: &mut Option<NativeObjectError>,
    ) -> Result<(), ChunkLogError> {
        match self.check_pin(pin) {
            Ok(()) => Ok(()),
            Err(e) => {
                *error = Some(e);
                Err(ChunkLogError::Refused(ObjectError::PreconditionFailed(
                    "authoritative native pin validation failed".into(),
                )))
            }
        }
    }
    pub fn read_range(
        &mut self,
        pinned: &NativePinnedObject,
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>, NativeObjectError> {
        offset
            .checked_add(length as u64)
            .ok_or_else(|| invalid("object range overflow"))?;
        self.check_pin(&pinned.pin)?;
        let mut bytes = Vec::new();
        let manifest = &pinned.manifest;
        let mut index = manifest.extents.partition_point(|extent| extent.object_offset <= offset);
        if length != 0 {
            index = index.checked_sub(1).ok_or_else(|| invalid("object range has no extent"))?;
        }
        while bytes.len() < length {
            let at = offset + bytes.len() as u64;
            let extent = manifest.extents.get(index)
                .ok_or_else(|| invalid("read exceeds sealed object range"))?;
            let physical = at.checked_sub(extent.object_offset)
                .ok_or_else(|| invalid("object range has no extent"))?;
            let count = if extent.flags == CHUNK_FLAG_TAIL {
                length - bytes.len()
            } else {
                let remaining = extent
                    .length
                    .checked_sub(physical)
                    .filter(|n| *n > 0)
                    .ok_or_else(|| invalid("read exceeds sealed object range"))?;
                (length - bytes.len()).min(remaining as usize)
            };
            if bytes.is_empty() && count < length {
                bytes.reserve(length);
            }
            let (mut reader, binding) = self.reader(pinned, index)?;
            let mut error = None;
            let footer = (extent.flags != CHUNK_FLAG_TAIL).then(|| SealedFooter {
                length: extent.length,
                crc: extent.footer_crc,
                sha256: extent.footer_sha256.clone(),
            });
            let result = reader.read_physical_into(
                &binding, footer.as_ref(), physical, count, &mut bytes,
                || self.pin_callback(&pinned.pin, &mut error),
            );
            if let Some(error) = error {
                return Err(error);
            }
            result?;
            index += 1;
        }
        self.check_pin(&pinned.pin)?;
        Ok(bytes)
    }
}
impl NativeStageHandle {
    pub fn reference(&self) -> NativeStageRef {
        NativeStageRef {
            stage_id: self.start.stage_id,
            expected_revision: self.revision,
            holder: self.start.holder.clone(),
        }
    }
}
fn check_member(
    reply: &LogOpReply,
    root: [u8; 16],
    init: [u8; 16],
    epoch: u64,
) -> Result<(), NativeObjectError> {
    if reply.epoch != epoch {
        return Err(ChunkLogError::StaleEpoch {
            current: reply.epoch,
        }
        .into());
    }
    if reply.storage_incarnation() != Some(root)
        || reply.publication_initialization() != Some(init)
        || !reply.publication_mode
    {
        return Err(invalid("unqualified initialized storage reply").into());
    }
    Ok(())
}
fn check_append(
    reply: &LogOpReply,
    root: [u8; 16],
    init: [u8; 16],
    epoch: u64,
    offset: u64,
    length: u32,
    tag: [u8; 16],
    published: u64,
) -> Result<(), NativeObjectError> {
    // Only a successful response to this exact tagged APPEND reaches here. Each
    // socket has one exchange in flight; storage checks the original range, tag
    // and bytes before replying. A tail probe or an uncertain exchange is not an ACK.
    check_member(reply, root, init, epoch)?;
    if reply.durable_length < offset + u64::from(length)
        || reply.published_length < published
        || reply
            .record_identity()
            .is_some_and(|r| r.offset != offset || r.length != length || r.attempt_tag != Some(tag))
    {
        return Err(ChunkLogError::AttemptMismatch { offset }.into());
    }
    Ok(())
}
fn capacity_of(reply: &LogOpReply, options: &ReplicaClientOptions) -> Result<usize, ObjectError> {
    usize::try_from(reply.publication_payload_limit)
        .ok()
        .map(|n| {
            n.min(options.max_payload_bytes)
                .min(super::log_op::MAX_OP_DATA + 512)
        })
        .and_then(|n| n.checked_sub(512))
        .filter(|n| *n > 0)
        .ok_or_else(|| invalid("native storage payload capacity is too small"))
}
struct PendingAppend {
    identity: AppendIdentity,
    progress: usize,
    fragment: Option<Vec<u8>>,
}
/// Physical completion of one issued writer's original member-bound tail.
/// It does not publish a manifest, transfer ownership, or retain the namespace for readers.
pub struct NativeSealedTail {
    binding: PhysicalMemberBinding,
    bucket: String,
    key: String,
    incarnation: [u8; 16],
    object_offset: u64,
    footer: SealedFooter,
}

impl NativeSealedTail {
    pub fn length(&self) -> u64 { self.object_offset + self.footer.length }
    pub fn object_identity(&self) -> (&str, &str, [u8; 16]) {
        (&self.bucket, &self.key, self.incarnation)
    }
    pub fn physical_binding(&self) -> &PhysicalMemberBinding { &self.binding }
    pub fn footer(&self) -> &SealedFooter { &self.footer }
}

enum TailSealState {
    Open,
    Sealing,
    Sealed(Box<NativeSealedTail>),
}

/// One existing initialized tail. A pending whole append owns at most one record buffer;
/// only its final record advances the complete-prefix marker.
pub struct NativeTailWriter {
    binding: PhysicalMemberBinding,
    group: ChunkGroupConfig,
    options: ReplicaClientOptions,
    clients: [Option<RemoteReplicaClient>; 3],
    capacity: usize,
    chunk_bytes: u64,
    deadline: Instant,
    length: u64,
    object_offset: u64,
    incarnation: [u8; 16],
    pending: Option<PendingAppend>,
    seal_state: TailSealState,
    bucket: String,
    key: String,
    lease: WriterLease,
    origin: std::sync::Arc<()>,
}
impl NativeTailWriter {
    pub fn length(&self) -> u64 {
        self.object_offset + self.length
    }
    pub fn holder(&self) -> &str {
        &self.lease.holder
    }
    pub fn lease_remaining(&self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }
    pub fn pending_identity(&self) -> Option<AppendIdentity> {
        self.pending.as_ref().map(|p| p.identity)
    }

    /// Freeze this issued writer's settled prefix on its original three members.
    /// The receipt is physical evidence only, not a metadata publication or a new grant.
    /// A partial attempt stops further appends and can retry only this same seal.
    pub fn seal(&mut self) -> Result<&NativeSealedTail, NativeObjectError> {
        if !matches!(self.seal_state, TailSealState::Sealed(_)) {
            self.seal_inner()?;
        }
        match &self.seal_state {
            TailSealState::Sealed(receipt) => Ok(receipt),
            _ => unreachable!("a successful seal installs its exact physical receipt"),
        }
    }

    fn seal_inner(&mut self) -> Result<(), NativeObjectError> {
        if self.pending.is_some() {
            return Err(NativeObjectError::Unknown(invalid("settle the original append before sealing")));
        }
        if Instant::now() >= self.deadline {
            return Err(NativeObjectError::Unknown(invalid("native seal requires the original live grant")));
        }
        self.seal_state = TailSealState::Sealing;
        for (slot, endpoint) in self.clients.iter_mut().zip(&self.group.api_endpoints) {
            if slot.is_none() {
                *slot = Some(RemoteReplicaClient::connect_for_native_control(endpoint.as_str(), &self.options)?);
            }
        }
        let mut probes = std::array::from_fn(|_| None);
        {
            let mut pending = std::array::from_fn(|_| None);
            for (i, slot) in self.clients.iter_mut().enumerate() {
                let request = LogOpRequest::publication_probe(self.binding.volume_id,
                    self.binding.chunk_id, self.binding.generation)
                    .for_storage(self.binding.storage_incarnations[i], self.binding.initializations[i]);
                match slot.as_mut().unwrap().begin_log_control(&request) {
                    Ok(reply) => pending[i] = Some(reply),
                    Err(error) => probes[i] = Some(Err(error)),
                }
            }
            collect_member_replies(&mut pending, &mut probes, #[cfg(test)] None);
        }
        let mut observed: [Option<LogOpReply>; 3] = std::array::from_fn(|_| None);
        for (i, result) in probes.into_iter().enumerate() {
            let reply = member_log_reply(result.unwrap(), self.clients[i].as_ref().unwrap())?;
            check_member(&reply, self.binding.storage_incarnations[i], self.binding.initializations[i],
                self.binding.writer_epoch)?;
            if reply.length != self.length || reply.durable_length != self.length
                || reply.published_length != self.length {
                return Err(invalid("native seal lacks the same complete prefix on every member").into());
            }
            observed[i] = Some(reply);
        }
        if Instant::now() >= self.deadline {
            return Err(NativeObjectError::Unknown(invalid("native seal grant expired before dispatch")));
        }
        let mut seals = std::array::from_fn(|_| None);
        {
            let mut pending = std::array::from_fn(|_| None);
            for (i, slot) in self.clients.iter_mut().enumerate() {
                if observed[i].as_ref().unwrap().sealed { continue; }
                let request = LogOpRequest::seal_publication(self.binding.volume_id,
                    self.binding.chunk_id, self.binding.generation, self.binding.writer_epoch,
                    self.binding.initializations[i], false)
                    .for_storage(self.binding.storage_incarnations[i], self.binding.initializations[i]);
                match slot.as_mut().unwrap().begin_log_control(&request) {
                    Ok(reply) => pending[i] = Some(reply),
                    Err(error) => seals[i] = Some(Err(error)),
                }
            }
            collect_member_replies(&mut pending, &mut seals, #[cfg(test)] None);
        }
        let mut footer = None;
        for (i, result) in seals.into_iter().enumerate() {
            let reply = match result {
                Some(result) => member_log_reply(result, self.clients[i].as_ref().unwrap())?,
                None => observed[i].take().unwrap(),
            };
            check_member(&reply, self.binding.storage_incarnations[i], self.binding.initializations[i],
                self.binding.writer_epoch)?;
            if !reply.sealed || reply.length != self.length || reply.durable_length != self.length
                || reply.published_length != self.length {
                return Err(invalid("native seal did not durably freeze its exact prefix").into());
            }
            let current = SealedFooter { length: reply.length, crc: reply.crc, sha256: reply.sha256 };
            if footer.as_ref().is_some_and(|previous| previous != &current) {
                return Err(invalid("native seal member footers differ").into());
            }
            footer = Some(current);
        }
        if Instant::now() >= self.deadline {
            return Err(NativeObjectError::Unknown(invalid("native seal confirmation exceeded its grant")));
        }
        self.seal_state = TailSealState::Sealed(Box::new(NativeSealedTail {
            binding: self.binding.clone(), bucket: self.bucket.clone(), key: self.key.clone(),
            incarnation: self.incarnation, object_offset: self.object_offset,
            footer: footer.expect("three qualified members supplied a footer"),
        }));
        Ok(())
    }
    pub fn append(
        &mut self,
        data: &[u8],
        identity: AppendIdentity,
    ) -> Result<u64, NativeObjectError> {
        let result = self.append_inner(data, identity);
        if matches!(
            &result,
            Err(NativeObjectError::Data(
                ChunkLogError::StaleEpoch { .. } | ChunkLogError::Sealed
            ))
        ) {
            self.deadline = Instant::now();
        }
        match result {
            Err(error)
                if self.pending.is_some() && !matches!(&error, NativeObjectError::Unknown(_)) =>
            {
                Err(NativeObjectError::Unknown(ObjectError::PreconditionFailed(
                    format!("original native append remains unsettled: {error:?}"),
                )))
            }
            other => other,
        }
    }
    fn append_inner(
        &mut self,
        data: &[u8],
        identity: AppendIdentity,
    ) -> Result<u64, NativeObjectError> {
        if !matches!(self.seal_state, TailSealState::Open) {
            return Err(invalid("native writer has entered sealing").into());
        }
        if data.is_empty()
            || identity.attempt_id == [0; 16]
            || identity.object_incarnation != self.incarnation
            || identity.request_offset != self.length()
            || identity.request_length != data.len() as u64
        {
            return Err(invalid("native append does not bind the original object range").into());
        }
        let end = self
            .length
            .checked_add(data.len() as u64)
            .filter(|n| *n <= self.chunk_bytes)
            .ok_or_else(|| invalid("native append needs a chunk switch"))?;
        if self
            .pending
            .as_ref()
            .is_some_and(|p| p.identity != identity)
        {
            return Err(invalid("settle the original pending append first").into());
        }
        let pending = self.pending.get_or_insert_with(|| PendingAppend {
            identity,
            progress: 0,
            fragment: None,
        });
        let append_target = AppendTarget::from(&self.binding);
        while pending.progress < data.len() {
            if Instant::now() >= self.deadline {
                return Err(NativeObjectError::Unknown(invalid(
                    "native writer lease deadline reached",
                )));
            }
            let count = (data.len() - pending.progress).min(self.capacity);
            let bytes = &data[pending.progress..pending.progress + count];
            if pending.fragment.as_deref().is_some_and(|fragment| fragment != bytes) {
                return Err(invalid("pending append bytes changed").into());
            }
            let offset = self.length + pending.progress as u64;
            let published = if pending.progress + count == data.len() {
                end
            } else {
                self.length
            };
            let tag = identity.record_tag(
                self.binding.volume_id,
                self.binding.chunk_id,
                self.binding.generation,
                offset,
                self.object_offset + offset,
                count as u32,
            )?;
            if let Err(error) = append_to_members(
                &append_target,
                &self.group.api_endpoints,
                &self.options,
                &mut self.clients,
                bytes,
                offset,
                tag,
                published,
                None,
                Some(self.deadline),
                #[cfg(test)] None,
            ) {
                pending.fragment.get_or_insert_with(|| bytes.to_vec());
                return Err(error);
            }
            pending.progress += count;
            pending.fragment = None;
        }
        if Instant::now() >= self.deadline {
            return Err(NativeObjectError::Unknown(invalid(
                "native append confirmation exceeded its lease deadline",
            )));
        }
        self.length = end;
        self.pending = None;
        Ok(self.length())
    }
}

struct AppendTarget {
    volume_id: u64,
    chunk_id: u64,
    generation: u32,
    writer_epoch: u64,
    storage_incarnations: [[u8; 16]; 3],
    initializations: [[u8; 16]; 3],
}

impl From<&PhysicalMemberBinding> for AppendTarget {
    fn from(binding: &PhysicalMemberBinding) -> Self {
        Self {
            volume_id: binding.volume_id,
            chunk_id: binding.chunk_id,
            generation: binding.generation,
            writer_epoch: binding.writer_epoch,
            storage_incarnations: binding.storage_incarnations,
            initializations: binding.initializations,
        }
    }
}

// All requests are started before waiting for replies. Each frame borrows the
// same payload and owns only its member-specific metadata.
fn append_to_members(
    binding: &AppendTarget,
    endpoints: &[impl AsRef<str>],
    options: &ReplicaClientOptions,
    clients: &mut [Option<RemoteReplicaClient>],
    data: &[u8],
    offset: u64,
    tag: [u8; 16],
    published: u64,
    seal: Option<(u32, u32)>,
    deadline: Option<Instant>,
    #[cfg(test)] replica_acks: Option<(&mut [Duration; 3], Instant)>,
) -> Result<(), NativeObjectError> {
    let mut errors: [Option<NativeObjectError>; 3] = std::array::from_fn(|_| None);
    for (member, client) in clients.iter_mut().enumerate() {
        if client.is_none() {
            match RemoteReplicaClient::connect(endpoints[member].as_ref(), options) {
                Ok(connected) => *client = Some(connected),
                Err(error) => errors[member] = Some(NativeObjectError::Unknown(error)),
            }
        }
    }
    let mut results: [Option<Result<super::message::ReplicaReply, ObjectError>>; 3] =
        std::array::from_fn(|_| None);
    {
        let mut pending: [Option<super::client::PendingReplicaReply<'_>>; 3] =
            std::array::from_fn(|_| None);
        for (member, client) in clients.iter_mut().enumerate() {
            if errors[member].is_some() {
                continue;
            }
            let mut request = LogOpRequest::append_published(
                binding.volume_id,
                binding.chunk_id,
                binding.generation,
                binding.writer_epoch,
                offset,
                Vec::new(),
                tag,
                published,
                binding.initializations[member],
            )
            .for_storage(
                binding.storage_incarnations[member],
                binding.initializations[member],
            );
            if let Some((flags, _)) = seal {
                request.flags = flags;
            }
            let frame = super::shared_log_append_request::SharedLogAppendRequest::new(
                request,
                data,
            )?;
            match client
                .as_mut()
                .unwrap()
                .begin_shared_log_before(frame, deadline)
            {
                Ok(reply) => pending[member] = Some(reply),
                Err(error) => results[member] = Some(Err(error)),
            }
        }
        collect_member_replies(
            &mut pending,
            &mut results,
            #[cfg(test)]
            replica_acks.map(|(acks, start)| (acks, start, (binding.volume_id, binding.chunk_id))),
        );
    }
    let mut first = None;
    for member in 0..3 {
        if errors[member].is_none() {
            let unusable = clients[member]
                .as_ref()
                .unwrap()
                .needs_standalone_reconnect();
            errors[member] = match results[member].take().unwrap() {
                Ok(super::message::ReplicaReply::LogOp(reply)) if seal.is_some_and(|(_, crc)| {
                    !reply.sealed || reply.crc != crc || !reply.sha256.is_empty()
                        || reply.length != published || reply.durable_length != published
                        || reply.published_length != published
                }) => {
                    Some(ChunkLogError::AttemptMismatch { offset }.into())
                }
                Ok(super::message::ReplicaReply::LogOp(reply)) => check_append(
                    &reply,
                    binding.storage_incarnations[member],
                    binding.initializations[member],
                    binding.writer_epoch,
                    offset,
                    data.len() as u32,
                    tag,
                    published,
                )
                .err(),
                Ok(_) => Some(NativeObjectError::Unknown(ObjectError::Corruption(
                    "unexpected native append reply".into(),
                ))),
                Err(error) => Some(LogCallError::from_object(error, unusable).into()),
            };
            if unusable {
                clients[member] = None;
            }
        }
        if let Some(error) = errors[member].take() {
            let fatal = matches!(
                &error,
                NativeObjectError::Data(ChunkLogError::StaleEpoch { .. } | ChunkLogError::Sealed)
            );
            if first.is_none() || fatal {
                first = Some(error);
            }
        }
    }
    match first {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn supports_combined_seal(
    clients: &mut [Option<RemoteReplicaClient>; 3],
    identities: &[([u8; 16], [u8; 16]); 3],
    probe: LogOpRequest,
    capacity: Option<(usize, &ReplicaClientOptions)>,
) -> bool {
    use super::message::ReplicaReply;
    let mut results = std::array::from_fn(|_| None);
    {
        let mut pending = std::array::from_fn(|_| None);
        for (i, client) in clients.iter_mut().enumerate() {
            match client.as_mut().unwrap().begin_log_control(&probe) {
                Ok(reply) => pending[i] = Some(reply),
                Err(error) => results[i] = Some(Err(error)),
            }
        }
        collect_member_replies(&mut pending, &mut results, #[cfg(test)] None);
    }
    let mut supported = true;
    for (i, (client, result)) in clients.iter_mut().zip(results).enumerate() {
        supported &= matches!(result, Some(Ok(ReplicaReply::LogOp(reply))
            ) if reply.has_storage_write_protocol(identities[i].0)
                && capacity.is_none_or(|(bytes, options)| capacity_of(&reply, options).is_ok_and(|limit| bytes <= limit)));
        if client.as_ref().unwrap().needs_standalone_reconnect() {
            *client = None;
        }
    }
    supported
}

fn member_log_reply(
    result: Result<super::message::ReplicaReply, ObjectError>,
    client: &RemoteReplicaClient,
) -> Result<LogOpReply, NativeObjectError> {
    match result {
        Ok(super::message::ReplicaReply::LogOp(reply)) => Ok(reply),
        Ok(_) => Err(invalid("unexpected native member reply").into()),
        Err(error) => {
            Err(LogCallError::from_object(error, client.needs_standalone_reconnect()).into())
        }
    }
}

fn collect_member_replies(
    pending: &mut [Option<super::client::PendingReplicaReply<'_>>; 3],
    results: &mut [Option<Result<super::message::ReplicaReply, ObjectError>>; 3],
    #[cfg(test)] mut replica_acks: Option<(&mut [Duration; 3], Instant, (u64, u64))>,
) {
    #[cfg(test)]
    let trace = replica_acks.is_some() && {
        static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *ENABLED.get_or_init(|| {
            std::env::var("MATRIXOBJECT_NATIVE_TRACE_REPLICA_CREATE_DISPATCH").as_deref() == Ok("true")
        })
    };
    #[cfg(test)]
    let mut receipts = [None; 3];
    #[cfg(test)]
    if trace {
        for reply in pending.iter_mut().flatten() {
            reply.trace_receipt();
        }
    }
    while pending.iter().any(Option::is_some) {
        let mut progress = false;
        for (member, slot) in pending.iter_mut().enumerate() {
            let result = slot.as_mut().and_then(|reply| {
                let before = reply.transferred_bytes();
                let result = reply.poll();
                progress |= result.is_some() || reply.transferred_bytes() != before;
                result
            });
            if let Some(result) = result {
                #[cfg(test)]
                if let Some((elapsed, start, _)) = replica_acks.as_mut() {
                    let completed = Instant::now();
                    elapsed[member] = completed.duration_since(*start);
                    if trace && result.is_ok() {
                        receipts[member] = slot.as_ref().and_then(|reply| {
                            let (sent, first_read) = reply.receipt_milestones()?;
                            Some((
                                sent.duration_since(*start),
                                first_read.duration_since(sent),
                                completed.duration_since(first_read),
                            ))
                        });
                    }
                }
                results[member] = Some(result);
                *slot = None;
            }
        }
        if !progress {
            super::replica_set::wait_for_pending(pending);
        }
    }
    #[cfg(test)]
    if let Some((_, _, (volume, chunk))) = replica_acks {
        for (member, receipt) in receipts.into_iter().enumerate() {
            if let Some((send, first_read, decode)) = receipt {
                eprintln!(
                    "NATIVE_CLIENT_REPLICA_RECEIPT volume={volume} chunk={chunk} member={} send_ns={} wait_for_first_read_ns={} read_and_decode_ns={}",
                    member + 1, send.as_nanos(), first_read.as_nanos(), decode.as_nanos(),
                );
            }
        }
    }
}

#[cfg(test)]
mod shared_write_tests {
    use super::*;
    use std::sync::Arc;
    struct Nodes {
        root: std::path::PathBuf,
        stops: Vec<super::super::ReplicaNodeShutdown>,
        workers: Vec<std::thread::JoinHandle<std::io::Result<()>>>,
        endpoints: Vec<String>,
    }
    impl Drop for Nodes {
        fn drop(&mut self) {
            for stop in &self.stops {
                stop.stop();
            }
            for worker in self.workers.drain(..) {
                worker.join().unwrap().unwrap();
            }
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    #[cfg(target_os = "linux")]
    fn kernel_write_bytes() -> u64 {
        std::fs::read_to_string("/proc/self/io")
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("write_bytes:"))
            .expect("Linux process I/O accounting is incomplete")
            .trim()
            .parse()
            .unwrap()
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "release-mode kernel I/O measurement on a disk-backed filesystem"]
    fn measure_native_same_tail_group_amplification() {
        use super::super::log_chunk_store::{sync_pending, LogChunkStore};
        const SAMPLES: usize = 256;
        const BYTES: usize = 4096;
        let root = std::env::temp_dir().join(format!("native-group-io-{}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        let fixture = Nodes { root, stops: Vec::new(), workers: Vec::new(), endpoints: Vec::new() };
        for size in [1, 4] {
            let mut store = LogChunkStore::open(&fixture.root.join(size.to_string())).unwrap();
            store.set_publication_writes(true);
            let storage = store.apply(&LogOpRequest::storage_probe()).unwrap().storage_incarnation().unwrap();
            let init = [1; 16];
            store.apply(&LogOpRequest::initialize_publication(1, 1, 1, 1, init)
                .for_storage(storage, init)).unwrap();
            let commits = store.commits();
            let before = kernel_write_bytes();
            for batch in (0..SAMPLES).step_by(size) {
                for index in batch..batch + size {
                    let offset = (index * BYTES) as u64;
                    let request = LogOpRequest::append_published(1, 1, 1, 1, offset,
                        vec![0x57; BYTES], (index as u128 + 1).to_le_bytes(), offset + BYTES as u64, init)
                        .for_storage(storage, init);
                    store.apply_deferred(&request).unwrap();
                }
                let pending = store.take_pending_syncs().unwrap();
                assert_eq!(pending.len(), 1);
                sync_pending(&pending).unwrap();
                store.note_synced(&pending);
            }
            let writes = kernel_write_bytes() - before;
            let commits = store.commits() - commits;
            assert_eq!(commits, (SAMPLES / size) as u64);
            let tail = store.apply(&LogOpRequest::publication_tail(1, 1, 1).for_storage(storage, init)).unwrap();
            assert_eq!(tail.durable_length, (SAMPLES * BYTES) as u64);
            assert_eq!(tail.published_length, tail.durable_length);
            eprintln!("NATIVE_SAME_TAIL_GROUP size={size} syncs={commits} kernel_write_bytes={writes} logical_bytes={}", SAMPLES * BYTES);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "release-mode kernel I/O measurement on a disk-backed filesystem"]
    fn measure_native_fresh_chunk_write_amplification() {
        use super::super::log_chunk_store::LogChunkStore;

        const SAMPLES: u64 = 256;
        let root = std::env::temp_dir().join(format!("native-fresh-io-{}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        let fixture = Nodes { root, stops: Vec::new(), workers: Vec::new(), endpoints: Vec::new() };
        let mut store = LogChunkStore::open(&fixture.root).unwrap();
        store.set_publication_writes(true);
        let storage = store.apply(&LogOpRequest::storage_probe()).unwrap().storage_incarnation().unwrap();
        let before = kernel_write_bytes();
        for chunk in 1..=SAMPLES {
            let init = (chunk as u128).to_le_bytes();
            let mut request = LogOpRequest::append_published(
                1, chunk, 1, 1, 0, vec![0x57; 4096], init, 4096, init,
            )
            .for_storage(storage, init);
            request.flags = super::super::log_op::FLAG_CREATE_SEALED;
            let request = LogOpRequest::from_payload_owned(
                prost::Message::encode_to_vec(&request),
            )
            .unwrap();
            let reply = store.apply_deferred(&request).unwrap();
            assert!(reply.sealed);
            assert_eq!(reply.durable_length, 4096);
            assert!(store.take_pending_syncs().unwrap().is_empty());
        }
        let written = kernel_write_bytes() - before;
        eprintln!("NATIVE_COMBINED_CREATE_IO samples={SAMPLES} payload=4096 written={written}");

        let mut first_chunk = SAMPLES + 1;
        for (bytes, shared_flush) in [(4096, false), (16384, false), (65536, false), (4096, true)] {
            let mut writes = [0; 3];
            for chunk in first_chunk..first_chunk + SAMPLES {
                let init = (chunk as u128).to_le_bytes();
                let requests = [
                    LogOpRequest::initialize_publication(1, chunk, 1, 1, init),
                    LogOpRequest::append_published(1, chunk, 1, 1, 0, vec![0x57; bytes], init, bytes as u64, init),
                    LogOpRequest::seal_publication(1, chunk, 1, 1, init, false),
                ];
                let mut previous = kernel_write_bytes();
                for (index, request) in requests.into_iter().enumerate() {
                    let request = request.for_storage(storage, init);
                    let reply = if shared_flush && index == 1 {
                        store.apply_deferred(&request).unwrap()
                    } else {
                        store.apply(&request).unwrap()
                    };
                    let after = kernel_write_bytes();
                    writes[index] += after - previous;
                    previous = after;
                    assert_eq!(reply.durable_length, if index == 0 { 0 } else { bytes as u64 });
                    assert_eq!(reply.sealed, index == 2);
                }
                assert!(store.take_pending_syncs().unwrap().is_empty());
            }
            eprintln!("NATIVE_FRESH_CHUNK_IO samples={SAMPLES} payload_bytes={bytes} shared_flush={shared_flush} logical_bytes={} initialize_write_bytes={} append_write_bytes={} seal_write_bytes={}",
                SAMPLES * bytes as u64, writes[0], writes[1], writes[2]);
            first_chunk += SAMPLES;
        }
    }

    #[test]
    #[ignore = "release-mode benchmark with three journal-backed TCP replicas"]
    fn measure_native_all_member_append_at_growing_corpora() {
        use super::super::log_chunk_store::LogChunkStore;

        const SAMPLES: usize = 256;
        const BYTES: usize = 4096;
        let data: Arc<[u8]> = Arc::from([0x57; BYTES]);
        let options = ReplicaClientOptions {
            read_timeout: Duration::from_secs(10),
            ..Default::default()
        };
        let seed_parent = std::env::var_os("MATRIXOBJECT_CORPUS_SEED_DIR");
        for corpus in [1024u64, 8192, 32768, 131072] {
            let name = format!("native-all-members-{}-{corpus}", std::process::id());
            let root = std::env::temp_dir().join(&name);
            std::fs::create_dir(&root).unwrap();
            let mut nodes = Nodes { root, stops: Vec::new(), workers: Vec::new(), endpoints: Vec::new() };
            let tail = corpus + 1;
            let mut binding = PhysicalMemberBinding {
                volume_id: 1,
                chunk_id: tail,
                generation: 1,
                writer_epoch: 1,
                storage_incarnations: [[0; 16]; 3],
                initializations: [[1; 16], [2; 16], [3; 16]],
                member_ids: ["a".into(), "b".into(), "c".into()],
            };
            let mut files = Vec::with_capacity(3);
            for member in 0..3 {
                let dir = nodes.root.join(format!("node-{member}"));
                let log_dir = dir.join("logchunks");
                std::fs::create_dir_all(&log_dir).unwrap();
                let seed = seed_parent.as_ref().map(|parent| {
                    let path = std::path::Path::new(parent).join(format!("{name}-{member}"));
                    std::fs::create_dir(&path).unwrap();
                    path
                });
                let mut store = LogChunkStore::open(seed.as_ref().unwrap_or(&log_dir)).unwrap();
                store.set_publication_writes(true);
                let storage = store.apply(&LogOpRequest::storage_probe()).unwrap().storage_incarnation().unwrap();
                binding.storage_incarnations[member] = storage;
                let init = binding.initializations[member];
                for chunk in 1..=tail {
                    store.apply(&LogOpRequest::initialize_publication(1, chunk, 1, 1, init)
                        .for_storage(storage, init)).unwrap();
                    if chunk == tail {
                        break;
                    }
                    store.apply(&LogOpRequest::append_published(1, chunk, 1, 1, 0,
                        data.to_vec(), [9; 16], BYTES as u64, init)
                        .for_storage(storage, init)).unwrap();
                    store.apply(&LogOpRequest::seal_publication(1, chunk, 1, 1, init, false)
                        .for_storage(storage, init)).unwrap();
                }
                drop(store);
                if let Some(seed) = seed {
                    assert!(std::process::Command::new("cp").arg("-a").arg(seed.join("."))
                        .arg(&log_dir).status().unwrap().success());
                    std::fs::remove_dir_all(seed).unwrap();
                }
                let file = log_dir.join(format!("{:016x}-{tail:016x}.log", 1));
                let initial = file.metadata().unwrap().len();
                files.push((file, initial));
                let binding_started = Instant::now();
                let server = super::super::ReplicaNodeServer::bind_with_journal(
                    "127.0.0.1:0",
                    super::super::ReplicaNodeOptions { publication_writes: true, ..Default::default() },
                    &dir.join("journal"),
                ).unwrap();
                eprintln!("NATIVE_ALL_MEMBER_BIND corpus={corpus} member={member} bind_ns={}",
                    binding_started.elapsed().as_nanos());
                nodes.endpoints.push(server.local_addr().unwrap().to_string());
                nodes.stops.push(server.shutdown_handle());
                nodes.workers.push(std::thread::spawn(move || server.serve()));
            }
            if seed_parent.is_some() {
                assert!(std::process::Command::new("sync").arg("-f").arg(&nodes.root)
                    .status().unwrap().success());
            }
            let group = ChunkGroupConfig { api_endpoints: nodes.endpoints.clone(), ..Default::default() };
            let mut clients: Vec<_> = group.api_endpoints.iter().map(|endpoint| {
                Some(RemoteReplicaClient::connect(endpoint, &options).unwrap())
            }).collect();
            for (member, client) in clients.iter_mut().enumerate() {
                let storage = binding.storage_incarnations[member];
                let init = binding.initializations[member];
                let start = Instant::now();
                let reply = client.as_mut().unwrap().log_call(
                    LogOpRequest::publication_tail(1, tail, 1).for_storage(storage, init),
                ).unwrap();
                let elapsed = start.elapsed().as_nanos();
                check_member(&reply, storage, init, 1).unwrap();
                assert_eq!(reply.durable_length, 0);
                eprintln!("NATIVE_ALL_MEMBER_STARTUP corpus={corpus} member={member} tail_probe_ns={elapsed}");
            }
            let mut append_samples = Vec::with_capacity(SAMPLES);
            let mut retry_samples = Vec::with_capacity(SAMPLES);
            #[cfg(target_os = "linux")]
            let before_writes = kernel_write_bytes();
            for index in 0..SAMPLES {
                let offset = (index * BYTES) as u64;
                let tag = (index as u128 + 1).to_le_bytes();
                for samples in [&mut append_samples, &mut retry_samples] {
                    let start = Instant::now();
                    append_to_members(&AppendTarget::from(&binding), &group.api_endpoints, &options, &mut clients, &data,
                        offset, tag, offset + BYTES as u64, None, None, None).unwrap();
                    samples.push(start.elapsed().as_nanos());
                }
            }
            #[cfg(target_os = "linux")]
            let append_writes = kernel_write_bytes() - before_writes;
            let file_growth: u64 = files.iter().map(|(file, initial)| {
                let growth = file.metadata().unwrap().len() - initial;
                assert_eq!(growth, (SAMPLES * (BYTES + crate::log_chunk::PUBLISHED_LOG_HEADER_LEN)) as u64);
                growth
            }).sum();
            #[cfg(target_os = "linux")]
            eprintln!("NATIVE_ALL_MEMBER_IO corpus={corpus} kernel_write_bytes={append_writes} file_growth={file_growth} logical_bytes={}", SAMPLES * BYTES);
            for (operation, mut samples) in [("append", append_samples), ("retry", retry_samples)] {
                samples.sort_unstable();
                let percentile = |p: usize| samples[(SAMPLES * p).div_ceil(100) - 1];
                eprintln!("NATIVE_ALL_MEMBER_CORPUS corpus={corpus} operation={operation} samples={SAMPLES} p50_ns={} p95_ns={} p99_ns={} file_growth={file_growth} logical_bytes={}",
                    percentile(50), percentile(95), percentile(99), SAMPLES * BYTES);
            }

            // Keep the logical byte count fixed while amortizing each durability sync
            // over one larger native append. Each request still has its own identity.
            const LARGE_BYTES: usize = 4 * BYTES;
            const LARGE_SAMPLES: usize = SAMPLES / 4;
            let large_data: Arc<[u8]> = Arc::from([0x57; LARGE_BYTES]);
            let mut large_samples = Vec::with_capacity(LARGE_SAMPLES);
            #[cfg(target_os = "linux")]
            let before_large = kernel_write_bytes();
            for index in 0..LARGE_SAMPLES {
                let offset = (SAMPLES * BYTES + index * LARGE_BYTES) as u64;
                let tag = (SAMPLES as u128 + index as u128 + 1).to_le_bytes();
                let start = Instant::now();
                append_to_members(&AppendTarget::from(&binding), &group.api_endpoints, &options, &mut clients, &large_data,
                    offset, tag, offset + LARGE_BYTES as u64, None, None, None).unwrap();
                large_samples.push(start.elapsed().as_nanos());
            }
            #[cfg(target_os = "linux")]
            let large_writes = kernel_write_bytes() - before_large;
            let large_growth: u64 = files.iter().map(|(file, initial)| {
                let previous = initial + (SAMPLES * (BYTES + crate::log_chunk::PUBLISHED_LOG_HEADER_LEN)) as u64;
                let growth = file.metadata().unwrap().len() - previous;
                assert_eq!(growth, (LARGE_SAMPLES * (LARGE_BYTES + crate::log_chunk::PUBLISHED_LOG_HEADER_LEN)) as u64);
                growth
            }).sum();
            large_samples.sort_unstable();
            let large_p99 = large_samples[(LARGE_SAMPLES * 99).div_ceil(100) - 1];
            eprintln!("NATIVE_LARGE_APPEND corpus={corpus} samples={LARGE_SAMPLES} p99_ns={large_p99} file_growth={large_growth} logical_bytes={}", LARGE_SAMPLES * LARGE_BYTES);
            #[cfg(target_os = "linux")]
            eprintln!("NATIVE_LARGE_APPEND_IO corpus={corpus} kernel_write_bytes={large_writes}");

            // Sample creation after the tail workload so new entries do not alter its corpus.
            let mut creations = Vec::with_capacity(96);
            #[cfg(target_os = "linux")]
            let before_creations = kernel_write_bytes();
            for chunk in tail + 1..=tail + 32 {
                for (member, client) in clients.iter_mut().enumerate() {
                    let storage = binding.storage_incarnations[member];
                    let init = binding.initializations[member];
                    let request = LogOpRequest::initialize_publication(1, chunk, 1, 1, init)
                        .for_storage(storage, init);
                    let start = Instant::now();
                    let reply = client.as_mut().unwrap().log_call(request).unwrap();
                    creations.push(start.elapsed().as_nanos());
                    check_member(&reply, storage, init, 1).unwrap();
                    assert_eq!(reply.durable_length, 0);
                }
            }
            #[cfg(target_os = "linux")]
            eprintln!("NATIVE_MEMBER_CREATION_IO corpus={corpus} samples={} kernel_write_bytes={}", creations.len(), kernel_write_bytes() - before_creations);
            creations.sort_unstable();
            let percentile = |p: usize| creations[(creations.len() * p).div_ceil(100) - 1];
            eprintln!("NATIVE_MEMBER_CREATION corpus={corpus} samples={} p50_ns={} p95_ns={} p99_ns={}",
                creations.len(), percentile(50), percentile(95), percentile(99));
        }
    }

    #[test]
    fn native_append_reaches_every_member_before_waiting_for_any_acknowledgment() {
        let root = std::env::temp_dir().join(format!("native-shared-write-{}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        let mut nodes = Nodes {
            root,
            stops: Vec::new(),
            workers: Vec::new(),
            endpoints: Vec::new(),
        };
        let mut roots = [[0; 16]; 3];
        let initializations = [[1; 16], [2; 16], [3; 16]];
        for member in 0..3 {
            let directory = nodes.root.join(format!("node-{member}"));
            std::fs::create_dir(&directory).unwrap();
            let server = super::super::ReplicaNodeServer::bind_with_journal(
                "127.0.0.1:0",
                super::super::ReplicaNodeOptions {
                    publication_writes: true,
                    ..Default::default()
                },
                &directory.join("journal"),
            )
            .unwrap();
            let endpoint = server.local_addr().unwrap().to_string();
            nodes.stops.push(server.shutdown_handle());
            nodes
                .workers
                .push(std::thread::spawn(move || server.serve()));
            let mut client =
                RemoteReplicaClient::connect(&endpoint, &ReplicaClientOptions::default()).unwrap();
            roots[member] = client
                .log_call(LogOpRequest::storage_probe())
                .unwrap()
                .storage_incarnation()
                .unwrap();
            client
                .log_call(
                    LogOpRequest::initialize_publication(3, 11, 1, 7, initializations[member])
                        .for_storage(roots[member], initializations[member]),
                )
                .unwrap();
            nodes.endpoints.push(endpoint);
        }
        let gate = Arc::new((std::sync::Mutex::new(0usize), std::sync::Condvar::new()));
        let proxies: Vec<_> = nodes
            .endpoints
            .iter()
            .map(|endpoint| {
                super::super::chunk_log_tests::FaultProxy::with_operation_gate(
                    endpoint.clone(),
                    0,
                    false,
                    Some(Arc::clone(&gate)),
                    super::super::log_op::OP_APPEND,
                )
            })
            .collect();
        let endpoints: Vec<_> = proxies.iter().map(|p| p.addr.clone()).collect();
        let group = ChunkGroupConfig {
            api_endpoints: endpoints.clone(),
            ..Default::default()
        };
        let binding = PhysicalMemberBinding {
            volume_id: 3,
            chunk_id: 11,
            generation: 1,
            writer_epoch: 7,
            storage_incarnations: roots,
            initializations,
            member_ids: ["a".into(), "b".into(), "c".into()],
        };
        let mut writer = NativeTailWriter {
            binding,
            group,
            options: ReplicaClientOptions {
                read_timeout: Duration::from_secs(5),
                ..Default::default()
            },
            clients: std::array::from_fn(|_| None),
            capacity: 8192,
            chunk_bytes: 64 << 20,
            deadline: Instant::now() + Duration::from_secs(10),
            length: 0,
            object_offset: 0,
            incarnation: [4; 16],
            pending: None,
            seal_state: TailSealState::Open,
            bucket: "bucket".into(),
            key: "key".into(),
            lease: WriterLease {
                holder: "writer".into(),
                epoch: 7,
                expires_at_ms: 10_000,
            },
            origin: std::sync::Arc::new(()),
        };
        let body = vec![77; 4096];
        let identity = AppendIdentity {
            object_incarnation: [4; 16],
            attempt_id: [9; 16],
            request_offset: 0,
            request_length: 4096,
        };
        assert_eq!(writer.append(&body, identity).unwrap(), 4096);
        assert_eq!(*gate.0.lock().unwrap(), 3);
        assert!(writer.pending_identity().is_none());
        for (member, endpoint) in nodes.endpoints.iter().enumerate() {
            let mut client =
                RemoteReplicaClient::connect(endpoint, &ReplicaClientOptions::default()).unwrap();
            let reply = client
                .log_call(
                    LogOpRequest::read_initialized_publication(
                        3,
                        11,
                        1,
                        0,
                        4096,
                        initializations[member],
                    )
                    .for_storage(roots[member], initializations[member]),
                )
                .unwrap();
            assert_eq!(reply.data, body);
            assert_eq!(reply.durable_length, 4096);
        }
        assert!(proxies
            .iter()
            .all(|p| p.operations.lock().unwrap().as_slice() == [super::super::log_op::OP_APPEND]));
    }
}

#[cfg(all(test, feature = "metadata-consensus"))]
#[path = "native_writer_lease_tests.rs"]
mod lease_tests;
