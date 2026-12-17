// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

const APPEND_RANGE_MAGIC: &[u8; 4] = b"MOA1";

#[derive(Clone, PartialEq, prost::Message)]
struct AppendRangeWire {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(string, tag = "2")]
    bucket: String,
    #[prost(string, tag = "3")]
    key: String,
    #[prost(uint64, tag = "4")]
    generation: u64,
    #[prost(uint32, tag = "5")]
    kind: u32,
    #[prost(uint64, tag = "6")]
    page_bytes: u64,
    #[prost(uint64, tag = "7")]
    start: u64,
    #[prost(uint64, tag = "8")]
    end: u64,
    #[prost(message, repeated, tag = "9")]
    extents: Vec<crate::chunk_manifest::ChunkExtent>,
    #[prost(uint32, tag = "10")]
    format_version: u32,
}

/// Original newly appended extents only. This is not a whole-prefix snapshot,
/// a source lease, or authority to adopt, replace, or reclaim an image.
#[derive(Debug)]
pub struct OriginalAppendRange {
    wire: AppendRangeWire,
}

impl OriginalAppendRange {
    /// Maximum number of original observations checked under one pair of manifest reads.
    pub const MAX_GROUP_SIZE: usize = 16;

    pub fn start_offset(&self) -> u64 { self.wire.start }
    pub fn end_offset(&self) -> u64 { self.wire.end }
    pub fn bytes_written(&self) -> u64 { self.wire.end - self.wire.start }
    pub fn page_bytes(&self) -> u64 { self.wire.page_bytes }
    pub fn extents(&self) -> &[crate::chunk_manifest::ChunkExtent] { &self.wire.extents }

    fn capture(mut manifest: crate::chunk_manifest::ChunkManifest, start: u64, length: u64) -> Option<Self> {
        if length == 0 || start.checked_add(length) != Some(manifest.length)
            || manifest.kind != crate::chunk_manifest::CHUNK_KIND_PAGED || manifest.deleted
        {
            return None;
        }
        let first = manifest.extents.partition_point(|extent| extent.object_offset < start);
        if manifest.extents.get(first)?.object_offset != start { return None; }
        let extents = manifest.extents.split_off(first);
        let range = Self { wire: AppendRangeWire {
            version: 1, bucket: manifest.bucket, key: manifest.key,
            generation: manifest.generation, kind: manifest.kind, page_bytes: manifest.page_bytes,
            start, end: manifest.length, extents, format_version: manifest.format_version,
        } };
        range.window().ok()?;
        if prost::Message::encoded_len(&range.wire).checked_add(APPEND_RANGE_MAGIC.len())?
            > matrixobject_client::wire::MAX_APPEND_OBSERVATION_BYTES
        {
            return None;
        }
        Some(range)
    }

    fn invalid(message: &str) -> ObjectError {
        ObjectError::InvalidArgument(message.to_owned())
    }

    fn window(&self) -> Result<crate::chunk_manifest::ChunkManifest, ObjectError> {
        let wire = &self.wire;
        if wire.version != 1 || wire.start >= wire.end
            || wire.kind != crate::chunk_manifest::CHUNK_KIND_PAGED
            || wire.extents.len() > crate::chunk_manifest::MAX_CHUNK_EXTENTS
            || wire.extents.first().map(|extent| extent.object_offset) != Some(wire.start)
        {
            return Err(Self::invalid("invalid original append range"));
        }
        let mut extents = wire.extents.clone();
        for extent in &mut extents {
            extent.object_offset = extent.object_offset.checked_sub(wire.start)
                .ok_or_else(|| Self::invalid("append extent precedes its original range"))?;
        }
        let window = crate::chunk_manifest::ChunkManifest {
            format_version: wire.format_version, bucket: wire.bucket.clone(), key: wire.key.clone(),
            generation: wire.generation, length: wire.end - wire.start, kind: wire.kind,
            page_bytes: wire.page_bytes, extents, ..Default::default()
        };
        window.validate()?;
        Ok(window)
    }

    pub(crate) fn encode(&self) -> Option<Vec<u8>> {
        use prost::Message as _;
        let size = self.wire.encoded_len().checked_add(APPEND_RANGE_MAGIC.len())?;
        if size > matrixobject_client::wire::MAX_APPEND_OBSERVATION_BYTES { return None; }
        let mut bytes = Vec::with_capacity(size);
        bytes.extend_from_slice(APPEND_RANGE_MAGIC);
        self.wire.encode(&mut bytes).ok()?;
        Some(bytes)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, ObjectError> {
        use prost::Message as _;
        if bytes.len() > matrixobject_client::wire::MAX_APPEND_OBSERVATION_BYTES
            || !bytes.starts_with(APPEND_RANGE_MAGIC)
        {
            return Err(Self::invalid("unsupported append observation envelope"));
        }
        let wire = AppendRangeWire::decode(&bytes[APPEND_RANGE_MAGIC.len()..])
            .map_err(|_| Self::invalid("invalid append observation encoding"))?;
        let range = Self { wire };
        range.window()?;
        Ok(range)
    }

    fn check_range(&self, bucket: &str, key: &str, offset: u64, length: u64) -> Result<(), ObjectError> {
        if bucket != self.wire.bucket || key != self.wire.key || length == 0
            || offset < self.wire.start
            || offset.checked_add(length).is_none_or(|end| end > self.wire.end)
        {
            return Err(Self::invalid("requested range is outside the original append"));
        }
        Ok(())
    }
}

impl OriginalAppendRange {
    fn matches_manifest(&self, current: &crate::chunk_manifest::ChunkManifest) -> bool {
        let wire = &self.wire;
        if current.deleted || current.format_version != wire.format_version
            || current.bucket != wire.bucket || current.key != wire.key
            || current.kind != wire.kind || current.page_bytes != wire.page_bytes
            || current.generation < wire.generation || current.length < wire.end
        {
            return false;
        }
        let first = current.extents.partition_point(|extent| extent.object_offset < wire.start);
        let Some(end) = first.checked_add(wire.extents.len()) else { return false; };
        current.extents.get(first..end) == Some(wire.extents.as_slice())
    }
}

impl RemoteMetaClient {
    fn append_proof_manifest(&mut self, bucket: &str, key: &str) -> Result<Option<crate::chunk_manifest::ChunkManifest>, ObjectError> {
        let current = match self.read_chunk_manifest(bucket, key) {
            Ok(current) => current,
            Err(ObjectError::NotFound(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        current.validate()?;
        Ok(Some(current))
    }

    fn current_keeps_append_range(&mut self, original: &OriginalAppendRange) -> Result<bool, ObjectError> {
        Ok(self.append_proof_manifest(&original.wire.bucket, &original.wire.key)?
            .is_some_and(|current| original.matches_manifest(&current)))
    }

    pub fn verify_original_append_range(
        &mut self, original: &OriginalAppendRange, bucket: &str, key: &str,
        offset: u64, length: u64, options: &ObjectWriteOptions,
    ) -> Result<bool, ObjectError> {
        self.check_operation_deadline()?;
        original.check_range(bucket, key, offset, length)?;
        let window = original.window()?;
        if !self.current_keeps_append_range(original)? { return Ok(false); }
        self.verify_chunk_object_range(&window, offset - original.wire.start, length, options)?;
        self.current_keeps_append_range(original)
    }

    /// Verify a bounded set of observations of one object, joining their checks
    /// between two observations of the current catalog. The caller still owns
    /// source retention; a false result grants no partial proof.
    pub fn verify_original_append_ranges(
        &mut self, bucket: &str, key: &str,
        ranges: &[(&OriginalAppendRange, u64, u64)], options: &ObjectWriteOptions,
    ) -> Result<bool, ObjectError> {
        self.check_operation_deadline()?;
        if ranges.is_empty() || ranges.len() > OriginalAppendRange::MAX_GROUP_SIZE {
            return Err(OriginalAppendRange::invalid("invalid original append range count"));
        }
        let windows = ranges.iter().map(|&(original, offset, length)| {
            original.check_range(bucket, key, offset, length)?;
            Ok((original.window()?, offset - original.wire.start, length))
        }).collect::<Result<Vec<_>, ObjectError>>()?;
        let Some(before) = self.append_proof_manifest(bucket, key)? else { return Ok(false); };
        if !ranges.iter().all(|(original, _, _)| original.matches_manifest(&before)) {
            return Ok(false);
        }
        drop(before);
        for (window, offset, length) in windows {
            self.check_operation_deadline()?;
            self.verify_chunk_object_range(&window, offset, length, options)?;
        }
        self.check_operation_deadline()?;
        let Some(after) = self.append_proof_manifest(bucket, key)? else { return Ok(false); };
        Ok(ranges.iter().all(|(original, _, _)| original.matches_manifest(&after)))
    }
}
