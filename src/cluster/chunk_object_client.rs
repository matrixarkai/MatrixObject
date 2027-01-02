// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
// Included into `object_client.rs`, so it reaches the group connections and the page lease that
// the page-granular writer already uses. It moves a chunk object's pages over the network; where
// each page goes, what a read fetches and how it is verified is `crate::chunk_object`, which is
// pure and tested without a cluster.

// Bound route and fence lifetimes to one window of this read. Route replies are
// checked in request order by the metadata client before we expand repeated groups.
const READ_ROUTE_WINDOW: usize = 32;

fn resolve_read_window<'a, T: Clone>(
    groups: impl Iterator<Item = &'a String>,
    mut resolve: impl FnMut(&[String]) -> Result<Vec<T>, ObjectError>,
) -> Result<Vec<T>, ObjectError> {
    let mut ids = Vec::new();
    let mut slots = Vec::new();
    for group in groups {
        let slot = ids.iter().position(|id| id == group).unwrap_or_else(|| {
            ids.push(group.clone());
            ids.len() - 1
        });
        slots.push(slot);
    }
    let routes = resolve(&ids)?;
    if routes.len() != ids.len() {
        return Err(ObjectError::Corruption("group route missing".into()));
    }
    if ids.len() == slots.len() {
        return Ok(routes);
    }
    Ok(slots.into_iter().map(|slot| routes[slot].clone()).collect())
}

/// Why a chunk object write did not complete.
#[derive(Debug)]
pub enum ChunkWriteFailure {
    /// Nothing was published. Pages already written are orphans for the reclaim sweep.
    BeforePublication(ObjectError),
    /// The answer to the publication was lost and the catalog does not show the new manifest: it
    /// may or may not have applied. Never replayed blindly: the caller decides from the catalog.
    PublicationUnconfirmed {
        error: ObjectError,
        outcome: Box<crate::chunk_catalog::ChunkOutcome>,
    },
}

impl ChunkWriteFailure {
    pub fn into_error(self) -> ObjectError {
        match self {
            Self::BeforePublication(error) | Self::PublicationUnconfirmed { error, .. } => error,
        }
    }
}

/// Metadata returned by one successful chunk append publication.
///
/// This retains no payload and cannot be constructed from a later catalog lookup.
/// It grants no retention, namespace ownership or permission to reclaim pages.
/// Callers retain their original source leases and freshly verify ranges before use.
#[derive(Debug)]
pub struct ChunkAppendReceipt {
    manifest: crate::chunk_manifest::ChunkManifest,
    start_offset: u64,
    bytes_written: u64,
}

impl ChunkAppendReceipt {
    pub(crate) fn into_range(self) -> Option<OriginalAppendRange> {
        OriginalAppendRange::capture(self.manifest, self.start_offset, self.bytes_written)
    }
    pub fn manifest(&self) -> &crate::chunk_manifest::ChunkManifest { &self.manifest }
    pub fn start_offset(&self) -> u64 { self.start_offset }
    pub fn end_offset(&self) -> u64 { self.manifest.length }
    pub fn bytes_written(&self) -> u64 { self.bytes_written }

    fn check_range(&self, bucket: &str, key: &str, offset: u64, length: u64) -> Result<(), ObjectError> {
        self.manifest.validate()?;
        let end = offset.checked_add(length).ok_or_else(||
            ObjectError::InvalidArgument("append verification range overflow".into()))?;
        if bucket != self.manifest.bucket || key != self.manifest.key
            || self.start_offset.checked_add(self.bytes_written) != Some(self.manifest.length)
            || length == 0 || offset < self.start_offset || end > self.manifest.length {
            return Err(ObjectError::InvalidArgument("range does not belong to this append publication".into()));
        }
        Ok(())
    }
}

include!("chunk_append_range.rs");

impl RemoteGroupClient {
    fn digest_pages(
        &mut self,
        pages: &[(crate::PageId, u64, u64)],
    ) -> Result<Vec<crate::chunk_integrity::PageRangeDigest>, ObjectError> {
        let observed = match self {
            Self::Raft(client) if pages.iter().all(|(_, _, length)| *length <= 1024 * 1024) => {
                client.digest_chunks_pipelined(pages)?
                    .into_iter()
                    .map(|(_, length, sha256)| crate::chunk_integrity::PageRangeDigest { length, sha256 })
                    .collect::<Vec<_>>()
            }
            // Other routes retain their normal confirmed byte-read semantics.
            _ => self.read_pages(pages)?.into_iter().map(|read| {
                crate::chunk_integrity::PageRangeDigest {
                    length: read.data.len() as u64,
                    sha256: crate::chunk_integrity::sha256(&read.data),
                }
            }).collect(),
        };
        if observed.len() != pages.len() {
            return Err(ObjectError::Corruption("a digest read returned a different number of pages".into()));
        }
        Ok(observed)
    }

    /// Read whole or partial pages with no digest expected: the caller verifies what comes back.
    pub(super) fn read_pages(
        &mut self,
        pages: &[(crate::PageId, u64, u64)],
    ) -> Result<Vec<crate::ReplicaReadResult>, ObjectError> {
        let reads = match self {
            Self::Raft(client) => client.read_chunks_pipelined(pages)?,
            Self::Star(set) => set.read_chunks(pages)?,
        };
        if reads.len() != pages.len() {
            return Err(ObjectError::Corruption("a page read returned a different number of pages".into()));
        }
        Ok(reads)
    }
}

/// Write `writes` (each one whole page) to one group and check what the group says it stored.
fn write_group_pages(
    configured: &ChunkGroupRoute,
    client: Option<RemoteGroupClient>,
    writes: &[(crate::PageId, &[u8])],
    options: &ObjectWriteOptions,
) -> Result<RemoteGroupClient, ObjectError> {
    let mut client = match client {
        Some(client) => client,
        None => connect_group(configured, &options.replica)?,
    };
    let limit = client.write_batch_limit();
    for batch in writes.chunks(limit) {
        let requests: Vec<(crate::PageId, u64, &[u8], u64)> =
            batch.iter().map(|(page, bytes)| (page.clone(), 0u64, *bytes, 0u64)).collect();
        match client.write_chunks_with_receipt(&requests)? {
            GroupWriteReceipt::Applied => {}
            GroupWriteReceipt::Digests(digests) => {
                if digests.len() != batch.len() {
                    return Err(ObjectError::Corruption("written page verification count changed".into()));
                }
                for ((_, bytes), (sequence, length, sha256)) in batch.iter().zip(digests) {
                    if sequence != 1
                        || length != bytes.len() as u64
                        || sha256[..] != crate::chunk_integrity::sha256(bytes)[..]
                    {
                        return Err(ObjectError::Corruption("written page verification failed".into()));
                    }
                }
            }
        }
    }
    Ok(client)
}

/// Store whole pages on one group as stripe units across its three members.
fn write_striped_pages(
    route: &ChunkGroupRoute,
    unit_bytes: usize,
    writes: &[(crate::PageId, &[u8])],
    options: &ReplicaClientOptions,
) -> Result<(), ObjectError> {
    let (endpoints, _) = route.standalone_star_route()?.ok_or_else(|| {
        ObjectError::InvalidArgument("an erasure-coded write needs a group of three fixed members".into())
    })?;
    let mut set = crate::cluster::StripedReplicaSet::connect(&endpoints, 1, unit_bytes, options)?;
    for (page, bytes) in writes {
        let stored = set.write(page, 0, bytes, 0)?;
        if stored != bytes.len() as u64 {
            return Err(ObjectError::Corruption("a striped page was stored at another length".into()));
        }
    }
    Ok(())
}

/// Write `writes` to one group as copies, or as stripes when the options ask for erasure coding.
/// A striped write keeps no connection to hand back.
fn write_group(
    configured: &ChunkGroupRoute,
    client: Option<RemoteGroupClient>,
    writes: &[(crate::PageId, &[u8])],
    options: &ObjectWriteOptions,
) -> Result<Option<RemoteGroupClient>, ObjectError> {
    match options.erasure_unit_bytes {
        None => write_group_pages(configured, client, writes, options).map(Some),
        Some(unit) => write_striped_pages(configured, unit, writes, &options.replica).map(|()| None),
    }
}

impl RemoteMetaClient {
    fn next_read_route(
        &mut self,
        manifest: &crate::chunk_manifest::ChunkManifest,
        remaining: &[crate::chunk_object::ExtentRead],
        routes: &mut std::vec::IntoIter<super::ChunkGroupRoute>,
    ) -> Result<super::ChunkGroupRoute, ObjectError> {
        if let Some(route) = routes.next() {
            return Ok(route);
        }
        if let [read] = remaining {
            return self.read_chunk_route(&manifest.extents[read.extent].group);
        }
        let groups = remaining.iter().take(READ_ROUTE_WINDOW)
            .map(|part| &manifest.extents[part.extent].group);
        *routes = resolve_read_window(groups, |ids| self.read_chunk_routes(ids))?.into_iter();
        routes.next().ok_or_else(|| ObjectError::Corruption("group route missing".into()))
    }

    /// Write `data` as stripes of fresh pages, digest pages included, and return the extents that name
    /// them, the first starting at `base_offset` of the object. Nothing is published.
    fn write_chunk_stripes(
        &mut self,
        bucket: &str,
        key: &str,
        data: &[u8],
        options: &ObjectWriteOptions,
        stripe_bytes: u64,
        base_offset: u64,
    ) -> Result<Vec<crate::chunk_manifest::ChunkExtent>, ObjectError> {
        let page_bytes = options.page_bytes as u64;
        let stripes = crate::chunk_object::plan_stripes(data.len() as u64, page_bytes, stripe_bytes)?;
        self.write_planned_chunk_stripes(bucket, key, data, options, &stripes, base_offset)
    }

    fn write_planned_chunk_stripes(
        &mut self,
        bucket: &str,
        key: &str,
        data: &[u8],
        options: &ObjectWriteOptions,
        stripes: &[crate::chunk_object::Stripe],
        base_offset: u64,
    ) -> Result<Vec<crate::chunk_manifest::ChunkExtent>, ObjectError> {
        let page_bytes = options.page_bytes as u64;
        let erasure = match options.erasure_unit_bytes {
            None => 0,
            Some(unit) => {
                if page_bytes % (2 * unit as u64) != 0 {
                    return Err(ObjectError::InvalidArgument(
                        "an erasure-coded page holds a whole number of stripe groups".into(),
                    ));
                }
                crate::chunk_manifest::erasure_flags(unit as u64)
                    .ok_or_else(|| ObjectError::InvalidArgument("invalid erasure stripe unit".into()))?
            }
        };
        let mut extents = Vec::with_capacity(stripes.len());
        if !stripes.is_empty() {
            let count = options.target_groups.min(stripes.len() as u32).max(1) as usize;
            let mut group_bytes = vec![0u64; count];
            for (index, stripe) in stripes.iter().enumerate() {
                group_bytes[index % count] += stripe.length;
            }
            let plan = self
                .plan_object_placement(bucket, key, group_bytes.iter().copied().max().unwrap_or(0), count as u64)
                ?;
            if plan.node_ids.len() != count
                || plan.node_ids.iter().collect::<std::collections::BTreeSet<_>>().len() != count
            {
                return Err(ObjectError::Corruption("placement returned invalid data groups".into()));
            }
            let routes = self.read_chunk_routes(&plan.node_ids)?;
            if routes.len() != count {
                return Err(ObjectError::Corruption("selected group route missing".into()));
            }
            // Digests first, so no page is allocated for an extent that cannot be stored.
            let digests: Vec<crate::chunk_integrity::ExtentDigests> = stripes
                .iter()
                .map(|stripe| {
                    crate::chunk_integrity::digest_extent(&data[stripe.range()], options.page_bytes)
                        .map_err(|error| error.into_object_error())
                })
                .collect::<Result<_, _>>()?;
            let mut per_group: Vec<Vec<(crate::PageId, &[u8])>> = (0..count).map(|_| Vec::new()).collect();
            for (index, stripe) in stripes.iter().enumerate() {
                let stored = crate::chunk_integrity::stored_pages(stripe.length, page_bytes) as u32;
                let (allocation, first) = self
                    .take_object_page_range(stored, options.page_allocation_lease_pages)
                    ?;
                let first_page = allocation.page(first)?;
                let group = index % count;
                let placement = crate::chunk_object::Placement {
                    group: plan.node_ids[group].clone(),
                    volume_id: first_page.chunk_id.volume_id(),
                    chunk_id: first_page.chunk_id.id(),
                    first_page: u64::from(first),
                };
                for (offset, bytes) in
                    crate::chunk_object::pages_of(&data[stripe.range()], options.page_bytes, &digests[index])
                {
                    let page = allocation.page(first + offset as u32)?;
                    per_group[group].push((page, bytes));
                }
                let placed = crate::chunk_object::Stripe { object_offset: base_offset + stripe.object_offset, length: stripe.length };
                let mut extent = crate::chunk_object::extent_for(&placement, &placed, &digests[index], page_bytes);
                extent.flags |= erasure;
                extents.push(extent);
            }
            let mut jobs: Vec<_> = (0..count)
                .map(|group| {
                    let name = plan.node_ids[group].clone();
                    let client = match options.erasure_unit_bytes {
                        Some(_) => None,
                        None => self.take_group_connection(&name, &routes[group], &options.replica),
                    };
                    (name, routes[group].clone(), client, std::mem::take(&mut per_group[group]))
                })
                .collect();
            let width = options.max_parallel_groups.max(1);
            while !jobs.is_empty() {
                let batch: Vec<_> = jobs.drain(..jobs.len().min(width)).collect();
                let completed: Vec<(String, ChunkGroupRoute, Option<RemoteGroupClient>)> = if batch.len() == 1 {
                    let (name, route, client, writes) = batch.into_iter().next().unwrap();
                    let client = write_group(&route, client, &writes, options)?;
                    vec![(name, route, client)]
                } else {
                    std::thread::scope(|scope| {
                        let handles: Vec<_> = batch
                            .into_iter()
                            .map(|(name, route, client, writes)| {
                                scope.spawn(move || {
                                    write_group(&route, client, &writes, options).map(|client| (name, route, client))
                                })
                            })
                            .collect();
                        let mut done = Vec::new();
                        let mut first_error = None;
                        for handle in handles {
                            match handle.join().unwrap_or_else(|_| {
                                Err(ObjectError::Corruption("object group writer panicked".into()))
                            }) {
                                Ok(connection) => done.push(connection),
                                Err(error) => {
                                    first_error.get_or_insert(error);
                                }
                            }
                        }
                        first_error.map_or(Ok(done), Err)
                    })
                    ?
                };
                for (name, route, client) in completed {
                    if let Some(client) = client {
                        self.cache_group_connection(name, route, client);
                    }
                }
            }
        }
        Ok(extents)
    }

    /// Replace a fixed-length range of a paged object using fresh stripe allocations. The
    /// generation check publishes the new stripe map atomically, and unaffected extents are reused.
    pub fn overwrite_chunk_object_range(
        &mut self,
        expected: &crate::chunk_manifest::ChunkManifest,
        offset: u64,
        data: &[u8],
        options: &ObjectWriteOptions,
    ) -> Result<crate::chunk_manifest::ChunkManifest, ChunkWriteFailure> {
        let before = ChunkWriteFailure::BeforePublication;
        self.check_operation_deadline().map_err(before)?;
        expected.validate().map_err(before)?;
        let invalid = |message: &str| before(ObjectError::InvalidArgument(message.into()));
        if expected.deleted || expected.kind != crate::chunk_manifest::CHUNK_KIND_PAGED
            || expected.page_bytes != options.page_bytes as u64
            || expected.length > options.max_object_bytes as u64
        {
            return Err(invalid("overwrite requires a live paged object and its original page size"));
        }
        let end = offset.checked_add(data.len() as u64)
            .filter(|&end| end > offset && end <= expected.length)
            .ok_or_else(|| invalid("overwrite range must be nonempty and inside the object"))?;
        let generation = expected.generation.checked_add(1)
            .ok_or_else(|| invalid("object generation exhausted"))?;
        let first = expected.extents.partition_point(|extent| extent.object_offset <= offset) - 1;
        let after_last = expected.extents.partition_point(|extent| extent.object_offset < end);
        let affected = &expected.extents[first..after_last];
        // An overwrite rewrites the extents it touches whole and keeps their coding: the stripe unit
        // of an erasure-coded extent, or copies. A range that spans both kinds is refused, and so is
        // an `erasure_unit_bytes` that names a different coding than the extents have.
        let unit = affected[0].erasure_unit_bytes();
        if affected.iter().any(|extent| extent.erasure_unit_bytes() != unit) {
            return Err(invalid("an overwrite range may not span extents with different coding"));
        }
        if affected.iter().any(|extent| extent.is_erasure_coded() && extent.erasure_unit_bytes().is_none()) {
            return Err(before(ObjectError::Corruption("an erasure-coded extent has no valid stripe unit".into())));
        }
        if options.erasure_unit_bytes.is_some() && options.erasure_unit_bytes != unit.map(|unit| unit as usize) {
            return Err(invalid("an overwrite writes the coding of the extents it replaces"));
        }
        let kept = ObjectWriteOptions { erasure_unit_bytes: unit.map(|unit| unit as usize), ..options.clone() };
        let options = &kept;
        let base = affected[0].object_offset;
        let last = &affected[affected.len() - 1];
        let limit = last.object_offset + last.length;
        let stripes: Vec<_> = affected.iter().map(|extent| crate::chunk_object::Stripe {
            object_offset: extent.object_offset - base,
            length: extent.length,
        }).collect();
        let merged;
        let payload = if offset == base && end == limit {
            data
        } else {
            let mut covering = Vec::with_capacity((limit - base) as usize);
            if base < offset {
                covering.extend(self.read_chunk_object_range(expected, base, offset - base, options).map_err(before)?);
            }
            covering.extend_from_slice(data);
            if end < limit {
                covering.extend(self.read_chunk_object_range(expected, end, limit - end, options).map_err(before)?);
            }
            merged = covering;
            merged.as_slice()
        };
        let replacement = self.write_planned_chunk_stripes(
            &expected.bucket, &expected.key, payload, options, &stripes, base,
        ).map_err(before)?;
        self.check_operation_deadline().map_err(before)?;
        let mut manifest = expected.clone();
        manifest.generation = generation;
        manifest.modified_ms = unix_ms();
        manifest.extents.splice(first..after_last, replacement);
        let outcome = crate::chunk_catalog::ChunkOutcome::decide(Some(expected.clone()), manifest).map_err(before)?;
        self.publish_chunk_outcome(&expected.bucket, &expected.key, outcome)
    }
}

impl RemoteMetaClient {
    /// Write `data` as a chunk object and publish it, one generation after `expected`.
    ///
    /// The order is the crash-safety rule: every data page, then the digest page of each multi-page
    /// extent, then the publication. The publication is the commit. A writer that dies before it
    /// leaves pages no manifest names and the object keeps its previous generation.
    pub fn write_chunk_object(
        &mut self,
        bucket: &str,
        key: &str,
        expected: Option<&crate::chunk_manifest::ChunkManifest>,
        data: &[u8],
        options: &ObjectWriteOptions,
        stripe_bytes: u64,
    ) -> Result<crate::chunk_manifest::ChunkManifest, ChunkWriteFailure> {
        self.write_chunk_object_with(bucket, key, expected, data, options, stripe_bytes, &crate::chunk_manifest::ChunkAttributes::default())
    }

    /// [`Self::write_chunk_object`] with the content type, metadata, tags and retention the object carries from
    /// this generation on. A write names them all: an overwrite does not inherit the attributes of what it replaces.
    #[allow(clippy::too_many_arguments)]
    pub fn write_chunk_object_with(
        &mut self,
        bucket: &str,
        key: &str,
        expected: Option<&crate::chunk_manifest::ChunkManifest>,
        data: &[u8],
        options: &ObjectWriteOptions,
        stripe_bytes: u64,
        attributes: &crate::chunk_manifest::ChunkAttributes,
    ) -> Result<crate::chunk_manifest::ChunkManifest, ChunkWriteFailure> {
        let before = ChunkWriteFailure::BeforePublication;
        self.check_operation_deadline().map_err(before)?;
        crate::validate_bucket(bucket).map_err(before)?;
        crate::validate_key(key).map_err(before)?;
        if data.len() > options.max_object_bytes || options.page_bytes == 0 {
            return Err(before(ObjectError::InvalidArgument("invalid object write size or options".into())));
        }
        let generation = match expected {
            Some(previous) => {
                previous.validate().map_err(before)?;
                if previous.bucket != bucket || previous.key != key {
                    return Err(before(ObjectError::InvalidArgument("expected manifest names another object".into())));
                }
                previous
                    .generation
                    .checked_add(1)
                    .ok_or_else(|| before(ObjectError::InvalidArgument("object generation exhausted".into())))?
            }
            None => 1,
        };
        let page_bytes = options.page_bytes as u64;
        let extents = self.write_chunk_stripes(bucket, key, data, options, stripe_bytes, 0).map_err(before)?;
        self.check_operation_deadline().map_err(before)?;
        let mut manifest = crate::chunk_object::build_manifest(bucket, key, generation, page_bytes, extents).map_err(before)?;
        attributes.put_on(&mut manifest);
        if manifest.modified_ms == 0 {
            manifest.modified_ms = unix_ms();
        }
        manifest.validate().map_err(before)?;
        let outcome = crate::chunk_catalog::ChunkOutcome::decide(expected.cloned(), manifest).map_err(before)?;
        self.publish_chunk_outcome(bucket, key, outcome)
    }

    /// Append `data` to the live paged object `expected` and publish it one generation later.
    ///
    /// The appended bytes are new extents after the last one, written like a whole object's (every
    /// data page, then the digest page of a multi-page extent) and published with the generation
    /// check, so an append that read a stale manifest is refused and nothing is changed. A writer that
    /// dies before the publication leaves pages no manifest names. An append that would take the
    /// object past the extents a manifest may name is refused whole; the object is then rewritten.
    pub fn append_chunk_object(
        &mut self,
        expected: &crate::chunk_manifest::ChunkManifest,
        data: &[u8],
        options: &ObjectWriteOptions,
        stripe_bytes: u64,
    ) -> Result<crate::chunk_manifest::ChunkManifest, ChunkWriteFailure> {
        let before = ChunkWriteFailure::BeforePublication;
        self.check_operation_deadline().map_err(before)?;
        expected.validate().map_err(before)?;
        if expected.deleted || expected.kind != crate::chunk_manifest::CHUNK_KIND_PAGED {
            return Err(before(ObjectError::InvalidArgument("only a live paged chunk object is appended to".into())));
        }
        // An append keeps the coding of the object: the stripe unit its extents share, or copies. An
        // object whose extents differ in coding, or an `erasure_unit_bytes` that names another coding,
        // is refused.
        let unit = expected.extents.first().and_then(|extent| extent.erasure_unit_bytes());
        if expected.extents.iter().any(|extent| extent.erasure_unit_bytes() != unit) {
            return Err(before(ObjectError::InvalidArgument("an object whose extents differ in coding is not appended to".into())));
        }
        if expected.has_erasure_coded_extent() != unit.is_some() {
            return Err(before(ObjectError::Corruption("an erasure-coded extent has no valid stripe unit".into())));
        }
        if options.erasure_unit_bytes.is_some() && options.erasure_unit_bytes != unit.map(|unit| unit as usize) {
            return Err(before(ObjectError::InvalidArgument("an append writes the coding of the object it extends".into())));
        }
        let kept = ObjectWriteOptions { erasure_unit_bytes: unit.map(|unit| unit as usize), ..options.clone() };
        let options = &kept;
        if data.is_empty() {
            return Err(before(ObjectError::InvalidArgument("an append needs at least one byte".into())));
        }
        if options.page_bytes as u64 != expected.page_bytes {
            return Err(before(ObjectError::InvalidArgument(
                "an append uses the page size the object was written with".into(),
            )));
        }
        let new_length = expected
            .length
            .checked_add(data.len() as u64)
            .filter(|length| *length <= options.max_object_bytes as u64)
            .ok_or_else(|| before(ObjectError::InvalidArgument("the appended object would be larger than the size limit".into())))?;
        let added = crate::chunk_object::plan_stripes(data.len() as u64, expected.page_bytes, stripe_bytes).map_err(before)?.len();
        if expected.extents.len() + added > crate::chunk_manifest::MAX_CHUNK_EXTENTS {
            return Err(before(ObjectError::InvalidArgument(format!(
                "append refused: the object already holds {} extents and this append adds {added}; a manifest names at most {}",
                expected.extents.len(),
                crate::chunk_manifest::MAX_CHUNK_EXTENTS
            ))));
        }
        let new_extents = self.write_chunk_stripes(&expected.bucket, &expected.key, data, options, stripe_bytes, expected.length).map_err(before)?;
        self.check_operation_deadline().map_err(before)?;
        let mut extents = expected.extents.clone();
        extents.extend(new_extents);
        let generation = expected
            .generation
            .checked_add(1)
            .ok_or_else(|| before(ObjectError::InvalidArgument("object generation exhausted".into())))?;
        let mut manifest = crate::chunk_object::build_manifest(&expected.bucket, &expected.key, generation, expected.page_bytes, extents).map_err(before)?;
        // an append keeps what the object carries
        crate::chunk_manifest::ChunkAttributes::of(expected).put_on(&mut manifest);
        manifest.modified_ms = unix_ms();
        debug_assert_eq!(manifest.length, new_length);
        let outcome = crate::chunk_catalog::ChunkOutcome::decide(Some(expected.clone()), manifest).map_err(before)?;
        self.publish_chunk_outcome(&expected.bucket, &expected.key, outcome)
    }

    /// Append through the normal publication path and retain that exact result.
    /// A refused or unconfirmed publication produces no receipt.
    pub fn append_chunk_object_with_receipt(
        &mut self,
        expected: &crate::chunk_manifest::ChunkManifest,
        data: &[u8],
        options: &ObjectWriteOptions,
        stripe_bytes: u64,
    ) -> Result<ChunkAppendReceipt, ChunkWriteFailure> {
        let manifest = self.append_chunk_object(expected, data, options, stripe_bytes)?;
        Ok(ChunkAppendReceipt { manifest, start_offset: expected.length, bytes_written: data.len() as u64 })
    }

    /// Publish `expected` again one generation later with exactly its extents: the fence an append
    /// resolve uses. No publication that built on an older generation can succeed afterwards.
    pub fn republish_chunk_manifest(
        &mut self,
        expected: &crate::chunk_manifest::ChunkManifest,
    ) -> Result<crate::chunk_manifest::ChunkManifest, ChunkWriteFailure> {
        let before = ChunkWriteFailure::BeforePublication;
        expected.validate().map_err(before)?;
        let mut again = expected.clone();
        again.generation = expected
            .generation
            .checked_add(1)
            .ok_or_else(|| before(ObjectError::InvalidArgument("object generation exhausted".into())))?;
        let outcome = crate::chunk_catalog::ChunkOutcome::decide(Some(expected.clone()), again).map_err(before)?;
        self.publish_chunk_outcome(&expected.bucket, &expected.key, outcome)
    }

    /// Publish `expected` again one generation later with `attributes` in place of the ones it carries and exactly its
    /// extents: tags, retention and a legal hold change without a byte of data moving.
    pub fn update_chunk_attributes(
        &mut self,
        expected: &crate::chunk_manifest::ChunkManifest,
        attributes: &crate::chunk_manifest::ChunkAttributes,
    ) -> Result<crate::chunk_manifest::ChunkManifest, ChunkWriteFailure> {
        let before = ChunkWriteFailure::BeforePublication;
        expected.validate().map_err(before)?;
        if expected.deleted {
            return Err(before(ObjectError::NotFound("a deleted object carries no attributes".into())));
        }
        let mut again = expected.clone();
        attributes.put_on(&mut again);
        again.validate().map_err(before)?;
        again.generation = expected
            .generation
            .checked_add(1)
            .ok_or_else(|| before(ObjectError::InvalidArgument("object generation exhausted".into())))?;
        let outcome = crate::chunk_catalog::ChunkOutcome::decide(Some(expected.clone()), again).map_err(before)?;
        self.publish_chunk_outcome(&expected.bucket, &expected.key, outcome)
    }

    /// Publish the manifest `source` under another key of its bucket: the same extents, attributes and length, a new
    /// name, one generation after `expected` (or the first when the key has none). No data moves: two manifests name
    /// the same pages, and the reclaim sweep frees a page only when no manifest names it. A tombstone can be
    /// aliased, which is how a delete marker is kept.
    pub fn alias_chunk_manifest(
        &mut self,
        source: &crate::chunk_manifest::ChunkManifest,
        to_key: &str,
        expected: Option<&crate::chunk_manifest::ChunkManifest>,
    ) -> Result<crate::chunk_manifest::ChunkManifest, ChunkWriteFailure> {
        let before = ChunkWriteFailure::BeforePublication;
        source.validate().map_err(before)?;
        crate::validate_key(to_key).map_err(before)?;
        let generation = match expected {
            Some(previous) => previous
                .generation
                .checked_add(1)
                .ok_or_else(|| before(ObjectError::InvalidArgument("object generation exhausted".into())))?,
            None => 1,
        };
        let mut alias = source.clone();
        alias.key = to_key.to_string();
        alias.generation = generation;
        alias.validate().map_err(before)?;
        let outcome = crate::chunk_catalog::ChunkOutcome::decide(expected.cloned(), alias).map_err(before)?;
        self.publish_chunk_outcome(&source.bucket, to_key, outcome)
    }

    /// Publish a decided outcome. A refusal the leader decided (the generation moved, the catalog is
    /// full) means nothing was published; any other failure is confirmed against the catalog before
    /// it is called anything, and never replayed.
    fn publish_chunk_outcome(
        &mut self,
        bucket: &str,
        key: &str,
        outcome: crate::chunk_catalog::ChunkOutcome,
    ) -> Result<crate::chunk_manifest::ChunkManifest, ChunkWriteFailure> {
        match self.publish_chunk_manifest_retaining(outcome) {
            Ok(manifest) => Ok(manifest),
            Err((error @ (ObjectError::PreconditionFailed(_) | ObjectError::InvalidArgument(_)), _)) => {
                Err(ChunkWriteFailure::BeforePublication(error))
            }
            Err((error, outcome)) => {
                if let Ok(current) = self.read_chunk_manifest(bucket, key) {
                    if outcome.after().ok() == Some(&current) {
                        return Ok(current);
                    }
                }
                Err(ChunkWriteFailure::PublicationUnconfirmed { error, outcome })
            }
        }
    }

    /// Delete a chunk object: publish a tombstone one generation after the manifest read. Its pages
    /// are not freed here; the reclaim sweep frees pages no manifest names.
    pub fn delete_chunk_object(&mut self, bucket: &str, key: &str) -> Result<crate::chunk_manifest::ChunkManifest, ChunkWriteFailure> {
        let before = ChunkWriteFailure::BeforePublication;
        let current = self.read_chunk_manifest(bucket, key).map_err(before)?;
        self.delete_chunk_manifest(&current)
    }

    /// Delete the object `current` describes: the tombstone is published on top of exactly that manifest, so a caller
    /// that decided from it (a retention check, say) deletes what it checked or nothing.
    pub fn delete_chunk_manifest(&mut self, current: &crate::chunk_manifest::ChunkManifest) -> Result<crate::chunk_manifest::ChunkManifest, ChunkWriteFailure> {
        let before = ChunkWriteFailure::BeforePublication;
        let (bucket, key) = (current.bucket.as_str(), current.key.as_str());
        if current.deleted {
            return Err(before(ObjectError::NotFound(format!("{bucket}/{key} is already deleted"))));
        }
        let tombstone = crate::chunk_manifest::ChunkManifest {
            format_version: crate::chunk_manifest::CHUNK_MANIFEST_FORMAT,
            bucket: bucket.to_string(),
            key: key.to_string(),
            generation: current.generation.checked_add(1).ok_or_else(|| before(ObjectError::InvalidArgument("object generation exhausted".into())))?,
            deleted: true,
            ..Default::default()
        };
        let outcome = crate::chunk_catalog::ChunkOutcome::decide(Some(current.clone()), tombstone).map_err(before)?;
        self.publish_chunk_outcome(bucket, key, outcome)
    }

    /// Read `offset..offset + length` of the object `manifest` describes. Every page that comes back
    /// is checked against the manifest's digests; nothing is returned unverified.
    pub fn read_chunk_object_range(
        &mut self,
        manifest: &crate::chunk_manifest::ChunkManifest,
        offset: u64,
        length: u64,
        options: &ObjectWriteOptions,
    ) -> Result<Vec<u8>, ObjectError> {
        self.read_chunk_object_range_routed(manifest, offset, length, options, None)
    }

    pub(crate) fn read_chunk_object_range_routed(
        &mut self,
        manifest: &crate::chunk_manifest::ChunkManifest,
        offset: u64,
        length: u64,
        options: &ObjectWriteOptions,
        mut confirmed: Option<super::ChunkGroupRoute>,
    ) -> Result<Vec<u8>, ObjectError> {
        self.check_operation_deadline()?;
        let page_bytes = manifest.page_bytes;
        let reads = crate::chunk_object::plan_read(manifest, offset, length)?;
        let mut out = Vec::with_capacity(length as usize);
        let mut routes = Vec::new().into_iter();
        for (index, read) in reads.iter().enumerate() {
            self.check_operation_deadline()?;
            let extent = &manifest.extents[read.extent];
            let route = match confirmed.take() {
                Some(route) => route,
                None => self.next_read_route(manifest, &reads[index..], &mut routes)?,
            };
            // An erasure-coded extent is read through the striped set, never as copies.
            let client = if extent.is_erasure_coded() {
                None
            } else {
                Some(match self.take_group_connection(&extent.group, &route, &options.replica) {
                    Some(client) => client,
                    None => connect_group(&route, &options.replica)?,
                })
            };
            let data_pages = crate::chunk_integrity::data_pages(extent.length, page_bytes);
            let wanted = crate::chunk_object::pages_to_fetch(extent, read, page_bytes);
            let chunk_id = crate::ChunkId::new(extent.volume_id, extent.chunk_id)?;
            let base = extent.chunk_offset / page_bytes;
            let requests: Vec<(crate::PageId, u64, u64)> = wanted
                .iter()
                .map(|&page| {
                    let local = page - base;
                    // the last data page is as long as the extent leaves it; the digest page is
                    // thirty-two bytes per data page
                    let length = if local == data_pages {
                        data_pages * crate::chunk_integrity::DIGEST_BYTES as u64
                    } else if local + 1 == data_pages {
                        extent.length - local * page_bytes
                    } else {
                        page_bytes
                    };
                    (crate::PageId { chunk_id: chunk_id.clone(), page_index: page }, 0, length)
                })
                .collect();
            let mut fetched: Vec<Vec<u8>> = Vec::with_capacity(requests.len());
            match client {
                Some(mut client) => {
                    for batch in requests.chunks(client.read_batch_limit()) {
                        for result in client.read_pages(batch)? {
                            fetched.push(result.data);
                        }
                    }
                    self.cache_group_connection(extent.group.clone(), route, client);
                }
                None => fetched = read_striped_pages(&route, extent, &requests, &options.replica)?,
            }
            let digest_page = if read.digest_page { fetched.pop() } else { None };
            let slices: Vec<&[u8]> = fetched.iter().map(|page| page.as_slice()).collect();
            crate::chunk_object::verify_and_cut_into(
                extent, page_bytes, read, digest_page.as_deref(), &slices, &mut out,
            )?;
        }
        Ok(out)
    }

    /// Check only bytes belonging to the original successful append, using fresh reads.
    /// A later append cannot replace the retained manifest or enlarge this receipt's range.
    pub fn verify_chunk_append_range(
        &mut self,
        receipt: &ChunkAppendReceipt,
        bucket: &str,
        key: &str,
        offset: u64,
        length: u64,
        options: &ObjectWriteOptions,
    ) -> Result<(), ObjectError> {
        receipt.check_range(bucket, key, offset, length)?;
        self.verify_chunk_object_range(receipt.manifest(), offset, length, options)
    }

    /// Verify original append bytes while the current key still retains their
    /// exact published prefix. `false` requires the caller's checked fallback;
    /// it never certifies a replaced or removed source. Source leases are still
    /// required across this observation and any later use.
    pub fn verify_current_chunk_append_range(
        &mut self,
        receipt: &ChunkAppendReceipt,
        bucket: &str,
        key: &str,
        offset: u64,
        length: u64,
        options: &ObjectWriteOptions,
    ) -> Result<bool, ObjectError> {
        self.check_operation_deadline()?;
        receipt.check_range(bucket, key, offset, length)?;
        if !self.current_append_prefix(receipt)? {
            return Ok(false);
        }
        self.verify_chunk_object_range(receipt.manifest(), offset, length, options)?;
        self.current_append_prefix(receipt)
    }

    fn current_append_prefix(&mut self, receipt: &ChunkAppendReceipt) -> Result<bool, ObjectError> {
        let original = receipt.manifest();
        let current = match self.read_chunk_manifest(&original.bucket, &original.key) {
            Ok(current) => current,
            Err(ObjectError::NotFound(_)) => return Ok(false),
            Err(error) => return Err(error),
        };
        current.validate()?;
        Ok(!current.deleted && current.bucket == original.bucket && current.key == original.key
            && current.format_version == original.format_version && current.kind == original.kind
            && current.page_bytes == original.page_bytes && current.generation >= original.generation
            && current.length >= original.length && current.extents.starts_with(&original.extents))
    }

    /// Check current page integrity without returning the requested object's payload.
    /// This checks a supplied manifest, not its current catalog membership, and grants no
    /// retention, durability-completion or publication authority. Callers keep their own leases.
    pub fn verify_chunk_object_range(
        &mut self,
        manifest: &crate::chunk_manifest::ChunkManifest,
        offset: u64,
        length: u64,
        options: &ObjectWriteOptions,
    ) -> Result<(), ObjectError> {
        self.check_operation_deadline()?;
        manifest.validate()?;
        let page_bytes = manifest.page_bytes;
        let reads = crate::chunk_object::plan_read(manifest, offset, length)?;
        let mut routes = Vec::new().into_iter();
        for (index, read) in reads.iter().enumerate() {
            self.check_operation_deadline()?;
            let extent = &manifest.extents[read.extent];
            let route = self.next_read_route(manifest, &reads[index..], &mut routes)?;
            let striped = extent.is_erasure_coded();
            let mut client = if striped {
                None
            } else {
                Some(match self.take_group_connection(&extent.group, &route, &options.replica) {
                    Some(client) => client,
                    None => connect_group(&route, &options.replica)?,
                })
            };
            let total = crate::chunk_integrity::data_pages(extent.length, page_bytes);
            let chunk = crate::ChunkId::new(extent.volume_id, extent.chunk_id)?;
            let base = extent.chunk_offset / page_bytes;
            let page_id = |local| crate::PageId { chunk_id: chunk.clone(), page_index: base + local };
            let digest_request = (page_id(total), 0, total * crate::chunk_integrity::DIGEST_BYTES as u64);
            let digest_page = if read.digest_page {
                Some(match client.as_mut() {
                    Some(client) => client.read_pages(&[digest_request])?
                        .pop().ok_or_else(|| ObjectError::Corruption("digest page missing".into()))?.data,
                    None => read_striped_pages(&route, extent, &[digest_request], &options.replica)?
                        .pop().ok_or_else(|| ObjectError::Corruption("digest page missing".into()))?,
                })
            } else { None };
            let mut observed = Vec::with_capacity(read.pages as usize);
            let requests: Vec<_> = (read.first_page..read.first_page + read.pages).map(|local| {
                let length = if local + 1 == total { extent.length - local * page_bytes } else { page_bytes };
                (page_id(local), 0, length)
            }).collect();
            match client.as_mut() {
                Some(client) => {
                    // Digest RPCs accept at most eight pages; byte-read fallbacks may be narrower.
                    let limit = client.read_batch_limit().min(8).max(1);
                    for batch in requests.chunks(limit) {
                        self.check_operation_deadline()?;
                        observed.extend(client.digest_pages(batch)?);
                    }
                }
                None => {
                    // Units are rebuilt on the client, so the bytes are hashed here.
                    for page in read_striped_pages(&route, extent, &requests, &options.replica)? {
                        observed.push(crate::chunk_integrity::PageRangeDigest {
                            length: page.len() as u64,
                            sha256: crate::chunk_integrity::sha256(&page),
                        });
                    }
                }
            }
            crate::chunk_integrity::verify_range_digests(
                &extent.digest, digest_page.as_deref(), extent.length, page_bytes,
                read.first_page, &observed,
            ).map_err(|error| error.into_object_error())?;
            if let Some(client) = client {
                self.cache_group_connection(extent.group.clone(), route, client);
            }
        }
        Ok(())
    }

    /// Read a whole chunk object: its manifest and its verified bytes. A deleted or never-published
    /// object is `NotFound`.
    pub fn read_chunk_object(
        &mut self,
        bucket: &str,
        key: &str,
        options: &ObjectWriteOptions,
    ) -> Result<(crate::chunk_manifest::ChunkManifest, Vec<u8>), ObjectError> {
        let manifest = self.read_chunk_manifest(bucket, key)?;
        if manifest.deleted {
            return Err(ObjectError::NotFound(format!("{bucket}/{key} is deleted")));
        }
        let bytes = self.read_chunk_object_range(&manifest, 0, manifest.length, options)?;
        Ok((manifest, bytes))
    }
}

/// Read whole pages of an erasure-coded extent from the three members of its group. Each request
/// is `(page, 0, length)` with `length` the page's logical length, which the manifest determines;
/// a member that is down is rebuilt from the other two, and two down is an error, never wrong bytes.
fn read_striped_pages(
    route: &ChunkGroupRoute,
    extent: &crate::chunk_manifest::ChunkExtent,
    requests: &[(crate::PageId, u64, u64)],
    options: &ReplicaClientOptions,
) -> Result<Vec<Vec<u8>>, ObjectError> {
    let unit = extent
        .erasure_unit_bytes()
        .ok_or_else(|| ObjectError::Corruption("an erasure-coded extent has no valid stripe unit".into()))?;
    let (endpoints, _) = route.standalone_star_route()?.ok_or_else(|| {
        ObjectError::InvalidArgument("an erasure-coded extent needs a group of three fixed members".into())
    })?;
    let mut set = crate::cluster::StripedReplicaSet::connect(&endpoints, 1, unit as usize, options)?;
    requests
        .iter()
        .map(|(page, offset, length)| set.read(page, *offset, *length, offset + length))
        .collect()
}

/// Now, in milliseconds since the epoch: the time a write stamps on the generation it publishes.
fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

#[cfg(test)]
mod read_window_tests {
    use super::*;

    #[test]
    fn repeated_groups_share_one_lookup_and_keep_extent_order() {
        let groups: Vec<_> = (0..READ_ROUTE_WINDOW).map(|i| format!("group-{}", i % 3)).collect();
        let mut calls = 0;
        let routes = resolve_read_window(groups.iter(), |ids| {
            calls += 1;
            assert_eq!(ids, ["group-0", "group-1", "group-2"]);
            Ok(ids.to_vec())
        }).unwrap();
        assert_eq!(calls, 1);
        assert_eq!(routes, groups);
        assert!(matches!(
            resolve_read_window(groups.iter(), |_| Ok(vec![1])),
            Err(ObjectError::Corruption(_))
        ));
    }
}
