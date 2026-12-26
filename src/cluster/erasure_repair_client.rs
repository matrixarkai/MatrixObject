// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
// Included into `object_client.rs`, beside the reclaim client. Finds the members of an
// erasure-coded page that lost their unit (a member that restarted empty or missed the page) and
// rebuilds it from the other two, with no operator call.

/// What one repair round saw and did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ErasureRepairReport {
    /// Erasure-coded pages the catalog names now.
    pub pages_named: usize,
    /// Pages this round looked at: at most the round's budget.
    pub pages_checked: usize,
    /// Pages that had a member rebuilt, with the member's index in the group.
    pub repaired: Vec<(PageKey, usize)>,
    /// Pages that were not judged or not repaired this round, each with why. They are looked at again.
    pub skipped: Vec<(PageKey, String)>,
}

/// Where the next round starts, so a budget smaller than the catalog still visits every page.
#[derive(Debug, Default)]
pub struct ErasureRepairCursor {
    next: usize,
}

struct ErasureRepairTask {
    manifest: usize,
    group: String,
    unit: usize,
    page: crate::PageId,
    length: u64,
}

impl RemoteMetaClient {
    /// One repair round: list the erasure-coded pages the catalog names, look at the next `budget`
    /// of them, and rebuild the unit of a member that lacks its page.
    ///
    /// A published erasure-coded page is written whole and never changed, so a member whose copy is
    /// not the length it must be has lost it. Only one member of a page is rebuilt at a time: with
    /// two behind there is nothing to rebuild from, and the page is reported as skipped. Before a
    /// rebuild the object's manifest is read again, and a page of an object that was deleted or
    /// replaced meanwhile is left alone, so a rebuild does not write into a page being reclaimed.
    pub fn erasure_repair_round(
        &mut self,
        cursor: &mut ErasureRepairCursor,
        budget: usize,
        options: &ObjectWriteOptions,
    ) -> Result<ErasureRepairReport, ObjectError> {
        let manifests = self.live_manifests()?;
        let mut tasks = Vec::new();
        for (index, manifest) in manifests.iter().enumerate() {
            if manifest.deleted || manifest.kind != crate::chunk_manifest::CHUNK_KIND_PAGED || manifest.page_bytes == 0 {
                continue;
            }
            let page_bytes = manifest.page_bytes;
            for extent in &manifest.extents {
                let Some(unit) = extent.erasure_unit_bytes() else { continue };
                let chunk = crate::ChunkId::new(extent.volume_id, extent.chunk_id)?;
                let first = extent.chunk_offset / page_bytes;
                let data = crate::chunk_integrity::data_pages(extent.length, page_bytes);
                for local in 0..crate::chunk_integrity::stored_pages(extent.length, page_bytes) {
                    // the data pages, then the digest page, which holds one digest per data page
                    let length = if local == data {
                        data * crate::chunk_integrity::DIGEST_BYTES as u64
                    } else if local + 1 == data {
                        extent.length - local * page_bytes
                    } else {
                        page_bytes
                    };
                    tasks.push(ErasureRepairTask {
                        manifest: index,
                        group: extent.group.clone(),
                        unit: unit as usize,
                        page: crate::PageId { chunk_id: chunk.clone(), page_index: first + local },
                        length,
                    });
                }
            }
        }
        let mut report = ErasureRepairReport { pages_named: tasks.len(), ..Default::default() };
        if tasks.is_empty() {
            cursor.next = 0;
            return Ok(report);
        }
        let start = cursor.next % tasks.len();
        let count = budget.min(tasks.len());
        cursor.next = (start + count) % tasks.len();
        let mut sets: std::collections::BTreeMap<(String, usize), crate::cluster::StripedReplicaSet> =
            std::collections::BTreeMap::new();
        let mut current: std::collections::BTreeMap<usize, bool> = std::collections::BTreeMap::new();
        for offset in 0..count {
            let task = &tasks[(start + offset) % tasks.len()];
            let key = PageKey {
                group: task.group.clone(),
                volume_id: task.page.chunk_id.volume_id(),
                chunk_id: task.page.chunk_id.id(),
                page_index: task.page.page_index,
            };
            report.pages_checked += 1;
            let set_key = (task.group.clone(), task.unit);
            if !sets.contains_key(&set_key) {
                let connected = self
                    .read_chunk_routes(std::slice::from_ref(&task.group))
                    .and_then(|mut routes| {
                        routes.pop().ok_or_else(|| ObjectError::Corruption("group route missing".into()))
                    })
                    .and_then(|route| {
                        route.standalone_star_route()?.ok_or_else(|| {
                            ObjectError::InvalidArgument("an erasure-coded extent needs a group of three fixed members".into())
                        })
                    })
                    .and_then(|(endpoints, _)| {
                        crate::cluster::StripedReplicaSet::connect(&endpoints, 1, task.unit, &options.replica)
                    });
                match connected {
                    Ok(set) => {
                        sets.insert(set_key.clone(), set);
                    }
                    Err(error) => {
                        report.skipped.push((key, error.to_string()));
                        continue;
                    }
                }
            }
            let set = sets.get_mut(&set_key).expect("the set was connected above");
            let behind = match set.check(&task.page, task.length) {
                Ok(behind) => behind,
                Err(error) => {
                    report.skipped.push((key, error.to_string()));
                    continue;
                }
            };
            let member = match behind.as_slice() {
                [] => continue,
                [member] => *member,
                _ => {
                    report.skipped.push((key, format!("members {behind:?} all lack the page: nothing to rebuild from")));
                    continue;
                }
            };
            let manifest = &manifests[task.manifest];
            let still_named = match current.get(&task.manifest) {
                Some(named) => *named,
                None => {
                    let named = match self.read_chunk_manifest(&manifest.bucket, &manifest.key) {
                        Ok(now) => !now.deleted && now.generation == manifest.generation,
                        Err(ObjectError::NotFound(_)) => false,
                        Err(error) => {
                            report.skipped.push((key, error.to_string()));
                            continue;
                        }
                    };
                    current.insert(task.manifest, named);
                    named
                }
            };
            if !still_named {
                report.skipped.push((key, "its object was deleted or replaced since the listing".into()));
                continue;
            }
            match set.repair(&task.page, member, task.length) {
                Ok(_) => report.repaired.push((key, member)),
                Err(error) => report.skipped.push((key, error.to_string())),
            }
        }
        Ok(report)
    }
}
