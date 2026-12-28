// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use std::sync::Mutex;

type Calls = Arc<Mutex<Vec<(usize, String, u32)>>>;
struct IndexedPlane {
    index: usize,
    rows: Arc<BTreeMap<String, ManifestSummary>>,
    calls: Calls,
    failed: bool,
    reply: Option<ManifestListPage>,
}
impl ObjectPlane for IndexedPlane {
    fn read_manifest(&mut self, bucket: &str, key: &str) -> Result<ObjectManifest, ObjectError> {
        self.calls.lock().unwrap().push((self.index, key.into(), 0));
        Ok(ObjectManifest {
            bucket: bucket.into(),
            key: key.into(),
            generation: 1,
            length: self.index as u64,
            ..Default::default()
        })
    }
    fn write(
        &mut self,
        bucket: &str,
        key: &str,
        _expected: Option<ObjectManifest>,
        _data: &[u8],
    ) -> Result<ObjectManifest, PlaneFailure> {
        self.read_manifest(bucket, key).map_err(Into::into)
    }
    fn append(&mut self, expected: ObjectManifest, _data: &[u8]) -> Result<ObjectManifest, PlaneFailure> {
        self.read_manifest(&expected.bucket, &expected.key).map_err(Into::into)
    }
    fn read(&mut self, bucket: &str, key: &str) -> Result<(ObjectManifest, Vec<u8>), ObjectError> {
        Ok((self.read_manifest(bucket, key)?, Vec::new()))
    }
    fn read_range(
        &mut self,
        bucket: &str,
        key: &str,
        _offset: u64,
        _length: u64,
    ) -> Result<(ObjectManifest, Vec<u8>), ObjectError> {
        self.read(bucket, key)
    }
    fn delete(&mut self, bucket: &str, key: &str) -> Result<ObjectManifest, ObjectError> {
        self.read_manifest(bucket, key)
    }
    fn list(&mut self, bucket: &str, after: Option<&str>, limit: u32) -> Result<ManifestListPage, ObjectError> {
        self.calls
            .lock()
            .unwrap()
            .push((self.index, after.unwrap_or_default().into(), limit));
        if self.failed {
            return Err(ObjectError::PreconditionFailed("metadata shard is unavailable".into()));
        }
        if let Some(reply) = &self.reply {
            return Ok(reply.clone());
        }
        let mut entries: Vec<_> = self
            .rows
            .range(after.unwrap_or_default().to_string()..)
            .filter(|(key, _)| after.is_none_or(|after| key.as_str() > after))
            .take(limit as usize + 1)
            .map(|(_, entry)| entry.clone())
            .collect();
        let has_more = entries.len() > limit as usize;
        entries.truncate(limit as usize);
        Ok(ManifestListPage {
            version: 1,
            bucket: bucket.into(),
            entries,
            has_more,
            revision: Vec::new(),
        })
    }
}

fn map() -> Arc<ShardMap> {
    Arc::new(ShardMap::parse("shard a 0-2047 a:1\nshard b 2048-4095 b:1\nbucket corpus key\n").unwrap())
}
fn row(key: String, deleted: bool) -> ManifestSummary {
    ManifestSummary {
        key,
        generation: 1,
        length: if deleted { 0 } else { 4096 },
        deleted,
        bucket: String::new(),
    }
}
fn fixture(count: usize) -> (PartitionedChunkPlane, Calls) {
    let map = map();
    let mut rows = [BTreeMap::new(), BTreeMap::new()];
    for i in 0..count {
        let key = format!("key-{i:09}");
        rows[map.shard_of("corpus", &key)].insert(key.clone(), row(key, i % 17 == 0));
    }
    let calls = Arc::new(Mutex::new(Vec::new()));
    let planes = rows
        .into_iter()
        .enumerate()
        .map(|(index, rows)| {
            Box::new(IndexedPlane {
                index,
                rows: Arc::new(rows),
                calls: Arc::clone(&calls),
                failed: false,
                reply: None,
            }) as Box<dyn ObjectPlane>
        })
        .collect();
    (PartitionedChunkPlane::new(map, planes).unwrap(), calls)
}

#[test]
fn all_131072_names_are_listed_once_in_order_with_only_32_entries_per_page() {
    let (mut plane, calls) = fixture(131_072);
    let mut after = None;
    let mut seen = 0usize;
    let mut tombstones = 0;
    loop {
        let page = plane.list("corpus", after.as_deref(), 32).unwrap();
        assert!(page.entries.len() <= 32);
        assert_eq!(page.bucket, "corpus");
        for entry in &page.entries {
            assert_eq!(entry.key, format!("key-{seen:09}"));
            assert_eq!(entry.deleted, seen % 17 == 0);
            tombstones += usize::from(entry.deleted);
            seen += 1;
        }
        after = page.entries.last().map(|entry| entry.key.clone());
        if !page.has_more {
            break;
        }
        assert!(!page.entries.is_empty());
    }
    assert_eq!(seen, 131_072);
    assert!(tombstones > 7000);
    let calls = calls.lock().unwrap();
    assert!(calls.iter().all(|(_, _, limit)| *limit == 32));
    assert_eq!(calls.len(), 4096 * 2);
}

#[test]
fn page_edges_and_cursors_do_not_skip_names_when_one_shard_runs_out() {
    for count in [0, 1, 2, 31, 32, 33, 64, 65, 257] {
        for limit in [1, 2, 7, 32] {
            let (mut plane, _) = fixture(count);
            let mut after = None;
            let mut names = Vec::new();
            loop {
                let page = plane.list("corpus", after.as_deref(), limit).unwrap();
                assert!(page.entries.len() <= limit as usize);
                let more = page.has_more;
                for entry in page.entries {
                    after = Some(entry.key.clone());
                    names.push(entry.key);
                }
                if !more {
                    break;
                }
                assert!(names.len() <= count);
            }
            assert_eq!(names, (0..count).map(|i| format!("key-{i:09}")).collect::<Vec<_>>());
        }
    }
}

#[test]
fn missing_shard_refuses_the_entire_list_instead_of_returning_partial_success() {
    let m = map();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let planes = (0..2)
        .map(|index| {
            Box::new(IndexedPlane {
                index,
                rows: Arc::new(BTreeMap::new()),
                calls: Arc::clone(&calls),
                failed: index == 1,
                reply: None,
            }) as Box<dyn ObjectPlane>
        })
        .collect();
    let mut plane = PartitionedChunkPlane::new(m, planes).unwrap();
    assert!(plane
        .list("corpus", None, 32)
        .unwrap_err()
        .to_string()
        .contains("unavailable"));
    assert_eq!(calls.lock().unwrap().len(), 2);
}

#[test]
fn list_rejects_wrong_owners_nonprogress_unsorted_and_oversized_pages() {
    let m = map();
    let key = (0..100)
        .map(|i| format!("key-{i:09}"))
        .find(|key| m.shard_of("corpus", key) == 1)
        .unwrap();
    let valid = row(key.clone(), false);
    for reply in [
        ManifestListPage {
            version: 1,
            bucket: "corpus".into(),
            entries: vec![valid.clone()],
            has_more: false,
            revision: Vec::new(),
        },
        ManifestListPage {
            version: 1,
            bucket: "corpus".into(),
            entries: Vec::new(),
            has_more: true,
            revision: Vec::new(),
        },
        ManifestListPage {
            version: 1,
            bucket: "other".into(),
            entries: Vec::new(),
            has_more: false,
            revision: Vec::new(),
        },
        ManifestListPage {
            version: 1,
            bucket: "corpus".into(),
            entries: vec![valid.clone(); 33],
            has_more: false,
            revision: Vec::new(),
        },
    ] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let planes = (0..2)
            .map(|index| {
                Box::new(IndexedPlane {
                    index,
                    rows: Arc::new(BTreeMap::new()),
                    calls: Arc::clone(&calls),
                    failed: false,
                    reply: if index == 0 { Some(reply.clone()) } else { None },
                }) as Box<dyn ObjectPlane>
            })
            .collect();
        let mut plane = PartitionedChunkPlane::new(Arc::clone(&m), planes).unwrap();
        assert!(plane.list("corpus", None, 32).is_err());
    }
    let (mut plane, _) = fixture(10);
    assert!(plane.list("corpus", None, 0).is_err());
    assert!(plane.list("corpus", None, 33).is_err());
}

#[test]
fn ordinary_operations_and_bucket_mode_keep_the_configured_owner() {
    let (mut plane, calls) = fixture(10);
    for i in 0..40 {
        let key = format!("key-{i:09}");
        let index = plane.map.shard_of("corpus", &key);
        assert_eq!(plane.read_manifest("corpus", &key).unwrap().length, index as u64);
        assert_eq!(plane.write("corpus", &key, None, b"x").unwrap().length, index as u64);
        assert_eq!(plane.delete("corpus", &key).unwrap().length, index as u64);
    }
    calls.lock().unwrap().clear();
    plane.list("ordinary", None, 32).unwrap();
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, plane.map.shard_of("ordinary", ""));
}

#[test]
fn cross_group_alias_cannot_create_untracked_shared_chunk_ownership() {
    let (mut plane, _) = fixture(0);
    let a = (0..100)
        .map(|i| format!("key-{i:09}"))
        .find(|key| plane.map.shard_of("corpus", key) == 0)
        .unwrap();
    let b = (0..100)
        .map(|i| format!("key-{i:09}"))
        .find(|key| plane.map.shard_of("corpus", key) == 1)
        .unwrap();
    let error = plane.alias("corpus", &a, &b, None).unwrap_err();
    assert!(error.error.to_string().contains("cannot cross metadata shards"));
}
