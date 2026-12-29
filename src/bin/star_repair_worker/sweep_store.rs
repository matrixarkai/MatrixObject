// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use matrixobjectstore_rs::{chunk_integrity::sha256, ChunkId, PageId};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::PathBuf;

/// A worker owns the whole directory, including its one scratch file per group.
pub(crate) struct SweepStore {
    root: PathBuf,
    _lock: File,
}

impl SweepStore {
    pub(crate) fn open(root: PathBuf) -> io::Result<Self> {
        let root = root.canonicalize()?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join("sweeps.lock"))?;
        lock.try_lock().map_err(io::Error::other)?;
        Ok(Self { root, _lock: lock })
    }

    fn path(&self, group: &str) -> PathBuf {
        let name: String = sha256(group.as_bytes())
            .iter()
            .map(|v| format!("{v:02x}"))
            .collect();
        self.root.join(format!("{name}.sweep"))
    }

    fn digest(group: &str, route: &[u8; 32], payload: &[u8]) -> [u8; 32] {
        let mut material = Vec::new();
        material.extend_from_slice(group.as_bytes());
        material.extend_from_slice(route);
        material.extend_from_slice(payload);
        sha256(&material)
    }

    /// A cursor is a hint. Damage or replacement of a member starts a fresh sweep.
    pub(crate) fn load(&self, group: &str, route: &[u8; 32]) -> io::Result<Option<(PageId, bool)>> {
        let file = match File::open(self.path(group)) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let mut data = Vec::new();
        file.take(58).read_to_end(&mut data)?;
        if data.len() != 57 || data[24] > 1 || data[25..] != Self::digest(group, route, &data[..25])
        {
            return Ok(None);
        }
        let field = |i| u64::from_le_bytes(data[i..i + 8].try_into().unwrap());
        let Ok(chunk_id) = ChunkId::new(field(0), field(8)) else {
            return Ok(None);
        };
        Ok(Some((
            PageId {
                chunk_id,
                page_index: field(16),
            },
            data[24] != 0,
        )))
    }

    pub(crate) fn save(
        &self,
        group: &str,
        route: &[u8; 32],
        page: Option<&PageId>,
        scrub: bool,
    ) -> io::Result<()> {
        let path = self.path(group);
        if let Some(page) = page {
            let mut data = Vec::with_capacity(57);
            for field in [
                page.chunk_id.volume_id(),
                page.chunk_id.id(),
                page.page_index,
            ] {
                data.extend_from_slice(&field.to_le_bytes());
            }
            data.push(u8::from(scrub));
            let digest = Self::digest(group, route, &data);
            data.extend_from_slice(&digest);
            let scratch = path.with_extension("pending");
            match std::fs::remove_file(&scratch) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
            let mut file = File::create_new(&scratch)?;
            file.write_all(&data)?;
            file.sync_all()?;
            drop(file);
            std::fs::rename(scratch, path)?;
        } else {
            match std::fs::remove_file(path) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(e) => return Err(e),
            }
        }
        #[cfg(unix)]
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }
}

#[test]
fn sweep_restart_is_route_bound_and_detects_torn_progress() {
    let root = std::env::temp_dir().join(format!(
        "matrix-sweep-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&root).unwrap();
    let store = SweepStore::open(root.clone()).unwrap();
    assert!(SweepStore::open(root.clone()).is_err());
    let members = [1u8; 32];
    let page = PageId {
        chunk_id: ChunkId::new(1, 2).unwrap(),
        page_index: u64::MAX,
    };
    store.save("g", &members, Some(&page), false).unwrap();
    store.save("g", &members, Some(&page), true).unwrap();
    drop(store);
    let store = SweepStore::open(root.clone()).unwrap();
    assert_eq!(store.load("g", &members).unwrap(), Some((page, true)));
    assert_eq!(store.load("other", &members).unwrap(), None);
    assert_eq!(store.load("g", &[2u8; 32]).unwrap(), None);
    std::fs::write(store.path("g"), [0; 13]).unwrap();
    assert_eq!(store.load("g", &members).unwrap(), None);
    store.save("g", &members, None, false).unwrap();
    assert!(!store.path("g").exists());
    drop(store);
    std::fs::remove_file(root.join("sweeps.lock")).unwrap();
    std::fs::remove_dir(root).unwrap();
}
