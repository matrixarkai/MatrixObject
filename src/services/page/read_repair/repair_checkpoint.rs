// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

struct RepairCheckpoint {
    path: std::path::PathBuf,
    file: std::fs::File,
    synced: usize,
}

fn repair_io(error: impl std::fmt::Display) -> ObjectError {
    ObjectError::PreconditionFailed(format!("repair checkpoint: {error}"))
}

impl MatrixChunkService {
    /// Enable automatic missing-page recovery in a private, existing directory
    /// dedicated to this store. Configure it again after process restart, then
    /// begin the same page and target with any current source. The directory
    /// holds plaintext page prefixes and is never included in snapshots.
    pub fn set_repair_checkpoint_directory(
        &mut self,
        directory: impl AsRef<std::path::Path>,
    ) -> Result<(), ObjectError> {
        let path = directory.as_ref().canonicalize().map_err(repair_io)?;
        if !path.is_dir() {
            return Err(ObjectError::InvalidArgument(
                "expected a repair directory".into(),
            ));
        }
        self.repair_directory = Some(path);
        Ok(())
    }

    /// Discover checkpoint candidates in page and target order after restart.
    /// The replica ordering must match the store that wrote the directory.
    /// Entries may still be locked or obsolete. Pass each candidate and a
    /// current source to `begin_missing_page_repair` for quorum validation.
    /// This scan neither reads payloads nor modifies the directory.
    pub fn repair_checkpoint_candidates(&self) -> Result<Vec<(PageId, usize)>, ObjectError> {
        let directory = self.repair_directory.as_ref().ok_or_else(|| {
            ObjectError::PreconditionFailed("repair directory is not configured".into())
        })?;
        let mut candidates = Vec::new();
        for entry in std::fs::read_dir(directory).map_err(repair_io)? {
            let entry = entry.map_err(repair_io)?;
            let name = entry.file_name();
            let Some((page, target)) = name.to_str().and_then(RepairCheckpoint::parse_name) else {
                continue;
            };
            if target < self.replicas.len() && entry.file_type().map_err(repair_io)?.is_file() {
                candidates.push((page, target));
            }
        }
        candidates.sort_unstable();
        Ok(candidates)
    }
}

impl RepairCheckpoint {
    fn name(page: &PageId, target: usize) -> String {
        let chunk = &page.chunk_id;
        format!(
            "repair-{}-{}-{}-{}.part",
            chunk.volume_id(),
            chunk.id(),
            page.page_index,
            target
        )
    }

    fn parse_name(name: &str) -> Option<(PageId, usize)> {
        let mut fields = name
            .strip_prefix("repair-")?
            .strip_suffix(".part")?
            .split('-');
        let volume = fields.next()?.parse().ok()?;
        let id = fields.next()?.parse().ok()?;
        let page = PageId {
            chunk_id: ChunkId::new(volume, id).ok()?,
            page_index: fields.next()?.parse().ok()?,
        };
        let target = fields.next()?.parse().ok()?;
        (Self::name(&page, target) == name).then_some((page, target))
    }

    fn lock_file(path: &std::path::Path, create: bool) -> Result<std::fs::File, ObjectError> {
        let mut options = std::fs::OpenOptions::new();
        options
            .read(true)
            .write(true)
            .create(create)
            .truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        if path.is_symlink() {
            return Err(ObjectError::InvalidArgument(
                "unexpected repair checkpoint link".into(),
            ));
        }
        let file = options.open(path).map_err(repair_io)?;
        file.try_lock().map_err(repair_io)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let metadata = file.metadata().map_err(repair_io)?;
            if metadata.nlink() != 1 || metadata.mode() & 0o077 != 0 {
                return Err(ObjectError::PreconditionFailed(
                    "repair file must be private and unshared".into(),
                ));
            }
        }
        if !file.metadata().map_err(repair_io)?.is_file() {
            return Err(ObjectError::InvalidArgument(
                "expected a regular repair file".into(),
            ));
        }
        Ok(file)
    }

    fn finish_installed(
        directory: &std::path::Path,
        page: &PageId,
        target: usize,
        expected: &[u8],
    ) -> Result<(), ObjectError> {
        use std::io::Read;
        let path = directory.join(Self::name(page, target));
        let mut file = Self::lock_file(&path, false)?;
        let mut contents = Vec::new();
        (&mut file)
            .take((expected.len() as u64).saturating_add(1))
            .read_to_end(&mut contents)
            .map_err(repair_io)?;
        if contents != expected {
            return Err(ObjectError::PreconditionFailed(
                "checkpoint does not match installed page".into(),
            ));
        }
        std::fs::remove_file(&path).map_err(repair_io)?;
        Self::sync_parent(&path)
    }

    fn open(
        directory: &std::path::Path,
        job: &MissingPageRepair,
    ) -> Result<(Self, Vec<u8>), ObjectError> {
        use std::io::Read;
        let path = directory.join(Self::name(&job.page, job.target));
        let mut file = Self::lock_file(&path, true)?;
        let mut prefix = Vec::new();
        (&mut file)
            .take((job.original.data.len() as u64).saturating_add(1))
            .read_to_end(&mut prefix)
            .map_err(repair_io)?;
        // A torn append may leave a shorter prefix, or storage may return
        // different contents. Only exact prefixes of the fresh quorum survive.
        if !job.original.data.starts_with(&prefix) {
            file.set_len(0).map_err(repair_io)?;
            prefix.clear();
        }
        Self::sync_parent(&path)?;
        Ok((
            Self {
                path,
                file,
                synced: prefix.len(),
            },
            prefix,
        ))
    }

    fn sync_parent(_path: &std::path::Path) -> Result<(), ObjectError> {
        #[cfg(unix)]
        std::fs::File::open(_path.parent().expect("checkpoint under directory"))
            .and_then(|parent| parent.sync_all())
            .map_err(repair_io)?;
        Ok(())
    }

    fn persist(&mut self, prefix: &[u8]) -> Result<(), ObjectError> {
        use std::io::{Seek, SeekFrom, Write};
        // Retry from the last acknowledged offset even after a short write.
        self.file
            .seek(SeekFrom::Start(self.synced as u64))
            .map_err(repair_io)?;
        self.file
            .write_all(&prefix[self.synced..])
            .map_err(repair_io)?;
        self.file.set_len(prefix.len() as u64).map_err(repair_io)?;
        self.file.sync_all().map_err(repair_io)?;
        self.synced = prefix.len();
        Ok(())
    }
}

impl MissingPageRepair {
    fn finish_checkpoint(&mut self) -> Result<bool, ObjectError> {
        if let Some(saved) = &self.checkpoint {
            match std::fs::remove_file(&saved.path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(repair_io(format!("page installed but cleanup failed: {e}"))),
            }
            let path = saved.path.clone();
            self.checkpoint = None;
            RepairCheckpoint::sync_parent(&path)?;
        }
        Ok(true)
    }
}
