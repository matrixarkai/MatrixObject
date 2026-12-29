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
}

impl RepairCheckpoint {
    fn open(
        directory: &std::path::Path,
        job: &MissingPageRepair,
    ) -> Result<(Self, Vec<u8>), ObjectError> {
        use std::io::Read;
        let chunk = &job.page.chunk_id;
        let path = directory.join(format!(
            "repair-{}-{}-{}-{}.part",
            chunk.volume_id(),
            chunk.id(),
            job.page.page_index,
            job.target
        ));
        let mut options = std::fs::OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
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
        let mut file = options.open(&path).map_err(repair_io)?;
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
