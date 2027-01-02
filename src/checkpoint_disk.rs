// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Alternating checkpoints on a dedicated, seekable disk or preallocated image.
//! Use buffered I/O and exclusive ownership. A checkpoint contains plaintext
//! service state. Journal replay and the choice of recovery point remain with
//! the caller. After an I/O failure reopen the disk to resolve publication.

use crate::{chunk_integrity::sha256, MatrixReplicaService};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

const SECTOR: usize = 4096;
const TAG: &[u8; 8] = b"MOCPD001";
const REPLICA: u64 = 1;

fn invalid(reason: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason.to_string())
}

#[derive(Clone, Copy)]
struct Record {
    generation: u64,
    length: u64,
    digest: [u8; 32],
}

struct Disk {
    file: File,
    span: u64,
    kind: u64,
    limit: u64,
    current: Option<Record>,
    uncertain: bool,
}

fn open_disk(path: impl AsRef<Path>) -> io::Result<File> {
    File::options().read(true).write(true).open(path)
}

impl Disk {
    fn acquire(mut file: File, kind: u64, limit: u64) -> io::Result<Self> {
        file.try_lock().map_err(io::Error::other)?;
        let size = file.seek(SeekFrom::End(0))?;
        if size % (2 * SECTOR as u64) != 0 || size < 4 * SECTOR as u64 || limit == 0 {
            return Err(invalid("invalid checkpoint geometry or recovery limit"));
        }
        let span = size / 2;
        Ok(Self {
            file,
            span,
            kind,
            limit: limit.min(span - SECTOR as u64),
            current: None,
            uncertain: false,
        })
    }

    fn initialize(file: File, kind: u64, limit: u64, image: &[u8]) -> io::Result<Self> {
        let mut disk = Self::acquire(file, kind, limit)?;
        disk.file.rewind()?;
        let mut buf = vec![0; 65536];
        let mut remaining = disk.span * 2;
        while remaining > 0 {
            let n = remaining.min(buf.len() as u64) as usize;
            disk.file.read_exact(&mut buf[..n])?;
            if buf[..n].iter().any(|v| *v != 0) {
                return Err(invalid("checkpoint disk is not blank"));
            }
            remaining -= n as u64;
        }
        disk.publish(image)?;
        Ok(disk)
    }

    fn open(file: File, kind: u64, limit: u64) -> io::Result<Self> {
        let mut disk = Self::acquire(file, kind, limit)?;
        for slot in 0..2 {
            let mut header = [0; SECTOR];
            disk.file.seek(SeekFrom::Start(slot * disk.span))?;
            disk.file.read_exact(&mut header)?;
            if header == [0; SECTOR] {
                continue;
            }
            if &header[..8] != TAG || sha256(&header[..SECTOR - 32]) != header[SECTOR - 32..] {
                return Err(invalid("damaged checkpoint header"));
            }
            let field = |n: usize| u64::from_le_bytes(header[n..n + 8].try_into().unwrap());
            let generation = field(24);
            let length = field(32);
            if field(8) != kind
                || field(16) != disk.span
                || generation == 0
                || (generation - 1) % 2 != slot
                || length == 0
                || length > disk.span - SECTOR as u64
            {
                return Err(invalid("checkpoint identity or geometry mismatch"));
            }
            if disk
                .current
                .is_some_and(|r| r.generation.abs_diff(generation) != 1)
            {
                return Err(invalid("inconsistent checkpoint generations"));
            }
            if disk.current.is_none_or(|r| r.generation < generation) {
                disk.current = Some(Record {
                    generation,
                    length,
                    digest: header[40..72].try_into().unwrap(),
                });
            }
        }
        disk.read()?;
        Ok(disk)
    }

    fn read(&mut self) -> io::Result<Vec<u8>> {
        if self.uncertain {
            return Err(invalid("reopen after failed checkpoint write"));
        }
        let record = self
            .current
            .ok_or_else(|| invalid("no published checkpoint"))?;
        if record.length > self.limit {
            return Err(invalid("checkpoint exceeds recovery limit"));
        }
        let n = usize::try_from(record.length).map_err(invalid)?;
        let mut data = Vec::new();
        data.try_reserve_exact(n).map_err(invalid)?;
        data.resize(n, 0);
        self.file.seek(SeekFrom::Start(
            (record.generation - 1) % 2 * self.span + SECTOR as u64,
        ))?;
        self.file.read_exact(&mut data)?;
        if sha256(&data) != record.digest {
            return Err(invalid("checkpoint payload mismatch"));
        }
        Ok(data)
    }

    fn publish(&mut self, image: &[u8]) -> io::Result<u64> {
        if self.file.seek(SeekFrom::End(0))? != self.span * 2 {
            return Err(invalid("checkpoint geometry changed"));
        }
        if image.is_empty() || image.len() as u64 > self.limit {
            return Err(invalid("checkpoint exceeds slot or recovery limit"));
        }
        // Never recycle the previous slot if the newest copy has become unreadable.
        if self.current.is_some() {
            self.read()?;
        }
        let generation = self
            .current
            .map_or(0, |r| r.generation)
            .checked_add(1)
            .ok_or_else(|| invalid("checkpoint generation exhausted"))?;
        let offset = (generation - 1) % 2 * self.span;
        let record = Record {
            generation,
            length: image.len() as u64,
            digest: sha256(image),
        };
        let mut header = [0; SECTOR];
        header[..8].copy_from_slice(TAG);
        for (dst, value) in
            header[8..40]
                .chunks_exact_mut(8)
                .zip([self.kind, self.span, generation, record.length])
        {
            dst.copy_from_slice(&value.to_le_bytes());
        }
        header[40..72].copy_from_slice(&record.digest);
        let checksum = sha256(&header[..SECTOR - 32]);
        header[SECTOR - 32..].copy_from_slice(&checksum);

        self.uncertain = true;
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.write_all(&[0; SECTOR])?;
        self.file.sync_all()?;
        self.file.write_all(image)?;
        self.file.sync_all()?;
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.write_all(&header)?;
        self.file.sync_all()?;
        self.current = Some(record);
        self.uncertain = false;
        Ok(generation)
    }
}

/// A local replica checkpoint store. The limit bounds each serialized snapshot.
pub struct ReplicaDisk(Disk);

impl ReplicaDisk {
    fn encode(replica: &MatrixReplicaService) -> io::Result<Vec<u8>> {
        if replica.mutation_batch_status().active {
            return Err(invalid("cannot checkpoint an active mutation batch"));
        }
        replica.export_snapshot().to_bytes().map_err(invalid)
    }

    /// Initialize only a fully zeroed, preallocated disk. The size must be a
    /// multiple of 8192 and each half must fit one snapshot plus a 4096 header.
    pub fn initialize(
        path: impl AsRef<Path>,
        limit: u64,
        replica: &MatrixReplicaService,
    ) -> io::Result<Self> {
        let image = Self::encode(replica)?;
        Disk::initialize(open_disk(path)?, REPLICA, limit, &image).map(Self)
    }

    pub fn open(path: impl AsRef<Path>, limit: u64) -> io::Result<Self> {
        Disk::open(open_disk(path)?, REPLICA, limit).map(Self)
    }

    pub fn checkpoint(&mut self, replica: &MatrixReplicaService) -> io::Result<u64> {
        self.0.publish(&Self::encode(replica)?)
    }

    /// Return a new service only after the complete snapshot validates.
    pub fn recover(&mut self) -> io::Result<MatrixReplicaService> {
        let mut replica = MatrixReplicaService::new();
        replica
            .install_snapshot_bytes_in_place(&self.0.read()?)
            .map_err(invalid)?;
        Ok(replica)
    }
}

const METADATA: u64 = 2;

/// A standalone metadata service image, including its placement roster.
/// Network group configuration and consensus logs remain separate.
pub struct MetadataDisk(Disk);

impl MetadataDisk {
    /// Use a dedicated blank disk with the same geometry as [ReplicaDisk].
    pub fn initialize(
        path: impl AsRef<Path>,
        limit: u64,
        service: &crate::MatrixMetaService,
    ) -> io::Result<Self> {
        let image = service.export_snapshot().to_bytes().map_err(invalid)?;
        Disk::initialize(open_disk(path)?, METADATA, limit, &image).map(Self)
    }

    pub fn open(path: impl AsRef<Path>, limit: u64) -> io::Result<Self> {
        Disk::open(open_disk(path)?, METADATA, limit).map(Self)
    }

    pub fn checkpoint(&mut self, service: &crate::MatrixMetaService) -> io::Result<u64> {
        self.0
            .publish(&service.export_snapshot().to_bytes().map_err(invalid)?)
    }

    /// Validate both views in a fresh service before making either visible.
    pub fn recover(&mut self) -> io::Result<crate::MatrixMetaService> {
        let snapshot = crate::MetaSnapshot::from_bytes(&self.0.read()?).map_err(invalid)?;
        let mut service = crate::MatrixMetaService::new();
        service
            .install_placement_roster(&snapshot)
            .map_err(invalid)?;
        service.install_snapshot(snapshot).map_err(invalid)?;
        Ok(service)
    }
}

#[cfg(test)]
mod disk_tests {
    use super::*;
    use crate::{ChunkId, PageId};
    use std::fs::OpenOptions;
    use std::path::PathBuf;

    struct Image(PathBuf);
    impl Image {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "replica-{}-{:?}.img",
                std::process::id(),
                std::thread::current().id()
            ));
            File::create_new(&path).unwrap().set_len(2 << 20).unwrap();
            Self(path)
        }
        fn file(&self) -> File {
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(&self.0)
                .unwrap()
        }
    }
    impl Drop for Image {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    fn page() -> PageId {
        PageId {
            chunk_id: ChunkId::new(7, 9).unwrap(),
            page_index: 4,
        }
    }

    #[test]
    fn an_uncommitted_batch_never_reaches_the_disk() {
        let image = Image::new();
        let mut service = MatrixReplicaService::new();
        let mut disk = ReplicaDisk::initialize(&image.0, 1 << 20, &service).unwrap();
        service.begin_mutation_batch("pending").unwrap();
        service.write_chunk(page(), 0, b"tentative").unwrap();
        assert!(disk.checkpoint(&service).is_err());
        assert_eq!(disk.recover().unwrap().page_count(), 0);
    }

    #[test]
    fn rotation_recovers_overwrites_discards_and_removal() {
        let image = Image::new();
        let mut service = MatrixReplicaService::new();
        service.write_chunk(page(), 0, b"abcdefgh").unwrap();
        let mut disk = ReplicaDisk::initialize(&image.0, 1 << 20, &service).unwrap();
        assert!(ReplicaDisk::open(&image.0, 1 << 20).is_err());
        service.write_chunk(page(), 2, b"XY").unwrap();
        service.discard_chunk(&page(), 5, 2).unwrap();
        assert_eq!(disk.checkpoint(&service).unwrap(), 2);
        drop(disk);
        let mut disk = ReplicaDisk::open(&image.0, 1 << 20).unwrap();
        let mut restored = disk.recover().unwrap();
        assert_eq!(
            restored.read_chunk_state_validated(&page()).unwrap(),
            service.read_chunk_state_validated(&page()).unwrap()
        );
        assert!(restored.remove_chunk_for_repair(&page()));
        assert_eq!(disk.checkpoint(&restored).unwrap(), 3);
        drop(disk);
        let mut disk = ReplicaDisk::open(&image.0, 1 << 20).unwrap();
        assert!(disk.recover().unwrap().read_chunk_state(&page()).is_err());
    }

    #[test]
    fn interrupted_payload_is_invisible_and_damaged_publication_fails_closed() {
        let image = Image::new();
        let service = MatrixReplicaService::new();
        drop(ReplicaDisk::initialize(&image.0, 1 << 20, &service).unwrap());
        let mut file = image.file();
        file.seek(SeekFrom::Start((1 << 20) + 4096)).unwrap();
        file.write_all(b"unpublished").unwrap();
        file.sync_all().unwrap();
        let mut disk = ReplicaDisk::open(&image.0, 1 << 20).unwrap();
        assert_eq!(disk.recover().unwrap().page_count(), 0);
        assert_eq!(disk.checkpoint(&service).unwrap(), 2);
        drop(disk);
        file.seek(SeekFrom::Start((1 << 20) + 4096)).unwrap();
        file.write_all(b"damage").unwrap();
        assert!(ReplicaDisk::open(&image.0, 1 << 20).is_err());
        file.seek(SeekFrom::Start(1 << 20)).unwrap();
        file.write_all(b"bad").unwrap();
        assert!(ReplicaDisk::open(&image.0, 1 << 20).is_err());
    }

    #[test]
    fn refuses_nonblank_media_oversize_and_wrong_geometry() {
        let image = Image::new();
        let mut file = image.file();
        file.seek(SeekFrom::End(-1)).unwrap();
        file.write_all(&[1]).unwrap();
        let service = MatrixReplicaService::new();
        assert!(ReplicaDisk::initialize(&image.0, 1 << 20, &service).is_err());
        file.seek(SeekFrom::End(-1)).unwrap();
        file.write_all(&[0]).unwrap();
        let mut disk = ReplicaDisk::initialize(&image.0, 1 << 20, &service).unwrap();
        assert!(disk.0.publish(&vec![0; 1 << 20]).is_err());
        assert_eq!(disk.recover().unwrap().page_count(), 0);
        drop(disk);
        assert!(ReplicaDisk::open(&image.0, 1).is_err());
        file.set_len(4 << 20).unwrap();
        assert!(ReplicaDisk::open(&image.0, 1 << 20).is_err());
    }

    #[test]
    fn metadata_reopens_with_manifest_ownership_and_replays_the_next_move() {
        let image = Image::new();
        let (mut service, create, replace) = crate::test_fixtures::manifest_publication_fixture();
        create.apply(&mut service).unwrap();
        let id = crate::ObjectId::new("bucket", "object");
        drop(MetadataDisk::initialize(&image.0, 1 << 20, &service).unwrap());
        assert!(ReplicaDisk::open(&image.0, 1 << 20).is_err());
        let mut disk = MetadataDisk::open(&image.0, 1 << 20).unwrap();
        let mut restored = disk.recover().unwrap();
        assert_eq!(
            restored.object_placement(&id).unwrap(),
            service.object_placement(&id).unwrap()
        );
        replace.apply(&mut restored).unwrap();
        assert_eq!(disk.checkpoint(&restored).unwrap(), 2);
        drop(disk);
        let mut disk = MetadataDisk::open(&image.0, 1 << 20).unwrap();
        let latest = disk.recover().unwrap();
        assert_eq!(latest.object_placement(&id).unwrap().node_ids, ["group-b"]);
        assert_eq!(latest.nodes["group-a"].committed_bytes, 0);
        assert_eq!(latest.nodes["group-b"].committed_bytes, 8);
        assert_eq!(latest.export_snapshot(), restored.export_snapshot());
    }
}
