// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::fs::File;
use std::os::{fd::AsRawFd, unix::fs::MetadataExt};
use std::path::{Path, PathBuf};

pub(super) struct BlockWriteSample {
    filesystem: File,
    #[cfg(feature = "metadata-consensus")]
    device: u64,
    stat: PathBuf,
    before: u64,
}

impl BlockWriteSample {
    pub(super) fn start(directory: &Path) -> Option<Self> {
        std::env::var_os("MATRIXOBJECT_NATIVE_TEST_BLOCK_IO")?;
        let filesystem = File::open(directory).expect("cannot open benchmark directory");
        let device = filesystem.metadata().unwrap().dev();
        let stat = PathBuf::from(format!(
            "/sys/dev/block/{}:{}/stat", libc::major(device), libc::minor(device),
        ));
        assert!(stat.is_file(), "benchmark data must be on an isolated block filesystem");
        let before = Self::read_sectors(&filesystem, &stat);
        Some(Self {
            filesystem,
            #[cfg(feature = "metadata-consensus")]
            device,
            stat,
            before,
        })
    }

    #[cfg(feature = "metadata-consensus")]
    pub(super) fn assert_same_device(&self, directory: &Path) {
        assert_eq!(self.device, std::fs::metadata(directory).unwrap().dev(),
            "publication cohorts must share the isolated benchmark block device");
    }

    pub(super) fn written_sectors(self) -> u64 {
        Self::read_sectors(&self.filesystem, &self.stat)
            .checked_sub(self.before).expect("block device write counter went backward")
    }

    fn read_sectors(filesystem: &File, stat: &Path) -> u64 {
        // Flush only the benchmark filesystem outside the measured latency window.
        // SAFETY: filesystem owns the open directory descriptor for this call.
        if unsafe { libc::syncfs(filesystem.as_raw_fd()) } != 0 {
            panic!("benchmark filesystem flush failed: {}", std::io::Error::last_os_error());
        }
        // Linux reports sectors written in field seven, in 512-byte units.
        std::fs::read_to_string(stat).expect("cannot read benchmark block statistics")
            .split_whitespace().nth(6).expect("block device omitted sectors written")
            .parse().expect("invalid block device sector count")
    }
}
