// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Hash canonical protobuf bytes without retaining an encoded payload copy.
use prost::{
    bytes::{buf::UninitSlice, Buf, BufMut},
    Message,
};
use ring::digest;

struct DigestBuffer {
    hash: digest::Context,
    remaining: usize,
    scratch: [u8; 256],
    used: usize,
}

impl DigestBuffer {
    fn flush(&mut self) {
        self.hash.update(&self.scratch[..self.used]);
        self.used = 0;
    }
}

// SAFETY: chunk_mut exposes only initialized, writable scratch bytes bounded by
// remaining_mut. advance_mut commits only that scratch range and reduces the
// remaining capacity. Flushing hashes initialized bytes, and scratch storage
// stays valid for the complete mutable borrow.
unsafe impl BufMut for DigestBuffer {
    fn remaining_mut(&self) -> usize {
        self.remaining
    }
    fn chunk_mut(&mut self) -> &mut UninitSlice {
        if self.used == self.scratch.len() {
            self.flush();
        }
        let length = self.remaining.min(self.scratch.len() - self.used);
        UninitSlice::new(&mut self.scratch[self.used..self.used + length])
    }
    unsafe fn advance_mut(&mut self, count: usize) {
        assert!(count <= self.remaining.min(self.scratch.len() - self.used));
        self.used += count;
        self.remaining -= count;
    }
    fn put<T: Buf>(&mut self, mut source: T) {
        assert!(source.remaining() <= self.remaining);
        while source.has_remaining() {
            let chunk = source.chunk();
            let length = chunk.len();
            self.put_slice(chunk);
            source.advance(length);
        }
    }
    fn put_slice(&mut self, bytes: &[u8]) {
        assert!(bytes.len() <= self.remaining);
        if bytes.len() > self.scratch.len() - self.used {
            self.flush();
        }
        if bytes.len() <= self.scratch.len() - self.used {
            self.scratch[self.used..self.used + bytes.len()].copy_from_slice(bytes);
            self.used += bytes.len();
        } else {
            self.hash.update(bytes);
        }
        self.remaining -= bytes.len();
    }
}

pub(super) fn canonical_digest(
    message: &impl Message,
    magic: &[u8],
    length: usize,
) -> Result<digest::Digest, crate::ObjectError> {
    let mut buffer = DigestBuffer {
        hash: digest::Context::new(&digest::SHA256),
        remaining: length,
        scratch: [0; 256],
        used: 0,
    };
    buffer.put_slice(magic);
    message
        .encode(&mut buffer)
        .map_err(|_| super::invalid("page outcome encoding failed"))?;
    if buffer.remaining != 0 {
        return Err(super::invalid("page outcome encoded length changed"));
    }
    buffer.flush();
    Ok(buffer.hash.finish())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outcome::{BytePatch, DiscardRange, PageOutcome};

    #[test]
    fn streamed_page_identity_matches_canonical_binary_payload() {
        for length in [0, 1, 15, 16, 17, 127, 128, 4095, 4096, 65536, 1024 * 1024] {
            for value in [0, 127, 128, u32::MAX as u64, u64::MAX] {
                let page = PageOutcome {
                    version: 1,
                    volume_id: value,
                    chunk_id: value,
                    page_index: value,
                    before_checksum: "before-λ".repeat(3),
                    logical_length: value,
                    write_sequence: value,
                    data_checksum: value,
                    patches: vec![
                        BytePatch {
                            offset: value,
                            data: vec![0x73; length],
                        },
                        BytePatch {
                            offset: 0,
                            data: vec![0; length.min(31)],
                        },
                    ],
                    discarded_ranges: vec![DiscardRange {
                        offset: value,
                        length: value,
                    }],
                    after_checksum: "after-界".into(),
                    data_length: value,
                    physical_deltas: vec![0, value, u64::MAX, 128],
                };
                for mut page in [page] {
                    let encoded = page.to_payload().unwrap();
                    let (size, actual) = page.payload_identity().unwrap();
                    assert_eq!(size, encoded.len());
                    assert_eq!(
                        actual.as_ref(),
                        digest::digest(&digest::SHA256, &encoded).as_ref()
                    );
                    page.patches.truncate(1);
                    page.discarded_ranges.clear();
                    let encoded = page.to_payload().unwrap();
                    let (size, actual) = page.payload_identity().unwrap();
                    assert_eq!(size, encoded.len());
                    assert_eq!(
                        actual.as_ref(),
                        digest::digest(&digest::SHA256, &encoded).as_ref()
                    );
                }
            }
        }
        let empty = PageOutcome::default();
        let encoded = empty.to_payload().unwrap();
        let (size, actual) = empty.payload_identity().unwrap();
        assert_eq!(size, encoded.len());
        assert_eq!(
            actual.as_ref(),
            digest::digest(&digest::SHA256, &encoded).as_ref()
        );
    }

    #[test]
    fn digest_buffer_put_streams_large_borrowed_chunks() {
        let first = [3; 4096];
        let second = [7; 8192];
        let mut buffer = DigestBuffer {
            hash: digest::Context::new(&digest::SHA256),
            remaining: 1 + first.len() + second.len(),
            scratch: [0; 256],
            used: 0,
        };
        buffer.put_u8(19);
        buffer.put(first.as_slice().chain(second.as_slice()));
        assert_eq!(buffer.used, 0);
        assert_eq!(buffer.remaining_mut(), 0);
        let mut expected = vec![19];
        expected.extend_from_slice(&first);
        expected.extend_from_slice(&second);
        assert_eq!(
            buffer.hash.finish().as_ref(),
            digest::digest(&digest::SHA256, &expected).as_ref()
        );
    }

    #[test]
    fn streamed_identity_preserves_the_outcome_size_limit() {
        let page = PageOutcome {
            patches: vec![BytePatch {
                offset: 0,
                data: vec![1; crate::outcome::MAX_OUTCOME_BYTES],
            }],
            ..Default::default()
        };
        assert!(page.to_payload().is_err());
        assert!(page.payload_identity().is_err());
    }

    #[test]
    fn digest_buffer_hashes_mixed_chunk_and_direct_writes() {
        let mut buffer = DigestBuffer {
            hash: digest::Context::new(&digest::SHA256),
            remaining: 4117,
            scratch: [0; 256],
            used: 0,
        };
        buffer.put_u8(17);
        buffer.put_u64_le(0x123456789abcdef0);
        buffer.put_u32(0x12345678);
        buffer.put_bytes(7, 8);
        buffer.put_slice(&[3; 4096]);
        assert_eq!(buffer.remaining_mut(), 0);
        assert_eq!(buffer.chunk_mut().len(), 0);
        buffer.flush();
        let mut expected = vec![17];
        expected.extend_from_slice(&0x123456789abcdef0u64.to_le_bytes());
        expected.extend_from_slice(&0x12345678u32.to_be_bytes());
        expected.extend_from_slice(&[7; 8]);
        expected.extend_from_slice(&[3; 4096]);
        assert_eq!(
            buffer.hash.finish().as_ref(),
            digest::digest(&digest::SHA256, &expected).as_ref()
        );
    }
}
