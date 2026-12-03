// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Canonical append frames with per-member metadata and one immutable payload.
use super::log_op::{LogOpRequest, MAX_OP_DATA, OP_APPEND};
use crate::ObjectError;
use prost::Message;
use std::io::{self, IoSlice, Write};
use std::sync::Arc;

pub(super) struct SharedLogAppendRequest<'a> {
    // Nine scalar fields, then the bytes tag and its length. A protobuf scalar
    // uses at most two tag bytes plus ten value bytes for this schema.
    prefix: [u8; super::wire::HEADER_BYTES + 9 * 12 + 6],
    prefix_len: usize,
    data: &'a [u8],
    // Seven scalar fields follow the shared payload.
    suffix: [u8; 7 * 12],
    suffix_len: usize,
}
impl<'a> SharedLogAppendRequest<'a> {
    pub(super) fn new(request: LogOpRequest, data: &'a [u8]) -> Result<Self, ObjectError> {
        if request.op != OP_APPEND
            || !request.data.is_empty()
            || data.len() > MAX_OP_DATA
            || request.retirement_stage != 0
            || request.retirement_position != 0
        {
            return Err(ObjectError::InvalidArgument(
                "invalid shared append frame".into(),
            ));
        }
        // Complete destructuring and construction make schema additions a compile obligation.
        // Prost encodes the scalar fields; only the existing bytes-field10 boundary is split.
        let LogOpRequest {
            version,
            op,
            volume,
            chunk,
            generation,
            epoch,
            offset,
            length,
            flags,
            data: _,
            attempt_hi,
            attempt_lo,
            published_length,
            initialization_hi,
            initialization_lo,
            storage_hi,
            storage_lo,
            retirement_stage: _,
            retirement_position: _,
        } = request;
        let header = LogOpRequest {
            version,
            op,
            volume,
            chunk,
            generation,
            epoch,
            offset,
            length,
            flags,
            data: Vec::new(),
            attempt_hi: 0,
            attempt_lo: 0,
            published_length: 0,
            initialization_hi: 0,
            initialization_lo: 0,
            storage_hi: 0,
            storage_lo: 0,
            retirement_stage: 0,
            retirement_position: 0,
        };
        let suffix_message = LogOpRequest {
            version: 0,
            op: 0,
            volume: 0,
            chunk: 0,
            generation: 0,
            epoch: 0,
            offset: 0,
            length: 0,
            flags: 0,
            data: Vec::new(),
            attempt_hi,
            attempt_lo,
            published_length,
            initialization_hi,
            initialization_lo,
            storage_hi,
            storage_lo,
            retirement_stage: 0,
            retirement_position: 0,
        };
        let mut prefix = [0; super::wire::HEADER_BYTES + 9 * 12 + 6];
        let mut suffix = [0; 7 * 12];
        let header_len = header.encoded_len();
        let suffix_len = suffix_message.encoded_len();
        let mut prefix_len = super::wire::HEADER_BYTES + header_len;
        if prefix_len + 6 > prefix.len() || suffix_len > suffix.len() {
            return Err(ObjectError::InvalidArgument(
                "shared append metadata exceeds inline capacity".into(),
            ));
        }
        prefix[0] = super::wire::PROTOCOL_STAMP;
        prefix[1] = super::wire::RequestCode::LogOp as u8;
        header
            .encode(&mut &mut prefix[super::wire::HEADER_BYTES..prefix_len])
            .map_err(|error| ObjectError::InvalidArgument(error.to_string()))?;
        suffix_message
            .encode(&mut &mut suffix[..suffix_len])
            .map_err(|error| ObjectError::InvalidArgument(error.to_string()))?;
        if !data.is_empty() {
            prefix[prefix_len] = 0x52;
            prefix_len += 1;
            let mut size = data.len() as u64;
            while size >= 128 {
                prefix[prefix_len] = (size as u8 & 127) | 128;
                prefix_len += 1;
                size >>= 7;
            }
            prefix[prefix_len] = size as u8;
            prefix_len += 1;
        }
        let body = prefix_len
            .checked_sub(super::wire::HEADER_BYTES)
            .and_then(|n| n.checked_add(data.len()))
            .and_then(|n| n.checked_add(suffix_len))
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| {
                ObjectError::InvalidArgument("shared append frame exceeds wire length".into())
            })?;
        prefix[2..6].copy_from_slice(&body.to_be_bytes());
        Ok(Self {
            prefix,
            prefix_len,
            data,
            suffix,
            suffix_len,
        })
    }
    pub(super) fn len(&self) -> usize {
        self.prefix_len + self.data.len() + self.suffix_len
    }
    pub(super) fn write_from(
        &self,
        writer: &mut impl Write,
        position: usize,
        budget: usize,
    ) -> io::Result<usize> {
        let mut skip = position;
        let mut left = budget;
        let mut count = 0;
        let mut slices = [IoSlice::new(&[]); 3];
        for bytes in [
            &self.prefix[..self.prefix_len],
            self.data,
            &self.suffix[..self.suffix_len],
        ] {
            if skip >= bytes.len() {
                skip -= bytes.len();
                continue;
            }
            let size = (bytes.len() - skip).min(left);
            if size == 0 {
                break;
            }
            slices[count] = IoSlice::new(&bytes[skip..skip + size]);
            count += 1;
            left -= size;
            skip = 0;
        }
        writer.write_vectored(&slices[..count])
    }
}

pub(super) enum PendingRequestFrame<'a> {
    Contiguous(Arc<Vec<u8>>),
    Shared(SharedLogAppendRequest<'a>),
    LogControl(LogControlFrame),
}

pub(super) struct LogControlFrame {
    frame: [u8; 256],
    length: usize,
}

impl LogControlFrame {
    pub(super) fn new(request: &LogOpRequest) -> Result<Self, ObjectError> {
        use super::wire::{HEADER_BYTES, PROTOCOL_STAMP, RequestCode};
        let mut frame = [0; 256];
        let payload_len = request.encoded_len();
        if !request.data.is_empty() || payload_len > frame.len() - HEADER_BYTES {
            return Err(ObjectError::InvalidArgument("log control frame exceeds inline capacity".into()));
        }
        let length = HEADER_BYTES + payload_len;
        frame[0] = PROTOCOL_STAMP;
        frame[1] = RequestCode::LogOp as u8;
        frame[2..HEADER_BYTES].copy_from_slice(&(payload_len as u32).to_be_bytes());
        request.encode(&mut &mut frame[HEADER_BYTES..length])
            .map_err(|error| ObjectError::InvalidArgument(error.to_string()))?;
        Ok(Self { frame, length })
    }

    pub(super) fn as_bytes(&self) -> &[u8] {
        &self.frame[..self.length]
    }
}

impl PendingRequestFrame<'_> {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Contiguous(frame) => frame.len(),
            Self::Shared(frame) => frame.len(),
            Self::LogControl(frame) => frame.length,
        }
    }
    pub(super) fn write_from(
        &self,
        writer: &mut impl Write,
        position: usize,
        budget: usize,
    ) -> io::Result<usize> {
        match self {
            Self::Contiguous(frame) => {
                writer.write(&frame[position..frame.len().min(position + budget)])
            }
            Self::Shared(frame) => frame.write_from(writer, position, budget),
            Self::LogControl(frame) => writer.write(&frame.as_bytes()[position..frame.length.min(position + budget)]),
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_log_control_matches_the_existing_frame() {
        use super::super::message::{encode_request, ReplicaRequest};
        for request in [
            LogOpRequest::create_sealed_storage_probe(),
            LogOpRequest::initialize_publication(3, 11, 1, 7, [4; 16])
                .for_storage([5; 16], [4; 16]),
        ] {
            let frame = PendingRequestFrame::LogControl(LogControlFrame::new(&request).unwrap());
            let expected = encode_request(&ReplicaRequest::LogOp(request));
            let mut bytes = Vec::new();
            while bytes.len() < frame.len() {
                let position = bytes.len();
                frame.write_from(&mut bytes, position, 3).unwrap();
            }
            assert_eq!(bytes, expected);
        }
    }
    fn flatten(frame: &SharedLogAppendRequest<'_>) -> Vec<u8> {
        [
            &frame.prefix[..frame.prefix_len],
            frame.data,
            &frame.suffix[..frame.suffix_len],
        ]
        .concat()
    }
    #[test]
    fn split_append_frames_preserve_every_existing_wire_byte() {
        for size in [0, 1, 127, 128, 16383, 16384, MAX_OP_DATA] {
            let data: Arc<[u8]> = (0..size).map(|i| (i % 251) as u8).collect();
            for version in 1..=5 {
                for wide in [false, true] {
                    let value = if wide { u64::MAX } else { 0 };
                    let mut request = LogOpRequest {
                        version,
                        op: OP_APPEND,
                        volume: value,
                        chunk: value,
                        generation: if wide { u32::MAX } else { 0 },
                        epoch: value,
                        offset: value,
                        length: 0,
                        flags: 0,
                        data: Vec::new(),
                        attempt_hi: value,
                        attempt_lo: 0,
                        published_length: value,
                        initialization_hi: 0,
                        initialization_lo: value,
                        storage_hi: value,
                        storage_lo: 0,
                        retirement_stage: 0,
                        retirement_position: 0,
                    };
                    let frame =
                        SharedLogAppendRequest::new(request.clone(), &data).unwrap();
                    request.data = data.to_vec();
                    let expected = super::super::message::encode_request(
                        &super::super::message::ReplicaRequest::LogOp(request),
                    );
                    assert_eq!(
                        flatten(&frame),
                        expected,
                        "size{size} version{version} wide{wide}"
                    );
                    assert_eq!(frame.len(), expected.len());
                    assert!(std::ptr::eq(frame.data, data.as_ref()));
                }
            }
        }
    }
    struct ShortWriter {
        bytes: Vec<u8>,
        limit: usize,
        calls: usize,
    }
    impl Write for ShortWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.write_vectored(&[IoSlice::new(bytes)])
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
        fn write_vectored(&mut self, slices: &[IoSlice<'_>]) -> io::Result<usize> {
            self.calls += 1;
            if self.calls % 4 == 0 {
                return Err(io::ErrorKind::Interrupted.into());
            }
            let mut left = self.limit;
            let before = self.bytes.len();
            for slice in slices {
                let count = slice.len().min(left);
                self.bytes.extend_from_slice(&slice[..count]);
                left -= count;
                if left == 0 {
                    break;
                }
            }
            Ok(self.bytes.len() - before)
        }
    }
    #[test]
    fn segmented_requests_resume_across_every_boundary_and_interrupted_write() {
        let request =
            LogOpRequest::append_published(3, 11, 7, 9, 13, Vec::new(), [3; 16], 4096, [4; 16])
                .for_storage([5; 16], [4; 16]);
        let data: Arc<[u8]> = Arc::from([99; 4096]);
        let frame = SharedLogAppendRequest::new(request, &data).unwrap();
        for limit in [1, 2, 7, 31, 4096, 8192] {
            let mut writer = ShortWriter {
                bytes: Vec::new(),
                limit,
                calls: 0,
            };
            let mut at = 0;
            while at < frame.len() {
                match frame.write_from(&mut writer, at, 64 * 1024) {
                    Ok(n) => {
                        assert!(n > 0);
                        at += n;
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                    Err(e) => panic!("{e}"),
                }
            }
            assert_eq!(writer.bytes, flatten(&frame));
        }
    }
    #[test]
    fn personalized_members_share_one_payload_and_reject_an_owned_second_copy() {
        let data: Arc<[u8]> = Arc::from([7; 4096]);
        let frames: Vec<_> = (1..=3)
            .map(|member| {
                SharedLogAppendRequest::new(
                    LogOpRequest::append_published(
                        3,
                        11,
                        1,
                        2,
                        0,
                        Vec::new(),
                        [8; 16],
                        4096,
                        [member; 16],
                    )
                    .for_storage([member + 3; 16], [member; 16]),
                    &data,
                )
                .unwrap()
            })
            .collect();
        for frame in &frames {
            assert!(std::ptr::eq(frame.data, data.as_ref()));
            assert!(frame.prefix_len + frame.suffix_len < 256);
        }
        assert_ne!(flatten(&frames[0]), flatten(&frames[1]));
        let request = LogOpRequest::append(3, 11, 1, 2, 0, vec![1]);
        assert!(SharedLogAppendRequest::new(request, &data).is_err());
    }
}
