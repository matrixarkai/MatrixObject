// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! How a request reaches the door: over a socket, or into a door served in this process.
//!
//! [`S3Client`](crate::S3Client) speaks the S3 contract and does not care how a request travels.
//! A transport carries one request and returns the door's answer. A transport that cannot get an
//! answer at all returns an error, and the client treats that as an outcome it cannot know: the
//! request may have been served before the connection failed.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

/// One reply from the door.
#[derive(Clone, Debug)]
pub struct Reply {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// Transport-specific evidence returned by the same accepted append operation.
/// The concrete producer defines its validation rules. Presence alone grants no
/// integrity, retention, or disposal authority. It is never serialized on a wire.
pub type AppendObservation = Box<dyn Any + Send + Sync>;

/// A borrowed range of evidence from an accepted append.
#[derive(Clone, Copy)]
pub struct AppendObservationRange<'a> {
    pub observation: &'a (dyn Any + Send + Sync),
    pub offset: u64,
    pub length: u64,
}

impl Reply {
    /// The first header named `name`, matched without regard to case.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(header, _)| header.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

/// The door could not answer: the request may or may not have been served.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransportError(pub String);

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for TransportError {}

impl From<std::io::Error> for TransportError {
    fn from(error: std::io::Error) -> Self {
        TransportError(error.to_string())
    }
}

/// What a transport moved, for callers that account for cost. A transport that sends nothing over
/// a wire (a door in this process) reports zeros.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WireStats {
    /// Bytes written to the wire, request heads included.
    pub bytes_sent: u64,
    /// Bytes read from the wire, reply heads included.
    pub bytes_received: u64,
    /// Connections opened.
    pub connections_opened: u64,
}

/// Carries one request to the door and returns its answer.
///
/// `target` is the path and query as they appear on the wire, percent-encoded. `headers` are the
/// extra headers the client sets; the transport adds the ones its own framing needs.
pub trait Transport: Send + Sync + fmt::Debug {
    /// Fresh validation against producer-specific append evidence. `false` means
    /// unsupported, not verified. An integrity failure must return an error.
    fn verify_append_observation(
        &self,
        _observation: &(dyn Any + Send + Sync),
        _bucket: &str,
        _key: &str,
        _offset: u64,
        _length: u64,
    ) -> Result<bool, TransportError> {
        Ok(false)
    }

    /// Verify a group for one object. Unsupported transports return false;
    /// no result may certify only a subset of the requested group.
    fn verify_append_observations(
        &self,
        _bucket: &str,
        _key: &str,
        _ranges: &[AppendObservationRange<'_>],
    ) -> Result<bool, TransportError> {
        Ok(false)
    }

    fn send(
        &self,
        method: &str,
        target: &str,
        headers: &[(&str, String)],
        body: &[u8],
    ) -> Result<Reply, TransportError>;

    /// Ordinary transports return no additional evidence. Implementations must
    /// not manufacture evidence from a later lookup or repeat the write to get it.
    fn send_with_append_observation(
        &self,
        method: &str,
        target: &str,
        headers: &[(&str, String)],
        body: &[u8],
    ) -> Result<(Reply, Option<AppendObservation>), TransportError> {
        self.send(method, target, headers, body).map(|reply| (reply, None))
    }

    fn wire_stats(&self) -> WireStats {
        WireStats::default()
    }
}

impl<T: Transport + ?Sized> Transport for Arc<T> {
    fn verify_append_observation(
        &self,
        observation: &(dyn Any + Send + Sync),
        bucket: &str,
        key: &str,
        offset: u64,
        length: u64,
    ) -> Result<bool, TransportError> {
        (**self).verify_append_observation(observation, bucket, key, offset, length)
    }

    fn verify_append_observations(
        &self,
        bucket: &str,
        key: &str,
        ranges: &[AppendObservationRange<'_>],
    ) -> Result<bool, TransportError> {
        (**self).verify_append_observations(bucket, key, ranges)
    }

    fn send(
        &self,
        method: &str,
        target: &str,
        headers: &[(&str, String)],
        body: &[u8],
    ) -> Result<Reply, TransportError> {
        (**self).send(method, target, headers, body)
    }

    fn send_with_append_observation(
        &self,
        method: &str,
        target: &str,
        headers: &[(&str, String)],
        body: &[u8],
    ) -> Result<(Reply, Option<AppendObservation>), TransportError> {
        (**self).send_with_append_observation(method, target, headers, body)
    }

    fn wire_stats(&self) -> WireStats {
        (**self).wire_stats()
    }
}
