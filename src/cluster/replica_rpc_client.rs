// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Calling a replica that is in another process.
//!
//! # THE SIGNATURES, AND THE ONE THAT COULD NOT MATCH
//!
//! Three of the four calls here have the same name, the same arguments and the same return
//! type as the method of the same name on [`crate::MatrixReplicaService`]:
//!
//! | this client | the in-process replica |
//! |---|---|
//! | `write_chunk(&mut self, PageId, u64, &[u8]) -> Result<(), ObjectError>` | identical |
//! | `head_chunk(&mut self, &PageId) -> Result<ReplicaHead, ObjectError>` | takes `&self` |
//! | `discard_chunk(&mut self, &PageId, u64, u64) -> Result<(), ObjectError>` | identical |
//! | `read_chunk(&mut self, &PageId, u64, u64) -> Result<ReplicaReadResult, ObjectError>` | takes `&self` |
//!
//! **The reads take `&mut self` here and `&self` there, and that is not a detail that can be
//! polished away.** A read over a socket WRITES: it puts a request frame on the connection
//! before it can read an answer back. The local read borrows immutably because it only looks
//! at a `BTreeMap`. Any attempt to put both behind one trait has to pick one, and picking
//! `&self` means the connection goes behind a lock or a cell, which turns a read into a
//! contended one for no gain at this seam. So this difference is recorded rather than hidden,
//! and [`crate::cluster`] gives the measured size of the surface that would have to cross
//! the same question.
//!
//! # ERRORS ARRIVE AS THE STORE'S OWN
//!
//! A refusal comes back as the [`ObjectError`] variant the replica produced, carrying the
//! replica's message. A caller cannot tell a remote `NotFound` from a local one by its type,
//! which is what lets a quorum read count "this replica does not hold the page" separately
//! from "this replica is broken" without knowing where the replica is.
//!
//! # A TRANSPORT FAILURE IS NOT A STORAGE FAILURE, AND IS NOT CALLED ONE
//!
//! A dead peer, a refused connection and a frame cut in half are reported as
//! [`ObjectError::Corruption`] with the endpoint in the message. That variant is the only
//! one of the four that is not a claim about the store's contents, and saying `NotFound`
//! when a socket died would tell a quorum read that a page is absent when nobody asked
//! anyone.

use std::borrow::Cow;
use std::io::{BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

use crate::cluster::message::{
    check_stamp, decode_failure, encode_request, ReplicaReply, ReplicaRequest,
};
use crate::cluster::wire::{StatusCode, HEADER_BYTES, MAX_PAYLOAD_BYTES};
use crate::{ObjectError, PageId, ReplicaHead, ReplicaReadResult};

/// Appends one pipeline carries.
pub const LOG_PIPELINE_DEPTH: usize = 32;

/// How a client connects and how long it waits.
#[derive(Clone, Debug)]
pub struct ReplicaClientOptions {
    /// Optional preloaded mutual-TLS identity for API connections.
    pub tls: Option<super::ApiTlsConfig>,
    /// Optional absolute deadline shared by connection attempts and wire frames.
    /// Deadline-bound connections require numeric IP endpoints to avoid blocking DNS.
    pub deadline: Option<Instant>,
    pub connect_timeout: Duration,
    /// Deadline for the complete response header and payload.
    pub read_timeout: Duration,
    /// Deadline for writing the complete request frame.
    pub write_timeout: Duration,
    pub max_payload_bytes: usize,
}

impl Default for ReplicaClientOptions {
    fn default() -> Self {
        Self {
            tls: None,
            deadline: None,
            connect_timeout: Duration::from_secs(5),
            read_timeout: Duration::from_secs(30),
            write_timeout: Duration::from_secs(30),
            max_payload_bytes: MAX_PAYLOAD_BYTES,
        }
    }
}

/// One active connection, optionally selected from a fixed chunk catalog.
/// A transport or framing failure closes its connection. A single-endpoint client
/// must be replaced before another call; a catalog can establish another connection.
/// A failed write may have reached the node and is never replayed on uncertainty.
#[derive(Debug)]
pub struct RemoteReplicaClient {
    deadline: Option<Instant>,
    endpoint: String,
    peer: SocketAddr,
    reader: BufReader<super::api_tls::ApiSocket>,
    writer: super::api_tls::ApiSocket,
    max_payload_bytes: usize,
    connection_usable: bool,
    // Learned for this socket; replacement starts with an unknown capability.
    conditional_write_batch: Option<bool>,
    conditional_write_digest_batch: Option<bool>,
    conditional_write_eight: Option<bool>,
    read_batch: Option<bool>,
    digest_batch: Option<bool>,
    last_exchange: Instant,
    read_timeout: Duration,
    write_timeout: Duration,
    catalog: Option<(Vec<String>, ReplicaClientOptions)>,
    group_identity: Option<crate::cluster::ChunkGroupIdentity>,
    catalog_members: Option<std::collections::BTreeMap<String, u64>>,
}

// Owns an exclusive client borrow until its response is consumed or abandoned.
// Abandoning an incomplete response closes the socket before it can be reused.
const INLINE_LOG_REPLY_BYTES: usize = 256;

pub(super) struct PendingReplicaReply<'a> {
    client: &'a mut RemoteReplicaClient,
    code: crate::cluster::wire::RequestCode,
    deadline: Instant,
    absolute_deadline: Option<Instant>,
    request: Option<super::shared_log_append_request::PendingRequestFrame<'a>>,
    request_written: usize,
    header: [u8; HEADER_BYTES],
    header_read: usize,
    payload: Option<(StatusCode, usize)>,
    inline_payload: [u8; INLINE_LOG_REPLY_BYTES],
    large_payload: Vec<u8>,
    payload_read: usize,
    #[cfg(test)]
    receipt_trace: Option<[Option<Instant>; 2]>,
}
impl PendingReplicaReply<'_> {
    #[cfg(test)]
    pub(super) fn trace_receipt(&mut self) {
        self.receipt_trace = Some([None; 2]);
    }

    #[cfg(test)]
    pub(super) fn receipt_milestones(&self) -> Option<(Instant, Instant)> {
        let [Some(sent), Some(first_read)] = self.receipt_trace? else {
            return None;
        };
        Some((sent, first_read))
    }

    pub(super) fn transferred_bytes(&self) -> usize {
        self.request_written + self.header_read + self.payload_read
    }

    pub(super) fn deadline(&self) -> Instant {
        self.deadline
    }

    #[cfg(unix)]
    pub(super) fn readiness(&self) -> (&TcpStream, libc::c_short) {
        (
            self.client.writer.raw(),
            if self.request.is_some() || self.client.writer.wants_write() {
                libc::POLLOUT
            } else {
                libc::POLLIN
            },
        )
    }

    fn send_pending(&mut self) -> Result<bool, ObjectError> {
        let Some(frame) = &self.request else {
            return Ok(true);
        };
        time_left(self.deadline).map_err(|error| {
            transport_error(
                &self.client.endpoint,
                "sending a fan-out request",
                &error.to_string(),
            )
        })?;
        if self.request_written < frame.len() {
            match frame.write_from(&mut self.client.writer, self.request_written, 64 * 1024) {
                Ok(0) => {
                    return Err(transport_error(
                        &self.client.endpoint,
                        "sending a fan-out request",
                        "zero-byte write",
                    ))
                }
                Ok(count) => self.request_written += count,
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                    ) =>
                {
                    return Ok(false)
                }
                Err(error) => {
                    return Err(transport_error(
                        &self.client.endpoint,
                        "sending a fan-out request",
                        &error.to_string(),
                    ))
                }
            }
        }
        if self.request_written != frame.len() {
            return Ok(false);
        }
        match self.client.writer.flush() {
            Ok(()) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) =>
            {
                return Ok(false)
            }
            Err(error) => {
                return Err(transport_error(
                    &self.client.endpoint,
                    "flushing a fan-out request",
                    &error.to_string(),
                ))
            }
        }
        self.request = None;
        #[cfg(test)]
        if let Some([sent, _]) = self.receipt_trace.as_mut() {
            *sent = Some(Instant::now());
        }
        self.deadline = exchange_deadline(self.client.read_timeout, self.absolute_deadline)?;
        Ok(true)
    }
    pub(super) fn poll(&mut self) -> Option<Result<ReplicaReply, ObjectError>> {
        match self.poll_inner() {
            Ok(None) => None,
            Ok(Some(ReplicaReply::NotLeader)) => Some(Err(not_leader())),
            Ok(Some(reply)) => Some(Ok(reply)),
            Err(error) => Some(Err(error)),
        }
    }

    fn poll_inner(&mut self) -> Result<Option<ReplicaReply>, ObjectError> {
        if !self.send_pending()? {
            return Ok(None);
        }
        // Bound each member's work so fragmented or large replies cannot monopolize a sweep.
        let mut budget = 64 * 1024;
        loop {
            time_left(self.deadline).map_err(|error| {
                transport_error(
                    &self.client.endpoint,
                    "collecting a fan-out response",
                    &error.to_string(),
                )
            })?;
            if self.header_read == HEADER_BYTES && self.payload.is_none() {
                let (status, length) = self.client.reply_header(&self.header)?;
                self.payload = Some((status, length));
                if length > self.inline_payload.len() {
                    self.large_payload.resize(length, 0);
                }
            }
            if let Some((status, length)) = self.payload {
                if self.payload_read == length {
                    let payload = if length <= self.inline_payload.len() {
                        &self.inline_payload[..length]
                    } else {
                        &self.large_payload[..]
                    };
                    return self
                        .client
                        .decode_reply(self.code, status, payload)
                        .map(Some);
                }
            }
            if budget == 0 {
                return Ok(None);
            }
            let target = if self.header_read < HEADER_BYTES {
                &mut self.header[self.header_read..]
            } else {
                let (_, length) = self.payload.unwrap();
                if length <= self.inline_payload.len() {
                    &mut self.inline_payload[self.payload_read..length]
                } else {
                    &mut self.large_payload[self.payload_read..]
                }
            };
            let limit = target.len().min(budget);
            match self.client.reader.read(&mut target[..limit]) {
                Ok(0) => {
                    return Err(transport_error(
                        &self.client.endpoint,
                        "collecting a fan-out response",
                        "incomplete frame",
                    ))
                }
                Ok(count) => {
                    #[cfg(test)]
                    if let Some([_, first_read @ None]) = self.receipt_trace.as_mut() {
                        *first_read = Some(Instant::now());
                    }
                    if self.header_read < HEADER_BYTES {
                        self.header_read += count;
                    } else {
                        self.payload_read += count;
                    }
                    budget -= count;
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => return Ok(None),
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => return Ok(None),
                Err(error) => {
                    return Err(transport_error(
                        &self.client.endpoint,
                        "collecting a fan-out response",
                        &error.to_string(),
                    ))
                }
            }
        }
    }

    #[cfg(test)]
    pub(super) fn finish(mut self) -> Result<ReplicaReply, ObjectError> {
        loop {
            if let Some(result) = self.poll() {
                return result;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}
impl Drop for PendingReplicaReply<'_> {
    fn drop(&mut self) {
        self.client.last_exchange = Instant::now();
        if !self.client.connection_usable {
            let _ = self.client.writer.shutdown(Shutdown::Both);
        }
    }
}

impl RemoteReplicaClient {
    pub(super) fn prepare_direct_for_reuse(
        &mut self,
        current: &ReplicaClientOptions,
        next: &ReplicaClientOptions,
    ) -> bool {
        let same_tls = match (&current.tls, &next.tls) {
            (None, None) => true,
            (Some(left), Some(right)) => left.same_configuration(right),
            _ => false,
        };
        if !self.connection_usable
            || !same_tls
            || current.connect_timeout != next.connect_timeout
            || current.read_timeout != next.read_timeout
            || current.write_timeout != next.write_timeout
            || current.max_payload_bytes != next.max_payload_bytes
            || self.idle_too_long(current)
        {
            return false;
        }
        self.deadline = next.deadline;
        true
    }

    /// A node closes a connection that has been idle for its read timeout, and this end
    /// cannot see the close until it reads. A connection idle for as long as that timeout
    /// (at most 5 s) is not reused: the caller opens a new one instead of failing a read
    /// with "incomplete frame".
    fn idle_too_long(&self, options: &ReplicaClientOptions) -> bool {
        self.last_exchange.elapsed() >= options.read_timeout.min(Duration::from_secs(5))
    }

    pub(super) fn prepare_for_reuse(&mut self, options: &ReplicaClientOptions) -> bool {
        let Some((_, current)) = &mut self.catalog else {
            return false;
        };
        let same_tls = match (&current.tls, &options.tls) {
            (None, None) => true,
            (Some(left), Some(right)) => left.same_configuration(right),
            _ => false,
        };
        if !self.connection_usable
            || !same_tls
            || current.connect_timeout != options.connect_timeout
            || current.read_timeout != options.read_timeout
            || current.write_timeout != options.write_timeout
            || current.max_payload_bytes != options.max_payload_bytes
            || self.last_exchange.elapsed() >= current.read_timeout.min(Duration::from_secs(5))
        {
            return false;
        }
        self.deadline = options.deadline;
        current.deadline = options.deadline;
        true
    }

    /// Open a connection to `endpoint` and keep it.
    ///
    /// The connection is held for the life of the client rather than opened per call. That
    /// is partly cost -- a handshake per replica per write is the dominant term in a fan-out
    /// of small writes -- and partly so that a cluster has something an operator can look at:
    /// an established socket with a PID on each end is the observable form of "these
    /// processes are talking to each other".
    pub fn connect(endpoint: &str, options: &ReplicaClientOptions) -> Result<Self, ObjectError> {
        Self::connect_buffered(Cow::Borrowed(endpoint), options, None)
    }

    pub(in crate::cluster) fn connect_for_native_control<'a>(
        endpoint: impl Into<Cow<'a, str>>,
        options: &ReplicaClientOptions,
    ) -> Result<Self, ObjectError> {
        // Staged write and storage control replies are small. Larger reads
        // still work through BufReader's direct-read path.
        Self::connect_buffered(endpoint.into(), options, Some(512))
    }

    fn connect_buffered(
        endpoint: Cow<'_, str>,
        options: &ReplicaClientOptions,
        read_capacity: Option<usize>,
    ) -> Result<Self, ObjectError> {
        let address = if options.deadline.is_some() || options.tls.is_some() {
            endpoint.parse::<SocketAddr>().map_err(|_| {
                ObjectError::InvalidArgument(
                    "deadline-bound connections require a numeric IP endpoint".into(),
                )
            })?
        } else {
            resolve(endpoint.as_ref())?
        };
        let connect_timeout = match options.deadline {
            Some(deadline) => options
                .connect_timeout
                .min(time_left(deadline).map_err(|error| {
                    transport_error(endpoint.as_ref(), "connecting", &error.to_string())
                })?),
            None => options.connect_timeout,
        };
        let handshake_deadline = Instant::now().checked_add(connect_timeout).ok_or_else(|| {
            ObjectError::InvalidArgument("connection timeout exceeds clock range".into())
        })?;
        let stream = TcpStream::connect_timeout(&address, connect_timeout)
            .map_err(|err| transport_error(endpoint.as_ref(), "connecting", &err.to_string()))?;
        let stream = super::api_tls::ApiSocket::client(
            stream,
            address,
            options.tls.as_ref(),
            handshake_deadline,
        )
        .map_err(|err| {
            transport_error(endpoint.as_ref(), "authenticating API connection", &err.to_string())
        })?;
        stream
            .set_read_timeout(Some(options.read_timeout))
            .map_err(|err| transport_error(endpoint.as_ref(), "setting a read timeout", &err.to_string()))?;
        stream
            .set_write_timeout(Some(options.write_timeout))
            .map_err(|err| {
                transport_error(endpoint.as_ref(), "setting a write timeout", &err.to_string())
            })?;
        let _ = stream.set_nodelay(true);
        let writer = stream
            .try_clone()
            .map_err(|err| transport_error(endpoint.as_ref(), "duplicating the socket", &err.to_string()))?;
        Ok(Self {
            deadline: options.deadline,
            endpoint: endpoint.into_owned(),
            peer: address,
            reader: match read_capacity {
                Some(capacity) => BufReader::with_capacity(capacity, stream),
                None => BufReader::new(stream),
            },
            writer,
            max_payload_bytes: options.max_payload_bytes,
            connection_usable: true,
            conditional_write_batch: None,
            conditional_write_digest_batch: None,
            conditional_write_eight: None,
            read_batch: None,
            digest_batch: None,
            last_exchange: Instant::now(),
            read_timeout: options.read_timeout,
            write_timeout: options.write_timeout,
            catalog: None,
            group_identity: None,
            catalog_members: None,
        })
    }

    // Star membership stays bound to its initially resolved socket. This runs
    // only before a later operation, never as a retry of the failed request.
    pub(super) fn reconnect_standalone_if_failed(
        &mut self,
        options: &ReplicaClientOptions,
    ) -> Result<(), ObjectError> {
        if self.connection_usable {
            return Ok(());
        }
        if self.catalog.is_some() || self.group_identity.is_some() {
            return Err(ObjectError::InvalidArgument(
                "standalone reconnect cannot replace a verified catalog".into(),
            ));
        }
        let mut next = Self::connect(&self.peer.to_string(), options)?;
        next.endpoint = self.endpoint.clone();
        *self = next;
        Ok(())
    }

    /// Whether a later standalone operation must replace this socket before use.
    pub(super) fn needs_standalone_reconnect(&self) -> bool {
        !self.connection_usable && self.catalog.is_none() && self.group_identity.is_none()
    }

    pub(super) fn reusable_standalone_socket(&self) -> bool {
        self.connection_usable && self.writer.peer_has_closed().is_ok_and(|closed| !closed)
    }

    /// Connect to a fixed catalog of one through seven chunk API IP sockets.
    /// Only typed pre-admission refusals allow a mutation to move between voters.
    /// Reads may also move after transport failure. Each call visits the catalog once.
    /// Every endpoint must belong to the same configured Raft group.
    /// Connections idle for the smaller of five seconds and the response timeout
    /// are replaced before sending a new request, with voter identity rechecked.
    pub fn connect_catalog(
        endpoints: &[String],
        options: &ReplicaClientOptions,
    ) -> Result<Self, ObjectError> {
        Self::connect_catalog_bounded(endpoints, options, 7)
    }
    fn connect_catalog_bounded(
        endpoints: &[String],
        options: &ReplicaClientOptions,
        bound: usize,
    ) -> Result<Self, ObjectError> {
        if endpoints.is_empty() || endpoints.len() > bound {
            return Err(ObjectError::InvalidArgument(format!(
                "chunk catalog requires one through {bound} endpoints"
            )));
        }
        let mut unique = std::collections::BTreeSet::new();
        let mut canonical = Vec::with_capacity(endpoints.len());
        for value in endpoints {
            if value.len() > 128 {
                return Err(ObjectError::InvalidArgument(
                    "chunk endpoint exceeds size bound".into(),
                ));
            }
            let address = value.parse::<SocketAddr>().map_err(|_| {
                ObjectError::InvalidArgument("chunk catalog endpoints must be IP sockets".into())
            })?;
            let address = match address {
                SocketAddr::V6(v) => v
                    .ip()
                    .to_ipv4_mapped()
                    .map(|ip| SocketAddr::new(ip.into(), v.port()))
                    .unwrap_or(address),
                _ => address,
            };
            if address.port() == 0
                || address.ip().is_unspecified()
                || address.ip().is_multicast()
                || !unique.insert(address)
            {
                return Err(ObjectError::InvalidArgument(
                    "chunk catalog endpoints must be valid and distinct".into(),
                ));
            }
            canonical.push(address.to_string());
        }
        let mut last = None;
        for endpoint in &canonical {
            match Self::connect(endpoint, options) {
                Ok(mut client) => {
                    client.catalog = Some((canonical, options.clone()));
                    return Ok(client);
                }
                Err(error) => last = Some(error),
            }
        }
        Err(last.unwrap())
    }

    /// Connect to a Raft group, checking its ID before any data request.
    /// Every subsequent connection must match the initial voter's full configuration.
    /// This guards configuration errors, not malicious servers; transport authentication is separate.
    pub fn connect_raft_catalog(
        endpoints: &[String],
        group_id: u64,
        options: &ReplicaClientOptions,
    ) -> Result<Self, ObjectError> {
        Self::connect_raft_catalog_bounded(endpoints, group_id, options, 7)
    }
    fn connect_raft_catalog_bounded(
        endpoints: &[String],
        group_id: u64,
        options: &ReplicaClientOptions,
        bound: usize,
    ) -> Result<Self, ObjectError> {
        if group_id == 0 {
            return Err(ObjectError::InvalidArgument(
                "chunk group ID must be nonzero".into(),
            ));
        }
        let mut client = Self::connect_catalog_bounded(endpoints, options, bound)?;
        let catalog = client.catalog.as_ref().unwrap().0.clone();
        let identity = loop {
            match client.chunk_group_identity() {
                Ok(identity) => break identity,
                Err(error) if !client.connection_usable => {
                    // No application request has been sent on this connection.
                    // Try only the remaining catalog endpoints, never replay a write.
                    let next = catalog.iter().position(|e| e == client.endpoint()).unwrap() + 1;
                    if next == catalog.len() {
                        return Err(error);
                    }
                    client = Self::connect_catalog_bounded(&catalog[next..], options, bound)?;
                    client.catalog = Some((catalog.clone(), options.clone()));
                }
                Err(error) => return Err(error),
            }
        };
        if identity.group_id != group_id {
            return Err(ObjectError::PreconditionFailed(
                "chunk group ID does not match catalog".into(),
            ));
        }
        client.group_identity = Some(identity);
        Ok(client)
    }

    /// Connect against an operator- or metadata-supplied complete configuration.
    /// Unlike discovery by numeric ID, this also checks the very first connection's membership.
    pub fn connect_verified_raft_catalog(
        endpoints: &[String],
        expected: &crate::cluster::ChunkGroupIdentity,
        options: &ReplicaClientOptions,
    ) -> Result<Self, ObjectError> {
        expected.validate()?;
        let client = Self::connect_raft_catalog(endpoints, expected.group_id, options)?;
        if !expected.same_group(
            client
                .group_identity
                .as_ref()
                .expect("Raft catalog has an identity"),
        ) {
            return Err(ObjectError::PreconditionFailed(
                "initial chunk voter configuration does not match catalog".into(),
            ));
        }
        Ok(client)
    }

    /// Connect only to voters selected by a quorum-confirmed metadata route.
    /// A new metadata route is needed when a later operation outlives this configuration.
    #[cfg(feature = "meta-server")]
    pub fn connect_routed_raft_catalog(
        route: &crate::cluster::ChunkGroupRoute,
        options: &ReplicaClientOptions,
    ) -> Result<Self, ObjectError> {
        if route.standalone_star_route()?.is_some() {
            return Err(ObjectError::InvalidArgument(
                "standalone star route is not a Raft catalog".into(),
            ));
        }
        let active = route.active_members()?;
        let endpoints: Vec<_> = active
            .iter()
            .map(|(endpoint, _)| endpoint.clone())
            .collect();
        let members: std::collections::BTreeMap<_, _> = active.into_iter().collect();
        let expected = route.group.as_ref().unwrap().identity.as_ref().unwrap();
        let mut client =
            Self::connect_raft_catalog_bounded(&endpoints, expected.group_id, options, 14)?;
        let actual = client.group_identity.as_ref().unwrap();
        if !expected.same_group(actual) || members.get(client.endpoint()) != Some(&actual.node_id) {
            return Err(ObjectError::PreconditionFailed(
                "chunk route socket identity mismatch".into(),
            ));
        }
        client.catalog_members = Some(members);
        Ok(client)
    }

    /// Describe the currently connected voter without a read barrier or leader redirection.
    pub fn chunk_group_identity(
        &mut self,
    ) -> Result<crate::cluster::ChunkGroupIdentity, ObjectError> {
        match self.call_one(&ReplicaRequest::GroupIdentity)? {
            ReplicaReply::GroupIdentity(identity) => Ok(identity),
            _ => Err(ObjectError::Corruption(
                "missing chunk group identity".into(),
            )),
        }
    }

    /// The currently selected endpoint; catalogs use canonical IP sockets.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// This end of the connection.
    pub fn local_addr(&self) -> Result<SocketAddr, ObjectError> {
        self.writer.local_addr().map_err(|err| {
            transport_error(
                &self.endpoint,
                "reading the local address",
                &err.to_string(),
            )
        })
    }

    /// The replica's end of the connection.
    pub fn peer_addr(&self) -> Result<SocketAddr, ObjectError> {
        self.writer.peer_addr().map_err(|err| {
            transport_error(&self.endpoint, "reading the peer address", &err.to_string())
        })
    }

    /// Atomically require the current page sequence, or absence when it is zero.
    /// An uncertain response must not be automatically replayed.
    pub fn write_chunk_if_sequence(
        &mut self,
        page_id: PageId,
        offset: u64,
        data: &[u8],
        expected_sequence: u64,
    ) -> Result<(), ObjectError> {
        match self.call(ReplicaRequest::WriteChunkIfSequence {
            page_id,
            offset,
            data: data.to_vec(),
            expected_sequence,
        })? {
            ReplicaReply::Applied => Ok(()),
            other => Err(unexpected_reply("a conditional chunk write", &other)),
        }
    }

    /// Return the applied range digest in the write acknowledgment. An older
    /// replica explicitly rejects the new verb before admitting a mutation;
    /// only that refusal permits the separate write and digest path.
    pub fn write_chunk_if_sequence_with_digest(
        &mut self,
        page_id: PageId,
        offset: u64,
        data: &[u8],
        expected_sequence: u64,
    ) -> Result<(u64, u64, [u8; 32]), ObjectError> {
        if data.len() > 1024 * 1024 {
            return Err(ObjectError::InvalidArgument(
                "write digest range exceeds one MiB".into(),
            ));
        }
        match self.call(ReplicaRequest::WriteChunkIfSequenceDigest {
            page_id: page_id.clone(),
            offset,
            data: data.to_vec(),
            expected_sequence,
        }) {
            Ok(ReplicaReply::Digest {
                write_sequence,
                length,
                sha256,
            }) => Ok((write_sequence, length, sha256)),
            Err(ObjectError::PreconditionFailed(message))
                if message.starts_with("the replica does not implement this request:") =>
            {
                self.write_chunk_if_sequence(page_id.clone(), offset, data, expected_sequence)?;
                match self.digest_chunk(&page_id, offset, data.len() as u64) {
                    Ok(digest) => Ok(digest),
                    Err(_) => {
                        let read = self.read_chunk(&page_id, offset, data.len() as u64)?;
                        let mut sha256 = [0u8; 32];
                        sha256.copy_from_slice(
                            ring::digest::digest(&ring::digest::SHA256, &read.data).as_ref(),
                        );
                        Ok((read.write_sequence, read.data.len() as u64, sha256))
                    }
                }
            }
            Ok(other) => Err(unexpected_reply("a conditional write digest", &other)),
            Err(error) => Err(error),
        }
    }

    /// Use bounded consensus batches for small independent pages. The first
    /// nonempty batch both discovers support and follows leader routing, avoiding
    /// a capability round trip and a separate first-page round trip. A typed
    /// unknown-request refusal proves that no batch mutation was admitted and is
    /// the only condition that permits the older per-page pipeline.
    pub fn write_chunks_if_sequence_pipelined(
        &mut self,
        writes: &[(PageId, u64, &[u8], u64)],
    ) -> Result<(), ObjectError> {
        if writes.len() > 8 {
            return Err(ObjectError::InvalidArgument(
                "write batch exceeds eight pages".into(),
            ));
        }
        if writes.is_empty() {
            return Ok(());
        }
        // Larger pages keep one mutation per consensus turn. Preparing several
        // large candidate states together can delay Raft traffic long enough
        // to trigger an election under load.
        if writes.len() > 1
            && writes.iter().all(|(_, _, data, _)| data.len() <= 64 * 1024)
            && self.conditional_write_batch != Some(false)
        {
            let mut written = 0;
            while written < writes.len() {
                let remaining = &writes[written..];
                let limit = if self.conditional_write_eight == Some(false) {
                    4
                } else {
                    8
                };
                let batch = &remaining[..remaining.len().min(limit)];
                if batch.len() == 1 {
                    let (page, offset, data, sequence) = &batch[0];
                    self.write_chunk_if_sequence(page.clone(), *offset, data, *sequence)?;
                    return Ok(());
                }
                let request = ReplicaRequest::WriteChunkBatchIfSequence {
                    writes: batch
                        .iter()
                        .map(|(page, offset, data, sequence)| {
                            crate::cluster::message::ConditionalChunkWrite {
                                page_id: page.clone(),
                                offset: *offset,
                                data: data.to_vec(),
                                expected_sequence: *sequence,
                            }
                        })
                        .collect(),
                };
                if request.encode_payload().len() > self.max_payload_bytes {
                    return self.write_chunks_individually_pipelined(remaining);
                }
                match self.call(request) {
                    Ok(ReplicaReply::Applied) => {
                        self.conditional_write_batch = Some(true);
                        if batch.len() > 4 {
                            self.conditional_write_eight = Some(true);
                        }
                        written += batch.len();
                    }
                    Err(ObjectError::InvalidArgument(message))
                        if batch.len() > 4 && message == "invalid conditional write batch" =>
                    {
                        self.conditional_write_eight = Some(false);
                    }
                    Err(ObjectError::PreconditionFailed(message))
                        if message.starts_with("the replica does not implement this request:") =>
                    {
                        self.conditional_write_batch = Some(false);
                        return self.write_chunks_individually_pipelined(remaining);
                    }
                    Ok(other) => {
                        return Err(unexpected_reply("a conditional chunk write batch", &other))
                    }
                    Err(error) => return Err(error),
                }
            }
            return Ok(());
        }
        self.write_chunks_individually_pipelined(writes)
    }

    /// Apply up to eight independent writes and return their ordered digests.
    /// Small pages use bounded groups of eight so an upgraded replica can return
    /// the committed digest outcomes in the write acknowledgment itself. Only a
    /// typed unknown-request refusal can select the older write-then-verify path;
    /// an uncertain batch is never replayed.
    pub fn write_chunks_if_sequence_with_digests(
        &mut self,
        writes: &[(PageId, u64, &[u8], u64)],
    ) -> Result<Vec<(u64, u64, [u8; 32])>, ObjectError> {
        if writes.len() > 8 {
            return Err(ObjectError::InvalidArgument(
                "write digest batch exceeds eight pages".into(),
            ));
        }
        let Some((page, offset, data, sequence)) = writes.first() else {
            return Ok(Vec::new());
        };
        if writes.len() == 1 {
            return self
                .write_chunk_if_sequence_with_digest(page.clone(), *offset, data, *sequence)
                .map(|digest| vec![digest]);
        }

        let mut completed = 0;
        let mut digests = Vec::with_capacity(writes.len());
        if writes.iter().all(|(_, _, data, _)| data.len() <= 64 * 1024)
            && self.conditional_write_digest_batch != Some(false)
        {
            while completed < writes.len() {
                let remaining = &writes[completed..];
                let limit = if self.conditional_write_eight == Some(false) {
                    4
                } else {
                    8
                };
                let batch = &remaining[..remaining.len().min(limit)];
                if batch.len() == 1 {
                    let (page, offset, data, sequence) = &batch[0];
                    digests.push(self.write_chunk_if_sequence_with_digest(
                        page.clone(),
                        *offset,
                        data,
                        *sequence,
                    )?);
                    completed += 1;
                    continue;
                }
                let request = ReplicaRequest::WriteChunkBatchIfSequenceDigest {
                    writes: batch
                        .iter()
                        .map(|(page, offset, data, sequence)| {
                            crate::cluster::message::ConditionalChunkWrite {
                                page_id: page.clone(),
                                offset: *offset,
                                data: data.to_vec(),
                                expected_sequence: *sequence,
                            }
                        })
                        .collect(),
                };
                if request.encode_payload().len() > self.max_payload_bytes {
                    break;
                }
                match self.call(request) {
                    Ok(ReplicaReply::Digests(batch_digests))
                        if batch_digests.len() == batch.len() =>
                    {
                        self.conditional_write_digest_batch = Some(true);
                        if batch.len() > 4 {
                            self.conditional_write_eight = Some(true);
                        }
                        digests.extend(batch_digests);
                        completed += batch.len();
                    }
                    Ok(ReplicaReply::Digests(_)) => {
                        return Err(ObjectError::Corruption(
                            "conditional write digest batch reply count mismatch".into(),
                        ));
                    }
                    Err(ObjectError::PreconditionFailed(message))
                        if message.starts_with("the replica does not implement this request:") =>
                    {
                        self.conditional_write_digest_batch = Some(false);
                        break;
                    }
                    Ok(other) => {
                        return Err(unexpected_reply("a conditional write digest batch", &other));
                    }
                    Err(ObjectError::InvalidArgument(message))
                        if batch.len() > 4 && message == "invalid conditional write batch" =>
                    {
                        self.conditional_write_eight = Some(false);
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        if completed == writes.len() {
            return Ok(digests);
        }

        let remaining = &writes[completed..];
        self.write_chunks_if_sequence_pipelined(remaining)?;
        let pages: Vec<_> = remaining
            .iter()
            .map(|(page, offset, data, _)| (page.clone(), *offset, data.len() as u64))
            .collect();
        match self.digest_chunks_pipelined(&pages) {
            Ok(remaining_digests) => digests.extend(remaining_digests),
            Err(_) => {
                for read in self.read_chunks_pipelined(&pages)? {
                    let mut sha256 = [0u8; 32];
                    sha256.copy_from_slice(
                        ring::digest::digest(&ring::digest::SHA256, &read.data).as_ref(),
                    );
                    digests.push((read.write_sequence, read.data.len() as u64, sha256));
                }
            }
        }
        Ok(digests)
    }

    /// Confirm the first scalar write through leader routing, then put the
    /// remaining independent frames on that connection before waiting for their
    /// ordered replies. An incomplete exchange retires the socket and is never
    /// replayed.
    fn write_chunks_individually_pipelined(
        &mut self,
        writes: &[(PageId, u64, &[u8], u64)],
    ) -> Result<(), ObjectError> {
        let Some((page, offset, data, sequence)) = writes.first() else {
            return Ok(());
        };
        self.write_chunk_if_sequence(page.clone(), *offset, data, *sequence)?;
        if writes.len() == 1 {
            return Ok(());
        }
        self.connection_usable = false;
        let result = (|| {
            for (page, offset, data, sequence) in &writes[1..] {
                self.send_request(&ReplicaRequest::WriteChunkIfSequence {
                    page_id: page.clone(),
                    offset: *offset,
                    data: data.to_vec(),
                    expected_sequence: *sequence,
                })?;
            }
            for _ in &writes[1..] {
                match self.read_reply(
                    crate::cluster::wire::RequestCode::WriteChunkIfSequence,
                    exchange_deadline(self.read_timeout, self.deadline)?,
                )? {
                    ReplicaReply::Applied => {}
                    ReplicaReply::NotLeader => return Err(not_leader()),
                    other => return Err(unexpected_reply("a conditional chunk write", &other)),
                }
            }
            Ok(())
        })();
        self.last_exchange = Instant::now();
        if result.is_ok() {
            self.connection_usable = true;
        } else {
            let _ = self.writer.shutdown(Shutdown::Both);
        }
        result
    }

    pub fn write_chunk(
        &mut self,
        page_id: PageId,
        offset: u64,
        data: &[u8],
    ) -> Result<(), ObjectError> {
        match self.call(ReplicaRequest::WriteChunk {
            page_id,
            offset,
            data: data.to_vec(),
        })? {
            ReplicaReply::Applied => Ok(()),
            other => Err(unexpected_reply("a chunk write", &other)),
        }
    }

    pub fn read_chunk(
        &mut self,
        page_id: &PageId,
        offset: u64,
        length: u64,
    ) -> Result<ReplicaReadResult, ObjectError> {
        match self.call(ReplicaRequest::ReadChunk {
            page_id: page_id.clone(),
            offset,
            length,
        })? {
            ReplicaReply::Read(read) => Ok(read),
            other => Err(unexpected_reply("a chunk read", &other)),
        }
    }

    /// Return a bounded range digest after a confirmed Raft read.
    pub fn digest_chunk(
        &mut self,
        page_id: &PageId,
        offset: u64,
        length: u64,
    ) -> Result<(u64, u64, [u8; 32]), ObjectError> {
        match self.call(ReplicaRequest::DigestChunk {
            page_id: page_id.clone(),
            offset,
            length,
        })? {
            ReplicaReply::Digest {
                write_sequence,
                length,
                sha256,
            } => Ok((write_sequence, length, sha256)),
            other => Err(unexpected_reply("a chunk digest", &other)),
        }
    }

    fn try_digest_batch(
        &mut self,
        pages: &[(PageId, u64, u64)],
    ) -> Result<Option<Vec<(u64, u64, [u8; 32])>>, ObjectError> {
        if pages.iter().any(|(_, _, length)| *length > 1024 * 1024) {
            return Err(ObjectError::InvalidArgument(
                "digest range exceeds one MiB".into(),
            ));
        }
        if pages.len() <= 1 || self.digest_batch == Some(false) {
            return Ok(None);
        }
        match self.call(ReplicaRequest::DigestChunkBatch {
            reads: pages.to_vec(),
        }) {
            Ok(ReplicaReply::Digests(digests)) if digests.len() == pages.len() => {
                self.digest_batch = Some(true);
                Ok(Some(digests))
            }
            Ok(ReplicaReply::Digests(_)) => Err(ObjectError::Corruption(
                "digest batch reply count differs from request".into(),
            )),
            Err(ObjectError::PreconditionFailed(message))
                if message.starts_with("the replica does not implement this request:") =>
            {
                self.digest_batch = Some(false);
                Ok(None)
            }
            Ok(other) => Err(unexpected_reply("a chunk digest batch", &other)),
            Err(error) => Err(error),
        }
    }

    /// Probe up to eight staged pages on one group, retaining missing-page results.
    /// Present pages use one batch; missing pages and older servers use scalar probes.
    /// An incomplete batch retires the socket before retrying read-only probes.
    pub fn probe_chunk_digests_pipelined(
        &mut self,
        pages: &[(PageId, u64, u64)],
    ) -> Result<Vec<Option<(u64, u64, [u8; 32])>>, ObjectError> {
        if pages.len() > 8 {
            return Err(ObjectError::InvalidArgument(
                "digest probe exceeds eight pages".into(),
            ));
        }
        let Some((page, offset, length)) = pages.first() else {
            return Ok(Vec::new());
        };
        match self.try_digest_batch(pages) {
            Ok(Some(digests)) => return Ok(digests.into_iter().map(Some).collect()),
            Ok(None) | Err(ObjectError::NotFound(_)) => {}
            Err(error) => return Err(error),
        }
        let first = match self.digest_chunk(page, *offset, *length) {
            Ok(digest) => Some(digest),
            Err(ObjectError::NotFound(_)) => None,
            Err(error) => return Err(error),
        };
        let mut digests = vec![first];
        if pages.len() == 1 {
            return Ok(digests);
        }
        self.connection_usable = false;
        let result = (|| {
            for (page, offset, length) in &pages[1..] {
                self.send_request(&ReplicaRequest::DigestChunk {
                    page_id: page.clone(),
                    offset: *offset,
                    length: *length,
                })?;
            }
            let mut remaining = Vec::with_capacity(pages.len() - 1);
            for _ in &pages[1..] {
                let digest = match self.read_reply(
                    crate::cluster::wire::RequestCode::DigestChunk,
                    exchange_deadline(self.read_timeout, self.deadline)?,
                ) {
                    Ok(ReplicaReply::Digest {
                        write_sequence,
                        length,
                        sha256,
                    }) => Some((write_sequence, length, sha256)),
                    Err(ObjectError::NotFound(_)) => None,
                    Ok(ReplicaReply::NotLeader) => return Err(not_leader()),
                    Ok(other) => return Err(unexpected_reply("a chunk digest", &other)),
                    Err(error) => return Err(error),
                };
                self.connection_usable = false;
                remaining.push(digest);
            }
            Ok(remaining)
        })();
        self.last_exchange = Instant::now();
        if let Ok(remaining) = result {
            self.connection_usable = true;
            digests.extend(remaining);
            return Ok(digests);
        }
        self.connection_usable = false;
        let _ = self.writer.shutdown(Shutdown::Both);
        for (page, offset, length) in &pages[1..] {
            digests.push(match self.digest_chunk(page, *offset, *length) {
                Ok(digest) => Some(digest),
                Err(ObjectError::NotFound(_)) => None,
                Err(error) => return Err(error),
            });
        }
        Ok(digests)
    }

    /// Use one digest batch when supported, otherwise pipeline scalar requests.
    /// A failed batch retires the socket so callers can read back full bytes.
    pub fn digest_chunks_pipelined(
        &mut self,
        pages: &[(PageId, u64, u64)],
    ) -> Result<Vec<(u64, u64, [u8; 32])>, ObjectError> {
        if pages.len() > 8 {
            return Err(ObjectError::InvalidArgument(
                "digest batch exceeds eight pages".into(),
            ));
        }
        let Some((first_page, first_offset, first_length)) = pages.first() else {
            return Ok(Vec::new());
        };
        if let Some(digests) = self.try_digest_batch(pages)? {
            return Ok(digests);
        }
        let first = self.digest_chunk(first_page, *first_offset, *first_length)?;
        if pages.len() == 1 {
            return Ok(vec![first]);
        }
        self.connection_usable = false;
        let result = (|| {
            for (page_id, offset, length) in &pages[1..] {
                self.send_request(&ReplicaRequest::DigestChunk {
                    page_id: page_id.clone(),
                    offset: *offset,
                    length: *length,
                })?;
            }
            let mut digests = Vec::with_capacity(pages.len());
            digests.push(first);
            for _ in &pages[1..] {
                match self.read_reply(
                    crate::cluster::wire::RequestCode::DigestChunk,
                    exchange_deadline(self.read_timeout, self.deadline)?,
                )? {
                    ReplicaReply::Digest {
                        write_sequence,
                        length,
                        sha256,
                    } => {
                        digests.push((write_sequence, length, sha256));
                    }
                    ReplicaReply::NotLeader => return Err(not_leader()),
                    other => return Err(unexpected_reply("a chunk digest", &other)),
                }
                self.connection_usable = false;
            }
            Ok(digests)
        })();
        self.last_exchange = Instant::now();
        if result.is_ok() {
            self.connection_usable = true;
        } else {
            self.connection_usable = false;
            let _ = self.writer.shutdown(Shutdown::Both);
        }
        result
    }

    /// Read up to eight pages over one established connection. A partial batch
    /// retires the socket and retries only pages without complete replies.
    pub fn read_chunks_pipelined(
        &mut self,
        pages: &[(PageId, u64, u64)],
    ) -> Result<Vec<ReplicaReadResult>, ObjectError> {
        if pages.len() > 8 {
            return Err(ObjectError::InvalidArgument(
                "read batch exceeds eight pages".into(),
            ));
        }
        if pages.is_empty() {
            return Ok(Vec::new());
        }
        if pages.len() == 1 {
            return self
                .read_chunk(&pages[0].0, pages[0].1, pages[0].2)
                .map(|read| vec![read]);
        }
        let total = pages.iter().try_fold(0usize, |sum, (_, _, length)| {
            usize::try_from(*length)
                .ok()
                .and_then(|length| sum.checked_add(length))
        });
        if pages.iter().all(|(_, _, length)| *length <= 64 * 1024)
            && total.is_some_and(|total| total.saturating_add(1024) <= self.max_payload_bytes)
            && self.read_batch != Some(false)
        {
            match self.call(ReplicaRequest::ReadChunkBatch {
                reads: pages.to_vec(),
            }) {
                Ok(ReplicaReply::Reads(reads)) if reads.len() == pages.len() => {
                    self.read_batch = Some(true);
                    return Ok(reads);
                }
                Ok(ReplicaReply::Reads(_)) => {
                    return Err(ObjectError::Corruption(
                        "read batch reply count differs from request".into(),
                    ));
                }
                Err(ObjectError::PreconditionFailed(message))
                    if message.starts_with("the replica does not implement this request:") =>
                {
                    self.read_batch = Some(false);
                }
                Ok(other) => return Err(unexpected_reply("a chunk read batch", &other)),
                Err(error) => return Err(error),
            }
        }
        let mut reads = Vec::with_capacity(pages.len());
        if self.connection_usable {
            self.connection_usable = false;
            let result = (|| {
                for (page_id, offset, length) in pages {
                    self.send_request(&ReplicaRequest::ReadChunk {
                        page_id: page_id.clone(),
                        offset: *offset,
                        length: *length,
                    })?;
                }
                for _ in pages {
                    match self.read_reply(
                        crate::cluster::wire::RequestCode::ReadChunk,
                        exchange_deadline(self.read_timeout, self.deadline)?,
                    )? {
                        ReplicaReply::Read(read) => reads.push(read),
                        ReplicaReply::NotLeader => return Err(not_leader()),
                        other => return Err(unexpected_reply("a chunk read", &other)),
                    }
                    self.connection_usable = false;
                }
                Ok(())
            })();
            self.last_exchange = Instant::now();
            if result.is_ok() {
                self.connection_usable = true;
                return Ok(reads);
            }
            self.connection_usable = false;
            let _ = self.writer.shutdown(Shutdown::Both);
        }
        for (page_id, offset, length) in &pages[reads.len()..] {
            reads.push(self.read_chunk(page_id, *offset, *length)?);
        }
        Ok(reads)
    }

    /// Read bounded raw bytes at a complete page-state checksum, including discarded bytes.
    pub fn read_chunk_state_range(
        &mut self,
        page_id: &PageId,
        expected_state_checksum: &str,
        offset: u64,
        length: u64,
    ) -> Result<super::state_transfer::ChunkStateRange, ObjectError> {
        super::state_transfer::validate_request(expected_state_checksum, offset, length)?;
        match self.call(ReplicaRequest::ReadChunkStateRange {
            page_id: page_id.clone(),
            expected_state_checksum: expected_state_checksum.into(),
            offset,
            length,
        })? {
            ReplicaReply::StateRange(value) => {
                if value.offset != offset
                    || value.state_checksum != expected_state_checksum
                    || value.data.len() as u64
                        != length.min(value.data_length.saturating_sub(offset))
                {
                    return Err(ObjectError::Corruption(
                        "page state range differs from request".into(),
                    ));
                }
                Ok(value)
            }
            other => Err(unexpected_reply("a page state range", &other)),
        }
    }

    /// Assemble one validated page state through bounded, checksum-fenced ranges.
    /// Derived redundancy is omitted and may be rebuilt when installing the state.
    /// Concurrent page changes refuse the transfer rather than mixing versions.
    pub fn read_chunk_state(&mut self, page_id: &PageId) -> Result<crate::PageState, ObjectError> {
        let head = self.head_chunk(page_id)?;
        self.read_chunk_state_at(page_id, &head)
    }

    pub(super) fn read_chunk_state_at(
        &mut self,
        page_id: &PageId,
        head: &ReplicaHead,
    ) -> Result<crate::PageState, ObjectError> {
        let length = self
            .max_payload_bytes
            .saturating_sub(super::state_transfer::RANGE_OVERHEAD)
            .min(super::state_transfer::MAX_STATE_RANGE_BYTES) as u64;
        if length == 0 {
            return Err(ObjectError::InvalidArgument(
                "frame limit cannot hold a state range".into(),
            ));
        }
        let mut data = Vec::new();
        let mut total = None;
        loop {
            let value = self.read_chunk_state_range(
                page_id,
                &head.state_checksum,
                data.len() as u64,
                length,
            )?;
            if let Some(total) = total {
                if total != value.data_length {
                    return Err(ObjectError::Corruption(
                        "page state length changed during transfer".into(),
                    ));
                }
            } else {
                data.try_reserve_exact(value.data_length as usize)
                    .map_err(|_| {
                        ObjectError::PreconditionFailed("cannot reserve page state buffer".into())
                    })?;
                total = Some(value.data_length);
            }
            data.extend_from_slice(&value.data);
            if data.len() as u64 == value.data_length {
                break;
            }
        }
        let state = crate::PageState {
            logical_length: head.logical_length,
            write_sequence: head.write_sequence,
            checksum_fnv1a64: crate::fnv1a64(&data),
            data: std::sync::Arc::new(data),
            ec_parity_fragment: None,
            ec_fragment_digests: None,
            discarded_ranges: head.discarded_ranges.clone(),
        };
        crate::validate_chunk_state(&state)?;
        if state.checksum() != head.checksum
            || crate::chunk_state_handoff_checksum(page_id, &state, &state.checksum())
                != head.state_checksum
        {
            return Err(ObjectError::Corruption(
                "transferred page state checksum mismatch".into(),
            ));
        }
        Ok(state)
    }

    /// Execute one staged installation command without replaying uncertain writes.
    pub fn stage_chunk_state(
        &mut self,
        request: super::state_install::StateInstall,
    ) -> Result<(), ObjectError> {
        self.call_state_install(&ReplicaRequest::StateInstall(request))
    }

    fn call_state_install(&mut self, request: &ReplicaRequest) -> Result<(), ObjectError> {
        let ReplicaRequest::StateInstall(command) = request else {
            unreachable!("staged installation requires an install request")
        };
        command.validate()?;
        match self.call_ref(request)? {
            ReplicaReply::Applied => Ok(()),
            other => Err(unexpected_reply(
                "a state installation acknowledgement",
                &other,
            )),
        }
    }

    pub(super) fn append_staged_chunk_state(
        &mut self,
        token: &str,
        payload: &[u8],
        frame_data_limit: usize,
    ) -> Result<(), ObjectError> {
        let mut request = ReplicaRequest::StateInstall(
            super::state_install::StateInstall::command(2, token.into()),
        );
        for (index, data) in payload.chunks(frame_data_limit).enumerate() {
            let ReplicaRequest::StateInstall(append) = &mut request else {
                unreachable!()
            };
            append.offset = (index * frame_data_limit) as u64;
            append.data.clear();
            append.data.extend_from_slice(data);
            self.call_state_install(&request)?;
        }
        Ok(())
    }

    /// Install validated page state on a standalone node using a caller-unique token.
    /// Empty destination means absence. An error may leave a stage or a committed
    /// installation; inspect the destination before deciding how to recover.
    /// Never automatically retries commands or falls back to unconditional writes.
    pub fn install_chunk_state(
        &mut self,
        page: &PageId,
        state: &crate::PageState,
        expected: Option<&str>,
        token: &str,
    ) -> Result<(), ObjectError> {
        crate::validate_chunk_state(state)?;
        let checksum = state.checksum();
        let head = ReplicaHead {
            logical_length: state.logical_length,
            write_sequence: state.write_sequence,
            checksum: checksum.clone(),
            state_checksum: crate::chunk_state_handoff_checksum(page, state, &checksum),
            discarded_ranges: state.discarded_ranges.clone(),
        };
        let size = self
            .max_payload_bytes
            .saturating_sub(512)
            .min(super::state_transfer::MAX_STATE_RANGE_BYTES);
        if size == 0 {
            return Err(ObjectError::InvalidArgument(
                "frame limit cannot hold install data".into(),
            ));
        }
        self.stage_chunk_state(super::state_install::StateInstall::begin(
            token.into(),
            page,
            expected,
            &head,
            state.data.len() as u64,
        ))?;
        self.append_staged_chunk_state(token, &state.data, size)?;
        self.stage_chunk_state(super::state_install::StateInstall::command(3, token.into()))
    }

    pub fn chunk_membership(
        &mut self,
        request: super::MembershipRequest,
    ) -> Result<super::MembershipStatus, ObjectError> {
        request.validate()?;
        if let Some(identity) = &self.group_identity {
            if identity.version != 2 || identity.bootstrap_id != request.bootstrap_id {
                return Err(ObjectError::PreconditionFailed(
                    "membership request does not match trusted group".into(),
                ));
            }
        }
        match self.call(ReplicaRequest::Membership(request))? {
            ReplicaReply::Membership(status) => {
                if let Some(identity) = &self.group_identity {
                    status.validate_inventory(&identity.voters)?;
                }
                Ok(status)
            }
            reply => Err(unexpected_reply("chunk membership", &reply)),
        }
    }
    pub fn head_chunk(&mut self, page_id: &PageId) -> Result<ReplicaHead, ObjectError> {
        match self.call(ReplicaRequest::HeadChunk {
            page_id: page_id.clone(),
        })? {
            ReplicaReply::Head(head) => Ok(head),
            other => Err(unexpected_reply("a chunk head", &other)),
        }
    }

    pub fn head_chunks(
        &mut self,
        pages: &[PageId],
    ) -> Result<Vec<Option<ReplicaHead>>, ObjectError> {
        if pages.is_empty() || pages.len() > 8 {
            return Err(ObjectError::InvalidArgument(
                "page head batch must contain between one and eight pages".into(),
            ));
        }
        let mut distinct = std::collections::BTreeSet::new();
        if pages.iter().any(|page| !distinct.insert(page.clone())) {
            return Err(ObjectError::InvalidArgument(
                "page head batch repeats a page".into(),
            ));
        }
        match self.call(ReplicaRequest::HeadChunkBatch {
            pages: pages.to_vec(),
        })? {
            ReplicaReply::Heads(heads) if heads.len() == pages.len() => Ok(heads),
            ReplicaReply::Heads(_) => Err(ObjectError::Corruption(
                "page head batch reply count differs from request".into(),
            )),
            other => Err(unexpected_reply("page heads", &other)),
        }
    }

    /// Discard only at the expected existing page sequence. Uncertain replies are not retried.
    pub fn discard_chunk_if_sequence(
        &mut self,
        page_id: &PageId,
        offset: u64,
        length: u64,
        expected_sequence: u64,
    ) -> Result<(), ObjectError> {
        if expected_sequence == 0 || expected_sequence == u64::MAX {
            return Err(ObjectError::PreconditionFailed(
                "conditional discard requires a nonexhausted existing sequence".into(),
            ));
        }
        match self.call(ReplicaRequest::DiscardChunkIfSequence {
            page_id: page_id.clone(),
            offset,
            length,
            expected_sequence,
        })? {
            ReplicaReply::Applied => Ok(()),
            other => Err(unexpected_reply("a conditional chunk discard", &other)),
        }
    }

    pub fn discard_chunk(
        &mut self,
        page_id: &PageId,
        offset: u64,
        length: u64,
    ) -> Result<(), ObjectError> {
        match self.call(ReplicaRequest::DiscardChunk {
            page_id: page_id.clone(),
            offset,
            length,
        })? {
            ReplicaReply::Applied => Ok(()),
            other => Err(unexpected_reply("a chunk discard", &other)),
        }
    }

    /// Read at most `limit` page identities and sequences after an exclusive cursor.
    /// Old servers refuse this new verb; no older frame layout has changed.
    /// Multiple batches are a live traversal, not a snapshot: fence writers before readmission.
    pub fn page_inventory(
        &mut self,
        after: Option<&PageId>,
        limit: u64,
    ) -> Result<crate::cluster::message::PageInventory, ObjectError> {
        crate::cluster::message::check_inventory_limit(limit)?;
        match self.call(ReplicaRequest::PageInventory {
            after: after.cloned(),
            limit,
        })? {
            ReplicaReply::PageInventory(batch) => {
                if batch.entries.len() as u64 > limit
                    || (batch.has_more && batch.entries.len() as u64 != limit)
                    || after.is_some_and(|cursor| {
                        batch.entries.first().is_some_and(|(id, _)| id <= cursor)
                    })
                {
                    return Err(ObjectError::Corruption(
                        "page inventory does not respect the requested cursor or limit".into(),
                    ));
                }
                Ok(batch)
            }
            other => Err(unexpected_reply("a page inventory", &other)),
        }
    }

    /// Ask whether the replica is answering, and how many pages it holds.
    pub fn ping(&mut self) -> Result<u64, ObjectError> {
        match self.call(ReplicaRequest::Ping)? {
            ReplicaReply::Pong { page_count } => Ok(page_count),
            other => Err(unexpected_reply("a ping", &other)),
        }
    }

    /// Inspect bounded standalone journal progress without reading payloads.
    pub fn journal_status(
        &mut self,
    ) -> Result<super::replica_journal_control::ReplicaJournalStatus, ObjectError> {
        self.journal_control(
            super::replica_journal_control::ReplicaJournalControl::STATUS,
            1,
        )
    }
    /// Start a checkpoint after prior mutations have synchronized. A busy checkpoint
    /// is refused; after success, poll status until the returned epoch is published.
    /// Use `checkpoint_is_published` to verify both epoch and journal identity.
    /// Quiesce writers when a checkpoint must cover an entire measured interval.
    pub fn checkpoint_journal(
        &mut self,
    ) -> Result<super::replica_journal_control::ReplicaJournalStatus, ObjectError> {
        self.journal_control(
            super::replica_journal_control::ReplicaJournalControl::CHECKPOINT,
            1,
        )
    }
    /// Observe retirement debt as well as checkpoint progress. Requires a version-2 node.
    pub fn journal_maintenance_status(
        &mut self,
    ) -> Result<super::replica_journal_control::ReplicaJournalStatus, ObjectError> {
        self.journal_control(
            super::replica_journal_control::ReplicaJournalControl::STATUS,
            2,
        )
    }
    /// Start a checkpoint and request version-2 progress for a complete maintenance barrier.
    pub fn checkpoint_journal_with_maintenance(
        &mut self,
    ) -> Result<super::replica_journal_control::ReplicaJournalStatus, ObjectError> {
        self.journal_control(
            super::replica_journal_control::ReplicaJournalControl::CHECKPOINT,
            2,
        )
    }
    /// Observe confirmed record traffic and maintenance progress on a version-3 node.
    /// Segmented journals have per-open counters; legacy journals return no counters.
    /// Quiesce writes and finish maintenance before measuring a complete interval.
    pub fn journal_write_statistics(
        &mut self,
    ) -> Result<super::replica_journal_control::ReplicaJournalStatus, ObjectError> {
        self.journal_control(
            super::replica_journal_control::ReplicaJournalControl::STATUS,
            3,
        )
    }
    /// Start a checkpoint and return version-3 progress and per-open write counters.
    pub fn checkpoint_journal_with_write_statistics(
        &mut self,
    ) -> Result<super::replica_journal_control::ReplicaJournalStatus, ObjectError> {
        self.journal_control(
            super::replica_journal_control::ReplicaJournalControl::CHECKPOINT,
            3,
        )
    }
    fn journal_control(
        &mut self,
        action: u32,
        version: u32,
    ) -> Result<super::replica_journal_control::ReplicaJournalStatus, ObjectError> {
        let request =
            ReplicaRequest::JournalControl(super::replica_journal_control::ReplicaJournalControl {
                version,
                action,
            });
        // Maintenance is local to the connected replica; never route it to a voter.
        match self.call_one(&request)? {
            ReplicaReply::JournalStatus(status) if status.version == version => Ok(status),
            other => Err(unexpected_reply("standalone journal status", &other)),
        }
    }

    /// Close a namespace or retire a subset of its pinned immutable pages.
    /// Inspect the fence after an uncertain reply before attempting another transition.
    pub fn fence_namespace(
        &mut self,
        fence: crate::chunk_namespace_fence::NamespaceFence,
    ) -> Result<crate::chunk_namespace_fence::NamespaceFence, ObjectError> {
        fence.validate()?;
        let request = ReplicaRequest::FenceNamespace(fence);
        let ReplicaRequest::FenceNamespace(expected) = &request else {
            unreachable!()
        };
        match self.call_ref(&request)? {
            ReplicaReply::NamespaceFence(actual) if &actual == expected => Ok(actual),
            _ => Err(ObjectError::Corruption(
                "namespace fence reply differs from requested closure".into(),
            )),
        }
    }

    pub fn read_namespace_fence(
        &mut self,
        namespace: &crate::ChunkId,
    ) -> Result<crate::chunk_namespace_fence::NamespaceFence, ObjectError> {
        match self.call(ReplicaRequest::ReadNamespaceFence {
            namespace: namespace.clone(),
        })? {
            ReplicaReply::NamespaceFence(actual) if actual.namespace()? == *namespace => Ok(actual),
            _ => Err(ObjectError::Corruption(
                "namespace fence reply names another namespace".into(),
            )),
        }
    }

    /// One log chunk operation on this node. A node that does not know the verb answers
    /// `LogCallError::NotSpoken`, which proves nothing was applied.
    pub fn log_call(
        &mut self,
        op: super::log_op::LogOpRequest,
    ) -> Result<super::log_op::LogOpReply, super::chunk_log::LogCallError> {
        use super::chunk_log::LogCallError;
        match self.call(ReplicaRequest::LogOp(op)) {
            Ok(ReplicaReply::LogOp(reply)) => Ok(reply),
            Ok(other) => Err(LogCallError::Refused(unexpected_reply(
                "a log chunk operation",
                &other,
            ))),
            Err(error) => Err(LogCallError::from_object(error, !self.connection_usable)),
        }
    }

    pub fn log_tail(
        &mut self,
        volume: u64,
        chunk: u64,
        generation: u32,
    ) -> Result<super::log_op::LogOpReply, super::chunk_log::LogCallError> {
        self.log_call(super::log_op::LogOpRequest::tail(volume, chunk, generation))
    }

    /// Verify a previously applied retirement through the authenticated replica API.
    pub fn log_retirement_status(
        &mut self,
        volume: u64,
        chunk: u64,
        generation: u32,
        epoch: u64,
        incarnation: [u8; 16],
        initialization: [u8; 16],
    ) -> Result<(), super::chunk_log::LogCallError> {
        let reply = self.log_call(super::log_op::LogOpRequest::retirement_status(
            volume, chunk, generation, epoch, incarnation, initialization,
        ))?;
        if !reply.retirement_confirmed || reply.storage_incarnation() != Some(incarnation) {
            return Err(super::chunk_log::LogCallError::Refused(ObjectError::Corruption(
                "replica did not confirm the exact durable retirement".into(),
            )));
        }
        Ok(())
    }

    /// Ask an authenticated replica to confirm and apply one native retirement.
    pub fn retire_native_allocation(
        &mut self,
        stage_id: u64,
        check: &super::native_object_commands::NativeRetirementCheck,
    ) -> Result<(), super::chunk_log::LogCallError> {
        use super::chunk_log::LogCallError;
        use super::log_op::{LogOpRequest, OP_RETIREMENT_APPLY};

        let invalid = || LogCallError::Refused(ObjectError::InvalidArgument(
            "native retirement lacks a physical replica identity".into(),
        ));
        let member = check.member.as_ref().ok_or_else(invalid)?;
        let root = member.storage_incarnation.as_slice().try_into().map_err(|_| invalid())?;
        let initialization = member.initialization.as_slice().try_into().map_err(|_| invalid())?;
        let (volume, chunk) = crate::object_manifest::chunk_identity_of_index(check.allocation_id);
        let mut request = LogOpRequest::retirement_status(
            volume, chunk, check.chunk_generation, check.writer_epoch, root, initialization,
        );
        request.op = OP_RETIREMENT_APPLY;
        request.retirement_stage = stage_id;
        request.retirement_position = check.retirement_position;
        let reply = self.log_call(request)?;
        if !reply.retirement_confirmed || reply.storage_incarnation() != Some(root) {
            return Err(LogCallError::Refused(ObjectError::Corruption(
                "replica did not confirm the applied retirement".into(),
            )));
        }
        Ok(())
    }

    /// Observe one durable record. A missing record does not fence a concurrent append.
    pub fn log_identity(&mut self, volume: u64, chunk: u64, generation: u32, offset: u64)
        -> Result<super::log_op::LogOpReply, super::chunk_log::LogCallError> {
        self.log_call(super::log_op::LogOpRequest::identity(volume, chunk, generation, offset))
    }

    pub fn log_read(
        &mut self,
        volume: u64,
        chunk: u64,
        generation: u32,
        offset: u64,
        length: u32,
    ) -> Result<super::log_op::LogOpReply, super::chunk_log::LogCallError> {
        self.log_call(super::log_op::LogOpRequest::read(
            volume, chunk, generation, offset, length,
        ))
    }

    pub fn log_seal(
        &mut self,
        volume: u64,
        chunk: u64,
        generation: u32,
        epoch: u64,
        with_sha256: bool,
    ) -> Result<super::log_op::LogOpReply, super::chunk_log::LogCallError> {
        self.log_call(super::log_op::LogOpRequest::seal(
            volume,
            chunk,
            generation,
            epoch,
            with_sha256,
        ))
    }

    pub fn log_truncate(
        &mut self,
        volume: u64,
        chunk: u64,
        generation: u32,
        epoch: u64,
        length: u64,
    ) -> Result<super::log_op::LogOpReply, super::chunk_log::LogCallError> {
        self.log_call(super::log_op::LogOpRequest::truncate(
            volume, chunk, generation, epoch, length,
        ))
    }

    /// Send up to [`LOG_PIPELINE_DEPTH`] appends back to back on this connection and collect
    /// one result per request, in order. The node acknowledges by contiguous length, so the
    /// order the records are applied in does not change what each reply says.
    ///
    /// The first request goes alone: it discovers whether the node speaks log chunks at all,
    /// so an older node costs one exchange and nothing else was sent. A refusal of one
    /// request (a stale epoch, a sealed chunk) leaves the connection usable and the rest still
    /// get their own answers; a transport failure ends the batch, and every request it did not
    /// get an answer for reports `LogCallError::Transport` (the bytes may or may not have
    /// landed: the caller learns where by asking for the tail on a new connection).
    pub fn log_append_pipelined(
        &mut self,
        ops: &[super::log_op::LogOpRequest],
    ) -> Vec<Result<super::log_op::LogOpReply, super::chunk_log::LogCallError>> {
        use super::chunk_log::LogCallError;
        let refuse = |message: &str| -> Vec<Result<super::log_op::LogOpReply, LogCallError>> {
            ops.iter()
                .map(|_| {
                    Err(LogCallError::Refused(ObjectError::InvalidArgument(
                        message.into(),
                    )))
                })
                .collect()
        };
        if ops.len() > LOG_PIPELINE_DEPTH {
            return refuse("a log append pipeline is bounded");
        }
        if ops.iter().any(|op| op.op != super::log_op::OP_APPEND) {
            return refuse("a log append pipeline carries appends only");
        }
        if ops.iter().any(|op| {
            prost::Message::encoded_len(op) > self.max_payload_bytes
        }) {
            return refuse("a log append exceeds the payload bound");
        }
        let Some(first) = ops.first() else {
            return Vec::new();
        };
        let mut results = Vec::with_capacity(ops.len());
        results.push(self.log_call(first.clone()));
        let stop = |error: &LogCallError| {
            matches!(error, LogCallError::NotSpoken | LogCallError::Transport(_))
        };
        if let Some(Err(error)) = results.first() {
            if stop(error) {
                let error = error.clone();
                results.extend(ops[1..].iter().map(|_| Err(error.clone())));
                return results;
            }
        }
        if ops.len() == 1 {
            return results;
        }
        self.connection_usable = false;
        let mut sent = 1;
        let mut failure: Option<LogCallError> = None;
        for op in &ops[1..] {
            if let Err(error) = self.send_request(&ReplicaRequest::LogOp(op.clone())) {
                failure = Some(LogCallError::Transport(error));
                break;
            }
            sent += 1;
        }
        for _ in 1..sent {
            if failure.is_some() {
                break;
            }
            // A status error is fully read and leaves the socket usable; a transport failure
            // does not, so the flag tells the two apart.
            self.connection_usable = false;
            match exchange_deadline(self.read_timeout, self.deadline).and_then(|deadline| {
                self.read_reply(crate::cluster::wire::RequestCode::LogOp, deadline)
            }) {
                Ok(ReplicaReply::LogOp(reply)) => results.push(Ok(reply)),
                Ok(other) => {
                    failure = Some(LogCallError::Refused(unexpected_reply(
                        "a log append",
                        &other,
                    )));
                    self.connection_usable = false;
                }
                Err(error) => {
                    let error = LogCallError::from_object(error, !self.connection_usable);
                    if matches!(error, LogCallError::Transport(_)) {
                        failure = Some(error);
                    } else {
                        results.push(Err(error));
                    }
                }
            }
        }
        let failure = failure.or_else(|| {
            (sent < ops.len()).then(|| {
                LogCallError::Transport(transport_error(
                    &self.endpoint,
                    "pipelining log appends",
                    "a request was not sent",
                ))
            })
        });
        if let Some(error) = failure {
            let _ = self.writer.shutdown(Shutdown::Both);
            self.connection_usable = false;
            while results.len() < ops.len() {
                results.push(Err(error.clone()));
            }
        } else {
            self.connection_usable = true;
        }
        self.last_exchange = Instant::now();
        results
    }

    /// Execute one native log operation on this replica. The caller owns quorum policy.
    pub fn log_operation(
        &mut self,
        operation: super::log_op::LogOpRequest,
    ) -> Result<super::log_op::LogOpReply, ObjectError> {
        operation.validate()?;
        match self.call(ReplicaRequest::LogOp(operation))? {
            ReplicaReply::LogOp(value) => Ok(value),
            other => Err(unexpected_reply("a native log operation", &other)),
        }
    }

    fn call(&mut self, request: ReplicaRequest) -> Result<ReplicaReply, ObjectError> {
        self.call_ref(&request)
    }

    fn call_ref(&mut self, request: &ReplicaRequest) -> Result<ReplicaReply, ObjectError> {
        let Some((endpoints, options)) = self.catalog.clone() else {
            return match self.call_one(&request) {
                Ok(ReplicaReply::NotLeader) => Err(not_leader()),
                other => other,
            };
        };
        // Retire an idle socket before any bytes of the next request are sent.
        // This is connection maintenance, never a retry of an uncertain mutation.
        if self.last_exchange.elapsed() >= options.read_timeout.min(Duration::from_secs(5)) {
            self.connection_usable = false;
            let _ = self.writer.shutdown(Shutdown::Both);
        }
        let start = endpoints
            .iter()
            .position(|e| e == &self.endpoint)
            .unwrap_or(0);
        let start = (start + usize::from(!self.connection_usable)) % endpoints.len();
        let read_only = matches!(
            request,
            ReplicaRequest::Ping
                | ReplicaRequest::ReadNamespaceFence { .. }
                | ReplicaRequest::ReadChunk { .. }
                | ReplicaRequest::ReadChunkBatch { .. }
                | ReplicaRequest::DigestChunk { .. }
                | ReplicaRequest::DigestChunkBatch { .. }
                | ReplicaRequest::ReadChunkStateRange { .. }
                | ReplicaRequest::HeadChunk { .. }
                | ReplicaRequest::HeadChunkBatch { .. }
                | ReplicaRequest::PageInventory { .. }
        ) || matches!(&request, ReplicaRequest::Membership(command) if command.is_read());
        let mut last = not_leader();
        let mut retry_delay = Duration::from_millis(25);
        // A mutation with a caller deadline may wait for an election only after
        // every voter has explicitly refused admission. An uncertain exchange
        // is never replayed.
        let retry_until = if read_only {
            Some(options.deadline.unwrap_or_else(|| {
                Instant::now() + options.read_timeout.min(Duration::from_secs(1))
            }))
        } else {
            options.deadline
        };
        loop {
            let mut refusals = 0;
            let mut unreachable = 0;
            for offset in 0..endpoints.len() {
                let endpoint = &endpoints[(start + offset) % endpoints.len()];
                if !self.connection_usable || self.endpoint != *endpoint {
                    match Self::connect(endpoint, &options) {
                        Ok(mut next) => {
                            if let Some(expected) = &self.group_identity {
                                let actual = match next.chunk_group_identity() {
                                    Ok(identity) => identity,
                                    Err(error) if !next.connection_usable => {
                                        last = error;
                                        unreachable += 1;
                                        continue;
                                    }
                                    Err(error) => return Err(error),
                                };
                                if !expected.same_group(&actual) {
                                    return Err(ObjectError::PreconditionFailed(
                                        "chunk voter configuration does not match catalog".into(),
                                    ));
                                }
                                if self.catalog_members.as_ref().is_some_and(|members| {
                                    members.get(endpoint) != Some(&actual.node_id)
                                }) {
                                    return Err(ObjectError::PreconditionFailed(
                                        "chunk route socket identity mismatch".into(),
                                    ));
                                }
                                next.group_identity = Some(expected.clone());
                            }
                            next.catalog_members = self.catalog_members.clone();
                            next.catalog = Some((endpoints.clone(), options.clone()));
                            *self = next;
                        }
                        Err(error) => {
                            last = error;
                            unreachable += 1;
                            continue;
                        }
                    }
                }
                match self.call_one(&request) {
                    Ok(ReplicaReply::NotLeader) => {
                        last = not_leader();
                        refusals += 1;
                    }
                    Ok(reply) => return Ok(reply),
                    Err(error) => {
                        // A decoded server refusal is authoritative. A transport failure
                        // after sending a mutation is uncertain, so neither is replayed.
                        if self.connection_usable || !read_only {
                            return Err(error);
                        }
                        last = error;
                        unreachable += 1;
                    }
                }
            }
            // Reads can wait through voter restarts. Uncertain mutations cannot.
            let retryable = refusals == endpoints.len()
                || (read_only && refusals + unreachable == endpoints.len());
            if !retryable
                || !retry_until.is_some_and(|deadline| {
                    deadline.saturating_duration_since(Instant::now()) > retry_delay
                })
            {
                break;
            }
            std::thread::sleep(retry_delay);
            retry_delay = (retry_delay * 2).min(Duration::from_millis(250));
        }
        Err(last)
    }

    fn call_one(&mut self, request: &ReplicaRequest) -> Result<ReplicaReply, ObjectError> {
        if !self.connection_usable {
            return Err(transport_error(
                &self.endpoint,
                "reusing a failed connection",
                "reconnect before sending another request",
            ));
        }
        // A failed exchange can leave an unknown number of bytes in either direction.
        // Only a completely decoded reply makes this connection reusable.
        self.connection_usable = false;
        let result = self.exchange(request);
        self.last_exchange = Instant::now();
        if !self.connection_usable {
            let _ = self.writer.shutdown(Shutdown::Both);
        }
        result
    }

    #[cfg(test)]
    fn begin_standalone(
        &mut self,
        request: &ReplicaRequest,
    ) -> Result<PendingReplicaReply<'_>, ObjectError> {
        let mut pending =
            self.begin_encoded(request.code(), std::sync::Arc::new(encode_request(request)))?;
        pending.send_pending()?;
        Ok(pending)
    }

    // Every member shares one immutable frame and advances without blocking siblings.
    #[cfg(test)]
    pub(super) fn begin_encoded(
        &mut self,
        code: crate::cluster::wire::RequestCode,
        frame: std::sync::Arc<Vec<u8>>,
    ) -> Result<PendingReplicaReply<'_>, ObjectError> {
        self.begin_encoded_before(code, frame, None)
    }

    pub(super) fn begin_encoded_before(
        &mut self,
        code: crate::cluster::wire::RequestCode,
        frame: std::sync::Arc<Vec<u8>>,
        operation_deadline: Option<Instant>,
    ) -> Result<PendingReplicaReply<'_>, ObjectError> {
        self.begin_request_frame(
            code,
            super::shared_log_append_request::PendingRequestFrame::Contiguous(frame),
            operation_deadline,
        )
    }
    pub(super) fn begin_shared_log_before<'a>(
        &'a mut self,
        frame: super::shared_log_append_request::SharedLogAppendRequest<'a>,
        operation_deadline: Option<Instant>,
    ) -> Result<PendingReplicaReply<'a>, ObjectError> {
        self.begin_request_frame(
            crate::cluster::wire::RequestCode::LogOp,
            super::shared_log_append_request::PendingRequestFrame::Shared(frame),
            operation_deadline,
        )
    }
    pub(super) fn begin_log_control(
        &mut self,
        request: &super::log_op::LogOpRequest,
    ) -> Result<PendingReplicaReply<'_>, ObjectError> {
        use super::shared_log_append_request::{LogControlFrame, PendingRequestFrame};
        self.begin_request_frame(
            crate::cluster::wire::RequestCode::LogOp,
            PendingRequestFrame::LogControl(LogControlFrame::new(request)?),
            None,
        )
    }
    fn begin_request_frame<'a>(
        &'a mut self,
        code: crate::cluster::wire::RequestCode,
        frame: super::shared_log_append_request::PendingRequestFrame<'a>,
        operation_deadline: Option<Instant>,
    ) -> Result<PendingReplicaReply<'a>, ObjectError> {
        if self.catalog.is_some() || !self.connection_usable {
            return Err(transport_error(
                &self.endpoint,
                "starting fan-out",
                "connection is unavailable or uses a catalog",
            ));
        }
        let absolute_deadline = earliest_deadline(self.deadline, operation_deadline);
        let deadline = exchange_deadline(self.write_timeout, absolute_deadline)?;
        self.connection_usable = false;
        if let Err(error) = self.writer.set_nonblocking(true) {
            let _ = self.writer.shutdown(Shutdown::Both);
            return Err(transport_error(
                &self.endpoint,
                "starting fan-out",
                &error.to_string(),
            ));
        }
        Ok(PendingReplicaReply {
            client: self,
            code,
            deadline,
            absolute_deadline,
            request: Some(frame),
            request_written: 0,
            header: [0; HEADER_BYTES],
            header_read: 0,
            payload: None,
            inline_payload: [0; INLINE_LOG_REPLY_BYTES],
            large_payload: Vec::new(),
            payload_read: 0,
            #[cfg(test)]
            receipt_trace: None,
        })
    }

    fn exchange(&mut self, request: &ReplicaRequest) -> Result<ReplicaReply, ObjectError> {
        self.send_request(request)?;
        self.read_reply(
            request.code(),
            exchange_deadline(self.read_timeout, self.deadline)?,
        )
    }

    fn send_request(&mut self, request: &ReplicaRequest) -> Result<(), ObjectError> {
        // Consecutive fan-out requests can share the nonblocking socket mode.
        self.writer.set_nonblocking(false).map_err(|err| {
            transport_error(&self.endpoint, "entering blocking request mode", &err.to_string())
        })?;
        match request {
            ReplicaRequest::LogOp(op) if op.data.is_empty() => {
                let frame = super::shared_log_append_request::LogControlFrame::new(op)?;
                self.send_request_bytes(frame.as_bytes())
            }
            _ => self.send_request_bytes(&encode_request(request)),
        }
    }

    fn send_request_bytes(&mut self, frame: &[u8]) -> Result<(), ObjectError> {
        write_before(
            &mut self.writer,
            frame,
            exchange_deadline(self.write_timeout, self.deadline)?,
        )
        .map_err(|err| transport_error(&self.endpoint, "sending a request", &err.to_string()))?;
        Ok(())
    }

    fn read_reply(
        &mut self,
        code: crate::cluster::wire::RequestCode,
        deadline: Instant,
    ) -> Result<ReplicaReply, ObjectError> {
        let mut header = [0u8; HEADER_BYTES];
        read_before(&mut self.reader, &mut header, deadline).map_err(|err| {
            transport_error(
                &self.endpoint,
                "reading a response header",
                &err.to_string(),
            )
        })?;
        let (status, payload_len) = self.reply_header(&header)?;
        if code == crate::cluster::wire::RequestCode::LogOp && payload_len <= INLINE_LOG_REPLY_BYTES {
            let mut buffer = [0; INLINE_LOG_REPLY_BYTES];
            let payload = &mut buffer[..payload_len];
            self.read_reply_payload(payload, deadline)?;
            return self.decode_reply(code, status, payload);
        }
        let mut payload = vec![0u8; payload_len];
        self.read_reply_payload(&mut payload, deadline)?;
        self.decode_reply_owned(code, status, payload)
    }

    fn read_reply_payload(&mut self, payload: &mut [u8], deadline: Instant) -> Result<(), ObjectError> {
        read_before(&mut self.reader, payload, deadline).map_err(|err| {
            transport_error(
                &self.endpoint,
                "reading a response payload",
                &err.to_string(),
            )
        })
    }

    fn reply_header(
        &self,
        header: &[u8; HEADER_BYTES],
    ) -> Result<(StatusCode, usize), ObjectError> {
        check_stamp(header[0])?;
        let status = StatusCode::from_u8(header[1]).ok_or_else(|| {
            ObjectError::Corruption(format!(
                "the replica at {} answered with status {}, which this build does not know",
                self.endpoint, header[1]
            ))
        })?;
        let payload_len = u32::from_be_bytes([header[2], header[3], header[4], header[5]]) as usize;
        if payload_len > self.max_payload_bytes {
            return Err(ObjectError::Corruption(format!(
                "the replica at {} declared a {payload_len}-byte response, past the \
                 {}-byte bound",
                self.endpoint, self.max_payload_bytes
            )));
        }
        Ok((status, payload_len))
    }

    fn decode_reply_owned(
        &mut self,
        code: crate::cluster::wire::RequestCode,
        status: StatusCode,
        payload: Vec<u8>,
    ) -> Result<ReplicaReply, ObjectError> {
        if status == StatusCode::Ok {
            let reply = ReplicaReply::decode_owned(code, payload)?;
            self.connection_usable = true;
            return Ok(reply);
        }
        self.decode_reply(code, status, &payload)
    }

    fn decode_reply(
        &mut self,
        code: crate::cluster::wire::RequestCode,
        status: StatusCode,
        payload: &[u8],
    ) -> Result<ReplicaReply, ObjectError> {
        if status == StatusCode::NotLeader {
            if !payload.is_empty() {
                return Err(ObjectError::Corruption(
                    "not-leader response must have an empty payload".into(),
                ));
            }
            self.connection_usable = true;
            return Ok(ReplicaReply::NotLeader);
        }
        if status == StatusCode::Ok {
            let reply = ReplicaReply::decode(code, payload)?;
            self.connection_usable = true;
            return Ok(reply);
        }
        let message = decode_failure(payload)?;
        self.connection_usable = true;
        Err(status.into_error(message))
    }
}

fn resolve(endpoint: &str) -> Result<SocketAddr, ObjectError> {
    let mut addresses = endpoint.to_socket_addrs().map_err(|err| {
        ObjectError::InvalidArgument(format!(
            "the replica endpoint {endpoint:?} could not be resolved: {err}"
        ))
    })?;
    addresses.next().ok_or_else(|| {
        ObjectError::InvalidArgument(format!(
            "the replica endpoint {endpoint:?} resolved to no address at all"
        ))
    })
}

/// A failure of the connection rather than of the store.
///
/// Always `Corruption`, and the endpoint and the step are in the message. A quorum read
/// counts `NotFound` as "the page is not here" and everything else as "this replica did not
/// answer", so putting a transport failure under any other variant would be a claim about
/// data that nobody looked at.
fn transport_error(endpoint: &str, doing: &str, detail: &str) -> ObjectError {
    ObjectError::Corruption(format!(
        "the replica at {endpoint} failed while {doing}: {detail}"
    ))
}

fn unexpected_reply(asked: &str, got: &ReplicaReply) -> ObjectError {
    ObjectError::Corruption(format!(
        "{asked} was answered with {got:?}, which does not belong to that request"
    ))
}

fn earliest_deadline(left: Option<Instant>, right: Option<Instant>) -> Option<Instant> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (Some(deadline), None) | (None, Some(deadline)) => Some(deadline),
        (None, None) => None,
    }
}

fn exchange_deadline(timeout: Duration, absolute: Option<Instant>) -> Result<Instant, ObjectError> {
    Instant::now()
        .checked_add(timeout)
        .map(|deadline| absolute.map_or(deadline, |limit| limit.min(deadline)))
        .ok_or_else(|| ObjectError::InvalidArgument("replica timeout exceeds clock range".into()))
}
fn time_left(deadline: Instant) -> std::io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::TimedOut, "replica frame deadline"))
}
fn read_before(
    reader: &mut BufReader<super::api_tls::ApiSocket>,
    mut bytes: &mut [u8],
    deadline: Instant,
) -> std::io::Result<()> {
    while !bytes.is_empty() {
        let remaining = time_left(deadline)?;
        // BufReader returns buffered bytes before it attempts another socket read.
        if reader.buffer().is_empty() {
            reader.get_ref().set_read_timeout(Some(remaining))?;
        }
        let count = match reader.read(bytes) {
            Ok(count) => count,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) =>
            {
                continue
            }
            Err(error) => return Err(error),
        };
        if count == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "incomplete replica frame",
            ));
        }
        bytes = &mut bytes[count..];
    }
    Ok(())
}
fn write_before(
    writer: &mut super::api_tls::ApiSocket,
    mut bytes: &[u8],
    deadline: Instant,
) -> std::io::Result<()> {
    while !bytes.is_empty() {
        writer.set_write_timeout(Some(time_left(deadline)?))?;
        let count = match writer.write(bytes) {
            Ok(count) => count,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) =>
            {
                continue
            }
            Err(error) => return Err(error),
        };
        if count == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "incomplete replica frame",
            ));
        }
        bytes = &bytes[count..];
    }
    loop {
        writer.set_write_timeout(Some(time_left(deadline)?))?;
        match writer.flush() {
            Ok(()) => return Ok(()),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) =>
            {
                continue
            }
            Err(error) => return Err(error),
        }
    }
}

fn not_leader() -> ObjectError {
    ObjectError::PreconditionFailed("chunk request was not admitted by a leader".into())
}

#[cfg(test)]
mod pending_tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn raft_digest_batches_cache_unknown_verbs_and_preserve_absent_pages() {
        for mode in 0..4 {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let endpoint = listener.local_addr().unwrap().to_string();
            let worker = std::thread::spawn(move || {
                let (mut peer, _) = listener.accept().unwrap();
                peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                let mut batches = 0;
                let mut scalars = 0;
                loop {
                    let mut header = [0; 6];
                    if peer.read_exact(&mut header).is_err() {
                        break;
                    }
                    let mut bytes =
                        vec![0; u32::from_be_bytes(header[2..].try_into().unwrap()) as usize];
                    peer.read_exact(&mut bytes).unwrap();
                    let request = ReplicaRequest::decode(
                        crate::cluster::wire::RequestCode::from_u8(header[1]).unwrap(),
                        &bytes,
                    )
                    .unwrap();
                    let reply = match request {
                        ReplicaRequest::DigestChunkBatch { .. } => {
                            batches += 1;
                            if mode == 1 || mode == 2 {
                                peer.write_all(&crate::cluster::message::encode_failure(
                                    if mode == 1 {
                                        StatusCode::UnknownRequest
                                    } else {
                                        StatusCode::NotFound
                                    },
                                    "batch unavailable",
                                ))
                                .unwrap();
                                continue;
                            }
                            ReplicaReply::Digests(vec![
                                (1, 7, [2; 32]);
                                if mode == 3 { 1 } else { 2 }
                            ])
                        }
                        ReplicaRequest::DigestChunk { page_id, .. } => {
                            scalars += 1;
                            if mode == 2 && page_id.page_index == 1 {
                                peer.write_all(&crate::cluster::message::encode_failure(
                                    StatusCode::NotFound,
                                    "absent",
                                ))
                                .unwrap();
                                continue;
                            }
                            ReplicaReply::Digest {
                                write_sequence: 1,
                                length: 7,
                                sha256: [2; 32],
                            }
                        }
                        request => panic!("unexpected digest request {request:?}"),
                    };
                    peer.write_all(&crate::cluster::message::encode_reply(&reply))
                        .unwrap();
                }
                (batches, scalars)
            });
            let mut client =
                RemoteReplicaClient::connect(&endpoint, &ReplicaClientOptions::default()).unwrap();
            let pages: Vec<_> = (0..2)
                .map(|index| {
                    (
                        PageId {
                            chunk_id: crate::ChunkId::new(1, 2).unwrap(),
                            page_index: index,
                        },
                        0,
                        7,
                    )
                })
                .collect();
            if mode == 3 {
                assert!(client.probe_chunk_digests_pipelined(&pages).is_err());
            } else {
                let expected = vec![
                    Some((1, 7, [2; 32])),
                    if mode == 2 {
                        None
                    } else {
                        Some((1, 7, [2; 32]))
                    },
                ];
                assert_eq!(
                    client.probe_chunk_digests_pipelined(&pages).unwrap(),
                    expected
                );
                if mode == 2 {
                    assert_eq!(
                        client.probe_chunk_digests_pipelined(&pages).unwrap(),
                        expected
                    );
                } else {
                    assert_eq!(
                        client.digest_chunks_pipelined(&pages).unwrap(),
                        vec![(1, 7, [2; 32]); 2]
                    );
                }
            }
            drop(client);
            assert_eq!(
                worker.join().unwrap(),
                match mode {
                    0 => (2, 0),
                    1 => (1, 4),
                    2 => (2, 4),
                    _ => (1, 0),
                }
            );
        }
    }

    #[test]
    fn catalog_read_waits_briefly_for_a_new_leader_without_an_explicit_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        let options = ReplicaClientOptions {
            read_timeout: Duration::from_millis(250),
            ..Default::default()
        };
        let mut client = RemoteReplicaClient::connect(&endpoint, &options).unwrap();
        client.catalog = Some((vec![endpoint], options));
        let page_id = crate::PageId {
            chunk_id: crate::ChunkId::new(0, 1).unwrap(),
            page_index: 0,
        };
        let expected = encode_request(&ReplicaRequest::ReadChunk {
            page_id: page_id.clone(),
            offset: 0,
            length: 1,
        });
        let worker = std::thread::spawn(move || {
            let (mut server, _) = listener.accept().unwrap();
            server
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            for reply in [
                ReplicaReply::NotLeader,
                ReplicaReply::Read(ReplicaReadResult {
                    data: vec![7],
                    write_sequence: 1,
                    checksum: String::new(),
                }),
            ] {
                let mut request = vec![0; expected.len()];
                server.read_exact(&mut request).unwrap();
                assert_eq!(request, expected);
                server
                    .write_all(&super::super::message::encode_reply(&reply))
                    .unwrap();
            }
        });
        assert_eq!(client.read_chunk(&page_id, 0, 1).unwrap().data, vec![7]);
        worker.join().unwrap();
    }

    #[test]
    fn catalog_read_retries_mixed_refusal_and_disconnection() {
        let first = TcpListener::bind("127.0.0.1:0").unwrap();
        let second = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoints = vec![
            first.local_addr().unwrap().to_string(),
            second.local_addr().unwrap().to_string(),
        ];
        let options = ReplicaClientOptions {
            read_timeout: Duration::from_millis(250),
            ..Default::default()
        };
        let mut client = RemoteReplicaClient::connect(&endpoints[0], &options).unwrap();
        client.catalog = Some((endpoints, options));
        let page_id = crate::PageId {
            chunk_id: crate::ChunkId::new(0, 1).unwrap(),
            page_index: 0,
        };
        let expected = encode_request(&ReplicaRequest::ReadChunk {
            page_id: page_id.clone(),
            offset: 0,
            length: 1,
        });
        let first_worker = std::thread::spawn(move || {
            for reply in [
                ReplicaReply::NotLeader,
                ReplicaReply::Read(ReplicaReadResult {
                    data: vec![7],
                    write_sequence: 1,
                    checksum: String::new(),
                }),
            ] {
                let (mut server, _) = first.accept().unwrap();
                server
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let mut request = vec![0; expected.len()];
                server.read_exact(&mut request).unwrap();
                assert_eq!(request, expected);
                server
                    .write_all(&super::super::message::encode_reply(&reply))
                    .unwrap();
            }
        });
        let second_worker = std::thread::spawn(move || {
            let (server, _) = second.accept().unwrap();
            drop(server);
        });
        assert_eq!(client.read_chunk(&page_id, 0, 1).unwrap().data, vec![7]);
        first_worker.join().unwrap();
        second_worker.join().unwrap();
    }

    #[test]
    fn catalog_retries_only_explicit_non_admission_within_deadline() {
        for mode in 0..5 {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let endpoint = listener.local_addr().unwrap().to_string();
            let started = Instant::now();
            let options = ReplicaClientOptions {
                deadline: (mode != 1).then_some(started + Duration::from_secs(1)),
                ..Default::default()
            };
            let mut client = RemoteReplicaClient::connect(&endpoint, &options).unwrap();
            client.catalog = Some((vec![endpoint], options));
            let request = ReplicaRequest::WriteChunk {
                page_id: crate::PageId {
                    chunk_id: crate::ChunkId::new(0, 1).unwrap(),
                    page_index: 0,
                },
                offset: 0,
                data: vec![7],
            };
            let expected = encode_request(&request);
            let worker = std::thread::spawn(move || {
                let (mut server, _) = listener.accept().unwrap();
                server
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut calls = 0;
                let mut bytes = vec![0; expected.len()];
                while server.read_exact(&mut bytes).is_ok() {
                    assert_eq!(bytes, expected);
                    calls += 1;
                    if mode == 2 {
                        break;
                    }
                    if mode == 4 {
                        server
                            .write_all(&super::super::message::encode_failure(
                                StatusCode::PreconditionFailed,
                                "rejected mutation",
                            ))
                            .unwrap();
                        continue;
                    }
                    let reply = if mode == 0 && calls == 2 {
                        ReplicaReply::Applied
                    } else {
                        ReplicaReply::NotLeader
                    };
                    server
                        .write_all(&super::super::message::encode_reply(&reply))
                        .unwrap();
                    if mode == 0 && calls == 2 {
                        break;
                    }
                }
                calls
            });
            let result = client.call(request);
            assert_eq!(matches!(result, Ok(ReplicaReply::Applied)), mode == 0);
            drop(client);
            let calls = worker.join().unwrap();
            match mode {
                0 => assert_eq!(calls, 2),
                1 | 2 | 4 => assert_eq!(calls, 1),
                _ => assert!((2..=8).contains(&calls), "unadmitted requests={calls}"),
            }
            assert!(started.elapsed() < Duration::from_secs(3));
        }
    }

    #[test]
    fn absolute_deadline_bounds_fanout_and_refuses_dns() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let options = ReplicaClientOptions {
            deadline: Some(Instant::now() + Duration::from_millis(300)),
            ..Default::default()
        };
        assert!(matches!(
            RemoteReplicaClient::connect("localhost:80", &options),
            Err(ObjectError::InvalidArgument(_))
        ));
        let mut client =
            RemoteReplicaClient::connect(&listener.local_addr().unwrap().to_string(), &options)
                .unwrap();
        let (mut server, _) = listener.accept().unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let request = ReplicaRequest::Ping;
        let started = Instant::now();
        let pending = client.begin_standalone(&request).unwrap();
        let mut sent = vec![0; encode_request(&request).len()];
        server.read_exact(&mut sent).unwrap();
        assert!(pending.finish().is_err());
        assert!(started.elapsed() < Duration::from_secs(3));
        assert!(!client.connection_usable);
        let mut byte = [0];
        assert_eq!(server.read(&mut byte).unwrap(), 0);
    }

    #[test]
    fn blocking_exchange_can_follow_reused_fanout_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = RemoteReplicaClient::connect(
            &listener.local_addr().unwrap().to_string(),
            &ReplicaClientOptions::default(),
        ).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        server.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let worker = std::thread::spawn(move || {
            let ping = encode_request(&ReplicaRequest::Ping);
            let mut input = vec![0; ping.len()];
            for _ in 0..3 {
                server.read_exact(&mut input).unwrap();
                assert_eq!(input, ping);
                std::thread::sleep(Duration::from_millis(10));
                server.write_all(&crate::cluster::message::encode_reply(
                    &ReplicaReply::Pong { page_count: 7 },
                )).unwrap();
            }
        });
        for _ in 0..2 {
            let reply = client.begin_standalone(&ReplicaRequest::Ping).unwrap().finish().unwrap();
            assert!(matches!(reply, ReplicaReply::Pong { page_count: 7 }));
        }
        assert!(matches!(
            client.call_one(&ReplicaRequest::Ping).unwrap(),
            ReplicaReply::Pong { page_count: 7 }
        ));
        worker.join().unwrap();
    }

    #[test]
    fn fanout_reply_deadline_starts_when_request_is_sent() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = RemoteReplicaClient::connect(
            &listener.local_addr().unwrap().to_string(),
            &ReplicaClientOptions {
                read_timeout: Duration::from_millis(100),
                ..Default::default()
            },
        )
        .unwrap();
        let (mut server, _) = listener.accept().unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let request = ReplicaRequest::Ping;
        let pending = client.begin_standalone(&request).unwrap();
        let mut sent = vec![0; encode_request(&request).len()];
        server.read_exact(&mut sent).unwrap();
        std::thread::sleep(Duration::from_millis(150));
        server
            .write_all(&crate::cluster::message::encode_reply(
                &ReplicaReply::Pong { page_count: 0 },
            ))
            .unwrap();
        assert!(
            pending.finish().is_err(),
            "collecting a late reply must not grant a new timeout"
        );
        assert!(!client.connection_usable);
        assert!(client.begin_standalone(&request).is_err());
    }

    #[test]
    fn unfinished_or_malformed_fanout_reply_closes_socket_without_replaying() {
        for malformed in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let mut client = RemoteReplicaClient::connect(
                &listener.local_addr().unwrap().to_string(),
                &ReplicaClientOptions::default(),
            )
            .unwrap();
            let (mut server, _) = listener.accept().unwrap();
            server
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let request = ReplicaRequest::Ping;
            let pending = client.begin_standalone(&request).unwrap();
            let expected = encode_request(&request);
            let mut sent = vec![0; expected.len()];
            server.read_exact(&mut sent).unwrap();
            assert_eq!(sent, expected);
            if malformed {
                server.write_all(&[255, 0, 0, 0, 0, 0]).unwrap();
                assert!(pending.finish().is_err());
            } else {
                drop(pending);
            }
            assert!(!client.connection_usable);
            assert!(client.begin_standalone(&request).is_err());
            let mut byte = [0];
            assert_eq!(server.read(&mut byte).unwrap(), 0);
        }
    }
}
