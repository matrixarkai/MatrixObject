// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! One durable metadata voter with bounded TCP delivery and committed read barriers.
use super::meta_message::{MetaReply, MetaRequest};
use super::meta_server::apply_with_groups;
use super::shutdown::ServerShutdown;
#[cfg(test)]
use crate::cluster::consensus_checkpoint::Image;
use crate::cluster::consensus_checkpoint::{storage, Policy};
use crate::cluster::consensus_inbox::{
    ConsensusChannels, ConsensusInbox, RequestPhase, RequestProgress, WorkerPhase, WorkerProgress,
};
use crate::cluster::socket_readiness::Notify;
use crate::placement_outcome::PlacementOutcome;
use crate::{MatrixMetaService, MetaSnapshot, ObjectError};
use matrixraft::{
    peer_runtime::{DurablePeer, PeerOptions},
    LogId, RaftError,
};
use prost::Message;
use std::cell::{Cell, RefCell};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    net::{SocketAddr, TcpListener},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::{self, SyncSender},
        Arc, Mutex,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
#[path = "metadata_feature_admission.rs"]
mod feature_admission;

const PACKET_LIMIT: usize = 8 * 1024 * 1024;
const PROPOSALS_PER_BATCH: usize = 8;

fn metadata_peer_tuning(
    wal_zero_fill_bytes: Option<u64>,
) -> io::Result<matrixraft::peer_runtime::PeerTuning> {
    let log_cache_bytes = PACKET_LIMIT as u64;
    #[cfg(test)]
    let log_cache_bytes = std::env::var("MATRIXOBJECT_NATIVE_TEST_LOG_CACHE_BYTES")
        .map(|bytes| bytes.parse::<u64>().map_err(invalid))
        .unwrap_or(Ok(log_cache_bytes))?;
    Ok(matrixraft::peer_runtime::PeerTuning {
        // Retain cold committed history in the journal independently of checkpoint cadence.
        max_log_cache_bytes: Some(log_cache_bytes),
        // Keep application batches at the proposal byte limit rather than the cache fallback.
        max_apply_bytes: Some((PACKET_LIMIT / 2) as u64),
        wal_zero_fill_bytes: super::validate_wal_zero_fill_bytes(wal_zero_fill_bytes).map_err(invalid)?,
        ..Default::default()
    })
}

// Keep the metadata and chunk Raft clocks aligned across a distributed cluster.
const TICK: Duration = Duration::from_millis(300);
const CHECKPOINT_FOREGROUND_GRACE: Duration = Duration::from_millis(250);
const NETWORK_TIMEOUT: Duration = Duration::from_millis(100);

/// Fixed voter endpoints. Each process uses its own existing state directory.
#[derive(Clone, Debug)]
pub struct MetaRaftOptions {
    /// Opt in to membership changes. peers then contains all permitted endpoints.
    pub bootstrap_voters: Option<Vec<u64>>,
    /// Mutual TLS for peer ports; this does not protect client API ports.
    pub peer_tls: Option<crate::cluster::PeerTlsOptions>,
    pub node_id: u64,
    pub group_id: u64,
    pub peers: BTreeMap<u64, SocketAddr>,
    pub directory: PathBuf,
    pub request_timeout: Duration,
    /// Reclaim this many newly persisted WAL bytes; zero disables capture.
    /// Enable only after every voter supports application checkpoint restoration.
    pub checkpoint_after_bytes: u64,
    /// Zero-fill chunk for the Raft WAL, 4 KiB through 512 MiB; `None` keeps the original layout.
    /// See [`wal_zero_fill_from_env`](crate::cluster::wal_zero_fill_from_env).
    pub wal_zero_fill_bytes: Option<u64>,
}
#[derive(Clone, PartialEq, Message)]
struct Entry {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(bytes = "vec", tag = "2")]
    outcome: Vec<u8>,
    #[prost(bytes = "vec", tag = "3")]
    catalog_outcome: Vec<u8>,
    /// A chunk manifest publication (version 3): the client's decided outcome, framed.
    #[prost(bytes = "vec", tag = "4")]
    chunk_outcome: Vec<u8>,
}

// Committed entries contain a version and at most one outcome field. Check
// the canonical envelope in place so replay can borrow the outcome payload.
fn committed_entry(frame: &[u8]) -> Option<(u8, &[u8])> {
    let [0x08, version, rest @ ..] = frame else {
        return None;
    };
    let tag = match version {
        1 if rest.is_empty() => return Some((1, rest)),
        1 => 0x12,
        2 => 0x1a,
        3 => 0x22,
        _ => return None,
    };
    let (&actual, length_and_body) = rest.split_first()?;
    if tag != actual {
        return None;
    }
    let mut body = length_and_body;
    let length = prost::encoding::decode_varint(&mut body).ok()?;
    let length_prefix = length_and_body.len() - body.len();
    if length == 0 || length != body.len() as u64
        || length_prefix != prost::encoding::encoded_len_varint(length)
    {
        return None;
    }
    Some((*version, body))
}

struct Request {
    request: MetaRequest,
    reply: RequestReply,
    deadline: Instant,
    progress: RequestProgress,
}

struct RequestReply {
    sender: SyncSender<Result<MetaReply, ObjectError>>,
    admission: Option<super::metadata_tenant_admission::Permit>,
}

impl RequestReply {
    fn finish(self, result: Result<MetaReply, ObjectError>) {
        // A caller can submit its next operation as soon as it sees this reply.
        drop(self.admission);
        let _ = self.sender.try_send(result);
    }
}
struct Pending {
    id: LogId,
    request: Request,
    reply: Option<Result<MetaReply, ObjectError>>,
}
pub(super) struct MetaConsensus {
    progress: WorkerProgress,
    pub(super) node_count: usize,
    identity: super::MetaGroupIdentity,
    reply_limit: usize,
    requests: SyncSender<Request>,
    wake: Option<Notify>,
    timeout: Duration,
    stop: Arc<ServerShutdown>,
    failed: Arc<AtomicBool>,
    handles: Mutex<Vec<JoinHandle<()>>>,
}
fn invalid(e: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}
fn refused(s: impl ToString) -> ObjectError {
    ObjectError::InvalidArgument(s.to_string())
}
// A failed read confirmation has not executed the application request. Only
// typed leadership loss allows catalog routing to another voter; other failures
// stay authoritative. Never use this conversion for accepted writes.
fn confirmation_failure(
    request: &MetaRequest,
    error: &RaftError,
) -> Result<MetaReply, ObjectError> {
    if read_only(request) {
        read_failure(error)
    } else {
        Err(refused(format!("metadata membership confirmation failed; outcome may be committed; do not replay: {error}")))
    }
}

fn read_failure(error: &RaftError) -> Result<MetaReply, ObjectError> {
    match error {
        RaftError::NotLeader(_) => Ok(MetaReply::NotLeader),
        _ => Err(refused(error)),
    }
}
fn hash(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf29ce484222325u64, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x100000001b3)
    })
}
impl MetaConsensus {
    pub(super) fn open(
        options: MetaRaftOptions,
        mut service: MatrixMetaService,
        groups: super::ChunkGroupCatalog,
        stop: Arc<ServerShutdown>,
        limit: usize,
        suppress_ms: u64,
        liveness_enabled: bool,
    ) -> io::Result<Self> {
        if options.group_id == 0
            || options.node_id == 0
            || options.peers.is_empty()
            || options.peers.len()
                > if options.bootstrap_voters.is_some() {
                    64
                } else {
                    7
                }
            || options.peers.keys().any(|id| *id == 0)
            || !options.peers.contains_key(&options.node_id)
            || options.request_timeout < Duration::from_millis(100)
            || options.request_timeout > Duration::from_secs(30)
            || options.peers.values().any(|a| a.port() == 0)
            || options
                .peers
                .values()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != options.peers.len()
        {
            return Err(invalid("invalid metadata voter configuration"));
        }
        let voters = options
            .bootstrap_voters
            .clone()
            .unwrap_or_else(|| options.peers.keys().copied().collect());
        if voters.is_empty()
            || voters.len() > 7
            || voters.windows(2).any(|w| w[0] >= w[1])
            || voters.iter().any(|id| !options.peers.contains_key(id))
        {
            return Err(invalid("invalid metadata bootstrap voters"));
        }
        let transport = crate::cluster::peer_tls::PeerTransport::load(options.peer_tls.as_ref())?;
        let directory = options.directory.canonicalize()?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(directory.join("metadata.peer.lock"))?;
        fs2::FileExt::try_lock_exclusive(&lock)?;
        transport.pin_directory(&directory)?;
        if directory.join("metadata.snapshot").exists()
            || directory.join("metadata.outcomes").exists()
        {
            return Err(invalid(
                "local metadata files cannot be opened as a Raft group",
            ));
        }
        let base = directory.join("metadata.peer.base");
        let wal = directory.join("metadata.peer.wal");
        let checkpoint = Policy::new(1, options.checkpoint_after_bytes).map_err(invalid)?;
        if base.exists() != wal.exists() {
            return Err(invalid("incomplete metadata peer storage"));
        }
        if base.exists() && wal.metadata()?.len() <= 24 {
            return Err(invalid("metadata peer WAL is empty or truncated"));
        }
        let bytes = if base.exists() {
            let mut file = File::open(&base)?;
            if file.metadata()?.len() > 64 * 1024 * 1024 {
                return Err(invalid("metadata bootstrap too large"));
            }
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            bytes
        } else {
            super::chunk_groups::encode_bootstrap(&service, &groups).map_err(invalid)?
        };
        if bytes.len() > 64 * 1024 * 1024 {
            return Err(invalid("metadata bootstrap too large"));
        }
        let (snapshot_bytes, groups) =
            super::chunk_groups::decode_bootstrap(&bytes).map_err(invalid)?;
        let snapshot = MetaSnapshot::from_bytes(&snapshot_bytes).map_err(invalid)?;
        service = MatrixMetaService::new();
        service
            .install_placement_roster(&snapshot)
            .map_err(invalid)?;
        service
            .install_raft_snapshot_bytes(&snapshot_bytes, 0)
            .map_err(invalid)?;
        groups.validate_roster(&service).map_err(invalid)?;
        // Different bootstrap images cannot form one voting group.
        let mut identity = bytes.clone();
        identity.extend_from_slice(&options.group_id.to_be_bytes());
        if options.bootstrap_voters.is_some() {
            identity.extend_from_slice(b"membership-v1");
            identity.extend_from_slice(&(voters.len() as u64).to_be_bytes());
            for id in &voters {
                identity.extend_from_slice(&id.to_be_bytes());
            }
            for (id, endpoint) in &options.peers {
                identity.extend_from_slice(&id.to_be_bytes());
                let endpoint = endpoint.to_string();
                identity.extend_from_slice(&(endpoint.len() as u64).to_be_bytes());
                identity.extend_from_slice(endpoint.as_bytes());
            }
        }
        let group_id = hash(&identity).max(1);
        let group_identity = super::MetaGroupIdentity {
            bootstrap_voters: options.bootstrap_voters.clone().unwrap_or_default(),
            version: if options.bootstrap_voters.is_some() {
                2
            } else {
                1
            },
            group_id: options.group_id,
            node_id: options.node_id,
            voters: options.peers.keys().copied().collect(),
            peer_endpoints: options.peers.values().map(ToString::to_string).collect(),
            bootstrap_id: group_id,
        };
        group_identity.validate().map_err(invalid)?;
        let peer_options = PeerOptions {
            node_id: options.node_id,
            group_id,
            voters,
            wal_path: wal,
        };
        let tuning = metadata_peer_tuning(options.wal_zero_fill_bytes)?;
        let mut peer = if options.bootstrap_voters.is_some() {
            DurablePeer::open_with_membership_and_tuning(
                peer_options,
                options.peers.keys().copied().collect(),
                tuning,
            )
        } else {
            DurablePeer::open_with_tuning(peer_options, tuning)
        }
        .map_err(invalid)?;
        if !base.exists() {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&base)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            #[cfg(unix)]
            File::open(&directory)?.sync_all()?;
        }
        let listener = TcpListener::bind(options.peers[&options.node_id])?;
        listener.set_nonblocking(true)?;
        let (requests, rx) = ConsensusInbox::new(&stop);
        let wake = rx.notifier();
        let inbound_wake = wake.clone();
        let (incoming, packets) = mpsc::sync_channel(8);
        let mut handles = Vec::new();
        let inbound_stop = Arc::clone(&stop);
        let inbound_transport = transport.clone();
        let progress = WorkerProgress::new();
        let inbound_observation = progress.peer_receives();
        handles.push(thread::spawn(move || {
            crate::cluster::peer_receiver::receive_observed(
                listener,
                incoming,
                &inbound_stop,
                NETWORK_TIMEOUT,
                crate::cluster::peer_delivery::PEER_IDLE_BUDGET,
                inbound_wake,
                &inbound_transport,
                &inbound_observation,
            );
        }));
        let mut outgoing = BTreeMap::new();
        for (id, address) in options
            .peers
            .iter()
            .filter(|(id, _)| **id != options.node_id)
        {
            let (tx, rx) = mpsc::sync_channel::<crate::cluster::peer_delivery::PeerDelivery>(8);
            outgoing.insert(*id, tx);
            let address = *address;
            let transport = transport.clone();
            let stop = Arc::clone(&stop);
            handles.push(thread::spawn(move || {
                let mut sender =
                    crate::cluster::peer_delivery::PeerSender::configured(address, transport);
                while !stop.is_stopped() {
                    let delivery = match rx.recv_timeout(NETWORK_TIMEOUT) {
                        Ok(bytes) => bytes,
                        Err(mpsc::RecvTimeoutError::Timeout) => continue,
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    };
                    let _ = sender.send(delivery);
                }
            }));
        }
        let node_count = service.nodes.len();
        let failed = Arc::new(AtomicBool::new(false));
        let worker_failed = Arc::clone(&failed);
        let worker_stop = Arc::clone(&stop);
        let worker_progress = progress.clone();
        handles.push(thread::spawn(move || {
            let _lock = lock;
            if let Err(error) = run(
                &mut peer,
                &mut service,
                &groups,
                ConsensusChannels {
                    progress: worker_progress.clone(),
                    requests: rx,
                    packets,
                    outgoing,
                },
                &worker_stop,
                limit,
                checkpoint,
                suppress_ms,
                liveness_enabled,
            ) {
                worker_failed.store(true, Ordering::SeqCst);
                eprintln!("metadata consensus stopped: {error}");
                worker_stop.stop();
            }
            worker_progress.mark(WorkerPhase::Stopped);
        }));
        Ok(Self {
            progress,
            identity: group_identity,
            reply_limit: limit,
            node_count,
            requests,
            wake,
            timeout: options.request_timeout,
            stop,
            failed,
            handles: Mutex::new(handles),
        })
    }
    pub(super) fn is_failed(&self) -> bool {
        self.failed.load(Ordering::SeqCst)
    }
    pub(super) fn request(
        &self,
        request: MetaRequest,
        admission: Option<super::metadata_tenant_admission::Permit>,
    ) -> Result<MetaReply, ObjectError> {
        if let MetaRequest::Membership(command) = &request {
            command.validate()?;
            if self.identity.version != 2 || command.bootstrap_id != self.identity.bootstrap_id {
                return Err(refused("membership mode or group identity mismatch"));
            }
        }
        if self.is_failed() || self.stop.is_stopped() {
            return Err(refused("metadata consensus stopped"));
        }
        if matches!(request, MetaRequest::GroupIdentity) {
            // Bootstrap identity is immutable. Catalog state belongs to the worker
            // and must be read after quorum confirmation, like placement and health.
            let reply = MetaReply::GroupIdentity(self.identity.clone());
            super::message::check_reply_size(reply.payload_len(), self.reply_limit)?;
            return Ok(reply);
        }
        let progress = RequestProgress::new(read_only(&request));
        #[cfg(test)]
        let progress = {
            let mut progress = progress;
            if matches!(&request, MetaRequest::NativeObject(command)
                if command.read.as_ref().is_some_and(|read| read.kind == 4))
                && std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_METADATA_READS").is_some()
            {
                progress.enable_read_trace(None);
            }
            static TRACE_ROUTES: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            if *TRACE_ROUTES.get_or_init(|| {
                std::env::var("MATRIXOBJECT_NATIVE_TRACE_PUBLICATION_ROUTES").as_deref() == Ok("true")
            }) {
                let route = match &request {
                    MetaRequest::NativeObject(command)
                        if command.read.as_ref().is_some_and(|read| read.kind == 7) => Some("placement"),
                    MetaRequest::ReadChunkRoute { .. } => Some("group"),
                    _ => None,
                };
                if route.is_some() {
                    progress.enable_read_trace(route);
                }
            }
            static TRACE_MUTATIONS: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            if *TRACE_MUTATIONS.get_or_init(|| {
                std::env::var("MATRIXOBJECT_NATIVE_TRACE_PUBLICATION_MUTATIONS").as_deref()
                    == Ok("true")
            }) {
                use crate::native_object_outcome::native_operation::Operation;
                if let MetaRequest::NativeObject(command) = &request {
                    let operation = match &command.operation {
                        Some(Operation::Begin(_)) => Some("begin"),
                        Some(Operation::Extend(_)) => Some("extend"),
                        Some(Operation::Publish(_)) => Some("publish"),
                        _ => None,
                    };
                    if let Some(operation) = operation {
                        progress.enable_mutation_trace(operation);
                    }
                }
            }
            progress
        };
        let (reply, rx) = mpsc::sync_channel(1);
        let deadline = Instant::now() + self.timeout;
        self.requests
            .try_send(Request {
                request,
                reply: RequestReply { sender: reply, admission },
                deadline,
                progress: progress.clone(),
            })
            .map_err(|_| refused("metadata consensus unavailable or request queue full"))?;
        if let Some(wake) = &self.wake {
            wake.notify();
        }
        let result = progress.wait_observed(&rx, self.timeout, "metadata", Some(&self.progress));
        #[cfg(test)]
        if result.is_ok() {
            progress.report_trace();
        }
        result
    }
}
impl Drop for MetaConsensus {
    fn drop(&mut self) {
        self.stop.stop();
        for handle in self
            .handles
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
        {
            let _ = handle.join();
        }
    }
}
fn run(
    peer: &mut DurablePeer,
    service: &mut MatrixMetaService,
    groups: &super::ChunkGroupCatalog,
    channels: ConsensusChannels<Request>,
    stop: &ServerShutdown,
    limit: usize,
    mut checkpoint: Policy,
    suppress_ms: u64,
    liveness_enabled: bool,
) -> Result<(), RaftError> {
    let ConsensusChannels {
        progress,
        requests,
        packets,
        outgoing,
    } = channels;
    // A leader's append packets do not depend on its own copy being durable, so they leave as soon
    // as the Ready is taken, before its journal write and fsync, and replication to the followers
    // overlaps the leader's own fsync. Everything that does depend on durability is returned by
    // `process_ready` and queued after it.
    {
        let (early, counters) = (outgoing.clone(), progress.peer_deliveries());
        peer.set_early_packet_sink(Some(Box::new(move |packets| {
            crate::cluster::peer_delivery::queue_packets(
                &early,
                &counters,
                NETWORK_TIMEOUT,
                packets,
            );
            Ok(())
        })));
    }
    let mut tick = Instant::now();
    let mut lease_sweep = Instant::now();
    let mut checkpoint_wait_started = Instant::now();
    let mut pending: VecDeque<Pending> = VecDeque::new();
    let mut queued = VecDeque::new();
    let mut writes = VecDeque::new();
    let mut reply_scratch = Vec::new();
    let mut pending_read = None;
    let mut reads = Vec::new();
    let applied_term = Cell::new(0);
    let mut recovered = false;
    let mut pending_membership: Option<(LogId, Request)> = None;
    let liveness = LeaderLiveness::new(liveness_enabled);
    #[cfg(all(test, target_os = "linux"))]
    if std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_WORKER").is_some() {
        // Linux gettid has no arguments or memory requirements.
        eprintln!("NATIVE_METADATA_WORKER_THREAD tid={}", unsafe { libc::gettid() });
    }
    while !stop.is_stopped() {
        progress.mark(WorkerPhase::PeerPackets);
        let mut admitted = false;
        for _ in 0..if recovered { 32 } else { 0 } {
            match packets.try_recv() {
                Ok(bytes) => {
                    let _ = peer.step(&bytes);
                }
                Err(_) => break,
            }
        }
        if recovered && tick.elapsed() >= TICK {
            peer.tick()?;
            tick = Instant::now();
        }
        liveness.observe_term(peer.term(), peer.is_leader(), wall_clock_ms());
        let application = RefCell::new(&mut *service);
        progress.mark(WorkerPhase::ApplyReady);
        let output = peer.process_ready_with_snapshot_reader(
            |id, bytes| {
                let _observation = progress.applying_outcome();
                applied_term.set(id.term);
                apply_committed(
                    &mut application.borrow_mut(),
                    groups,
                    limit,
                    &mut pending,
                    id,
                    bytes,
                )?;
                Ok(())
            },
            |id, reader, length| {
                progress.mark(WorkerPhase::RestoreCheckpoint);
                let (snapshot, restored_groups) =
                    super::meta_checkpoint::restore_live(reader, length, id.clone(), groups)?;
                let restored = restore_snapshot(snapshot, &restored_groups)?;
                groups
                    .install_membership_health(&restored_groups)
                    .map_err(storage)?;
                **application.borrow_mut() = restored;
                applied_term.set(id.term);
                checkpoint.restored(id.index);
                progress.mark(WorkerPhase::ApplyReady);
                Ok(())
            },
        )?;
        progress.mark(WorkerPhase::Requests);
        drop(application);
        recovered = true;
        if let Some((id, _)) = &pending_membership {
            if peer.term() == id.term && peer.applied_index() >= id.index {
                let (_, request) = pending_membership.take().unwrap();
                let membership = peer.membership();
                if !membership.voters.contains(&peer.node_id())
                    && !membership.outgoing_voters.contains(&peer.node_id())
                {
                    // A removed local leader cannot obtain a new read confirmation.
                    // Its reply still reports the locally committed removal.
                    request.reply.finish(Ok(MetaReply::Membership(
                        super::MembershipStatus::from_peer(peer),
                    )));
                } else {
                    // Confirm with the new quorum after applying the change. This
                    // requires a fresh quorum confirmation before acknowledging it.
                    request.progress.mark(RequestPhase::ReadConfirmation);
                    match peer.begin_read() {
                        Ok(token) => {
                            reads.push(request);
                            pending_read = Some(token);
                            admitted = true;
                        }
                        Err(error) => {
                            request
                                .reply
                                .finish(confirmation_failure(&request.request, &error));
                        }
                    }
                }
            } else if !peer.is_leader() || peer.term() != id.term {
                let (_, request) = pending_membership.take().unwrap();
                request.reply.finish(Err(refused(
                    "metadata leadership changed; membership outcome may be committed",
                )));
            }
        }
        crate::cluster::peer_delivery::queue_packets(
            &outgoing,
            &progress.peer_deliveries(),
            NETWORK_TIMEOUT,
            output,
        );
        if pending
            .front()
            .is_some_and(|p| !peer.is_leader() || p.id.term != peer.term())
        {
            for p in pending.drain(..) {
                p.request.reply.finish(Err(refused(format!(
                    "metadata leadership changed; write outcome may be committed{}",
                    progress.describe()
                ))));
            }
        }
        if let Some(token) = pending_read {
            match poll_ordered_read(peer, token, &pending) {
                Ok(false) => {}
                result => {
                    pending_read = None;
                    for request in reads.drain(..) {
                        #[cfg(test)]
                        if matches!(result, Ok(true)) {
                            request.progress.trace_work_ready();
                        }
                        if matches!(
                            &request.request,
                            MetaRequest::ExpireRootNodeHeartbeats { .. }
                        ) {
                            // Recheck after quorum confirmation. A newly eligible node
                            // returns to the durable proposal path before any reply.
                            match &result {
                                Ok(true)
                                    if empty_expiry(
                                        service,
                                        groups,
                                        Some(&liveness),
                                        &request.request,
                                    ) =>
                                {
                                    request
                                        .reply
                                        .finish(Ok(MetaReply::Expired { offline_count: 0 }));
                                }
                                Ok(true) => queued.push_front(request),
                                Err(error) => {
                                    request.reply.finish(read_failure(error));
                                }
                                Ok(false) => unreachable!(),
                            }
                            continue;
                        }
                        let reply = match &result {
                            Ok(true) => match request.request {
                                MetaRequest::Membership(_) => Ok(MetaReply::Membership(
                                    super::MembershipStatus::from_peer(peer),
                                )),
                                other => apply_with_groups(service, other, limit, groups),
                            },
                            Err(error) => confirmation_failure(&request.request, error),
                            Ok(false) => unreachable!(),
                        };
                        request.reply.finish(reply);
                    }
                }
            }
        }
        if !pending.is_empty() && pending_read.is_none()
            && pending_membership.is_none() && peer.is_leader() && applied_term.get() == peer.term()
        {
            if queued.is_empty() {
                if let Ok(request) = requests.try_recv() {
                    queued.push_back(request);
                }
            }
            if queued.front().is_some_and(|request| read_only(&request.request)) {
                while queued.len() < PROPOSALS_PER_BATCH {
                    match requests.try_recv() {
                        Ok(request) => queued.push_back(request),
                        Err(_) => break,
                    }
                }
                pending_read = confirm_queued_reads(peer, &mut queued, &mut reads);
                admitted = true;
            }
        }
        // No new batch is prepared until all earlier accepted outcomes apply or
        // leadership changes. A client timeout alone does not remove a proposal.
        if pending.is_empty() && pending_read.is_none() && pending_membership.is_none() {
            // Observe the inbox before doing optional snapshot I/O. Busy groups
            // still get a checkpoint turn, and membership changes bypass the delay.
            if queued.is_empty() {
                if let Ok(request) = requests.try_recv() {
                    queued.push_back(request);
                }
            }
            if queued.is_empty()
                || peer.membership_checkpoint_needed()
                || checkpoint_wait_started.elapsed() >= CHECKPOINT_FOREGROUND_GRACE
            {
                progress.mark(WorkerPhase::PublishCheckpoint);
                checkpoint.maybe_checkpoint_stream(peer, applied_term.get(), |id| {
                    let capture = service.capture_checkpoint_snapshot();
                    let catalog = groups.capture_checkpoint().map_err(storage)?;
                    Ok(move || {
                        let catalog = catalog.encode().map_err(storage)?;
                        super::meta_checkpoint::capture_local(capture.into_snapshot(), catalog, id).map(|stream| {
                            stream.map(|s| {
                                let length = s.length;
                                (s, length)
                            })
                        })
                    })
                })?;
                checkpoint_wait_started = Instant::now();
            }
            progress.mark(WorkerPhase::Requests);
            let mut expiry = Vec::new();
            if peer.is_leader()
                && applied_term.get() == peer.term()
                && lease_sweep.elapsed() >= super::staged_lease_sweeper::INTERVAL
                && queued.len() < PROPOSALS_PER_BATCH
            {
                lease_sweep = Instant::now();
                if let Ok(now) = super::staged_lease_sweeper::now_ms() {
                    expiry = super::staged_lease_sweeper::all_commands(service, now);
                    // A selected deadline can already be queued behind foreground
                    // work. Do not accumulate repeated cleanup for the same owner.
                    expiry.retain(|command| {
                        !queued.iter().any(|request: &Request| {
                            super::staged_lease_sweeper::same_cleanup(&request.request, command)
                        })
                    });
                    expiry.truncate(PROPOSALS_PER_BATCH - queued.len());
                }
            }
            // Cleanup reserves at most half a batch; foreground work keeps the
            // other slots under sustained load. Existing queued work stays first.
            while queued.len() < PROPOSALS_PER_BATCH - expiry.len() {
                match requests.try_recv() {
                    Ok(request) => queued.push_back(request),
                    Err(_) => break,
                }
            }
            for command in expiry {
                let (reply, _) = mpsc::sync_channel(1);
                queued.push_back(Request {
                    request: command,
                    reply: RequestReply { sender: reply, admission: None },
                    deadline: Instant::now() + Duration::from_secs(30),
                    progress: RequestProgress::new(false),
                });
            }
            admitted = !queued.is_empty();
            if !peer.is_leader() || applied_term.get() != peer.term() {
                for request in queued.drain(..) {
                    request.reply.finish(Ok(MetaReply::NotLeader));
                }
            } else {
                if queued.front().is_some_and(|r| matches!(&r.request, MetaRequest::Membership(command) if !command.is_read())) {
                    let request = queued.pop_front().unwrap();
                    if request.deadline <= Instant::now() {
                        request.reply.finish(Err(refused("membership request expired before proposal")));
                    } else {
                        let MetaRequest::Membership(command) = &request.request else { unreachable!() };
                        request.progress.mark(RequestPhase::ProposalCompletion);
                        match feature_admission::check_membership_request(service, command)
                            .and_then(|_| command.change())
                            .and_then(|change| peer.propose_membership(change).map_err(refused)) {
                            Ok(id) => pending_membership = Some((id, request)),
                            Err(error) => { request.reply.finish(Err(error)); }
                        }
                    }
                } else if queued.front().is_some_and(|r| matches!(r.request, MetaRequest::ChunkCatalog(_))) {
                    propose_catalog_batch(peer, service, groups, limit, &mut queued, &mut pending)?;
                } else if queued.front().is_some_and(|r| matches!(r.request, MetaRequest::PublishChunkManifest(_))) {
                    propose_chunk_manifest_batch(peer, service, &mut queued, &mut pending)?;
                } else if queued.front().is_some_and(|r| empty_expiry(service, groups, Some(&liveness), &r.request)) {
                    // A sweep with no candidate changes no state. Confirm the current
                    // quorum without appending an empty application entry.
                    let request = queued.pop_front().unwrap();
                    if request.deadline <= Instant::now() {
                        request.reply.finish(Err(refused(
                            "metadata expiry request expired before read confirmation",
                        )));
                    } else {
                        request.progress.mark(RequestPhase::ReadConfirmation);
                        match peer.begin_read() {
                            Ok(token) => {
                                reads.push(request);
                                pending_read = Some(token);
                            }
                            Err(error) => {
                                request.reply.finish(read_failure(&error));
                            }
                        }
                    }
                } else if queued.front().is_some_and(|r| read_only(&r.request)) {
                    pending_read = confirm_queued_reads(peer, &mut queued, &mut reads);
                } else {
                    // A later write must not pass reads already admitted to this queue.
                    while queued.front().is_some_and(|r| !read_only(&r.request) && !matches!(r.request, MetaRequest::Membership(_) | MetaRequest::ChunkCatalog(_) | MetaRequest::PublishChunkManifest(_))) {
                        writes.push_back(queued.pop_front().unwrap());
                    }
                    propose_batch_live(
                        peer, service, groups, limit, &mut writes, &mut pending, suppress_ms, wall_clock_ms(),
                        Some(&liveness),
                        &mut reply_scratch,
                    )?;
                    writes.append(&mut queued);
                    // Retain the emptied queue as scratch for the next write batch.
                    std::mem::swap(&mut queued, &mut writes);
                }
            }
        }
        // Process newly proposed local work before sleeping. Peer packets and
        // requests signal the inbox; the next Raft tick bounds all idle waits.
        if !admitted {
            progress.mark(WorkerPhase::Idle);
            requests.wait(stop, TICK.saturating_sub(tick.elapsed()));
        }
    }
    Ok(())
}

fn confirm_queued_reads(
    peer: &mut DurablePeer,
    queued: &mut VecDeque<Request>,
    reads: &mut Vec<Request>,
) -> Option<u64> {
    while queued.front().is_some_and(|request| read_only(&request.request)) {
        let request = queued.pop_front().unwrap();
        if request.deadline <= Instant::now() {
            request.reply.finish(Err(refused(
                "metadata request expired before read confirmation",
            )));
        } else {
            request.progress.mark(RequestPhase::ReadConfirmation);
            reads.push(request);
        }
    }
    if reads.is_empty() {
        return None;
    }
    match peer.begin_read() {
        Ok(token) => Some(token),
        Err(error) => {
            for request in reads.drain(..) {
                request.reply.finish(read_failure(&error));
            }
            None
        }
    }
}

fn poll_ordered_read(
    peer: &mut DurablePeer,
    token: u64,
    pending: &VecDeque<Pending>,
) -> Result<bool, RaftError> {
    // A confirmed read can carry a commit index from before an earlier queued
    // write. Wait until those writes apply before observing the service.
    if !pending.is_empty() {
        return Ok(false);
    }
    peer.poll_read(token)
}

#[cfg(test)]
fn restore_checkpoint(
    bytes: &[u8],
    id: LogId,
    groups: &super::ChunkGroupCatalog,
) -> Result<MatrixMetaService, RaftError> {
    let snapshot = super::meta_checkpoint::restore(
        &mut std::io::Cursor::new(bytes),
        bytes.len() as u64,
        id,
        &groups.to_bytes().map_err(storage)?,
    )?;
    restore_snapshot(snapshot, groups)
}
fn restore_snapshot(
    snapshot: MetaSnapshot,
    groups: &super::ChunkGroupCatalog,
) -> Result<MatrixMetaService, RaftError> {
    let mut service = MatrixMetaService::new();
    service
        .install_placement_roster(&snapshot)
        .map_err(storage)?;
    service.install_snapshot(snapshot).map_err(storage)?;
    groups.validate_roster(&service).map_err(storage)?;
    Ok(service)
}
fn read_only(request: &MetaRequest) -> bool {
    match request {
        MetaRequest::StagedAllocation(command) => command.is_read(),
        MetaRequest::ManifestRetention(command) => command.is_read(),
        MetaRequest::Membership(command) => command.is_read(),
        MetaRequest::Features(command) => command.is_read(),
        MetaRequest::LogChunk(command) => command.is_read(),
        MetaRequest::NativeObject(command) => command.is_read(),
        MetaRequest::ReadManifest { .. }
        | MetaRequest::ReadManifestRoutes { .. }
        | MetaRequest::ReadManifestRoutesWide { .. }
        | MetaRequest::ReadManifestRoutesBatch { .. }
        | MetaRequest::ReadManifestRange { .. }
        | MetaRequest::ListRootNodes
        | MetaRequest::ReadChunkGroup { .. }
        | MetaRequest::ReadChunkRoute { .. }
        | MetaRequest::ReadChunkRoutes { .. }
        | MetaRequest::ReadChunkRoutesWide { .. }
        | MetaRequest::ListChunkRoutes { .. }
        | MetaRequest::ListManifests(_)
        | MetaRequest::ReadChunkManifest { .. }
        | MetaRequest::ListChunkManifests(_)
        | MetaRequest::PlanObjectPlacement { .. }
        | MetaRequest::PlanObjectPlacementRoutes { .. }
        | MetaRequest::PlanObjectWriteRoutes { .. }
        | MetaRequest::PlanObjectWriteRoutesWide { .. }
        | MetaRequest::PlanAppendRoutes(_)
        | MetaRequest::ReadObjectRootPlacement { .. }
        | MetaRequest::GroupIdentity
        | MetaRequest::Ping => true,
        MetaRequest::ChunkCatalog(_)
        | MetaRequest::AllocateObjectPages { .. }
        | MetaRequest::PublishManifest { .. }
        | MetaRequest::PublishChunkManifest(_)
        | MetaRequest::HeartbeatRootNode { .. }
        | MetaRequest::ReportChunkNode { .. }
        | MetaRequest::HeartbeatChunkNode { .. }
        | MetaRequest::ExpireRootNodeHeartbeats { .. }
        | MetaRequest::CommitObjectPlacement { .. }
        | MetaRequest::CommitObjectPlacementIfCurrent { .. } => false,
    }
}
/// A sweep with no candidate. With leader liveness the candidates are the stamp's candidates MINUS the nodes the
/// leader has heard from, exactly as `prepare_with` computes them: an aged replicated stamp of a node that reports
/// on time must not send the sweep down the proposal path (which would append an entry for nothing).
fn empty_expiry(
    service: &MatrixMetaService,
    groups: &super::ChunkGroupCatalog,
    live: Option<&LeaderLiveness>,
    request: &MetaRequest,
) -> bool {
    match request {
        MetaRequest::ExpireRootNodeHeartbeats { ttl_ms, now_ms } => {
            super::meta_server::expired_node_ids(service, *ttl_ms, *now_ms).is_ok_and(|nodes| {
                match live.filter(|live| live.active()) {
                    Some(live) => filter_expired(live, groups, nodes, *ttl_ms, *now_ms).is_empty(),
                    None => nodes.is_empty(),
                }
            })
        }
        _ => false,
    }
}
fn apply_committed(
    service: &mut MatrixMetaService,
    groups: &super::ChunkGroupCatalog,
    limit: usize,
    pending: &mut VecDeque<Pending>,
    id: LogId,
    frame: &[u8],
) -> Result<(), RaftError> {
    #[cfg(test)]
    if let Some(pending) = pending.front().filter(|pending| pending.id == id) {
        pending.request.progress.mutation_apply_started();
    }
    if !frame.is_empty() {
        let (version, body) = committed_entry(frame)
            .ok_or_else(|| RaftError::Storage("invalid metadata consensus entry".into()))?;
        match version {
            1 if body.is_empty() => {}
            1 => PlacementOutcome::from_payload(body)
                .and_then(|outcome| outcome.apply(service))
                .map_err(storage)?,
            2 => super::chunk_catalog_outcome::ChunkCatalogOutcome::from_payload(body)
                .and_then(|outcome| outcome.apply(service, groups))
                .map_err(storage)?,
            // The leader proved this applies when it prepared it, so a failure here is a defect.
            3 => {
                crate::chunk_catalog::ChunkOutcome::from_bytes(body)
                    .and_then(|outcome| super::chunk_manifest_command::apply_owned(service, outcome))
                    .map_err(storage)?;
            }
            _ => unreachable!("entry envelope accepted an unknown version"),
        }
    }
    if pending.front().is_some_and(|p| p.id == id) {
        let p = pending.pop_front().unwrap();
        let reply = match p.reply {
            Some(reply) => reply,
            None => apply_with_groups(service, p.request.request, limit, groups),
        };
        p.request.reply.finish(reply);
    }
    Ok(())
}

fn propose_catalog_batch(
    peer: &mut DurablePeer,
    service: &mut MatrixMetaService,
    groups: &super::ChunkGroupCatalog,
    limit: usize,
    queued: &mut VecDeque<Request>,
    pending: &mut VecDeque<Pending>,
) -> Result<(), RaftError> {
    // Copy only inventories and retained health touched by this consecutive prefix.
    // Live membership remains unchanged until committed outcomes are applied.
    let ids: BTreeSet<_> = queued
        .iter()
        .take(PROPOSALS_PER_BATCH)
        .take_while(|r| matches!(r.request, MetaRequest::ChunkCatalog(_)))
        .filter_map(|r| match &r.request {
            MetaRequest::ChunkCatalog(command) => Some(command.placement_id.clone()),
            _ => None,
        })
        .collect();
    let mut configurations = Vec::new();
    let mut health = BTreeMap::new();
    let mut nodes = Vec::new();
    for id in ids {
        if let Some(group) = groups.get(&id) {
            configurations.push(group.clone());
            nodes.extend(group.member_ids.clone());
            if let Some(state) = groups.membership_health(&id).map_err(storage)? {
                health.insert(id, state);
            }
        }
    }
    let preview = super::ChunkGroupCatalog::with_membership_health(configurations, health)
        .map_err(storage)?;
    let nodes = groups
        .affected_nodes(nodes)
        .into_iter()
        .filter(|id| service.nodes.contains_key(id))
        .collect();
    let draft = PlacementDraft::with_records(service, nodes, Vec::new());
    let mut payloads = Vec::new();
    let mut prepared = Vec::new();
    let mut bytes = 0usize;
    for _ in 0..PROPOSALS_PER_BATCH {
        if !queued
            .front()
            .is_some_and(|r| matches!(r.request, MetaRequest::ChunkCatalog(_)))
        {
            break;
        }
        let request = queued.pop_front().unwrap();
        if request.deadline <= Instant::now() {
            request
                .reply
                .finish(Err(refused("catalog request expired before proposal")));
            continue;
        }
        request.progress.mark(RequestPhase::Preparing);
        let MetaRequest::ChunkCatalog(command) = &request.request else {
            unreachable!()
        };
        let (outcome, reply) =
            match super::chunk_catalog_command::prepare(draft.service, &preview, command, limit) {
                Ok((outcome, reply)) => (Some(outcome), Ok(reply)),
                Err(error) => (None, Err(error)),
            };
        // Refusals derived from this speculative prefix wait behind its commit too.
        let payload = Entry {
            chunk_outcome: Vec::new(),
            version: if outcome.is_some() { 2 } else { 1 },
            outcome: Vec::new(),
            catalog_outcome: match &outcome {
                Some(outcome) => outcome.to_payload().map_err(storage)?,
                None => Vec::new(),
            },
        }
        .encode_to_vec();
        if !prepared.is_empty() && bytes.saturating_add(payload.len()) > PACKET_LIMIT / 2 {
            queued.push_front(request);
            break;
        }
        if payload.len() > PACKET_LIMIT / 2 {
            request
                .reply
                .finish(Err(refused("catalog proposal exceeds byte limit")));
            continue;
        }
        if request.deadline <= Instant::now() {
            request
                .reply
                .finish(Err(refused("catalog request expired during preparation")));
            continue;
        }
        if let Some(outcome) = outcome {
            outcome.apply(draft.service, &preview).map_err(storage)?;
        }
        request.progress.mark(RequestPhase::ProposalCompletion);
        bytes += payload.len();
        payloads.push(payload);
        prepared.push((request, reply));
    }
    drop(draft);
    if !payloads.is_empty() {
        match peer.propose_batch(payloads) {
            Ok(ids) => {
                for (id, (request, reply)) in ids.into_iter().zip(prepared) {
                    pending.push_back(Pending {
                        id,
                        request,
                        reply: Some(reply),
                    });
                }
            }
            Err(error) => {
                for (request, _) in prepared {
                    request.reply.finish(Err(refused(&error)));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    /// Fail the draft apply of the chunk publication at this position of the batch (tests only).
    static CHUNK_APPLY_FAULT: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// Propose a run of chunk manifest publications, each prepared against the ones before it.
///
/// A publication the catalog refuses (a generation that moved, a full catalog) is refused alone.
/// One whose prepared outcome then fails to apply to the draft is refused alone too, with an error
/// that says nothing was published, and the run stops there: the requests behind it are prepared
/// again against a clean state in the next round. Neither case aborts the worker. Dropping the
/// draft puts the live catalog back exactly, so nothing is visible until the entries commit.
fn propose_chunk_manifest_batch(
    peer: &mut DurablePeer,
    service: &mut MatrixMetaService,
    queued: &mut VecDeque<Request>,
    pending: &mut VecDeque<Pending>,
) -> Result<(), RaftError> {
    let mut draft = super::chunk_manifest_command::ChunkDraft::new(service);
    let mut payloads: Vec<Vec<u8>> = Vec::new();
    let mut prepared: Vec<(Request, Result<MetaReply, ObjectError>)> = Vec::new();
    let mut bytes = 0usize;
    for _ in 0..PROPOSALS_PER_BATCH {
        if !queued
            .front()
            .is_some_and(|r| matches!(r.request, MetaRequest::PublishChunkManifest(_)))
        {
            break;
        }
        let request = queued.pop_front().unwrap();
        if request.deadline <= Instant::now() {
            request
                .reply
                .finish(Err(refused("chunk manifest request expired before proposal")));
            continue;
        }
        request.progress.mark(RequestPhase::Preparing);
        let MetaRequest::PublishChunkManifest(outcome) = &request.request else {
            unreachable!()
        };
        let (outcome, reply) = match super::chunk_manifest_command::prepare(draft.service(), outcome) {
            Ok(super::chunk_manifest_command::Decision::Change(outcome, manifest)) => {
                (Some(outcome), Ok(MetaReply::ChunkManifest(manifest)))
            }
            Ok(super::chunk_manifest_command::Decision::Unchanged(manifest)) => {
                (None, Ok(MetaReply::ChunkManifest(manifest)))
            }
            Err(error) => (None, Err(error)),
        };
        // A replay or a refusal proposes an entry with nothing in it, so its reply waits behind the
        // commit of the prefix it was decided against, as a catalog report's does.
        let payload = Entry {
            chunk_outcome: match outcome {
                Some(outcome) => outcome.to_bytes().map_err(storage)?,
                None => Vec::new(),
            },
            version: if outcome.is_some() { 3 } else { 1 },
            outcome: Vec::new(),
            catalog_outcome: Vec::new(),
        }
        .encode_to_vec();
        if !prepared.is_empty() && bytes.saturating_add(payload.len()) > PACKET_LIMIT / 2 {
            queued.push_front(request);
            break;
        }
        if payload.len() > PACKET_LIMIT / 2 {
            request
                .reply
                .finish(Err(refused("chunk manifest proposal exceeds byte limit")));
            continue;
        }
        if let Some(outcome) = outcome {
            #[cfg(test)]
            let injected = CHUNK_APPLY_FAULT.with(|fault| fault.get()) == Some(payloads.len());
            #[cfg(not(test))]
            let injected = false;
            let applied = if injected {
                Err(ObjectError::Corruption("injected: chunk manifest apply failure".into()))
            } else {
                draft.apply(outcome)
            };
            if let Err(error) = applied {
                // The same rule as for the placement outcomes: this request alone is refused, with
                // an error that says nothing was published, and nothing more is prepared against
                // the draft.
                request.reply.finish(Err(ObjectError::PreconditionFailed(format!(
                    "the chunk manifest outcome could not be applied after preparation; nothing was published: {error}"
                ))));
                break;
            }
        }
        request.progress.mark(RequestPhase::ProposalCompletion);
        bytes += payload.len();
        payloads.push(payload);
        prepared.push((request, reply));
    }
    drop(draft);
    if !payloads.is_empty() {
        match peer.propose_batch(payloads) {
            Ok(ids) => {
                for (id, (request, reply)) in ids.into_iter().zip(prepared) {
                    pending.push_back(Pending { id, request, reply: Some(reply) });
                }
            }
            Err(error) => {
                for (request, _) in prepared {
                    request.reply.finish(Err(refused(&error)));
                }
            }
        }
    }
    Ok(())
}

/// How long a chunk health report may go unreplicated while nothing changed: a third of the
/// heartbeat expiry TTL, so a live node's replicated stamp is never older than that plus one
/// report interval and expiry (which reads the replicated stamp) can never see it as silent.
/// Zero (no TTL, or one too short to leave room) means every report is replicated.
pub(super) fn report_suppress_window(ttl_ms: u64) -> u64 {
    ttl_ms / 3
}

fn wall_clock_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

/// What the leader itself has heard, kept in memory only (never replicated, never snapshotted).
///
/// The replicated stamp of a node is "last replicated", which with report suppression can be
/// arbitrarily old for a node that reports on time. The leader therefore remembers when it last
/// HEARD each node and lets that, not the stamp, keep a node alive. A node the leader has not
/// heard from is judged from the moment the leader took over (the grace window), so a new leader
/// never expires a live node before it has had a full TTL to hear it. Soft state only ever
/// KEEPS a node alive that the stamp rule would expire; it never expires one the stamp keeps.
pub(super) struct LeaderLiveness {
    enabled: bool,
    /// The term this table belongs to; zero when this process is not the leader.
    term: std::cell::Cell<u64>,
    started_ms: std::cell::Cell<u64>,
    seen: std::cell::RefCell<BTreeMap<String, u64>>,
}

impl LeaderLiveness {
    pub(super) fn new(enabled: bool) -> Self {
        Self {
            enabled,
            term: std::cell::Cell::new(0),
            started_ms: std::cell::Cell::new(0),
            seen: std::cell::RefCell::new(BTreeMap::new()),
        }
    }

    /// Whether the soft state may be used now: switched on, and this process leads a known term.
    pub(super) fn active(&self) -> bool {
        self.enabled && self.term.get() != 0
    }

    /// Follow leadership. Losing leadership, or a new term, throws everything away: what a former
    /// leader heard says nothing about what its successor will hear.
    pub(super) fn observe_term(&self, term: u64, is_leader: bool, now_ms: u64) {
        if !self.enabled {
            return;
        }
        if !is_leader || term == 0 {
            self.term.set(0);
            self.seen.borrow_mut().clear();
        } else if term != self.term.get() {
            self.term.set(term);
            self.started_ms.set(now_ms);
            self.seen.borrow_mut().clear();
        }
    }

    /// Record that `node_id` reported or heartbeated at `now_ms`, whatever became of the request.
    pub(super) fn note(&self, node_id: &str, now_ms: u64) {
        if self.active() {
            self.seen.borrow_mut().insert(node_id.to_string(), now_ms);
        }
    }

    fn last_heard(&self, node_id: &str) -> u64 {
        self.seen
            .borrow()
            .get(node_id)
            .copied()
            .unwrap_or(self.started_ms.get())
    }

    /// Heard within `ttl_ms` of `now_ms`, or, if not heard at all, still inside the grace window
    /// that began when this leader took over.
    pub(super) fn keeps_alive(&self, node_id: &str, ttl_ms: u64, now_ms: u64) -> bool {
        self.active() && now_ms.saturating_sub(self.last_heard(node_id)) <= ttl_ms
    }
}

/// The nodes the leader will expire from those the stamp rule names: not the ones it has heard
/// from (or is still giving grace), and never a chunk GROUP node. A group's stamp is projected from
/// its members' stamps and its availability is already a projection of their online flags, so it
/// follows a member that really expires instead of being expired by a stamp that report
/// suppression lets age.
fn filter_expired(
    live: &LeaderLiveness,
    groups: &super::ChunkGroupCatalog,
    ids: Vec<String>,
    ttl_ms: u64,
    now_ms: u64,
) -> Vec<String> {
    ids.into_iter()
        .filter(|id| groups.get(id).is_none() && !live.keeps_alive(id, ttl_ms, now_ms))
        .collect()
}

/// The answer to a chunk health report that changes nothing the group replicates, or `None`
/// when the report must be replicated: the node is online and stays online, its endpoint and
/// capacity match, and its usage moved by at most 1% of capacity. Without leader liveness the
/// replicated stamp must also be younger than `suppress_ms`; with it the leader's own memory
/// carries liveness and the stamp may age. Anything else (a transition, a new capacity, an
/// unknown node, a stamp that has aged, a clock behind the stamp) takes the ordinary path.
fn unchanged_report_reply_live(
    service: &MatrixMetaService,
    request: &MetaRequest,
    suppress_ms: u64,
    now_ms: u64,
    live_active: bool,
) -> Option<MetaReply> {
    let MetaRequest::ReportChunkNode {
        node_id,
        expected_endpoint,
        used_bytes,
        capacity_bytes,
        online,
    } = request
    else {
        return None;
    };
    let node = service.nodes.get(node_id)?;
    let timely = live_active
        || (suppress_ms != 0
            && node.last_heartbeat_ms != 0
            && now_ms >= node.last_heartbeat_ms
            && now_ms - node.last_heartbeat_ms < suppress_ms);
    let unchanged = timely
        && *online
        && node.online
        && node.service_kind == "chunkserver"
        && node.endpoint == *expected_endpoint
        && node.capacity_bytes == *capacity_bytes
        && used_bytes.abs_diff(node.used_bytes) <= capacity_bytes / 100;
    unchanged
        .then(|| MetaReply::PlacementNode(super::PlacementNodeSummary::from_placement_node(node)))
}

/// Reply to every unchanged health report in `queued` at once and take it out of the queue, so
/// it costs no log entry and no batch slot. Order of the others is kept. A reply is not a
/// promise of replication: the report changed nothing, and the next change or the keepalive is
/// replicated as before.
fn drop_unchanged_reports_live(
    service: &MatrixMetaService,
    queued: &mut VecDeque<Request>,
    suppress_ms: u64,
    now_ms: u64,
    live: Option<&LeaderLiveness>,
) {
    let live_active = live.is_some_and(|live| live.active());
    if suppress_ms == 0 && !live_active {
        return;
    }
    let mut kept = VecDeque::with_capacity(queued.len());
    for request in queued.drain(..) {
        match unchanged_report_reply_live(
            service,
            &request.request,
            suppress_ms,
            now_ms,
            live_active,
        ) {
            Some(reply) => {
                request.reply.finish(Ok(reply));
            }
            None => kept.push_back(request),
        }
    }
    *queued = kept;
}

#[cfg(test)]
fn drop_unchanged_reports(
    service: &MatrixMetaService,
    queued: &mut VecDeque<Request>,
    suppress_ms: u64,
    now_ms: u64,
) {
    drop_unchanged_reports_live(service, queued, suppress_ms, now_ms, None);
}

#[allow(clippy::too_many_arguments)]
fn propose_batch_live(
    peer: &mut DurablePeer,
    service: &mut MatrixMetaService,
    groups: &super::ChunkGroupCatalog,
    limit: usize,
    queued: &mut VecDeque<Request>,
    pending: &mut VecDeque<Pending>,
    suppress_ms: u64,
    now_ms: u64,
    live: Option<&LeaderLiveness>,
    reply_scratch: &mut PreparedReplies,
) -> Result<(), RaftError> {
    if let Some(live) = live {
        for request in queued.iter() {
            match &request.request {
                MetaRequest::ReportChunkNode { node_id, .. }
                | MetaRequest::HeartbeatChunkNode { node_id, .. }
                | MetaRequest::HeartbeatRootNode { node_id, .. } => live.note(node_id, now_ms),
                _ => {}
            }
        }
    }
    drop_unchanged_reports_live(service, queued, suppress_ms, now_ms, live);
    propose_batch_with(peer, service, groups, limit, queued, pending, live, reply_scratch)
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn propose_batch_suppressing(
    peer: &mut DurablePeer,
    service: &mut MatrixMetaService,
    groups: &super::ChunkGroupCatalog,
    limit: usize,
    queued: &mut VecDeque<Request>,
    pending: &mut VecDeque<Pending>,
    suppress_ms: u64,
    now_ms: u64,
) -> Result<(), RaftError> {
    propose_batch_live(
        peer,
        service,
        groups,
        limit,
        queued,
        pending,
        suppress_ms,
        now_ms,
        None,
        &mut Vec::new(),
    )
}

#[cfg(test)]
fn propose_batch(
    peer: &mut DurablePeer,
    service: &mut MatrixMetaService,
    groups: &super::ChunkGroupCatalog,
    limit: usize,
    queued: &mut VecDeque<Request>,
    pending: &mut VecDeque<Pending>,
) -> Result<(), RaftError> {
    propose_batch_with(peer, service, groups, limit, queued, pending, None, &mut Vec::new())
}

#[allow(clippy::too_many_arguments)]
fn propose_batch_with(
    peer: &mut DurablePeer,
    service: &mut MatrixMetaService,
    groups: &super::ChunkGroupCatalog,
    limit: usize,
    queued: &mut VecDeque<Request>,
    pending: &mut VecDeque<Pending>,
    live: Option<&LeaderLiveness>,
    prepared: &mut PreparedReplies,
) -> Result<(), RaftError> {
    if queued.is_empty() {
        return Ok(());
    }
    let payloads =
        prepare_batch_reusing_replies(service, groups, limit, queued, live, &peer.membership(), prepared)?;
    if !payloads.is_empty() {
        #[cfg(test)]
        {
            let submitting = Instant::now();
            for (request, _) in prepared.iter() {
                request.progress.mutation_proposal_started(submitting);
            }
        }
        match peer.propose_batch(payloads) {
            Ok(ids) => {
                for (id, (request, reply)) in ids.into_iter().zip(prepared.drain(..)) {
                    pending.push_back(Pending { id, request, reply });
                }
            }
            Err(error) => {
                for (request, _) in prepared.drain(..) {
                    request.reply.finish(Err(refused(&error)));
                }
            }
        }
    }
    Ok(())
}

/// Apply the outcome just prepared to the draft, so that the next request is prepared against it.
/// `index` is the position of the outcome in the batch (the hook below fails one by position in tests).
fn apply_prepared(
    service: &mut MatrixMetaService,
    outcome: &[u8],
    native: Option<crate::native_object_outcome::NativeDraft>,
    index: usize,
) -> Result<(), ObjectError> {
    #[cfg(test)]
    {
        if APPLY_FAULT.with(|fault| fault.get()) == Some(index) {
            return Err(ObjectError::Corruption(
                "injected: manifest publication placement binding mismatch".into(),
            ));
        }
    }
    let _ = index;
    match native {
        Some(prepared) => prepared.install(service),
        None => PlacementOutcome::from_payload(outcome).and_then(|decoded| decoded.apply(service)),
    }
}

#[cfg(test)]
thread_local! {
    /// Fail the draft apply of the outcome at this position of the batch (tests only).
    static APPLY_FAULT: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

type PreparedReplies = Vec<(Request, Option<Result<MetaReply, ObjectError>>)>;

#[cfg(test)]
fn prepare_batch(
    service: &mut MatrixMetaService,
    groups: &super::ChunkGroupCatalog,
    limit: usize,
    queued: &mut VecDeque<Request>,
    live: Option<&LeaderLiveness>,
    membership: &matrixraft::peer_runtime::MembershipState,
) -> Result<(Vec<Vec<u8>>, PreparedReplies), RaftError> {
    let mut replies = Vec::new();
    let payloads =
        prepare_batch_reusing_replies(service, groups, limit, queued, live, membership, &mut replies)?;
    Ok((payloads, replies))
}

/// Decide the queued requests one after another against a draft of the live service, so each one
/// sees the prefix before it, then restore the live service. This is the whole of what the leader
/// does between taking requests and proposing them: a test that runs it sees what the leader does.
fn prepare_batch_reusing_replies(
    service: &mut MatrixMetaService,
    groups: &super::ChunkGroupCatalog,
    limit: usize,
    queued: &mut VecDeque<Request>,
    live: Option<&LeaderLiveness>,
    membership: &matrixraft::peer_runtime::MembershipState,
    prepared: &mut PreparedReplies,
) -> Result<Vec<Vec<u8>>, RaftError> {
    debug_assert!(prepared.is_empty());
    for request in queued.iter() {
        request.progress.mark(RequestPhase::Preparing);
    }
    let mut nodes = BTreeSet::new();
    let mut objects = BTreeSet::new();
    let mut lease_keys: BTreeSet<(String, String)> = BTreeSet::new();
    let mut chunk_keys = BTreeSet::new();
    let mut unlinks_native_name = false;
    for request in queued.iter() {
        match &request.request {
            MetaRequest::NativeObject(command) => {
                use crate::native_object_outcome::native_operation::Operation;
                match &command.operation {
                    Some(Operation::Publish(publish)) => {
                        if let Some(manifest) = &publish.manifest {
                            chunk_keys.insert(manifest.object_id());
                        }
                    }
                    Some(Operation::Name(name)) if name.action == 3 => unlinks_native_name = true,
                    _ => {}
                }
            }
            MetaRequest::LogChunk(command) if !command.is_read() => {
                log_chunk_records(service, command, &mut nodes, &mut objects, &mut lease_keys);
                if command.version == 2 {
                    chunk_keys.insert(crate::ObjectId::new(&command.bucket, &command.key));
                }
            }
            MetaRequest::StagedAllocation(command) if command.action == 4 => {
                if let Some(outcome) = &command.outcome {
                    for manifest in outcome.before.iter().chain(outcome.after.iter()) {
                        nodes.extend(manifest.extents.iter().map(|extent| extent.group.clone()));
                        objects.insert(manifest.object_id());
                    }
                }
            }
            MetaRequest::StagedAllocation(command) if matches!(command.action, 11 | 12) => {
                if let Some(append) = &command.manifest_append {
                    let id = crate::ObjectId::new(append.bucket.clone(), append.key.clone());
                    if let Some(placement) = service.placements.get(&id) {
                        // The record's nodes are the groups of every stored extent: the publication
                        // that wrote it was bound to its manifest, and an append extends it by the
                        // suffix's groups. Reading them is O(nodes), where walking the stored
                        // extents is O(extents) string copies per append.
                        nodes.extend(placement.node_ids.iter().cloned());
                    } else if let Some(current) = service.object_manifests.get(&id) {
                        // A manifest with no placement record: walk it.
                        nodes.extend(current.extents.iter().map(|extent| extent.group.clone()));
                    }
                    nodes.extend(append.suffix.iter().map(|extent| extent.group.clone()));
                    objects.insert(id);
                }
            }
            MetaRequest::PublishManifest { outcome, .. } => {
                for manifest in outcome.before.iter().chain(outcome.after.iter()) {
                    nodes.extend(manifest.extents.iter().map(|e| e.group.clone()));
                    objects.insert(manifest.object_id());
                }
            }

            MetaRequest::HeartbeatRootNode { node_id, .. }
            | MetaRequest::ReportChunkNode { node_id, .. }
            | MetaRequest::HeartbeatChunkNode { node_id, .. } => {
                nodes.insert(node_id.clone());
            }
            MetaRequest::ExpireRootNodeHeartbeats { .. } => {
                // Earlier heartbeats in this batch can make an offline node expire.
                nodes.extend(service.nodes.keys().cloned());
            }
            MetaRequest::CommitObjectPlacement { placement, .. }
            | MetaRequest::CommitObjectPlacementIfCurrent { placement, .. } => {
                let object = super::meta_message::object_id(&placement.bucket, &placement.key);
                nodes.extend(placement.node_ids.iter().cloned());
                if let Some(previous) = service.placements.get(&object) {
                    nodes.extend(previous.node_ids.iter().cloned());
                }
                objects.insert(object);
            }
            _ => {}
        }
    }
    let nodes = groups
        .affected_nodes(nodes.into_iter().collect())
        .into_iter()
        .filter(|id| service.nodes.contains_key(id))
        .collect();
    let native = queued.iter().any(|r| matches!(&r.request, MetaRequest::NativeObject(c) if !c.is_read())).then(|| (
        service.native_objects.clone(), service.writer_leases.clone(),
    ));
    let mut draft = PlacementDraft::with_records(service, nodes, objects.into_iter().collect());
    draft.native = native;
    if unlinks_native_name {
        // A preceding command in the same batch may create the alias that unlink resolves.
        // Preserve the shared catalog root, including its cursor revision, before staging.
        draft.native_name_catalog = Some(draft.service.chunk_catalog.clone());
    } else {
        draft.chunks = chunk_keys.into_iter().map(|id| {
            let entry = draft.service.chunk_catalog.entry(&id);
            (id, entry)
        }).collect();
    }
    draft.leases = lease_keys
        .into_iter()
        .map(|(bucket, key)| {
            let held = draft.service.writer_leases.get(&bucket, &key);
            ((bucket, key), held)
        })
        .collect();
    let mut retention_ids = BTreeSet::new();
    let mut renewal_ids = BTreeSet::new();
    for request in queued.iter().take(PROPOSALS_PER_BATCH) {
        if let MetaRequest::ManifestRetention(command) = &request.request {
            if matches!(command.action, 2 | 7) {
                retention_ids.insert(command.retention_id);
            }
            if command.action == 6 {
                renewal_ids.insert(command.retention_id);
            }
            if matches!(command.action, 1 | 5 | 8) {
                // Any earlier request can advance the metadata index once.
                for distance in 1..=PROPOSALS_PER_BATCH as u64 {
                    if let Some(id) = draft.index.checked_add(distance) {
                        retention_ids.insert(id);
                    }
                }
            }
        }
    }
    draft.retention_deadlines = renewal_ids
        .difference(&retention_ids)
        .filter_map(|id| {
            draft
                .service
                .object_manifests
                .retained_manifest(*id)
                .map(|record| (*id, record.expires_at_ms))
        })
        .collect();
    draft.retentions = retention_ids
        .into_iter()
        .map(|id| (id, draft.service.object_manifests.retained_arc(id)))
        .collect();
    let mut staged_ids = BTreeSet::new();
    for request in queued.iter().take(PROPOSALS_PER_BATCH) {
        if let MetaRequest::StagedAllocation(command) = &request.request {
            if matches!(command.action, 3 | 4 | 8 | 9 | 11 | 12) {
                staged_ids.insert(command.allocation_id);
            }
            if matches!(command.action, 1 | 12) {
                for distance in 1..=PROPOSALS_PER_BATCH as u64 {
                    if let Some(id) = draft.index.checked_add(distance) {
                        staged_ids.insert(id);
                    }
                }
            }
        }
    }
    draft.staging_allocations = staged_ids
        .into_iter()
        .map(|id| {
            (
                id,
                draft
                    .service
                    .object_manifests
                    .staged_allocation(id)
                    .cloned(),
            )
        })
        .collect();
    let mut bytes = 0usize;
    let mut payloads = Vec::new();
    for _ in 0..PROPOSALS_PER_BATCH {
        let Some(request) = queued.pop_front() else {
            break;
        };
        if request.deadline <= Instant::now() {
            request
                .reply
                .finish(Err(refused("metadata request expired before proposal")));
            continue;
        }
        let admission = if let MetaRequest::Features(command) = &request.request {
            feature_admission::check_feature_request(draft.service, command, membership)
        } else {
            Ok(())
        };
        let (outcome, reply, native) = match admission
            .and_then(|_| prepare_with(draft.service, &request.request, limit, groups, live, request.reply.admission.as_ref()))
        {
            Ok(prepared) => (prepared.payload, prepared.reply.map(Ok), prepared.native),
            Err(error) => (Vec::new(), Some(Err(error)), None),
        };
        let entry = Entry {
            chunk_outcome: Vec::new(),
            version: 1,
            catalog_outcome: Vec::new(),
            outcome,
        };
        let length = entry.encoded_len();
        if !prepared.is_empty() && bytes.saturating_add(length) > PACKET_LIMIT / 2 {
            queued.push_front(request);
            break;
        }
        if length > PACKET_LIMIT / 2 {
            request
                .reply
                .finish(Err(refused("metadata proposal exceeds batch byte limit")));
            break;
        }
        request.progress.mark(RequestPhase::ProposalCompletion);
        // Prepare the next outcome against this prefix, but restore the live
        // service before admission, Ready processing, or any client reply.
        if !entry.outcome.is_empty() {
            if let Err(error) =
                apply_prepared(draft.service, &entry.outcome, native, payloads.len())
            {
                // A prepared outcome that does not apply to the draft is THIS request's failure, never the
                // worker's: it is refused alone, with an error that says nothing was published (so a client
                // may retry), and the batch stops here. The failed apply may have left a partial change in the
                // draft, so nothing more is prepared against it: dropping the draft below restores the live
                // service exactly as it was before the batch, the outcomes already prepared are proposed, and
                // the requests still queued are prepared against the clean state in the next round. Before this
                // the error aborted the whole worker, and with it every request queued behind this one.
                request.reply.finish(Err(ObjectError::PreconditionFailed(format!(
                    "the metadata outcome could not be applied after preparation; nothing was published: {error}"
                ))));
                break;
            }
        }
        payloads.push(entry.encode_to_vec());
        #[cfg(test)]
        request.progress.trace_work_ready();
        prepared.push((request, reply));
        bytes += length;
    }
    drop(draft);
    Ok(payloads)
}

#[cfg(test)]
fn prepare(
    service: &mut MatrixMetaService,
    request: &MetaRequest,
    limit: usize,
    groups: &super::ChunkGroupCatalog,
) -> Result<(Vec<u8>, Option<MetaReply>), ObjectError> {
    let prepared = prepare_with(service, request, limit, groups, None, None)?;
    Ok((prepared.payload, prepared.reply))
}

struct PreparedOutcome {
    payload: Vec<u8>,
    reply: Option<MetaReply>,
    // The leader can install the state built during native admission.
    // Committed entries still use the existing canonical decoder on every replica.
    native: Option<crate::native_object_outcome::NativeDraft>,
}

fn prepare_with(
    service: &mut MatrixMetaService,
    request: &MetaRequest,
    limit: usize,
    groups: &super::ChunkGroupCatalog,
    live: Option<&LeaderLiveness>,
    admission: Option<&super::metadata_tenant_admission::Permit>,
) -> Result<PreparedOutcome, ObjectError> {
    if let MetaRequest::NativeObject(command) = request {
        if !command.is_read() {
            groups.check_request(request)?;
            let prepared = super::native_object_commands::prepare_with_draft(
                service,
                groups,
                command,
                limit,
                super::staged_lease_sweeper::now_ms()?,
                admission,
            )?;
            return Ok(PreparedOutcome {
                payload: prepared.payload,
                reply: Some(prepared.reply),
                native: Some(prepared.draft),
            });
        }
    }
    let (payload, reply) = prepare_with_inner(service, request, limit, groups, live)?;
    if service
        .cluster_features
        .has(crate::cluster_features::FEATURE_NATIVE_OBJECT_STATE)
        && payload.starts_with(crate::placement_outcome::PLACEMENT_OUTCOME_MAGIC)
    {
        PlacementOutcome::from_payload(&payload)?.check_legacy_namespace(service)?;
    }
    Ok(PreparedOutcome {
        payload,
        reply,
        native: None,
    })
}
fn prepare_with_inner(
    service: &mut MatrixMetaService,
    request: &MetaRequest,
    limit: usize,
    groups: &super::ChunkGroupCatalog,
    live: Option<&LeaderLiveness>,
) -> Result<(Vec<u8>, Option<MetaReply>), ObjectError> {
    let stamped = if matches!(request, MetaRequest::ReportChunkNode { .. }) {
        Some(super::health_report::stamp(request.clone(), service)?)
    } else {
        None
    };
    let request = stamped.as_ref().unwrap_or(request);
    groups.check_request(request)?;
    if let MetaRequest::Features(command) = request {
        if !command.is_read() {
            return Ok(match super::features_commands::prepare(service, command)? {
                Some(outcome) => {
                    let after = outcome
                        .features
                        .as_ref()
                        .and_then(|change| change.after.clone())
                        .ok_or_else(|| {
                            ObjectError::Corruption("feature outcome lacks its result".into())
                        })?;
                    (outcome.to_payload()?, Some(MetaReply::Features(after)))
                }
                None => (
                    Vec::new(),
                    Some(super::features_commands::reply(&service.cluster_features)),
                ),
            });
        }
    }
    if let MetaRequest::LogChunk(command) = request {
        if !command.is_read() {
            return Ok(
                match super::log_chunk_commands::prepare(
                    service,
                    groups,
                    command,
                    super::staged_lease_sweeper::now_ms()?,
                )? {
                    super::log_chunk_commands::Decision::Change(outcome, reply) => {
                        (outcome.to_payload()?, Some(reply))
                    }
                    super::log_chunk_commands::Decision::Unchanged(reply) => {
                        (Vec::new(), Some(reply))
                    }
                },
            );
        }
    }
    if let MetaRequest::StagedAllocation(command) = request {
        if !command.is_read() {
            let (outcome, reply) =
                super::staged_allocation_commands::prepare(service, groups, command, limit)?;
            return Ok((outcome.to_payload()?, Some(reply)));
        }
    }
    if let MetaRequest::ManifestRetention(command) = request {
        if !command.is_read() {
            let (outcome, reply) = super::meta_server::decide_retention(service, command, limit)?;
            return Ok((outcome.to_payload()?, Some(reply)));
        }
    }
    if let MetaRequest::AllocateObjectPages { page_count } = request {
        let (decided, reply) = super::meta_server::decide_allocation(service, *page_count, limit)?;
        return Ok((decided.to_payload()?, Some(reply)));
    }
    if let MetaRequest::PublishManifest {
        outcome,
        update_time_ms,
    } = request
    {
        let (decided, reply) =
            super::meta_server::decide_manifest(service, outcome.clone(), *update_time_ms, limit)?;
        return Ok((decided.to_payload()?, Some(reply)));
    }

    // Set only when the leader's own memory decided who expires: the outcome then names exactly that set.
    let mut exact: Option<Vec<String>> = None;
    let (nodes, object) = match request {
        MetaRequest::HeartbeatRootNode { node_id, .. }
        | MetaRequest::HeartbeatChunkNode { node_id, .. } => (vec![node_id.clone()], None),
        MetaRequest::ExpireRootNodeHeartbeats { ttl_ms, now_ms } => {
            let mut nodes = super::meta_server::expired_node_ids(service, *ttl_ms, *now_ms)?;
            if let Some(live) = live.filter(|live| live.active()) {
                nodes = filter_expired(live, groups, nodes, *ttl_ms, *now_ms);
                exact = Some(nodes.clone());
            }
            if nodes.is_empty() {
                // Keep the read barrier, without cloning or logging the whole roster.
                return Ok((Vec::new(), Some(MetaReply::Expired { offline_count: 0 })));
            }
            (nodes, None)
        }
        MetaRequest::CommitObjectPlacement { placement, .. }
        | MetaRequest::CommitObjectPlacementIfCurrent { placement, .. } => {
            let object = super::meta_message::object_id(&placement.bucket, &placement.key);
            let mut nodes = placement.node_ids.clone();
            if let Some(previous) = service.placements.get(&object) {
                nodes.extend(previous.node_ids.iter().cloned());
            }
            (nodes, Some(object))
        }
        _ => return Ok((Vec::new(), None)),
    };
    let nodes = groups.affected_nodes(nodes);
    let before = PlacementOutcome::capture(service, nodes.clone(), object.clone())?;
    // The worker exclusively owns this service. Keep the entire roster available to
    // validation, but save only records these three mutation kinds can change.
    let draft = PlacementDraft::new(service, nodes, object);
    let reply = match &exact {
        Some(ids) => {
            let offline_count = draft.service.expire_nodes(ids);
            groups.project(draft.service, ids);
            MetaReply::Expired { offline_count }
        }
        None => apply_with_groups(draft.service, request.clone(), limit, groups)?,
    };
    let payload = before.finish(draft.service)?.to_payload()?;
    // Restore before the caller can propose, acknowledge, or handle another request.
    drop(draft);
    Ok((payload, Some(reply)))
}

/// Everything a log chunk command can change, named before the command is applied to a draft:
/// the object (its manifest and placement), the nodes of the groups it holds or opens a chunk in
/// (their capacity moves with the placement), and the writer leases it touches.
fn log_chunk_records(
    service: &MatrixMetaService,
    command: &super::log_chunk_commands::LogChunkRequest,
    nodes: &mut BTreeSet<String>,
    objects: &mut BTreeSet<crate::ObjectId>,
    lease_keys: &mut BTreeSet<(String, String)>,
) {
    match command.action {
        super::log_chunk_commands::ACTION_RENEW => {
            lease_keys.extend(
                command
                    .renewals
                    .iter()
                    .map(|lease| (lease.bucket.clone(), lease.key.clone())),
            );
        }
        super::log_chunk_commands::ACTION_SWEEP => {
            lease_keys.extend(
                command
                    .drops
                    .iter()
                    .map(|lease| (lease.bucket.clone(), lease.key.clone())),
            );
        }
        _ => {
            let id = crate::ObjectId::new(command.bucket.clone(), command.key.clone());
            if let Some(placement) = service.placements.get(&id) {
                nodes.extend(placement.node_ids.iter().cloned());
            } else if let Some(current) = service.object_manifests.get(&id) {
                nodes.extend(current.extents.iter().map(|extent| extent.group.clone()));
            }
            nodes.insert(command.group.clone());
            objects.insert(id);
            lease_keys.insert((command.bucket.clone(), command.key.clone()));
        }
    }
}

/// Undo state for the closed set of placement mutations admitted by `prepare`.
/// Never use this for membership, health reports, or other metadata operations.
struct PlacementDraft<'a> {
    native: Option<(crate::native_object_state::NativeObjectState, crate::log_chunk_outcome::WriterLeaseTable)>,
    native_name_catalog: Option<crate::chunk_catalog::ChunkCatalog>,
    chunks: Vec<(crate::ObjectId, Option<std::sync::Arc<crate::chunk_manifest::ChunkManifest>>)>,
    chunk_revision: u64,
    service: &'a mut MatrixMetaService,
    nodes: Vec<crate::PlacementNode>,
    objects: Vec<(
        crate::ObjectId,
        Option<crate::ObjectPlacement>,
        Option<std::sync::Arc<crate::object_manifest::ManifestEntry>>,
    )>,
    index: u64,
    retentions: Vec<(
        u64,
        Option<std::sync::Arc<crate::manifest_retention::RetainedManifest>>,
    )>,
    retention_deadlines: Vec<(u64, u64)>,
    staging_allocations: Vec<(u64, Option<crate::staged_allocation::StagedAllocation>)>,
    publication_fence: u64,
    /// The cluster feature set as it stood: a declaration or a raise prepared against the draft
    /// changes it, and the live service must not keep that before the entry commits.
    features: crate::cluster_features::ClusterFeatures,
    /// The writer lease each named object held before the draft: `None` if it held none.
    leases: Vec<(
        (String, String),
        Option<crate::log_chunk_outcome::WriterLease>,
    )>,
}
impl<'a> PlacementDraft<'a> {
    fn new(
        service: &'a mut MatrixMetaService,
        nodes: Vec<String>,
        object: Option<crate::ObjectId>,
    ) -> Self {
        Self::with_records(service, nodes, object.into_iter().collect())
    }
    fn with_records(
        service: &'a mut MatrixMetaService,
        nodes: Vec<String>,
        objects: Vec<crate::ObjectId>,
    ) -> Self {
        let nodes = nodes.iter().map(|id| service.nodes[id].clone()).collect();
        let objects = objects
            .into_iter()
            .map(|id| {
                let previous = service.placements.get(&id).cloned();
                let manifest = service.object_manifests.entry_arc(&id);
                (id, previous, manifest)
            })
            .collect();
        let index = service.placement_commit_index;
        let publication_fence = service.object_manifests.publication_fence();
        let features = service.cluster_features.clone();
        let chunk_revision = service.chunk_catalog.revision();
        Self {
            native: None,
            native_name_catalog: None,
            chunks: Vec::new(),
            chunk_revision,
            service,
            nodes,
            objects,
            index,
            retentions: Vec::new(),
            retention_deadlines: Vec::new(),
            staging_allocations: Vec::new(),
            publication_fence,
            features,
            leases: Vec::new(),
        }
    }
}
impl Drop for PlacementDraft<'_> {
    fn drop(&mut self) {
        self.service.cluster_features = std::mem::take(&mut self.features);
        self.service
            .object_manifests
            .restore_publication_fence(self.publication_fence);
        for (id, previous) in self.staging_allocations.drain(..) {
            self.service.object_manifests.restore_staging(id, previous);
        }
        for (id, previous) in self.retentions.drain(..) {
            self.service
                .object_manifests
                .restore_retention_arc(id, previous);
        }
        for (id, deadline) in self.retention_deadlines.drain(..) {
            self.service
                .object_manifests
                .restore_retention_deadline(id, deadline);
        }
        for node in self.nodes.drain(..) {
            self.service.nodes.insert(node.node_id.clone(), node);
        }
        for (id, previous, manifest) in self.objects.drain(..) {
            self.service
                .object_manifests
                .restore_entry_arc(id.clone(), manifest);
            if let Some(previous) = previous {
                self.service.placements.insert(id, previous);
            } else {
                self.service.placements.remove(&id);
            }
        }
        for ((bucket, key), lease) in self.leases.drain(..) {
            self.service
                .writer_leases
                .restore(&bucket, &key, lease.as_ref());
        }
        for (id, entry) in self.chunks.drain(..) {
            self.service.chunk_catalog.restore_entry(&id, entry, self.chunk_revision);
        }
        if let Some(catalog) = self.native_name_catalog.take() {
            self.service.chunk_catalog = catalog;
        }
        if let Some((state, leases)) = self.native.take() {
            self.service.native_objects = state;
            self.service.writer_leases = leases;
        }
        self.service.placement_commit_index = self.index;
        self.service.invalidate_snapshot_export_cache();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{ChunkGroupCatalog, ChunkGroupConfig, ChunkGroupIdentity};
    use crate::{ObjectId, ObjectPlacement, PlacementNode};
    use std::sync::mpsc::Receiver;

    #[test]
    fn committed_metadata_entry_borrows_only_canonical_outcomes() {
        for length in [1, 127, 128, 16_384] {
            let body = vec![0x55; length];
            for version in 1..=3 {
                let mut entry = Entry { version, ..Default::default() };
                match version {
                    1 => entry.outcome = body.clone(),
                    2 => entry.catalog_outcome = body.clone(),
                    3 => entry.chunk_outcome = body.clone(),
                    _ => unreachable!(),
                }
                let frame = entry.encode_to_vec();
                let (actual_version, payload) = committed_entry(&frame).unwrap();
                assert_eq!(actual_version as u32, version);
                assert_eq!(payload, body.as_slice());
                assert_eq!(payload.as_ptr(), frame[frame.len() - length..].as_ptr());
            }
        }
        assert_eq!(committed_entry(&[0x08, 1]), Some((1, &[][..])));
        for malformed in [
            &[0x08, 0x81, 0][..],
            &[0x08, 4],
            &[0x08, 2],
            &[0x08, 1, 0x12, 0],
            &[0x08, 2, 0x12, 1, 7],
            &[0x08, 1, 0x12, 0x81, 0, 7],
            &[0x08, 1, 0x12, 2, 7],
            &[0x08, 1, 0x12, 1, 7, 0x1a, 1, 7],
            &[0x12, 1, 7, 0x08, 1],
        ] {
            assert!(committed_entry(malformed).is_none(), "{malformed:?}");
        }
    }

    fn fixture(count: usize, objects: usize) -> (MatrixMetaService, ChunkGroupCatalog) {
        let groups = ChunkGroupCatalog::new(
            (0..count)
                .map(|g| {
                    let port = 10000 + g * 6;
                    ChunkGroupConfig {
                        placement_id: format!("group-{g}"),
                        failure_domain: format!("rack-{g}"),
                        identity: Some(ChunkGroupIdentity {
                            bootstrap_voters: Vec::new(),
                            bootstrap_id: 0,
                            version: 1,
                            group_id: g as u64 + 1,
                            node_id: 1,
                            capacity_bytes: 1 << 30,
                            max_pages: 1024,
                            voters: vec![1, 2, 3],
                            peer_endpoints: (0..3)
                                .map(|v| format!("127.0.0.1:{}", port + v))
                                .collect(),
                        }),
                        api_endpoints: (3..6).map(|v| format!("127.0.0.1:{}", port + v)).collect(),
                        member_ids: (0..3).map(|v| format!("member-{g}-{v}")).collect(),
                    }
                })
                .collect(),
        )
        .unwrap();
        let mut service = MatrixMetaService::new();
        for group in groups.groups() {
            for (id, endpoint, eligible) in
                std::iter::once((&group.placement_id, &group.api_endpoints[0], true)).chain(
                    group
                        .member_ids
                        .iter()
                        .zip(&group.api_endpoints)
                        .map(|(id, ep)| (id, ep, false)),
                )
            {
                let index = service.nodes.len() as u64;
                service.nodes.insert(
                    id.clone(),
                    PlacementNode {
                        node_id: id.clone(),
                        endpoint: endpoint.clone(),
                        service_kind: "chunkserver".into(),
                        failure_domain: group.failure_domain.clone(),
                        metadata_eligible: false,
                        data_eligible: eligible,
                        gateway_eligible: false,
                        serves_page_tier: true,
                        metadata_value_bytes: 0,
                        capacity_bytes: 1 << 30,
                        used_bytes: 0,
                        committed_bytes: 0,
                        draining: false,
                        online: true,
                        last_heartbeat_ms: 1,
                        page_allocator_shard_index: index,
                        page_allocator_shard_count: (count * 4) as u64,
                        meta_health: Default::default(),
                        page_health: Default::default(),
                        chunk_health: Default::default(),
                    },
                );
            }
        }
        for n in 0..objects {
            let id = ObjectId::new("bucket", format!("object-{n}"));
            service.placements.insert(
                id.clone(),
                ObjectPlacement {
                    object_id: id,
                    version: 1,
                    length: 128,
                    node_ids: vec!["group-0".into()],
                    group_bytes: Vec::new(),
                    update_time_ms: 1,
                },
            );
        }
        service.nodes.get_mut("group-0").unwrap().committed_bytes = objects as u64 * 128;
        service.placement_commit_index = (service.nodes.len() + objects) as u64;
        groups.validate_roster(&service).unwrap();
        (service, groups)
    }

    #[test]
    fn catalog_reads_queue_while_only_bootstrap_identity_bypasses_consensus() {
        let (requests, receiver) = mpsc::sync_channel(1);
        let mut consensus = MetaConsensus {
            progress: WorkerProgress::new(),
            node_count: 4,
            identity: super::super::MetaGroupIdentity {
                bootstrap_voters: Vec::new(),
                version: 1,
                group_id: 1,
                node_id: 1,
                voters: vec![1],
                peer_endpoints: vec!["127.0.0.1:9999".into()],
                bootstrap_id: 1,
            },
            reply_limit: 4096,
            requests,
            wake: None,
            timeout: Duration::from_millis(1),
            stop: Arc::new(ServerShutdown::default()),
            failed: Arc::new(AtomicBool::new(false)),
            handles: Mutex::new(vec![]),
        };
        let request = MetaRequest::ReadChunkGroup {
            placement_id: "group-0".into(),
        };
        // With no worker, catalog reads must time out instead of returning a
        // bootstrap copy. The request is queued for the worker's read barrier.
        assert!(consensus.request(request.clone(), None).is_err());
        assert_eq!(receiver.try_recv().unwrap().request, request);
        // The caller can time out while the worker still owns the queued mutation.
        let tenant = super::super::NativeTenantAdmission::parse(
            &format!("{} service", "01".repeat(32)),
            std::num::NonZeroUsize::new(1).unwrap(),
        ).unwrap();
        let permit = tenant.reserve(Some([1; 32])).unwrap();
        let mutation = MetaRequest::NativeObject(super::super::native_object_commands::tests::begin_request("admission"));
        assert!(consensus.request(mutation, Some(permit)).is_err());
        assert!(tenant.reserve(Some([1; 32])).is_err());
        let queued = receiver.try_recv().unwrap();
        queued.reply.finish(Err(refused("test completion after timeout")));
        assert!(tenant.reserve(Some([1; 32])).is_ok());
        assert!(matches!(
            consensus.request(MetaRequest::GroupIdentity, None),
            Ok(MetaReply::GroupIdentity(_))
        ));
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        consensus.reply_limit = 1;
        assert!(consensus.request(MetaRequest::GroupIdentity, None).is_err());
        consensus.reply_limit = 4096;
        consensus.failed.store(true, Ordering::SeqCst);
        assert!(consensus.request(request.clone(), None).is_err());
        consensus.failed.store(false, Ordering::SeqCst);
        consensus.stop.stop();
        assert!(consensus.request(request, None).is_err());
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
    }

    #[test]
    fn automatic_health_survives_clock_rollback_and_snapshot_recovery() {
        let (mut service, groups) = fixture(1, 0);
        service
            .nodes
            .get_mut("member-0-0")
            .unwrap()
            .last_heartbeat_ms = u64::MAX;
        service.invalidate_snapshot_export_cache();
        let request = MetaRequest::ReportChunkNode {
            node_id: "member-0-0".into(),
            expected_endpoint: "127.0.0.1:10003".into(),
            used_bytes: 256,
            capacity_bytes: 1 << 30,
            online: true,
        };
        for used in [256, 257] {
            let mut request = request.clone();
            if let MetaRequest::ReportChunkNode { used_bytes, .. } = &mut request {
                *used_bytes = used;
            }
            let before = state(&service);
            let (payload, reply) = prepare(&mut service, &request, 65536, &groups).unwrap();
            assert_eq!(
                state(&service),
                before,
                "preparation must remain speculative"
            );
            let Some(MetaReply::PlacementNode(node)) = reply else {
                panic!("missing health reply")
            };
            assert_eq!(node.last_heartbeat_ms, u64::MAX);
            assert_eq!(node.used_bytes, used);
            PlacementOutcome::from_payload(&payload)
                .unwrap()
                .apply(&mut service)
                .unwrap();
            assert_eq!(service.nodes["member-0-0"].last_heartbeat_ms, u64::MAX);
            assert_eq!(service.nodes["member-0-0"].used_bytes, used);
            let snapshot = service.export_snapshot();
            service = restore_snapshot(snapshot, &groups).unwrap();
        }
        let before = state(&service);
        let mut explicit = heartbeat();
        if let MetaRequest::HeartbeatChunkNode { now_ms, .. } = &mut explicit {
            *now_ms = u64::MAX - 1;
        }
        assert!(prepare(&mut service, &explicit, 65536, &groups).is_err());
        assert_eq!(state(&service), before);
        let mut other = request;
        if let MetaRequest::ReportChunkNode {
            node_id,
            expected_endpoint,
            ..
        } = &mut other
        {
            *node_id = "member-0-1".into();
            *expected_endpoint = "127.0.0.1:10004".into();
        }
        let (_, reply) = prepare(&mut service, &other, 65536, &groups).unwrap();
        let Some(MetaReply::PlacementNode(node)) = reply else {
            panic!("missing other report")
        };
        assert!(
            node.last_heartbeat_ms < u64::MAX,
            "the floor belongs to one node"
        );
    }

    #[test]
    fn received_health_preparation_restores_state_and_replays_decided_time() {
        let (mut service, groups) = fixture(1, 0);
        let before = state(&service);
        let request = MetaRequest::ReportChunkNode {
            node_id: "member-0-0".into(),
            expected_endpoint: "127.0.0.1:10003".into(),
            used_bytes: 256,
            capacity_bytes: 1 << 30,
            online: true,
        };
        let earliest = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let (payload, reply) = prepare(&mut service, &request, 65536, &groups).unwrap();
        let latest = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        assert_eq!(state(&service), before);
        let Some(MetaReply::PlacementNode(node)) = reply else {
            panic!("missing health reply")
        };
        assert!((earliest..=latest).contains(&node.last_heartbeat_ms));
        let mut recovered = service.clone();
        PlacementOutcome::from_payload(&payload)
            .unwrap()
            .apply(&mut recovered)
            .unwrap();
        assert_eq!(
            recovered.nodes["member-0-0"].last_heartbeat_ms,
            node.last_heartbeat_ms
        );
        assert_eq!(recovered.nodes["member-0-0"].used_bytes, 256);
        assert!(apply_with_groups(&mut service, request.clone(), 65536, &groups).is_err());
        assert_eq!(state(&service), before);
        let mut invalid = request.clone();
        if let MetaRequest::ReportChunkNode {
            expected_endpoint, ..
        } = &mut invalid
        {
            *expected_endpoint = "127.0.0.1:1".into();
        }
        assert!(prepare(&mut service, &invalid, 65536, &groups).is_err());
        assert_eq!(state(&service), before);
        if let MetaRequest::ReportChunkNode { capacity_bytes, .. } = &mut invalid {
            *capacity_bytes = 512;
        }
        assert!(prepare(&mut service, &invalid, 65536, &groups).is_err());
        assert_eq!(state(&service), before);
    }

    fn heartbeat() -> MetaRequest {
        MetaRequest::HeartbeatChunkNode {
            node_id: "member-0-0".into(),
            expected_endpoint: "127.0.0.1:10003".into(),
            used_bytes: 256,
            capacity_bytes: 1 << 30,
            online: true,
            now_ms: 2,
        }
    }
    fn placement(service: &MatrixMetaService, key: &str) -> MetaRequest {
        let plan = service
            .plan_object_placement(ObjectId::new("bucket", key), 256, 1)
            .unwrap();
        MetaRequest::CommitObjectPlacement {
            placement: super::super::meta_message::CommittedPlacement {
                bucket: "bucket".into(),
                key: key.into(),
                version: 2,
                length: 256,
                node_ids: plan.node_ids,
                update_time_ms: 2,
            },
            expected_plan_checksum: plan.plan_checksum,
        }
    }
    fn state(service: &MatrixMetaService) -> (Vec<u8>, String) {
        (
            service.export_snapshot().to_bytes().unwrap(),
            service.placement_state_fingerprint(),
        )
    }
    fn compare_preparation(
        service: &mut MatrixMetaService,
        groups: &ChunkGroupCatalog,
        request: MetaRequest,
    ) {
        let saved = state(service);
        let mut candidate = service.clone();
        let object = match &request {
            MetaRequest::CommitObjectPlacement { placement, .. } => Some(ObjectId::new(
                placement.bucket.clone(),
                placement.key.clone(),
            )),
            _ => None,
        };
        let before =
            PlacementOutcome::capture(service, service.nodes.keys().cloned().collect(), object)
                .unwrap();
        let reply =
            apply_with_groups(&mut candidate, request.clone(), 16 * 1024 * 1024, groups).unwrap();
        let expected = before.finish(&candidate).unwrap().to_payload().unwrap();
        let (actual, actual_reply) = prepare(service, &request, 16 * 1024 * 1024, groups).unwrap();
        assert_eq!(state(service), saved, "preparation changed committed state");
        assert_eq!(actual_reply, Some(reply));
        assert_eq!(actual, expected);
        PlacementOutcome::from_payload(&actual)
            .unwrap()
            .apply(service)
            .unwrap();
        assert_eq!(state(service), state(&candidate));
    }

    #[test]
    fn deferred_metadata_sealing_preserves_captured_roster_and_placements() {
        let (mut service, groups) = fixture(1, 30);
        let expected = service.export_snapshot();
        let captured = service.capture_checkpoint_snapshot();
        apply_with_groups(&mut service, heartbeat(), 16 * 1024 * 1024, &groups).unwrap();
        let sealed = std::thread::spawn(move || {
            let mut captured = captured.into_snapshot();
            assert!(captured.checksum.is_empty());
            captured.checksum = captured.checksum_material_hash();
            captured
        })
        .join()
        .unwrap();
        assert_eq!(sealed, expected);
        assert_eq!(sealed.to_bytes().unwrap(), expected.to_bytes().unwrap());
        assert_ne!(sealed, service.export_snapshot());
        sealed.validate().unwrap();
    }
    #[test]
    fn application_checkpoint_restores_placement_health_and_checks_catalog() {
        let (mut service, groups) = fixture(4, 30);
        apply_with_groups(&mut service, heartbeat(), 16 * 1024 * 1024, &groups).unwrap();
        let saved = state(&service);
        let id = LogId {
            index: 150,
            term: 9,
        };
        let bytes =
            Image::new(1, id.clone(), saved.0.clone(), groups.to_bytes().unwrap()).encode_to_vec();
        let mut streamed = Vec::new();
        crate::cluster::meta_checkpoint::capture(
            service.export_snapshot(),
            groups.to_bytes().unwrap(),
            id.clone(),
        )
        .unwrap()
        .unwrap()
        .read_to_end(&mut streamed)
        .unwrap();
        for encoded in [&bytes, &streamed] {
            let restored = restore_checkpoint(encoded, id.clone(), &groups).unwrap();
            assert_eq!(state(&restored), saved);
            assert!(
                restore_checkpoint(encoded, id.clone(), &ChunkGroupCatalog::default()).is_err()
            );
        }
        assert!(restore_checkpoint(&bytes, id, &ChunkGroupCatalog::default()).is_err());
        assert_eq!(state(&service), saved);
    }
    #[test]
    fn preparation_restores_state_and_replays_identical_outcomes() {
        let (mut service, groups) = fixture(32, 1000);
        compare_preparation(&mut service, &groups, heartbeat());
        assert_eq!(service.nodes["group-0"].used_bytes, 256);
        let new = placement(&service, "new-object");
        compare_preparation(&mut service, &groups, new);
        let replacement = placement(&service, "object-0");
        compare_preparation(&mut service, &groups, replacement);
        compare_preparation(
            &mut service,
            &groups,
            MetaRequest::ExpireRootNodeHeartbeats {
                ttl_ms: 1,
                now_ms: 5,
            },
        );
        assert!(service.nodes.values().all(|n| !n.online));
        let saved = state(&service);
        let (payload, reply) = prepare(
            &mut service,
            &MetaRequest::ExpireRootNodeHeartbeats {
                ttl_ms: 1,
                now_ms: 6,
            },
            65536,
            &groups,
        )
        .unwrap();
        assert!(payload.is_empty());
        assert_eq!(reply, Some(MetaReply::Expired { offline_count: 0 }));
        assert_eq!(state(&service), saved);
    }
    /// Two writers publish the next generation of ONE object in one batch (or in two consecutive ones): the first
    /// wins, and the second, which still expects the generation the first replaced, is a PRECONDITION failure
    /// that the SDK reads as "not published, re-read and retry". It was reported as a Corruption, "manifest
    /// publication placement binding mismatch", because the placement record already followed the first
    /// writer's manifest and the binding was checked before the expected state: a lost race looked like a
    /// publication that might have landed (an unconfirmed 503), the failure seen with concurrent writers to one key.
    #[test]
    fn a_writer_that_lost_the_race_for_its_object_gets_a_precondition_failure_not_a_binding_mismatch() {
        use crate::object_manifest::{ManifestOutcome, ObjectManifest};
        let (mut service, groups) = fixture(1, 0);
        let (_files, peer) = batch_peer();
        let manifest = |generation| ObjectManifest {
            format_version: 2,
            bucket: "bucket".into(),
            key: "contended".into(),
            generation,
            ..Default::default()
        };
        let first = manifest(1);
        PlacementOutcome::publish_manifest(&service, ManifestOutcome::decide(None, first.clone()).unwrap(), 0)
            .unwrap()
            .apply(&mut service)
            .unwrap();
        let writer = || MetaRequest::PublishManifest {
            outcome: ManifestOutcome::decide(Some(first.clone()), manifest(2)).unwrap(),
            update_time_ms: 0,
        };
        // the same batch
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut queue = VecDeque::new();
        let (a, _reply_a) = queued(writer(), deadline);
        let (b, _reply_b) = queued(writer(), deadline);
        queue.push_back(a);
        queue.push_back(b);
        let (payloads, prepared) = prepare_batch(&mut service, &groups, 65536, &mut queue, None, &peer.membership()).unwrap();
        assert_eq!((payloads.len(), prepared.len()), (2, 2));
        assert!(matches!(prepared[0].1, Some(Ok(_))), "the first writer is admitted");
        match &prepared[1].1 {
            Some(Err(ObjectError::PreconditionFailed(message))) => {
                assert!(message.contains("object manifest changed before publication"), "{message}")
            }
            other => panic!("the writer that lost the race must get a precondition failure: {other:?}"),
        }
        // consecutive batches: the first writer's outcome is committed, then the second writer arrives
        let committed = PlacementOutcome::from_payload(&Entry::decode(payloads[0].as_slice()).unwrap().outcome).unwrap();
        committed.apply(&mut service).unwrap();
        let (late, _reply) = queued(writer(), deadline);
        let mut queue = VecDeque::from([late]);
        let (_, prepared) = prepare_batch(&mut service, &groups, 65536, &mut queue, None, &peer.membership()).unwrap();
        assert!(
            matches!(&prepared[0].1, Some(Err(ObjectError::PreconditionFailed(message))) if message.contains("object manifest changed before publication")),
            "{:?}",
            prepared[0].1
        );
    }
    #[test]
    fn preparation_restores_rejections_errors_and_unwinding() {
        let (mut service, groups) = fixture(2, 1);
        let saved = state(&service);
        let mut invalid = heartbeat();
        if let MetaRequest::HeartbeatChunkNode { capacity_bytes, .. } = &mut invalid {
            *capacity_bytes = 0;
        }
        assert!(prepare(&mut service, &invalid, 65536, &groups).is_err());
        assert_eq!(state(&service), saved);
        for panic in [false, true] {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                || -> Result<(), ObjectError> {
                    let draft = PlacementDraft::new(
                        &mut service,
                        groups.affected_nodes(vec!["member-0-0".into()]),
                        None,
                    );
                    apply_with_groups(draft.service, heartbeat(), 65536, &groups)?;
                    assert_eq!(draft.service.nodes["group-0"].used_bytes, 256);
                    if panic {
                        panic!("injected preparation unwind");
                    }
                    Err(ObjectError::InvalidArgument(
                        "injected preparation failure".into(),
                    ))
                },
            ));
            if panic {
                assert!(result.is_err());
            } else {
                assert!(result.unwrap().is_err());
            }
            assert_eq!(state(&service), saved);
        }
        // Full-roster allocator checks must still see nodes outside the undo set.
        let groups = ChunkGroupCatalog::default();
        service
            .nodes
            .get_mut("group-1")
            .unwrap()
            .page_allocator_shard_index = service.nodes["group-0"].page_allocator_shard_index;
        service.invalidate_snapshot_export_cache();
        let saved = state(&service);
        let invalid = MetaRequest::HeartbeatRootNode {
            node_id: "group-0".into(),
            used_bytes: 256,
            capacity_bytes: 1 << 30,
            draining: false,
            online: true,
            now_ms: 2,
        };
        assert!(prepare(&mut service, &invalid, 65536, &groups).is_err());
        assert_eq!(state(&service), saved);
    }
    #[test]
    fn preparation_restores_placement_when_outcome_exceeds_limit() {
        let (mut service, groups) = fixture(1, 0);
        let key = "k".repeat(4 * 1024 * 1024);
        let request = placement(&service, &key);
        apply_with_groups(&mut service, request, 16 * 1024 * 1024, &groups).unwrap();
        let mut request = placement(&service, &key);
        if let MetaRequest::CommitObjectPlacement { placement, .. } = &mut request {
            placement.version = 3;
        }
        let saved = state(&service);
        let captured = service.capture_checkpoint_snapshot();
        let expected = service.export_snapshot();
        let error = prepare(&mut service, &request, 16 * 1024 * 1024, &groups).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("placement outcome exceeds size limit"),
            "{error}"
        );
        assert_eq!(state(&service), saved);
        let mut captured = captured.into_snapshot();
        captured.checksum = captured.checksum_material_hash();
        assert_eq!(captured, expected);
    }

    struct PeerFiles(PathBuf);
    impl Drop for PeerFiles {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    fn batch_peer() -> (PeerFiles, DurablePeer) {
        let root = std::env::temp_dir().join(format!(
            "metadata-batch-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&root).unwrap();
        let files = PeerFiles(root);
        let mut peer = DurablePeer::open(PeerOptions {
            node_id: 1,
            group_id: 19,
            voters: vec![1],
            wal_path: files.0.join("peer.wal"),
        })
        .unwrap();
        for _ in 0..30 {
            peer.tick().unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
            if peer.is_leader() {
                break;
            }
        }
        assert!(peer.is_leader());
        (files, peer)
    }
    fn report(used: u64) -> MetaRequest {
        MetaRequest::ReportChunkNode {
            node_id: "member-0-0".into(),
            expected_endpoint: "127.0.0.1:10003".into(),
            used_bytes: used,
            capacity_bytes: 1 << 30,
            online: true,
        }
    }
    fn steady(service: &mut MatrixMetaService, last_heartbeat_ms: u64) {
        let node = service.nodes.get_mut("member-0-0").unwrap();
        node.online = true;
        node.used_bytes = 256;
        node.capacity_bytes = 1 << 30;
        node.last_heartbeat_ms = last_heartbeat_ms;
        service.invalidate_snapshot_export_cache();
    }
    /// Submit one request through the real proposal path of a single voter and apply what commits.
    fn submit(
        peer: &mut DurablePeer,
        service: &mut MatrixMetaService,
        groups: &ChunkGroupCatalog,
        request: MetaRequest,
        suppress_ms: u64,
        now_ms: u64,
    ) -> (Receiver<Result<MetaReply, ObjectError>>, usize) {
        let (request, rx) = queued(request, Instant::now() + Duration::from_secs(30));
        let mut requests = VecDeque::from([request]);
        let mut pending = VecDeque::new();
        propose_batch_suppressing(
            peer,
            service,
            groups,
            65536,
            &mut requests,
            &mut pending,
            suppress_ms,
            now_ms,
        )
        .unwrap();
        let proposed = pending.len();
        peer.process_ready(|id, bytes| {
            apply_committed(service, groups, 65536, &mut pending, id, bytes)
        })
        .unwrap();
        (rx, proposed)
    }
    fn node_of(
        reply: Receiver<Result<MetaReply, ObjectError>>,
    ) -> crate::cluster::PlacementNodeSummary {
        match reply.try_recv().unwrap().unwrap() {
            MetaReply::PlacementNode(node) => node,
            other => panic!("unexpected reply {other:?}"),
        }
    }
    #[test]
    fn an_unchanged_health_report_costs_no_log_entry_and_every_change_is_replicated() {
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(2, 1);
        let now = wall_clock_ms();
        let window = 5_000;
        steady(&mut service, now - 1_000);
        let index = service.placement_commit_index;
        // Unchanged (usage moved far less than 1% of capacity): answered at once, nothing logged.
        let (rx, proposed) = submit(&mut peer, &mut service, &groups, report(266), window, now);
        assert_eq!(proposed, 0);
        assert_eq!(
            node_of(rx).last_heartbeat_ms,
            now - 1_000,
            "the stamp is not advanced"
        );
        assert_eq!(service.placement_commit_index, index);
        // Usage moved by 2% of capacity: replicated.
        let (rx, proposed) = submit(
            &mut peer,
            &mut service,
            &groups,
            report(256 + (1 << 30) / 50),
            window,
            now,
        );
        assert_eq!(proposed, 1);
        assert_eq!(node_of(rx).used_bytes, 256 + (1 << 30) / 50);
        assert_eq!(service.placement_commit_index, index + 1);
        // A stamp older than the window is refreshed even though nothing else changed.
        steady(&mut service, now - 6_000);
        let index = service.placement_commit_index;
        let (rx, proposed) = submit(&mut peer, &mut service, &groups, report(256), window, now);
        assert_eq!(proposed, 1);
        assert!(
            node_of(rx).last_heartbeat_ms >= now,
            "the keepalive advances the stamp"
        );
        assert_eq!(service.placement_commit_index, index + 1);
        // A node that was offline comes back through the log.
        steady(&mut service, now - 1_000);
        service.nodes.get_mut("member-0-0").unwrap().online = false;
        service.invalidate_snapshot_export_cache();
        let (rx, proposed) = submit(&mut peer, &mut service, &groups, report(256), window, now);
        assert_eq!(proposed, 1);
        assert!(node_of(rx).online);
        // A new capacity is replicated.
        steady(&mut service, now - 1_000);
        let mut resized = report(256);
        if let MetaRequest::ReportChunkNode { capacity_bytes, .. } = &mut resized {
            *capacity_bytes = 1 << 31;
        }
        let (_, proposed) = submit(&mut peer, &mut service, &groups, resized, window, now);
        assert_eq!(proposed, 1);
        // Suppression off (window zero) replicates every report, as before.
        steady(&mut service, now - 1_000);
        let (_, proposed) = submit(&mut peer, &mut service, &groups, report(256), 0, now);
        assert_eq!(proposed, 1);
        // A clock behind the stamp never suppresses.
        steady(&mut service, now + 5_000);
        let (_, proposed) = submit(&mut peer, &mut service, &groups, report(256), window, now);
        assert_eq!(proposed, 1);
    }
    #[test]
    fn a_report_for_the_wrong_endpoint_or_an_unknown_node_is_never_suppressed() {
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(2, 1);
        let now = wall_clock_ms();
        steady(&mut service, now - 1_000);
        let mut wrong = report(256);
        if let MetaRequest::ReportChunkNode {
            expected_endpoint, ..
        } = &mut wrong
        {
            *expected_endpoint = "127.0.0.1:1".into();
        }
        let (rx, _) = submit(&mut peer, &mut service, &groups, wrong, 5_000, now);
        assert!(
            rx.try_recv().unwrap().is_err(),
            "the ordinary path refuses a mismatched endpoint"
        );
        let mut unknown = report(256);
        if let MetaRequest::ReportChunkNode { node_id, .. } = &mut unknown {
            *node_id = "no-such-node".into();
        }
        let (rx, _) = submit(&mut peer, &mut service, &groups, unknown, 5_000, now);
        assert!(rx.try_recv().unwrap().is_err());
    }
    #[test]
    fn a_live_node_is_never_expired_while_its_reports_are_suppressed() {
        // The leader decides who is silent from the REPLICATED stamp (followers only apply the
        // outcome), so the suppression window must leave the stamp younger than the TTL for a
        // node that reports on time. Reports every 4 s for two minutes, expiry checked every second.
        for ttl in [15_000u64, 60_000] {
            let (mut service, _groups) = fixture(2, 1);
            let window = report_suppress_window(ttl);
            let mut t = 1_000_000u64;
            steady(&mut service, t);
            let mut replicated = 0;
            while t < 1_000_000 + 120_000 {
                t += 1_000;
                if (t - 1_000_000) % 4_000 == 0 {
                    let mut queue = VecDeque::new();
                    let (request, _rx) =
                        queued(report(256), Instant::now() + Duration::from_secs(30));
                    queue.push_back(request);
                    drop_unchanged_reports(&service, &mut queue, window, t);
                    if !queue.is_empty() {
                        // What the leader would replicate: the stamp becomes the leader clock.
                        service
                            .nodes
                            .get_mut("member-0-0")
                            .unwrap()
                            .last_heartbeat_ms = t;
                        replicated += 1;
                    }
                }
                service.expire_node_heartbeats(ttl, t).unwrap();
                assert!(
                    service.nodes["member-0-0"].online,
                    "expired at {t} with ttl {ttl}, window {window}"
                );
            }
            assert!(
                replicated < 30,
                "ttl {ttl}: {replicated} of 30 reports replicated"
            );
        }
        // A window as long as the TTL is exactly the bug this guards against.
        let (mut service, _groups) = fixture(2, 1);
        let mut t = 1_000_000u64;
        steady(&mut service, t);
        let mut expired = false;
        while t < 1_000_000 + 120_000 {
            t += 1_000;
            if (t - 1_000_000) % 7_000 == 0 {
                let mut queue = VecDeque::new();
                let (request, _rx) = queued(report(256), Instant::now() + Duration::from_secs(30));
                queue.push_back(request);
                drop_unchanged_reports(&service, &mut queue, 15_000, t);
                if !queue.is_empty() {
                    service
                        .nodes
                        .get_mut("member-0-0")
                        .unwrap()
                        .last_heartbeat_ms = t;
                }
            }
            service.expire_node_heartbeats(15_000, t).unwrap();
            expired |= !service.nodes["member-0-0"].online;
            if expired {
                break;
            }
        }
        assert!(
            expired,
            "a window equal to the TTL must let a live node expire, or this test proves nothing"
        );
    }
    fn all_ancient(service: &mut MatrixMetaService) {
        for node in service.nodes.values_mut() {
            node.online = true;
            node.last_heartbeat_ms = 1_000;
        }
        service.invalidate_snapshot_export_cache();
    }
    /// One expiry request through the real proposal path of a single voter.
    fn expire_through_pipeline(
        peer: &mut DurablePeer,
        service: &mut MatrixMetaService,
        groups: &ChunkGroupCatalog,
        ttl_ms: u64,
        now_ms: u64,
        live: Option<&LeaderLiveness>,
    ) -> u64 {
        let (request, rx) = queued(
            MetaRequest::ExpireRootNodeHeartbeats { ttl_ms, now_ms },
            Instant::now() + Duration::from_secs(30),
        );
        let mut requests = VecDeque::from([request]);
        let mut pending = VecDeque::new();
        propose_batch_live(
            peer,
            service,
            groups,
            65536,
            &mut requests,
            &mut pending,
            0,
            now_ms,
            live,
            &mut Vec::new(),
        )
        .unwrap();
        peer.process_ready(|id, bytes| {
            apply_committed(service, groups, 65536, &mut pending, id, bytes)
        })
        .unwrap();
        match rx.try_recv().unwrap().unwrap() {
            MetaReply::Expired { offline_count } => offline_count,
            other => panic!("unexpected reply {other:?}"),
        }
    }
    #[test]
    fn the_leader_heard_table_keeps_nodes_alive_gives_grace_and_is_thrown_away_with_leadership() {
        let live = LeaderLiveness::new(true);
        assert!(
            !live.active() && !live.keeps_alive("a", 1_000_000, 0),
            "not the leader: no soft state"
        );
        live.observe_term(1, true, 1_000);
        live.note("a", 1_500);
        assert!(
            live.keeps_alive("a", 500, 2_000),
            "heard 500 ms ago with a TTL of 500"
        );
        assert!(
            !live.keeps_alive("a", 499, 2_000),
            "heard 500 ms ago with a TTL of 499"
        );
        // Never heard: judged from the moment this leader took over, the grace window.
        assert!(live.keeps_alive("b", 500, 1_400));
        assert!(!live.keeps_alive("b", 500, 1_501));
        // The same term again changes nothing.
        live.observe_term(1, true, 9_999);
        assert!(live.keeps_alive("a", 500, 2_000));
        assert!(!live.keeps_alive("b", 500, 1_501));
        // Losing leadership mid-grace discards everything and stops using it.
        live.observe_term(1, false, 3_000);
        assert!(!live.active());
        assert!(!live.keeps_alive("a", u64::MAX, 3_000));
        live.note("a", 3_100);
        // A new term starts empty with a fresh grace window.
        live.observe_term(3, true, 4_000);
        assert!(live.active());
        assert!(live.keeps_alive("a", 100, 4_100));
        assert!(
            !live.keeps_alive("a", 100, 4_101),
            "the old record of a is gone; grace runs from 4_000"
        );
        // Switched off: never active.
        let off = LeaderLiveness::new(false);
        off.observe_term(1, true, 1_000);
        assert!(!off.active() && !off.keeps_alive("a", u64::MAX, 1_000));
    }
    #[test]
    fn a_node_with_an_ancient_stamp_is_kept_while_the_leader_hears_it_and_given_grace_after_a_takeover(
    ) {
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(2, 1);
        all_ancient(&mut service);
        let (ttl, t0) = (15_000, 1_000_000);
        let live = LeaderLiveness::new(true);
        live.observe_term(1, true, t0);
        live.note("member-0-0", t0 + 9_000);
        // Every stamp is a million milliseconds old, yet nothing expires: member-0-0 was heard a
        // second ago and the others are inside the grace window.
        assert_eq!(
            expire_through_pipeline(
                &mut peer,
                &mut service,
                &groups,
                ttl,
                t0 + 10_000,
                Some(&live)
            ),
            0
        );
        assert!(service.nodes["member-0-0"].online && service.nodes["member-0-1"].online);
        // After the grace window only the node that kept being heard survives.
        live.note("member-0-0", t0 + 20_000);
        let expired = expire_through_pipeline(
            &mut peer,
            &mut service,
            &groups,
            ttl,
            t0 + 25_000,
            Some(&live),
        );
        assert!(expired > 0);
        assert!(service.nodes["member-0-0"].online, "heard 5 s ago");
        assert!(
            !service.nodes["member-0-1"].online,
            "never heard and the grace is over"
        );
    }
    #[test]
    fn a_chunk_group_node_is_never_expired_by_its_own_stamp_and_follows_its_members() {
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(2, 1);
        all_ancient(&mut service);
        let (ttl, t0) = (15_000, 1_000_000);
        let live = LeaderLiveness::new(true);
        live.observe_term(1, true, t0);
        let members: Vec<String> = service
            .nodes
            .keys()
            .filter(|id| groups.get(id).is_none())
            .cloned()
            .collect();
        assert!(!members.is_empty());
        for member in &members {
            live.note(member, t0 + 1_000);
        }
        // Every stamp, group stamps included, is ancient; every member is heard.
        assert_eq!(
            expire_through_pipeline(
                &mut peer,
                &mut service,
                &groups,
                ttl,
                t0 + 10_000,
                Some(&live)
            ),
            0
        );
        assert!(
            groups
                .groups()
                .all(|g| service.nodes[&g.placement_id].online),
            "a healthy group left placement"
        );
        // The members fall silent: they expire after the TTL and the groups follow by projection.
        assert!(
            expire_through_pipeline(
                &mut peer,
                &mut service,
                &groups,
                ttl,
                t0 + 40_000,
                Some(&live)
            ) > 0
        );
        assert!(members.iter().all(|id| !service.nodes[id].online));
        assert!(
            groups
                .groups()
                .all(|g| !service.nodes[&g.placement_id].online),
            "a group with no live member stayed online"
        );
    }
    #[test]
    fn without_an_active_leader_table_expiry_is_the_stamp_rule_as_before() {
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(2, 1);
        all_ancient(&mut service);
        let inactive = LeaderLiveness::new(true);
        let count = expire_through_pipeline(
            &mut peer,
            &mut service,
            &groups,
            15_000,
            1_000_000,
            Some(&inactive),
        );
        assert!(
            count as usize >= service.nodes.len() - 1,
            "the stamp rule expires every ancient node: {count}"
        );
    }
    #[test]
    fn with_leader_liveness_an_unchanged_report_is_answered_whatever_the_age_of_the_stamp() {
        let (mut service, _groups) = fixture(2, 1);
        steady(&mut service, 1_000);
        let now = wall_clock_ms();
        assert!(
            unchanged_report_reply_live(&service, &report(256), 5_000, now, false).is_none(),
            "an aged stamp is replicated without leader liveness"
        );
        assert!(unchanged_report_reply_live(&service, &report(256), 0, now, true).is_some());
        assert!(
            unchanged_report_reply_live(&service, &report(256 + (1 << 30) / 50), 0, now, true)
                .is_none(),
            "a real change is still replicated"
        );
        service.nodes.get_mut("member-0-0").unwrap().online = false;
        service.invalidate_snapshot_export_cache();
        assert!(
            unchanged_report_reply_live(&service, &report(256), 0, now, true).is_none(),
            "a node coming back is replicated"
        );
    }
    fn queued(
        request: MetaRequest,
        deadline: Instant,
    ) -> (Request, Receiver<Result<MetaReply, ObjectError>>) {
        let (reply, rx) = mpsc::sync_channel(1);
        (
            Request {
                progress: RequestProgress::new(read_only(&request)),
                request,
                deadline,
                reply: RequestReply { sender: reply, admission: None },
            },
            rx,
        )
    }
    /// ONE request whose prepared outcome fails its draft apply (here by injection, standing in for the
    /// "placement binding mismatch" seen with concurrent appends to one object) is refused alone: the worker
    /// is not aborted (`prepare_batch` returns `Ok`), the outcomes before it are still proposed, the live
    /// service is exactly as before the batch, the request after it stays queued, and the next round
    /// prepares it. The failure is a typed, retryable refusal that says nothing was published.
    #[test]
    fn a_prepared_outcome_that_fails_its_draft_apply_is_refused_alone_and_the_worker_survives() {
        let (mut service, groups) = fixture(1, 0);
        let (_files, peer) = batch_peer();
        let saved = state(&service);
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut queue = VecDeque::new();
        let mut replies = Vec::new();
        for (node, endpoint) in [("member-0-0", "127.0.0.1:10003"), ("member-0-1", "127.0.0.1:10004"), ("member-0-2", "127.0.0.1:10005")] {
            let mut request = heartbeat();
            if let MetaRequest::HeartbeatChunkNode { node_id, expected_endpoint, .. } = &mut request {
                *node_id = node.into();
                *expected_endpoint = endpoint.into();
            }
            let (request, reply) = queued(request, deadline);
            queue.push_back(request);
            replies.push(reply);
        }
        APPLY_FAULT.with(|fault| fault.set(Some(1)));
        let result = prepare_batch(&mut service, &groups, 65536, &mut queue, None, &peer.membership());
        APPLY_FAULT.with(|fault| fault.set(None));
        let (payloads, prepared) = result.expect("a failing apply of one outcome must not abort the worker");
        assert_eq!((payloads.len(), prepared.len()), (1, 1), "only the outcome before the failure is proposed");
        match replies[1].try_recv() {
            Ok(Err(ObjectError::PreconditionFailed(message))) => {
                assert!(message.contains("nothing was published"), "{message}");
                assert!(message.contains("placement binding mismatch"), "{message}");
            }
            other => panic!("the failing request must be refused with a typed error: {other:?}"),
        }
        assert!(replies[0].try_recv().is_err() && replies[2].try_recv().is_err(), "nobody else was answered");
        assert_eq!(queue.len(), 1, "the request behind the failure stays queued");
        assert_eq!(state(&service), saved, "the live service is restored exactly");
        // The next round prepares the remaining request against the clean state.
        let (payloads, _) = prepare_batch(&mut service, &groups, 65536, &mut queue, None, &peer.membership())
            .expect("the next round prepares");
        assert_eq!(payloads.len(), 1);
        assert!(queue.is_empty());
        assert_eq!(state(&service), saved);
    }
    #[test]
    fn a_confirmed_read_waits_for_an_earlier_pending_write() {
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(2, 1);
        let probe = peer.begin_read().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        assert!(peer.poll_read(probe).unwrap());
        let read = peer.begin_read().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();

        let key = "read-after-pending";
        let (write, reply) = queued(
            placement(&service, key),
            Instant::now() + Duration::from_secs(10),
        );
        let mut queued = VecDeque::from([write]);
        let mut pending = VecDeque::new();
        propose_batch(&mut peer, &mut service, &groups, 65536, &mut queued, &mut pending).unwrap();
        assert_eq!(pending.len(), 1);
        assert!(matches!(reply.try_recv(), Err(mpsc::TryRecvError::Empty)));
        assert!(!poll_ordered_read(&mut peer, read, &pending).unwrap());

        peer.process_ready(|id, payload| {
            apply_committed(&mut service, &groups, 65536, &mut pending, id, payload)
        })
        .unwrap();
        assert!(reply.try_recv().unwrap().is_ok());
        assert!(poll_ordered_read(&mut peer, read, &pending).unwrap());
        let response = apply_with_groups(
            &mut service,
            MetaRequest::ReadObjectRootPlacement { bucket: "bucket".into(), key: key.into() },
            65536,
            &groups,
        );
        assert!(response.is_ok());
    }

    #[test]
    fn proposal_batch_reuses_reply_storage_after_commit() {
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(2, 1);
        let mut pending = VecDeque::new();
        let mut replies = Vec::new();
        let mut capacity = None;
        for _ in 0..2 {
            let (request, rx) = queued(heartbeat(), Instant::now() + Duration::from_secs(10));
            let mut requests = VecDeque::from([request]);
            propose_batch_with(
                &mut peer, &mut service, &groups, 65536, &mut requests, &mut pending, None,
                &mut replies,
            ).unwrap();
            assert!(replies.is_empty());
            assert!(replies.capacity() > 0);
            if let Some(previous) = capacity {
                assert_eq!(replies.capacity(), previous);
            }
            capacity = Some(replies.capacity());
            assert!(matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
            peer.process_ready(|id, bytes| {
                apply_committed(&mut service, &groups, 65536, &mut pending, id, bytes)
            }).unwrap();
            assert!(rx.try_recv().unwrap().is_ok());
            assert!(pending.is_empty());
        }
    }

    #[test]
    fn proposal_batch_preserves_ordered_outcomes_and_commit_only_replies() {
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(2, 1);
        let first = placement(&service, "batch-object");
        let mut second = first.clone();
        if let MetaRequest::CommitObjectPlacement {
            placement,
            expected_plan_checksum,
        } = &mut second
        {
            placement.version = 3;
            placement.node_ids = vec!["group-0".into()];
            *expected_plan_checksum = crate::placement_plan_checksum(&crate::PlacementPlan {
                object_id: ObjectId::new(placement.bucket.clone(), placement.key.clone()),
                length: placement.length,
                node_ids: placement.node_ids.clone(),
                skipped_draining: 0,
                skipped_offline: 0,
                skipped_capacity: 0,
                plan_checksum: String::new(),
            });
        }
        let mut another = heartbeat();
        if let MetaRequest::HeartbeatChunkNode {
            node_id,
            expected_endpoint,
            ..
        } = &mut another
        {
            *node_id = "member-0-1".into();
            *expected_endpoint = "127.0.0.1:10004".into();
        }
        let mut invalid = heartbeat();
        if let MetaRequest::HeartbeatChunkNode { capacity_bytes, .. } = &mut invalid {
            *capacity_bytes = 0;
        }
        let operations = vec![
            heartbeat(),
            another,
            first,
            second,
            MetaRequest::ReadObjectRootPlacement {
                bucket: "bucket".into(),
                key: "batch-object".into(),
            },
            invalid,
            MetaRequest::ExpireRootNodeHeartbeats {
                ttl_ms: 1,
                now_ms: 5,
            },
            MetaRequest::ListRootNodes,
        ];
        let mut expected = service.clone();
        let replies: Vec<_> = operations
            .iter()
            .cloned()
            .map(|r| apply_with_groups(&mut expected, r, 65536, &groups).map_err(|e| e.to_string()))
            .collect();
        let mut requests = VecDeque::new();
        let mut receivers = Vec::new();
        for operation in operations {
            let (request, rx) = queued(operation, Instant::now() + Duration::from_secs(10));
            requests.push_back(request);
            receivers.push(rx);
        }
        let saved = state(&service);
        let mut pending = VecDeque::new();
        propose_batch(
            &mut peer,
            &mut service,
            &groups,
            65536,
            &mut requests,
            &mut pending,
        )
        .unwrap();
        assert_eq!(pending.len(), 8);
        assert!(requests.is_empty());
        assert_eq!(state(&service), saved);
        assert!(receivers
            .iter()
            .all(|rx| matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty))));
        peer.process_ready(|id, bytes| {
            apply_committed(&mut service, &groups, 65536, &mut pending, id, bytes)
        })
        .unwrap();
        assert!(pending.is_empty());
        for (rx, expected_reply) in receivers.into_iter().zip(replies) {
            assert_eq!(
                rx.try_recv().unwrap().map_err(|e| e.to_string()),
                expected_reply
            );
        }
        assert_eq!(state(&service), state(&expected));
        drop(peer);
        let mut reopened = DurablePeer::open(PeerOptions {
            node_id: 1,
            group_id: 19,
            voters: vec![1],
            wal_path: _files.0.join("peer.wal"),
        })
        .unwrap();
        let (mut restored, _) = fixture(2, 1);
        reopened
            .process_ready(|id, bytes| {
                apply_committed(&mut restored, &groups, 65536, &mut pending, id, bytes)
            })
            .unwrap();
        assert_eq!(state(&restored), state(&expected));
    }
    #[test]
    fn rejected_proposal_group_restores_prepared_state_and_replies_to_every_request() {
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(2, 1);
        let operations = [heartbeat(), placement(&service, "refused-object")];
        let saved = state(&service);
        // Keep the core's admission budget occupied until Ready processing.
        peer.propose(vec![0; 4 * 1024 * 1024]).unwrap();
        let mut requests = VecDeque::new();
        let mut receivers = Vec::new();
        for operation in operations {
            let (request, rx) = queued(operation, Instant::now() + Duration::from_secs(30));
            requests.push_back(request);
            receivers.push(rx);
        }
        let mut pending = VecDeque::new();
        propose_batch(
            &mut peer,
            &mut service,
            &groups,
            65536,
            &mut requests,
            &mut pending,
        )
        .unwrap();
        assert!(requests.is_empty());
        assert!(pending.is_empty());
        assert_eq!(state(&service), saved);
        for rx in receivers {
            assert!(rx.try_recv().unwrap().is_err());
        }
    }

    #[test]
    fn proposal_batches_bound_bytes_and_keep_deferred_requests() {
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(1, 0);
        let (expired, expired_rx) = queued(MetaRequest::Ping, Instant::now());
        let mut requests = VecDeque::from([expired]);
        let mut receivers = Vec::new();
        for prefix in ["a", "b"] {
            let key = prefix.repeat(2 * 1024 * 1024);
            let request = placement(&service, &key);
            let (request, rx) = queued(request, Instant::now() + Duration::from_secs(30));
            requests.push_back(request);
            receivers.push(rx);
        }
        let saved = state(&service);
        let mut pending = VecDeque::new();
        propose_batch(
            &mut peer,
            &mut service,
            &groups,
            8 * 1024 * 1024,
            &mut requests,
            &mut pending,
        )
        .unwrap();
        assert!(expired_rx.try_recv().unwrap().is_err());
        assert_eq!(pending.len(), 1);
        assert_eq!(requests.len(), 1);
        assert_eq!(state(&service), saved);
        assert!(receivers
            .iter()
            .all(|rx| matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty))));
        peer.process_ready(|id, bytes| {
            apply_committed(
                &mut service,
                &groups,
                8 * 1024 * 1024,
                &mut pending,
                id,
                bytes,
            )
        })
        .unwrap();
        assert!(receivers[0].try_recv().unwrap().is_ok());
        assert_eq!(service.placements.len(), 1);
        propose_batch(
            &mut peer,
            &mut service,
            &groups,
            8 * 1024 * 1024,
            &mut requests,
            &mut pending,
        )
        .unwrap();
        assert!(requests.is_empty());
        assert_eq!(pending.len(), 1);
        assert_eq!(service.placements.len(), 1);
        peer.process_ready(|id, bytes| {
            apply_committed(
                &mut service,
                &groups,
                8 * 1024 * 1024,
                &mut pending,
                id,
                bytes,
            )
        })
        .unwrap();
        assert!(receivers[1].try_recv().unwrap().is_ok());
        assert_eq!(service.placements.len(), 2);
    }
    #[test]
    #[ignore = "bounded local preparation timing; run with --release and --nocapture"]
    fn measure_heartbeat_preparation_by_catalog_size() {
        println!("groups,nodes,placements,clone_ns,prepare_ns,outcome_bytes");
        for count in [1, 32, 512] {
            for objects in [0, 10000] {
                let (mut service, groups) = fixture(count, objects);
                let request = MetaRequest::HeartbeatChunkNode {
                    node_id: "member-0-0".into(),
                    expected_endpoint: "127.0.0.1:10003".into(),
                    used_bytes: 1,
                    capacity_bytes: 1 << 30,
                    online: true,
                    now_ms: 2,
                };
                let size = prepare(&mut service, &request, 65536, &groups)
                    .unwrap()
                    .0
                    .len();
                let mut clones = Vec::new();
                let mut preparations = Vec::new();
                for _ in 0..7 {
                    let start = Instant::now();
                    for _ in 0..16 {
                        std::hint::black_box(service.clone());
                    }
                    clones.push(start.elapsed().as_nanos() / 16);
                    let start = Instant::now();
                    for _ in 0..16 {
                        std::hint::black_box(
                            prepare(&mut service, &request, 65536, &groups).unwrap(),
                        );
                    }
                    preparations.push(start.elapsed().as_nanos() / 16);
                }
                clones.sort_unstable();
                preparations.sort_unstable();
                assert_eq!(service.nodes["member-0-0"].used_bytes, 0);
                println!(
                    "{count},{},{objects},{},{},{size}",
                    service.nodes.len(),
                    clones[3],
                    preparations[3]
                );
            }
        }
    }
    #[test]
    fn live_catalog_outcomes_apply_atomically_and_recover_after_checkpoint() {
        use super::super::chunk_catalog_outcome::ChunkCatalogOutcome;
        use super::super::{
            ChunkGroupCatalog, ChunkMembershipFence, ChunkMembershipHealth, MembershipStatus,
        };
        let (files, mut peer) = batch_peer();
        let (mut service, fixed) = fixture(1, 0);
        let mut group = fixed.get("group-0").unwrap().clone();
        let identity = group.identity.as_mut().unwrap();
        identity.version = 2;
        identity.bootstrap_id = 91;
        identity.bootstrap_voters = identity.voters.clone();
        let identity = identity.clone();
        let mut status = MembershipStatus {
            version: 1,
            node_id: 1,
            term: 2,
            applied_index: 10,
            voters: identity.voters.clone(),
            outgoing_voters: vec![],
            learners: vec![],
        };
        let initial_health = ChunkMembershipHealth::new(
            ChunkMembershipFence::from_status(&identity, &status).unwrap(),
        );
        let groups = ChunkGroupCatalog::with_membership_health(
            vec![group.clone()],
            [(group.placement_id.clone(), initial_health.clone())].into(),
        )
        .unwrap();
        let bootstrap = groups.to_bytes().unwrap();
        for id in group
            .member_ids
            .iter()
            .chain(std::iter::once(&group.placement_id))
        {
            let node = service.nodes.get_mut(id).unwrap();
            node.online = false;
            node.used_bytes = 0;
            node.last_heartbeat_ms = 0;
        }
        // Use persisted canonical defaults before comparing full recovered state.
        let canonical =
            crate::MetaSnapshot::from_bytes(&service.export_snapshot().to_bytes().unwrap())
                .unwrap();
        service = restore_snapshot(canonical, &groups).unwrap();
        let initial_snapshot = service.export_snapshot();
        let mut next = initial_health.clone();
        status.applied_index = 11;
        for node in [1, 2] {
            status.node_id = node;
            next.record(&identity, node, 91, &status, 100, node * 10, true, false)
                .unwrap();
        }
        let decide = |service: &MatrixMetaService,
                      groups: &ChunkGroupCatalog,
                      next: &ChunkMembershipHealth,
                      report_nodes: bool| {
            let before = groups
                .membership_health("group-0")
                .unwrap()
                .unwrap()
                .to_bytes();
            let ids = groups.affected_nodes(group.member_ids.clone());
            let captured = PlacementOutcome::capture(service, ids, None).unwrap();
            let draft_groups = groups.clone();
            draft_groups
                .replace_membership_health("group-0", &before, &next.to_bytes())
                .unwrap();
            let mut draft = service.clone();
            if report_nodes {
                for (index, node) in group.member_ids.iter().take(2).enumerate() {
                    let state = draft.nodes.get_mut(node).unwrap();
                    state.online = true;
                    state.used_bytes = (index as u64 + 1) * 10;
                    state.last_heartbeat_ms = 100;
                }
            }
            draft_groups.project(&mut draft, &group.member_ids);
            draft.placement_commit_index += 1;
            ChunkCatalogOutcome::new(
                "group-0".into(),
                before,
                next.to_bytes(),
                &captured.finish(&draft).unwrap(),
            )
            .unwrap()
        };
        let unchanged = PlacementOutcome::capture(
            &service,
            groups.affected_nodes(group.member_ids.clone()),
            None,
        )
        .unwrap()
        .finish(&service)
        .unwrap();
        let incomplete = ChunkCatalogOutcome::new(
            "group-0".into(),
            initial_health.to_bytes(),
            next.to_bytes(),
            &unchanged,
        )
        .unwrap();
        assert!(
            incomplete.apply(&mut service, &groups).is_err(),
            "reports and placement must advance together"
        );
        assert_eq!(service.export_snapshot(), initial_snapshot);
        assert_eq!(groups.to_bytes().unwrap(), bootstrap);
        let first = decide(&service, &groups, &next, true);
        let encode = |outcome: &ChunkCatalogOutcome| {
            Entry {
            chunk_outcome: Vec::new(),
                version: 2,
                outcome: Vec::new(),
                catalog_outcome: outcome.to_payload().unwrap(),
            }
            .encode_to_vec()
        };
        let mut bad = encode(&first);
        bad.extend([0x78, 1]);
        let mut pending = VecDeque::new();
        assert!(apply_committed(
            &mut service,
            &groups,
            65536,
            &mut pending,
            LogId { index: 1, term: 1 },
            &bad
        )
        .is_err());
        assert_eq!(service.export_snapshot(), initial_snapshot);
        assert_eq!(groups.to_bytes().unwrap(), bootstrap);
        // A placement mismatch must not install membership state first.
        service.placement_commit_index += 1;
        assert!(first.apply(&mut service, &groups).is_err());
        assert_eq!(groups.to_bytes().unwrap(), bootstrap);
        service.placement_commit_index -= 1;
        peer.propose(encode(&first)).unwrap();
        peer.process_ready(|id, bytes| {
            apply_committed(&mut service, &groups, 65536, &mut pending, id, bytes)
        })
        .unwrap();
        assert!(service.nodes["group-0"].online);
        assert_eq!(service.nodes["group-0"].used_bytes, 20);
        let once = service.export_snapshot();
        assert!(first.apply(&mut service, &groups).is_err());
        assert_eq!(
            service.export_snapshot(),
            once,
            "stale health must not apply placement twice"
        );
        let mut stream = super::super::meta_checkpoint::capture(
            service.export_snapshot(),
            groups.to_bytes().unwrap(),
            LogId {
                index: peer.applied_index(),
                term: peer.term(),
            },
        )
        .unwrap()
        .unwrap();
        let length = stream.length;
        peer.checkpoint_from_reader(&mut stream, length).unwrap();
        drop(stream);
        status.node_id = 2;
        status.applied_index = 20;
        status.voters = vec![2, 3];
        next.advance(&identity, &status).unwrap();
        let second = decide(&service, &groups, &next, false);
        peer.propose(encode(&second)).unwrap();
        peer.process_ready(|id, bytes| {
            apply_committed(&mut service, &groups, 65536, &mut pending, id, bytes)
        })
        .unwrap();
        assert!(!service.nodes["group-0"].online);
        let expected = service.export_snapshot();
        let expected_catalog = groups.to_bytes().unwrap();
        drop(peer);
        let mut peer = DurablePeer::open(PeerOptions {
            node_id: 1,
            group_id: 19,
            voters: vec![1],
            wal_path: files.0.join("peer.wal"),
        })
        .unwrap();
        let recovered = RefCell::new(MatrixMetaService::new());
        let recovered_groups = ChunkGroupCatalog::from_bytes(&bootstrap).unwrap();
        let mut installed = false;
        peer.process_ready_with_snapshot_reader(
            |id, bytes| {
                apply_committed(
                    &mut recovered.borrow_mut(),
                    &recovered_groups,
                    65536,
                    &mut pending,
                    id,
                    bytes,
                )
            },
            |id, reader, length| {
                let (snapshot, catalog) = super::super::meta_checkpoint::restore_live(
                    reader,
                    length,
                    id,
                    &recovered_groups,
                )?;
                let service = restore_snapshot(snapshot, &catalog)?;
                recovered_groups
                    .install_membership_health(&catalog)
                    .map_err(storage)?;
                *recovered.borrow_mut() = service;
                installed = true;
                Ok(())
            },
        )
        .unwrap();
        assert!(installed);
        assert_eq!(recovered.borrow().export_snapshot(), expected);
        assert_eq!(recovered_groups.to_bytes().unwrap(), expected_catalog);
        drop(peer);
    }

    #[test]
    fn manifest_outcomes_recover_from_raft_checkpoint_and_committed_suffix() {
        use std::cell::RefCell;
        let (files, mut peer) = batch_peer();
        let (mut service, create, replace) = crate::test_fixtures::manifest_publication_fixture();
        let groups = super::super::ChunkGroupCatalog::default();
        let mut pending = VecDeque::new();
        let encode = |outcome: &PlacementOutcome| {
            Entry {
            chunk_outcome: Vec::new(),
                version: 1,
                catalog_outcome: Vec::new(),
                outcome: outcome.to_payload().unwrap(),
            }
            .encode_to_vec()
        };
        peer.propose(encode(&create)).unwrap();
        peer.process_ready(|id, bytes| {
            apply_committed(&mut service, &groups, 65536, &mut pending, id, bytes)
        })
        .unwrap();
        let id = LogId {
            index: peer.applied_index(),
            term: peer.term(),
        };
        let mut stream = super::super::meta_checkpoint::capture(
            service.export_snapshot(),
            groups.to_bytes().unwrap(),
            id,
        )
        .unwrap()
        .unwrap();
        let length = stream.length;
        peer.checkpoint_from_reader(&mut stream, length).unwrap();
        drop(stream);
        peer.propose(encode(&replace)).unwrap();
        peer.process_ready(|id, bytes| {
            apply_committed(&mut service, &groups, 65536, &mut pending, id, bytes)
        })
        .unwrap();
        let expected = service.export_snapshot();
        drop(peer);
        let mut peer = DurablePeer::open(PeerOptions {
            node_id: 1,
            group_id: 19,
            voters: vec![1],
            wal_path: files.0.join("peer.wal"),
        })
        .unwrap();
        let recovered = RefCell::new(MatrixMetaService::new());
        let mut installed = false;
        peer.process_ready_with_snapshot_reader(
            |id, bytes| {
                apply_committed(
                    &mut recovered.borrow_mut(),
                    &groups,
                    65536,
                    &mut pending,
                    id,
                    bytes,
                )
            },
            |id, reader, length| {
                let snapshot = super::super::meta_checkpoint::restore(
                    reader,
                    length,
                    id,
                    &groups.to_bytes().map_err(storage)?,
                )?;
                *recovered.borrow_mut() = restore_snapshot(snapshot, &groups)?;
                installed = true;
                Ok(())
            },
        )
        .unwrap();
        assert!(installed);
        assert_eq!(recovered.borrow().export_snapshot(), expected);
        drop(peer);
    }
    #[test]
    fn manifest_batch_preparation_restores_catalog_and_commits_in_order() {
        use crate::object_manifest::ManifestOutcome;
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(1, 0);
        let (_, create, _) = crate::test_fixtures::manifest_publication_fixture();
        let mut first = create.manifest.unwrap().after.unwrap();
        first.extents[0].group = "group-0".into();
        let mut second = first.clone();
        second.generation = 2;
        second.extents[0].page_index = 1;
        let create = MetaRequest::PublishManifest {
            outcome: ManifestOutcome::decide(None, first.clone()).unwrap(),
            update_time_ms: 10,
        };
        let replace = MetaRequest::PublishManifest {
            outcome: ManifestOutcome::decide(Some(first), second.clone()).unwrap(),
            update_time_ms: 20,
        };
        let saved = state(&service);
        assert!(prepare(&mut service, &create, 1, &groups).is_err());
        assert_eq!(state(&service), saved);
        let (_, reply) = prepare(&mut service, &create, 65536, &groups).unwrap();
        assert!(matches!(reply, Some(MetaReply::Manifest(_))));
        assert_eq!(state(&service), saved);
        assert!(prepare(&mut service, &create, 65536, &Default::default()).is_err());
        let mut pending = VecDeque::new();
        let mut requests = VecDeque::new();
        let mut receivers = Vec::new();
        for request in [create.clone(), replace, create] {
            let (request, rx) = queued(request, Instant::now() + Duration::from_secs(10));
            requests.push_back(request);
            receivers.push(rx);
        }
        propose_batch(
            &mut peer,
            &mut service,
            &groups,
            65536,
            &mut requests,
            &mut pending,
        )
        .unwrap();
        assert_eq!(state(&service), saved);
        assert!(receivers
            .iter()
            .all(|rx| matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty))));
        peer.process_ready(|id, bytes| {
            apply_committed(&mut service, &groups, 65536, &mut pending, id, bytes)
        })
        .unwrap();
        assert!(receivers[0].try_recv().unwrap().is_ok());
        assert_eq!(
            receivers[1].try_recv().unwrap().unwrap(),
            MetaReply::Manifest(second.clone())
        );
        assert!(receivers[2].try_recv().unwrap().is_err());
        assert_eq!(
            service.object_manifests.get_manifest(&second.object_id()),
            Some(second.clone())
        );
        assert_eq!(service.nodes["group-0"].committed_bytes, 4);
    }

    #[test]
    fn retention_batch_preparation_restores_handles_before_committing_ordered_changes() {
        use crate::manifest_retention::ManifestRetentionRequest;
        use crate::object_manifest::{ManifestOutcome, ObjectManifest};
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(1, 0);
        let live = ObjectManifest {
            format_version: 2,
            bucket: "bucket".into(),
            key: "retained".into(),
            generation: 1,
            length: 0,
            extents: Vec::new(),
            deleted: false,
        };
        service
            .object_manifests
            .apply(&ManifestOutcome::decide(None, live).unwrap())
            .unwrap();
        let retain = ManifestRetentionRequest {
            version: 1,
            action: 1,
            bucket: "bucket".into(),
            key: "retained".into(),
            generation: 1,
            ..Default::default()
        };
        let first_id = service.placement_commit_index + 1;
        let release = ManifestRetentionRequest {
            version: 1,
            action: 2,
            retention_id: first_id,
            ..Default::default()
        };
        let mut stale = retain.clone();
        stale.generation = 99;
        let saved = service.export_snapshot().to_bytes().unwrap();
        let mut pending = VecDeque::new();
        let mut requests = VecDeque::new();
        let mut receivers = Vec::new();
        for command in [retain.clone(), retain, release, stale] {
            let (request, rx) = queued(
                MetaRequest::ManifestRetention(command),
                Instant::now() + Duration::from_secs(10),
            );
            requests.push_back(request);
            receivers.push(rx);
        }
        propose_batch(
            &mut peer,
            &mut service,
            &groups,
            65536,
            &mut requests,
            &mut pending,
        )
        .unwrap();
        assert_eq!(service.export_snapshot().to_bytes().unwrap(), saved);
        assert!(receivers
            .iter()
            .all(|rx| matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty))));
        peer.process_ready(|id, bytes| {
            apply_committed(&mut service, &groups, 65536, &mut pending, id, bytes)
        })
        .unwrap();
        assert!(receivers[..3]
            .iter()
            .all(|rx| rx.try_recv().unwrap().is_ok()));
        assert!(receivers[3].try_recv().unwrap().is_err());
        assert!(service
            .object_manifests
            .retained_manifest(first_id)
            .is_none());
        assert!(service
            .object_manifests
            .retained_manifest(first_id + 1)
            .is_some());
        assert_eq!(service.placement_commit_index, first_id + 2);
    }

    mod metadata_feature_batch_tests {
        include!("metadata_feature_batch_tests.rs");
    }
    mod metadata_feature_voter_batch_tests {
        include!("metadata_feature_voter_batch_tests.rs");
    }

    include!("compact_generation_batch_tests.rs");
    include!("compact_append_command_tests.rs");
    include!("reservation_tests.rs");
    include!("append_plan_command_tests.rs");
    include!("feature_draft_tests.rs");
    include!("log_chunk_outcome_command_tests.rs");
    include!("log_chunk_commands_tests.rs");
    include!("unified_log_writer_command_tests.rs");
    include!("log_chunk_pipeline_tests.rs");
    include!("log_chunk_cost_probes.rs");
    include!("chunk_manifest_batch_tests.rs");
    include!("chunk_manifest_read_tests.rs");

    #[test]
    fn compact_read_session_batches_restore_shared_records_before_committing_removal_and_creation()
    {
        use crate::manifest_retention::ManifestRetentionRequest;
        use crate::object_manifest::{ManifestOutcome, ObjectManifest};
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(1, 0);
        PlacementOutcome::publish_manifest(
            &service,
            ManifestOutcome::decide(
                None,
                ObjectManifest {
                    format_version: 2,
                    bucket: "bucket".into(),
                    key: "reader".into(),
                    generation: 1,
                    ..Default::default()
                },
            )
            .unwrap(),
            0,
        )
        .unwrap()
        .apply(&mut service)
        .unwrap();
        let open = ManifestRetentionRequest {
            version: 2,
            action: 5,
            bucket: "bucket".into(),
            key: "reader".into(),
            ttl_ms: 60_000,
            ..Default::default()
        };
        super::super::read_session_commands::prepare_at(
            &service,
            &open,
            8192,
            super::super::staged_lease_sweeper::now_ms().unwrap(),
        )
        .unwrap()
        .0
        .apply(&mut service)
        .unwrap();
        let id = service.placement_commit_index;
        let original = service.object_manifests.retained_arc(id).unwrap();
        let before = service.export_snapshot().to_bytes().unwrap();
        let release = ManifestRetentionRequest {
            version: 1,
            action: 2,
            retention_id: id,
            ..Default::default()
        };
        let release_new = ManifestRetentionRequest {
            retention_id: id + 2,
            ..release.clone()
        };
        let mut requests = VecDeque::new();
        let mut receivers = Vec::new();
        let mut pending = VecDeque::new();
        for command in [release, open, release_new] {
            let (request, receiver) = queued(
                MetaRequest::ManifestRetention(command),
                Instant::now() + Duration::from_secs(10),
            );
            requests.push_back(request);
            receivers.push(receiver);
        }
        propose_batch(
            &mut peer,
            &mut service,
            &groups,
            8192,
            &mut requests,
            &mut pending,
        )
        .unwrap();
        assert_eq!(service.export_snapshot().to_bytes().unwrap(), before);
        assert!(std::sync::Arc::ptr_eq(
            &original,
            &service.object_manifests.retained_arc(id).unwrap()
        ));
        assert!(receivers
            .iter()
            .all(|rx| matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty))));
        peer.process_ready(|id, bytes| {
            apply_committed(&mut service, &groups, 8192, &mut pending, id, bytes)
        })
        .unwrap();
        assert!(receivers.iter().all(|rx| rx.try_recv().unwrap().is_ok()));
        assert!(service.object_manifests.retained_manifest(id).is_none());
        assert!(service.object_manifests.retained_manifest(id + 2).is_none());
        assert_eq!(service.placement_commit_index, id + 3);
    }

    #[test]
    fn read_session_batch_restores_compact_deadlines_and_commits_renewal_before_expiry() {
        use crate::manifest_retention::ManifestRetentionRequest;
        use crate::object_manifest::{ManifestOutcome, ObjectManifest};
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(1, 0);
        PlacementOutcome::publish_manifest(
            &service,
            ManifestOutcome::decide(
                None,
                ObjectManifest {
                    format_version: 2,
                    bucket: "bucket".into(),
                    key: "reader".into(),
                    generation: 1,
                    ..Default::default()
                },
            )
            .unwrap(),
            0,
        )
        .unwrap()
        .apply(&mut service)
        .unwrap();
        let open = ManifestRetentionRequest {
            version: 2,
            action: 5,
            bucket: "bucket".into(),
            key: "reader".into(),
            ttl_ms: 60_000,
            ..Default::default()
        };
        super::super::read_session_commands::prepare_at(
            &service,
            &open,
            8192,
            super::super::staged_lease_sweeper::now_ms().unwrap(),
        )
        .unwrap()
        .0
        .apply(&mut service)
        .unwrap();
        let id = service.placement_commit_index;
        let expiry = service
            .object_manifests
            .retained_manifest(id)
            .unwrap()
            .expires_at_ms;
        let renew = ManifestRetentionRequest {
            version: 2,
            action: 6,
            retention_id: id,
            expected_expiry_ms: expiry,
            ttl_ms: 120_000,
            ..Default::default()
        };
        let stale_expiry = ManifestRetentionRequest {
            action: 7,
            ttl_ms: 0,
            ..renew.clone()
        };
        let saved = service.export_snapshot().to_bytes().unwrap();
        let mut requests = VecDeque::new();
        let mut receivers = Vec::new();
        let mut pending = VecDeque::new();
        for command in [renew, stale_expiry] {
            let (request, receiver) = queued(
                MetaRequest::ManifestRetention(command),
                Instant::now() + Duration::from_secs(10),
            );
            requests.push_back(request);
            receivers.push(receiver);
        }
        propose_batch(
            &mut peer,
            &mut service,
            &groups,
            8192,
            &mut requests,
            &mut pending,
        )
        .unwrap();
        assert_eq!(service.export_snapshot().to_bytes().unwrap(), saved);
        assert!(receivers
            .iter()
            .all(|rx| matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty))));
        peer.process_ready(|id, bytes| {
            apply_committed(&mut service, &groups, 8192, &mut pending, id, bytes)
        })
        .unwrap();
        assert!(receivers[0].try_recv().unwrap().is_ok());
        assert!(receivers[1].try_recv().unwrap().is_err());
        assert!(
            service
                .object_manifests
                .retained_manifest(id)
                .unwrap()
                .expires_at_ms
                > expiry
        );
    }

    #[test]
    fn prepared_staging_batch_restores_identity_and_commits_duplicate_requests_once() {
        use crate::staged_allocation::StagedAllocationRequest;
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(1, 0);
        let enable = StagedAllocationRequest {
            version: 1,
            action: 6,
            ..Default::default()
        };
        super::super::staged_allocation_commands::prepare(&service, &groups, &enable, 8192)
            .unwrap()
            .0
            .apply(&mut service)
            .unwrap();
        let before = service.placement_commit_index;
        let reserve = StagedAllocationRequest {
            version: 3,
            action: 1,
            allocation_id: before + 1,
            page_count: 1,
            bucket: "bucket".into(),
            key: "identified".into(),
            request_nonce: vec![7; 32],
            ..Default::default()
        };
        let competing = StagedAllocationRequest {
            request_nonce: vec![8; 32],
            ..reserve.clone()
        };
        let abort = StagedAllocationRequest {
            version: 1,
            action: 3,
            allocation_id: before + 1,
            ..Default::default()
        };
        let saved = service.export_snapshot().to_bytes().unwrap();
        let mut requests = VecDeque::new();
        let mut receivers = Vec::new();
        let mut pending = VecDeque::new();
        for command in [reserve.clone(), reserve.clone(), competing, abort, reserve] {
            let (request, receiver) = queued(
                MetaRequest::StagedAllocation(command),
                Instant::now() + Duration::from_secs(10),
            );
            requests.push_back(request);
            receivers.push(receiver);
        }
        propose_batch(
            &mut peer,
            &mut service,
            &groups,
            65536,
            &mut requests,
            &mut pending,
        )
        .unwrap();
        assert_eq!(service.export_snapshot().to_bytes().unwrap(), saved);
        assert!(receivers
            .iter()
            .all(|rx| matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty))));
        peer.process_ready(|id, bytes| {
            apply_committed(&mut service, &groups, 65536, &mut pending, id, bytes)
        })
        .unwrap();
        let first = receivers[0].try_recv().unwrap().unwrap();
        assert_eq!(receivers[1].try_recv().unwrap().unwrap(), first);
        assert!(receivers[2].try_recv().unwrap().is_err());
        assert!(receivers[3].try_recv().unwrap().is_ok());
        assert!(receivers[4].try_recv().unwrap().is_err());
        assert_eq!(service.placement_commit_index, before + 2);
        assert!(service
            .object_manifests
            .staged_allocation(before + 1)
            .is_none());
    }

    #[test]
    fn staging_batch_restores_reservations_and_objects_before_atomic_commit() {
        use crate::object_manifest::{ManifestOutcome, ObjectManifest};
        use crate::staged_allocation::StagedAllocationRequest;
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(1, 0);
        let first_id = service.placement_commit_index + 1;
        let reserve = StagedAllocationRequest {
            version: 1,
            action: 1,
            page_count: 1,
            bucket: "bucket".into(),
            key: "owned".into(),
            ..Default::default()
        };
        let live = ObjectManifest {
            format_version: 2,
            bucket: "bucket".into(),
            key: "owned".into(),
            generation: 1,
            length: 0,
            extents: Vec::new(),
            deleted: false,
        };
        let publish = StagedAllocationRequest {
            version: 1,
            action: 4,
            allocation_id: first_id,
            outcome: Some(ManifestOutcome::decide(None, live.clone()).unwrap()),
            ..Default::default()
        };
        let next = StagedAllocationRequest {
            expected_generation: 1,
            append: true,
            ..reserve.clone()
        };
        let abort = StagedAllocationRequest {
            version: 1,
            action: 3,
            allocation_id: first_id + 2,
            ..Default::default()
        };
        let saved = service.export_snapshot().to_bytes().unwrap();
        let mut requests = VecDeque::new();
        let mut receivers = Vec::new();
        let mut pending = VecDeque::new();
        for command in [reserve, publish, next, abort] {
            let (request, receiver) = queued(
                MetaRequest::StagedAllocation(command),
                Instant::now() + Duration::from_secs(10),
            );
            requests.push_back(request);
            receivers.push(receiver);
        }
        propose_batch(
            &mut peer,
            &mut service,
            &groups,
            65536,
            &mut requests,
            &mut pending,
        )
        .unwrap();
        assert_eq!(service.export_snapshot().to_bytes().unwrap(), saved);
        assert!(receivers
            .iter()
            .all(|rx| matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty))));
        peer.process_ready(|id, bytes| {
            apply_committed(&mut service, &groups, 65536, &mut pending, id, bytes)
        })
        .unwrap();
        assert!(receivers.iter().all(|rx| rx.try_recv().unwrap().is_ok()));
        assert!(service
            .object_manifests
            .staged_allocation(first_id)
            .is_none());
        assert!(service
            .object_manifests
            .staged_allocation(first_id + 2)
            .is_none());
        assert_eq!(
            service.object_manifests.get_manifest(&live.object_id()),
            Some(live.clone())
        );
    }

    #[test]
    fn leased_staging_batch_restores_renewal_before_commit_and_refuses_stale_expiry() {
        use crate::staged_allocation::StagedAllocationRequest;
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(1, 0);
        let enable = StagedAllocationRequest {
            version: 1,
            action: 6,
            ..Default::default()
        };
        let reserve = StagedAllocationRequest {
            version: 2,
            action: 1,
            page_count: 1,
            bucket: "bucket".into(),
            key: "leased".into(),
            ttl_ms: 60_000,
            ..Default::default()
        };
        for command in [enable, reserve] {
            super::super::staged_allocation_commands::prepare(&service, &groups, &command, 8192)
                .unwrap()
                .0
                .apply(&mut service)
                .unwrap();
        }
        let id = service.placement_commit_index;
        let original = service
            .object_manifests
            .staged_allocation(id)
            .unwrap()
            .clone();
        let renew = StagedAllocationRequest {
            version: 2,
            action: 8,
            allocation_id: id,
            expected_expiry_ms: original.expires_at_ms,
            ttl_ms: 120_000,
            ..Default::default()
        };
        let expire = StagedAllocationRequest {
            version: 2,
            action: 9,
            allocation_id: id,
            expected_expiry_ms: original.expires_at_ms,
            ..Default::default()
        };
        let saved = service.export_snapshot().to_bytes().unwrap();
        let mut requests = VecDeque::new();
        let mut receivers = Vec::new();
        let mut pending = VecDeque::new();
        for command in [renew, expire] {
            let (request, receiver) = queued(
                MetaRequest::StagedAllocation(command),
                Instant::now() + Duration::from_secs(10),
            );
            requests.push_back(request);
            receivers.push(receiver);
        }
        propose_batch(
            &mut peer,
            &mut service,
            &groups,
            65536,
            &mut requests,
            &mut pending,
        )
        .unwrap();
        assert_eq!(service.export_snapshot().to_bytes().unwrap(), saved);
        peer.process_ready(|id, bytes| {
            apply_committed(&mut service, &groups, 65536, &mut pending, id, bytes)
        })
        .unwrap();
        assert!(receivers[0].try_recv().unwrap().is_ok());
        assert!(receivers[1].try_recv().unwrap().is_err());
        assert!(
            service
                .object_manifests
                .staged_allocation(id)
                .unwrap()
                .expires_at_ms
                > original.expires_at_ms
        );
    }

    #[test]
    fn object_allocations_commit_unique_namespaces_and_restore_speculative_batches() {
        let (_files, mut peer) = batch_peer();
        let (mut service, groups) = fixture(1, 0);
        let saved = state(&service);
        let base = service.placement_commit_index;
        for count in [0, 4097] {
            assert!(prepare(
                &mut service,
                &MetaRequest::AllocateObjectPages { page_count: count },
                65536,
                &groups
            )
            .is_err());
            assert_eq!(state(&service), saved);
        }
        assert!(prepare(
            &mut service,
            &MetaRequest::AllocateObjectPages { page_count: 1 },
            1,
            &groups
        )
        .is_err());
        assert_eq!(state(&service), saved);
        let mut pending = VecDeque::new();
        let mut requests = VecDeque::new();
        let mut receivers = Vec::new();
        for count in [1, 4096, 2] {
            let (request, receiver) = queued(
                MetaRequest::AllocateObjectPages { page_count: count },
                Instant::now() + Duration::from_secs(10),
            );
            requests.push_back(request);
            receivers.push(receiver);
        }
        // A caller disconnecting before apply must not make an accepted ID reusable.
        let (request, lost_reply) = queued(
            MetaRequest::AllocateObjectPages { page_count: 1 },
            Instant::now() + Duration::from_secs(10),
        );
        requests.push_back(request);
        drop(lost_reply);
        propose_batch(
            &mut peer,
            &mut service,
            &groups,
            65536,
            &mut requests,
            &mut pending,
        )
        .unwrap();
        assert_eq!(state(&service), saved);
        assert!(receivers
            .iter()
            .all(|rx| matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty))));
        peer.process_ready(|id, bytes| {
            apply_committed(&mut service, &groups, 65536, &mut pending, id, bytes)
        })
        .unwrap();
        for (index, rx) in receivers.into_iter().enumerate() {
            let MetaReply::ObjectPages(allocation) = rx.try_recv().unwrap().unwrap() else {
                panic!("allocation reply missing");
            };
            assert_eq!(allocation.allocation_id, base + index as u64 + 1);
        }
        assert_eq!(service.placement_commit_index, base + 4);
        let snapshot = service.export_snapshot();
        let mut restored = restore_snapshot(snapshot, &groups).unwrap();
        let (_, reply) = prepare(
            &mut restored,
            &MetaRequest::AllocateObjectPages { page_count: 1 },
            65536,
            &groups,
        )
        .unwrap();
        let Some(MetaReply::ObjectPages(allocation)) = reply else {
            panic!("allocation reply missing");
        };
        assert_eq!(allocation.allocation_id, base + 5);
        restored.placement_commit_index = u64::MAX;
        let saved = state(&restored);
        assert!(prepare(
            &mut restored,
            &MetaRequest::AllocateObjectPages { page_count: 1 },
            65536,
            &groups
        )
        .is_err());
        assert_eq!(state(&restored), saved);
    }
    mod catalog_batches {
        include!("meta_catalog_batch_tests.rs");
    }
}

#[cfg(test)]
mod read_failure_tests {
    use super::*;

    #[test]
    fn committed_membership_confirmation_failure_never_authorizes_replay() {
        use crate::cluster::{MembershipOperation, MembershipRequest};
        let mut command = MembershipRequest {
            version: 1,
            bootstrap_id: 1,
            operation: MembershipOperation::Promote as i32,
            node_id: 4,
        };
        for error in [
            RaftError::NotLeader(1),
            RaftError::NoLeader,
            RaftError::Storage("storage unavailable".into()),
        ] {
            let failure = confirmation_failure(&MetaRequest::Membership(command.clone()), &error)
                .unwrap_err()
                .to_string();
            assert!(failure.contains("outcome may be committed; do not replay"));
        }
        command.operation = MembershipOperation::Read as i32;
        command.node_id = 0;
        assert!(matches!(
            confirmation_failure(&MetaRequest::Membership(command), &RaftError::NotLeader(1)),
            Ok(MetaReply::NotLeader)
        ));
    }

    #[test]
    fn metadata_lost_read_leadership_routes_without_masking_other_failures() {
        assert!(matches!(
            read_failure(&RaftError::NotLeader(1)),
            Ok(MetaReply::NotLeader)
        ));
        // Matching text cannot grant permission to route another request.
        for error in [
            RaftError::Storage("node 1 is not the leader".into()),
            RaftError::InvalidRequest("node 1 is not the leader".into()),
            RaftError::Transport("node 1 is not the leader".into()),
            RaftError::NoLeader,
        ] {
            assert!(matches!(
                read_failure(&error),
                Err(ObjectError::InvalidArgument(_))
            ));
        }
    }
}

#[cfg(test)]
mod native_object_batch_tests {
    use super::*;
    #[test]
    fn native_stage_batches_restore_every_live_table_before_committed_replay() {
        let mut leader=crate::native_object_outcome_tests::service();let before=leader.export_snapshot().to_bytes().unwrap();let mut followers=[leader.clone(),leader.clone(),leader.clone()];
        let mut queued:VecDeque<_>=["a","b"].into_iter().map(|key|{let (reply,_receiver)=mpsc::sync_channel(1);Request{request:MetaRequest::NativeObject(super::super::native_object_commands::tests::begin_request(key)),reply:RequestReply{sender:reply,admission:None},deadline:Instant::now()+Duration::from_secs(30),progress:RequestProgress::new(false)}}).collect();
        let membership=matrixraft::peer_runtime::MembershipState{voters:vec![1],outgoing_voters:vec![],learners:vec![],next_learners:vec![],auto_leave:false,automatic_learners:vec![],witnesses:vec![],witness_voting:false,nonvoting_witnesses:vec![]};let (payloads,prepared)=prepare_batch(&mut leader,&super::super::ChunkGroupCatalog::default(),1<<20,&mut queued,None,&membership).unwrap();assert_eq!(payloads.len(),2);assert!(prepared.iter().all(|(_,reply)|matches!(reply,Some(Ok(MetaReply::NativeObject(_))))));assert_eq!(leader.export_snapshot().to_bytes().unwrap(),before);
        for follower in &mut followers {for payload in &payloads {let entry=Entry::decode(payload.as_slice()).unwrap();PlacementOutcome::from_payload(&entry.outcome).unwrap().apply(follower).unwrap();}assert_eq!(follower.native_objects.stage_count(),2);assert_eq!(follower.placement_commit_index,3);}
        assert_eq!(followers[0].export_snapshot().to_bytes().unwrap(),followers[1].export_snapshot().to_bytes().unwrap());assert_eq!(followers[1].export_snapshot().to_bytes().unwrap(),followers[2].export_snapshot().to_bytes().unwrap());
    }
}

#[cfg(test)]
#[path = "metadata_resident_history_tests.rs"]
mod resident_history_tests;
