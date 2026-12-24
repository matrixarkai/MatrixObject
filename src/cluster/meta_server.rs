// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The metaserver in its own process, reached over a socket.
//!
//! # WHAT THIS NODE OWNS, AND WHAT IT DOES NOT
//!
//! It owns one `MatrixMetaService` and nothing else can reach it except through this socket.
//! That service is the store's control plane: the node roster, the placement of objects onto
//! nodes, the leader lease, the metadata records, leases, shards and transactions.
//!
//! It does **not** own the object-name to chunk mapping. That lives in the store's own
//! `objects` collection, and the metaserver holds only an eight-byte digest of what each
//! record would render -- enough to prove a record and an object agree, not enough to
//! rebuild one from the other. The consequence is the thing worth knowing about this node:
//! **losing it does not lose the mapping from an object to its bytes.** See
//! [`crate::cluster::directory`] for what it does lose and what that means for a caller.
//!
//! # RESTART RECOVERY
//!
//! Set `MATRIXOBJECT_METASERVER_STATE_DIR` on the binary, or use
//! `MetaNodeServer::bind_with_snapshot`, to persist and restore the metadata state.
//! Bootstrap saves a snapshot; mutations sync binary protobuf outcomes before acknowledgment. The in-memory bind
//! remains available. This recovers a single node; it does not replicate the control plane.
//!
//! # IT IS UNAUTHENTICATED
//!
//! No signing, no token, no TLS, the same as [`crate::net`] and [`crate::cluster::server`].
//! Anything that can open a socket to this port can register a node, move a placement, or
//! read the whole roster. The shipped binary binds loopback for that reason.

use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::meta_snapshot_file::MetaSnapshotFile;
use super::shutdown::ServerShutdown;

struct NodeMeta {
    groups: Arc<super::ChunkGroupCatalog>,
    service: MatrixMetaService,
    storage: Option<MetaSnapshotFile>,
    recovered: bool,
    failed: bool,
    snapshot_bound: SnapshotBound,
    #[cfg(feature = "metadata-consensus")]
    consensus: Option<Arc<super::meta_consensus::MetaConsensus>>,
    #[cfg(all(feature = "metadata-consensus", feature = "replica-server"))]
    retirement_progress: Arc<Mutex<Option<RetirementProgress>>>,
}

#[cfg(all(feature = "metadata-consensus", feature = "replica-server"))]
#[derive(Clone, Copy)]
struct RetirementProgress {
    stage_id: u64,
    retirement_position: u64,
    allocation_id: u64,
    count: u32,
}

/// The largest metadata snapshot a node will persist.
const SNAPSHOT_LIMIT: usize = 64 * 1024 * 1024;
/// How far below the limit a tracked size must stay before the exact check is skipped.
const SNAPSHOT_MARGIN: usize = 1024 * 1024;
/// Writes admitted from the tracked size before the exact size is measured again.
const SNAPSHOT_RECHECK_WRITES: u32 = 256;

/// Tracks an upper bound on the encoded metadata snapshot so that a write does not have to
/// clone and encode all metadata state just to learn that it is nowhere near the limit.
///
/// `estimate` is the exact encoded size at the last exact measurement plus a bound on every
/// growth admitted since. Whenever the bound plus a margin could reach the limit, or after a
/// fixed number of writes, the exact size is measured again, so the accept-or-refuse decision
/// near the limit is made on the exact size, as before.
struct SnapshotBound {
    limit: usize,
    estimate: Option<usize>,
    writes_since_exact: u32,
    exact_checks: u64,
}

impl SnapshotBound {
    fn new() -> Self {
        Self { limit: SNAPSHOT_LIMIT, estimate: None, writes_since_exact: 0, exact_checks: 0 }
    }
    /// True when `growth` more bytes are known to leave the snapshot within the limit.
    fn admits_without_measuring(&self, growth: usize) -> bool {
        let margin = SNAPSHOT_MARGIN.min(self.limit / 4);
        self.writes_since_exact < SNAPSHOT_RECHECK_WRITES
            && self
                .estimate
                .and_then(|estimate| estimate.checked_add(growth))
                .and_then(|bound| bound.checked_add(margin))
                .is_some_and(|bound| bound <= self.limit)
    }
    fn admitted(&mut self, growth: usize) {
        self.estimate = self.estimate.map(|estimate| estimate.saturating_add(growth));
        self.writes_since_exact += 1;
    }
    fn measured(&mut self, exact: usize) {
        self.estimate = Some(exact);
        self.writes_since_exact = 0;
        self.exact_checks += 1;
    }
}

/// An upper bound on how much a decided outcome can add to the encoded snapshot: whatever it
/// carries besides its manifest pair, plus the growth of the manifest it replaces.
fn snapshot_growth_bound(decided: &crate::placement_outcome::PlacementOutcome) -> usize {
    use prost::Message as _;
    let manifest = decided.manifest.as_ref();
    let pair = manifest.map_or(0, |outcome| outcome.encoded_len());
    let rest = decided.encoded_len().saturating_sub(pair);
    let manifest_growth = manifest.map_or(0, |outcome| {
        let before = outcome.before.as_ref().map_or(0, |m| m.encoded_len());
        let after = outcome.after.as_ref().map_or(0, |m| m.encoded_len());
        after.saturating_sub(before)
    });
    rest + manifest_growth + 512
}

impl std::ops::Deref for NodeMeta {
    type Target = MatrixMetaService;
    fn deref(&self) -> &Self::Target {
        &self.service
    }
}
impl std::ops::DerefMut for NodeMeta {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.service
    }
}
impl NodeMeta {
    fn ensure_healthy(&self) -> Result<(), ObjectError> {
        if self.failed {
            Err(ObjectError::Corruption(
                "metadata persistence failed; restart before serving requests".to_string(),
            ))
        } else {
            Ok(())
        }
    }
    fn persist(&mut self) -> Result<(), ObjectError> {
        if let Some(storage) = &self.storage {
            if let Err(err) = storage.persist(&self.service, &self.groups) {
                self.failed = true;
                return Err(ObjectError::Corruption(format!(
                    "metadata persistence failed: {err}"
                )));
            }
        }
        Ok(())
    }
}

use crate::cluster::meta_message::{
    encode_meta_reply, CommittedPlacement, MetaReply, MetaRequest, PlacementAssignment,
    PlacementNodeSummary,
};
use crate::cluster::meta_wire::MetaRequestCode;
use crate::cluster::wire::{StatusCode, MAX_PAYLOAD_BYTES};
use crate::{
    MatrixMetaService, NodeChunkHealth, NodeMetaHealth, NodePageHealth, ObjectError, PlacementNode,
};

/// One operator-configured chunk endpoint. Seeds start offline until a heartbeat.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DataNodeSeed {
    pub node_id: String,
    pub endpoint: SocketAddr,
    pub failure_domain: String,
}

impl DataNodeSeed {
    /// Parse comma-separated `node-id@socket-address@failure-domain` entries.
    pub fn parse_roster(raw: &str) -> Result<Vec<Self>, ObjectError> {
        if raw.len() > 1024 * 1024 {
            return Err(ObjectError::InvalidArgument(
                "data roster exceeds size bound".into(),
            ));
        }
        let nodes = raw
            .split(',')
            .map(|entry| {
                let fields: Vec<_> = entry.trim().split('@').collect();
                if fields.len() != 3 {
                    return Err(ObjectError::InvalidArgument(
                        "expected node-id@socket-address@failure-domain".into(),
                    ));
                }
                Ok(Self {
                    node_id: fields[0].into(),
                    endpoint: fields[1].parse().map_err(|_| {
                        ObjectError::InvalidArgument("invalid data node socket address".into())
                    })?,
                    failure_domain: fields[2].into(),
                })
            })
            .collect::<Result<Vec<_>, ObjectError>>()?;
        Self::validated(&nodes)
    }

    fn validated(nodes: &[Self]) -> Result<Vec<Self>, ObjectError> {
        use std::collections::BTreeSet;
        if nodes.is_empty() || nodes.len() > 4096 {
            return Err(ObjectError::InvalidArgument(
                "data roster must contain 1..4096 nodes".into(),
            ));
        }
        let mut nodes = nodes.to_vec();
        let mut ids = BTreeSet::new();
        let mut addresses = BTreeSet::new();
        for node in &mut nodes {
            let valid_name = |name: &str| {
                !name.is_empty()
                    && name.len() <= 128
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
            };
            if let std::net::IpAddr::V6(ip) = node.endpoint.ip() {
                if let Some(ip) = ip.to_ipv4_mapped() {
                    node.endpoint = SocketAddr::new(ip.into(), node.endpoint.port());
                }
            }
            if !valid_name(&node.node_id)
                || !valid_name(&node.failure_domain)
                || node.endpoint.port() == 0
                || node.endpoint.ip().is_unspecified()
                || node.endpoint.ip().is_multicast()
                || !ids.insert(node.node_id.clone())
                || !addresses.insert(node.endpoint)
            {
                return Err(ObjectError::InvalidArgument(
                    "invalid or duplicate data node identity/address".into(),
                ));
            }
        }
        nodes.sort_by(|a, b| a.node_id.cmp(&b.node_id));
        Ok(nodes)
    }
}

/// How a metaserver node is sized and bounded.
#[derive(Clone, Debug)]
pub struct MetaNodeOptions {
    /// Optional preloaded mutual-TLS identity required for API clients.
    pub tls: Option<super::ApiTlsConfig>,
    /// Largest payload this node will read from a frame.
    ///
    /// A length field arrives before the bytes it describes, so this is the bound on what one
    /// frame can make the node allocate.
    /// Also bounds outgoing payloads, including failure messages; minimum 24 bytes.
    pub max_payload_bytes: usize,
    /// Connection loops. Replicated metadata can use additional request responders per loop.
    pub worker_threads: usize,
    /// Maximum persistent API connections handled by each I/O loop.
    pub connections_per_worker: usize,
    /// Deadline for receiving a complete frame, including initial idle time.
    pub read_timeout: Duration,
    /// Deadline for sending a complete response.
    pub write_timeout: Duration,
}

impl Default for MetaNodeOptions {
    fn default() -> Self {
        Self {
            tls: None,
            max_payload_bytes: MAX_PAYLOAD_BYTES,
            // Idle sockets do not occupy a request worker. The higher control-plane
            // default accommodates large chunk fleets while frame memory stays bounded.
            worker_threads: 2,
            connections_per_worker: 1024,
            read_timeout: Duration::from_secs(30),
            write_timeout: Duration::from_secs(30),
        }
    }
}

/// What a node has done since it started.
///
/// Read over the socket by `Ping` rather than only printed, because a count nothing can read
/// back is not an observation -- it is a line in a log.
#[derive(Debug, Default)]
struct MetaCounters {
    requests: AtomicU64,
    failures: AtomicU64,
}

/// A bound listener and the one metaserver behind it.
pub struct MetaNodeServer {
    listener: TcpListener,
    meta: Arc<Mutex<NodeMeta>>,
    options: MetaNodeOptions,
    native_tenant_admission: Option<super::NativeTenantAdmission>,
    counters: Arc<MetaCounters>,
    stop: Arc<ServerShutdown>,
    heartbeat_ttl_ms: Option<u64>,
    /// Answer unchanged chunk health reports without a log entry (see `report_suppress_window`).
    #[cfg(feature = "metadata-consensus")]
    suppress_unchanged_reports: bool,
    /// Decide expiry from what the leader has heard (see `LeaderLiveness`); implies report suppression.
    #[cfg(feature = "metadata-consensus")]
    leader_liveness: bool,
}

impl MetaNodeServer {
    /// Bind `addr` and serve a fresh in-memory metaserver.
    pub fn bind(addr: &str, options: MetaNodeOptions) -> std::io::Result<Self> {
        Self::bind_storage(addr, options, None)
    }

    /// Restore the metadata and placement snapshot from an exclusively locked directory.
    /// The directory must already exist. Mutations are synced before acknowledgment.
    pub fn bind_with_snapshot(
        addr: &str,
        options: MetaNodeOptions,
        directory: &std::path::Path,
    ) -> std::io::Result<Self> {
        Self::bind_storage(addr, options, Some(directory))
    }

    fn bind_storage(
        addr: &str,
        options: MetaNodeOptions,
        directory: Option<&std::path::Path>,
    ) -> std::io::Result<Self> {
        crate::cluster::message::validate_payload_limit(options.max_payload_bytes)?;
        let mut service = MatrixMetaService::new();
        let (storage, recovered) = match directory {
            Some(directory) => {
                let (storage, recovered) = MetaSnapshotFile::open(directory, &mut service)?;
                (Some(storage), recovered)
            }
            None => (None, false),
        };
        if let Some(directory) = directory {
            super::api_tls::pin_file(&directory.join("api.transport"), options.tls.is_some())?;
        }
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            listener,
            meta: Arc::new(Mutex::new(NodeMeta {
                groups: Arc::new(
                    storage
                        .as_ref()
                        .map(|s| s.groups.clone())
                        .unwrap_or_default(),
                ),
                service,
                storage,
                recovered,
                failed: false,
                snapshot_bound: SnapshotBound::new(),
                #[cfg(feature = "metadata-consensus")]
                consensus: None,
                #[cfg(all(feature = "metadata-consensus", feature = "replica-server"))]
                retirement_progress: Arc::default(),
            })),
            options,
            native_tenant_admission: None,
            counters: Arc::new(MetaCounters::default()),
            stop: Arc::new(ServerShutdown::default()),
            heartbeat_ttl_ms: None,
            #[cfg(feature = "metadata-consensus")]
            suppress_unchanged_reports: false,
            #[cfg(feature = "metadata-consensus")]
            leader_liveness: false,
        })
    }

    /// Periodically expire stale chunk health through the same durable mutation path.
    /// In consensus mode only the leader can commit expiry outcomes.
    pub fn enable_heartbeat_expiry(&mut self, ttl_ms: u64) -> std::io::Result<()> {
        if !(1000..=3_600_000).contains(&ttl_ms) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "heartbeat TTL must be 1000..3600000 ms",
            ));
        }
        self.heartbeat_ttl_ms = Some(ttl_ms);
        Ok(())
    }

    /// With consensus and a heartbeat TTL, answer chunk health reports that change nothing the
    /// group replicates (same capacity, usage within 1%, stamp younger than a third of the TTL)
    /// without a log entry. Off by default. Call after `enable_heartbeat_expiry`, before `enable_raft`.
    #[cfg(feature = "metadata-consensus")]
    pub fn suppress_unchanged_reports(&mut self, on: bool) {
        self.suppress_unchanged_reports = on;
    }

    /// With consensus, let the leader decide who is silent from what it has heard (kept in its
    /// memory), so a node that reports on time costs no log entry however old its replicated stamp
    /// is. Off by default. Call before `enable_raft`.
    #[cfg(feature = "metadata-consensus")]
    pub fn leader_liveness(&mut self, on: bool) {
        self.leader_liveness = on;
    }

    /// Enable network consensus after seeding and before serving. Local snapshot
    /// storage and replicated storage must use separate directories.
    #[cfg(feature = "metadata-consensus")]
    pub fn enable_raft(&mut self, options: super::MetaRaftOptions) -> std::io::Result<usize> {
        let mut meta = self
            .meta
            .lock()
            .map_err(|_| std::io::Error::other("metadata lock poisoned"))?;
        if meta.storage.is_some() || meta.consensus.is_some() {
            return Err(std::io::Error::other(
                "metadata storage mode already configured",
            ));
        }
        let directory = options.directory.clone();
        let suppress_ms = if self.suppress_unchanged_reports {
            self.heartbeat_ttl_ms.map_or(0, super::meta_consensus::report_suppress_window)
        } else {
            0
        };
        let consensus = super::meta_consensus::MetaConsensus::open(
            options,
            meta.service.clone(),
            (*meta.groups).clone(),
            Arc::clone(&self.stop),
            self.options.max_payload_bytes,
            suppress_ms,
            self.leader_liveness,
        )?;
        super::api_tls::pin_file(&directory.join("api.transport"), self.options.tls.is_some())?;
        let node_count = consensus.node_count;
        meta.consensus = Some(Arc::new(consensus));
        meta.service = MatrixMetaService::new();
        Ok(node_count)
    }

    /// The address actually bound.
    ///
    /// Asked for rather than assumed, because a node told to bind port 0 does not know its
    /// own port until the kernel has chosen one.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Seed the legacy loopback roster for local development.
    pub fn seed_data_nodes(&self, count: usize, capacity_bytes: u64) -> Result<usize, ObjectError> {
        if count > 4096 {
            return Err(ObjectError::InvalidArgument(
                "data roster exceeds 4096 nodes".into(),
            ));
        }
        let nodes: Vec<_> = (0..count)
            .map(|index| DataNodeSeed {
                node_id: format!("data-{index}"),
                endpoint: SocketAddr::from(([127, 0, 0, 1], 17400 + index as u16)),
                failure_domain: format!("domain-{index}"),
            })
            .collect();
        self.seed_roster(&nodes, capacity_bytes, true)
    }

    /// Install a canonical roster before serving. Configured nodes remain offline
    /// until heartbeats arrive. Recovered storage takes precedence over new seeds.
    pub fn seed_data_roster(
        &self,
        nodes: &[DataNodeSeed],
        capacity_bytes: u64,
    ) -> Result<usize, ObjectError> {
        let nodes = DataNodeSeed::validated(nodes)?;
        if capacity_bytes == 0 {
            return Err(ObjectError::InvalidArgument(
                "data node capacity must be positive".into(),
            ));
        }
        self.seed_roster(&nodes, capacity_bytes, false)
    }

    /// Declare object gateways in the roster before serving. A gateway is a roster node of
    /// kind `objectstore`: it starts offline, comes online by heartbeating, and takes no data.
    /// Ids already in the roster (a restart that recovered state) are left as they are, so a
    /// restart never resets a gateway's liveness or drain flag.
    pub fn seed_gateway_roster(&self, nodes: &[DataNodeSeed]) -> Result<usize, ObjectError> {
        let nodes = DataNodeSeed::validated(nodes)?;
        let mut guard = self.meta.lock().map_err(|_| {
            ObjectError::Corruption("this metaserver's state is locked".to_string())
        })?;
        guard.ensure_healthy()?;
        #[cfg(feature = "metadata-consensus")]
        if guard.consensus.is_some() {
            return Err(ObjectError::InvalidArgument("seed before enabling consensus".into()));
        }
        let mut staged = guard.service.clone();
        for node in &nodes {
            if staged.nodes.contains_key(&node.node_id) {
                continue;
            }
            staged.register_node(PlacementNode {
                node_id: node.node_id.clone(),
                endpoint: node.endpoint.to_string(),
                service_kind: super::gateway_roster::GATEWAY_SERVICE_KIND.to_string(),
                failure_domain: node.failure_domain.clone(),
                metadata_eligible: false,
                data_eligible: false,
                gateway_eligible: true,
                serves_page_tier: false,
                metadata_value_bytes: 0,
                capacity_bytes: 0,
                used_bytes: 0,
                committed_bytes: 0,
                draining: false,
                online: false,
                last_heartbeat_ms: 0,
                page_allocator_shard_index: 0,
                page_allocator_shard_count: 1,
                meta_health: NodeMetaHealth::default(),
                page_health: NodePageHealth::default(),
                chunk_health: NodeChunkHealth::default(),
            })?;
        }
        guard.service = staged;
        guard.persist()?;
        Ok(guard
            .nodes
            .values()
            .filter(|node| node.service_kind == super::gateway_roster::GATEWAY_SERVICE_KIND)
            .count())
    }

    fn seed_roster(
        &self,
        nodes: &[DataNodeSeed],
        capacity_bytes: u64,
        online: bool,
    ) -> Result<usize, ObjectError> {
        let mut guard = self.meta.lock().map_err(|_| {
            ObjectError::Corruption("this metaserver's state is locked".to_string())
        })?;
        guard.ensure_healthy()?;
        #[cfg(feature = "metadata-consensus")]
        if guard.consensus.is_some() {
            return Err(ObjectError::InvalidArgument(
                "seed before enabling consensus".into(),
            ));
        }
        if guard.recovered {
            return Ok(guard.nodes.len());
        }
        if !guard.nodes.is_empty() {
            return Err(ObjectError::InvalidArgument(
                "data roster is already initialized".into(),
            ));
        }
        let mut staged = guard.service.clone();
        for (index, node) in nodes.iter().enumerate() {
            staged.register_node(PlacementNode {
                node_id: node.node_id.clone(),
                endpoint: node.endpoint.to_string(),
                service_kind: "chunkserver".to_string(),
                failure_domain: node.failure_domain.clone(),
                metadata_eligible: false,
                data_eligible: true,
                gateway_eligible: false,
                serves_page_tier: true,
                metadata_value_bytes: 0,
                capacity_bytes,
                used_bytes: 0,
                committed_bytes: 0,
                draining: false,
                online,
                last_heartbeat_ms: u64::from(online),
                page_allocator_shard_index: index as u64,
                page_allocator_shard_count: nodes.len().max(1) as u64,
                meta_health: NodeMetaHealth::default(),
                page_health: NodePageHealth::default(),
                chunk_health: NodeChunkHealth::default(),
            })?;
        }
        guard.service = staged;
        guard.persist()?;
        guard.recovered = guard.storage.is_some();
        Ok(guard.nodes.len())
    }

    /// Bootstrap logical Raft groups and their non-placeable health members.
    /// Persisted membership wins over later startup configuration.
    pub fn seed_chunk_groups(
        &self,
        catalog: super::ChunkGroupCatalog,
    ) -> Result<usize, ObjectError> {
        let mut guard = self
            .meta
            .lock()
            .map_err(|_| ObjectError::Corruption("metadata state locked".into()))?;
        guard.ensure_healthy()?;
        #[cfg(feature = "metadata-consensus")]
        if guard.consensus.is_some() {
            return Err(ObjectError::InvalidArgument(
                "seed before enabling consensus".into(),
            ));
        }
        if guard.recovered {
            return Ok(guard.nodes.len());
        }
        if !guard.nodes.is_empty() {
            return Err(ObjectError::InvalidArgument(
                "data roster is already initialized".into(),
            ));
        }
        let count: usize = catalog.groups().map(|g| 1 + g.member_ids.len()).sum();
        let mut staged = guard.service.clone();
        let mut index = 0;
        for group in catalog.groups() {
            let capacity = group.identity.as_ref().unwrap().capacity_bytes;
            for (id, endpoint, eligible) in
                std::iter::once((&group.placement_id, &group.api_endpoints[0], true)).chain(
                    group
                        .member_ids
                        .iter()
                        .zip(&group.api_endpoints)
                        .map(|(id, ep)| (id, ep, false)),
                )
            {
                staged.register_node(PlacementNode {
                    node_id: id.clone(),
                    endpoint: endpoint.clone(),
                    service_kind: "chunkserver".into(),
                    failure_domain: group.failure_domain.clone(),
                    metadata_eligible: false,
                    data_eligible: eligible,
                    gateway_eligible: false,
                    serves_page_tier: true,
                    metadata_value_bytes: 0,
                    capacity_bytes: capacity,
                    used_bytes: 0,
                    committed_bytes: 0,
                    draining: false,
                    online: false,
                    last_heartbeat_ms: 0,
                    page_allocator_shard_index: index,
                    page_allocator_shard_count: count.max(1) as u64,
                    meta_health: NodeMetaHealth::default(),
                    page_health: NodePageHealth::default(),
                    chunk_health: NodeChunkHealth::default(),
                })?;
                index += 1;
            }
        }
        catalog.validate_roster(&staged)?;
        guard.service = staged;
        guard.groups = Arc::new(catalog);
        guard.persist()?;
        guard.recovered = guard.storage.is_some();
        Ok(count)
    }

    /// A handle that stops accept loops and closes active connections.
    pub fn shutdown_handle(&self) -> MetaNodeShutdown {
        MetaNodeShutdown {
            stop: Arc::clone(&self.stop),
        }
    }

    /// Configure an outstanding native publication limit per authenticated tenant.
    pub fn enable_native_tenant_admission(
        &mut self,
        admission: super::NativeTenantAdmission,
    ) -> std::io::Result<()> {
        if self.options.tls.is_none() {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput,
                "native tenant admission requires mutual TLS"));
        }
        self.native_tenant_admission = Some(admission);
        Ok(())
    }

    /// Accept and serve until the shutdown handle is used.
    pub fn serve(self) -> std::io::Result<()> {
        let worker_threads = self.options.worker_threads.max(1);
        let node = self.meta.lock().map_err(|_| std::io::Error::other("metadata lock poisoned"))?;
        let local_storage = node.storage.is_some();
        #[cfg(feature = "metadata-consensus")]
        let responders = if node.consensus.is_some() {
            // Waiting on one quorum round should not block every connection on the I/O loop.
            // Preserve the connection and frame-memory budgets while bounding extra responders.
            (8 / worker_threads).clamp(1, 2)
        } else {
            1
        };
        #[cfg(not(feature = "metadata-consensus"))]
        let responders = 1;
        #[cfg(test)]
        let responders = if std::env::var_os("MATRIXOBJECT_TEST_SERIAL_META_RESPONDERS").is_some() {
            1
        } else {
            responders
        };
        #[cfg(all(test, feature = "metadata-consensus"))]
        let responders = if node.consensus.is_some()
            && std::env::var("MATRIXOBJECT_TEST_METADATA_WIDE_RESPONDERS").as_deref() == Ok("true")
        {
            (8 / worker_threads).clamp(1, 4)
        } else {
            responders
        };
        drop(node);
        let dispatch = super::connections::Dispatch::new(
            worker_threads,
            self.options.connections_per_worker.max(1),
        );
        let mut handles = Vec::with_capacity(worker_threads);
        for _ in 0..worker_threads {
            let dispatch = dispatch.clone();
            let listener = self.listener.try_clone()?;
            let meta = Arc::clone(&self.meta);
            let counters = Arc::clone(&self.counters);
            let stop = Arc::clone(&self.stop);
            let options = self.options.clone();
            let tenant_admission = self.native_tenant_admission.clone();
            handles.push(std::thread::spawn(move || {
                accept_loop(listener, meta, counters, stop, options, dispatch, responders, tenant_admission);
            }));
        }
        // Replicated storage runs cleanup on its leader's bounded proposal path.
        // Only standalone durable storage needs a separate local timer.
        if local_storage {
            let meta = Arc::clone(&self.meta);
            let stop = Arc::clone(&self.stop);
            let limit = self.options.max_payload_bytes;
            handles.push(std::thread::spawn(move || {
                while !stop.wait_for(super::staged_lease_sweeper::INTERVAL) {
                    let Ok(now) = super::staged_lease_sweeper::now_ms() else { continue };
                    let commands = match meta.lock() {
                        Ok(guard) if !guard.failed =>
                            super::staged_lease_sweeper::all_commands(&guard.service, now),
                        _ => break,
                    };
                    for command in commands {
                        if stop.is_stopped() { break; }
                        let _ = apply(&meta, command, limit);
                    }
                }
            }));
        }
        if let Some(ttl_ms) = self.heartbeat_ttl_ms {
            let meta = Arc::clone(&self.meta);
            let stop = Arc::clone(&self.stop);
            let limit = self.options.max_payload_bytes;
            handles.push(std::thread::spawn(move || {
                let interval = Duration::from_millis((ttl_ms / 3).min(1000));
                while !stop.is_stopped() {
                    if let Ok(elapsed) =
                        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
                    {
                        if let Ok(now_ms) = u64::try_from(elapsed.as_millis()) {
                            let _ = apply(
                                &meta,
                                MetaRequest::ExpireRootNodeHeartbeats { ttl_ms, now_ms },
                                limit,
                            );
                        }
                    }
                    if stop.wait_for(interval) {
                        break;
                    }
                }
            }));
        }
        for handle in handles {
            // A worker that panicked has already stopped serving; joining it is how that
            // becomes visible rather than a thread count quietly dropping to zero.
            let _ = handle.join();
        }
        #[cfg(feature = "metadata-consensus")]
        if self
            .meta
            .lock()
            .map_err(|_| std::io::Error::other("metadata lock poisoned"))?
            .consensus
            .as_ref()
            .is_some_and(|c| c.is_failed())
        {
            return Err(std::io::Error::other("metadata consensus worker failed"));
        }
        Ok(())
    }
}

/// Stops a running [`MetaNodeServer`].
#[derive(Clone, Debug)]
pub struct MetaNodeShutdown {
    stop: Arc<ServerShutdown>,
}

impl MetaNodeShutdown {
    pub fn stop(&self) {
        self.stop.stop();
    }
}

fn accept_loop(
    listener: TcpListener,
    meta: Arc<Mutex<NodeMeta>>,
    counters: Arc<MetaCounters>,
    stop: Arc<ServerShutdown>,
    options: MetaNodeOptions,
    dispatch: super::connections::Dispatch,
    responders: usize,
    tenant_admission: Option<super::NativeTenantAdmission>,
) {
    let handlers = (0..responders).map(|_| {
        |code, payload: &[u8], peer_fingerprint| {
            frame_response(code, payload, peer_fingerprint, &meta, &counters, &options, tenant_admission.as_ref())
        }
    }).collect();
    super::connections::accept_loop_with_authenticated_responders(
        listener,
        &counters.requests,
        &counters.failures,
        handlers,
        stop,
        super::connections::Options {
            tls: options.tls.clone(),
            max_payload_bytes: options.max_payload_bytes,
            read_timeout: options.read_timeout,
            write_timeout: options.write_timeout,
            connections_per_worker: options.connections_per_worker,
        },
        dispatch,
    );
}

fn frame_response(
    code: u8,
    payload: &[u8],
    peer_fingerprint: Option<[u8; 32]>,
    meta: &Arc<Mutex<NodeMeta>>,
    counters: &Arc<MetaCounters>,
    options: &MetaNodeOptions,
    tenant_admission: Option<&super::NativeTenantAdmission>,
) -> Vec<u8> {
    #[cfg(all(test, feature = "metadata-consensus"))]
    let received = (code == MetaRequestCode::NativeObject as u8 && trace_native_metadata_dispatch())
        .then(super::consensus_checkpoint::checkpoint_clock_ns);
    #[cfg(all(test, feature = "metadata-consensus"))]
    let route_received = (code == MetaRequestCode::ReadChunkRoute as u8 && trace_native_route_dispatch())
        .then(super::consensus_checkpoint::checkpoint_clock_ns);
    let encode_failure = |status, message: &str| {
        crate::cluster::message::encode_bounded_failure(status, message, options.max_payload_bytes)
    };
    match MetaRequestCode::from_u8(code) {
        None => {
            counters.failures.fetch_add(1, Ordering::Relaxed);
            // THIS IS THE ANSWER A REPLICA'S FRAME GETS. The metaserver's codes start
            // past every replica code precisely so that a client pointed at the wrong
            // port is told so instead of having its page write applied as a node
            // registration.
            encode_failure(
                StatusCode::UnknownRequest,
                &format!("request code {code} is not one this metaserver implements"),
            )
        }
        Some(code) => match MetaRequest::decode(code, payload) {
            Err(err) => {
                counters.failures.fetch_add(1, Ordering::Relaxed);
                encode_failure(StatusCode::for_error(&err), &err.to_string())
            }
            Ok(request) => {
                #[cfg(all(test, feature = "metadata-consensus"))]
                let read_received = received.filter(|_| is_native_metadata_position(&request));
                if peer_fingerprint.is_none()
                    && matches!(&request, MetaRequest::NativeObject(command)
                        if command.read.as_ref().is_some_and(|read| read.kind == 6))
                {
                    counters.failures.fetch_add(1, Ordering::Relaxed);
                    return encode_failure(
                        StatusCode::PreconditionFailed,
                        "retirement discovery requires authenticated metadata transport",
                    );
                }
                let response = dispatch_with_retirement_verification(meta, request, options, peer_fingerprint, tenant_admission).and_then(|reply| {
                    crate::cluster::message::check_reply_size(
                        reply.payload_len(),
                        options.max_payload_bytes,
                    )?;
                    Ok(reply)
                });
                #[cfg(all(test, feature = "metadata-consensus"))]
                if let Some(received) = read_received {
                    eprintln!("NATIVE_METADATA_SERVER_FRAME {received} {}", super::consensus_checkpoint::checkpoint_clock_ns());
                }
                #[cfg(all(test, feature = "metadata-consensus"))]
                if let Some(received) = route_received {
                    eprintln!("NATIVE_METADATA_SERVER_ROUTE_FRAME {received} {}", super::consensus_checkpoint::checkpoint_clock_ns());
                }
                match response {
                    Ok(reply) => encode_meta_reply(&reply),
                    Err(err) => {
                        counters.failures.fetch_add(1, Ordering::Relaxed);
                        encode_failure(StatusCode::for_error(&err), &err.to_string())
                    }
                }
            }
        },
    }
}

#[cfg(all(test, feature = "metadata-consensus"))]
fn trace_native_metadata_dispatch() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_METADATA_READS").is_some())
}

#[cfg(all(test, feature = "metadata-consensus"))]
fn trace_native_route_dispatch() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var("MATRIXOBJECT_NATIVE_TRACE_PUBLICATION_ROUTES").as_deref() == Ok("true")
    })
}

#[cfg(all(test, feature = "metadata-consensus"))]
fn is_native_metadata_position(request: &MetaRequest) -> bool {
    matches!(request, MetaRequest::NativeObject(command)
        if command.read.as_ref().is_some_and(|read| read.kind == 4))
}

fn dispatch_with_retirement_verification(
    meta: &Arc<Mutex<NodeMeta>>,
    request: MetaRequest,
    options: &MetaNodeOptions,
    peer_fingerprint: Option<[u8; 32]>,
    tenant_admission: Option<&super::NativeTenantAdmission>,
) -> Result<MetaReply, ObjectError> {
    use crate::native_object_outcome::native_operation::Operation;

    if let MetaRequest::NativeObject(command) = &request {
        if let Some(Operation::VerifyStageRetirement(target)) = &command.operation {
            #[cfg(all(feature = "metadata-consensus", feature = "replica-server"))]
            return verify_retirement_step(meta, options, target);
            #[cfg(not(all(feature = "metadata-consensus", feature = "replica-server")))]
            {
                let _ = target;
                return Err(ObjectError::PreconditionFailed("retirement requires metadata consensus".into()));
            }
        }
    }
    let admission = match (tenant_admission, &request) {
        (Some(admission), MetaRequest::NativeObject(command))
            if matches!(command.operation.as_ref(), Some(Operation::Begin(_) | Operation::Extend(_) | Operation::Publish(_))) =>
        {
            Some(admission.reserve(peer_fingerprint)?)
        }
        _ => None,
    };
    apply_with_admission(meta, request, options.max_payload_bytes, admission)
}

#[cfg(all(feature = "metadata-consensus", feature = "replica-server"))]
fn verify_retirement_step(
    meta: &Arc<Mutex<NodeMeta>>,
    options: &MetaNodeOptions,
    target: &crate::native_object_outcome::NativeEmptyStageRetirement,
) -> Result<MetaReply, ObjectError> {
    use super::native_object_commands::{NativeObjectRead, NativeObjectRequest, NativeRetirementCursor};
    use crate::native_object_outcome::{native_operation::Operation, NativeStageRetirementCompletion};

    let refused = |message: &str| ObjectError::PreconditionFailed(message.into());
    let tls = options.tls.as_ref().ok_or_else(|| refused("retirement requires authenticated metadata transport"))?;
    let progress = {
        let guard = meta.lock().map_err(|_| refused("metadata unavailable"))?;
        if guard.consensus.is_none() {
            return Err(refused("retirement requires metadata consensus"));
        }
        Arc::clone(&guard.retirement_progress)
    };
    let mut progress = progress.try_lock().map_err(|_| refused("retirement verification is busy"))?;
    let previous = progress.filter(|step| {
        step.stage_id == target.stage_id && step.retirement_position == target.expected_retirement
    });
    let request = NativeObjectRequest::query(NativeObjectRead {
        kind: 6,
        retirement_cursor: Some(NativeRetirementCursor {
            stage_id: target.stage_id,
            allocation_id: previous.map_or(0, |step| step.allocation_id),
        }),
        ..Default::default()
    });
    let result = apply(meta, MetaRequest::NativeObject(request), options.max_payload_bytes)?;
    let MetaReply::NativeObject(mut reply) = result else {
        return Ok(result);
    };
    let entry = reply.retirement_entry.take().filter(|entry| {
        entry.cursor.is_some_and(|cursor| cursor.stage_id == target.stage_id)
    });
    if let Some(entry) = entry {
        if entry.retirement_position != target.expected_retirement {
            return Err(refused("stage retirement position changed"));
        }
        let replica_options = super::ReplicaClientOptions {
            tls: Some(tls.clone()),
            connect_timeout: Duration::from_millis(300),
            read_timeout: Duration::from_secs(1),
            ..Default::default()
        };
        super::RemoteMetaClient::verify_native_retirement_with_route(
            &entry,
            &replica_options,
            |group| match apply(meta, MetaRequest::ReadChunkRoute { placement_id: group.into() },
                options.max_payload_bytes)? {
                MetaReply::ChunkRoute(route) => route.group.ok_or_else(|| refused("retirement inventory is missing")),
                _ => Err(refused("retirement inventory is unconfirmed")),
            },
        )?;
        *progress = Some(RetirementProgress {
            stage_id: target.stage_id,
            retirement_position: target.expected_retirement,
            allocation_id: entry.cursor.unwrap().allocation_id,
            count: previous.map_or(1, |step| step.count + 1),
        });
        reply.retirement_entry = Some(entry);
        return Ok(MetaReply::NativeObject(reply));
    }
    let step = previous.ok_or_else(|| refused("retired stage has no confirmed allocations"))?;
    let command = NativeObjectRequest::mutation(
        Operation::CompleteStageRetirement(NativeStageRetirementCompletion {
            stage_id: step.stage_id,
            expected_retirement: step.retirement_position,
            allocation_count: step.count,
        }),
        0,
    );
    let result = apply(meta, MetaRequest::NativeObject(command), options.max_payload_bytes)?;
    if matches!(result, MetaReply::NativeObject(_)) {
        *progress = None;
    }
    Ok(result)
}

/// Run one request against the metaserver.
///
/// Every arm is a call into `MatrixMetaService`. Nothing here decides anything about
/// placement or membership -- a refusal from the control plane travels back as its own error,
/// with its own message, so a caller reading the failure learns what the metaserver said and
/// not what this file thought about it.
fn apply(
    meta: &Arc<Mutex<NodeMeta>>,
    request: MetaRequest,
    max_payload_bytes: usize,
) -> Result<MetaReply, ObjectError> {
    apply_with_admission(meta, request, max_payload_bytes, None)
}

fn apply_with_admission(
    meta: &Arc<Mutex<NodeMeta>>,
    request: MetaRequest,
    max_payload_bytes: usize,
    _admission: Option<super::metadata_tenant_admission::Permit>,
) -> Result<MetaReply, ObjectError> {
    #[cfg(all(test, feature = "metadata-consensus"))]
    let route_trace = matches!(&request, MetaRequest::ReadChunkRoute { .. }) && trace_native_route_dispatch();
    #[cfg(all(test, feature = "metadata-consensus"))]
    let lock_requested = (route_trace || (trace_native_metadata_dispatch() && is_native_metadata_position(&request)))
        .then(super::consensus_checkpoint::checkpoint_clock_ns);
    let mut guard = meta.lock().map_err(|_| {
        // A poisoned lock means a previous request panicked while holding the control plane,
        // so its state may be half-applied. Refusing is the only honest answer: a roster
        // whose invariants were never re-established would place objects on nodes chosen
        // from it.
        ObjectError::Corruption(
            "this metaserver's state was left locked by a request that panicked, so it can \
             no longer be trusted to answer"
                .to_string(),
        )
    })?;
    #[cfg(all(test, feature = "metadata-consensus"))]
    let lock_acquired = lock_requested.map(|_| super::consensus_checkpoint::checkpoint_clock_ns());
    guard.ensure_healthy()?;
    #[cfg(feature = "metadata-consensus")]
    if let Some(consensus) = guard.consensus.clone() {
        drop(guard);
        let result = consensus.request(request, _admission);
        #[cfg(test)]
        if let Some((requested, acquired)) = lock_requested.zip(lock_acquired) {
            let label = if route_trace { "NATIVE_METADATA_SERVER_ROUTE_LOCK" } else { "NATIVE_METADATA_SERVER_LOCK" };
            eprintln!("{label} {requested} {acquired}");
        }
        return result;
    }
    if let MetaRequest::PublishChunkManifest(_) = &request {
        return Err(ObjectError::PreconditionFailed(
            "chunk manifest publication requires metadata consensus".into(),
        ));
    }
    if let MetaRequest::ChunkCatalog(command) = &request {
        if guard.storage.is_none() {
            return Err(ObjectError::PreconditionFailed("catalog update requires durable metadata storage".into()));
        }
        let groups = guard.groups.clone();
        let (outcome, reply) = super::chunk_catalog_command::prepare(&mut guard.service, &groups, command, max_payload_bytes)?;
        if !guard.recovered { guard.persist()?; guard.recovered = true; }
        if let Err(error) = guard.storage.as_mut().unwrap().append_catalog_outcome(&outcome) {
            guard.failed = true;
            return Err(ObjectError::Corruption(error.to_string()));
        }
        if let Err(error) = outcome.apply(&mut guard.service, &groups) {
            guard.failed = true;
            return Err(error);
        }
        return Ok(reply);
    }
    let request = super::health_report::stamp(request, &guard.service)?;
    let decision = match &request {
        MetaRequest::Features(command) if !command.is_read() => match super::features_commands::prepare(&guard.service, command)? {
            Some(outcome) => {
                let after = outcome.features.as_ref().and_then(|change| change.after.clone())
                    .ok_or_else(|| ObjectError::Corruption("feature outcome lacks its result".into()))?;
                Some((outcome, MetaReply::Features(after)))
            }
            None => return Ok(super::features_commands::reply(&guard.service.cluster_features)),
        },
        MetaRequest::NativeObject(command) if !command.is_read() => {
            if guard.storage.is_none() {
                return Err(ObjectError::PreconditionFailed("native object mutation requires durable metadata storage".into()));
            }
            Some(super::native_object_commands::prepare_with_admission(
                &guard.service, &guard.groups, command, max_payload_bytes,
                super::staged_lease_sweeper::now_ms()?, _admission.as_ref(),
            )?)
        }
        MetaRequest::LogChunk(command) if !command.is_read() => {
            match super::log_chunk_commands::prepare(&guard.service, &guard.groups, command, super::staged_lease_sweeper::now_ms()?)? {
                super::log_chunk_commands::Decision::Change(outcome, reply) => Some((outcome, reply)),
                super::log_chunk_commands::Decision::Unchanged(reply) => return Ok(reply),
            }
        }
        MetaRequest::StagedAllocation(command) if !command.is_read() => {
            if guard.storage.is_none() {
                return Err(ObjectError::PreconditionFailed("staged allocation requires durable metadata storage".into()));
            }
            Some(super::staged_allocation_commands::prepare(&guard.service, &guard.groups, command, max_payload_bytes)?)
        }
        MetaRequest::ManifestRetention(command) if !command.is_read() => {
            if guard.storage.is_none() {
                return Err(ObjectError::PreconditionFailed("retention requires durable metadata storage".into()));
            }
            Some(decide_retention(&guard.service, command, max_payload_bytes)?)
        }
        MetaRequest::AllocateObjectPages { page_count } => {
            if guard.storage.is_none() {
                return Err(ObjectError::PreconditionFailed(
                    "object allocation requires durable metadata storage".into(),
                ));
            }
            Some(decide_allocation(
                &guard.service,
                *page_count,
                max_payload_bytes,
            )?)
        }
        MetaRequest::PublishManifest {
            outcome,
            update_time_ms,
        } => {
            guard.groups.check_request(&request)?;
            Some(decide_manifest(
                &guard.service,
                outcome.clone(),
                *update_time_ms,
                max_payload_bytes,
            )?)
        }
        _ => None,
    };
    if let Some((decided, reply)) = decision {
        decided.check_legacy_namespace(&guard.service)?;
        if guard.storage.is_some() {
            // Preflight the local snapshot bound before persisting an outcome.
            let renewal_grows = decided.retention_deadline.as_ref().is_some_and(|change|
                prost::encoding::encoded_len_varint(change.after) > prost::encoding::encoded_len_varint(change.before));
            if decided.manifest.is_some() || decided.retention.is_some() || decided.staging.is_some()
                || decided.publication_fence.is_some() || decided.read_session_open.is_some() || renewal_grows {
                let growth = snapshot_growth_bound(&decided);
                if guard.snapshot_bound.admits_without_measuring(growth) {
                    guard.snapshot_bound.admitted(growth);
                    #[cfg(test)]
                    {
                        // Under test every admitted write is also measured exactly, so any
                        // test that reaches this path checks that the bound is never low.
                        let mut preview = guard.service.clone();
                        decided.apply(&mut preview)?;
                        let exact =
                            super::chunk_groups::encode_bootstrap(&preview, &guard.groups)?.len();
                        assert!(
                            exact <= guard.snapshot_bound.estimate.unwrap(),
                            "tracked snapshot bound {} is below the exact size {}",
                            guard.snapshot_bound.estimate.unwrap(),
                            exact
                        );
                    }
                } else {
                    let mut preview = guard.service.clone();
                    decided.apply(&mut preview)?;
                    let exact = super::chunk_groups::encode_bootstrap(&preview, &guard.groups)?.len();
                    if exact > guard.snapshot_bound.limit {
                        return Err(ObjectError::InvalidArgument(
                            "metadata snapshot exceeds 64 MiB".into(),
                        ));
                    }
                    guard.snapshot_bound.measured(exact);
                }
            }
            if !guard.recovered {
                guard.persist()?;
                guard.recovered = true;
            }
            if let Err(error) = guard.storage.as_mut().unwrap().append_outcome(&decided) {
                guard.failed = true;
                return Err(ObjectError::Corruption(error.to_string()));
            }
        }
        if let Err(error) = decided.apply(&mut guard.service) {
            guard.failed = true;
            return Err(error);
        }
        return Ok(reply);
    }
    if let MetaRequest::ExpireRootNodeHeartbeats { ttl_ms, now_ms } = &request {
        if expired_node_ids(&guard.service, *ttl_ms, *now_ms)?.is_empty() {
            return Ok(MetaReply::Expired { offline_count: 0 });
        }
    }
    let mutating = matches!(
        request,
        MetaRequest::HeartbeatRootNode { .. }
            | MetaRequest::HeartbeatChunkNode { .. }
            | MetaRequest::ExpireRootNodeHeartbeats { .. }
            | MetaRequest::CommitObjectPlacement { .. }
            | MetaRequest::CommitObjectPlacementIfCurrent { .. }
    );
    guard.groups.check_request(&request)?;
    let outcome = if mutating && guard.storage.is_some() {
        if !guard.recovered {
            guard.persist()?;
            guard.recovered = true;
        }
        let (nodes, object) = match &request {
            MetaRequest::HeartbeatRootNode { node_id, .. }
            | MetaRequest::HeartbeatChunkNode { node_id, .. } => (vec![node_id.clone()], None),
            MetaRequest::ExpireRootNodeHeartbeats { ttl_ms, now_ms } => {
                (expired_node_ids(&guard.service, *ttl_ms, *now_ms)?, None)
            }
            MetaRequest::CommitObjectPlacement { placement, .. }
            | MetaRequest::CommitObjectPlacementIfCurrent { placement, .. } => {
                let object =
                    crate::cluster::meta_message::object_id(&placement.bucket, &placement.key);
                let mut nodes = placement.node_ids.clone();
                if let Some(previous) = guard.placements.get(&object) {
                    nodes.extend(previous.node_ids.iter().cloned());
                }
                (nodes, Some(object))
            }
            _ => unreachable!(),
        };
        Some(crate::placement_outcome::PlacementOutcome::capture(
            &guard.service,
            guard.groups.affected_nodes(nodes),
            object,
        )?)
    } else {
        None
    };
    let groups = guard.groups.clone();
    let reply = apply_with_groups(&mut guard.service, request, max_payload_bytes, &groups)?;
    if let Some(outcome) = outcome {
        let persisted = outcome.finish(&guard.service).and_then(|outcome| {
            if outcome.before_index == outcome.after_index {
                return Ok(());
            }
            guard
                .storage
                .as_mut()
                .unwrap()
                .append_outcome(&outcome)
                .map_err(|err| ObjectError::Corruption(err.to_string()))
        });
        if let Err(err) = persisted {
            guard.failed = true;
            return Err(err);
        }
    }
    Ok(reply)
}

/// Restrict an expiry outcome to the nodes whose state actually changes.
pub(super) fn expired_node_ids(
    service: &MatrixMetaService,
    ttl_ms: u64,
    now_ms: u64,
) -> Result<Vec<String>, ObjectError> {
    if ttl_ms == 0 {
        return Err(ObjectError::InvalidArgument(
            "root heartbeat expiry requires ttl_ms".into(),
        ));
    }
    Ok(service
        .nodes
        .values()
        .filter(|node| {
            node.online
                && node.last_heartbeat_ms != 0
                && now_ms > node.last_heartbeat_ms
                && now_ms.saturating_sub(node.last_heartbeat_ms) > ttl_ms
        })
        .map(|node| node.node_id.clone())
        .collect())
}

pub(super) fn decide_allocation(
    service: &MatrixMetaService,
    page_count: u32,
    limit: usize,
) -> Result<(crate::placement_outcome::PlacementOutcome, MetaReply), ObjectError> {
    if service.object_manifests.publication_fence() != 0 {
        return Err(ObjectError::PreconditionFailed("publication fence requires owned allocations".into()));
    }
    let allocation_id = service
        .placement_commit_index
        .checked_add(1)
        .ok_or_else(|| {
            ObjectError::PreconditionFailed("object allocation sequence exhausted".into())
        })?;
    let allocation = crate::object_manifest::ObjectPageAllocation {
        format_version: 1,
        allocation_id,
        page_count,
    };
    allocation.validate()?;
    let reply = MetaReply::ObjectPages(allocation);
    crate::cluster::message::check_reply_size(reply.payload_len(), limit)?;
    let outcome = crate::placement_outcome::PlacementOutcome {
        version: 1,
        before_index: service.placement_commit_index,
        after_index: allocation_id,
        nodes: vec![],
        placements: vec![],
        manifest: None,
        retention: None,
        staging: None,
        publication_fence: None,
        copy_source: None,
        retention_deadline: None,
        read_session_open: None,
        read_session_removal: None,
            manifest_append: None,
            reserved: None,
            features: None,
            log_chunk: None,
            lease_batch: None,
            chunk_writer: None,
        native: None,
            forget: false,
    };
    outcome.to_payload()?;
    Ok((outcome, reply))
}

pub(super) fn decide_manifest(
    service: &MatrixMetaService,
    outcome: crate::object_manifest::ManifestOutcome,
    update_time_ms: u64,
    limit: usize,
) -> Result<(crate::placement_outcome::PlacementOutcome, MetaReply), ObjectError> {
    let decided = crate::placement_outcome::PlacementOutcome::publish_manifest(
        service,
        outcome,
        update_time_ms,
    )?;
    let reply = MetaReply::Manifest(decided.manifest.as_ref().unwrap().after.clone().unwrap());
    crate::cluster::message::check_reply_size(reply.payload_len(), limit)?;
    Ok((decided, reply))
}

pub(super) fn decide_retention(
    service: &MatrixMetaService,
    command: &crate::manifest_retention::ManifestRetentionRequest,
    limit: usize,
) -> Result<(crate::placement_outcome::PlacementOutcome, MetaReply), ObjectError> {
    use crate::manifest_retention::{ManifestRetentionChange, ManifestRetentionReply, RetainedManifest};
    command.validate()?;
    if matches!(command.version, 2 | 3) {
        return super::read_session_commands::prepare_at(service, command, limit,
            super::staged_lease_sweeper::now_ms()?);
    }
    let mut outcome = crate::placement_outcome::PlacementOutcome::capture(service, Vec::new(), None)?;
    let mut reply = ManifestRetentionReply { version: 1, ..Default::default() };
    let change = match command.action {
        1 => {
            let manifest = service.object_manifests.get(&super::meta_message::object_id(&command.bucket, &command.key))
                .filter(|manifest| !manifest.deleted && manifest.generation == command.generation)
                .map(|manifest| manifest.to_manifest()).ok_or_else(|| ObjectError::PreconditionFailed("current manifest generation cannot be retained".into()))?;
            let record = RetainedManifest {
                retention_id: service.placement_commit_index.checked_add(1)
                    .ok_or_else(|| ObjectError::PreconditionFailed("retention identity exhausted".into()))?,
                manifest: Some(manifest),
                expires_at_ms: 0,
            };
            reply.retained = Some(record.clone());
            Some(ManifestRetentionChange { before: None, after: Some(record) })
        }
        2 => {
            if command.retention_id > service.placement_commit_index {
                return Err(ObjectError::PreconditionFailed("retention handle is from a future position".into()));
            }
            match service.object_manifests.retained_manifest(command.retention_id) {
                Some(record) if record.expires_at_ms != 0 => {
                    outcome.version = 10;
                    outcome.after_index = outcome.before_index.checked_add(1)
                        .ok_or_else(|| ObjectError::PreconditionFailed("metadata position exhausted".into()))?;
                    outcome.read_session_removal = Some(crate::read_session_outcome::ReadSessionRemoval {
                        retention_id: command.retention_id, expected_expiry_ms: record.expires_at_ms,
                    });
                    None
                }
                Some(record) => Some(ManifestRetentionChange { before: Some(record.clone()), after: None }),
                None => None,
            }
        }
        _ => return Err(ObjectError::InvalidArgument("retention decision requires mutation".into())),
    };
    if let Some(change) = change {
        service.object_manifests.check_retention(&change)?;
        outcome.version = 3;
        outcome.after_index = outcome.before_index.checked_add(1)
            .ok_or_else(|| ObjectError::PreconditionFailed("metadata position exhausted".into()))?;
        outcome.retention = Some(change);
    }
    outcome.to_payload()?;
    let reply = MetaReply::ManifestRetention(reply);
    crate::cluster::message::check_reply_size(reply.payload_len(), limit)?;
    Ok((outcome, reply))
}

pub(super) fn apply_with_groups(
    service: &mut MatrixMetaService,
    request: MetaRequest,
    limit: usize,
    groups: &super::ChunkGroupCatalog,
) -> Result<MetaReply, ObjectError> {
    groups.check_request(&request)?;
    if let MetaRequest::Features(command) = &request {
        if !command.is_read() {
            return match super::features_commands::prepare(service, command)? {
                Some(outcome) => {
                    let after = outcome.features.as_ref().and_then(|change| change.after.clone())
                        .ok_or_else(|| ObjectError::Corruption("feature outcome lacks its result".into()))?;
                    outcome.apply(service)?;
                    Ok(MetaReply::Features(after))
                }
                None => Ok(super::features_commands::reply(&service.cluster_features)),
            };
        }
    }
    if let MetaRequest::PublishChunkManifest(outcome) = &request {
        return match super::chunk_manifest_command::prepare(service, outcome)? {
            super::chunk_manifest_command::Decision::Change(outcome, manifest) => {
                super::chunk_manifest_command::apply(service, outcome)?;
                Ok(MetaReply::ChunkManifest(manifest))
            }
            super::chunk_manifest_command::Decision::Unchanged(manifest) => Ok(MetaReply::ChunkManifest(manifest)),
        };
    }
    if let MetaRequest::NativeObject(command) = &request {
        if command.read.as_ref().is_some_and(|read| read.kind == 7) {
            return super::native_object_commands::read_placement(
                service, groups, command, limit, super::staged_lease_sweeper::now_ms()?,
            );
        }
        if !command.is_read() {
            let (outcome, reply) = super::native_object_commands::prepare(service, groups, command, limit, super::staged_lease_sweeper::now_ms()?)?;
            outcome.apply(service)?;
            return Ok(reply);
        }
    }
    if let MetaRequest::LogChunk(command) = &request {
        if !command.is_read() {
            return match super::log_chunk_commands::prepare(service, groups, command, super::staged_lease_sweeper::now_ms()?)? {
                super::log_chunk_commands::Decision::Change(outcome, reply) => {
                    outcome.apply(service)?;
                    Ok(reply)
                }
                super::log_chunk_commands::Decision::Unchanged(reply) => Ok(reply),
            };
        }
    }
    if let MetaRequest::StagedAllocation(command) = &request {
        if !command.is_read() {
            let (outcome, reply) = super::staged_allocation_commands::prepare(service, groups, command, limit)?;
            outcome.apply(service)?;
            return Ok(reply);
        }
    }
    if let MetaRequest::ManifestRetention(command) = &request {
        if !command.is_read() {
            let (outcome, reply) = decide_retention(service, command, limit)?;
            outcome.apply(service)?;
            return Ok(reply);
        }
    }
    if let MetaRequest::PlanAppendRoutes(command) = &request {
        command.validate()?;
        let (current, stored) = service.object_manifests.get_with_digest(&super::meta_message::object_id(&command.bucket, &command.key))?
            .ok_or_else(|| ObjectError::PreconditionFailed("append plan prior manifest missing".into()))?;
        if current.deleted || current.format_version != 2 || current.generation != command.generation
            || stored.digest != command.manifest_sha256 {
            return Err(ObjectError::PreconditionFailed("append plan prior manifest changed".into()));
        }
        let MetaReply::Plan(plan) = apply_to_meta(service, MetaRequest::PlanObjectPlacement {
            bucket: command.bucket.clone(), key: command.key.clone(), length: command.length,
            replica_count: command.replica_count,
        }, limit)? else { unreachable!() };
        if plan.node_ids.iter().any(|id| groups.get(id).is_none()) {
            return Err(ObjectError::PreconditionFailed("append plan selected an unconfigured group".into()));
        }
        let routes = if plan.node_ids.len() <= 32 {
            plan.node_ids.iter().map(|id| groups.routing_view(id)).collect::<Result<Vec<_>, _>>()?
        } else { Vec::new() };
        let value = super::append_plan::AppendPlanReply { version: 1,
            plan: MetaReply::Plan(plan).encode_payload(), routes, generation: command.generation,
            manifest_sha256: command.manifest_sha256.clone() };
        value.checked_plan()?;
        let reply = MetaReply::AppendPlan(value);
        super::message::check_reply_size(reply.payload_len(), limit.min(super::append_plan::MAX_REPLY_BYTES))?;
        return Ok(reply);
    }
    if let MetaRequest::PlanObjectPlacementRoutes { bucket, key, length, replica_count }
    | MetaRequest::PlanObjectWriteRoutes { bucket, key, length, replica_count }
    | MetaRequest::PlanObjectWriteRoutesWide { bucket, key, length, replica_count } = &request {
        let max_groups = if matches!(&request, MetaRequest::PlanObjectWriteRoutesWide { .. }) {
            32
        } else {
            4
        };
        if !(1..=max_groups).contains(replica_count) {
            return Err(ObjectError::InvalidArgument(format!(
                "combined placement width must be one through {max_groups}"
            )));
        }
        let write_plan = matches!(&request,
            MetaRequest::PlanObjectWriteRoutes { .. }
            | MetaRequest::PlanObjectWriteRoutesWide { .. });
        let current = write_plan.then(|| service.object_manifests
            .get_manifest(&super::meta_message::object_id(bucket, key))).flatten();
        let plan = match apply_to_meta(service, MetaRequest::PlanObjectPlacement {
            bucket: bucket.clone(), key: key.clone(), length: *length,
            replica_count: *replica_count,
        }, limit)? {
            MetaReply::Plan(plan) => plan,
            _ => unreachable!(),
        };
        let routes = plan.node_ids.iter().map(|id| groups.routing_view(id))
            .collect::<Result<Vec<_>, _>>()?;
        let reply = if write_plan {
            MetaReply::WritePlanRoutes { current, plan, routes }
        } else {
            MetaReply::PlanRoutes { plan, routes }
        };
        crate::cluster::message::check_reply_size(
            reply.payload_len(), limit.min(if write_plan {
                super::meta_message::MAX_WRITE_PLAN_REPLY_BYTES
            } else {
                super::meta_message::MAX_PLAN_ROUTE_REPLY_BYTES
            }),
        )?;
        return Ok(reply);
    }
    if let MetaRequest::ReadManifestRoutes { bucket, key }
    | MetaRequest::ReadManifestRoutesWide { bucket, key } = &request {
        let manifest = match apply_to_meta(service, MetaRequest::ReadManifest {
            bucket: bucket.clone(), key: key.clone(),
        }, limit)? {
            MetaReply::Manifest(manifest) => manifest,
            _ => unreachable!(),
        };
        let max_routes = if matches!(&request, MetaRequest::ReadManifestRoutesWide { .. }) {
            8
        } else {
            4
        };
        let routes = super::meta_message::manifest_route_names(&manifest, max_routes).iter()
            .map(|id| groups.routing_view(id))
            .collect::<Result<Vec<_>, _>>()?;
        let mut reply = MetaReply::ManifestRoutes { manifest, routes,
            publication_fence: service.object_manifests.publication_fence() };
        let max_reply_bytes = if max_routes == 8 {
            super::meta_message::MAX_MANIFEST_ROUTE_WIDE_REPLY_BYTES
        } else {
            super::meta_message::MAX_MANIFEST_ROUTE_REPLY_BYTES
        };
        if reply.payload_len() > limit.min(max_reply_bytes) {
            if let MetaReply::ManifestRoutes { routes, .. } = &mut reply {
                routes.clear();
            }
        }
        crate::cluster::message::check_reply_size(reply.payload_len(), limit)?;
        return Ok(reply);
    }
    if let MetaRequest::ReadManifestRange { bucket, key, offset, length } = &request {
        let (stored, digest) = service.object_manifests
            .get_with_digest(&super::meta_message::object_id(bucket, key))?
            .ok_or_else(|| ObjectError::NotFound("object manifest missing".into()))?;
        // Nothing is selected from a deleted object, an empty range or one past the end; the
        // reader says which of those it is from the header.
        let end = offset.checked_add(*length).filter(|end| *end <= stored.length);
        let extents = match end {
            Some(end) if !stored.deleted && *length != 0 => stored.extents.overlapping(*offset, end),
            _ => Vec::new(),
        };
        let manifest = crate::object_manifest::ObjectManifest {
            format_version: stored.format_version, bucket: stored.bucket.clone(), key: stored.key.clone(),
            generation: stored.generation, length: stored.length, extents, deleted: stored.deleted,
        };
        let routes = super::meta_message::manifest_route_names(&manifest, 8).iter()
            .map(|id| groups.routing_view(id))
            .collect::<Result<Vec<_>, _>>()?;
        let mut entry = super::ManifestRangeEntry { manifest, routes, manifest_sha256: digest.digest.clone(),
            publication_fence: service.object_manifests.publication_fence() };
        if entry.encoded_len() > limit.min(super::ManifestRangeEntry::MAX_BYTES) {
            entry.routes.clear();
        }
        let reply = MetaReply::ManifestRange(entry);
        crate::cluster::message::check_reply_size(reply.payload_len(), limit)?;
        return Ok(reply);
    }
    if let MetaRequest::ReadManifestRoutesBatch { objects } = &request {
        let mut entries = Vec::with_capacity(objects.len());
        for (bucket, key) in objects {
            let manifest = match apply_to_meta(service, MetaRequest::ReadManifest {
                bucket: bucket.clone(), key: key.clone(),
            }, limit)? {
                MetaReply::Manifest(manifest) => manifest,
                _ => unreachable!(),
            };
            let routes = super::meta_message::manifest_route_names(&manifest, 4).iter()
                .map(|id| groups.routing_view(id))
                .collect::<Result<Vec<_>, _>>()?;
            entries.push(super::ManifestRouteEntry { manifest, routes,
                publication_fence: service.object_manifests.publication_fence() });
        }
        let mut reply = MetaReply::ManifestRoutesBatch { objects: entries };
        if reply.payload_len() > limit {
            if let MetaReply::ManifestRoutesBatch { objects } = &mut reply {
                for object in objects {
                    object.routes.clear();
                }
            }
        }
        crate::cluster::message::check_reply_size(reply.payload_len(), limit)?;
        return Ok(reply);
    }
    if let MetaRequest::AllocateObjectPages { page_count } = &request {
        let (decided, reply) = decide_allocation(service, *page_count, limit)?;
        decided.apply(service)?;
        return Ok(reply);
    }
    if let MetaRequest::PublishManifest {
        outcome,
        update_time_ms,
    } = &request
    {
        let (decided, reply) = decide_manifest(service, outcome.clone(), *update_time_ms, limit)?;
        decided.apply(service)?;
        return Ok(reply);
    }

    if let MetaRequest::ReadChunkRoute { placement_id } = &request {
        let reply = MetaReply::ChunkRoute(groups.routing_view(placement_id)?);
        crate::cluster::message::check_reply_size(reply.payload_len(), limit)?;
        return Ok(reply);
    }
    if let MetaRequest::ListChunkRoutes { after, limit: page_limit } = &request {
        let mut names = groups.groups()
            .map(|group| group.placement_id.as_str())
            .filter(|name| *name > after.as_str())
            .take(*page_limit as usize + 1);
        let ids: Vec<_> = names.by_ref().take(*page_limit as usize).collect();
        let has_more = names.next().is_some();
        let routes = ids.into_iter()
            .map(|id| groups.routing_view(id))
            .collect::<Result<Vec<_>, _>>()?;
        let reply = MetaReply::ChunkRoutePage(super::chunk_group_route::RoutePage {
            version: 1,
            routes,
            has_more,
        });
        crate::cluster::message::check_reply_size(reply.payload_len(), limit)?;
        return Ok(reply);
    }
    if let MetaRequest::ReadChunkRoutes { placement_ids }
        | MetaRequest::ReadChunkRoutesWide { placement_ids } = &request
    {
        let routes = placement_ids.iter()
            .map(|id| groups.routing_view(id))
            .collect::<Result<Vec<_>, _>>()?;
        let reply = MetaReply::ChunkRoutes(super::chunk_group_route::RouteBatch {
            version: 1,
            routes,
        });
        crate::cluster::message::check_reply_size(reply.payload_len(), limit)?;
        return Ok(reply);
    }
    if let MetaRequest::ReadChunkGroup { placement_id } = &request {
        let reply = groups
            .get(placement_id)
            .cloned()
            .map(MetaReply::ChunkGroup)
            .ok_or_else(|| ObjectError::NotFound("chunk group missing".into()))?;
        crate::cluster::message::check_reply_size(reply.payload_len(), limit)?;
        return Ok(reply);
    }
    let affected = match &request {
        MetaRequest::HeartbeatRootNode { node_id, .. }
        | MetaRequest::HeartbeatChunkNode { node_id, .. } => vec![node_id.clone()],
        MetaRequest::ExpireRootNodeHeartbeats { ttl_ms, now_ms } => {
            expired_node_ids(service, *ttl_ms, *now_ms)?
        }
        _ => Vec::new(),
    };
    let reply = apply_to_meta(service, request, limit)?;
    if !affected.is_empty() {
        groups.project(service, &affected);
    }
    Ok(reply)
}

pub(super) fn apply_to_meta(
    guard: &mut MatrixMetaService,
    request: MetaRequest,
    max_payload_bytes: usize,
) -> Result<MetaReply, ObjectError> {
    match request {
        MetaRequest::Features(command) if command.is_read() => super::features_commands::read(guard, &command),
        MetaRequest::Features(_) => Err(ObjectError::InvalidArgument("feature changes require catalog dispatch".into())),
        MetaRequest::NativeObject(command) if command.is_read() => super::native_object_commands::read(guard, &command, max_payload_bytes, super::staged_lease_sweeper::now_ms()?),
        MetaRequest::NativeObject(_) => Err(ObjectError::InvalidArgument("native object mutations require catalog dispatch".into())),
        MetaRequest::LogChunk(command) if command.is_read() => super::log_chunk_commands::read(guard, &command),
        MetaRequest::LogChunk(_) => Err(ObjectError::InvalidArgument("log chunk changes require catalog dispatch".into())),
        MetaRequest::PublishChunkManifest(_) => Err(ObjectError::InvalidArgument("chunk manifest publication requires durable dispatch".into())),
        MetaRequest::StagedAllocation(command) => super::staged_allocation_commands::read(guard, &command, max_payload_bytes),
        MetaRequest::ManifestRetention(command) => {
            command.validate()?;
            let mut value = crate::manifest_retention::ManifestRetentionReply { version: 1, ..Default::default() };
            match command.action {
                3 => {
                    let record = guard.object_manifests.retained_manifest(command.retention_id)
                        .ok_or_else(|| ObjectError::NotFound("retained manifest missing".into()))?;
                    let remaining = super::read_session_commands::remaining(record)?;
                    if remaining != 0 { value.version = 3; value.lease_ms = remaining; }
                    value.retained = Some(record.clone());
                }
                4 => (value.retention_ids, value.has_more) = guard.object_manifests.retention_ids(command.retention_id, command.limit as usize),
                _ => return Err(ObjectError::InvalidArgument("retention mutation requires durable dispatch".into())),
            }
            let reply = MetaReply::ManifestRetention(value);
            crate::cluster::message::check_reply_size(reply.payload_len(), max_payload_bytes)?;
            Ok(reply)
        }
        MetaRequest::ChunkCatalog(_) => Err(ObjectError::InvalidArgument("catalog update requires durable dispatch".into())),
        MetaRequest::AllocateObjectPages { .. } => Err(ObjectError::InvalidArgument(
            "allocation requires durable dispatch".into(),
        )),
        MetaRequest::PublishManifest { .. } => Err(ObjectError::InvalidArgument(
            "publication requires a chunk catalog".into(),
        )),
        MetaRequest::ReadChunkManifest { bucket, key } => {
            crate::validate_bucket(&bucket)?;
            crate::validate_key(&key)?;
            let id = crate::ObjectId::new(bucket.as_str(), key.as_str());
            if guard.native_objects.is_unlinked_object_name(&id) {
                return Err(ObjectError::NotFound(format!("chunk manifest {bucket}/{key} is not in the catalog")));
            }
            let manifest = guard
                .chunk_catalog
                .get(&id)
                .ok_or_else(|| ObjectError::NotFound(format!("chunk manifest {bucket}/{key} is not in the catalog")))?;
            let reply = MetaReply::ChunkManifest(manifest.as_ref().clone());
            crate::cluster::message::check_reply_size(reply.payload_len(), max_payload_bytes)?;
            Ok(reply)
        }
        MetaRequest::ListChunkManifests(request) => {
            let page = guard.chunk_catalog.list_visible_page(&request, |id| {
                !guard.native_objects.is_unlinked_object_name(id)
            })?;
            let reply = MetaReply::Manifests(page);
            crate::cluster::message::check_reply_size(reply.payload_len(), max_payload_bytes)?;
            Ok(reply)
        }
        MetaRequest::ListManifests(request) => {
            let reply = MetaReply::Manifests(guard.object_manifests.list_page(&request)?);
            crate::cluster::message::check_reply_size(reply.payload_len(), max_payload_bytes)?;
            Ok(reply)
        }
        MetaRequest::ReadManifest { bucket, key } => {
            crate::validate_bucket(&bucket)?;
            crate::validate_key(&key)?;
            let value = guard
                .object_manifests
                .get_manifest(&super::meta_message::object_id(&bucket, &key))
                .ok_or_else(|| ObjectError::NotFound("object manifest missing".into()))?;
            let reply = MetaReply::Manifest(value);
            crate::cluster::message::check_reply_size(reply.payload_len(), max_payload_bytes)?;
            Ok(reply)
        }
        MetaRequest::ReadManifestRoutes { .. } => Err(ObjectError::PreconditionFailed(
            "manifest routes require a chunk catalog".into(),
        )),
        MetaRequest::ReadManifestRoutesWide { .. } => Err(ObjectError::PreconditionFailed(
            "wide manifest routes require a chunk catalog".into(),
        )),
        MetaRequest::ReadManifestRoutesBatch { .. } => Err(ObjectError::PreconditionFailed(
            "manifest route batches require a chunk catalog".into(),
        )),
        MetaRequest::ReadManifestRange { .. } => Err(ObjectError::PreconditionFailed(
            "manifest range reads require a chunk catalog".into(),
        )),
        MetaRequest::PlanObjectPlacementRoutes { .. } => Err(ObjectError::PreconditionFailed(
            "placement routes require the chunk catalog".into(),
        )),
        MetaRequest::PlanObjectWriteRoutes { .. } => Err(ObjectError::PreconditionFailed(
            "write plan routes require the chunk catalog".into(),
        )),
        MetaRequest::PlanAppendRoutes(_) => Err(ObjectError::PreconditionFailed("append plan routes require the chunk catalog".into())),
        MetaRequest::PlanObjectWriteRoutesWide { .. } => Err(ObjectError::PreconditionFailed(
            "wide write plan routes require the chunk catalog".into(),
        )),

        MetaRequest::ReadChunkGroup { .. } | MetaRequest::ReadChunkRoute { .. }
        | MetaRequest::ListChunkRoutes { .. }
        | MetaRequest::ReadChunkRoutes { .. } | MetaRequest::ReadChunkRoutesWide { .. } => {
            Err(ObjectError::NotFound("chunk group missing".into()))
        }
        MetaRequest::ReportChunkNode { .. } => Err(ObjectError::PreconditionFailed(
            "chunk health report requires a decided timestamp".into(),
        )),
        MetaRequest::HeartbeatChunkNode {
            node_id,
            expected_endpoint,
            used_bytes,
            capacity_bytes,
            online,
            now_ms,
        } => {
            let node = guard
                .nodes
                .get(&node_id)
                .ok_or_else(|| ObjectError::NotFound("chunk heartbeat node missing".into()))?;
            if node.endpoint != expected_endpoint || node.service_kind != "chunkserver" {
                return Err(ObjectError::PreconditionFailed(
                    "chunk heartbeat endpoint does not match membership".into(),
                ));
            }
            let draining = node.draining;
            apply_to_meta(
                guard,
                MetaRequest::HeartbeatRootNode {
                    node_id,
                    used_bytes,
                    capacity_bytes,
                    draining,
                    online,
                    now_ms,
                },
                max_payload_bytes,
            )
        }
        MetaRequest::HeartbeatRootNode {
            node_id,
            used_bytes,
            capacity_bytes,
            draining,
            online,
            now_ms,
        } => {
            if let Some(node) = guard.nodes.get(&node_id) {
                let size = crate::cluster::meta_message::node_payload_len(
                    &node.node_id,
                    &node.endpoint,
                    &node.service_kind,
                    &node.failure_domain,
                );
                crate::cluster::message::check_reply_size(size, max_payload_bytes)?;
            }
            let node = guard.heartbeat_node(
                &node_id,
                used_bytes,
                capacity_bytes,
                draining,
                online,
                now_ms,
            )?;
            Ok(MetaReply::PlacementNode(
                PlacementNodeSummary::from_placement_node(&node),
            ))
        }
        MetaRequest::ExpireRootNodeHeartbeats { ttl_ms, now_ms } => Ok(MetaReply::Expired {
            offline_count: guard.expire_node_heartbeats(ttl_ms, now_ms)?,
        }),
        MetaRequest::ListRootNodes => {
            let size = guard.nodes.values().fold(8usize, |n, node| {
                n.saturating_add(crate::cluster::meta_message::node_payload_len(
                    &node.node_id,
                    &node.endpoint,
                    &node.service_kind,
                    &node.failure_domain,
                ))
            });
            crate::cluster::message::check_reply_size(size, max_payload_bytes)?;
            Ok(MetaReply::RootNodes(
                guard
                    .nodes
                    .values()
                    .map(PlacementNodeSummary::from_placement_node)
                    .collect(),
            ))
        }
        MetaRequest::PlanObjectPlacement {
            bucket,
            key,
            length,
            replica_count,
        } => {
            let width = usize::try_from(replica_count).map_err(|_| {
                ObjectError::InvalidArgument(format!(
                    "a placement width of {replica_count} does not fit this build's \
                     address size"
                ))
            })?;
            let plan = guard.plan_object_placement(
                crate::cluster::meta_message::object_id(&bucket, &key),
                length,
                width,
            )?;
            Ok(MetaReply::Plan(PlacementAssignment::from_plan(&plan)))
        }
        MetaRequest::Membership(_) => Err(ObjectError::InvalidArgument(
            "membership requires an enabled consensus group".into(),
        )),
        MetaRequest::GroupIdentity => Err(ObjectError::InvalidArgument(
            "metadata node has no Raft group".into(),
        )),
        MetaRequest::CommitObjectPlacementIfCurrent {
            placement,
            expected,
            expected_plan_checksum,
        } => {
            if placement.version == 0
                || placement.node_ids.is_empty()
                || placement
                    .node_ids
                    .iter()
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
                    != placement.node_ids.len()
                || expected.as_ref().is_some_and(|old| {
                    old.bucket != placement.bucket
                        || old.key != placement.key
                        || old.version >= placement.version
                })
            {
                return Err(ObjectError::InvalidArgument(
                    "invalid conditional placement identity or version".into(),
                ));
            }
            let current = guard
                .placements
                .get(&crate::cluster::meta_message::object_id(
                    &placement.bucket,
                    &placement.key,
                ))
                .map(CommittedPlacement::from_placement);
            if current != expected {
                return Err(ObjectError::PreconditionFailed(
                    "object placement changed".into(),
                ));
            }
            apply_to_meta(
                guard,
                MetaRequest::CommitObjectPlacement {
                    placement,
                    expected_plan_checksum,
                },
                max_payload_bytes,
            )
        }
        MetaRequest::CommitObjectPlacement {
            placement,
            expected_plan_checksum,
        } => {
            crate::cluster::message::check_reply_size(
                crate::cluster::meta_message::placement_payload_len(&placement),
                max_payload_bytes,
            )?;
            let committed = guard
                .commit_object_placement(placement.into_placement(), &expected_plan_checksum)?;
            Ok(MetaReply::Placement(CommittedPlacement::from_placement(
                &committed,
            )))
        }
        MetaRequest::ReadObjectRootPlacement { bucket, key } => {
            let object_id = crate::cluster::meta_message::object_id(&bucket, &key);
            let placement = guard.placements.get(&object_id).ok_or_else(|| {
                ObjectError::NotFound(format!("no placement is committed for {bucket}/{key}"))
            })?;
            Ok(MetaReply::Placement(CommittedPlacement::from_placement(
                placement,
            )))
        }
        MetaRequest::Ping => Ok(MetaReply::Pong {
            node_count: guard.nodes.len() as u64,
            placement_count: guard.placements.len() as u64,
            commit_index: guard.placement_commit_index,
        }),
    }
}

#[cfg(test)]
mod chunk_group_tests {
    #[test]
    fn received_health_local_journal_keeps_timestamp_after_restart() {
        use super::{apply, MetaReply, MetaRequest};
        use crate::cluster::{DataNodeSeed, MetaNodeOptions, MetaNodeServer};
        let directory = std::env::temp_dir().join(format!(
            "health-clock-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&directory).unwrap();
        let server = MetaNodeServer::bind_with_snapshot(
            "127.0.0.1:0",
            MetaNodeOptions::default(),
            &directory,
        )
        .unwrap();
        server
            .seed_data_roster(
                &DataNodeSeed::parse_roster("chunk-1@127.0.0.1:9100@rack").unwrap(),
                1024,
            )
            .unwrap();
        let request = MetaRequest::ReportChunkNode {
            node_id: "chunk-1".into(),
            expected_endpoint: "127.0.0.1:9100".into(),
            used_bytes: 17,
            capacity_bytes: 1024,
            online: true,
        };
        let MetaReply::PlacementNode(reported) = apply(&server.meta, request, 65536).unwrap()
        else {
            panic!("missing report")
        };
        assert!(reported.last_heartbeat_ms > 0);
        let explicit = MetaRequest::HeartbeatChunkNode {
            node_id: "chunk-1".into(),
            expected_endpoint: "127.0.0.1:9100".into(),
            used_bytes: 17,
            capacity_bytes: 1024,
            online: true,
            now_ms: u64::MAX,
        };
        apply(&server.meta, explicit, 65536).unwrap();
        // The retained timestamp is ahead of every representable wall-clock sample.
        let automatic = MetaRequest::ReportChunkNode {
            node_id: "chunk-1".into(),
            expected_endpoint: "127.0.0.1:9100".into(),
            used_bytes: 18,
            capacity_bytes: 1024,
            online: true,
        };
        let MetaReply::PlacementNode(reported) =
            apply(&server.meta, automatic.clone(), 65536).unwrap()
        else {
            panic!("missing rollback report")
        };
        assert_eq!(reported.last_heartbeat_ms, u64::MAX);
        assert_eq!(reported.used_bytes, 18);
        drop(server);
        let recovered = MetaNodeServer::bind_with_snapshot(
            "127.0.0.1:0",
            MetaNodeOptions::default(),
            &directory,
        )
        .unwrap();
        let MetaReply::RootNodes(nodes) =
            apply(&recovered.meta, MetaRequest::ListRootNodes, 65536).unwrap()
        else {
            panic!("missing roster")
        };
        assert_eq!(nodes, vec![reported.clone()]);
        assert_eq!(
            apply(&recovered.meta, automatic, 65536).unwrap(),
            MetaReply::PlacementNode(reported)
        );
        let stale = MetaRequest::HeartbeatChunkNode {
            node_id: "chunk-1".into(),
            expected_endpoint: "127.0.0.1:9100".into(),
            used_bytes: 19,
            capacity_bytes: 1024,
            online: true,
            now_ms: u64::MAX - 1,
        };
        assert!(apply(&recovered.meta, stale, 65536).is_err());
        drop(recovered);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn a_seeded_gateway_is_listed_only_while_it_heartbeats_online_and_is_not_draining() {
        use crate::cluster::gateway_roster::live_gateways;
        let server = MetaNodeServer::bind("127.0.0.1:0", MetaNodeOptions::default()).unwrap();
        server
            .seed_data_roster(&DataNodeSeed::parse_roster("chunk-1@127.0.0.1:9100@rack").unwrap(), 1024)
            .unwrap();
        server
            .seed_gateway_roster(
                &DataNodeSeed::parse_roster("gw-1@127.0.0.1:9200@rack-a,gw-2@127.0.0.1:9201@rack-b").unwrap(),
            )
            .unwrap();
        let roster = |server: &MetaNodeServer| {
            let MetaReply::RootNodes(nodes) = apply(&server.meta, MetaRequest::ListRootNodes, 65536).unwrap()
            else {
                panic!("missing roster")
            };
            nodes
        };
        let nodes = roster(&server);
        let gateway = nodes.iter().find(|n| n.node_id == "gw-1").unwrap();
        assert!(gateway.gateway_eligible && !gateway.data_eligible && !gateway.online);
        assert_eq!(gateway.service_kind, "objectstore");
        assert!(live_gateways(&nodes).is_empty(), "declared but silent gateways are not live");
        let beat = |id: &str, draining: bool, now_ms: u64| MetaRequest::HeartbeatRootNode {
            node_id: id.into(),
            used_bytes: 0,
            capacity_bytes: 0,
            draining,
            online: true,
            now_ms,
        };
        apply(&server.meta, beat("gw-1", false, 1_000), 65536).unwrap();
        apply(&server.meta, beat("gw-2", false, 1_000), 65536).unwrap();
        let live: Vec<_> = live_gateways(&roster(&server)).into_iter().map(|g| g.node_id).collect();
        assert_eq!(live, ["gw-1", "gw-2"], "the chunk node is never a gateway");
        // gw-2 withdraws; gw-1 goes silent and the expiry loop's command takes it offline.
        apply(&server.meta, beat("gw-2", true, 2_000), 65536).unwrap();
        apply(&server.meta, beat("gw-1", false, 1_500), 65536).unwrap();
        apply(&server.meta, MetaRequest::ExpireRootNodeHeartbeats { ttl_ms: 1_000, now_ms: 9_000 }, 65536).unwrap();
        assert!(live_gateways(&roster(&server)).is_empty());
        // And it comes back by heartbeating again.
        apply(&server.meta, beat("gw-1", false, 10_000), 65536).unwrap();
        let live: Vec<_> = live_gateways(&roster(&server)).into_iter().map(|g| g.node_id).collect();
        assert_eq!(live, ["gw-1"]);
    }

    #[test]
    fn seeding_a_gateway_roster_twice_keeps_the_liveness_it_already_has() {
        let server = MetaNodeServer::bind("127.0.0.1:0", MetaNodeOptions::default()).unwrap();
        let roster = DataNodeSeed::parse_roster("gw-1@127.0.0.1:9200@rack-a").unwrap();
        server.seed_gateway_roster(&roster).unwrap();
        apply(
            &server.meta,
            MetaRequest::HeartbeatRootNode {
                node_id: "gw-1".into(), used_bytes: 0, capacity_bytes: 0, draining: false, online: true, now_ms: 5,
            },
            65536,
        )
        .unwrap();
        assert_eq!(server.seed_gateway_roster(&roster).unwrap(), 1);
        let MetaReply::RootNodes(nodes) = apply(&server.meta, MetaRequest::ListRootNodes, 65536).unwrap() else {
            panic!("missing roster")
        };
        assert!(nodes.iter().find(|n| n.node_id == "gw-1").unwrap().online);
    }

    use super::*;
    use crate::cluster::{chunk_groups::tests::config, ChunkGroupCatalog};
    #[test]
    fn native_placement_filters_raft_draining_and_full_groups() {
        use crate::cluster::native_object_commands::{self, NativeObjectRead, NativeObjectRequest};

        let mut raft = config();
        raft.identity.as_mut().unwrap().capacity_bytes = 8192;
        let mut star = raft.clone();
        star.placement_id = "star".into();
        let identity = star.identity.as_mut().unwrap();
        identity.version = 3;
        identity.group_id = 2;
        identity.capacity_bytes = 4096;
        identity.peer_endpoints.clear();
        star.api_endpoints = (9301..=9303).map(|port| format!("127.0.0.1:{port}")).collect();
        star.member_ids = (1..=3).map(|id| format!("star-{id}")).collect();

        let groups = ChunkGroupCatalog::new(vec![raft, star]).unwrap();
        let server = MetaNodeServer::bind("127.0.0.1:0", MetaNodeOptions::default()).unwrap();
        server.seed_chunk_groups(groups.clone()).unwrap();
        let mut guard = server.meta.lock().unwrap();
        let service = &mut guard.service;
        let native = crate::native_object_outcome_tests::service();
        service.cluster_features = native.cluster_features;
        service.placement_commit_index = native.placement_commit_index;
        service.next_commit_index = native.next_commit_index;
        for node in service.nodes.values_mut() {
            node.online = true;
        }

        let (begin, reply) = native_object_commands::prepare(
            service, &groups, &native_object_commands::tests::begin_request("automatic"), 8192, 1000,
        ).unwrap();
        begin.apply(service).unwrap();
        let MetaReply::NativeObject(reply) = reply else { panic!("missing native stage") };
        let start = reply.start.unwrap();
        let selected = |service: &MatrixMetaService, placement_length| {
            let query = NativeObjectRequest::query(NativeObjectRead {
                kind: 7,
                stage_id: start.stage_id,
                holder: start.holder.clone(),
                request_nonce: start.request_nonce.clone(),
                placement_length,
                ..Default::default()
            });
            native_object_commands::read_placement(service, &groups, &query, 8192, 1001)
        };
        let MetaReply::NativeObject(reply) = selected(service, 4096).unwrap() else {
            panic!("missing native placement route");
        };
        assert_eq!(reply.placement_route.unwrap().group.unwrap().placement_id, "star");
        assert!(selected(service, 4097).is_err());
        service.nodes.get_mut("star").unwrap().used_bytes = 4096;
        assert!(selected(service, 1).is_err());
        service.nodes.get_mut("star").unwrap().used_bytes = 0;
        service.nodes.get_mut("star-2").unwrap().draining = true;
        assert!(selected(service, 1).is_err());
        assert_eq!(service.native_objects.stage_revision(start.stage_id), Some(start.stage_id));
    }

    #[test]
    #[cfg(feature = "metadata-consensus")]
    fn live_membership_health_restores_from_local_snapshot_and_streamed_checkpoint() {
        use crate::cluster::{ChunkMembershipHealth, MembershipStatus};
        use std::collections::BTreeMap;
        let (group, health) = crate::cluster::chunk_groups::tests::dynamic_config();
        let identity = group.identity.as_ref().unwrap();
        let initial = ChunkGroupCatalog::with_membership_health(
            vec![group.clone()],
            BTreeMap::from([("group-a".into(), health.clone())]),
        )
        .unwrap();
        let initial_bytes = initial.to_bytes().unwrap();
        let dir = std::env::temp_dir().join(format!(
            "live-group-recovery-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&dir).unwrap();
        let server =
            MetaNodeServer::bind_with_snapshot("127.0.0.1:0", MetaNodeOptions::default(), &dir)
                .unwrap();
        server.seed_chunk_groups(initial).unwrap();
        let mut next: ChunkMembershipHealth = health.clone();
        for id in [1, 2] {
            next.record(
                identity,
                id,
                91,
                &MembershipStatus {
                    version: 1,
                    node_id: id,
                    term: 2,
                    applied_index: 11,
                    voters: vec![1, 2, 3],
                    outgoing_voters: vec![],
                    learners: vec![4],
                },
                100,
                id * 100,
                true,
                false,
            )
            .unwrap();
        }
        let (snapshot, encoded_catalog) = {
            let mut guard = server.meta.lock().unwrap();
            let catalog = guard.groups.clone();
            catalog
                .replace_membership_health("group-a", &health.to_bytes(), &next.to_bytes())
                .unwrap();
            for (id, used) in [("voter-a", 100), ("voter-b", 200)] {
                let node = guard.service.nodes.get_mut(id).unwrap();
                node.online = true;
                node.used_bytes = used;
                node.last_heartbeat_ms = 100;
            }
            catalog.project(&mut guard.service, &["voter-a".into(), "voter-b".into()]);
            assert!(guard.service.nodes["group-a"].online);
            assert_eq!(guard.service.nodes["group-a"].used_bytes, 200);
            guard.persist().unwrap();
            (guard.service.export_snapshot(), catalog.to_bytes().unwrap())
        };
        let id = matrixraft::LogId { index: 20, term: 2 };
        let mut stream =
            crate::cluster::meta_checkpoint::capture(snapshot, encoded_catalog.clone(), id.clone())
                .unwrap()
                .unwrap();
        let length = stream.length;
        let bootstrap = ChunkGroupCatalog::from_bytes(&initial_bytes).unwrap();
        let (restored, catalog) =
            crate::cluster::meta_checkpoint::restore_live(&mut stream, length, id, &bootstrap).unwrap();
        let mut service = MatrixMetaService::new();
        service.install_placement_roster(&restored).unwrap();
        service.install_snapshot(restored).unwrap();
        catalog.validate_roster(&service).unwrap();
        assert_eq!(catalog.to_bytes().unwrap(), encoded_catalog);
        bootstrap.install_membership_health(&catalog).unwrap();
        assert!(service.nodes["group-a"].online);
        drop(stream);
        drop(server);
        let restored =
            MetaNodeServer::bind_with_snapshot("127.0.0.1:0", MetaNodeOptions::default(), &dir)
                .unwrap();
        {
            let guard = restored.meta.lock().unwrap();
            assert_eq!(
                guard.groups.membership_health("group-a").unwrap().unwrap(),
                next
            );
            assert!(guard.service.nodes["group-a"].online);
        }
        apply(
            &restored.meta,
            MetaRequest::ExpireRootNodeHeartbeats {
                ttl_ms: 10,
                now_ms: 200,
            },
            65536,
        )
        .unwrap();
        assert!(!restored.meta.lock().unwrap().service.nodes["group-a"].online);
        drop(restored);
        let restored =
            MetaNodeServer::bind_with_snapshot("127.0.0.1:0", MetaNodeOptions::default(), &dir)
                .unwrap();
        assert!(!restored.meta.lock().unwrap().service.nodes["group-a"].online);
        assert_eq!(
            restored
                .meta
                .lock()
                .unwrap()
                .groups
                .membership_health("group-a")
                .unwrap()
                .unwrap(),
            next
        );
        drop(restored);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn group_catalog_and_projected_outcomes_survive_disk_recovery() {
        let dir = std::env::temp_dir().join(format!(
            "group-recovery-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&dir).unwrap();
        let catalog = ChunkGroupCatalog::new(vec![config()]).unwrap();
        let server =
            MetaNodeServer::bind_with_snapshot("127.0.0.1:0", MetaNodeOptions::default(), &dir)
                .unwrap();
        server.seed_chunk_groups(catalog.clone()).unwrap();
        for (id, used) in [("voter-a", 100), ("voter-b", 200)] {
            apply(
                &server.meta,
                MetaRequest::HeartbeatRootNode {
                    node_id: id.into(),
                    used_bytes: used,
                    capacity_bytes: 4096,
                    draining: false,
                    online: true,
                    now_ms: 1000,
                },
                65536,
            )
            .unwrap();
        }
        let expected = server
            .meta
            .lock()
            .unwrap()
            .service
            .export_snapshot()
            .to_bytes()
            .unwrap();
        drop(server);
        assert!(std::fs::read(dir.join("metadata.snapshot"))
            .unwrap()
            .starts_with(b"MOGB"));
        let outcomes = std::fs::read(dir.join("metadata.outcomes")).unwrap();
        assert!(outcomes.starts_with(b"MOMJ"));
        assert!(outcomes.windows(4).any(|w| w == b"MOMP"));
        let restored =
            MetaNodeServer::bind_with_snapshot("127.0.0.1:0", MetaNodeOptions::default(), &dir)
                .unwrap();
        restored
            .seed_chunk_groups(ChunkGroupCatalog::default())
            .unwrap();
        {
            let state = restored.meta.lock().unwrap();
            assert_eq!(
                state.groups.to_bytes().unwrap(),
                catalog.to_bytes().unwrap()
            );
            assert_eq!(
                state.service.export_snapshot().to_bytes().unwrap(),
                expected
            );
            assert!(state.service.nodes["group-a"].online);
            assert_eq!(state.service.nodes["group-a"].used_bytes, 200);
        }
        drop(restored);
        let mut bytes = std::fs::read(dir.join("metadata.snapshot")).unwrap();
        bytes[10] ^= 1;
        std::fs::write(dir.join("metadata.snapshot"), bytes).unwrap();
        assert!(MetaNodeServer::bind_with_snapshot(
            "127.0.0.1:0",
            MetaNodeOptions::default(),
            &dir
        )
        .is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn group_health_counts_one_capacity_and_requires_majority() {
        let server = MetaNodeServer::bind("127.0.0.1:0", MetaNodeOptions::default()).unwrap();
        let catalog = ChunkGroupCatalog::new(vec![config()]).unwrap();
        assert_eq!(server.seed_chunk_groups(catalog.clone()).unwrap(), 4);
        let mut state = server.meta.lock().unwrap();
        assert_eq!(
            state
                .service
                .nodes
                .values()
                .filter(|n| n.data_eligible)
                .count(),
            1
        );
        assert!(!state.service.nodes["group-a"].online);
        let heartbeat = |id: &str, used, now| MetaRequest::HeartbeatRootNode {
            node_id: id.into(),
            used_bytes: used,
            capacity_bytes: 4096,
            draining: false,
            online: true,
            now_ms: now,
        };
        apply_with_groups(
            &mut state.service,
            heartbeat("voter-a", 100, 1000),
            65536,
            &catalog,
        )
        .unwrap();
        assert!(!state.service.nodes["group-a"].online);
        apply_with_groups(
            &mut state.service,
            heartbeat("voter-b", 200, 1100),
            65536,
            &catalog,
        )
        .unwrap();
        let group = &state.service.nodes["group-a"];
        assert!(group.online);
        assert_eq!(group.used_bytes, 200);
        assert_eq!(group.capacity_bytes, 4096);
        assert_eq!(group.last_heartbeat_ms, 1000);
        let before = state.service.export_snapshot().to_bytes().unwrap();
        assert!(apply_with_groups(
            &mut state.service,
            heartbeat("group-a", 0, 1200),
            65536,
            &catalog
        )
        .is_err());
        assert_eq!(state.service.export_snapshot().to_bytes().unwrap(), before);
        apply_with_groups(
            &mut state.service,
            MetaRequest::ExpireRootNodeHeartbeats {
                ttl_ms: 1000,
                now_ms: 2050,
            },
            65536,
            &catalog,
        )
        .unwrap();
        assert!(!state.service.nodes["group-a"].online);
        let bytes =
            crate::cluster::chunk_groups::encode_bootstrap(&state.service, &catalog).unwrap();
        let (snapshot, restored) = crate::cluster::chunk_groups::decode_bootstrap(&bytes).unwrap();
        assert_eq!(
            snapshot,
            state.service.export_snapshot().to_bytes().unwrap()
        );
        assert_eq!(restored.to_bytes().unwrap(), catalog.to_bytes().unwrap());
        let mut corrupt = bytes;
        corrupt[10] ^= 1;
        assert!(crate::cluster::chunk_groups::decode_bootstrap(&corrupt).is_err());
        assert!(apply_with_groups(
            &mut state.service,
            MetaRequest::ReadChunkGroup {
                placement_id: "group-a".into()
            },
            1,
            &catalog
        )
        .is_err());
    }
}

#[cfg(all(test, feature = "metadata-consensus"))]
#[path = "meta_catalog_recovery_tests.rs"]
mod catalog_recovery_tests;

#[cfg(test)]
#[path = "meta_catalog_command_tests.rs"]
mod catalog_command_tests;

#[cfg(test)]
#[path = "manifest_retention_tests.rs"]
mod manifest_retention_tests;


#[cfg(test)]
mod snapshot_bound_tests {
    use super::{SnapshotBound, SNAPSHOT_MARGIN, SNAPSHOT_RECHECK_WRITES};

    /// Deterministic pseudo-random sequence (no external dependency).
    fn next(state: &mut u64) -> u64 {
        *state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        *state >> 33
    }

    /// Replay the same growth sequence against an exact measurement and against the tracker:
    /// both must refuse the same write, and the tracker must not need an exact measurement
    /// for most writes.
    fn first_refusal(limit: usize, seed: u64, tracked: bool) -> (Option<usize>, usize, u64) {
        let mut bound = SnapshotBound::new();
        bound.limit = limit;
        let mut size = 40_000usize; // the exact size at start
        let mut state = seed;
        for write in 0..1_000_000usize {
            let actual = (next(&mut state) % 3_000) as usize;
            let claimed = actual + (next(&mut state) % 600) as usize; // an upper bound
            if tracked && bound.admits_without_measuring(claimed) {
                size += actual;
                assert!(size <= limit, "an admitted write exceeded the limit at {write}");
                assert!(size <= bound.estimate.unwrap() + claimed, "bound below exact size");
                bound.admitted(claimed);
                continue;
            }
            size += actual;
            if size > limit {
                return (Some(write), size, bound.exact_checks);
            }
            bound.measured(size);
        }
        (None, size, bound.exact_checks)
    }

    #[test]
    fn tracked_snapshot_bound_refuses_the_same_write_as_exact_measurement() {
        for (limit, seed) in [(1 << 20, 1u64), (1 << 20, 7), (3 << 20, 99), (300_000, 5), (64 << 20, 11)] {
            let exact = first_refusal(limit, seed, false);
            let tracked = first_refusal(limit, seed, true);
            assert_eq!(exact.0, tracked.0, "limit {limit} seed {seed}");
            assert_eq!(exact.1, tracked.1, "limit {limit} seed {seed}");
            let writes = exact.0.expect("the sequence reaches the limit");
            // At the real limit, far fewer exact measurements than writes. (A tiny limit
            // keeps most writes inside the margin, where measuring is the point.)
            assert!(
                limit < (32 << 20) || tracked.2 < (writes as u64) / 25 + 8,
                "limit {limit}: {} measurements for {writes} writes",
                tracked.2
            );
        }
    }

    #[test]
    fn tracked_snapshot_bound_measures_when_unknown_near_the_limit_and_periodically() {
        let mut bound = SnapshotBound::new();
        assert!(!bound.admits_without_measuring(0), "no measurement yet");
        bound.measured(1_000);
        assert!(bound.admits_without_measuring(10));
        assert!(!bound.admits_without_measuring(bound.limit - SNAPSHOT_MARGIN), "close to the limit");
        for _ in 0..SNAPSHOT_RECHECK_WRITES {
            bound.admitted(1);
        }
        assert!(!bound.admits_without_measuring(1), "periodic exact measurement is due");
        bound.measured(1_000);
        assert!(bound.admits_without_measuring(1));
    }
}

#[cfg(all(test, feature = "metadata-consensus"))]
#[path = "native_object_path_tests.rs"]
pub(crate) mod native_object_path_tests;

#[cfg(all(test, target_os = "linux", feature = "metadata-consensus"))]
#[path = "native_retirement_integration_tests.rs"]
mod native_retirement_integration_tests;

#[cfg(all(test, target_os = "linux", feature = "metadata-consensus"))]
#[path = "native_publication_benchmarks.rs"]
mod native_publication_benchmarks;
