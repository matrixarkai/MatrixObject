// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Serve this store's control plane over a socket, in its own process.
//!
//! # RUNNING IT
//!
//! ```text
//! cargo run --bin metaserver
//! ```
//!
//! One of these, plus some number of `replica_server` processes, is a cluster with a control
//! plane of its own: the roster of nodes and the placement of objects onto them live in this
//! process and nowhere else, and killing it stops new placement without stopping reads of
//! objects the store already knows. Why that asymmetry is the right one, and what it costs,
//! is in `crate::cluster::directory`.
//!
//! Configuration is environment variables, like `object_server` and `replica_server`, because
//! this is a process started from a unit file or a container spec:
//!
//! | variable | default | meaning |
//! |---|---|---|
//! | `MATRIXOBJECT_METASERVER_ERASURE_AUTO_RAISE` | `1` | the leader declares and raises the erasure-stripe feature bit (and no other) once every journal reader has declared it; `0` leaves the bit to an operator |
//! | `MATRIXOBJECT_METASERVER_RAFT_PEERS` | required with Raft | comma-separated `id@raft_address` or `id@raft_address@api_address`, the same list on every voter. Name the API address of EVERY voter and each voter declares that it reads erasure-coded extents even while it is a follower, so a group with a stable leader raises the bit by itself; without them a voter declares only while it leads. The leader raises the bit once every journal reader has declared it |
//! | `MATRIXOBJECT_METASERVER_RAFT_CHECKPOINT_BYTES` | `67108864` | WAL checkpoint interval; 1024..134217728 bytes; any other value, `0` included, is refused. A WAL without checkpoints is never truncated and a voter refuses appends at 512 MiB |
//! | `MATRIXOBJECT_NATIVE_TRACE_CHECKPOINTS` | unset | when set, emit checkpoint capture, preparation, and installation intervals to stderr for latency diagnosis |
//! | `MATRIXOBJECT_METASERVER_MAX_OBJECTS` | `100000` | most objects the catalog may name before creating another is refused with `catalog full` (HTTP 507 at the gateway); 1..=100000, the ceiling the format allows. A tombstone counts: deleting an object keeps its slot. Enforced where the leader decides a publication, never at apply or restore |
//! | `MATRIXOBJECT_METASERVER_FORGET_PREFIXES` | *(unset)* | comma-separated `bucket/key-prefix` list of keys that are NEVER REUSED (nobody creates a key twice; no create arrives after its delete): a delete under one may drop its tombstone, so the catalog does not fill with tombstones. Only effective once the cluster has raised the forget-prefix feature bit (never raised by default). ORDINARY OBJECTS MUST NOT be listed: dropping the tombstone repeats generation 1 for a recreated key |
//! | `MATRIXOBJECT_METASERVER_ADDR` | `127.0.0.1:17200` | address to bind; port `0` lets the kernel choose |
//! | `MATRIXOBJECT_METASERVER_HEARTBEAT_TTL_MS` | `15000` | automatic expiry TTL, 1000..3600000 ms; anything else, `0` included, is refused before serving. The default is five chunk report intervals |
//! | `MATRIXOBJECT_METASERVER_SUPPRESS_UNCHANGED_REPORTS` | `1` | `1` answers a chunk health report that changes nothing replicated (same capacity, usage within 1%, replicated stamp younger than a third of the heartbeat TTL) without a log entry; every change and a keepalive every TTL/3 are still replicated; `0` replicates every report. Needs the heartbeat TTL on |
//! | `MATRIXOBJECT_METASERVER_LEADER_LIVENESS` | `1` | `1` lets the leader decide who is silent from what it has heard, kept in its memory: a node that reports on time costs no log entry however old its replicated stamp is, and a new leader gives every node one TTL of grace. The replicated `last_heartbeat_ms` then means "last replicated". Implies report suppression; `0` decides from the replicated stamp |
//! | `MATRIXOBJECT_METASERVER_THREADS` | logical CPUs, clamped to `4..=16` | connections served at once |
//! | `MATRIXOBJECT_METASERVER_CONNECTIONS_PER_WORKER` | `1024` | persistent API connections shared by each I/O loop |
//! | `MATRIXOBJECT_METASERVER_MAX_PAYLOAD_BYTES` | `8388608` | largest payload one frame may declare |
//! | `MATRIXOBJECT_METASERVER_STATE_DIR` | *(unset)* | existing directory for locked, atomic metadata snapshots |
//! | `MATRIXOBJECT_METASERVER_DATA_ROSTER` | *(unset)* | comma-separated `node-id@socket-address@failure-domain`; starts offline until heartbeat |
//! | `MATRIXOBJECT_METASERVER_GATEWAY_ROSTER` | *(unset)* | comma-separated `node-id@socket-address@failure-domain` object gateways; each starts offline until its `object_server` heartbeats it, and is listed by `list_gateways` only while online and not draining |
//! | `MATRIXOBJECT_METASERVER_SEED_DATA_NODES` | `0` | data nodes to put in the roster before serving |
//! | `MATRIXOBJECT_METASERVER_SEED_CAPACITY_BYTES` | `1073741824` | capacity each seeded node reports |
//!
//! `MATRIXOBJECT_METASERVER_CHUNK_GROUPS_FILE` selects a canonical binary MOGC
//! catalog instead of the individual-node roster. It cannot be combined with
//! legacy seed count/capacity or DATA_ROSTER. Each group contributes one logical
//! placement target; voter entries report health without adding placement capacity.
//! The catalog is persisted with metadata and restored on restart.
//!
//! The explicit roster supplies operator-selected chunk endpoints and starts them offline.
//! A controller must heartbeat verified chunk processes before placement can select them.
//! The legacy node-count bootstrap is for loopback development and cannot be combined with
//! an explicit roster. Persisted membership takes precedence over all bootstrap settings.
//!
//! # THE FIRST LINE OF OUTPUT IS A CONTRACT
//!
//! The bound address is printed on stdout, flushed, before the accept loop starts:
//!
//! ```text
//! metaserver listening on 127.0.0.1:41923 pid=81124 protocol_stamp=1 \
//!   threads=16 max_payload_bytes=8388608 auth=none storage=memory
//! ```
//!
//! Printed before serving and flushed, because a supervisor -- or a test standing this up on
//! port `0` alongside several replicas -- has no other way to learn which port the kernel
//! chose. A line printed after the first request would arrive too late to connect with.
//!
//! The format is the one `replica_server` prints, field for field, on purpose: a test or a
//! supervisor that can read one startup line can read both, and the alternative is two
//! parsers for two lines that say the same six things.
//!
//! # RESTART RECOVERY
//!
//! `MATRIXOBJECT_METASERVER_STATE_DIR` enables atomic, synced metadata snapshots in
//! an existing directory. A restored roster takes precedence over bootstrap settings.
//! Without this setting, restart loses the in-memory control plane. Durable snapshots
//! recover one server; they do not provide a replicated or highly available control plane.
//!
//! # IT IS UNAUTHENTICATED
//!
//! No signing, no token, no TLS. Anything that can open a socket to this port can register a
//! node, move a placement, or read the whole roster. The default bind is loopback for that
//! reason, and a non-loopback bind is reported as the choice it is.

#[cfg(not(feature = "meta-server"))]
fn main() {
    eprintln!(
        "this binary needs the `meta-server` feature, which is on by default -- so this \
         build turned it off: cargo run --features meta-server --bin metaserver"
    );
    std::process::exit(2);
}

#[cfg(all(feature = "meta-server", feature = "metadata-consensus"))]
/// How much new WAL history triggers a checkpoint when `MATRIXOBJECT_METASERVER_RAFT_CHECKPOINT_BYTES`
/// is not set. Without checkpoints the metadata Raft WAL is never truncated and a voter refuses
/// appends at 512 MiB; 64 MiB keeps well under that. Checkpoints cannot be turned off.
const DEFAULT_RAFT_CHECKPOINT_BYTES: usize = 64 * 1024 * 1024;
/// The checkpoint interval the server accepts, in bytes of new WAL history.
#[cfg(all(feature = "meta-server", feature = "metadata-consensus"))]
const RAFT_CHECKPOINT_BYTES_RANGE: std::ops::RangeInclusive<usize> = 1024..=134_217_728;

#[cfg(feature = "meta-server")]
fn worker_threads_for_parallelism(parallelism: usize) -> usize {
    parallelism.clamp(4, 16)
}

/// Declare, for this voter, that its build reads erasure-coded extents, until the group records it.
/// Retried every two seconds so that a group still electing its first leader is not an error.
#[cfg(all(feature = "meta-server", feature = "metadata-consensus"))]
fn declare_erasure_stripes(endpoints: Vec<String>, node_id: u64) {
    use matrixobjectstore_rs::cluster::{ApiTlsConfig, MetaClientOptions, RemoteMetaClient};
    use matrixobjectstore_rs::cluster_features::FEATURE_ERASURE_STRIPES;
    loop {
        std::thread::sleep(std::time::Duration::from_secs(2));
        let options = MetaClientOptions { tls: ApiTlsConfig::from_env("MATRIXOBJECT_API").ok().flatten(), ..Default::default() };
        let Ok(mut client) = RemoteMetaClient::connect_catalog(&endpoints, &options) else { continue };
        let Ok(features) = client.read_cluster_features() else { continue };
        let own = features.declared.get(&node_id).copied().unwrap_or(0);
        if own & FEATURE_ERASURE_STRIPES != 0 {
            return;
        }
        let _ = client.declare_voter_features(node_id, own | FEATURE_ERASURE_STRIPES);
    }
}

/// The API endpoints a Raft peer list names: `id@raft_address@api_address`, for every voter or for
/// none. `None` when it names none.
#[cfg(all(feature = "meta-server", feature = "metadata-consensus"))]
fn peer_api_endpoints(peers: &str) -> Result<Option<Vec<String>>, String> {
    let mut named = Vec::new();
    let mut plain = 0usize;
    for item in peers.split(',') {
        match item.splitn(3, '@').nth(2) {
            Some(api) => {
                api.parse::<std::net::SocketAddr>().map_err(|_| "invalid voter API address")?;
                named.push(api.to_string());
            }
            None => plain += 1,
        }
    }
    match (named.is_empty(), plain) {
        (true, _) => Ok(None),
        (false, 0) => Ok(Some(named)),
        _ => Err("either every peer or none names an API address".into()),
    }
}

#[cfg(feature = "meta-server")]
fn default_worker_threads() -> usize {
    worker_threads_for_parallelism(
        std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(4),
    )
}

#[cfg(feature = "meta-server")]
fn main() {
    use std::io::{Read, Write};

    use matrixobjectstore_rs::cluster::{
        ChunkGroupCatalog, DataNodeSeed, MetaNodeOptions, MetaNodeServer, MAX_PAYLOAD_BYTES,
        PROTOCOL_STAMP,
    };

    fn env_string(name: &str, default: &str) -> String {
        std::env::var(name)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| default.to_string())
    }

    /// Read a numeric setting, REFUSING a value that does not parse.
    ///
    /// A metaserver that silently ignored the payload bound it was given would be running
    /// under a limit nobody chose, with nothing in the log to say which one.
    fn env_usize(name: &str, default: usize) -> usize {
        match std::env::var(name) {
            Ok(raw) if !raw.trim().is_empty() => match raw.trim().parse::<usize>() {
                Ok(parsed) => parsed,
                Err(err) => {
                    eprintln!("{name}={raw:?} is not a number: {err}");
                    std::process::exit(2);
                }
            },
            _ => default,
        }
    }

    let addr = env_string("MATRIXOBJECT_METASERVER_ADDR", "127.0.0.1:17200");
    // Validated here for every build so a bad value stops the process at startup; only the
    // consensus build hands it to a peer.
    #[cfg_attr(not(feature = "metadata-consensus"), allow(unused_variables))]
    let wal_zero_fill = matrixobjectstore_rs::cluster::wal_zero_fill_from_env().unwrap_or_else(|error| {
        eprintln!("{error}");
        std::process::exit(2);
    });
    let worker_threads = env_usize(
        "MATRIXOBJECT_METASERVER_THREADS",
        default_worker_threads(),
    )
    .max(1);
    let max_payload_bytes = env_usize(
        "MATRIXOBJECT_METASERVER_MAX_PAYLOAD_BYTES",
        MAX_PAYLOAD_BYTES,
    );
    let connections_per_worker = env_usize(
        "MATRIXOBJECT_METASERVER_CONNECTIONS_PER_WORKER",
        MetaNodeOptions::default().connections_per_worker,
    )
    .max(1);

    let native_tenant_admission = std::env::var_os("MATRIXOBJECT_NATIVE_TENANT_ADMISSION_FILE")
        .map(|path| -> std::io::Result<_> {
            let limit = std::env::var("MATRIXOBJECT_NATIVE_TENANT_MAX_IN_FLIGHT")
                .unwrap_or_else(|_| "1".into())
                .parse::<std::num::NonZeroUsize>()
                .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput,
                    "native tenant limit must be a positive integer"))?;
            let admission = matrixobjectstore_rs::cluster::NativeTenantAdmission::from_file(
                std::path::Path::new(&path), limit,
            )?;
            match std::env::var("MATRIXOBJECT_NATIVE_TENANT_MAX_STAGES") {
                Ok(value) => {
                    let stages = value.parse::<std::num::NonZeroUsize>().map_err(|_| {
                        std::io::Error::new(std::io::ErrorKind::InvalidInput,
                            "native tenant stage limit must be a positive integer")
                    })?;
                    admission.with_stage_limit(stages)
                }
                Err(std::env::VarError::NotPresent) => Ok(admission),
                Err(error) => Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, error)),
            }
        })
        .transpose()
        .unwrap_or_else(|error| {
            eprintln!("invalid native tenant admission configuration: {error}");
            std::process::exit(2);
        });
    let options = MetaNodeOptions {
        tls: matrixobjectstore_rs::cluster::ApiTlsConfig::from_env("MATRIXOBJECT_API").unwrap_or_else(|error| {
            eprintln!("invalid API TLS configuration: {error}");
            std::process::exit(2);
        }),
        max_payload_bytes,
        worker_threads,
        connections_per_worker,
        ..Default::default()
    };
    let state_dir = std::env::var_os("MATRIXOBJECT_METASERVER_STATE_DIR");
    #[allow(unused_mut)]
    let mut storage = if state_dir.is_some() {
        "snapshot"
    } else {
        "memory"
    };
    let raft_peers = std::env::var_os("MATRIXOBJECT_METASERVER_RAFT_PEERS");
    if raft_peers.is_none()
        && [
            "MATRIXOBJECT_METASERVER_RAFT_BOOTSTRAP_VOTERS",
            "MATRIXOBJECT_METASERVER_RAFT_NODE_ID",
            "MATRIXOBJECT_METASERVER_RAFT_STATE_DIR",
            "MATRIXOBJECT_METASERVER_RAFT_GROUP_ID",
            "MATRIXOBJECT_METASERVER_RAFT_TIMEOUT_MS",
            "MATRIXOBJECT_METASERVER_RAFT_CHECKPOINT_BYTES",
            "MATRIXOBJECT_METASERVER_RAFT_TLS_CA_CERT",
            "MATRIXOBJECT_METASERVER_RAFT_TLS_CERT",
            "MATRIXOBJECT_METASERVER_RAFT_TLS_KEY",
        ]
        .iter()
        .any(|name| std::env::var_os(name).is_some())
    {
        eprintln!("partial Raft configuration: MATRIXOBJECT_METASERVER_RAFT_PEERS is required");
        std::process::exit(2);
    }
    if raft_peers.is_some() && state_dir.is_some() {
        eprintln!("local metadata state and Raft state cannot be configured together");
        std::process::exit(2);
    }
    let configured_groups =
        std::env::var_os("MATRIXOBJECT_METASERVER_CHUNK_GROUPS_FILE").map(|path| {
            if [
                "MATRIXOBJECT_METASERVER_DATA_ROSTER",
                "MATRIXOBJECT_METASERVER_SEED_DATA_NODES",
                "MATRIXOBJECT_METASERVER_SEED_CAPACITY_BYTES",
            ]
            .iter()
            .any(|name| std::env::var_os(name).is_some())
            {
                eprintln!(
                    "chunk group catalog cannot be combined with other bootstrap roster settings"
                );
                std::process::exit(2);
            }
            let read = || -> Result<ChunkGroupCatalog, Box<dyn std::error::Error>> {
                let mut bytes = Vec::new();
                std::fs::File::open(path)?
                    .take(2 * 1024 * 1024 + 5)
                    .read_to_end(&mut bytes)?;
                Ok(ChunkGroupCatalog::from_bytes(&bytes)?)
            };
            read().unwrap_or_else(|error| {
                eprintln!("invalid chunk group catalog: {error}");
                std::process::exit(2);
            })
        });
    let configured_roster = match std::env::var("MATRIXOBJECT_METASERVER_DATA_ROSTER") {
        Ok(raw) => {
            if std::env::var_os("MATRIXOBJECT_METASERVER_SEED_DATA_NODES").is_some() {
                eprintln!("data roster and legacy seed count cannot be configured together");
                std::process::exit(2);
            }
            match DataNodeSeed::parse_roster(&raw) {
                Ok(nodes) => Some(nodes),
                Err(error) => {
                    eprintln!("invalid data roster: {error}");
                    std::process::exit(2);
                }
            }
        }
        Err(std::env::VarError::NotPresent) => None,
        Err(error) => {
            eprintln!("invalid data roster: {error}");
            std::process::exit(2);
        }
    };

    let bound_server = match state_dir {
        Some(path) => {
            MetaNodeServer::bind_with_snapshot(&addr, options, std::path::Path::new(&path))
        }
        None => MetaNodeServer::bind(&addr, options),
    };
    #[allow(unused_mut)]
    let mut server = match bound_server {
        Ok(server) => server,
        Err(err) => {
            eprintln!("binding {addr} failed: {err}");
            std::process::exit(1);
        }
    };

    // ON BY DEFAULT. A data node that stops reporting must leave placement; with expiry off a
    // stopped node stays "online" until something else notices. The default is five of the
    // chunkserver's default 3 s report intervals, so two lost reports never expire a live node.
    // There is no off switch: out of range, `0` included, is refused before serving.
    let heartbeat_ttl_ms = env_usize("MATRIXOBJECT_METASERVER_HEARTBEAT_TTL_MS", 15_000) as u64;
    if let Err(error) = server.enable_heartbeat_expiry(heartbeat_ttl_ms) {
        eprintln!(
            "invalid MATRIXOBJECT_METASERVER_HEARTBEAT_TTL_MS {heartbeat_ttl_ms}: {error}"
        );
        std::process::exit(2);
    }

    // The limit on creating a new object. Out of range is refused, not clamped: a limit that is not the
    // one the operator wrote is worse than no start.
    let max_objects = env_usize(
        "MATRIXOBJECT_METASERVER_MAX_OBJECTS",
        matrixobjectstore_rs::object_manifest::MAX_OBJECTS,
    );
    if max_objects == 0 || max_objects > matrixobjectstore_rs::object_manifest::MAX_OBJECTS {
        eprintln!(
            "invalid MATRIXOBJECT_METASERVER_MAX_OBJECTS {max_objects}: must be 1..={}",
            matrixobjectstore_rs::object_manifest::MAX_OBJECTS
        );
        std::process::exit(2);
    }
    matrixobjectstore_rs::object_manifest::set_admission_cap(max_objects);

    // Keys declared never reused. Empty entries are refused: an empty prefix would match every key.
    if let Ok(list) = std::env::var("MATRIXOBJECT_METASERVER_FORGET_PREFIXES") {
        let prefixes: Vec<String> = list.split(',').map(|prefix| prefix.trim().to_string()).collect();
        if prefixes.iter().any(|prefix| !prefix.contains('/') || prefix.starts_with('/')) {
            eprintln!(
                "invalid MATRIXOBJECT_METASERVER_FORGET_PREFIXES {list:?}: every entry must be bucket/key-prefix"
            );
            std::process::exit(2);
        }
        matrixobjectstore_rs::object_manifest::set_forget_prefixes(prefixes);
    }

    let seed_nodes = env_usize("MATRIXOBJECT_METASERVER_SEED_DATA_NODES", 0);
    let seed_capacity = env_usize(
        "MATRIXOBJECT_METASERVER_SEED_CAPACITY_BYTES",
        1024 * 1024 * 1024,
    ) as u64;
    // SEEDED BEFORE THE STARTUP LINE IS PRINTED, so that a supervisor reading that line and
    // connecting immediately cannot see a roster that is still filling. The count is printed
    // on the line, so a test does not have to ask whether the seed happened.
    #[allow(unused_mut)]
    let mut seeded = match (configured_groups, configured_roster) {
        (Some(groups), _) => server.seed_chunk_groups(groups),
        (None, Some(nodes)) => server.seed_data_roster(&nodes, seed_capacity),
        (None, None) => server.seed_data_nodes(seed_nodes, seed_capacity),
    }
    .unwrap_or_else(|err| {
        eprintln!("seeding data roster failed: {err}");
        std::process::exit(1);
    });

    if let Ok(raw) = std::env::var("MATRIXOBJECT_METASERVER_GATEWAY_ROSTER") {
        let gateways = DataNodeSeed::parse_roster(&raw)
            .and_then(|nodes| server.seed_gateway_roster(&nodes))
            .unwrap_or_else(|err| {
                eprintln!("seeding the gateway roster failed: {err}");
                std::process::exit(2);
            });
        seeded += gateways;
    }

    if let Some(raw) = raft_peers {
        #[cfg(not(feature = "metadata-consensus"))]
        {
            let _ = raw;
            eprintln!("Raft configuration requires the metadata-consensus feature");
            std::process::exit(2);
        }
        #[cfg(feature = "metadata-consensus")]
        {
            let api_endpoints = peer_api_endpoints(&raw.to_string_lossy()).unwrap_or_else(|error| {
                eprintln!("invalid Raft configuration: {error}");
                std::process::exit(2);
            });
            let configured = (|| -> Result<_, String> {
                let raw = raw.into_string().map_err(|_| "peer list is not UTF-8")?;
                let mut peers = std::collections::BTreeMap::new();
                for item in raw.split(',') {
                    let (id, address) = item.split_once('@').ok_or("expected id@address peers")?;
                    // an optional `@api_address` names the voter's metadata API (see `peer_api_endpoints`)
                    let address = address.split('@').next().unwrap_or(address);
                    let id = id.parse::<u64>().map_err(|_| "invalid voter id")?;
                    let address = address
                        .parse::<std::net::SocketAddr>()
                        .map_err(|_| "invalid voter address")?;
                    if peers.insert(id, address).is_some() {
                        return Err("duplicate voter id".into());
                    }
                }
                let node_id = std::env::var("MATRIXOBJECT_METASERVER_RAFT_NODE_ID")
                    .map_err(|_| "missing Raft node id")?
                    .parse::<u64>()
                    .map_err(|_| "invalid Raft node id")?;
                let directory = std::env::var_os("MATRIXOBJECT_METASERVER_RAFT_STATE_DIR")
                    .ok_or("missing Raft state directory")?
                    .into();
                Ok(matrixobjectstore_rs::cluster::MetaRaftOptions {
                    bootstrap_voters: match std::env::var(
                        "MATRIXOBJECT_METASERVER_RAFT_BOOTSTRAP_VOTERS",
                    ) {
                        Ok(raw) => Some(
                            raw.split(',')
                                .map(|id| id.parse::<u64>().map_err(|_| "invalid bootstrap voter"))
                                .collect::<Result<Vec<_>, _>>()?,
                        ),
                        Err(std::env::VarError::NotPresent) => None,
                        Err(_) => return Err("bootstrap voters are not UTF-8".into()),
                    },
                    peer_tls: matrixobjectstore_rs::cluster::PeerTlsOptions::from_env(
                        "MATRIXOBJECT_METASERVER_RAFT",
                    )
                    .map_err(|e| e.to_string())?,
                    checkpoint_after_bytes: {
                        let bytes = env_usize(
                            "MATRIXOBJECT_METASERVER_RAFT_CHECKPOINT_BYTES",
                            DEFAULT_RAFT_CHECKPOINT_BYTES,
                        );
                        if !RAFT_CHECKPOINT_BYTES_RANGE.contains(&bytes) {
                            return Err(format!(
                                "MATRIXOBJECT_METASERVER_RAFT_CHECKPOINT_BYTES {bytes} must be from {} to {}",
                                RAFT_CHECKPOINT_BYTES_RANGE.start(),
                                RAFT_CHECKPOINT_BYTES_RANGE.end()
                            ));
                        }
                        bytes as u64
                    },
                    wal_zero_fill_bytes: wal_zero_fill,
                    node_id,
                    group_id: env_usize("MATRIXOBJECT_METASERVER_RAFT_GROUP_ID", 1) as u64,
                    peers,
                    directory,
                    request_timeout: std::time::Duration::from_millis(env_usize(
                        "MATRIXOBJECT_METASERVER_RAFT_TIMEOUT_MS",
                        5000,
                    ) as u64),
                })
            })();
            // Both are on in the library; `=0` is the only thing this binary says about them.
            if env_usize("MATRIXOBJECT_METASERVER_LEADER_LIVENESS", 1) == 0 {
                server.leader_liveness(false);
            }
            if env_usize("MATRIXOBJECT_METASERVER_ERASURE_AUTO_RAISE", 1) == 0 {
                server.erasure_auto_raise(false);
            }
            if env_usize("MATRIXOBJECT_METASERVER_SUPPRESS_UNCHANGED_REPORTS", 1) == 0 {
                server.suppress_unchanged_reports(false);
            }
            let options = match configured {
                Ok(options) => options,
                Err(error) => {
                    eprintln!("invalid Raft configuration: {error}");
                    std::process::exit(2);
                }
            };
            seeded = match server.enable_raft(options) {
                Ok(count) => count,
                Err(error) => {
                    eprintln!("opening metadata consensus failed: {error}");
                    std::process::exit(1);
                }
            };
            storage = "raft";
            // A follower cannot propose, so it states what its build reads through the metadata
            // API, which reaches the leader. The API addresses come from the peer list; the leader
            // declares for itself either way.
            if env_usize("MATRIXOBJECT_METASERVER_ERASURE_AUTO_RAISE", 1) != 0 {
                if let Some(mut endpoints) = api_endpoints {
                    // a client catalog holds at most seven endpoints; the leader is among any seven
                    endpoints.truncate(7);
                    let node_id = env_usize("MATRIXOBJECT_METASERVER_RAFT_NODE_ID", 0) as u64;
                    std::thread::spawn(move || declare_erasure_stripes(endpoints, node_id));
                }
            }
        }
    }

    if let Some(admission) = native_tenant_admission {
        if let Err(error) = server.enable_native_tenant_admission(admission) {
            eprintln!("invalid native tenant admission configuration: {error}");
            std::process::exit(2);
        }
    }

    let bound = match server.local_addr() {
        Ok(bound) => bound,
        Err(err) => {
            eprintln!("the bound address could not be read back: {err}");
            std::process::exit(1);
        }
    };

    println!(
        "metaserver listening on {bound} pid={} protocol_stamp={PROTOCOL_STAMP} \
         threads={worker_threads} connections_per_worker={connections_per_worker} \
         max_payload_bytes={max_payload_bytes} auth=none \
         storage={storage} roster_nodes={seeded} heartbeat_ttl_ms={heartbeat_ttl_ms}",
        std::process::id()
    );
    if !bound.ip().is_loopback() {
        println!(
            "WARNING: {bound} is not loopback and this metaserver is unauthenticated, so \
             anything that can reach this port can register a node, move a placement, or \
             read the whole roster"
        );
    }
    // FLUSHED BEFORE SERVING. stdout to a pipe is block-buffered, so without this the line
    // above sits in a buffer until the buffer fills -- and a supervisor reading the port off
    // that line waits for a process that is already listening.
    if let Err(err) = std::io::stdout().flush() {
        eprintln!("the startup line could not be flushed: {err}");
        std::process::exit(1);
    }

    if let Err(err) = server.serve() {
        eprintln!("the accept loop stopped: {err}");
        std::process::exit(1);
    }
}

#[cfg(all(test, feature = "meta-server"))]
mod tests {
    use super::worker_threads_for_parallelism;
    #[cfg(feature = "metadata-consensus")]
    use super::{DEFAULT_RAFT_CHECKPOINT_BYTES, RAFT_CHECKPOINT_BYTES_RANGE};

    #[cfg(feature = "metadata-consensus")]
    #[test]
    fn the_raft_checkpoint_default_keeps_the_wal_bounded_and_is_a_value_the_server_accepts() {
        // A WAL that is never truncated refuses appends at 512 MiB, and a plain append writes a
        // whole-manifest record, so a default of 0 stopped a voter after about 8,000 appends to
        // objects of ~1,000 extents. The default must be nonzero, inside the accepted range
        // (1024..=134217728), and well under the refusal size.
        assert_ne!(DEFAULT_RAFT_CHECKPOINT_BYTES, 0, "0 is refused");
        assert!(RAFT_CHECKPOINT_BYTES_RANGE.contains(&DEFAULT_RAFT_CHECKPOINT_BYTES));
        // an interval of 0 turned checkpoints off; it is refused, as is anything outside the range
        for refused in [0, 1, 1023, 134_217_729] {
            assert!(!RAFT_CHECKPOINT_BYTES_RANGE.contains(&refused), "{refused}");
        }
        assert!(DEFAULT_RAFT_CHECKPOINT_BYTES * 4 <= 512 * 1024 * 1024);
        assert_eq!(DEFAULT_RAFT_CHECKPOINT_BYTES, 64 * 1024 * 1024);
    }

    #[cfg(feature = "metadata-consensus")]
    #[test]
    fn a_peer_list_names_every_voters_api_address_or_none() {
        use super::peer_api_endpoints;
        assert_eq!(peer_api_endpoints("1@127.0.0.1:1,2@127.0.0.1:2").unwrap(), None);
        assert_eq!(
            peer_api_endpoints("1@127.0.0.1:1@127.0.0.1:11,2@127.0.0.1:2@127.0.0.1:12").unwrap(),
            Some(vec!["127.0.0.1:11".to_string(), "127.0.0.1:12".to_string()])
        );
        assert!(peer_api_endpoints("1@127.0.0.1:1@127.0.0.1:11,2@127.0.0.1:2").is_err());
        assert!(peer_api_endpoints("1@127.0.0.1:1@not-an-address").is_err());
    }

    #[test]
    fn metadata_worker_default_is_bounded_by_host_parallelism() {
        assert_eq!(worker_threads_for_parallelism(0), 4);
        assert_eq!(worker_threads_for_parallelism(1), 4);
        assert_eq!(worker_threads_for_parallelism(4), 4);
        assert_eq!(worker_threads_for_parallelism(8), 8);
        assert_eq!(worker_threads_for_parallelism(16), 16);
        assert_eq!(worker_threads_for_parallelism(128), 16);
    }
}
