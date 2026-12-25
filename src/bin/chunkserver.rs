// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Serve one replica of this store over a socket, in its own process.
//!
//! # RUNNING IT
//!
//! ```text
//! cargo run --bin replica_server
//! ```
//!
//! Three of these, on three ports, are three replicas in three address spaces. That is the
//! whole purpose of the binary: killing one of them leaves the other two holding the data,
//! which the in-process arrangement cannot do no matter how many replicas it is configured
//! with.
//!
//! Configuration is environment variables, like `object_server`, because this is a process
//! started from a unit file or a container spec:
//!
//! | variable | default | meaning |
//! |---|---|---|
//! | `MATRIXOBJECT_CHUNK_RAFT_CHECKPOINT_BYTES` | `67108864` | new WAL history that triggers a Raft checkpoint; 1024..134217728 bytes, `0` is refused (checkpoints cannot be turned off) |
//! | `MATRIXOBJECT_REPLICA_ADDR` | `127.0.0.1:17300` | address to bind; port `0` lets the kernel choose |
//! | `MATRIXOBJECT_CHUNK_NODE_ID` | *(unset)* | configured metadata roster ID; enables reports with the catalog |
//! | `MATRIXOBJECT_CHUNK_METADATA_ENDPOINTS` | *(unset)* | comma-separated metaserver API IP sockets, 1..7 |
//! | `MATRIXOBJECT_NATIVE_RETIREMENT_REQUEST` | *(unset)* | apply one local retirement from a request file, then exit |
//! | `MATRIXOBJECT_CHUNK_ADVERTISE_ADDR` | bound address | socket address matching the metadata roster |
//! | `MATRIXOBJECT_CHUNK_HEARTBEAT_MS` | `3000` | report interval, 100..60000 ms |
//! | `MATRIXOBJECT_REPLICA_MAINTENANCE` | `false` | standalone repair mode; refuse ordinary writes and report offline |
//! | `MATRIXOBJECT_REPLICA_THREADS` | `4` | request executors |
//! | `MATRIXOBJECT_REPLICA_RECYCLE_OWNERSHIP_ANCHOR` | `true` on Linux ext filesystems | Reuse the spare native ownership anchor with atomic exchange when available. Set `false` to disable reuse. |
//! | `MATRIXOBJECT_REPLICA_OVERLAP_READY_REGISTRY` | `false` | synchronize the unpublished ready registry alongside fresh chunk storage |
//! | `MATRIXOBJECT_REPLICA_OVERLAP_FRESH_DIRECTORY` | `false` | synchronize the fresh chunk directory alongside file data when ready-registry overlap is enabled |
//! | `MATRIXOBJECT_REPLICA_IO_THREADS` | request executors | I/O loops; positive and at most request executors; 128 connection slots and one payload byte budget per loop |
//! | `MATRIXOBJECT_REPLICA_LOCAL_RECOVERY` | `peers` with a journal and `MATRIXOBJECT_CHUNK_METADATA_ENDPOINTS`, else `xor` | `peers` uses a durable journal and configured replica repair instead of a local XOR sidecar; `xor` keeps one |
//! | `MATRIXOBJECT_REPLICA_MAX_PAYLOAD_BYTES` | `8388608` | largest payload one frame may declare |
//! | `MATRIXOBJECT_REPLICA_CAPACITY_BYTES` | `268435456` | total page payload bytes; positive |
//! | `MATRIXOBJECT_REPLICA_MAX_PAGES` | `65536` | page identities, including empty pages; positive |
//! | `MATRIXOBJECT_REPLICA_RESIDENT_PAYLOAD_BYTES` | `0` | page-vector allocation budget; zero keeps full residency; requires segmented storage and peer recovery |
//! | `MATRIXOBJECT_REPLICA_RESIDENT_PAGE_ENTRIES` | `4096` | resident page identities, including empty pages; positive when the budget is enabled |
//!
//! # THE FIRST LINE OF OUTPUT IS A CONTRACT
//!
//! The bound address is printed on stdout, flushed, before the accept loop starts:
//!
//! ```text
//! chunkserver listening on 127.0.0.1:41923 pid=81124 protocol_stamp=1 \
//!   threads=4 max_payload_bytes=8388608 auth=none storage=memory
//! ```
//!
//! Printed before serving and flushed, because a supervisor -- or a test standing three of
//! these up on port `0` -- has no other way to learn which port the kernel chose. A line
//! printed after the first request would be a line that arrives too late to connect with.
//!
//! # RESTART RECOVERY
//!
//! On Unix, a standalone journal compacts itself after 64 MiB of new outcome bytes;
//! `MATRIXOBJECT_REPLICA_CHECKPOINT_BYTES` sets another interval of 1024..536870912 bytes.
//! A standalone journal uses the immutable segmented outcome journal with background
//! metadata-only checkpoints. `MATRIXOBJECT_REPLICA_SEGMENTED_OUTCOMES=false` selects the
//! single-file journal instead (Raft state and zero-filled frames always do). A journal
//! cannot be converted between the two layouts: use a fresh journal path. Optional bounded
//! payload residency uses the durable catalog for cold
//! pages. See `docs/replica-segmented-journal.md` for configuration and validation.
//!
//! Set `MATRIXOBJECT_REPLICA_JOURNAL` to a file in an existing directory to retain
//! writes and discards across restarts. Each successful mutation is synced before
//! acknowledgment. Without this setting the replica remains in memory only.
//! The journal is exclusively locked, checksummed, and replayed before listening.
//! It grows with writes unless periodic checkpointing is enabled; staged installation
//! also persists a complete checkpoint before acknowledgement.
//! A recovered node still needs coordinated repair for writes missed while offline.
//!
//! The optional `chunk-consensus` feature enables independently durable Raft voters.
//! Configure `MATRIXOBJECT_CHUNK_RAFT_PEERS`, `MATRIXOBJECT_CHUNK_RAFT_NODE_ID`, and
//! `MATRIXOBJECT_CHUNK_RAFT_STATE_DIR` instead of a local journal. See
//! `docs/chunk-consensus.md` for group configuration, binary outcomes, and bounds.
//!
//! # IT IS UNAUTHENTICATED
//!
//! No signing, no token, no TLS. Anything that can open a socket to this port can read and
//! overwrite every page this replica holds. The default bind is loopback for that reason, and
//! a non-loopback bind is reported as the choice it is.

#[cfg(all(feature = "replica-server", feature = "chunk-consensus"))]
/// How much new WAL history triggers a checkpoint when `MATRIXOBJECT_CHUNK_RAFT_CHECKPOINT_BYTES`
/// is not set. Without checkpoints a voter's WAL is never truncated; 64 MiB keeps it bounded.
/// Checkpoints cannot be turned off.
const DEFAULT_RAFT_CHECKPOINT_BYTES: usize = 64 * 1024 * 1024;
/// The checkpoint interval the server accepts, in bytes of new WAL history.
#[cfg(all(feature = "replica-server", feature = "chunk-consensus"))]
const RAFT_CHECKPOINT_BYTES_RANGE: std::ops::RangeInclusive<usize> = 1024..=134_217_728;

/// New outcome bytes after which a standalone journal compacts itself when
/// `MATRIXOBJECT_REPLICA_CHECKPOINT_BYTES` is not set.
#[cfg(feature = "replica-server")]
const DEFAULT_JOURNAL_CHECKPOINT_BYTES: usize = 64 * 1024 * 1024;

#[cfg(not(feature = "replica-server"))]
fn main() {
    eprintln!(
        "this binary needs the `replica-server` feature, which is on by default -- so this \
         build turned it off: cargo run --features replica-server --bin replica_server"
    );
    std::process::exit(2);
}

#[cfg(feature = "replica-server")]
fn main() {
    use std::io::Write;

    use matrixobjectstore_rs::cluster::{
        ReplicaNodeOptions, ReplicaNodeServer, ReplicaSegmentedJournalOptions, MAX_PAYLOAD_BYTES,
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
    /// A replica that silently ignored the payload bound it was given would be running under
    /// a limit nobody chose, with nothing in the log to say which one.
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

    let wal_zero_fill =
        matrixobjectstore_rs::cluster::wal_zero_fill_from_env().unwrap_or_else(|error| {
            eprintln!("{error}");
            std::process::exit(2);
        });
    let addr = env_string("MATRIXOBJECT_REPLICA_ADDR", "127.0.0.1:17300");
    let worker_threads = env_usize("MATRIXOBJECT_REPLICA_THREADS", 4).max(1);
    let io_threads = env_usize("MATRIXOBJECT_REPLICA_IO_THREADS", worker_threads);
    if io_threads == 0 || io_threads > worker_threads {
        eprintln!("MATRIXOBJECT_REPLICA_IO_THREADS must be positive and no greater than MATRIXOBJECT_REPLICA_THREADS");
        std::process::exit(2);
    }
    let max_payload_bytes = env_usize("MATRIXOBJECT_REPLICA_MAX_PAYLOAD_BYTES", MAX_PAYLOAD_BYTES);

    let capacity_bytes = env_usize("MATRIXOBJECT_REPLICA_CAPACITY_BYTES", 256 * 1024 * 1024) as u64;
    let max_pages = env_usize("MATRIXOBJECT_REPLICA_MAX_PAGES", 65_536);
    let resident_payload_bytes = env_usize("MATRIXOBJECT_REPLICA_RESIDENT_PAYLOAD_BYTES", 0) as u64;
    let resident_page_entries = env_usize("MATRIXOBJECT_REPLICA_RESIDENT_PAGE_ENTRIES", 4096);
    let local_recovery = match std::env::var("MATRIXOBJECT_REPLICA_LOCAL_RECOVERY") {
        Ok(value) => value,
        // `peers` needs a durable journal and somebody to repair from: a node enrolled with a
        // metadata cluster has its peers' repair behind it. A lone journal keeps the local XOR
        // sidecar, which is the only recovery it has.
        Err(std::env::VarError::NotPresent) => {
            let journaled = std::env::var_os("MATRIXOBJECT_REPLICA_JOURNAL").is_some();
            let enrolled = std::env::var_os("MATRIXOBJECT_CHUNK_METADATA_ENDPOINTS").is_some();
            if journaled && enrolled { "peers" } else { "xor" }.into()
        }
        Err(_) => {
            eprintln!("MATRIXOBJECT_REPLICA_LOCAL_RECOVERY must be valid text");
            std::process::exit(2);
        }
    };
    let local_recovery_sidecar = match local_recovery.as_str() {
        "xor" => true,
        "peers" => false,
        _ => {
            eprintln!("MATRIXOBJECT_REPLICA_LOCAL_RECOVERY must be xor or peers");
            std::process::exit(2);
        }
    };
    // A standalone journal is segmented unless the setting says otherwise. Raft state and
    // zero-filled frames cannot use it, so they keep the single-file journal.
    let segmented_by_default = std::env::var_os("MATRIXOBJECT_REPLICA_JOURNAL").is_some()
        && std::env::var_os("MATRIXOBJECT_CHUNK_RAFT_PEERS").is_none()
        && wal_zero_fill.is_none();
    let segmented = match std::env::var("MATRIXOBJECT_REPLICA_SEGMENTED_OUTCOMES").as_deref() {
        Ok("1" | "true") => true,
        Ok("0" | "false") => false,
        Err(std::env::VarError::NotPresent) => segmented_by_default,
        _ => {
            eprintln!("MATRIXOBJECT_REPLICA_SEGMENTED_OUTCOMES must be true or false");
            std::process::exit(2);
        }
    };
    let journal_deferred_completion =
        match std::env::var("MATRIXOBJECT_REPLICA_DEFERRED_COMPLETION") {
            Err(std::env::VarError::NotPresent) => ReplicaNodeOptions::default().journal_deferred_completion,
            Ok(raw) => raw.trim().parse::<bool>().unwrap_or_else(|_| {
                eprintln!("MATRIXOBJECT_REPLICA_DEFERRED_COMPLETION must be true or false");
                std::process::exit(2);
            }),
            Err(_) => {
                eprintln!("MATRIXOBJECT_REPLICA_DEFERRED_COMPLETION must be valid text");
                std::process::exit(2);
            }
        };
    let maintenance = match std::env::var("MATRIXOBJECT_REPLICA_MAINTENANCE") {
        Err(std::env::VarError::NotPresent) => false,
        Ok(raw) => raw.trim().parse::<bool>().unwrap_or_else(|_| {
            eprintln!("MATRIXOBJECT_REPLICA_MAINTENANCE must be true or false");
            std::process::exit(2);
        }),
        Err(_) => {
            eprintln!("MATRIXOBJECT_REPLICA_MAINTENANCE must be valid text");
            std::process::exit(2);
        }
    };
    let options = ReplicaNodeOptions {
        tls: matrixobjectstore_rs::cluster::ApiTlsConfig::from_env("MATRIXOBJECT_API")
            .unwrap_or_else(|error| {
                eprintln!("invalid API TLS configuration: {error}");
                std::process::exit(2);
            }),
        maintenance,
        local_recovery_sidecar,
        journal_deferred_completion,
        max_payload_bytes,
        worker_threads,
        capacity_bytes,
        max_pages,
        resident_payload_bytes,
        resident_page_entries,
        wal_zero_fill_bytes: wal_zero_fill,
        ..Default::default()
    };
    let journal = std::env::var_os("MATRIXOBJECT_REPLICA_JOURNAL");
    let journal_configured = journal.is_some();
    let raft_peers = std::env::var_os("MATRIXOBJECT_CHUNK_RAFT_PEERS");
    if !segmented
        && [
            "MATRIXOBJECT_REPLICA_SEGMENT_BYTES",
            "MATRIXOBJECT_REPLICA_RETENTION_SEGMENTS",
        ]
        .iter()
        .any(|name| std::env::var_os(name).is_some())
    {
        eprintln!("segment sizing and retention require segmented outcome storage");
        std::process::exit(2);
    }
    let journal_options = ReplicaSegmentedJournalOptions {
        segment_capacity_bytes: env_usize(
            "MATRIXOBJECT_REPLICA_SEGMENT_BYTES",
            matrixobjectstore_rs::durable_payload::DEFAULT_CAPACITY_BYTES as usize,
        ) as u64,
        retention_segment_threshold: env_usize("MATRIXOBJECT_REPLICA_RETENTION_SEGMENTS", 16),
    };
    if segmented && (journal.is_none() || raft_peers.is_some() || wal_zero_fill.is_some()) {
        eprintln!(
            "segmented outcomes require a standalone journal without zero-filled frames or Raft"
        );
        std::process::exit(2);
    }
    if raft_peers.is_none()
        && [
            "MATRIXOBJECT_CHUNK_RAFT_BOOTSTRAP_VOTERS",
            "MATRIXOBJECT_CHUNK_RAFT_NODE_ID",
            "MATRIXOBJECT_CHUNK_RAFT_STATE_DIR",
            "MATRIXOBJECT_CHUNK_RAFT_GROUP_ID",
            "MATRIXOBJECT_CHUNK_RAFT_TIMEOUT_MS",
            "MATRIXOBJECT_CHUNK_RAFT_CHECKPOINT_BYTES",
            "MATRIXOBJECT_CHUNK_RAFT_TLS_CA_CERT",
            "MATRIXOBJECT_CHUNK_RAFT_TLS_CERT",
            "MATRIXOBJECT_CHUNK_RAFT_TLS_KEY",
        ]
        .iter()
        .any(|name| std::env::var_os(name).is_some())
    {
        eprintln!("partial Raft configuration: MATRIXOBJECT_CHUNK_RAFT_PEERS is required");
        std::process::exit(2);
    }
    if raft_peers.is_some() && journal.is_some() {
        eprintln!("local chunk journal and Raft state cannot be configured together");
        std::process::exit(2);
    }
    #[allow(unused_mut)]
    let mut storage = if segmented {
        "segmented-outcomes"
    } else if journal.is_some() {
        "journal"
    } else {
        "memory"
    };
    let bound_server = match journal {
        Some(path) => {
            if segmented {
                ReplicaNodeServer::bind_with_segmented_journal_options(
                    &addr,
                    options,
                    std::path::Path::new(&path),
                    journal_options,
                )
            } else {
                ReplicaNodeServer::bind_with_journal(&addr, options, std::path::Path::new(&path))
            }
        }
        None => ReplicaNodeServer::bind(&addr, options),
    };
    #[allow(unused_mut)]
    let mut server = match bound_server {
        Ok(server) => server,
        Err(err) => {
            eprintln!("binding {addr} failed: {err}");
            std::process::exit(1);
        }
    };

    server.set_io_threads(io_threads).unwrap_or_else(|error| {
        eprintln!("invalid I/O loop configuration: {error}");
        std::process::exit(2);
    });

    // A standalone journal compacts itself after DEFAULT_JOURNAL_CHECKPOINT_BYTES of new
    // outcomes unless the interval is set. Without a journal there is nothing to compact; naming
    // the setting then is refused.
    if (journal_configured && cfg!(unix)) || std::env::var_os("MATRIXOBJECT_REPLICA_CHECKPOINT_BYTES").is_some() {
        let interval = env_usize(
            "MATRIXOBJECT_REPLICA_CHECKPOINT_BYTES",
            DEFAULT_JOURNAL_CHECKPOINT_BYTES,
        ) as u64;
        if let Err(error) = server.enable_journal_checkpoints(interval) {
            eprintln!("invalid journal checkpoint configuration: {error}");
            std::process::exit(2);
        }
    }

    if let Some(raw) = raft_peers {
        #[cfg(not(feature = "chunk-consensus"))]
        {
            let _ = raw;
            eprintln!("Raft configuration requires the chunk-consensus feature");
            std::process::exit(2);
        }
        #[cfg(feature = "chunk-consensus")]
        {
            let configured = (|| -> Result<_, String> {
                let raw = raw.into_string().map_err(|_| "peer list is not UTF-8")?;
                if raw.len() > 4096 {
                    return Err("peer list exceeds size bound".into());
                }
                let mut peers = std::collections::BTreeMap::new();
                for item in raw.split(',') {
                    let (id, address) = item.split_once('@').ok_or("expected id@address peers")?;
                    let id = id.parse::<u64>().map_err(|_| "invalid voter id")?;
                    let address = address
                        .parse::<std::net::SocketAddr>()
                        .map_err(|_| "invalid voter address")?;
                    if peers.insert(id, address).is_some() {
                        return Err("duplicate voter id".into());
                    }
                }
                let node_id = std::env::var("MATRIXOBJECT_CHUNK_RAFT_NODE_ID")
                    .map_err(|_| "missing Raft node id")?
                    .parse::<u64>()
                    .map_err(|_| "invalid Raft node id")?;
                let directory = std::env::var_os("MATRIXOBJECT_CHUNK_RAFT_STATE_DIR")
                    .ok_or("missing Raft state directory")?
                    .into();
                Ok(matrixobjectstore_rs::cluster::ChunkRaftOptions {
                    bootstrap_voters: match std::env::var(
                        "MATRIXOBJECT_CHUNK_RAFT_BOOTSTRAP_VOTERS",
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
                        "MATRIXOBJECT_CHUNK_RAFT",
                    )
                    .map_err(|e| e.to_string())?,
                    checkpoint_after_bytes: {
                        let bytes = env_usize(
                            "MATRIXOBJECT_CHUNK_RAFT_CHECKPOINT_BYTES",
                            DEFAULT_RAFT_CHECKPOINT_BYTES,
                        );
                        if !RAFT_CHECKPOINT_BYTES_RANGE.contains(&bytes) {
                            return Err(format!(
                                "MATRIXOBJECT_CHUNK_RAFT_CHECKPOINT_BYTES {bytes} must be from {} to {}",
                                RAFT_CHECKPOINT_BYTES_RANGE.start(),
                                RAFT_CHECKPOINT_BYTES_RANGE.end()
                            ));
                        }
                        bytes as u64
                    },
                    wal_zero_fill_bytes: wal_zero_fill,
                    node_id,
                    group_id: env_usize("MATRIXOBJECT_CHUNK_RAFT_GROUP_ID", 1) as u64,
                    peers,
                    directory,
                    request_timeout: std::time::Duration::from_millis(env_usize(
                        "MATRIXOBJECT_CHUNK_RAFT_TIMEOUT_MS",
                        5000,
                    ) as u64),
                })
            })();
            let options = match configured {
                Ok(options) => options,
                Err(error) => {
                    eprintln!("invalid Raft configuration: {error}");
                    std::process::exit(2);
                }
            };
            if let Err(error) = server.enable_consensus(options) {
                eprintln!("opening chunk consensus failed: {error}");
                std::process::exit(1);
            }
            storage = "raft";
        }
    }

    let bound = match server.local_addr() {
        Ok(bound) => bound,
        Err(err) => {
            eprintln!("the bound address could not be read back: {err}");
            std::process::exit(1);
        }
    };

    let heartbeat_names = [
        "MATRIXOBJECT_CHUNK_NODE_ID",
        "MATRIXOBJECT_CHUNK_METADATA_ENDPOINTS",
        "MATRIXOBJECT_CHUNK_ADVERTISE_ADDR",
        "MATRIXOBJECT_CHUNK_HEARTBEAT_MS",
        "MATRIXOBJECT_CHUNK_METADATA_IDENTITY_FILE",
    ];
    if heartbeat_names
        .iter()
        .any(|name| std::env::var_os(name).is_some())
    {
        #[cfg(not(feature = "meta-server"))]
        {
            eprintln!("chunk heartbeats require the meta-server feature");
            std::process::exit(2);
        }
        #[cfg(feature = "meta-server")]
        {
            let configured = (|| -> Result<_, String> {
                let node_id = std::env::var("MATRIXOBJECT_CHUNK_NODE_ID")
                    .map_err(|_| "missing chunk node ID")?;
                let endpoints = std::env::var("MATRIXOBJECT_CHUNK_METADATA_ENDPOINTS")
                    .map_err(|_| "missing metadata endpoints")?;
                if endpoints.len() > 4096 {
                    return Err("metadata endpoint catalog exceeds size bound".into());
                }
                let metadata_endpoints = endpoints
                    .split(',')
                    .map(|s| {
                        s.trim()
                            .parse::<std::net::SocketAddr>()
                            .map_err(|_| "invalid metadata socket address")
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let advertised_endpoint = match std::env::var("MATRIXOBJECT_CHUNK_ADVERTISE_ADDR") {
                    Ok(value) => value
                        .parse()
                        .map_err(|_| "invalid advertised socket address")?,
                    Err(std::env::VarError::NotPresent) => bound,
                    Err(_) => return Err("advertised address is not UTF-8".into()),
                };
                let expected_metadata_identity =
                    match std::env::var("MATRIXOBJECT_CHUNK_METADATA_IDENTITY_FILE") {
                        Ok(path) => {
                            use std::io::Read;
                            if path.trim().is_empty() {
                                return Err("metadata identity path is empty".into());
                            }
                            let file = std::fs::File::open(&path)
                                .map_err(|e| format!("opening metadata identity: {e}"))?;
                            let mut bytes = Vec::new();
                            file.take(4097)
                                .read_to_end(&mut bytes)
                                .map_err(|e| format!("reading metadata identity: {e}"))?;
                            match matrixobjectstore_rs::cluster::MetaReply::decode(
                                matrixobjectstore_rs::cluster::MetaRequestCode::GroupIdentity,
                                &bytes,
                            )
                            .map_err(|e| e.to_string())?
                            {
                                matrixobjectstore_rs::cluster::MetaReply::GroupIdentity(
                                    identity,
                                ) => Some(identity),
                                _ => return Err("invalid metadata identity reply".into()),
                            }
                        }
                        Err(std::env::VarError::NotPresent) => None,
                        Err(_) => return Err("metadata identity path is not UTF-8".into()),
                    };
                Ok(matrixobjectstore_rs::cluster::ReplicaHeartbeatOptions {
                    placement_id: match std::env::var("MATRIXOBJECT_CHUNK_PLACEMENT_ID") {
                        Ok(value) => Some(value),
                        Err(std::env::VarError::NotPresent) => None,
                        Err(_) => return Err("chunk placement ID is not UTF-8".into()),
                    },
                    tls: matrixobjectstore_rs::cluster::ApiTlsConfig::from_env(
                        "MATRIXOBJECT_CLIENT",
                    )
                    .map_err(|error| error.to_string())?,
                    expected_metadata_identity,
                    node_id,
                    advertised_endpoint,
                    metadata_endpoints,
                    interval: std::time::Duration::from_millis(env_usize(
                        "MATRIXOBJECT_CHUNK_HEARTBEAT_MS",
                        3000,
                    ) as u64),
                })
            })();
            let options = match configured {
                Ok(options) => options,
                Err(error) => {
                    eprintln!("invalid chunk heartbeat configuration: {error}");
                    std::process::exit(2);
                }
            };
            if let Err(error) = server.enable_heartbeats(options) {
                eprintln!("invalid chunk heartbeat configuration: {error}");
                std::process::exit(2);
            }
        }
    }

    if let Some(path) = std::env::var_os("MATRIXOBJECT_NATIVE_RETIREMENT_REQUEST") {
        #[cfg(not(feature = "metadata-consensus"))]
        {
            let _ = path;
            eprintln!("native retirement requires the metadata-consensus feature");
            std::process::exit(2);
        }
        #[cfg(feature = "metadata-consensus")]
        {
            use matrixobjectstore_rs::cluster::native_object_commands::NativeObjectRequest;
            use std::io::Read;

            let retire = (|| -> Result<(), Box<dyn std::error::Error>> {
                let mut payload = Vec::new();
                std::fs::File::open(path)?
                    .take(4097)
                    .read_to_end(&mut payload)?;
                if payload.len() > 4096 {
                    return Err("native retirement request file exceeds its limit".into());
                }
                let request = NativeObjectRequest::from_payload(&payload)?;
                let read = request.read.ok_or("native retirement query required")?;
                let check = read.retirement.ok_or("native retirement query required")?;
                server.retire_native_allocation(read.stage_id, check)?;
                Ok(())
            })();
            if let Err(error) = retire {
                eprintln!("native retirement failed: {error}");
                std::process::exit(1);
            }
            println!("native retirement committed on this replica");
            return;
        }
    }

    let group_commit = matches!(storage, "journal" | "segmented-outcomes");
    let deferred_completion = group_commit && journal_deferred_completion;
    println!(
        "chunkserver listening on {bound} pid={} protocol_stamp={PROTOCOL_STAMP} \
         threads={worker_threads} io_threads={io_threads} max_payload_bytes={max_payload_bytes} auth=none \
         storage={storage} capacity_bytes={capacity_bytes} max_pages={max_pages} maintenance={maintenance} local_recovery={local_recovery} group_commit={group_commit} deferred_completion={deferred_completion} resident_payload_bytes={resident_payload_bytes} resident_page_entries={resident_page_entries}",
        std::process::id()
    );
    if !bound.ip().is_loopback() {
        println!(
            "WARNING: {bound} is not loopback and this replica is unauthenticated, so \
             anything that can reach this port can read and overwrite every page it holds"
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
