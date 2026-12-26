// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use crate::cluster::native_object_client::{NativeObjectClient, NativeObjectError};
use crate::cluster::{
    AppendIdentity, ChunkGroupCatalog, ChunkGroupConfig, ChunkGroupIdentity, MetaClientOptions,
    MetaRaftOptions, RemoteMetaClient, ReplicaClientOptions, ReplicaNodeOptions, ReplicaNodeServer,
};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
const HELPER: &str = "cluster::meta_server::native_object_path_tests::native_object_process_node";
static NEXT: AtomicU64 = AtomicU64::new(0);

#[cfg(target_os = "linux")]
pub(crate) mod allocation_measurement {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    thread_local! {
        static COUNTS: Cell<Option<(u64, u64)>> = const { Cell::new(None) };
    }

    struct MeasuredSystem;

    #[global_allocator]
    static ALLOCATOR: MeasuredSystem = MeasuredSystem;

    fn record(size: usize) {
        let _ = COUNTS.try_with(|counts| {
            if let Some((calls, bytes)) = counts.get() {
                counts.set(Some((calls + 1, bytes + size as u64)));
            }
        });
    }

    // SAFETY: every allocation uses System with the original pointer and layout.
    unsafe impl GlobalAlloc for MeasuredSystem {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            record(layout.size());
            unsafe { System.alloc(layout) }
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            record(layout.size());
            unsafe { System.alloc_zeroed(layout) }
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
            record(size);
            unsafe { System.realloc(ptr, layout, size) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            unsafe { System.dealloc(ptr, layout) }
        }
    }

    pub(crate) fn start() {
        COUNTS.set(Some((0, 0)));
    }

    pub(crate) fn snapshot() -> (u64, u64) {
        COUNTS.get().unwrap_or_default()
    }

    pub(crate) fn finish() -> (u64, u64) {
        COUNTS.take().unwrap()
    }
}

#[test]
#[ignore = "owned child process entry"]
fn native_object_process_node() {
    let Ok(role) = std::env::var("MATRIXOBJECT_NATIVE_PROCESS_ROLE") else {
        return;
    };
    let root = PathBuf::from(std::env::var("MATRIXOBJECT_NATIVE_PROCESS_ROOT").unwrap());
    std::fs::create_dir_all(&root).unwrap();
    let address = std::env::var("MATRIXOBJECT_NATIVE_PROCESS_ADDRESS").unwrap();
    if role == "data" || role == "data-page" {
        let page_backed = role == "data-page";
        let mut options = ReplicaNodeOptions {
            publication_writes: true,
            journal_deferred_completion: std::env::var("MATRIXOBJECT_REPLICA_DEFERRED_COMPLETION")
                .as_deref().is_ok_and(|value| value.trim() == "true"),
            max_payload_bytes: 64 * 1024,
            ..Default::default()
        };
        if page_backed {
            options.page_log_storage = true;
            options.local_recovery_sidecar = false;
            options.resident_payload_bytes = 1024 * 1024;
            options.resident_page_entries = 2;
        }
        if std::env::var_os("MATRIXOBJECT_NATIVE_EXTENDED_REPAIR_PAIRS").is_some() {
            // Allow the larger repair fixture to seed 256 KiB pages before timing.
            options.capacity_bytes = 1 << 30;
        }
        let fixed_io_threads = std::env::var("MATRIXOBJECT_NATIVE_REPLICA_EXECUTORS")
            .ok()
            .map(|value| {
                let executors = value.parse().expect("invalid replica executor count");
                assert!((1..=16).contains(&executors), "expected 1–16 replica executors");
                let io_threads = options.worker_threads.min(executors);
                options.worker_threads = executors;
                eprintln!("NATIVE_REPLICA_EXECUTORS executors={executors} io_threads={io_threads}");
                io_threads
            });
        let journal = root.join("journal");
        let mut server = if page_backed || std::env::var_os("MATRIXOBJECT_NATIVE_SEGMENTED_JOURNAL").is_some() {
            ReplicaNodeServer::bind_with_segmented_journal(&address, options, &journal)
        } else {
            ReplicaNodeServer::bind_with_journal(&address, options, &journal)
        }
        .unwrap();
        if let Some(io_threads) = fixed_io_threads {
            server.set_io_threads(io_threads).unwrap();
        }
        println!("NATIVE_READY {}", server.local_addr().unwrap());
        std::io::stdout().flush().unwrap();
        server.serve().unwrap();
        return;
    }
    assert_eq!(role, "meta");
    let endpoints: Vec<String> = std::env::var("MATRIXOBJECT_NATIVE_PROCESS_DATA")
        .unwrap()
        .split(',')
        .map(str::to_owned)
        .collect();
    assert!(!endpoints.is_empty() && endpoints.len() % 3 == 0);
    let groups = endpoints.chunks_exact(3).enumerate().map(|(group, endpoints)| ChunkGroupConfig {
        placement_id: if group == 0 { "native-group".into() } else { format!("native-group-{}", group + 1) },
        failure_domain: if group == 0 { "local".into() } else { format!("local-{}", group + 1) },
        identity: Some(ChunkGroupIdentity {
            version: 3,
            group_id: 11 + group as u64,
            node_id: 1,
            voters: vec![1, 2, 3],
            capacity_bytes: 1 << 30,
            max_pages: 1024,
            peer_endpoints: Vec::new(),
            bootstrap_id: 0,
            bootstrap_voters: Vec::new(),
        }),
        api_endpoints: endpoints.to_vec(),
        member_ids: (1..=3).map(|member| format!("native-{}", group * 3 + member)).collect(),
    }).collect();
    let mut server = MetaNodeServer::bind(
        &address,
        MetaNodeOptions {
            worker_threads: std::env::var("MATRIXOBJECT_METASERVER_THREADS")
                .map(|value| value.parse().expect("invalid benchmark metadata I/O thread count"))
                .unwrap_or_else(|_| MetaNodeOptions::default().worker_threads),
            max_payload_bytes: 2 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    server
        .seed_chunk_groups(ChunkGroupCatalog::new(groups).unwrap())
        .unwrap();
    {
        let mut guard = server.meta.lock().unwrap();
        if std::env::var_os("MATRIXOBJECT_TEST_NATIVE_FEATURE_ACTIVATION").is_none() {
            guard.service.cluster_features.raised = crate::cluster_features::FEATURE_NATIVE_OBJECT_STATE
                | crate::cluster_features::FEATURE_UNIFIED_LOG_WRITERS;
            if std::env::var_os("MATRIXOBJECT_TEST_NATIVE_PARTIAL_REPLACEMENT").is_some() {
                guard.service.cluster_features.raised |=
                    crate::cluster_features::FEATURE_NATIVE_PARTIAL_REPLACEMENT
                    | crate::cluster_features::FEATURE_NATIVE_PARTIAL_PUBLICATION_RECEIPTS;
            }
            if std::env::var_os("MATRIXOBJECT_TEST_NATIVE_NAMES").is_some() {
                guard.service.cluster_features.raised |= crate::cluster_features::FEATURE_NATIVE_OBJECT_NAMES;
            }
        }
        guard.service.placement_commit_index = 1;
        guard.service.next_commit_index = 2;
        guard.service.invalidate_snapshot_export_cache();
    }
    let peers = std::env::var("MATRIXOBJECT_NATIVE_PROCESS_PEERS")
        .unwrap()
        .split(',')
        .enumerate()
        .map(|(i, address)| (i as u64 + 1, address.parse().unwrap()))
        .collect();
    let directory = root.join("raft");
    std::fs::create_dir_all(&directory).unwrap();
    server
        .enable_raft(MetaRaftOptions {
            node_id: std::env::var("MATRIXOBJECT_NATIVE_PROCESS_ID")
                .unwrap()
                .parse()
                .unwrap(),
            group_id: 71,
            peers,
            directory,
            request_timeout: Duration::from_secs(3),
            checkpoint_after_bytes: std::env::var("MATRIXOBJECT_NATIVE_PROCESS_CHECKPOINT_BYTES")
                .map(|value| value.parse().unwrap())
                .unwrap_or(1024),
            bootstrap_voters: None,
            peer_tls: None,
            wal_zero_fill_bytes: std::env::var("MATRIXOBJECT_NATIVE_METADATA_WAL_FILL")
                .ok()
                .filter(|value| !value.is_empty())
                .map(|value| value.parse().expect("invalid benchmark metadata WAL fill")),
        })
        .unwrap();
    println!("NATIVE_READY {}", server.local_addr().unwrap());
    std::io::stdout().flush().unwrap();
    server.serve().unwrap();
}
struct ServerProcess {
    child: Child,
    address: String,
    root: PathBuf,
    role: String,
    id: usize,
    data: String,
    peers: String,
}
impl ServerProcess {
    fn start(root: &Path, role: &str, id: usize, address: &str, data: &str, peers: &str) -> Self {
        std::fs::create_dir_all(root).unwrap();
        let log = root.join("process.stderr");
        let stderr = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log)
            .unwrap();
        let executable = (role == "data")
            .then(|| {
                let legacy = (id == 3)
                    .then(|| std::env::var_os("MATRIXOBJECT_NATIVE_LEGACY_TEST_BIN"))
                    .flatten();
                legacy.or_else(|| std::env::var_os("MATRIXOBJECT_NATIVE_DATA_TEST_BIN"))
            })
            .flatten()
            .map(PathBuf::from);
        let executable = executable.unwrap_or_else(|| {
            // A long fixture can start more helpers after Cargo has replaced
            // the executable at its old pathname. Use this process's image.
            #[cfg(target_os = "linux")]
            { PathBuf::from("/proc/self/exe") }
            #[cfg(not(target_os = "linux"))]
            { std::env::current_exe().unwrap() }
        });
        let mut child = Command::new(executable)
            .args([
                "--exact",
                HELPER,
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("MATRIXOBJECT_NATIVE_PROCESS_ROLE", role)
            .env("MATRIXOBJECT_NATIVE_PROCESS_ROOT", root)
            .env("MATRIXOBJECT_NATIVE_PROCESS_ADDRESS", address)
            .env("MATRIXOBJECT_NATIVE_PROCESS_ID", id.to_string())
            .env("MATRIXOBJECT_NATIVE_PROCESS_DATA", data)
            .env("MATRIXOBJECT_NATIVE_PROCESS_PEERS", peers)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(stderr)
            .spawn()
            .unwrap();
        let output = child.stdout.take().unwrap();
        let mut result = Self {
            child,
            address: String::new(),
            root: root.into(),
            role: role.into(),
            id,
            data: data.into(),
            peers: peers.into(),
        };
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(output).lines() {
                let Ok(line) = line else { break };
                if let Some((_, address)) = line.split_once("NATIVE_READY ") {
                    let _ = tx.send(address.trim().to_owned());
                    return;
                }
            }
        });
        match rx.recv_timeout(Duration::from_secs(15)) {
            Ok(address) => result.address = address,
            Err(error) => panic!(
                "{role} {id} did not start: {error}; {}",
                std::fs::read_to_string(log).unwrap_or_default()
            ),
        };
        result
    }
    fn halt(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
    fn restart(&mut self) {
        self.halt();
        *self = Self::start(
            &self.root,
            &self.role,
            self.id,
            &self.address,
            &self.data,
            &self.peers,
        );
    }
}
impl Drop for ServerProcess {
    fn drop(&mut self) {
        self.halt();
    }
}
pub(crate) struct Cluster {
    root: PathBuf,
    data: Vec<ServerProcess>,
    meta: Vec<ServerProcess>,
    proxies: Vec<crate::cluster::chunk_log_tests::FaultProxy>,
}
impl Cluster {
    fn fixture_root() -> PathBuf {
        std::env::temp_dir().join(format!(
            "native-object-processes-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ))
    }

    #[cfg(target_os = "linux")]
    pub(super) fn save_benchmark_prefill(mut self, snapshot: &Path, objects: usize) {
        assert!(self.proxies.is_empty() && self.data.len() == 3 && self.meta.len() == 3);
        std::fs::create_dir(snapshot).expect("prefill snapshot directory must be new");
        for node in self.meta.iter_mut().chain(&mut self.data) {
            node.halt();
        }
        Self::copy_benchmark_prefill(&self.root, &snapshot.join("cluster"));
        let endpoints = self.data.iter().map(|node| node.address.as_str()).collect::<Vec<_>>().join(",");
        std::fs::write(snapshot.join("fixture"), format!("{objects}\n{endpoints}\n{}\n", self.meta[0].peers))
            .expect("write prefill snapshot identity");
    }

    #[cfg(target_os = "linux")]
    pub(super) fn restore_benchmark_prefill(snapshot: &Path, objects: usize) -> Self {
        let identity = std::fs::read_to_string(snapshot.join("fixture"))
            .expect("prefill snapshot must have a completed fixture manifest");
        let [count, data, peers]: [&str; 3] = identity.lines().collect::<Vec<_>>().try_into()
            .expect("prefill snapshot must have a corpus size and two endpoint lists");
        assert_eq!(count.parse::<usize>().unwrap(), objects, "prefill corpus size differs");
        for list in [data, peers] {
            let addresses: Vec<_> = list.split(',').map(|address| {
                address.parse::<std::net::SocketAddr>().unwrap()
            }).collect();
            assert_eq!(addresses.len(), 3);
            assert!(addresses.iter().all(|address| address.ip().is_loopback() && address.port() != 0));
        }

        let mut cluster = Self {
            root: Self::fixture_root(),
            data: Vec::new(),
            meta: Vec::new(),
            proxies: Vec::new(),
        };
        Self::copy_benchmark_prefill(&snapshot.join("cluster"), &cluster.root);
        if std::env::var_os("MATRIXOBJECT_NATIVE_DRAIN_PREFILL_RESTORE").is_some() {
            let start = std::time::Instant::now();
            let drained = Command::new("sync")
                .arg("-f")
                .arg("--")
                .arg(&cluster.root)
                .status()
                .expect("run filesystem sync for the restored prefill");
            assert!(drained.success(), "flush restored prefill before starting replicas");
            eprintln!("NATIVE_CONCURRENT_PREFILL_DRAIN objects={objects} elapsed_ms={}", start.elapsed().as_millis());
        }
        for (index, address) in data.split(',').enumerate() {
            let id = index + 1;
            cluster.data.push(ServerProcess::start(
                &cluster.root.join(format!("data-{id}")), "data", id, address, "", "",
            ));
        }
        // The fixture uses static voter IDs, so its persisted metadata can be
        // reopened on fresh peer ports. Data addresses remain in the catalog.
        cluster.start_metadata(data);
        cluster
    }

    fn start_metadata(&mut self, data: &str) {
        let reserve = || std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let peer_listeners: Vec<_> = (0..3).map(|_| reserve()).collect();
        let api_listeners: Vec<_> = (0..3).map(|_| reserve()).collect();
        let peers = peer_listeners.iter()
            .map(|listener| listener.local_addr().unwrap().to_string())
            .collect::<Vec<_>>()
            .join(",");
        for (index, (peer_listener, api_listener)) in
            peer_listeners.into_iter().zip(api_listeners).enumerate()
        {
            let id = index + 1;
            let api = api_listener.local_addr().unwrap().to_string();
            drop(peer_listener);
            drop(api_listener);
            self.meta.push(ServerProcess::start(
                &self.root.join(format!("meta-{id}")), "meta", id, &api, data, &peers,
            ));
        }
    }

    #[cfg(target_os = "linux")]
    fn copy_benchmark_prefill(source: &Path, destination: &Path) {
        assert!(!destination.exists(), "prefill copy destination must be new");
        let copied = Command::new("cp")
            .args(["-a", "--"])
            .arg(source)
            .arg(destination)
            .status()
            .expect("run cp for the stopped prefill");
        assert!(copied.success(), "copy stopped prefill to {}", destination.display());
    }
    pub(crate) fn restart_owned_processes_for_tail_control(&mut self) {
        for process in &mut self.data { process.restart(); }
        for process in &mut self.meta { process.restart(); }
    }

    pub(crate) fn new() -> Self {
        Self::with_operation_gate(None)
    }
    fn with_operation_gate(
        gate: Option<(u32, std::sync::Arc<(std::sync::Mutex<usize>, std::sync::Condvar)>)>,
    ) -> Self {
        Self::start_with_groups(1, gate, None)
    }

    #[cfg(target_os = "linux")]
    pub(super) fn with_independent_placement_groups() -> Self {
        Self::start_with_groups(2, None, None)
    }

    fn with_backend(
        gate: Option<std::sync::Arc<(std::sync::Mutex<usize>, std::sync::Condvar)>>,
        page_backed: bool,
    ) -> Self {
        Self::start_with_groups_backend(
            1, gate.map(|gate| (crate::cluster::log_op::OP_APPEND, gate)), None, page_backed,
        )
    }
    fn start_with_groups(
        groups: usize,
        gate: Option<(u32, std::sync::Arc<(std::sync::Mutex<usize>, std::sync::Condvar)>)>,
        drop_reply_for: Option<u32>,
    ) -> Self {
        Self::start_with_groups_backend(groups, gate, drop_reply_for, false)
    }
    fn start_with_groups_backend(
        groups: usize,
        gate: Option<(u32, std::sync::Arc<(std::sync::Mutex<usize>, std::sync::Condvar)>)>,
        drop_reply_for: Option<u32>,
        page_backed: bool,
    ) -> Self {
        let root = Self::fixture_root();
        std::fs::create_dir(&root).unwrap();
        let mut result = Self {
            root,
            data: Vec::new(),
            meta: Vec::new(),
            proxies: Vec::new(),
        };
        for i in 1..=groups * 3 {
            result.data.push(ServerProcess::start(
                &result.root.join(format!("data-{i}")),
                if page_backed { "data-page" } else { "data" },
                i,
                "127.0.0.1:0",
                "",
                "",
            ));
        }
        let data = if gate.is_some() || drop_reply_for.is_some() {
            result.proxies = result
                .data
                .iter()
                .map(|node| {
                    if let Some((operation, gate)) = &gate {
                        crate::cluster::chunk_log_tests::FaultProxy::with_operation_gate(
                            node.address.clone(),
                            0,
                            false,
                            Some(std::sync::Arc::clone(gate)),
                            *operation,
                        )
                    } else {
                        crate::cluster::chunk_log_tests::FaultProxy::new(
                            node.address.clone(), drop_reply_for.unwrap(), true,
                        )
                    }
                })
                .collect();
            result
                .proxies
                .iter()
                .map(|proxy| proxy.addr.as_str())
                .collect::<Vec<_>>()
                .join(",")
        } else {
            result
                .data
                .iter()
                .map(|node| node.address.as_str())
                .collect::<Vec<_>>()
                .join(",")
        };
        result.start_metadata(&data);
        let pids: std::collections::HashSet<_> = result
            .data
            .iter()
            .chain(&result.meta)
            .map(|p| p.child.id())
            .collect();
        assert_eq!(pids.len(), groups * 3 + 3);
        result
    }

    #[cfg(target_os = "linux")]
    pub(super) fn pause_data_replica(&self, index: usize) -> impl Drop + '_ {
        struct Resume<'a>(&'a ServerProcess);
        impl Drop for Resume<'_> {
            fn drop(&mut self) {
                // The borrow keeps this specific fixture child alive until resume.
                unsafe { libc::kill(self.0.child.id() as libc::pid_t, libc::SIGCONT) };
            }
        }
        let replica = &self.data[index];
        assert_eq!(unsafe { libc::kill(replica.child.id() as libc::pid_t, libc::SIGSTOP) }, 0);
        Resume(replica)
    }
    fn report_placement_ready(&self) {
        let endpoints: Vec<_> = self.meta.iter().map(|node| node.address.clone()).collect();
        let mut meta = RemoteMetaClient::connect_raft_catalog(
            &endpoints, 71, &MetaClientOptions::default(),
        ).unwrap();
        for index in 1..=self.data.len() {
            let member = format!("native-{index}");
            let heartbeat = meta.heartbeat_placement_node(
                &member, 0, 1 << 30, false, true, 1,
            ).unwrap();
            assert!(heartbeat.online && !heartbeat.draining);
        }
    }

    pub(crate) fn client(&self) -> NativeObjectClient {
        self.client_with_replica_read_timeout(Duration::from_secs(2))
    }

    pub(super) fn benchmark_prefill_timeout() -> Option<Duration> {
        std::env::var("MATRIXOBJECT_NATIVE_PREFILL_REPLICA_TIMEOUT_MS")
            .ok()
            .map(|value| {
                let millis: u64 = value.parse().expect("invalid benchmark prefill replica timeout");
                assert!(millis > 0, "benchmark prefill replica timeout must be positive");
                Duration::from_millis(millis)
            })
    }

    pub(super) fn benchmark_client_with_replica_timeout(&self, timeout: Option<Duration>) -> NativeObjectClient {
        match timeout {
            Some(timeout) => self.client_with_replica_read_timeout(timeout),
            None => self.client(),
        }
    }

    fn client_with_replica_read_timeout(&self, read_timeout: Duration) -> NativeObjectClient {
        let options = MetaClientOptions {
            read_timeout: Duration::from_secs(10),
            connect_timeout: Duration::from_secs(2),
            ..Default::default()
        };
        let endpoints: Vec<_> = self.meta.iter().map(|p| p.address.clone()).collect();
        let until = Instant::now() + Duration::from_secs(20);
        loop {
            match RemoteMetaClient::connect_raft_catalog(&endpoints, 71, &options) {
                Ok(meta) => {
                    let mut client = NativeObjectClient::new(
                        meta,
                        ReplicaClientOptions {
                            max_payload_bytes: 64 * 1024,
                            read_timeout,
                            connect_timeout: Duration::from_millis(300),
                            ..Default::default()
                        },
                    );
                    if client.metadata_position().is_ok() {
                        return client;
                    }
                }
                Err(_) => {}
            };
            assert!(
                Instant::now() < until,
                "metadata group did not become ready"
            );
            std::thread::sleep(Duration::from_millis(30));
        }
    }

    #[cfg(target_os = "linux")]
    pub(super) fn sample_block_writes(&self) -> Option<crate::cluster::benchmark_block_io::BlockWriteSample> {
        crate::cluster::benchmark_block_io::BlockWriteSample::start(&self.root)
    }

    #[cfg(target_os = "linux")]
    pub(super) fn data_endpoints(&self) -> Vec<String> {
        self.data.iter().map(|node| node.address.clone()).collect()
    }

    #[cfg(target_os = "linux")]
    pub(super) fn metadata_trace_offsets(&self) -> Vec<u64> {
        self.meta.iter().map(|node| {
            std::fs::metadata(node.root.join("process.stderr")).unwrap().len()
        }).collect()
    }

    #[cfg(target_os = "linux")]
    pub(super) fn report_metadata_worker_trace(
        &self,
        cohort: &str,
        offsets: Option<(&[u64], &[u64])>,
    ) {
        for (index, node) in self.meta.iter().enumerate() {
            let log = std::fs::read_to_string(node.root.join("process.stderr")).unwrap();
            let mut next_offset = 0;
            for line in log.split_inclusive('\n') {
                let start = next_offset;
                next_offset += line.len() as u64;
                let event = line.trim_end_matches(['\r', '\n']);
                if !(event.starts_with("NATIVE_METADATA_READ_TRACE ")
                    || event.starts_with("NATIVE_METADATA_ROUTE_TRACE ")
                    || event.starts_with("NATIVE_METADATA_ROUTE_RESPONDER ")
                    || event.starts_with("NATIVE_METADATA_ROUTE_OUTPUT ")
                    || event.starts_with("NATIVE_METADATA_MUTATION_TRACE ")
                    || event.starts_with("NATIVE_METADATA_SERVER_FRAME ")
                    || event.starts_with("NATIVE_METADATA_SERVER_LOCK ")
                    || event.starts_with("NATIVE_METADATA_SERVER_ROUTE_FRAME ")
                    || event.starts_with("NATIVE_METADATA_SERVER_ROUTE_LOCK ")
                    || event.starts_with("NATIVE_WORKER_STALL ")
                    || event.starts_with("NATIVE_CHECKPOINT "))
                {
                    continue;
                }
                let scope = match offsets {
                    Some((before, after)) if before[index] <= start && next_offset <= after[index] => {
                        " in_publication_window=true"
                    }
                    Some(_) => " in_publication_window=false",
                    None => "",
                };
                eprintln!("NATIVE_METADATA_WORKER {cohort} node={} {event}{scope}", node.id);
            }
        }
    }

    #[cfg(target_os = "linux")]
    pub(super) fn report_replica_durability_trace(
        &self,
        corpus: usize,
        tails: &std::collections::BTreeSet<(u128, u128)>,
        publication_offsets: Option<&[u64]>,
    ) {
        use std::io::{Seek, SeekFrom};

        if let Some(offsets) = publication_offsets {
            assert_eq!(offsets.len(), self.data.len());
        }
        for (index, node) in self.data.iter().enumerate() {
            let mut log = std::fs::File::open(node.root.join("process.stderr")).unwrap();
            if let Some(offsets) = publication_offsets {
                let offset = offsets[index];
                assert!(log.metadata().unwrap().len() >= offset, "replica log was truncated");
                log.seek(SeekFrom::Start(offset)).unwrap();
            }
            let mut phases = std::collections::BTreeMap::<&str, Vec<u64>>::new();
            for line in BufReader::new(log).lines() {
                let line = line.unwrap();
                let Some((label, event)) = line.split_once(' ') else {
                    continue;
                };
                if !matches!(label, "NATIVE_REPLICA_DURABILITY" | "NATIVE_OWNERSHIP_PERSISTENCE" | "NATIVE_FRESH_SYNC" | "NATIVE_REPLICA_QUEUE" | "NATIVE_REPLICA_BATCH_ADMISSION" | "NATIVE_REPLICA_CREATE_DISPATCH" | "NATIVE_REPLICA_SOCKET_REPLY" | "NATIVE_RESERVATION_SYNC" | "NATIVE_READY_SYNC") {
                    continue;
                }
                let mut fields = event.split_whitespace();
                let volume = fields.next().unwrap().strip_prefix("volume=").unwrap().parse().unwrap();
                let chunk = fields.next().unwrap().strip_prefix("chunk=").unwrap().parse().unwrap();
                if tails.contains(&(volume, chunk)) {
                    eprintln!("{label}_TAIL corpus={corpus} node={} {event}", node.id);
                }
                if publication_offsets.is_some() {
                    let names: &[&str] = match label {
                        "NATIVE_REPLICA_DURABILITY" if fields.clone().any(|field| field == "success=true") =>
                            &["pre_apply_ns", "deferred_sync_ns"],
                        "NATIVE_REPLICA_QUEUE" => &["queued_ns", "batching_ns", "writer_wait_ns"],
                        "NATIVE_REPLICA_BATCH_ADMISSION" => &["batch_admission_ns"],
                        "NATIVE_REPLICA_CREATE_DISPATCH" => &["executor_queue_ns", "dispatch_to_reply_ns"],
                        "NATIVE_REPLICA_SOCKET_REPLY" => &["reply_handoff_ns", "reply_flush_ns"],
                        "NATIVE_RESERVATION_SYNC" => &["reservation_registry_wait_ns", "anchor_file_ns", "anchor_publish_ns"],
                        "NATIVE_READY_SYNC" => &["ready_registry_sync_ns", "ready_anchor_file_ns", "ready_anchor_publish_ns"],
                        "NATIVE_FRESH_SYNC" =>
                            &["reservation_ns", "files_ns", "directory_ns", "registry_wait_ns", "ready_lock_ns", "ready_ns", "ready_reacquire_ns", "ready_finish_ns"],
                        _ => &[],
                    };
                    for (name, value) in fields.filter_map(|field| field.split_once('=')) {
                        if let Some(&name) = names.iter().find(|&&expected| expected == name) {
                            phases.entry(name).or_default().push(value.parse().unwrap());
                        }
                    }
                }
            }
            for (phase, mut samples) in phases {
                samples.sort_unstable();
                let percentile = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1];
                let label = match phase {
                    "queued_ns" | "batching_ns" | "writer_wait_ns" => "NATIVE_REPLICA_QUEUE_PHASE",
                    "batch_admission_ns" => "NATIVE_REPLICA_BATCH_ADMISSION_PHASE",
                    "executor_queue_ns" | "dispatch_to_reply_ns" => "NATIVE_REPLICA_DISPATCH_PHASE",
                    "reply_handoff_ns" | "reply_flush_ns" => "NATIVE_REPLICA_SOCKET_REPLY_PHASE",
                    "reservation_registry_wait_ns" | "anchor_file_ns" | "anchor_publish_ns" =>
                        "NATIVE_RESERVATION_SYNC_PHASE",
                    "ready_registry_sync_ns" | "ready_anchor_file_ns" | "ready_anchor_publish_ns" =>
                        "NATIVE_READY_SYNC_PHASE",
                    "ready_reacquire_ns" | "ready_finish_ns" => "NATIVE_REPLICA_READY_FINISH_PHASE",
                    _ => "NATIVE_REPLICA_PHASE",
                };
                eprintln!(
                    "{label} corpus={corpus} node={} phase={phase} samples={} p50_ns={} p95_ns={}",
                    node.id, samples.len(), percentile(50), percentile(95),
                );
            }
        }
    }

    #[cfg(target_os = "linux")]
    pub(super) fn ownership_group_offsets(&self) -> Vec<u64> {
        self.data
            .iter()
            .map(|node| std::fs::metadata(node.root.join("process.stderr")).unwrap().len())
            .collect()
    }

    #[cfg(target_os = "linux")]
    pub(super) fn report_native_probe_locks(&self, offsets: &[u64], width: usize) {
        use std::io::{Seek, SeekFrom};

        assert_eq!(self.data.len(), offsets.len());
        let mut phases = std::collections::BTreeMap::<String, Vec<(u64, u64)>>::new();
        let mut dispatch = std::collections::BTreeMap::<String, Vec<(u64, u64)>>::new();
        for (node, &offset) in self.data.iter().zip(offsets) {
            let mut log = std::fs::File::open(node.root.join("process.stderr")).unwrap();
            assert!(log.metadata().unwrap().len() >= offset, "replica log was truncated");
            log.seek(SeekFrom::Start(offset)).unwrap();
            for line in BufReader::new(log).lines() {
                let line = line.unwrap();
                if let Some(fields) = line.strip_prefix("NATIVE_REPLICA_PROBE_DISPATCH phase=") {
                    let (phase, fields) = fields.split_once(" queue_ns=").unwrap();
                    let (queue, service) = fields.split_once(" service_ns=").unwrap();
                    dispatch.entry(phase.into()).or_default()
                        .push((queue.parse().unwrap(), service.parse().unwrap()));
                    continue;
                }
                let Some(fields) = line.strip_prefix("NATIVE_REPLICA_PROBE_LOCK phase=") else {
                    continue;
                };
                let (phase, fields) = fields.split_once(" lock_ns=").unwrap();
                let (lock, apply) = fields.split_once(" apply_ns=").unwrap();
                phases.entry(phase.into()).or_default()
                    .push((lock.parse().unwrap(), apply.parse().unwrap()));
            }
        }
        for (phase, samples) in &mut phases {
            samples.sort_unstable_by_key(|&(lock, apply)| lock + apply);
            let (lock, apply) = samples[(samples.len() * 99).div_ceil(100) - 1];
            eprintln!(
                "NATIVE_CONCURRENT_REPLICA_PROBE clients={width} phase={phase} samples={} p99_total_ns={} lock_ns={lock} apply_ns={apply}",
                samples.len(), lock + apply,
            );
        }
        for (phase, samples) in &mut dispatch {
            samples.sort_unstable_by_key(|&(queue, service)| queue + service);
            let (queue, service) = samples[(samples.len() * 99).div_ceil(100) - 1];
            eprintln!(
                "NATIVE_CONCURRENT_PROBE_DISPATCH clients={width} phase={phase} samples={} p99_total_ns={} queue_ns={queue} service_ns={service}",
                samples.len(), queue + service,
            );
        }
    }

    #[cfg(target_os = "linux")]
    pub(super) fn ownership_groups_since(
        &self,
        offsets: &[u64],
        width: usize,
    ) -> std::collections::BTreeMap<usize, usize> {
        use std::io::{BufRead, BufReader, Seek, SeekFrom};

        assert_eq!(self.data.len(), offsets.len());
        let mut groups = std::collections::BTreeMap::new();
        for (node, &offset) in self.data.iter().zip(offsets) {
            let mut log = std::fs::File::open(node.root.join("process.stderr")).unwrap();
            assert!(log.metadata().unwrap().len() >= offset, "replica log was truncated");
            log.seek(SeekFrom::Start(offset)).unwrap();
            for line in BufReader::new(log).lines() {
                let line = line.unwrap();
                if let Some(group) = line.strip_prefix("NATIVE_OWNERSHIP_GROUP ") {
                    *groups.entry(group.parse::<usize>().unwrap()).or_insert(0) += 1;
                }
                if let Some(fields) = line.strip_prefix("NATIVE_OWNERSHIP_HANDOFF ") {
                    eprintln!("NATIVE_CONCURRENT_OWNERSHIP_HANDOFF clients={width} node={} {fields}", node.id);
                }
                if let Some(fields) = line.strip_prefix("NATIVE_OWNERSHIP_PERSISTENCE ") {
                    eprintln!("NATIVE_CONCURRENT_OWNERSHIP_PERSISTENCE clients={width} node={} {fields}", node.id);
                }
            }
        }
        groups
    }
}
impl Drop for Cluster {
    fn drop(&mut self) {
        let trace_worker = std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_WORKER").is_some();
        let trace_checkpoints = std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_CHECKPOINTS").is_some();
        if std::thread::panicking() && (trace_worker || trace_checkpoints) {
            for node in self.meta.iter().chain(&self.data) {
                let Ok(log) = std::fs::read_to_string(node.root.join("process.stderr")) else {
                    continue;
                };
                let recent: Vec<_> = log
                    .lines()
                    .rev()
                    .filter(|event| !event.starts_with("NATIVE_CHECKPOINT "))
                    .take(16)
                    .collect();
                let checkpoints: Vec<_> = log
                    .lines()
                    .rev()
                    .filter(|event| event.starts_with("NATIVE_CHECKPOINT "))
                    .take(16)
                    .collect();
                for event in recent
                    .into_iter()
                    .rev()
                    .chain(checkpoints.into_iter().rev())
                {
                    let _ = writeln!(
                        std::io::stderr(),
                        "NATIVE_FAILURE role={} node={} {event}",
                        node.role,
                        node.id
                    );
                }
            }
        }
        self.meta.clear();
        self.proxies.clear();
        self.data.clear();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[cfg(target_os = "linux")]
pub(super) fn cluster_write_bytes(cluster: &Cluster) -> (u64, u64) {
    let sum = |nodes: &[ServerProcess]| {
        nodes.iter().map(|node| {
            std::fs::read_to_string(format!("/proc/{}/io", node.child.id()))
                .unwrap()
                .lines()
                .find_map(|line| line.strip_prefix("write_bytes:"))
                .expect("Linux process I/O accounting is incomplete")
                .trim()
                .parse::<u64>()
                .unwrap()
        }).sum()
    };
    (sum(&cluster.data), sum(&cluster.meta))
}

#[test]
#[ignore = "release-mode publication benchmark with six journal-backed processes"]
fn measure_native_publication_at_growing_catalogs() {
    const SAMPLES: usize = 256;
    let paired = std::env::var_os("MATRIXOBJECT_NATIVE_PAIRED_PUBLICATION").is_some();
    let trace_checkpoints = std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_CHECKPOINTS").is_some();
    let mut traced_publications = Vec::new();
    #[cfg(target_os = "linux")]
    let measure_allocations = std::env::var_os("MATRIXOBJECT_NATIVE_MEASURE_ALLOCATIONS").is_some();
    let cluster = Cluster::new();
    let mut client = cluster.client();
    let body = [71; 4096];
    let mut count = 0usize;
    let catalogs: &[usize] = if std::env::var_os("MATRIXOBJECT_NATIVE_EXTENDED_CATALOG").is_some() {
        &[128, 1024, 4096, 8192]
    } else {
        &[128, 1024, 4096]
    };
    for &corpus in catalogs {
        let mut modes: [[Vec<u128>; 10]; 2] =
            std::array::from_fn(|_| std::array::from_fn(|_| Vec::with_capacity(SAMPLES)));
        #[cfg(target_os = "linux")]
        let mut writes = [(0, 0); 2];
        #[cfg(target_os = "linux")]
        let mut allocations = [(0, 0); 2];
        while count < corpus + SAMPLES {
            #[cfg(target_os = "linux")]
            let before = (count >= corpus).then(|| cluster_write_bytes(&cluster));
            let mode = usize::from(paired && count >= corpus && (count - corpus) % 2 == 1);
            let key = format!("sealed-object-{count:08}");
            let attempt = (count as u128 + 1).to_le_bytes();
            let mut nonce = [0; 32];
            nonce[..16].copy_from_slice(&attempt);
            let start = Instant::now();
            let trace_start = (trace_checkpoints && count >= corpus)
                .then(crate::cluster::consensus_checkpoint::checkpoint_clock_ns);
            let mut stage = client.begin("bucket", &key, "writer", nonce, body.len() as u64, None, 120_000).unwrap();
            let begun = Instant::now();
            let owned = client.allocate(&mut stage, "native-group", body.len() as u64).unwrap();
            let allocated = Instant::now();
            #[cfg(target_os = "linux")]
            if measure_allocations && count >= corpus {
                allocation_measurement::start();
            }
            let [connect, initialize, capability, append] = client
                .measure_sealed_chunk_write(&stage, &owned, &body, attempt, mode == 0, None)
                .unwrap();
            #[cfg(target_os = "linux")]
            if measure_allocations && count >= corpus {
                let (calls, bytes) = allocation_measurement::finish();
                allocations[mode].0 += calls;
                allocations[mode].1 += bytes;
            }
            let written = Instant::now();
            let published = client.publish(&stage, false).unwrap();
            let finished = Instant::now();
            if let Some(start_ns) = trace_start {
                traced_publications.push((
                    count,
                    start_ns,
                    crate::cluster::consensus_checkpoint::checkpoint_clock_ns(),
                    (finished - start).as_nanos(),
                ));
            }
            #[cfg(target_os = "linux")]
            if let Some(before) = before {
                let after = cluster_write_bytes(&cluster);
                writes[mode].0 += after.0 - before.0;
                writes[mode].1 += after.1 - before.1;
            }
            assert_eq!(published.manifest.length, body.len() as u64);
            assert_eq!(published.manifest.extents.len(), 1);
            if count >= corpus {
                let timings = [
                    begun - start, allocated - begun, written - allocated,
                    finished - written, finished - start, connect, initialize, capability, append,
                ];
                for (samples, elapsed) in modes[mode].iter_mut().zip(timings) {
                    samples.push(elapsed.as_nanos());
                }
            }
            count += 1;
            if count % 256 == 0 {
                eprintln!("NATIVE_PUBLICATION_PROGRESS objects={count}");
            }
        }
        for index in corpus..corpus + SAMPLES {
            let key = format!("sealed-object-{index:08}");
            let start = Instant::now();
            let pin = client.pin("bucket", &key, 120_000).unwrap();
            let read = client.read_range(&pin, 0, body.len()).unwrap();
            client.close_pin(&pin).unwrap();
            let mode = usize::from(paired && (index - corpus) % 2 == 1);
            modes[mode][9].push(start.elapsed().as_nanos());
            assert_eq!(read, body);
        }
        for (mode, samples) in modes.into_iter().enumerate().take(if paired { 2 } else { 1 }) {
            let mode_name = if mode == 0 { "one_flush" } else { "separate" };
            let expected = if paired { SAMPLES / 2 } else { SAMPLES };
            #[cfg(target_os = "linux")]
            if measure_allocations {
                eprintln!("NATIVE_PUBLICATION_ALLOCATIONS corpus={corpus} mode={mode_name} samples={expected} calls={} requested_bytes={}",
                    allocations[mode].0, allocations[mode].1);
            }
            #[cfg(target_os = "linux")]
            eprintln!("NATIVE_PUBLICATION_IO corpus={corpus} mode={mode_name} data_write_bytes={} metadata_write_bytes={} logical_bytes={}",
                writes[mode].0, writes[mode].1, expected * body.len());
            for (phase, mut samples) in [
                "begin", "allocate", "write", "seal_and_publish", "total",
                "write_route_and_connect", "write_initialize", "write_capability", "write_append",
                "pin_read_close",
            ].into_iter().zip(samples) {
                assert_eq!(samples.len(), expected);
                samples.sort_unstable();
                let percentile = |p: usize| samples[(expected * p).div_ceil(100) - 1];
                eprintln!("NATIVE_PUBLICATION_CORPUS corpus={corpus} mode={mode_name} phase={phase} samples={expected} p50_ns={} p95_ns={} p99_ns={} max_ns={}",
                    percentile(50), percentile(95), percentile(99), samples[expected - 1]);
            }
        }
    }
    if trace_checkpoints {
        for node in cluster.meta.iter().chain(&cluster.data) {
            let log = std::fs::read_to_string(node.root.join("process.stderr")).unwrap();
            for event in log.lines().filter_map(|line| line.strip_prefix("NATIVE_CHECKPOINT ")) {
                let fields: Vec<_> = event.split_ascii_whitespace().collect();
                let start: u128 = fields[3].parse().unwrap();
                let end: u128 = fields[4].parse().unwrap();
                let overlap: Vec<_> = traced_publications.iter()
                    .filter(|&&(_, from, to, _)| from < end && start < to)
                    .map(|&(object, _, _, duration)| (object, duration))
                    .collect();
                eprintln!("NATIVE_CHECKPOINT_OVERLAP node={} event={event} elapsed_ns={} object_and_publication_ns={overlap:?}",
                    node.id, end.saturating_sub(start));
            }
        }
    }
}

#[test]
#[ignore = "release-mode publication benchmark with two independent six-process clusters"]
fn measure_native_publication_at_interleaved_catalogs() {
    let compare_placement = std::env::var_os("MATRIXOBJECT_NATIVE_COMPARE_PLACEMENT").is_some();
    let large_corpus = std::env::var("MATRIXOBJECT_NATIVE_TEST_LARGE_CORPUS")
        .map(|value| value.parse().unwrap())
        .unwrap_or(8192);
    let sizes = [128, large_corpus];
    const PAIRS: usize = 256;
    const BODY_BYTES: usize = 4096;
    let trace_worker = std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_WORKER").is_some();
    let trace_checkpoints = std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_CHECKPOINTS").is_some();
    let force_overlap = std::env::var_os("MATRIXOBJECT_NATIVE_FORCE_CHECKPOINT_OVERLAP").is_some();
    if force_overlap {
        assert!(trace_checkpoints, "forced checkpoint coverage requires checkpoint tracing");
        assert!(
            std::env::var("MATRIXOBJECT_NATIVE_PROCESS_CHECKPOINT_BYTES")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .is_some_and(|value| (1024..=16384).contains(&value)),
            "forced checkpoint coverage requires a 1–16 KiB checkpoint interval"
        );
    }
    let trace_samples = trace_worker || trace_checkpoints;
    const PHASES: [&str; 12] = [
        "total", "begin", "allocate", "write", "publish",
        "publish_route", "publish_verify", "publish_commit",
        "allocate_route", "allocate_connect", "allocate_probe", "allocate_commit",
    ];
    let alloc_snapshot = || {
        #[cfg(target_os = "linux")]
        { allocation_measurement::snapshot() }
        #[cfg(not(target_os = "linux"))]
        { (0u64, 0u64) }
    };
    let publish = |client: &mut NativeObjectClient,
                   index: usize,
                   separate: bool,
                   trace_write: bool,
                   automatic: bool| {
        let body = [71; BODY_BYTES];
        let key = format!("paired-object-{index:08}");
        let attempt = (index as u128 + 1).to_le_bytes();
        let mut nonce = [0; 32];
        nonce[..16].copy_from_slice(&attempt);
        let start = Instant::now();
        let mut stage = client.begin("bucket", &key, "writer", nonce, body.len() as u64, None, 120_000).unwrap();
        let begun = Instant::now();
        let begin_alloc = alloc_snapshot();
        let (owned, [allocate_route, allocate_connect, allocate_probe, allocate_commit]) =
            if trace_write {
                client.measure_allocate(
                    &mut stage,
                    (!automatic).then_some("native-group"),
                    BODY_BYTES as u64,
                ).unwrap()
            } else {
                let owned = if automatic {
                    client.allocate_placed(&mut stage, BODY_BYTES as u64).unwrap()
                } else {
                    client.allocate(&mut stage, "native-group", BODY_BYTES as u64).unwrap()
                };
                (owned, [Duration::ZERO; 4])
            };
        let writing = Instant::now();
        let allocate_alloc = alloc_snapshot();
        let mut write_timings = [Duration::ZERO; 4];
        if trace_write {
            write_timings = client
                .measure_sealed_chunk_write(&stage, &owned, &body, attempt, !separate, None)
                .unwrap();
        } else if separate {
            client.write_chunk(&stage, &owned, &body, attempt).unwrap();
        } else {
            client.write_sealed_chunk(&stage, &owned, &body, attempt)
                .unwrap_or_else(|error| panic!("sealed write failed for object {index}: {error:?}"));
        }
        let written = Instant::now();
        let write_alloc = alloc_snapshot();
        let (published, [route, verify, commit]) = client
            .measure_publish(&stage)
            .unwrap_or_else(|error| panic!("publication failed for object {index}: {error:?}"));
        let finished = Instant::now();
        assert_eq!(published.manifest.length, body.len() as u64);
        assert_eq!(published.manifest.extents.len(), 1);
        let timings = [finished - start, begun - start, writing - begun, written - writing,
            finished - written, route, verify, commit,
            allocate_route, allocate_connect, allocate_probe, allocate_commit]
            .map(|duration| duration.as_nanos() as i128);
        (timings, [begin_alloc, allocate_alloc, write_alloc], write_timings)
    };

    let prefill_timeout = Cluster::benchmark_prefill_timeout();
    if let Some(timeout) = prefill_timeout {
        eprintln!("NATIVE_INTERLEAVED_PREFILL_TIMEOUT ms={}", timeout.as_millis());
    }
    let large = Cluster::new();
    let mut large_client = large.benchmark_client_with_replica_timeout(prefill_timeout);
    if compare_placement {
        large.report_placement_ready();
    }
    for index in 0..sizes[1] {
        publish(&mut large_client, index, false, false, false);
        if (index + 1) % 1024 == 0 {
            eprintln!("NATIVE_INTERLEAVED_PREFILL objects={}", index + 1);
        }
    }
    let small = Cluster::new();
    let mut small_client = small.benchmark_client_with_replica_timeout(prefill_timeout);
    if compare_placement {
        small.report_placement_ready();
    }
    for index in 0..sizes[0] {
        publish(&mut small_client, index, false, false, false);
    }
    if prefill_timeout.is_some() {
        // Measure with the usual replica deadline even if the untimed prefill needed more time.
        small_client = small.client();
        large_client = large.client();
    }
    if force_overlap {
        for node in small.meta.iter().chain(&large.meta) {
            std::fs::write(node.root.join("benchmark-checkpoints"), []).unwrap();
        }
    }
    let clients = [&mut small_client, &mut large_client];
    let mut samples = [[[0; PAIRS]; PHASES.len()]; 3];
    let mut wall_spans = [[(0, 0); PAIRS]; 2];
    let mut write_samples = [[[Duration::ZERO; 4]; PAIRS]; 2];
    #[cfg(target_os = "linux")]
    let block_sample = crate::cluster::benchmark_block_io::BlockWriteSample::start(&small.root);
    #[cfg(target_os = "linux")]
    if let Some(sample) = &block_sample {
        sample.assert_same_device(&large.root);
    }
    let sample_start = trace_checkpoints.then(crate::cluster::consensus_checkpoint::checkpoint_clock_ns);
    #[cfg(target_os = "linux")]
    let writes_before = [&small, &large].map(cluster_write_bytes);
    #[cfg(target_os = "linux")]
    let mut allocations = [(0, 0); 2];
    #[cfg(target_os = "linux")]
    let mut phase_allocations = [[(0, 0); 4]; 2];
    let separate = std::env::var_os("MATRIXOBJECT_NATIVE_SEPARATE_PUBLICATION").is_some();
    let mut placement_allocations = [[(0, 0); 2]; 2];
    for pair in 0..PAIRS {
        // Use the same path in both clusters and balance both paths across cluster order.
        let automatic = compare_placement && pair % 4 >= 2;
        for cohort in [pair % 2, 1 - pair % 2] {
            if trace_samples {
                wall_spans[cohort][pair].0 = crate::cluster::consensus_checkpoint::checkpoint_clock_ns();
            }
            #[cfg(target_os = "linux")]
            allocation_measurement::start();
            let (timings, _allocation_boundaries, write_timings) =
                publish(clients[cohort], sizes[cohort] + pair, separate, trace_samples, automatic);
            if trace_samples {
                write_samples[cohort][pair] = write_timings;
                wall_spans[cohort][pair].1 = crate::cluster::consensus_checkpoint::checkpoint_clock_ns();
            }
            #[cfg(target_os = "linux")]
            {
                let (calls, requested) = allocation_measurement::finish();
                allocations[cohort].0 += calls;
                allocations[cohort].1 += requested;
                let [begin, allocate, write] = _allocation_boundaries;
                let mut previous = (0, 0);
                for (total, current) in phase_allocations[cohort]
                    .iter_mut()
                    .zip([begin, allocate, write, (calls, requested)])
                {
                    total.0 += current.0 - previous.0;
                    total.1 += current.1 - previous.1;
                    previous = current;
                }
            }
            if compare_placement {
                let [begin, allocate, _] = _allocation_boundaries;
                let costs = &mut placement_allocations[cohort][usize::from(automatic)];
                costs.0 += allocate.0 - begin.0;
                costs.1 += allocate.1 - begin.1;
            }
            for (phase, elapsed) in timings.into_iter().enumerate() {
                samples[cohort][phase][pair] = elapsed;
            }
        }
        for phase in 0..PHASES.len() {
            samples[2][phase][pair] = samples[1][phase][pair] - samples[0][phase][pair];
        }
    }
    let sample_end = trace_checkpoints.then(crate::cluster::consensus_checkpoint::checkpoint_clock_ns);
    #[cfg(target_os = "linux")]
    if let Some(sample) = block_sample {
        let sectors = sample.written_sectors();
        let written = sectors.checked_mul(512).expect("block device write count overflow");
        eprintln!(
            "NATIVE_INTERLEAVED_BLOCK samples={} sectors_written={sectors} device_write_bytes={written} logical_bytes={}",
            2 * PAIRS, 2 * PAIRS * BODY_BYTES,
        );
    }
    if compare_placement {
        for (cohort, corpus) in sizes.into_iter().enumerate() {
            for (mode, name) in ["explicit", "automatic"].into_iter().enumerate() {
                let (calls, requested) = placement_allocations[cohort][mode];
                for phase in [0, 2] {
                    let mut times: Vec<_> = samples[cohort][phase]
                        .iter()
                        .enumerate()
                        .filter(|(pair, _)| pair % 4 / 2 == mode)
                        .map(|(_, &elapsed)| elapsed)
                        .collect();
                    times.sort_unstable();
                    let count = times.len();
                    assert_eq!(count, PAIRS / 2);
                    let percentile = |p: usize| times[(count * p).div_ceil(100) - 1];
                    eprintln!(
                        "NATIVE_PLACEMENT_COST corpus={corpus} mode={name} phase={} samples={count} p50_ns={} p95_ns={} p99_ns={} allocation_phase_calls={calls} allocation_phase_requested={requested}",
                        PHASES[phase], percentile(50), percentile(95), percentile(99),
                    );
                }
            }
        }
    }
    #[cfg(target_os = "linux")]
    for (cohort, cluster) in [&small, &large].into_iter().enumerate() {
        let (data, metadata) = cluster_write_bytes(cluster);
        let (data_before, metadata_before) = writes_before[cohort];
        let (calls, bytes) = allocations[cohort];
        eprintln!("NATIVE_INTERLEAVED_COST corpus={} samples={PAIRS} allocation_calls={calls} allocation_bytes={bytes} data_write_bytes={} metadata_write_bytes={} logical_bytes={}",
            sizes[cohort], data - data_before, metadata - metadata_before, PAIRS * BODY_BYTES);
        for (phase, (calls, requested)) in PHASES[1..5].iter().zip(phase_allocations[cohort]) {
            eprintln!("NATIVE_INTERLEAVED_ALLOC corpus={} phase={phase} samples={PAIRS} calls={calls} requested={requested}", sizes[cohort]);
        }
    }
    for (cohort, (corpus, by_phase)) in sizes.into_iter().zip(&samples[..2]).enumerate() {
        let mut slowest: [usize; PAIRS] = std::array::from_fn(|index| index);
        slowest.sort_unstable_by_key(|&pair| std::cmp::Reverse(by_phase[0][pair]));
        for &pair in &slowest[..5] {
            let [total, begin, allocate, write, publish, route, verify, commit,
                allocate_route, allocate_connect, allocate_probe, allocate_commit] =
                by_phase.map(|times| times[pair]);
            eprintln!("NATIVE_INTERLEAVED_TAIL corpus={corpus} pair={pair} total_ns={total} begin_ns={begin} allocate_ns={allocate} write_ns={write} publish_ns={publish} publish_route_ns={route} publish_verify_ns={verify} publish_commit_ns={commit}");
            if trace_samples {
                eprintln!("NATIVE_INTERLEAVED_ALLOCATE_TAIL corpus={corpus} pair={pair} route_ns={allocate_route} connect_ns={allocate_connect} probe_ns={allocate_probe} commit_ns={allocate_commit}");
            }
            if trace_samples {
                let (start, end) = wall_spans[cohort][pair];
                eprintln!("NATIVE_INTERLEAVED_TAIL_SPAN corpus={corpus} pair={pair} start_ns={start} end_ns={end}");
                let [connect, initialize, capability, storage] =
                    write_samples[cohort][pair].map(|duration| duration.as_nanos());
                eprintln!("NATIVE_INTERLEAVED_WRITE_TAIL corpus={corpus} pair={pair} connect_ns={connect} initialize_ns={initialize} capability_ns={capability} storage_ns={storage}");
            }
        }
    }
    let labels = [sizes[0].to_string(), sizes[1].to_string(), format!("{}_minus_{}", sizes[1], sizes[0])];
    for (cohort, by_phase) in labels.into_iter().zip(samples) {
        for (phase, mut times) in PHASES.into_iter().zip(by_phase) {
            if !trace_samples && phase.starts_with("allocate_") {
                continue;
            }
            times.sort_unstable();
            let percentile = |p: usize| times[(PAIRS * p).div_ceil(100) - 1];
            eprintln!("NATIVE_INTERLEAVED cohort={cohort} phase={phase} samples={PAIRS} p50_ns={} p95_ns={} p99_ns={} max_ns={}",
                percentile(50), percentile(95), percentile(99), times[PAIRS - 1]);
        }
    }
    if trace_samples {
        for (cohort, cluster) in [&small, &large].into_iter().enumerate() {
            let corpus = sizes[cohort];
            let phases = ["snapshot", "prepare", "install"];
            let mut phase_overlaps = [[false; PAIRS]; 3];
            let mut payloads = 0u64;
            let mut payload_volume = 0u64;
            for node in &cluster.meta {
                let log = std::fs::read_to_string(node.root.join("process.stderr")).unwrap();
                for line in log.lines() {
                    if trace_worker && line.starts_with("NATIVE_WORKER_STALL ") {
                        eprintln!("NATIVE_INTERLEAVED_VOTER corpus={corpus} node={} {line}", node.id);
                    }
                    if let (Some(start), Some(end), Some(payload)) =
                        (sample_start, sample_end, line.strip_prefix("NATIVE_CHECKPOINT_PAYLOAD 1 "))
                    {
                        let (length, completed) = payload.split_once(' ').unwrap();
                        let completed: u128 = completed.parse().unwrap();
                        if (start..=end).contains(&completed) {
                            payloads += 1;
                            payload_volume += length.parse::<u64>().unwrap();
                        }
                    }
                    if let Some(event) = line.strip_prefix("NATIVE_CHECKPOINT ") {
                        let mut fields = event.split_ascii_whitespace().skip(2);
                        let phase = fields.next().unwrap();
                        let phase_index = phases.iter().position(|name| *name == phase).unwrap();
                        let start: u128 = fields.next().unwrap().parse().unwrap();
                        let end: u128 = fields.next().unwrap().parse().unwrap();
                        for (overlapped, &(from, to)) in
                            phase_overlaps[phase_index].iter_mut().zip(&wall_spans[cohort])
                        {
                            *overlapped |= from < end && start < to;
                        }
                    }
                }
            }
            if trace_checkpoints {
                eprintln!("NATIVE_INTERLEAVED_CHECKPOINT_PAYLOAD corpus={corpus} completed={payloads} payload_B={payload_volume}");
                for (phase, hits) in phases.into_iter().zip(&phase_overlaps) {
                    let count = hits.iter().filter(|&&hit| hit).count();
                    eprintln!("NATIVE_INTERLEAVED_CHECKPOINT_PHASE corpus={corpus} phase={phase} overlap_samples={count}");
                }
                let overlapped: [bool; PAIRS] =
                    std::array::from_fn(|pair| phase_overlaps.iter().any(|hits| hits[pair]));
                if force_overlap {
                    let count = overlapped.iter().filter(|&&overlap| overlap).count();
                    assert!(
                        (8..=PAIRS - 8).contains(&count),
                        "corpus {corpus} needs at least eight samples in both checkpoint conditions, found {count} overlaps"
                    );
                }
                for checkpoint_overlap in [false, true] {
                    let mut times: Vec<_> = samples[cohort][0]
                        .into_iter()
                        .zip(overlapped)
                        .filter_map(|(elapsed, overlap)| {
                            (overlap == checkpoint_overlap).then_some(elapsed)
                        })
                        .collect();
                    let count = times.len();
                    if count == 0 {
                        eprintln!("NATIVE_INTERLEAVED_CHECKPOINT corpus={corpus} overlap={checkpoint_overlap} samples=0");
                        continue;
                    }
                    times.sort_unstable();
                    let percentile = |p: usize| times[(count * p).div_ceil(100) - 1];
                    eprintln!(
                        "NATIVE_INTERLEAVED_CHECKPOINT corpus={corpus} overlap={checkpoint_overlap} samples={count} p50_ns={} p95_ns={} p99_ns={} max_ns={}",
                        percentile(50), percentile(95), percentile(99), times[count - 1]
                    );
                }
            }
        }
    }
}

#[test]
#[ignore = "six-process metadata checkpoint and failover acceptance"]
fn native_checkpoint_recovers_pins_and_stages_across_leader_failover() {
    use crate::cluster::native_object_commands::{NativeObjectRead, NativeObjectRequest};

    assert!(std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_CHECKPOINTS").is_some());
    assert!(std::env::var_os("MATRIXOBJECT_NATIVE_FORCE_CHECKPOINT_OVERLAP").is_some());
    let mut cluster = Cluster::new();
    let endpoints: Vec<_> = cluster.meta.iter().map(|node| node.address.clone()).collect();
    let leader = || {
        let mut meta = RemoteMetaClient::connect_raft_catalog(
            &endpoints, 71, &MetaClientOptions::default(),
        ).unwrap();
        meta.native_object(NativeObjectRequest::query(NativeObjectRead {
            kind: 4,
            ..Default::default()
        })).unwrap();
        endpoints.iter().position(|address| address == meta.endpoint()).unwrap()
    };
    let mut client = cluster.client();
    let mut published = client.begin("bucket", "checkpoint-visible", "writer", [1; 32], 4, None, 120_000).unwrap();
    let chunk = client.allocate(&mut published, "native-group", 4).unwrap();
    client.write_sealed_chunk(&published, &chunk, b"base", [1; 16]).unwrap();
    client.publish(&published, false).unwrap();
    let pin = client.pin("bucket", "checkpoint-visible", 120_000).unwrap();
    let pending = client.begin("bucket", "checkpoint-pending", "writer", [2; 32], 4, None, 120_000).unwrap();
    let installed = |node: &ServerProcess| {
        std::fs::read_to_string(node.root.join("process.stderr")).unwrap()
            .lines()
            .filter_map(|line| line.strip_prefix("NATIVE_CHECKPOINT_INSTALLED 1 "))
            .filter_map(|index| index.parse::<u64>().ok())
            .max()
            .unwrap_or_default()
    };
    let prior = cluster.meta.iter().map(installed).max().unwrap();
    for node in &cluster.meta {
        std::fs::write(node.root.join("benchmark-checkpoints"), []).unwrap();
    }
    for id in 3u8..35 {
        let key = format!("checkpoint-trigger-{id}");
        client.begin("bucket", &key, "writer", [id; 32], 4, None, 120_000).unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    while !cluster.meta.iter().all(|node| installed(node) > prior) {
        assert!(Instant::now() < deadline, "metadata voters did not install a new checkpoint");
        std::thread::sleep(Duration::from_millis(20));
    }

    let original = leader();
    cluster.meta[original].halt();
    let mut client = cluster.client();
    let replacement = leader();
    assert_ne!(replacement, original);
    assert_eq!(client.read_range(&pin, 0, 4).unwrap(), b"base");
    let mut recovered = client.recover_stage("bucket", "checkpoint-pending", "writer", [2; 32]).unwrap();
    assert_eq!(recovered.revision, pending.revision);
    let chunk = client.allocate(&mut recovered, "native-group", 4).unwrap();
    client.write_sealed_chunk(&recovered, &chunk, b"next", [2; 16]).unwrap();
    client.publish(&recovered, false).unwrap();

    cluster.meta[original].restart();
    cluster.meta[replacement].halt();
    let mut client = cluster.client();
    assert_eq!(client.read_range(&pin, 0, 4).unwrap(), b"base");
    let next = client.pin("bucket", "checkpoint-pending", 120_000).unwrap();
    assert_eq!(client.read_range(&next, 0, 4).unwrap(), b"next");
    client.close_pin(&next).unwrap();
    client.close_pin(&pin).unwrap();
}

#[test]
#[ignore = "requires native partial replacement capability in the process fixture"]
fn native_partial_replacement_publishes_only_changed_chunks() {
    use crate::cluster::meta_message::MetaRequest;
    use crate::native_object_outcome::native_operation::Operation;
    use std::io::Read;
    use std::net::{TcpListener, TcpStream};

    assert!(std::env::var_os("MATRIXOBJECT_TEST_NATIVE_PARTIAL_REPLACEMENT").is_some());
    let mut cluster = Cluster::new();
    let mut client = cluster.client();
    let mut stage = client.begin("bucket", "partial-object", "writer", [1; 32], 12, None, 120_000).unwrap();
    for (index, part) in [b"left", b"prev", b"last"].into_iter().enumerate() {
        let chunk = client.allocate(&mut stage, "native-group", 4).unwrap();
        client.write_sealed_chunk(&stage, &chunk, part, [index as u8 + 1; 16]).unwrap();
    }
    let before = client.publish(&stage, false).unwrap();
    let old = client.pin("bucket", "partial-object", 120_000).unwrap();
    let mut stage = client.begin_partial_replacement(&before.manifest, 4..8, "writer", [2; 32], 120_000).unwrap();
    let chunk = client.allocate(&mut stage, "native-group", 4).unwrap();
    client.write_sealed_chunk(&stage, &chunk, b"next", [4; 16]).unwrap();
    let stage = client.recover_stage("bucket", "partial-object", "writer", [2; 32]).unwrap();
    assert!(matches!(
        client.confirm_partial_replacement(&stage, &before.manifest),
        Err(crate::cluster::native_object_client::NativeObjectError::Unknown(_))
    ));
    assert!(matches!(
        client.confirm_partial_publication_receipt(&stage),
        Err(NativeObjectError::Unknown(_))
    ));
    let endpoints: Vec<_> = cluster.meta.iter().map(|node| node.address.clone()).collect();
    let mut leader = RemoteMetaClient::connect_raft_catalog(&endpoints, 71, &MetaClientOptions::default()).unwrap();
    leader.native_object(crate::cluster::native_object_commands::NativeObjectRequest::query(
        crate::cluster::native_object_commands::NativeObjectRead { kind: 4, ..Default::default() },
    )).unwrap();
    let target = leader.endpoint().to_owned();
    let original = endpoints.iter().position(|endpoint| *endpoint == target).unwrap();
    drop(leader);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy_address = listener.local_addr().unwrap().to_string();
    let proxy = std::thread::spawn(move || {
        let (mut client, _) = listener.accept().unwrap();
        let mut leader = TcpStream::connect(target).unwrap();
        for socket in [&client, &leader] {
            socket.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            socket.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
        }
        let read = |stream: &mut TcpStream| {
            let mut header = [0; crate::cluster::wire::HEADER_BYTES];
            stream.read_exact(&mut header).unwrap();
            let length = u32::from_be_bytes(header[2..].try_into().unwrap()) as usize;
            assert!(length <= 1 << 20);
            let mut frame = header.to_vec();
            frame.resize(header.len() + length, 0);
            stream.read_exact(&mut frame[header.len()..]).unwrap();
            frame
        };
        loop {
            let request = read(&mut client);
            leader.write_all(&request).unwrap();
            let response = read(&mut leader);
            if request[1] == crate::cluster::MetaRequestCode::NativeObject as u8
                && matches!(
                    MetaRequest::decode(crate::cluster::MetaRequestCode::NativeObject,
                        &request[crate::cluster::wire::HEADER_BYTES..]).unwrap(),
                    MetaRequest::NativeObject(command) if matches!(command.operation, Some(Operation::Publish(_)))
                )
            {
                assert_eq!(response[1], crate::cluster::StatusCode::Ok as u8);
                break;
            }
            client.write_all(&response).unwrap();
        }
    });
    let mut uncertain = NativeObjectClient::new(
        RemoteMetaClient::connect(&proxy_address, &MetaClientOptions::default()).unwrap(),
        ReplicaClientOptions::default(),
    );
    assert!(matches!(
        uncertain.publish_partial_replacement(&stage, &before.manifest),
        Err(NativeObjectError::Unknown(_))
    ));
    proxy.join().unwrap();
    cluster.meta[original].halt();
    let mut client = cluster.client();
    let mut verifier = cluster.client();
    let after = verifier.confirm_partial_replacement(&stage, &before.manifest).unwrap();
    assert_eq!(before.manifest.extents[0], after.extents[0]);
    assert_eq!(before.manifest.extents[2], after.extents[2]);
    assert_ne!(before.manifest.extents[1], after.extents[1]);
    assert_eq!(client.read_range(&old, 0, 12).unwrap(), b"leftprevlast");
    let current = client.pin("bucket", "partial-object", 120_000).unwrap();
    assert_eq!(client.read_range(&current, 0, 12).unwrap(), b"leftnextlast");
    let mut overwrite = client.begin_sealed_overwrite(&current, 3, 4, "writer", [3; 32], 120_000).unwrap();
    client.write_sealed_overwrite(&current, &mut overwrite, 3, b"1234", "native-group").unwrap();
    let mut overwrite = client.recover_stage("bucket", "partial-object", "writer", [3; 32]).unwrap();
    client.write_sealed_overwrite(&current, &mut overwrite, 3, b"1234", "native-group").unwrap();
    let changed = client.publish_partial_replacement(&overwrite, &current.manifest).unwrap();
    assert!(matches!(
        verifier.confirm_partial_replacement(&stage, &before.manifest),
        Err(crate::cluster::native_object_client::NativeObjectError::Unknown(_))
    ));
    let (generation, position) = verifier.confirm_partial_publication_receipt(&stage).unwrap();
    assert_eq!(generation, after.generation);
    assert!(position > 0);
    let (new_generation, new_position) = verifier.confirm_partial_publication_receipt(&overwrite).unwrap();
    assert_eq!(new_generation, changed.manifest.generation);
    assert!(new_position > position);
    assert_eq!(changed.manifest.extents[2], current.manifest.extents[2]);
    let latest = client.pin("bucket", "partial-object", 120_000).unwrap();
    assert_eq!(client.read_range(&latest, 0, 12).unwrap(), b"lef1234tlast");
    assert_eq!(client.read_range(&current, 0, 12).unwrap(), b"leftnextlast");
    client.close_pin(&latest).unwrap();
    client.close_pin(&old).unwrap();
    client.close_pin(&current).unwrap();

    for node in &mut cluster.meta {
        node.halt();
    }
    for node in &mut cluster.meta {
        node.restart();
    }
    let mut restarted = cluster.client();
    assert_eq!(restarted.confirm_partial_publication_receipt(&stage).unwrap(), (generation, position));
}

#[test]
#[cfg(target_os = "linux")]
#[ignore = "release-mode comparison of full and partial sealed object replacement"]
fn measure_native_partial_replacement() {
    assert!(std::env::var_os("MATRIXOBJECT_TEST_NATIVE_PARTIAL_REPLACEMENT").is_some());
    const PAIRS: usize = 24;
    const CHUNKS: usize = 8;
    const CHUNK_SIZE: usize = 16 * 1024;
    const PATCH: usize = 3;
    let base = [11; CHUNK_SIZE];
    let changed = [22; CHUNK_SIZE];
    let cluster = Cluster::new();
    let mut client = cluster.client();
    let mut samples = [[Duration::ZERO; PAIRS]; 2];
    let mut totals = [[0u64; 4]; 2];
    let write = |client: &mut NativeObjectClient, stage: &mut _, part: &[u8], index: usize| {
        let chunk = client.allocate(stage, "native-group", CHUNK_SIZE as u64).unwrap();
        client.write_sealed_chunk(stage, &chunk, part, [index as u8 + 1; 16]).unwrap();
    };
    for pair in 0..PAIRS {
        let originals = [0, 1].map(|mode| {
            let key = format!("replacement-{pair:03}-{mode}");
            let mut stage = client.begin("bucket", &key, "writer", [1; 32],
                (CHUNKS * CHUNK_SIZE) as u64, None, 120_000).unwrap();
            for index in 0..CHUNKS {
                write(&mut client, &mut stage, &base, index);
            }
            client.publish(&stage, false).unwrap().manifest
        });
        for mode in [pair % 2, 1 - pair % 2] {
            let original = &originals[mode];
            let range = (PATCH * CHUNK_SIZE) as u64..((PATCH + 1) * CHUNK_SIZE) as u64;
            let before = cluster_write_bytes(&cluster);
            allocation_measurement::start();
            let begin = Instant::now();
            let published = if mode == 0 {
                let mut stage = client.begin(&original.bucket, &original.key, "writer", [2; 32],
                    original.length, Some(original), 120_000).unwrap();
                for index in 0..CHUNKS {
                    let part = if index == PATCH { &changed } else { &base };
                    write(&mut client, &mut stage, part, index);
                }
                client.publish(&stage, false).unwrap()
            } else {
                let mut stage = client.begin_partial_replacement(original, range.clone(), "writer",
                    [2; 32], 120_000).unwrap();
                write(&mut client, &mut stage, &changed, PATCH);
                client.publish_partial_replacement(&stage, original).unwrap()
            };
            samples[mode][pair] = begin.elapsed();
            let (calls, allocated) = allocation_measurement::finish();
            let after = cluster_write_bytes(&cluster);
            totals[mode][0] += calls;
            totals[mode][1] += allocated;
            totals[mode][2] += after.0 - before.0;
            totals[mode][3] += after.1 - before.1;
            assert_eq!(published.manifest.length, original.length);
            assert_eq!(published.manifest.extents.len(), CHUNKS);
            for (index, (old, new)) in original.extents.iter().zip(&published.manifest.extents).enumerate() {
                assert_eq!(old == new, mode == 1 && index != PATCH);
            }
            let pin = client.pin(&original.bucket, &original.key, 120_000).unwrap();
            assert_eq!(client.read_range(&pin, range.start, CHUNK_SIZE).unwrap(), changed);
            client.close_pin(&pin).unwrap();
        }
    }
    for (mode, label) in ["full", "partial"].into_iter().enumerate() {
        samples[mode].sort_unstable();
        let [calls, allocated, data, metadata] = totals[mode];
        eprintln!("NATIVE_REPLACEMENT mode={label} pairs={PAIRS} changed_B={} p95_ns={} allocations={calls} allocated_B={allocated} data_B={data} metadata_B={metadata}",
            PAIRS * CHUNK_SIZE, samples[mode][(PAIRS * 95).div_ceil(100) - 1].as_nanos());
    }
}

#[test]
#[ignore = "requires native feature activation through the process fixture"]
fn native_features_require_every_reader_before_activation() {
    use crate::cluster_features::{
        FEATURE_NATIVE_OBJECT_NAMES, FEATURE_NATIVE_OBJECT_STATE, FEATURE_NATIVE_PARTIAL_REPLACEMENT,
        FEATURE_UNIFIED_LOG_WRITERS, SUPPORTED_FEATURES,
    };
    assert!(std::env::var_os("MATRIXOBJECT_TEST_NATIVE_FEATURE_ACTIVATION").is_some());
    let mut cluster = Cluster::new();
    let connect = |cluster: &Cluster| {
        let endpoints: Vec<_> = cluster.meta.iter().map(|node| node.address.clone()).collect();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(mut client) = RemoteMetaClient::connect_raft_catalog(&endpoints, 71, &MetaClientOptions::default()) {
                if client.read_cluster_features().is_ok() {
                    break client;
                }
            }
            assert!(Instant::now() < deadline, "metadata leader did not become ready");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    let mut admin = connect(&cluster);
    let required = FEATURE_UNIFIED_LOG_WRITERS | FEATURE_NATIVE_OBJECT_STATE
        | FEATURE_NATIVE_PARTIAL_REPLACEMENT | FEATURE_NATIVE_OBJECT_NAMES;
    let voters = vec![1, 2, 3];
    assert_eq!(admin.read_cluster_features().unwrap().raised, 0);
    for &voter in &voters[..2] {
        admin.declare_voter_features(voter, SUPPORTED_FEATURES).unwrap();
    }
    assert!(admin.raise_cluster_features(required, voters.clone()).is_err());
    admin.declare_voter_features(voters[2], SUPPORTED_FEATURES).unwrap();
    assert!(admin.raise_cluster_features(FEATURE_NATIVE_OBJECT_NAMES, voters.clone()).is_err());
    assert!(admin.raise_cluster_features(required, voters[..2].to_vec()).is_err());
    assert_eq!(admin.read_cluster_features().unwrap().raised, 0);
    assert!(admin.raise_cluster_features(required, voters).unwrap().has(required));

    let mut client = cluster.client();
    let mut stage = client.begin("bucket", "activated", "writer", [1; 32], 4, None, 120_000).unwrap();
    let extent = client.allocate(&mut stage, "native-group", 4).unwrap();
    client.write_sealed_chunk(&stage, &extent, b"live", [1; 16]).unwrap();
    client.publish(&stage, false).unwrap();
    client.register_name("bucket", "activated").unwrap();
    let binding = client.resolve_name("bucket", "activated").unwrap();
    for node in &mut cluster.meta {
        node.halt();
    }
    for node in &mut cluster.meta {
        node.restart();
    }
    assert!(connect(&cluster).read_cluster_features().unwrap().has(required));
    let mut client = cluster.client();
    assert_eq!(client.resolve_name("bucket", "activated").unwrap(), binding);
    let pin = client.pin("bucket", "activated", 120_000).unwrap();
    assert_eq!(client.read_range(&pin, 0, 4).unwrap(), b"live");
    client.close_pin(&pin).unwrap();
}

#[test]
#[ignore = "requires native shared-name capability in the process fixture"]
fn native_names_share_writes_and_pins_through_metadata_restart() {
    assert!(std::env::var_os("MATRIXOBJECT_TEST_NATIVE_NAMES").is_some());
    let mut cluster = Cluster::new();
    let mut client = cluster.client();
    let mut stage = client.begin("bucket", "source", "writer", [1; 32], 4, None, 120_000).unwrap();
    let chunk = client.allocate(&mut stage, "native-group", 4).unwrap();
    client.write_sealed_chunk(&stage, &chunk, b"base", [1; 16]).unwrap();
    let base = client.publish(&stage, false).unwrap();
    client.register_name("bucket", "source").unwrap();
    let source = client.resolve_name("bucket", "source").unwrap();
    client.link_name("bucket", "source", "alias", &source).unwrap();
    let alias = client.resolve_name("bucket", "alias").unwrap();
    assert_eq!(source.object_identity, alias.object_identity);
    let old = client.pin("bucket", "alias", 120_000).unwrap();

    let mut stage = client.begin("bucket", "alias", "writer", [2; 32], 4, Some(&base.manifest), 120_000).unwrap();
    assert_eq!(stage.start.header().unwrap().key, "source");
    assert!(client.begin("bucket", "source", "other", [3; 32], 4, Some(&base.manifest), 120_000).is_err());
    let recovered = client.recover_stage("bucket", "alias", "writer", [2; 32]).unwrap();
    assert_eq!(recovered.revision, stage.revision);
    let chunk = client.allocate(&mut stage, "native-group", 4).unwrap();
    client.write_sealed_chunk(&stage, &chunk, b"next", [2; 16]).unwrap();
    let after = client.publish(&stage, false).unwrap();
    assert_eq!(after.manifest.generation, base.manifest.generation + 1);
    let endpoints: Vec<_> = cluster.meta.iter().map(|node| node.address.clone()).collect();
    let mut legacy = RemoteMetaClient::connect_raft_catalog(&endpoints, 71, &MetaClientOptions::default()).unwrap();
    assert_eq!(legacy.read_chunk_manifest("bucket", "source").unwrap(), after.manifest);
    let listing = crate::object_manifest::ManifestListRequest {
        version: 2,
        bucket: "bucket".into(),
        after: String::new(),
        limit: 8,
        expected_revision: Vec::new(),
        after_bucket: String::new(),
    };
    let before_unlink = legacy.list_chunk_manifests(listing.clone()).unwrap();
    assert!(before_unlink.entries.iter().any(|entry| entry.key == "source"));
    client.unlink_name("bucket", "source", &source).unwrap();
    assert!(matches!(legacy.read_chunk_manifest("bucket", "source"), Err(crate::ObjectError::NotFound(_))));
    let stale_listing = crate::object_manifest::ManifestListRequest {
        expected_revision: before_unlink.revision,
        ..listing.clone()
    };
    assert!(matches!(legacy.list_chunk_manifests(stale_listing), Err(crate::ObjectError::PreconditionFailed(_))));
    assert!(legacy.list_chunk_manifests(listing).unwrap().entries.is_empty());
    drop(legacy);

    drop(client);
    for node in &mut cluster.meta {
        node.halt();
    }
    for node in &mut cluster.meta {
        node.restart();
    }
    let mut client = cluster.client();
    assert_eq!(client.resolve_name("bucket", "alias").unwrap(), alias);
    assert!(client.pin("bucket", "source", 120_000).is_err());
    assert_eq!(client.read_range(&old, 0, 4).unwrap(), b"base");
    let current = client.pin("bucket", "alias", 120_000).unwrap();
    assert_eq!(client.read_range(&current, 0, 4).unwrap(), b"next");
    if std::env::var_os("MATRIXOBJECT_TEST_NATIVE_PARTIAL_REPLACEMENT").is_some() {
        client.unlink_name("bucket", "alias", &alias).unwrap();
        assert!(client.resolve_name("bucket", "alias").is_err());
        assert!(client.pin("bucket", "alias", 120_000).is_err());
        drop(client);
        for node in &mut cluster.meta {
            node.halt();
        }
        for node in &mut cluster.meta {
            node.restart();
        }
        client = cluster.client();
        assert!(client.resolve_name("bucket", "alias").is_err());
        assert!(client.pin("bucket", "source", 120_000).is_err());
        assert_eq!(client.read_range(&old, 0, 4).unwrap(), b"base");
        assert_eq!(client.read_range(&current, 0, 4).unwrap(), b"next");
    }
    client.close_pin(&old).unwrap();
    client.close_pin(&current).unwrap();
}

fn verify_native_drain(cluster: &Cluster, client: &mut NativeObjectClient) {
    cluster.report_placement_ready();
    let contents = b"sealed";
    let len = contents.len() as u64;
    let mut stage = client
        .begin("bucket", "before-drain", "writer", [1; 32], len, None, 120_000)
        .unwrap();
    let owned = client.allocate(&mut stage, "native-group", len).unwrap();
    client
        .write_sealed_chunk(&stage, &owned, contents, [3; 16])
        .unwrap();
    client.publish(&stage, false).unwrap();

    let endpoints: Vec<_> = cluster.meta.iter().map(|node| node.address.clone()).collect();
    let mut meta = RemoteMetaClient::connect_raft_catalog(
        &endpoints,
        71,
        &MetaClientOptions::default(),
    )
    .unwrap();
    let heartbeat = meta
        .heartbeat_placement_node("native-2", 0, 1 << 30, true, true, 2)
        .unwrap();
    assert!(heartbeat.draining);

    let mut pending = client
        .begin("bucket", "during-drain", "writer", [2; 32], len, None, 120_000)
        .unwrap();
    let revision = pending.revision;
    let error = client.allocate(&mut pending, "native-group", len).err().unwrap();
    assert!(
        matches!(error, NativeObjectError::Unknown(detail) if detail.to_string().contains("draining"))
    );
    assert_eq!(pending.revision, revision);
    assert!(client.allocate_placed(&mut pending, len).is_err());
    assert_eq!(pending.revision, revision);
    let recovered = client
        .recover_stage("bucket", "during-drain", "writer", [2; 32])
        .unwrap();
    assert_eq!(recovered.revision, revision);
    let pin = client.pin("bucket", "before-drain", 120_000).unwrap();
    assert_eq!(client.read_range(&pin, 0, contents.len()).unwrap(), contents);
    client.close_pin(&pin).unwrap();
    let heartbeat = meta
        .heartbeat_placement_node("native-2", 0, 1 << 30, false, true, 3)
        .unwrap();
    assert!(!heartbeat.draining);
    let owned = client.allocate_placed(&mut pending, len).unwrap();
    assert_eq!(owned.extent.unwrap().group, "native-group");
}

#[cfg(target_os = "linux")]
#[test]
fn native_placement_publishes_to_the_healthy_group_during_drain() {
    let mut cluster = Cluster::with_independent_placement_groups();
    let mut client = cluster.client();
    cluster.report_placement_ready();
    let endpoints: Vec<_> = cluster.meta.iter().map(|node| node.address.clone()).collect();
    let mut meta = RemoteMetaClient::connect_raft_catalog(
        &endpoints,
        71,
        &MetaClientOptions::default(),
    )
    .unwrap();

    let contents = b"published during drain";
    let len = contents.len() as u64;
    let mut stage = client
        .begin("bucket", "drain-fallback", "writer", [1; 32], len, None, 120_000)
        .unwrap();
    assert!(meta
        .heartbeat_placement_node("native-2", 0, 1 << 30, true, true, 2)
        .unwrap()
        .draining);
    let revision = stage.revision;
    assert!(client.allocate(&mut stage, "native-group", len).is_err());
    assert_eq!(stage.revision, revision);

    let owned = client.allocate_placed(&mut stage, len).unwrap();
    assert_eq!(owned.extent.as_ref().unwrap().group, "native-group-2");
    client.write_sealed_chunk(&stage, &owned, contents, [1; 16]).unwrap();
    let published = client.publish(&stage, false).unwrap();

    for process in &mut cluster.meta {
        process.restart();
    }
    let mut client = cluster.client();
    let pin = client.pin("bucket", "drain-fallback", 30_000).unwrap();
    assert_eq!(client.read_range(&pin, 0, contents.len()).unwrap(), contents);
    client.close_pin(&pin).unwrap();
    assert_eq!(published.manifest.extents[0].group, "native-group-2");
}

#[test]
fn native_object_stages_pins_and_data_only_appends_survive_six_process_restarts() {
    native_object_process_recovery(false, 64);
}

#[test]
fn native_page_log_data_only_appends_cross_pages_and_survive_six_process_restarts() {
    native_object_process_recovery(true, 320);
}

fn native_object_process_recovery(page_backed: bool, steady_appends: u64) {
    let mut cluster = Cluster::with_backend(None, page_backed);
    let mut client = cluster.client();
    let mut stage = client
        .begin(
            "bucket",
            "native-log",
            "writer",
            [9; 32],
            2 * 96 * 1024 + 4,
            None,
            120_000,
        )
        .unwrap();
    let parts = [vec![17; 96 * 1024], vec![31; 96 * 1024], b"init".to_vec()];
    let mut expected = Vec::new();
    for (index, body) in parts.iter().enumerate() {
        let owned = client
            .allocate(&mut stage, "native-group", body.len() as u64)
            .unwrap();
        client
            .write_chunk(&stage, &owned, body, [100 + index as u8; 16])
            .unwrap();
        expected.extend_from_slice(body);
    }
    let recovered = client
        .recover_stage("bucket", "native-log", "writer", [9; 32])
        .unwrap();
    assert_eq!(recovered.revision, stage.revision);
    assert_eq!(recovered.chunks, stage.chunks);
    let published = client.publish(&stage, true).unwrap();
    let incarnation = published
        .manifest
        .initialized_log
        .as_ref()
        .unwrap()
        .object_incarnation
        .as_slice()
        .try_into()
        .unwrap();
    let mut writer = client.writer(&published).unwrap();
    let before = client.metadata_position().unwrap();
    for index in 1..=steady_appends {
        let body = vec![index as u8; 4096];
        let identity = AppendIdentity {
            object_incarnation: incarnation,
            attempt_id: u128::from(index).to_le_bytes(),
            request_offset: writer.length(),
            request_length: body.len() as u64,
        };
        assert_eq!(
            writer.append(&body, identity).unwrap(),
            expected.len() as u64 + body.len() as u64
        );
        assert!(writer.pending_identity().is_none());
        expected.extend_from_slice(&body);
    }
    assert_eq!(
        client.metadata_position().unwrap(),
        before,
        "steady appends committed metadata"
    );
    cluster.data[2].halt();
    let body = vec![80; 4096];
    let identity = AppendIdentity {
        object_incarnation: incarnation,
        attempt_id: [80; 16],
        request_offset: writer.length(),
        request_length: body.len() as u64,
    };
    assert!(
        matches!(
            writer.append(&body, identity),
            Err(NativeObjectError::Unknown(_))
        ),
        "missing third replica did not retain an unknown outcome"
    );
    assert_eq!(writer.pending_identity(), Some(identity));
    cluster.data[2].restart();
    assert!(matches!(
        writer.append(&[81; 4096], identity),
        Err(NativeObjectError::Unknown(ref error)) if error.to_string().contains("pending append bytes changed")
    ));
    assert_eq!(
        writer.append(&body, identity).unwrap(),
        expected.len() as u64 + body.len() as u64
    );
    expected.extend_from_slice(&body);
    assert_eq!(client.metadata_position().unwrap(), before);
    let last = published.manifest.extents.last().unwrap();
    let binding = published
        .manifest
        .initialized_log
        .as_ref()
        .unwrap()
        .physical_binding(&published.manifest, published.manifest.extents.len() - 1)
        .unwrap();
    let physical = writer.length() - last.object_offset;
    if page_backed {
        assert!(physical > 1024 * 1024, "page-backed tail did not cross a page");
    }
    let foreign = vec![81; 4096];
    for (member, node) in cluster.data.iter().enumerate() {
        let mut direct = crate::cluster::RemoteReplicaClient::connect(
            &node.address,
            &ReplicaClientOptions::default(),
        )
        .unwrap();
        direct
            .log_call(
                crate::cluster::LogOpRequest::append_published(
                    binding.volume_id,
                    binding.chunk_id,
                    binding.generation,
                    binding.writer_epoch,
                    physical,
                    foreign.clone(),
                    [200; 16],
                    physical + foreign.len() as u64,
                    binding.initializations[member],
                )
                .for_storage(
                    binding.storage_incarnations[member],
                    binding.initializations[member],
                ),
            )
            .unwrap();
    }
    let own = AppendIdentity {
        object_incarnation: incarnation,
        attempt_id: [81; 16],
        request_offset: writer.length(),
        request_length: foreign.len() as u64,
    };
    assert!(
        matches!(
            writer.append(&foreign, own),
            Err(NativeObjectError::Unknown(_))
        ),
        "equal foreign bytes acknowledged the wrong original attempt"
    );
    assert_eq!(writer.pending_identity(), Some(own));
    expected.extend_from_slice(&foreign);
    let pin = client.pin("bucket", "native-log", 30_000).unwrap();
    assert_eq!(client.length(&pin).unwrap(), expected.len() as u64);
    let bytes = client.read_range(&pin, 0, expected.len()).unwrap();
    assert!(
        bytes == expected,
        "native range differed from original writes"
    );
    client.close_pin(&pin).unwrap();
    assert!(
        client.read_range(&pin, 0, 1).is_err(),
        "released pin still admitted reads"
    );
    drop(writer);
    drop(client);
    for process in &mut cluster.meta {
        process.halt();
    }
    for process in &mut cluster.data {
        process.halt();
    }
    for process in &mut cluster.data {
        process.restart();
    }
    for process in &mut cluster.meta {
        process.restart();
    }
    let mut client = cluster.client();
    let pin = client.pin("bucket", "native-log", 30_000).unwrap();
    assert_eq!(client.length(&pin).unwrap(), expected.len() as u64);
    assert!(
        client.read_range(&pin, 0, expected.len()).unwrap() == expected,
        "restarted native object bytes differed"
    );
    client.close_pin(&pin).unwrap();
    println!("NATIVE_OBJECT_PROCESS_EVIDENCE metadata=3 data=3 restarts=6 page_backed={page_backed} steady_appends={steady_appends} steady_metadata_commits=0 exact_bytes={} original_pending_retry=passed released_pin=refused",expected.len());
    verify_native_drain(&cluster, &mut client);
}

#[test]
fn native_stage_prefixes_are_sealed_before_more_chunks_are_written() {
    let mut cluster = Cluster::new();
    let mut client = cluster.client();
    let chunk_bytes = 96 * 1024;
    let count = 65;
    let mut stage = client
        .begin(
            "bucket",
            "bounded-stage",
            "writer",
            [11; 32],
            (count * chunk_bytes + 4) as u64,
            None,
            900_000,
        )
        .unwrap();
    let mut expected = Vec::new();
    for index in 0..count {
        let body = vec![(index + 1) as u8; chunk_bytes];
        let owned = client
            .allocate(&mut stage, "native-group", body.len() as u64)
            .unwrap();
        let attempt = (index as u128 + 1).to_be_bytes();
        client.write_chunk(&stage, &owned, &body, attempt).unwrap();
        if index == 0 {
            for process in &mut cluster.data {
                process.restart();
            }
            client.write_chunk(&stage, &owned, &body, attempt).unwrap();
            assert!(
                matches!(
                    client.write_chunk(&stage, &owned, &body, [200; 16]),
                    Err(NativeObjectError::Data(
                        crate::cluster::ChunkLogError::AttemptMismatch { .. }
                    ))
                ),
                "equal bytes acknowledged a different original stage write"
            );
            let mut altered = body.clone();
            altered[0] ^= 1;
            assert!(
                matches!(
                    client.write_chunk(&stage, &owned, &altered, attempt),
                    Err(NativeObjectError::Data(
                        crate::cluster::ChunkLogError::AttemptMismatch { .. }
                    ))
                ),
                "the original attempt accepted a changed sealed payload"
            );
        }
        expected.extend_from_slice(&body);
    }
    let owned = client.allocate(&mut stage, "native-group", 4).unwrap();
    client
        .write_chunk(&stage, &owned, b"init", [100; 16])
        .unwrap();
    let extent = owned.extent.as_ref().unwrap();
    let binding = owned.initialization.as_ref().unwrap();
    for (member, node) in cluster.data.iter().enumerate() {
        let mut direct = crate::cluster::RemoteReplicaClient::connect(
            &node.address,
            &ReplicaClientOptions::default(),
        )
        .unwrap();
        let reply = direct
            .log_call(
                crate::cluster::LogOpRequest::publication_probe(
                    extent.volume_id,
                    extent.chunk_id,
                    binding.chunk_generation,
                )
                .for_storage(
                    binding.replicas[member]
                        .storage_incarnation
                        .as_slice()
                        .try_into()
                        .unwrap(),
                    binding.replicas[member]
                        .initialization
                        .as_slice()
                        .try_into()
                        .unwrap(),
                ),
            )
            .unwrap();
        assert!(!reply.sealed, "the final appendable tail was sealed early");
        assert_eq!(reply.published_length, 4);
    }
    expected.extend_from_slice(b"init");
    #[cfg(target_os = "linux")]
    let measure = std::env::var_os("MATRIXOBJECT_NATIVE_MEASURE_ALLOCATIONS").is_some();
    #[cfg(target_os = "linux")]
    if measure {
        allocation_measurement::start();
    }
    let published = client.publish(&stage, true).unwrap();
    #[cfg(target_os = "linux")]
    if measure {
        let (calls, requested) = allocation_measurement::finish();
        eprintln!("NATIVE_PREFIX_PUBLICATION chunks={} allocations={calls} allocated_B={requested}", count + 1);
    }
    assert!(published.manifest.extents[..count]
        .iter()
        .all(|e| e.flags & crate::chunk_manifest::CHUNK_FLAG_SEALED != 0));
    let incarnation = published
        .manifest
        .initialized_log
        .as_ref()
        .unwrap()
        .object_incarnation
        .as_slice()
        .try_into()
        .unwrap();
    let mut writer = client.writer(&published).unwrap();
    let before = client.metadata_position().unwrap();
    let append = vec![77; 4096];
    let identity = AppendIdentity {
        object_incarnation: incarnation,
        attempt_id: [201; 16],
        request_offset: writer.length(),
        request_length: append.len() as u64,
    };
    assert_eq!(
        writer.append(&append, identity).unwrap(),
        expected.len() as u64 + append.len() as u64
    );
    expected.extend_from_slice(&append);
    assert_eq!(client.metadata_position().unwrap(), before);
    let pin = client.pin("bucket", "bounded-stage", 120_000).unwrap();
    assert_eq!(client.length(&pin).unwrap(), expected.len() as u64);
    let crossing = chunk_bytes - 2;
    assert_eq!(client.read_range(&pin, crossing as u64, 4).unwrap(), expected[crossing..crossing + 4]);
    assert_eq!(
        client.read_range(&pin, 0, expected.len()).unwrap(),
        expected
    );
    client.close_pin(&pin).unwrap();
    println!("NATIVE_BOUNDED_STAGE_EVIDENCE metadata=3 data=3 prefix_chunks={count} data_restarts=3 original_sealed_retry=passed foreign_attempt=refused altered_payload=refused open_tail=appendable exact_bytes={} steady_metadata_commits=0", expected.len());
}

#[test]
fn native_staged_write_reaches_every_member_before_waiting_for_any_acknowledgment() {
    let gate = std::sync::Arc::new((std::sync::Mutex::new(0usize), std::sync::Condvar::new()));
    let cluster = Cluster::with_operation_gate(Some((
        crate::cluster::log_op::OP_APPEND, std::sync::Arc::clone(&gate),
    )));
    let mut client = cluster.client();
    let body = vec![53; 8192];
    let mut stage = client
        .begin(
            "bucket",
            "parallel-stage",
            "writer",
            [12; 32],
            8196,
            None,
            120_000,
        )
        .unwrap();
    let owned = client.allocate(&mut stage, "native-group", 8192).unwrap();
    let before = client.metadata_position().unwrap();
    let result = client.write_chunk(&stage, &owned, &body, [91; 16]);
    assert!(
        result.is_ok(),
        "staged write failed: {result:?}; members reached={}",
        *gate.0.lock().unwrap()
    );
    assert_eq!(*gate.0.lock().unwrap(), 3);
    assert_eq!(client.metadata_position().unwrap(), before);
    client.write_chunk(&stage, &owned, &body, [91; 16]).unwrap();
    assert!(matches!(
        client.write_chunk(&stage, &owned, &body, [92; 16]),
        Err(NativeObjectError::Data(
            crate::cluster::ChunkLogError::AttemptMismatch { .. }
        ))
    ));
    assert_eq!(
        *gate.0.lock().unwrap(),
        3,
        "sealed retries sent another append"
    );
    for proxy in &cluster.proxies {
        assert_eq!(
            proxy
                .operations
                .lock()
                .unwrap()
                .iter()
                .filter(|op| **op == crate::cluster::log_op::OP_APPEND)
                .count(),
            1
        );
    }
    let tail = client.allocate(&mut stage, "native-group", 4).unwrap();
    client
        .write_chunk(&stage, &tail, b"init", [93; 16])
        .unwrap();
    client.publish(&stage, true).unwrap();
    let pin = client.pin("bucket", "parallel-stage", 30_000).unwrap();
    let mut expected = body;
    expected.extend_from_slice(b"init");
    assert_eq!(
        client.read_range(&pin, 0, expected.len()).unwrap(),
        expected
    );
    client.close_pin(&pin).unwrap();
    println!("NATIVE_STAGE_FANOUT_EVIDENCE metadata=3 data=3 required_acks=3 prefix_metadata_commits=0 sealed_retry=passed foreign_attempt=refused exact_bytes=8196");
}

#[test]
fn native_allocation_and_publication_fan_out_before_waiting_for_replies() {
    use crate::cluster::log_op::{OP_INITIALIZE, OP_SEAL, OP_STORAGE, OP_TAIL};
    use std::sync::{Arc, Condvar, Mutex};
    for operation in [OP_STORAGE, OP_INITIALIZE, OP_TAIL, OP_SEAL] {
        let gate = Arc::new((Mutex::new(0), Condvar::new()));
        let cluster = Cluster::with_operation_gate(Some((operation, Arc::clone(&gate))));
        let mut client = cluster.client();
        let body = [19; 4096];
        let mut stage = client.begin("bucket", "parallel-publication", "writer",
            [1; 32], body.len() as u64, None, 120_000).unwrap();
        let index = client.allocate_index(&mut stage, "native-group", body.len() as u64).unwrap();
        let owned = &stage.chunks[index];
        if operation == OP_STORAGE {
            assert_eq!(*gate.0.lock().unwrap(), 3);
            client.write_sealed_chunk(&stage, owned, &body, [2; 16]).unwrap();
            assert_eq!(*gate.0.lock().unwrap(), 3, "sealed write repeated the storage probes");
        } else {
            client.write_chunk(&stage, owned, &body, [2; 16]).unwrap();
        }
        let published = client.publish(&stage, false).unwrap();
        assert_eq!(published.manifest.length, body.len() as u64);
        assert!(client.writer(&published).is_err());
        assert_eq!(*gate.0.lock().unwrap(), 3);
    }
}

#[test]
fn native_reused_allocation_probes_each_replica_once() {
    use crate::cluster::log_op::OP_STORAGE;
    use std::sync::{Arc, Condvar, Mutex};

    let cluster = Cluster::with_operation_gate(Some((
        OP_STORAGE, Arc::new((Mutex::new(0), Condvar::new())),
    )));
    let mut client = cluster.client();
    let body = [27; 4096];
    for (index, key) in ["first-allocation", "reused-allocation"].into_iter().enumerate() {
        let mut stage = client.begin(
            "bucket", key, "writer", [index as u8 + 1; 32],
            body.len() as u64, None, 120_000,
        ).unwrap();
        let owned = client.allocate(&mut stage, "native-group", body.len() as u64).unwrap();
        client.write_sealed_chunk(&stage, &owned, &body, [2; 16]).unwrap();
        client.publish(&stage, false).unwrap();
        for proxy in &cluster.proxies {
            let operations = proxy.operations.lock().unwrap();
            assert_eq!(operations.iter().filter(|&&op| op == OP_STORAGE).count(), index + 1);
        }
    }
}

#[test]
fn native_first_write_reconnects_after_a_probed_replica_restarts() {
    let mut cluster = Cluster::new();
    let mut client = cluster.client();
    let body = [31; 4096];
    let mut stage = client.begin("bucket", "reconnected-allocation", "writer", [1; 32],
        body.len() as u64, None, 120_000).unwrap();
    let owned = client.allocate(&mut stage, "native-group", body.len() as u64).unwrap();
    cluster.data[1].halt();
    cluster.data[1].restart();

    client.write_sealed_chunk(&stage, &owned, &body, [2; 16]).unwrap();
    client.publish(&stage, false).unwrap();
    let pin = client.pin("bucket", "reconnected-allocation", 120_000).unwrap();
    assert_eq!(client.read_range(&pin, 0, body.len()).unwrap(), body);
    client.close_pin(&pin).unwrap();
}

#[test]
fn native_publication_reconnects_after_a_lost_probe_reply() {
    use crate::cluster::log_op::OP_TAIL;

    let cluster = Cluster::start_with_groups(1, None, Some(OP_TAIL));
    let mut client = cluster.client();
    let body = [49; 4096];
    let mut stage = client.begin(
        "bucket", "lost-publication-probe", "writer", [1; 32],
        body.len() as u64, None, 120_000,
    ).unwrap();
    let owned = client.allocate(&mut stage, "native-group", body.len() as u64).unwrap();
    client.write_sealed_chunk(&stage, &owned, &body, [2; 16]).unwrap();

    client.publish(&stage, false).unwrap();
    for proxy in &cluster.proxies {
        let operations = proxy.operations.lock().unwrap();
        assert_eq!(operations.iter().filter(|&&op| op == OP_TAIL).count(), 2);
    }
    let pin = client.pin("bucket", "lost-publication-probe", 120_000).unwrap();
    assert_eq!(client.read_range(&pin, 0, body.len()).unwrap(), body);
    client.close_pin(&pin).unwrap();
}

#[test]
fn native_publication_reconnects_after_a_sealed_write_replica_restarts() {
    let mut cluster = Cluster::new();
    let mut client = cluster.client();
    let body = [47; 4096];
    let mut stage = client
        .begin("bucket", "publication-reconnect", "writer", [1; 32],
            body.len() as u64, None, 120_000)
        .unwrap();
    let owned = client.allocate(&mut stage, "native-group", body.len() as u64).unwrap();
    client.write_sealed_chunk(&stage, &owned, &body, [2; 16]).unwrap();
    cluster.data[1].halt();
    cluster.data[1].restart();

    client.publish(&stage, false).unwrap();
    let pin = client.pin("bucket", "publication-reconnect", 120_000).unwrap();
    assert_eq!(client.read_range(&pin, 0, body.len()).unwrap(), body);
    client.close_pin(&pin).unwrap();
}

#[test]
fn native_chunk_recovers_after_durable_write_replies_are_lost() {
    use crate::cluster::log_op::{OP_APPEND, OP_INITIALIZE, OP_SEAL};

    for operation in [OP_INITIALIZE, OP_APPEND, OP_SEAL] {
        let mut cluster = Cluster::start_with_groups(1, None, Some(operation));
        let mut client = cluster.client();
        let body = [37; 4096];
        let nonce = [11; 32];
        let attempt = [12; 16];
        let key = "interrupted-chunk-write";
        let mut stage = client
            .begin("bucket", key, "writer", nonce, body.len() as u64, None, 120_000)
            .unwrap();
        let owned = client.allocate(&mut stage, "native-group", body.len() as u64).unwrap();

        if operation == OP_SEAL {
            client.write_chunk(&stage, &owned, &body, attempt).unwrap();
            assert!(client.publish(&stage, false).is_err());
        } else {
            assert!(client.write_chunk(&stage, &owned, &body, attempt).is_err());
        }
        for proxy in &cluster.proxies {
            assert!(proxy.operations.lock().unwrap().contains(&operation));
        }
        assert!(client.pin("bucket", key, 30_000).is_err());

        drop(client);
        for node in &mut cluster.data {
            node.halt();
            node.restart();
        }
        let mut client = cluster.client();
        let recovered = client.recover_stage("bucket", key, "writer", nonce).unwrap();
        assert_eq!(recovered.chunks, stage.chunks);
        if operation != OP_SEAL {
            client.write_chunk(&recovered, &owned, &body, attempt).unwrap();
        }
        let published = client.publish(&recovered, false).unwrap();
        assert_eq!(published.manifest.length, body.len() as u64);
        let pin = client.pin("bucket", key, 30_000).unwrap();
        assert_eq!(client.read_range(&pin, 0, body.len()).unwrap(), body);
        client.close_pin(&pin).unwrap();
    }
}

#[test]
#[ignore = "requires a protocol-5 test binary predating combined append and seal"]
fn native_sealed_publication_falls_back_with_one_legacy_replica() {
    use crate::cluster::log_op::OP_SEAL;
    use std::sync::{Arc, Condvar, Mutex};

    assert!(std::env::var_os("MATRIXOBJECT_NATIVE_LEGACY_TEST_BIN").is_some());
    let gate = Arc::new((Mutex::new(0), Condvar::new()));
    let cluster = Cluster::with_operation_gate(Some((OP_SEAL, Arc::clone(&gate))));
    let mut client = cluster.client();
    let body = [61; 4096];
    let mut stage = client
        .begin("bucket", "mixed-replicas", "writer", [1; 32], body.len() as u64, None, 120_000)
        .unwrap();
    let owned = client.allocate(&mut stage, "native-group", body.len() as u64).unwrap();
    client.write_sealed_chunk(&stage, &owned, &body, [2; 16]).unwrap();
    assert_eq!(*gate.0.lock().unwrap(), 3, "all replicas must take the separate seal path");
    client.publish(&stage, false).unwrap();
    let pin = client.pin("bucket", "mixed-replicas", 120_000).unwrap();
    assert_eq!(client.read_range(&pin, 0, body.len()).unwrap(), body);
    client.close_pin(&pin).unwrap();
}

#[test]
fn native_writer_renewal_keeps_original_attempts_across_process_restarts() {
    let mut cluster = Cluster::new();
    let mut client = cluster.client();
    let mut stage = client
        .begin("bucket", "renewed-log", "writer", [13; 32], 4, None, 3_000)
        .unwrap();
    let owned = client.allocate(&mut stage, "native-group", 4).unwrap();
    client
        .write_chunk(&stage, &owned, b"init", [14; 16])
        .unwrap();
    // The locally mutable stage receipt cannot extend the leader's actual grant.
    stage.start.expires_at_ms = u64::MAX;
    let published = client.publish(&stage, true).unwrap();
    let incarnation = published
        .manifest
        .initialized_log
        .as_ref()
        .unwrap()
        .object_incarnation
        .as_slice()
        .try_into()
        .unwrap();
    let mut writer = client.writer(&published).unwrap();
    let mut old_writer = client.writer(&published).unwrap();
    assert!(old_writer.lease_remaining() <= Duration::from_millis(3_000));
    let before = client.metadata_position().unwrap();
    client.renew_writer(&mut writer, 30_000).unwrap();
    assert_eq!(client.metadata_position().unwrap(), before + 1);
    assert!(writer.lease_remaining() > Duration::from_secs(20));
    std::thread::sleep(old_writer.lease_remaining() + Duration::from_millis(10));
    let identity = AppendIdentity {
        object_incarnation: incarnation,
        attempt_id: [15; 16],
        request_offset: 4,
        request_length: 4,
    };
    assert!(matches!(
        old_writer.append(b"late", identity),
        Err(NativeObjectError::Unknown(_))
    ));
    assert!(client.renew_writer(&mut old_writer, 60_000).is_err());
    assert_eq!(
        client.metadata_position().unwrap(),
        before + 1,
        "expired handle performed a renewal"
    );
    cluster.data[2].halt();
    assert!(matches!(
        writer.append(b"next", identity),
        Err(NativeObjectError::Unknown(_))
    ));
    assert_eq!(writer.pending_identity(), Some(identity));
    client.renew_writer(&mut writer, 60_000).unwrap();
    assert_eq!(
        writer.pending_identity(),
        Some(identity),
        "renewal replaced the original append"
    );
    assert_eq!(client.metadata_position().unwrap(), before + 2);
    for node in &mut cluster.meta {
        node.restart();
    }
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        if client.metadata_position().is_ok() {
            break;
        }
        assert!(
            Instant::now() < until,
            "original client did not reconnect after metadata restart"
        );
        std::thread::sleep(Duration::from_millis(30));
    }
    client.renew_writer(&mut writer, 120_000).unwrap();
    assert_eq!(
        client.metadata_position().unwrap(),
        before + 3,
        "renewed lease was not recovered"
    );
    cluster.data[2].restart();
    let append_position = client.metadata_position().unwrap();
    assert_eq!(writer.append(b"next", identity).unwrap(), 8);
    assert!(writer.pending_identity().is_none());
    assert_eq!(
        client.metadata_position().unwrap(),
        append_position,
        "data append committed metadata"
    );
    for node in &mut cluster.data {
        node.restart();
    }
    let pinned = client.pin("bucket", "renewed-log", 30_000).unwrap();
    assert_eq!(client.length(&pinned).unwrap(), 8);
    assert_eq!(client.read_range(&pinned, 0, 8).unwrap(), b"initnext");
    client.close_pin(&pinned).unwrap();
}
