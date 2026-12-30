// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Periodically repair fixed Star members from quorum-verified page state.
//! The metadata route supplies membership; each batch is bounded and a blocked
//! page is revisited on the next sweep. This worker does not admit maintenance
//! nodes for placement or reclaim abandoned pages.
//!
//! Set MATRIXOBJECT_REPAIR_CHECKPOINT_DIR to an existing private directory
//! dedicated to this worker to resume interrupted sweeps. Each group stores
//! only a cursor and scrub mode bound to its validated metadata route.
//! Completed sweeps clear their files. An invalid cursor starts a fresh sweep.
//!
//! MATRIXOBJECT_REPAIR_SCRUB_SPREAD_PERCENT (0..=100, default 0) adds up to
//! that percentage of the configured interval to each scrub deadline. For
//! example, 50 spreads a daily schedule over 24 to 36 hours. The offset varies
//! by group and sweep number. Scrubs start at sweep boundaries and interrupted
//! sweeps keep their saved mode.

#[cfg(not(all(feature = "meta-server", feature = "replica-server")))]
fn main() {
    eprintln!("star_repaird requires meta-server and replica-server features");
    std::process::exit(2);
}

#[cfg(all(feature = "meta-server", feature = "replica-server"))]
#[path = "star_repair_worker/connection_cache.rs"]
mod connection_cache;

#[cfg(all(feature = "meta-server", feature = "replica-server"))]
#[path = "star_repair_worker/sweep_store.rs"]
mod sweep_store;

#[cfg(all(feature = "meta-server", feature = "replica-server"))]
mod worker {
    use super::connection_cache::ConnectionCache;
    use matrixobjectstore_rs::cluster::{
        native_object_commands::NativeRetirementCursor, ApiTlsConfig, MetaClientOptions,
        MetaGroupIdentity, PageRepairStatus, RemoteMetaClient, RemoteReplicaSet, ReplicaClientOptions,
        RepairTransferLimit,
    };
    use matrixobjectstore_rs::PageId;
    use std::collections::HashSet;
    use std::sync::mpsc::{self, Receiver};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    #[derive(Clone)]
    struct Config {
        checkpoints: Option<Arc<super::sweep_store::SweepStore>>,
        metadata_endpoints: Vec<String>,
        group: Option<String>,
        all_groups: bool,
        workers: usize,
        active_groups: usize,
        batch_pages: usize,
        interval: Duration,
        sweep_interval: Duration,
        scrub_interval: Duration,
        scrub_spread_percent: u64,
        metadata: MetaClientOptions,
        replica: ReplicaClientOptions,
        transfer_limit: Option<Arc<RepairTransferLimit>>,
        retirement_identity: Option<MetaGroupIdentity>,
    }

    fn number(name: &str, default: u64, min: u64, max: u64) -> Result<u64, String> {
        let raw = std::env::var(name).unwrap_or_else(|_| default.to_string());
        let value = raw.parse::<u64>().map_err(|_| format!("invalid {name}"))?;
        if !(min..=max).contains(&value) {
            return Err(format!("{name} must be between {min} and {max}"));
        }
        Ok(value)
    }

    impl Config {
        fn from_env() -> Result<Self, String> {
            let raw = std::env::var("MATRIXOBJECT_REPAIR_METADATA_ENDPOINTS")
                .map_err(|_| "missing repair metadata endpoints".to_string())?;
            let metadata_endpoints: Vec<_> =
                raw.split(',').map(str::trim).map(str::to_owned).collect();
            if metadata_endpoints.is_empty()
                || metadata_endpoints.len() > 7
                || metadata_endpoints.iter().any(String::is_empty)
                || metadata_endpoints
                    .iter()
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
                    != metadata_endpoints.len()
            {
                return Err(
                    "repair metadata endpoints must be one through seven distinct sockets".into(),
                );
            }
            let group = std::env::var("MATRIXOBJECT_REPAIR_GROUP").ok();
            let all_groups = match std::env::var("MATRIXOBJECT_REPAIR_ALL_GROUPS") {
                Ok(value) if value == "1" => true,
                Ok(_) => return Err("repair all-groups flag must be 1".into()),
                Err(std::env::VarError::NotPresent) => false,
                Err(_) => return Err("invalid repair all-groups flag".into()),
            };
            if all_groups == group.is_some() {
                return Err("configure exactly one repair group mode".into());
            }
            if group.as_ref().is_some_and(|group| {
                group.is_empty()
                    || group.len() > 128
                    || !group
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
            }) {
                return Err("invalid repair group".into());
            }
            let workers = number("MATRIXOBJECT_REPAIR_WORKERS", 4, 1, 16)? as usize;
            let active_groups = number("MATRIXOBJECT_REPAIR_ACTIVE_GROUPS", 32, 1, 128)? as usize;
            let batch_pages = number("MATRIXOBJECT_REPAIR_BATCH_PAGES", 16, 1, 64)? as usize;
            let aggregate_rate = std::num::NonZeroU32::new(
                number("MATRIXOBJECT_REPAIR_TRANSFER_MIB_PER_SEC", 0, 0, 65_536)? as u32,
            );
            let destination_rate = std::num::NonZeroU32::new(
                number("MATRIXOBJECT_REPAIR_DESTINATION_MIB_PER_SEC", 0, 0, 65_536)? as u32,
            );
            let transfer_limit = if let Some(rate) = destination_rate {
                Some(Arc::new(RepairTransferLimit::with_destination_limit(aggregate_rate, rate)))
            } else {
                aggregate_rate.map(|rate| Arc::new(RepairTransferLimit::new(rate)))
            };
            let interval =
                Duration::from_millis(number("MATRIXOBJECT_REPAIR_INTERVAL_MS", 500, 100, 60_000)?);
            let sweep_interval = Duration::from_millis(number(
                "MATRIXOBJECT_REPAIR_SWEEP_INTERVAL_MS",
                300_000,
                1_000,
                86_400_000,
            )?);
            let scrub_interval = Duration::from_secs(number(
                "MATRIXOBJECT_REPAIR_SCRUB_INTERVAL_SECS",
                86_400,
                3_600,
                604_800,
            )?);
            let tls = ApiTlsConfig::from_env("MATRIXOBJECT_CLIENT")
                .map_err(|error| format!("invalid repair TLS configuration: {error}"))?;
            let retirement_identity = match std::env::var_os("MATRIXOBJECT_REPAIR_RETIREMENT_IDENTITY_FILE") {
                None => None,
                Some(path) => {
                    use prost::Message;
                    use std::io::Read;
                    if tls.is_none() || !all_groups {
                        return Err("native retirement requires TLS and all-groups repair mode".into());
                    }
                    let mut payload = Vec::new();
                    std::fs::File::open(path).map_err(|error| error.to_string())?
                        .take(16_385).read_to_end(&mut payload).map_err(|error| error.to_string())?;
                    if payload.len() > 16_384 {
                        return Err("retirement metadata identity exceeds its bound".into());
                    }
                    let identity = MetaGroupIdentity::decode(payload.as_slice())
                        .map_err(|error| error.to_string())?;
                    identity.validate().map_err(|error| error.to_string())?;
                    Some(identity)
                }
            };
            let metadata = MetaClientOptions {
                tls: tls.clone(),
                connect_timeout: Duration::from_secs(1),
                read_timeout: Duration::from_secs(5),
                ..Default::default()
            };
            let replica = ReplicaClientOptions {
                tls,
                connect_timeout: Duration::from_secs(1),
                ..Default::default()
            };
            let checkpoints = std::env::var_os("MATRIXOBJECT_REPAIR_CHECKPOINT_DIR")
                .map(|root| super::sweep_store::SweepStore::open(root.into()).map(Arc::new))
                .transpose()
                .map_err(|e| format!("cannot open sweep checkpoint directory: {e}"))?;
            Ok(Self {
                checkpoints,
                metadata_endpoints,
                group,
                all_groups,
                workers,
                active_groups,
                batch_pages,
                interval,
                sweep_interval,
                scrub_interval,
                scrub_spread_percent: number("MATRIXOBJECT_REPAIR_SCRUB_SPREAD_PERCENT", 0, 0, 100)?,
                metadata,
                replica,
                transfer_limit,
                retirement_identity,
            })
        }
    }

    #[derive(PartialEq, Eq)]
    struct GroupRoute {
        fingerprint: [u8; 32],
        endpoints: Vec<String>,
        quorum: usize,
    }

    enum StepError {
        Retry(String),
        Stop(String),
    }

    struct StepReport {
        scanned: usize,
        installed: usize,
        blocked: bool,
        completed: bool,
    }

    fn step(
        config: &Config,
        group: &str,
        metadata: &mut Option<RemoteMetaClient>,
        active: &mut Option<RemoteReplicaSet>,
        binding: &mut Option<GroupRoute>,
        cursor: &mut Option<PageId>,
        scrub: &mut bool,
    ) -> Result<StepReport, StepError> {
        if metadata.is_none() {
            *metadata = Some(
                RemoteMetaClient::connect_catalog(&config.metadata_endpoints, &config.metadata)
                    .map_err(|error| StepError::Retry(error.to_string()))?,
            );
        }
        let route = match metadata.as_mut().unwrap().read_chunk_route(group) {
            Ok(route) => route,
            Err(error) => {
                *metadata = None;
                return Err(StepError::Retry(error.to_string()));
            }
        };
        let (endpoints, _) = route
            .standalone_star_route()
            .map_err(|error| StepError::Stop(error.to_string()))?
            .ok_or_else(|| StepError::Stop("repair group is not fixed Star membership".into()))?;
        let quorum = endpoints.len() / 2 + 1;
        let fingerprint = matrixobjectstore_rs::chunk_integrity::sha256(
            &prost::Message::encode_to_vec(&route),
        );
        if binding
            .as_ref()
            .is_none_or(|current| current.fingerprint != fingerprint || current.endpoints != endpoints || current.quorum != quorum)
        {
            *active = None;
            *cursor = None;
            if let Some(store) = &config.checkpoints {
                if binding.is_none() {
                    if let Some((page, mode)) = store.load(group, &fingerprint)
                        .map_err(|e| StepError::Retry(format!("load sweep checkpoint: {e}")))?
                    {
                        *cursor = Some(page);
                        *scrub = mode;
                    }
                } else {
                    store.save(group, &fingerprint, None, *scrub)
                        .map_err(|e| StepError::Stop(format!("clear old sweep checkpoint: {e}")))?;
                }
            }
            *binding = Some(GroupRoute {
                fingerprint,
                endpoints: endpoints.clone(),
                quorum,
            });
        }
        if active.is_none() {
            let mut replicas = RemoteReplicaSet::connect(&endpoints, quorum, quorum, &config.replica)
                .map_err(|error| StepError::Retry(error.to_string()))?;
            replicas.set_repair_transfer_limit(config.transfer_limit.clone());
            *active = Some(replicas);
        }
        let replicas = active.as_mut().unwrap();
        let batch = if *scrub {
            replicas.repair_inventory_batch(cursor.as_ref(), config.batch_pages)
        } else {
            replicas.repair_inventory_batch_head_first(cursor.as_ref(), config.batch_pages)
        }
        .map_err(|error| StepError::Retry(error.to_string()))?;
        if batch.pages.iter().any(|entry| {
            entry.result.as_ref().is_ok_and(|report| {
                report
                    .members
                    .iter()
                    .any(|status| matches!(status, PageRepairStatus::Unconfirmed(_)))
            })
        }) {
            return Err(StepError::Stop(
                "repair commit has an unconfirmed result; inspect the destination before retrying"
                    .into(),
            ));
        }
        let installed = batch
            .pages
            .iter()
            .filter_map(|entry| entry.result.as_ref().ok())
            .flat_map(|report| &report.members)
            .filter(|status| matches!(status, PageRepairStatus::Installed))
            .count();
        let scanned = batch.pages.len();
        let blocked = batch.blocked;
        *cursor = if blocked {
            // Skip this unresolved page only for the current sweep. Resetting at
            // the end revisits it without starving identities that sort after it.
            batch.pages.last().map(|entry| entry.page.clone())
        } else if batch.has_more {
            batch.resume_after
        } else {
            None
        };
        if let Some(store) = &config.checkpoints {
            store.save(group, &fingerprint, cursor.as_ref(), *scrub)
                .map_err(|e| StepError::Stop(format!("save sweep checkpoint: {e}")))?;
        }
        Ok(StepReport {
            scanned,
            installed,
            blocked,
            completed: cursor.is_none(),
        })
    }

    struct GroupState {
        group: String,
        binding: Option<GroupRoute>,
        cursor: Option<PageId>,
        sweep_scanned: usize,
        sweep_installed: usize,
        sweep_blocked: usize,
        retry_delay: Duration,
        next_scrub: Instant,
        scrub_cycle: u64,
        scrub: bool,
        next_at: Instant,
        stopped: bool,
    }

    fn scrub_delay(group: &str, cycle: u64, interval: Duration, percent: u64) -> Duration {
        let spread = interval.as_secs() * percent / 100;
        if spread == 0 {
            return interval;
        }
        let digest = matrixobjectstore_rs::chunk_integrity::sha256(format!("{cycle}:{group}").as_bytes());
        let phase = u64::from_le_bytes(digest[..8].try_into().unwrap());
        interval + Duration::from_secs(phase % spread)
    }

    #[test]
    fn scrub_deadlines_are_stable_per_cycle_and_bounded() {
        let interval = Duration::from_secs(3600);
        assert_eq!(scrub_delay("a", 0, interval, 0), interval);
        let mut slots = std::collections::BTreeSet::new();
        for i in 0..1024 {
            let group = format!("group-{i}");
            let delay = scrub_delay(&group, 0, interval, 50);
            assert_eq!(delay, scrub_delay(&group, 0, interval, 50));
            assert!(delay >= interval && delay < interval + interval / 2);
            let full = scrub_delay(&group, 1, interval, 100);
            assert!(full >= interval && full < interval * 2);
            slots.insert(delay.as_secs() / 300);
        }
        assert_eq!(slots.len(), 6);
        assert_ne!(scrub_delay("a", 0, interval, 50), scrub_delay("a", 1, interval, 50));
    }

    impl GroupState {
        fn new(group: String, config: &Config) -> Self {
            let now = Instant::now();
            let delay = scrub_delay(&group, 0, config.scrub_interval, config.scrub_spread_percent);
            Self {
                group,
                binding: None,
                cursor: None,
                sweep_scanned: 0,
                sweep_installed: 0,
                sweep_blocked: 0,
                retry_delay: config.interval,
                next_scrub: now + delay,
                scrub_cycle: 0,
                scrub: false,
                next_at: now,
                stopped: false,
            }
        }

        fn advance(
            &mut self,
            config: &Config,
            metadata: &mut Option<RemoteMetaClient>,
            active: &mut Option<RemoteReplicaSet>,
        ) -> Result<(), String> {
            let wait = match step(
                config,
                &self.group,
                metadata,
                active,
                &mut self.binding,
                &mut self.cursor,
                &mut self.scrub,
            ) {
                Ok(report) => {
                    self.retry_delay = config.interval;
                    self.sweep_scanned = self.sweep_scanned.saturating_add(report.scanned);
                    self.sweep_installed = self.sweep_installed.saturating_add(report.installed);
                    self.sweep_blocked = self
                        .sweep_blocked
                        .saturating_add(usize::from(report.blocked));
                    if report.blocked {
                        eprintln!(
                            "star repair group={} blocked one page in this sweep",
                            self.group
                        );
                    }
                    if report.completed {
                        println!(
                            "star repair sweep group={} scrub={} scanned={} installed={} blocked={}",
                            self.group, self.scrub, self.sweep_scanned, self.sweep_installed, self.sweep_blocked
                        );
                        self.sweep_scanned = 0;
                        self.sweep_installed = 0;
                        self.sweep_blocked = 0;
                        if self.scrub {
                            self.scrub_cycle = self.scrub_cycle.wrapping_add(1);
                            self.next_scrub = Instant::now() + scrub_delay(
                                &self.group,
                                self.scrub_cycle,
                                config.scrub_interval,
                                config.scrub_spread_percent,
                            );
                            self.scrub = false;
                        } else if Instant::now() >= self.next_scrub {
                            self.scrub = true;
                        }
                        config.sweep_interval
                    } else {
                        config.interval
                    }
                }
                Err(StepError::Retry(error)) => {
                    eprintln!("star repair group={} retry: {error}", self.group);
                    let wait = self.retry_delay;
                    self.retry_delay = self
                        .retry_delay
                        .saturating_mul(2)
                        .min(Duration::from_secs(30));
                    wait
                }
                Err(StepError::Stop(error)) => return Err(format!("group={} {error}", self.group)),
            };
            self.next_at = Instant::now() + wait;
            Ok(())
        }
    }

    fn discover_groups(config: &Config) -> Result<Vec<String>, String> {
        let mut metadata =
            RemoteMetaClient::connect_catalog(&config.metadata_endpoints, &config.metadata)
                .map_err(|error| error.to_string())?;
        let mut after: Option<String> = None;
        let mut groups = Vec::new();
        loop {
            let page = metadata
                .list_chunk_routes(after.as_deref(), 32)
                .map_err(|error| error.to_string())?;
            for route in &page.routes {
                if route
                    .standalone_star_route()
                    .map_err(|error| error.to_string())?
                    .is_some()
                {
                    groups.push(route.group.as_ref().unwrap().placement_id.clone());
                }
            }
            if !page.has_more {
                break;
            }
            after = page
                .routes
                .last()
                .map(|route| route.group.as_ref().unwrap().placement_id.clone());
        }
        if groups.is_empty() {
            return Err("metadata catalog has no fixed Star groups".into());
        }
        Ok(groups)
    }

    fn new_groups(
        known: &mut HashSet<String>,
        discovered: Vec<String>,
        workers: usize,
    ) -> impl Iterator<Item = (usize, String)> + '_ {
        discovered.into_iter().filter_map(move |group| {
            let partition = known.len() % workers;
            known.insert(group.clone()).then_some((partition, group))
        })
    }

    #[test]
    fn discovery_assigns_new_groups_once_without_moving_existing_groups() {
        let mut known = HashSet::new();
        let groups = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
        let initial: Vec<_> = new_groups(&mut known, groups(&["b", "d"]), 3).collect();
        assert_eq!(initial, [(0, "b".into()), (1, "d".into())]);
        let refreshed: Vec<_> = new_groups(&mut known, groups(&["a", "b", "c", "c", "d"]), 3).collect();
        assert_eq!(refreshed, [(2, "a".into()), (0, "c".into())]);
        assert_eq!(new_groups(&mut known, groups(&["d", "b"]), 3).count(), 0);
        assert_eq!(new_groups(&mut known, groups(&["a", "c"]), 3).count(), 0);
    }

    fn run_partition(
        config: Config,
        groups: Vec<String>,
        additions: Option<Receiver<String>>,
        remaining: Arc<AtomicUsize>,
    ) -> Result<(), String> {
        let mut metadata = None;
        let mut connections = ConnectionCache::new(config.active_groups);
        let mut states: Vec<_> = groups
            .into_iter()
            .map(|group| GroupState::new(group, &config))
            .collect();
        loop {
            if let Some(additions) = &additions {
                states.extend(additions.try_iter().map(|group| GroupState::new(group, &config)));
            }
            let mut next_at = Instant::now() + Duration::from_secs(1);
            // Partition slots are stable, so cache lookup needs no allocated group key.
            for (index, state) in states.iter_mut().enumerate() {
                if state.stopped {
                    continue;
                }
                if Instant::now() >= state.next_at {
                    let mut active = connections.take(index);
                    if let Err(error) = state.advance(&config, &mut metadata, &mut active) {
                        if !config.all_groups {
                            return Err(error);
                        }
                        eprintln!("star repair stopped: {error}");
                        state.stopped = true;
                        if remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
                            return Err("all repair groups stopped".into());
                        }
                        continue;
                    }
                    if let Some(active) = active {
                        connections.put(index, active);
                    }
                }
                next_at = next_at.min(state.next_at);
            }
            if states.iter().all(|state| state.stopped) {
                std::thread::sleep(Duration::from_secs(1));
                continue;
            }
            std::thread::sleep(
                next_at
                    .saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(100)),
            );
        }
    }

    fn retirement_poll(mut step: impl FnMut() -> bool) {
        const STEPS_PER_POLL: usize = 8;
        for _ in 0..STEPS_PER_POLL {
            if !step() {
                break;
            }
        }
    }

    #[test]
    fn retirement_poll_bounds_backlog_and_stops_when_idle() {
        let backlog = std::cell::Cell::new(11);
        let calls = std::cell::Cell::new(0);
        let step = || {
            calls.set(calls.get() + 1);
            if backlog.get() == 0 {
                return false;
            }
            backlog.set(backlog.get() - 1);
            true
        };
        retirement_poll(step);
        assert_eq!(backlog.get(), 3);
        assert_eq!(calls.get(), 8);
        retirement_poll(step);
        assert_eq!(backlog.get(), 0);
        assert_eq!(calls.get(), 12);
    }

    #[test]
    fn retirement_poll_stops_after_the_first_blocked_step() {
        let mut calls = 0;
        retirement_poll(|| {
            calls += 1;
            false
        });
        assert_eq!(calls, 1);
    }

    fn run_retirement(config: Config, identity: MetaGroupIdentity) {
        let mut cursor = NativeRetirementCursor::default();
        let mut active = None;
        let mut client = None;
        loop {
            retirement_poll(|| {
                let step = (|| -> Result<bool, matrixobjectstore_rs::ObjectError> {
                    if client.is_none() {
                        client = Some(RemoteMetaClient::connect_verified_raft_catalog(
                            &config.metadata_endpoints, &identity, &config.metadata,
                        )?);
                    }
                    let metadata = client.as_mut().unwrap();
                    let entry = metadata.next_native_retirement(cursor)?;
                    let next_stage = entry.as_ref().and_then(|entry| entry.cursor).map(|next| next.stage_id);
                    if let Some((stage_id, position)) = active {
                        if next_stage != Some(stage_id) {
                            if metadata.advance_native_retirement(stage_id, position)? {
                                active = None;
                            }
                            return Ok(true);
                        }
                    }
                    let Some(entry) = entry else {
                        cursor = NativeRetirementCursor::default();
                        return Ok(false);
                    };
                    let next = entry.cursor.expect("metadata client validates retirement cursors");
                    if entry.chunk.is_some() {
                        active = Some((next.stage_id, entry.retirement_position));
                        metadata.apply_native_retirement_members(&entry, &config.replica)?;
                        if metadata.advance_native_retirement(next.stage_id, entry.retirement_position)? {
                            active = None;
                        }
                    }
                    cursor = next;
                    Ok(true)
                })();
                match step {
                    Ok(more) => more,
                    Err(error) => {
                        eprintln!("native retirement will retry: {error}");
                        if let Some((stage_id, _)) = active.take() {
                            // Give independent stages a turn before revisiting the blocked stage.
                            cursor = NativeRetirementCursor { stage_id, allocation_id: u64::MAX };
                        }
                        client = None;
                        false
                    }
                }
            });
            std::thread::sleep(config.interval);
        }
    }

    pub fn run() -> Result<(), String> {
        let config = Config::from_env()?;
        if let Some(identity) = config.retirement_identity.clone() {
            let retirement_config = config.clone();
            std::thread::Builder::new().name("native-retirement".into())
                .spawn(move || run_retirement(retirement_config, identity))
                .map_err(|error| error.to_string())?;
        }
        if !config.all_groups {
            return run_partition(
                config.clone(),
                vec![config.group.unwrap()],
                None,
                Arc::new(AtomicUsize::new(1)),
            );
        }
        let mut retry_delay = config.interval;
        let groups = loop {
            match discover_groups(&config) {
                Ok(groups) => break groups,
                Err(error)
                    if error == "metadata catalog has no fixed Star groups"
                        || error.contains("does not implement this request") =>
                {
                    return Err(error)
                }
                Err(error) => {
                    eprintln!("star repair catalog retry: {error}");
                    std::thread::sleep(retry_delay);
                    retry_delay = retry_delay.saturating_mul(2).min(Duration::from_secs(30));
                }
            }
        };
        let remaining = Arc::new(AtomicUsize::new(groups.len()));
        let count = config.workers;
        let mut known = HashSet::new();
        let mut partitions = vec![Vec::new(); count];
        for (partition, group) in new_groups(&mut known, groups, count) {
            partitions[partition].push(group);
        }
        let (sender, receiver) = mpsc::channel();
        let mut additions = Vec::with_capacity(count);
        let mut handles = Vec::with_capacity(count);
        for partition in partitions {
            let (add, added) = mpsc::channel();
            additions.push(add);
            let config = config.clone();
            let sender = sender.clone();
            let remaining = Arc::clone(&remaining);
            handles.push(std::thread::spawn(move || {
                if let Err(error) = run_partition(config, partition, Some(added), remaining) {
                    let _ = sender.send(error);
                }
            }));
        }
        drop(sender);
        const DISCOVERY_INTERVAL: Duration = Duration::from_secs(30);
        let mut next_discovery = Instant::now() + DISCOVERY_INTERVAL;
        loop {
            match receiver.recv_timeout(Duration::from_secs(1)) {
                Ok(error) => return Err(error),
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    return Err("repair workers stopped".into());
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    if handles.iter().any(std::thread::JoinHandle::is_finished) {
                        return Err("repair worker stopped unexpectedly".into());
                    }
                    if Instant::now() >= next_discovery {
                        match discover_groups(&config) {
                            Ok(groups) => {
                                for (partition, group) in new_groups(&mut known, groups, count) {
                                    remaining.fetch_add(1, Ordering::AcqRel);
                                    additions[partition].send(group)
                                        .map_err(|_| "repair worker stopped during discovery")?;
                                }
                            }
                            Err(error) => eprintln!("star repair catalog refresh will retry: {error}"),
                        }
                        next_discovery = Instant::now() + DISCOVERY_INTERVAL;
                    }
                }
            }
        }
    }
}

#[cfg(all(feature = "meta-server", feature = "replica-server"))]
fn main() {
    if let Err(error) = worker::run() {
        eprintln!("star repair stopped: {error}");
        std::process::exit(2);
    }
}
