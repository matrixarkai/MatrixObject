// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use crate::cluster::connections::Completion;
use crate::cluster::log_chunk_store::MAX_GROUP_REQUESTS;
#[cfg(test)]
use crate::cluster::native_storage_authority::OwnershipSyncTimings;
use std::sync::atomic::AtomicUsize;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::TryLockError;
use std::thread::JoinHandle;

const MAX_GROUP_MUTATIONS: usize = 64;
type ResultReply = Result<ReplicaReply, ObjectError>;

struct Job {
    request: Option<ReplicaRequest>,
    result: Option<ResultReply>,
    wire_bytes: usize,
    reply: ReplyTarget,
    offer: Option<Offer>,
    coalescing_deadline: Option<std::time::Instant>,
    #[cfg(test)]
    offered_at: Option<std::time::Instant>,
    #[cfg(test)]
    batch_admission: Option<std::time::Duration>,
}

impl Job {
    fn admitted_to_batch(self) -> Self {
        #[cfg(test)]
        {
            let mut job = self;
            job.batch_admission = job.offered_at.map(|offered| offered.elapsed());
            job
        }
        #[cfg(not(test))]
        self
    }

    fn finish(self, result: ResultReply) {
        // The writer still owns the batch, but this job no longer has work queued.
        drop(self.offer);
        #[cfg(test)]
        {
            static REUSE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            if *REUSE.get_or_init(|| {
                std::env::var("MATRIXOBJECT_TEST_REUSE_REPLICA_REQUEST_BUFFER").as_deref() == Ok("true")
            }) {
                self.reply.finish_reusing_request(result, self.request);
                return;
            }
        }
        self.reply.finish(result);
    }
}

pub(super) enum ReplyTarget {
    Inline,
    Channel(SyncSender<ResultReply>),
    Deferred {
        completion: Completion,
        counters: Arc<NodeCounters>,
        max_payload_bytes: usize,
    },
    #[cfg(test)]
    TestCallback(Box<dyn FnOnce(ResultReply) + Send>),
}
impl ReplyTarget {
    #[cfg(test)]
    fn finish_reusing_request(self, result: ResultReply, request: Option<ReplicaRequest>) {
        use crate::cluster::wire::{put_header, HEADER_BYTES};
        use prost::Message;

        match (self, result, request) {
            (
                Self::Deferred { completion, counters, max_payload_bytes },
                Ok(ReplicaReply::LogOp(reply)),
                Some(ReplicaRequest::LogOp(mut request)),
            ) => {
                let payload = reply.encoded_len();
                let capacity = request.data.capacity();
                if payload <= max_payload_bytes && capacity <= 8192
                    && HEADER_BYTES + payload <= capacity && completion.covers_reused_capacity(capacity)
                {
                    request.data.clear();
                    put_header(&mut request.data, StatusCode::Ok as u8, payload);
                    reply.encode_raw(&mut request.data);
                    static TRACE_REUSE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
                    if *TRACE_REUSE.get_or_init(|| {
                        std::env::var_os("MATRIXOBJECT_TEST_TRACE_REUSED_REPLICA_REPLY").is_some()
                    }) {
                        eprintln!("NATIVE_REUSED_REPLICA_REPLY capacity={capacity}");
                    }
                    completion.finish_reused(request.data);
                } else {
                    drop(request);
                    completion.finish(encode_frame_result(Ok(ReplicaReply::LogOp(reply)), &counters, max_payload_bytes));
                }
            }
            (target, result, _) => target.finish(result),
        }
    }


    fn finish(self, result: ResultReply) {
        match self {
            Self::Inline => unreachable!("inline replies are returned to the current executor"),
            Self::Channel(reply) => {
                let _ = reply.send(result);
            }
            Self::Deferred {
                completion,
                counters,
                max_payload_bytes,
            } => {
                completion.finish(encode_frame_result(result, &counters, max_payload_bytes));
            }
            #[cfg(test)]
            Self::TestCallback(reply) => reply(result),
        }
    }
}

pub(super) struct Committer {
    replica: Arc<Mutex<NodeReplica>>,
    // Keep mutations ordered when a fresh create releases the replica lock.
    writer: Arc<Mutex<()>>,
    offered_requests: Arc<AtomicUsize>,
    sender: Option<SyncSender<Job>>,
    worker: Option<JoinHandle<()>>,
    ownership_dwell: std::time::Duration,
    max_payload_bytes: usize,
}

struct Offer(Arc<AtomicUsize>);
impl Offer {
    fn new(counter: &Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self(Arc::clone(counter))
    }
}
impl Drop for Offer {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

pub(super) fn eligible(request: &ReplicaRequest) -> bool {
    matches!(
        request,
        ReplicaRequest::WriteChunk { .. }
            | ReplicaRequest::WriteChunkIfSequence { .. }
            | ReplicaRequest::WriteChunkIfSequenceDigest { .. }
            | ReplicaRequest::WriteChunkIfState { .. }
            | ReplicaRequest::WriteChunkBatchIfSequence { .. }
            | ReplicaRequest::WriteChunkBatchIfSequenceDigest { .. }
            | ReplicaRequest::DiscardChunk { .. }
            | ReplicaRequest::DiscardChunkIfSequence { .. }
            | ReplicaRequest::FenceNamespace(_)
    ) || matches!(request, ReplicaRequest::LogOp(op) if op.is_mutation())
}

/// Hand out handles for the chunks this group dirtied. Called with the replica lock held.
fn take_log_syncs(
    guard: &mut NodeReplica,
    pending: &mut Vec<crate::cluster::log_chunk_store::PendingSync>,
) -> Result<(), ObjectError> {
    match guard.log_chunks.as_mut() {
        Some(store) if store.has_dirty() => store.take_pending_syncs_into(pending),
        _ => Ok(()),
    }
}

/// Make the handles durable with the replica lock RELEASED (a slow sync must not make the heartbeat
/// skip its beat), then take the lock only to note the lengths, or to fail the node.
fn finish_log_syncs(
    replica: &Mutex<NodeReplica>,
    pending: &[crate::cluster::log_chunk_store::PendingSync],
) -> Result<(), ObjectError> {
    if pending.is_empty() {
        return Ok(());
    }
    let outcome = crate::cluster::log_chunk_store::sync_pending(pending);
    let Ok(mut guard) = replica.lock() else {
        return Err(ObjectError::Corruption(
            "replica state lock is poisoned".into(),
        ));
    };
    match outcome {
        Ok(()) => {
            if let Some(store) = guard.log_chunks.as_mut() {
                store.note_synced(pending);
            }
            Ok(())
        }
        Err(error) => {
            guard.health.fail();
            Err(error)
        }
    }
}

fn mutation_count(request: &ReplicaRequest) -> usize {
    match request {
        ReplicaRequest::WriteChunkBatchIfSequence { writes }
        | ReplicaRequest::WriteChunkBatchIfSequenceDigest { writes } => writes.len().max(1),
        _ => 1,
    }
}

impl Committer {
    #[cfg(test)]
    pub(super) fn start(
        replica: Arc<Mutex<NodeReplica>>,
        max_payload_bytes: usize,
    ) -> std::io::Result<Arc<Self>> {
        Self::start_with_deferred(replica, max_payload_bytes, false)
    }

    pub(super) fn start_with_deferred(
        replica: Arc<Mutex<NodeReplica>>,
        max_payload_bytes: usize,
        deferred: bool,
    ) -> std::io::Result<Arc<Self>> {
        // Deferred jobs retain the originating connection's bounded input charge.
        let (sender, receiver) = mpsc::sync_channel(if deferred { MAX_GROUP_REQUESTS } else { 0 });
        let worker_replica = Arc::clone(&replica);
        let writer = Arc::new(Mutex::new(()));
        let worker_writer = Arc::clone(&writer);
        let offered_requests = Arc::new(AtomicUsize::new(0));
        let configured_dwell = std::env::var_os("MATRIXOBJECT_REPLICA_OWNERSHIP_DWELL_US");
        #[cfg(test)]
        let configured_dwell = configured_dwell
            .or_else(|| std::env::var_os("MATRIXOBJECT_TEST_OWNERSHIP_DWELL_US"));
        let ownership_dwell = parse_ownership_dwell(configured_dwell.as_deref())?;
        let worker = std::thread::Builder::new()
            .name("star-journal-sync".into())
            .spawn(move || run(
                receiver, worker_replica, worker_writer, max_payload_bytes,
            ))?;
        Ok(Arc::new(Self {
            replica,
            writer,
            offered_requests,
            sender: Some(sender),
            worker: Some(worker),
            ownership_dwell,
            max_payload_bytes,
        }))
    }

    pub(super) fn request(&self, request: ReplicaRequest, wire_bytes: usize) -> ResultReply {
        if wire_bytes > self.max_payload_bytes
            || !eligible(&request)
            || mutation_count(&request) > MAX_GROUP_MUTATIONS
        {
            return Err(ObjectError::InvalidArgument(
                "invalid grouped replica request".into(),
            ));
        }
        if self
            .worker
            .as_ref()
            .is_none_or(|worker| worker.is_finished())
        {
            return Err(self.stopped("replica journal worker stopped"));
        }
        #[cfg(test)]
        let offered_at = fresh_create(&request).and_then(|_| trace_durability_start());
        // An idle request uses the executor already handling its frame. Once a
        // request is offered, new requests join that backlog rather than barging
        // ahead with repeated individual synchronizations.
        let writer = if self.offered_requests.load(Ordering::Acquire) == 0 {
            match self.writer.try_lock() {
                Ok(writer) => Some(writer),
                Err(TryLockError::WouldBlock) => None,
                Err(TryLockError::Poisoned(_)) => {
                    return Err(self.stopped("replica mutation lock is poisoned"));
                }
            }
        } else {
            None
        };
        if let Some(writer) = writer {
            #[cfg(test)]
            let lock_started = trace_durability_start();
            match self.replica.try_lock() {
                Ok(mut guard) => {
                    if self.offered_requests.load(Ordering::Acquire) == 0 {
                        #[cfg(test)]
                        let timing = lock_started.and_then(|start| {
                            let op = fresh_create(&request)?;
                            let apply = std::time::Instant::now();
                            let pre_apply = apply.duration_since(offered_at.unwrap_or(start));
                            Some(((op.volume, op.chunk), pre_apply, apply.duration_since(start), apply))
                        });
                        let before = guard
                            .journal
                            .as_ref()
                            .map(|journal| journal.logical_length());
                        let result = if fresh_create(&request).is_some() {
                            let mut job = Job {
                                request: Some(request),
                                result: None,
                                wire_bytes,
                                reply: ReplyTarget::Inline,
                                offer: None,
                                coalescing_deadline: None,
                                #[cfg(test)]
                                offered_at: None,
                                #[cfg(test)]
                                batch_admission: None,
                            };
                            let health = Arc::clone(&guard.health);
                            guard = apply_jobs(
                                &self.replica, guard, std::slice::from_mut(&mut job),
                                self.max_payload_bytes, &health, crate::log_chunk::sync_log_directory,
                                crate::cluster::native_storage_authority::PendingOwnershipSync::sync_with_timings,
                            )?;
                            job.result.unwrap()
                        } else {
                            apply_queued(&mut guard, request, self.max_payload_bytes)
                        };
                        finish_mutations(&mut guard, before, finish_deferred_journal)?;
                        let mut first = None;
                        let mut pending = Vec::new();
                        if let Some(store) = guard.log_chunks.as_mut() {
                            store.drain_pending_syncs(|sync| {
                                if let Some(first) = first.take() {
                                    pending.push(first);
                                }
                                if pending.is_empty() {
                                    first = Some(sync);
                                } else {
                                    pending.push(sync);
                                }
                            })?;
                        }
                        drop(guard);
                        drop(writer);
                        let handles = if pending.is_empty() { first.as_slice() } else { &pending };
                        #[cfg(test)]
                        let sync_started = timing.as_ref().map(|_| std::time::Instant::now());
                        let synced = finish_log_syncs(&self.replica, handles);
                        #[cfg(test)]
                        if let Some(((chunk, pre_apply, lock, apply), sync)) = timing.zip(sync_started) {
                            trace_replica_durability(
                                chunk, 1, pre_apply, lock, sync.duration_since(apply), sync.elapsed(),
                                synced.is_ok() && result.is_ok(),
                            );
                        }
                        synced?;
                        return result;
                    }
                }
                Err(TryLockError::Poisoned(_)) => {
                    return Err(ObjectError::Corruption(
                        "replica state lock is poisoned".into(),
                    ));
                }
                Err(TryLockError::WouldBlock) => {}
            }
        }
        let offer = Offer::new(&self.offered_requests);
        let (reply, receive) = mpsc::sync_channel(1);
        let coalescing_deadline = self.coalescing_deadline(&request);
        self.sender
            .as_ref()
            .unwrap()
            .send(Job {
                request: Some(request),
                result: None,
                wire_bytes,
                reply: ReplyTarget::Channel(reply),
                offer: Some(offer),
                coalescing_deadline,
                #[cfg(test)]
                offered_at,
                #[cfg(test)]
                batch_admission: None,
            })
            .map_err(|_| self.stopped("replica journal worker stopped"))?;
        receive.recv().map_err(|_| {
            self.stopped("replica journal worker stopped before confirming persistence")
        })?
    }

    fn coalescing_deadline(&self, request: &ReplicaRequest) -> Option<std::time::Instant> {
        (!self.ownership_dwell.is_zero() && fresh_create(request).is_some())
            .then(|| std::time::Instant::now() + self.ownership_dwell)
    }

    /// Submit without waiting for durability. Deliver the reply only after sync.
    /// Queue saturation still blocks admission, retaining the connection byte charge.
    pub(super) fn submit(
        &self,
        request: ReplicaRequest,
        wire_bytes: usize,
        reply: ReplyTarget,
    ) {
        if wire_bytes > self.max_payload_bytes
            || !eligible(&request)
            || mutation_count(&request) > MAX_GROUP_MUTATIONS
        {
            reply.finish(Err(ObjectError::InvalidArgument(
                "invalid grouped replica request".into(),
            )));
            return;
        }
        if self
            .worker
            .as_ref()
            .is_none_or(|worker| worker.is_finished())
        {
            reply.finish(Err(self.stopped("replica journal worker stopped")));
            return;
        }
        #[cfg(test)]
        let offered_at = fresh_create(&request).and_then(|_| trace_durability_start());
        let job = Job {
            coalescing_deadline: self.coalescing_deadline(&request),
            request: Some(request),
            result: None,
            wire_bytes,
            reply,
            offer: Some(Offer::new(&self.offered_requests)),
            #[cfg(test)]
            offered_at,
            #[cfg(test)]
            batch_admission: None,
        };
        if let Err(error) = self.sender.as_ref().unwrap().send(job) {
            error
                .0
                .finish(Err(self.stopped("replica journal worker stopped")));
        }
    }

    fn stopped(&self, message: &str) -> ObjectError {
        if let Ok(guard) = self.replica.lock() {
            guard.health.fail();
        }
        ObjectError::Corruption(message.into())
    }
}

impl Drop for Committer {
    fn drop(&mut self) {
        drop(self.sender.take());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn collect_ready(
    receiver: &Receiver<Job>,
    mut buffered: Option<Job>,
    jobs: &mut Vec<Job>,
    max_payload_bytes: usize,
) -> Option<Job> {
    let mut bytes = jobs[0].wire_bytes;
    let mut mutations = mutation_count(jobs[0].request.as_ref().unwrap());
    while jobs.len() < MAX_GROUP_REQUESTS {
        let Some(job) = buffered.take().or_else(|| receiver.try_recv().ok()) else {
            break;
        };
        let next_mutations =
            mutations.saturating_add(mutation_count(job.request.as_ref().unwrap()));
        if next_mutations > MAX_GROUP_MUTATIONS {
            return Some(job);
        }
        let Some(next) = bytes
            .checked_add(job.wire_bytes)
            .filter(|next| *next <= max_payload_bytes)
        else {
            return Some(job);
        };
        bytes = next;
        mutations = next_mutations;
        jobs.push(job.admitted_to_batch());
    }
    None
}

fn parse_ownership_dwell(value: Option<&std::ffi::OsStr>) -> std::io::Result<std::time::Duration> {
    let Some(value) = value else {
        return Ok(std::time::Duration::ZERO);
    };
    let micros = value.to_str().and_then(|value| value.parse::<u64>().ok())
        .filter(|&value| value <= 1000)
        .ok_or_else(|| std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "MATRIXOBJECT_REPLICA_OWNERSHIP_DWELL_US must be an integer from 0 to 1000",
        ))?;
    Ok(std::time::Duration::from_micros(micros))
}

fn run(
    receiver: Receiver<Job>,
    replica: Arc<Mutex<NodeReplica>>,
    writer: Arc<Mutex<()>>,
    max_payload_bytes: usize,
) {
    if std::env::var("MATRIXOBJECT_REPLICA_PIPELINED_FRESH_HANDOFF").as_deref() == Ok("true") {
        return run_pipelined_fresh(receiver, replica, writer, max_payload_bytes);
    }
    let mut pending = None;
    let mut jobs = Vec::with_capacity(MAX_GROUP_REQUESTS);
    let mut sync_handles = Vec::new();
    loop {
        let first = match pending.take().or_else(|| receiver.recv().ok()) {
            Some(job) => job,
            None => return,
        };
        #[cfg(test)]
        let queue_trace = first.offered_at.and_then(|offered| {
            let op = first.request.as_ref().and_then(fresh_create)?;
            let dequeued = std::time::Instant::now();
            Some(((op.volume, op.chunk), dequeued.duration_since(offered), dequeued))
        });
        // Time already spent in the queue counts toward the batching wait.
        let buffered = first.coalescing_deadline.and_then(|deadline| {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                None
            } else {
                receiver.recv_timeout(remaining).ok()
            }
        });
        #[cfg(test)]
        let queue_trace = queue_trace.map(|(chunk, queued, dequeued)| {
            let locking = std::time::Instant::now();
            (chunk, queued, locking.duration_since(dequeued), locking)
        });
        jobs.push(first);
        let Ok(writer_guard) = writer.lock() else {
            if let Ok(guard) = replica.lock() {
                guard.health.fail();
            }
            return;
        };
        #[cfg(test)]
        let queue_trace = queue_trace.map(|(chunk, queued, dwell, locking)| {
            (chunk, queued, dwell, locking.elapsed())
        });
        commit_jobs_with_ready(
            &replica,
            &mut jobs,
            max_payload_bytes,
            &mut sync_handles,
            |jobs| {
                // Requests offered while the previous owner held the state lock
                // can share this synchronization. Collection never waits for arrivals.
                pending = collect_ready(&receiver, buffered, jobs, max_payload_bytes);
            },
            finish_deferred_journal,
        );
        drop(writer_guard);
        #[cfg(test)]
        if let Some(((volume, chunk), queued, dwell, writer_wait)) = queue_trace {
            eprintln!(
                "NATIVE_REPLICA_QUEUE volume={volume} chunk={chunk} queued_ns={} batching_ns={} writer_wait_ns={}",
                queued.as_nanos(), dwell.as_nanos(), writer_wait.as_nanos(),
            );
        }
    }
}

fn run_pipelined_fresh(
    receiver: Receiver<Job>,
    replica: Arc<Mutex<NodeReplica>>,
    writer: Arc<Mutex<()>>,
    limit: usize,
) {
    let mut pending = None;
    let mut jobs = Vec::with_capacity(MAX_GROUP_REQUESTS);
    let mut next = Vec::with_capacity(MAX_GROUP_REQUESTS);
    let mut sync_handles = Vec::new();
    let mut reply_scratch = Vec::with_capacity(MAX_GROUP_REQUESTS);
    let mut reserved = false;
    loop {
        if jobs.is_empty() {
            let Some(first) = pending.take().or_else(|| receiver.recv().ok()) else {
                return;
            };
            jobs.push(first.admitted_to_batch());
        }
        #[cfg(test)]
        let queue_trace = jobs.first().and_then(|first| {
            let offered = first.offered_at?;
            let op = first.request.as_ref().and_then(fresh_create)?;
            let dequeued = std::time::Instant::now();
            Some(((op.volume, op.chunk), dequeued.saturating_duration_since(offered), dequeued))
        });
        if !reserved && pending.is_none() {
            pending = jobs[0].coalescing_deadline.and_then(|deadline| {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    None
                } else {
                    receiver.recv_timeout(remaining).ok()
                }
            });
        }
        #[cfg(test)]
        let queue_trace = queue_trace.map(|(chunk, queued, dequeued)| {
            let locking = std::time::Instant::now();
            (chunk, queued, locking.duration_since(dequeued), locking)
        });
        let Ok(turn) = writer.lock() else {
            if let Ok(guard) = replica.lock() {
                guard.health.fail();
            }
            return;
        };
        #[cfg(test)]
        let queue_trace = queue_trace.map(|(chunk, queued, dwell, locking)| (chunk, queued, dwell, locking.elapsed()));
        match commit_pipelined_fresh(&replica, &mut jobs, &mut next, &receiver, &mut pending, reserved, limit, &mut reply_scratch) {
            Ok(Some(next_reserved)) => {
                reserved = next_reserved;
                std::mem::swap(&mut jobs, &mut next);
            }
            Ok(None) => {
                commit_jobs_with_ready(&replica, &mut jobs, limit, &mut sync_handles, |_| {}, finish_deferred_journal);
            }
            Err(error) => {
                if let Ok(guard) = replica.lock() {
                    guard.health.fail();
                }
                for job in jobs.drain(..).chain(next.drain(..)).chain(pending.take()) {
                    job.finish(Err(ObjectError::Corruption(error.to_string())));
                }
                return;
            }
        }
        // Reserved successor jobs still hold their offers, preventing an inline
        // writer from taking the replica between these two batches.
        drop(turn);
        #[cfg(test)]
        if let Some(((volume, chunk), queued, dwell, writer_wait)) = queue_trace {
            eprintln!(
                "NATIVE_REPLICA_QUEUE volume={volume} chunk={chunk} queued_ns={} batching_ns={} writer_wait_ns={}",
                queued.as_nanos(), dwell.as_nanos(), writer_wait.as_nanos(),
            );
        }
    }
}

fn commit_pipelined_fresh(
    replica: &Mutex<NodeReplica>,
    jobs: &mut Vec<Job>,
    next: &mut Vec<Job>,
    receiver: &Receiver<Job>,
    pending: &mut Option<Job>,
    reserved: bool,
    limit: usize,
    reply_scratch: &mut Vec<Result<crate::cluster::log_op::LogOpReply, ObjectError>>,
) -> Result<Option<bool>, ObjectError> {
    let lock = || replica.lock().map_err(|_| ObjectError::Corruption("replica state lock is poisoned".into()));
    let io_error = |error: std::io::Error| ObjectError::Corruption(error.to_string());
    #[cfg(test)]
    let locking = std::time::Instant::now();
    let mut guard = lock()?;
    #[cfg(test)]
    let lock_time = locking.elapsed();
    if !reserved {
        *pending = collect_ready(receiver, pending.take(), jobs, limit);
    }
    let Some(requests) = fresh_batch_requests(jobs) else {
        return Ok(None);
    };
    let requests = &requests[..jobs.len()];
    if !reserved && (guard.health.maintenance() || guard.log_chunks.is_none()) {
        return Ok(None);
    }
    check_replica_health(&mut guard)?;
    #[cfg(test)]
    let timings = OwnershipSyncTimings::default();
    #[cfg(test)]
    let start = std::time::Instant::now();
    let mut batch = if reserved {
        guard.log_chunks.as_mut().unwrap().stage_handed_off_reservations(requests)
    } else {
        let Some(reservation) = guard.log_chunks.as_mut().unwrap().prepare_fresh_batch_reservations(requests)? else {
            return Ok(None);
        };
        drop(guard);
        let synced = reservation.sync_with_timings(#[cfg(test)] Some(&timings));
        guard = lock()?;
        check_replica_health(&mut guard)?;
        guard.log_chunks.as_mut().unwrap().finish_fresh_batch_reservations(requests, synced)?
    };
    #[cfg(test)]
    let reservation = start.elapsed();
    #[cfg(test)]
    let ready_timings = OwnershipSyncTimings::default();
    #[cfg(test)]
    let mut files = std::time::Duration::ZERO;
    #[cfg(test)]
    let mut directory_time = std::time::Duration::ZERO;
    #[cfg(test)]
    let mut ready_time = std::time::Duration::ZERO;
    #[cfg(test)]
    let mut ready_reacquire = std::time::Duration::ZERO;
    #[cfg(test)]
    let ready_finish_started;
    let mut next_reserved = false;
    let replies = if batch.needs_directory_sync() {
        let directory = guard.log_chunks.as_ref().unwrap().fresh_batch_directory();
        drop(guard);
        #[cfg(test)]
        let start = std::time::Instant::now();
        batch.sync_files(false)?;
        #[cfg(test)]
        { files = start.elapsed(); }
        #[cfg(test)]
        let start = std::time::Instant::now();
        crate::log_chunk::sync_log_directory(&directory).map_err(io_error)?;
        #[cfg(test)]
        { directory_time = start.elapsed(); }
        if let Some(first) = pending.take().or_else(|| receiver.try_recv().ok()) {
            next.push(first.admitted_to_batch());
            *pending = collect_ready(receiver, None, next, limit);
        }
        guard = lock()?;
        check_replica_health(&mut guard)?;
        let store = guard.log_chunks.as_mut().unwrap();
        let handoff = if let Some(next_requests) = fresh_batch_requests(next) {
            store.prepare_fresh_batch_handoff(&batch, &next_requests[..next.len()])?
        } else {
            None
        };
        let (mut ready, handoff) = match handoff {
            Some((sync, count)) => (sync, Some(count)),
            None => (store.prepare_fresh_batch_ready_sync(&batch)?, None),
        };
        drop(guard);
        #[cfg(test)]
        let start = std::time::Instant::now();
        ready.start_ready_anchor_writeback().map_err(io_error)?;
        let synced = ready.sync_with_timings(#[cfg(test)] Some(&ready_timings));
        #[cfg(test)]
        { ready_time = start.elapsed(); }
        #[cfg(test)]
        let reacquiring = std::time::Instant::now();
        guard = lock()?;
        #[cfg(test)]
        {
            ready_reacquire = reacquiring.elapsed();
            ready_finish_started = std::time::Instant::now();
        }
        check_replica_health(&mut guard)?;
        let store = guard.log_chunks.as_mut().unwrap();
        if let Some(count) = handoff {
            let replies = store.finish_fresh_batch_handoff(batch, count, synced)?;
            next_reserved = true;
            replies
        } else {
            store.finish_fresh_batch_ready_sync(batch, Some(synced))?
        }
    } else {
        #[cfg(test)]
        { ready_finish_started = std::time::Instant::now(); }
        guard.log_chunks.as_mut().unwrap().finish_fresh_batch_ready_sync(batch, None)?
    };
    let count = requests.len();
    reply_scratch.extend(replies);
    check_replica_health(&mut guard)?;
    drop(guard);
    #[cfg(test)]
    let trace = trace_durability_start().map(|finished| {
        let ready_finish = finished.saturating_duration_since(ready_finish_started);
        let mut chunks = [((0, 0), std::time::Duration::ZERO, None); MAX_GROUP_REQUESTS];
        for ((request, job), sample) in requests.iter().zip(jobs.iter()).zip(chunks.iter_mut()) {
            let pre_apply = job.offered_at.map_or(lock_time, |offered| start.saturating_duration_since(offered));
            *sample = ((request.volume, request.chunk), pre_apply, job.batch_admission);
        }
        (chunks, finished.duration_since(start), ready_finish)
    });
    assert_eq!(reply_scratch.len(), count);
    for (job, reply) in jobs.drain(..).zip(reply_scratch.drain(..)) {
        job.finish(reply.and_then(|reply| {
            crate::cluster::message::check_reply_size(prost::Message::encoded_len(&reply), limit)?;
            Ok(ReplicaReply::LogOp(reply))
        }));
    }
    #[cfg(test)]
    if let Some((chunks, apply, ready_finish)) = trace {
        for ((volume, chunk), pre_apply, batch_admission) in chunks.into_iter().take(count) {
            trace_replica_durability((volume, chunk), count, pre_apply, lock_time, apply, std::time::Duration::ZERO, true);
            if let Some(wait) = batch_admission {
                trace_batch_admission((volume, chunk), wait);
            }
            eprintln!("NATIVE_FRESH_SYNC volume={volume} chunk={chunk} jobs={count} reservation_ns={} files_ns={} directory_ns={} registry_wait_ns=0 ready_lock_ns=0 ready_ns={} ready_reacquire_ns={} ready_finish_ns={}", reservation.as_nanos(), files.as_nanos(), directory_time.as_nanos(), ready_time.as_nanos(), ready_reacquire.as_nanos(), ready_finish.as_nanos());
            eprintln!("NATIVE_READY_SYNC volume={volume} chunk={chunk} ready_registry_sync_ns={} ready_anchor_file_ns={} ready_anchor_publish_ns={}", ready_timings.registry.get().as_nanos(), ready_timings.anchor_file.get().as_nanos(), ready_timings.anchor_publish.get().as_nanos());
            eprintln!("NATIVE_RESERVATION_SYNC volume={volume} chunk={chunk} reservation_registry_wait_ns={} anchor_file_ns={} anchor_publish_ns={}", timings.registry.get().as_nanos(), timings.anchor_file.get().as_nanos(), timings.anchor_publish.get().as_nanos());
        }
    }
    Ok(Some(next_reserved))
}

fn fresh_batch_requests(jobs: &[Job]) -> Option<[&crate::cluster::log_op::LogOpRequest; MAX_GROUP_REQUESTS]> {
    let first = fresh_create(jobs.first()?.request.as_ref()?)?;
    let mut requests = [first; MAX_GROUP_REQUESTS];
    for (slot, job) in requests[1..].iter_mut().zip(&jobs[1..]) {
        *slot = fresh_create(job.request.as_ref()?)?;
    }
    Some(requests)
}

fn apply_queued(
    guard: &mut NodeReplica,
    request: ReplicaRequest,
    max_payload_bytes: usize,
) -> ResultReply {
    match request {
        ReplicaRequest::WriteChunkBatchIfSequence { writes } => {
            apply_batch_locked(guard, writes, max_payload_bytes)
        }
        ReplicaRequest::WriteChunkBatchIfSequenceDigest { writes } => {
            apply_batch_digests_locked(guard, writes, max_payload_bytes)
        }
        request => apply_locked(guard, request, max_payload_bytes, false),
    }
}

fn fresh_create(request: &ReplicaRequest) -> Option<&super::super::log_op::LogOpRequest> {
    use super::super::log_op::{FLAG_CREATE_SEALED, OP_APPEND};

    match request {
        ReplicaRequest::LogOp(op)
            if op.version == 5 && op.op == OP_APPEND && op.flags == FLAG_CREATE_SEALED =>
        {
            Some(op)
        }
        _ => None,
    }
}

#[cfg(test)]
fn trace_batch_admission((volume, chunk): (u64, u64), wait: std::time::Duration) {
    eprintln!(
        "NATIVE_REPLICA_BATCH_ADMISSION volume={volume} chunk={chunk} batch_admission_ns={}",
        wait.as_nanos(),
    );
}

#[cfg(test)]
fn trace_durability_start() -> Option<std::time::Instant> {
    static TRACE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    TRACE.get_or_init(|| std::env::var_os("MATRIXOBJECT_TEST_TRACE_REPLICA_DURABILITY").is_some())
        .then(std::time::Instant::now)
}

#[cfg(test)]
fn trace_replica_durability(
    (volume, chunk): (u64, u64),
    jobs: usize,
    pre_apply: std::time::Duration,
    lock: std::time::Duration,
    apply: std::time::Duration,
    sync: std::time::Duration,
    success: bool,
) {
    eprintln!(
        "NATIVE_REPLICA_DURABILITY volume={volume} chunk={chunk} jobs={jobs} lock_ns={} locked_apply_ns={} deferred_sync_ns={} success={success} pre_apply_ns={}",
        lock.as_nanos(), apply.as_nanos(), sync.as_nanos(), pre_apply.as_nanos(),
    );
}

fn apply_jobs<'a>(
    replica: &'a Mutex<NodeReplica>,
    mut guard: std::sync::MutexGuard<'a, NodeReplica>,
    mut jobs: &mut [Job],
    max_payload: usize,
    health: &ReplicaHealth,
    sync_directory: impl Fn(&std::path::Path) -> std::io::Result<()>,
    #[cfg(not(test))]
    sync_ready: impl Fn(crate::cluster::native_storage_authority::PendingOwnershipSync) -> std::io::Result<()>,
    #[cfg(test)]
    sync_ready: impl Fn(
        crate::cluster::native_storage_authority::PendingOwnershipSync,
        Option<&OwnershipSyncTimings>,
    ) -> std::io::Result<()>,
) -> Result<std::sync::MutexGuard<'a, NodeReplica>, ObjectError> {
    let fail = |error| {
        health.fail();
        error
    };
    #[cfg(test)]
    let ownership_batching = std::env::var_os("MATRIXOBJECT_TEST_DISABLE_OWNERSHIP_BATCHING").is_none();
    #[cfg(not(test))]
    let ownership_batching = true;
    while !jobs.is_empty() {
        let count = jobs.iter().map_while(|job| fresh_create(job.request.as_ref().unwrap())).count();
        let (run, rest) = jobs.split_at_mut(count.max(1));
        if ownership_batching && count > 0 && !guard.health.maintenance() {
            check_replica_health(&mut guard).map_err(fail)?;
            if let Some(store) = guard.log_chunks.as_mut() {
                let mut fresh_requests = run.iter()
                    .map(|job| fresh_create(job.request.as_ref().unwrap()).unwrap());
                let mut requests = [fresh_requests.next().unwrap(); MAX_GROUP_REQUESTS];
                for (slot, request) in requests[1..count].iter_mut().zip(fresh_requests) {
                    *slot = request;
                }
                let requests = &requests[..count];
                if let Some(reservation) = store.prepare_fresh_batch_reservations(requests).map_err(fail)? {
                    drop(guard);
                    #[cfg(test)]
                    let reservation_start = trace_durability_start();
                    #[cfg(test)]
                    let reservation_timings = reservation_start.map(|_| OwnershipSyncTimings::default());
                    #[cfg(test)]
                    let synced = reservation.sync_with_timings(reservation_timings.as_ref());
                    #[cfg(not(test))]
                    let synced = reservation.sync();
                    #[cfg(test)]
                    let reservation_time = reservation_start.map(|start| start.elapsed());
                    guard = replica.lock().map_err(|_| {
                        ObjectError::Corruption("replica state lock is poisoned".into())
                    }).map_err(fail)?;
                    check_replica_health(&mut guard).map_err(fail)?;
                    let mut batch = guard.log_chunks.as_mut().unwrap()
                        .finish_fresh_batch_reservations(requests, synced).map_err(fail)?;
                    let synced = if batch.needs_directory_sync() {
                        let directory = guard.log_chunks.as_ref().unwrap().fresh_batch_directory();
                        static OVERLAP_READY_REGISTRY: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
                        let mut early_ready = if *OVERLAP_READY_REGISTRY.get_or_init(|| {
                            std::env::var("MATRIXOBJECT_REPLICA_OVERLAP_READY_REGISTRY").as_deref() == Ok("true")
                        }) {
                            // Recovery ignores this suffix until the anchor is published.
                            Some(guard.log_chunks.as_mut().unwrap()
                                .prepare_fresh_batch_ready_record().map_err(fail)?)
                        } else {
                            None
                        };
                        drop(guard);
                        if let Some(ready) = early_ready.as_mut() {
                            ready.start_ready_anchor_writeback()
                                .map_err(|error| ObjectError::Corruption(error.to_string()))
                                .map_err(fail)?;
                        }
                        static OVERLAP_DIRECTORY: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
                        let overlap_directory = early_ready.is_some() && *OVERLAP_DIRECTORY.get_or_init(|| {
                            std::env::var("MATRIXOBJECT_REPLICA_OVERLAP_FRESH_DIRECTORY").as_deref() == Ok("true")
                        });
                        // A ready anchor still requires both syncs. Only their execution overlaps.
                        static OVERLAP_LAST_FILE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
                        let last_file = if early_ready.is_some() && *OVERLAP_LAST_FILE.get_or_init(|| {
                            std::env::var("MATRIXOBJECT_REPLICA_OVERLAP_LAST_FILE").as_deref() == Ok("true")
                        }) {
                            batch.last_file_for_worker()
                        } else {
                            None
                        };
                        let has_last_file = last_file.is_some();
                        let registry_worker = early_ready.as_ref().and_then(|ready| {
                            ready.start_registry_sync(overlap_directory.then(|| Arc::clone(&directory)), last_file)
                        });
                        let worker_has_last = has_last_file && registry_worker.is_some();
                        let directory_on_worker = overlap_directory && registry_worker.is_some();
                        #[cfg(test)]
                        let files_start = reservation_time.map(|_| std::time::Instant::now());
                        let synced = batch.sync_files(worker_has_last);
                        #[cfg(test)]
                        let files_time = files_start.map(|start| start.elapsed());
                        #[cfg(test)]
                        let directory_start = reservation_time
                            .filter(|_| !directory_on_worker)
                            .map(|_| std::time::Instant::now());
                        let synced = if directory_on_worker {
                            synced
                        } else {
                            synced.and_then(|()| sync_directory(&directory)
                                .map_err(|error| ObjectError::Corruption(error.to_string())))
                        };
                        #[cfg(test)]
                        let directory_time = directory_start.map(|start| start.elapsed());
                        #[cfg(test)]
                        let registry_wait_start = reservation_time
                            .filter(|_| registry_worker.is_some())
                            .map(|_| std::time::Instant::now());
                        let registry_result = registry_worker.map(|worker| worker.finish());
                        #[cfg(test)]
                        let files_time = files_time.map(|local| {
                            let worker = registry_result.as_ref().and_then(|result| result.file_elapsed);
                            local.max(worker.unwrap_or_default())
                        });
                        #[cfg(test)]
                        let directory_time = if directory_on_worker {
                            registry_result.as_ref().and_then(|result| result.directory_elapsed)
                        } else {
                            directory_time
                        };
                        let registry_synced = registry_result.map_or(Ok(()), |result| {
                            early_ready.as_mut().unwrap().finish_registry_sync(result.result)
                                .map_err(|error| ObjectError::Corruption(error.to_string()))
                        });
                        #[cfg(test)]
                        let registry_wait = registry_wait_start.map_or(0, |start| start.elapsed().as_nanos());
                        #[cfg(test)]
                        let ready_lock_start = reservation_time.map(|_| std::time::Instant::now());
                        guard = replica.lock().map_err(|_| {
                            ObjectError::Corruption("replica state lock is poisoned".into())
                        }).map_err(fail)?;
                        #[cfg(test)]
                        let ready_lock = ready_lock_start.map_or(0, |start| start.elapsed().as_nanos());
                        let failure = synced.and(registry_synced).err()
                            .or_else(|| check_replica_health(&mut guard).err());
                        if let Some(error) = failure {
                            guard.log_chunks.as_mut().unwrap().abandon_fresh_sealed_batch();
                            return Err(fail(error));
                        }
                        if worker_has_last {
                            batch.finish_worker_file_sync();
                        }
                        let ready = if let Some(ready) = early_ready {
                            guard.log_chunks.as_mut().unwrap().note_synced_fresh_files(&batch).map_err(fail)?;
                            ready
                        } else {
                            guard.log_chunks.as_mut().unwrap().prepare_fresh_batch_ready_sync(&batch).map_err(fail)?
                        };
                        drop(guard);
                        #[cfg(test)]
                        let ready_start = reservation_time.map(|_| std::time::Instant::now());
                        #[cfg(test)]
                        let ready_timings = ready_start.map(|_| OwnershipSyncTimings::default());
                        #[cfg(test)]
                        let synced = sync_ready(ready, ready_timings.as_ref());
                        #[cfg(not(test))]
                        let synced = sync_ready(ready);
                        #[cfg(test)]
                        if let Some(start) = ready_start {
                            let reservation = reservation_time.unwrap().as_nanos();
                            let files = files_time.unwrap().as_nanos();
                            let directory = directory_time.unwrap().as_nanos();
                            let ready = start.elapsed().as_nanos();
                            let ready_timings = ready_timings.as_ref().unwrap();
                            for request in requests {
                                let (volume, chunk) = (request.volume, request.chunk);
                                eprintln!(
                                    "NATIVE_FRESH_SYNC volume={volume} chunk={chunk} jobs={count} reservation_ns={reservation} files_ns={files} directory_ns={directory} registry_wait_ns={registry_wait} ready_lock_ns={ready_lock} ready_ns={ready}",
                                );
                                eprintln!(
                                    "NATIVE_READY_SYNC volume={volume} chunk={chunk} ready_registry_sync_ns={} ready_anchor_file_ns={} ready_anchor_publish_ns={}",
                                    ready_timings.registry.get().as_nanos(),
                                    ready_timings.anchor_file.get().as_nanos(),
                                    ready_timings.anchor_publish.get().as_nanos(),
                                );
                                let timings = reservation_timings.as_ref().unwrap();
                                eprintln!(
                                    "NATIVE_RESERVATION_SYNC volume={volume} chunk={chunk} reservation_registry_wait_ns={} anchor_file_ns={} anchor_publish_ns={}",
                                    timings.registry.get().as_nanos(),
                                    timings.anchor_file.get().as_nanos(),
                                    timings.anchor_publish.get().as_nanos(),
                                );
                            }
                        }
                        guard = replica.lock().map_err(|_| {
                            ObjectError::Corruption("replica state lock is poisoned".into())
                        }).map_err(fail)?;
                        Some(synced)
                    } else {
                        None
                    };
                    let replies = guard.log_chunks.as_mut().unwrap()
                        .finish_fresh_batch_ready_sync(batch, synced).map_err(fail)?;
                    for (job, reply) in run.iter_mut().zip(replies) {
                        job.result = Some(reply.and_then(|reply| {
                            crate::cluster::message::check_reply_size(
                                prost::Message::encoded_len(&reply), max_payload,
                            )?;
                            Ok(ReplicaReply::LogOp(reply))
                        }));
                    }
                    check_replica_health(&mut guard).map_err(fail)?;
                    jobs = rest;
                    continue;
                }
            }
        }
        for job in run {
            job.result = Some(apply_queued(&mut guard, job.request.take().unwrap(), max_payload));
        }
        jobs = rest;
    }
    Ok(guard)
}

#[cfg(all(test, unix))]
fn commit_jobs(
    replica: &Mutex<NodeReplica>,
    jobs: &mut Vec<Job>,
    max_payload_bytes: usize,
    sync: impl FnOnce(&mut NodeReplica) -> Result<(), ObjectError>,
) {
    commit_jobs_with_ready(replica, jobs, max_payload_bytes, &mut Vec::new(), |_| {}, sync);
}

fn commit_jobs_with_ready(
    replica: &Mutex<NodeReplica>,
    jobs: &mut Vec<Job>,
    max_payload_bytes: usize,
    sync_handles: &mut Vec<crate::cluster::log_chunk_store::PendingSync>,
    ready: impl FnOnce(&mut Vec<Job>),
    sync: impl FnOnce(&mut NodeReplica) -> Result<(), ObjectError>,
) {
    #[cfg(test)]
    let requested_at = trace_durability_start();
    #[cfg(test)]
    let mut timing = None;
    let mut failure = match replica.lock() {
        Ok(guard) => {
            #[cfg(test)]
            let lock_elapsed = requested_at.map(|start| start.elapsed());
            ready(jobs);
            #[cfg(test)]
            if let Some(lock) = lock_elapsed {
                let apply = std::time::Instant::now();
                let chunks: Vec<_> = jobs.iter()
                    .filter_map(|job| {
                        let op = job.request.as_ref().and_then(fresh_create)?;
                        let pre_apply = job.offered_at.map_or(lock, |offered| apply.duration_since(offered));
                        Some(((op.volume, op.chunk), pre_apply, job.batch_admission))
                    })
                    .collect();
                if !chunks.is_empty() {
                    timing = Some((chunks, jobs.len(), lock, apply));
                }
            }
            let before = guard
                .journal
                .as_ref()
                .map(|journal| journal.logical_length());
            let health = Arc::clone(&guard.health);
            let outcome = apply_jobs(
                replica, guard, jobs, max_payload_bytes, &health, crate::log_chunk::sync_log_directory,
                crate::cluster::native_storage_authority::PendingOwnershipSync::sync_with_timings,
            )
                .and_then(|mut guard| {
                    let result = finish_mutations(&mut guard, before, sync)
                        .and_then(|()| take_log_syncs(&mut guard, sync_handles));
                    if result.is_err() {
                        guard.health.fail();
                    }
                    result
                });
            match outcome {
                Ok(()) => None,
                Err(error) => Some(error.to_string()),
            }
        }
        Err(_) => Some("replica state lock is poisoned".to_string()),
    };
    #[cfg(test)]
    let sync_started = timing.as_ref().map(|_| std::time::Instant::now());
    if failure.is_none() {
        if let Err(error) = finish_log_syncs(replica, sync_handles) {
            failure = Some(error.to_string());
        }
    }
    #[cfg(test)]
    let trace = timing.zip(sync_started).map(|((chunks, jobs, lock, apply), sync)| {
        (chunks, jobs, lock, sync.duration_since(apply), sync.elapsed(), failure.is_none())
    });
    sync_handles.clear();
    // Fresh creates remain fenced until ownership is durable. Even an independent
    // refusal is conservatively uncertain on group failure.
    for mut job in jobs.drain(..) {
        let result = match &failure {
            Some(message) => Err(ObjectError::Corruption(message.clone())),
            None => job.result.take().unwrap(),
        };
        job.finish(result);
    }
    #[cfg(test)]
    if let Some((chunks, jobs, lock, apply, sync, success)) = trace {
        for (chunk, pre_apply, batch_admission) in chunks {
            trace_replica_durability(chunk, jobs, pre_apply, lock, apply, sync, success);
            if let Some(wait) = batch_admission {
                trace_batch_admission(chunk, wait);
            }
        }
    }
}

fn finish_mutations(
    guard: &mut NodeReplica,
    before: Option<u64>,
    sync: impl FnOnce(&mut NodeReplica) -> Result<(), ObjectError>,
) -> Result<(), ObjectError> {
    if guard.health.failed() {
        return Err(ObjectError::Corruption(
            "replica failed before group synchronization".into(),
        ));
    }
    if before
        != guard
            .journal
            .as_ref()
            .map(|journal| journal.logical_length())
    {
        if let Err(error) = sync(guard) {
            guard.health.fail();
            return Err(error);
        }
    }
    Ok(())
}

#[cfg(all(test, unix))]
#[path = "star_group_commit_tests.rs"]
mod tests;
