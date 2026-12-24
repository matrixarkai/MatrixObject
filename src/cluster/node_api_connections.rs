// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Bounded, nonblocking connection sharing for storage node APIs.
use super::message::check_stamp;
use super::shutdown::ServerShutdown;
use super::wire::{StatusCode, HEADER_BYTES};
use crate::ObjectError;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    mpsc::{self, Receiver, SyncSender, TryRecvError},
    Arc, Mutex,
};
use std::time::Duration;
pub(super) struct Options {
    pub tls: Option<super::ApiTlsConfig>,
    pub max_payload_bytes: usize,
    pub read_timeout: Duration,
    pub write_timeout: Duration,
    pub connections_per_worker: usize,
}
use crate::cluster::shutdown::ActiveConnection;
use std::{io::ErrorKind, time::Instant};

#[path = "connections_readiness.rs"]
mod readiness;

#[derive(Clone)]
struct Budget {
    used: Arc<AtomicUsize>,
    limit: usize,
}
struct Charge {
    used: Arc<AtomicUsize>,
    reserved: usize,
}
impl Budget {
    fn reserve(&self, reserved: usize) -> Option<Charge> {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(reserved).filter(|next| *next <= self.limit)
            })
            .ok()?;
        Some(Charge {
            used: Arc::clone(&self.used),
            reserved,
        })
    }
}
impl Drop for Charge {
    fn drop(&mut self) {
        self.used.fetch_sub(self.reserved, Ordering::AcqRel);
    }
}
struct Reply {
    frame: Vec<u8>,
    charge: Charge,
    #[cfg(test)]
    create_completed: Option<((u64, u64), Instant)>,
    #[cfg(all(test, feature = "meta-server"))]
    route_completed: Option<Instant>,
}
struct Job {
    code: u8,
    #[cfg(test)]
    probe_dispatch: Option<(&'static str, Instant)>,
    #[cfg(all(test, feature = "meta-server"))]
    route_queued: Option<Instant>,
    #[cfg(test)]
    create_dispatch: Option<((u64, u64), Instant)>,
    peer_fingerprint: Option<[u8; 32]>,
    payload: Vec<u8>,
    charge: Charge,
    reply: SyncSender<Option<Reply>>,
    budget: Budget,
    wake: Option<readiness::Notify>,
}

#[cfg(test)]
fn trace_native_probe_dispatch(code: u8, payload: &[u8]) -> Option<(&'static str, Instant)> {
    use super::log_op::{LogOpRequest, OP_STORAGE, OP_TAIL};
    use super::wire::RequestCode;
    use prost::Message;

    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    if !*ENABLED.get_or_init(|| {
        std::env::var_os("MATRIXOBJECT_NATIVE_TRACE_REPLICA_PROBE_DISPATCH").is_some()
    }) || RequestCode::from_u8(code) != Some(RequestCode::LogOp) || payload.len() > 256
    {
        return None;
    }
    let request = LogOpRequest::decode(payload).ok()?;
    match (request.version, request.op) {
        (5, OP_STORAGE) => Some(("storage", Instant::now())),
        (5, OP_TAIL) => Some(("tail", Instant::now())),
        _ => None,
    }
}

#[cfg(test)]
fn trace_native_create_dispatch(code: u8, payload: &[u8]) -> Option<((u64, u64), Instant)> {
    use super::{log_op::LogOpRequest, wire::RequestCode};

    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    if !*ENABLED.get_or_init(|| {
        std::env::var("MATRIXOBJECT_NATIVE_TRACE_REPLICA_CREATE_DISPATCH").as_deref() == Ok("true")
    }) || RequestCode::from_u8(code) != Some(RequestCode::LogOp)
    {
        return None;
    }
    let coordinates = LogOpRequest::sealed_create_coordinates(payload)?;
    Some((coordinates, Instant::now()))
}
#[cfg(all(test, feature = "meta-server"))]
fn trace_metadata_route(code: u8) -> bool {
    use super::meta_wire::MetaRequestCode;

    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    code == MetaRequestCode::ReadChunkRoute as u8
        && *ENABLED.get_or_init(|| {
            std::env::var("MATRIXOBJECT_NATIVE_TRACE_PUBLICATION_ROUTES").as_deref() == Ok("true")
        })
}

/// A response may finish after its request executor is available again.
pub(super) enum Response<D> {
    Immediate(Vec<u8>),
    Deferred(D),
}

/// Retains the input reservation until persistence completes or the task is abandoned.
pub(super) struct Completion {
    charge: Option<Charge>,
    reply: Option<SyncSender<Option<Reply>>>,
    budget: Budget,
    wake: Option<readiness::Notify>,
    #[cfg(test)]
    create_dispatch: Option<((u64, u64), Duration, Instant)>,
    #[cfg(all(test, feature = "meta-server"))]
    trace_route: bool,
}
impl Completion {
    pub(super) fn finish(self, output: Vec<u8>) {
        self.finish_with_reservation(output, false);
    }

    #[cfg(test)]
    pub(super) fn covers_reused_capacity(&self, capacity: usize) -> bool {
        self.charge.as_ref().is_some_and(|charge| charge.reserved >= capacity)
    }

    #[cfg(test)]
    pub(super) fn finish_reused(self, output: Vec<u8>) {
        assert!(self.covers_reused_capacity(output.capacity()));
        self.finish_with_reservation(output, true);
    }

    fn finish_with_reservation(mut self, output: Vec<u8>, retain_input: bool) {
        #[cfg(test)]
        let timing = self.create_dispatch.map(|(coordinates, queue, started)| {
            (coordinates, queue, started.elapsed())
        });
        let charge = if retain_input {
            self.charge.take()
        } else {
            drop(self.charge.take());
            self.budget.reserve(output.len())
        };
        let response = charge.map(|charge| Reply {
            frame: output,
            charge,
            #[cfg(test)]
            create_completed: timing.map(|(coordinates, _, _)| (coordinates, Instant::now())),
            #[cfg(all(test, feature = "meta-server"))]
            route_completed: self.trace_route.then(Instant::now),
        });
        if let Some(reply) = self.reply.take() {
            let _ = reply.try_send(response);
        }
        #[cfg(test)]
        {
            // Wake the socket loop before logging on the completion thread.
            drop(self);
            if let Some(((volume, chunk), queue, dispatched)) = timing {
                eprintln!(
                    "NATIVE_REPLICA_CREATE_DISPATCH volume={volume} chunk={chunk} executor_queue_ns={} dispatch_to_reply_ns={}",
                    queue.as_nanos(), dispatched.as_nanos(),
                );
            }
        }
    }
}
impl Drop for Completion {
    fn drop(&mut self) {
        // Disconnect before waking: the I/O loop must observe an abandoned task.
        drop(self.reply.take());
        drop(self.charge.take());
        if let Some(wake) = self.wake.take() {
            wake.notify();
        }
    }
}
// All I/O loops submit to the same bounded executor queue. A persistent socket
// stays with its I/O loop, but does not pin its requests to one executor.
#[derive(Clone)]
pub(super) struct Dispatch {
    jobs: SyncSender<Job>,
    receiver: Arc<Mutex<Receiver<Job>>>,
}
impl Dispatch {
    pub(super) fn new(workers: usize, connections_per_worker: usize) -> Self {
        let (jobs, receiver) =
            mpsc::sync_channel(connections_per_worker.max(1).saturating_mul(workers.max(1)));
        Self {
            jobs,
            receiver: Arc::new(Mutex::new(receiver)),
        }
    }
}
struct Connection {
    wake: Option<readiness::Notify>,
    stream: super::api_tls::ApiSocket,
    capture_peer_fingerprint: bool,
    peer_fingerprint: Option<[u8; 32]>,
    _active: ActiveConnection,
    header: [u8; HEADER_BYTES],
    header_read: usize,
    payload: Vec<u8>,
    payload_read: usize,
    output: Vec<u8>,
    output_written: usize,
    charge: Option<Charge>,
    deadline: Instant,
    close_after_write: bool,
    pending: Option<Receiver<Option<Reply>>>,
    #[cfg(test)]
    create_output: Option<((u64, u64), Duration, Instant)>,
    #[cfg(all(test, feature = "meta-server"))]
    route_output: Option<(Instant, Instant)>,
}
fn deadline(timeout: Duration) -> Instant {
    Instant::now()
        .checked_add(timeout)
        .unwrap_or_else(Instant::now)
}
impl Connection {
    fn new(
        stream: TcpStream,
        active: ActiveConnection,
        options: &Options,
        wake: Option<&readiness::Notify>,
        capture_peer_fingerprint: bool,
    ) -> std::io::Result<Self> {
        Ok(Self {
            wake: wake.cloned(),
            stream: super::api_tls::ApiSocket::server(stream, options.tls.as_ref())?,
            capture_peer_fingerprint: capture_peer_fingerprint && options.tls.is_some(),
            peer_fingerprint: None,
            _active: active,
            header: [0; HEADER_BYTES],
            header_read: 0,
            payload: Vec::new(),
            payload_read: 0,
            output: Vec::new(),
            output_written: 0,
            charge: None,
            deadline: deadline(options.read_timeout),
            close_after_write: false,
            pending: None,
            #[cfg(test)]
            create_output: None,
            #[cfg(all(test, feature = "meta-server"))]
            route_output: None,
        })
    }
    fn respond(&mut self, output: Vec<u8>, budget: &Budget, options: &Options) -> bool {
        // Request and encoded response coexist only while this worker handles one frame.
        // Queued input and output buffers share the same reservation budget.
        self.payload = Vec::new();
        self.charge = None;
        let Some(charge) = budget.reserve(output.len()) else {
            return false;
        };
        self.charge = Some(charge);
        self.output = output;
        self.output_written = 0;
        self.deadline = deadline(options.write_timeout);
        true
    }
    fn step(
        &mut self,
        requests: &AtomicU64,
        failures: &AtomicU64,
        jobs: &SyncSender<Job>,
        options: &Options,
        budget: &Budget,
        progressed: &mut bool,
    ) -> bool {
        if Instant::now() >= self.deadline {
            return false;
        }
        if let Some(rx) = &self.pending {
            match rx.try_recv() {
                Ok(Some(reply)) => {
                    #[cfg(test)]
                    {
                        self.create_output = reply.create_completed.map(|(coordinates, completed)| {
                            let received = Instant::now();
                            (coordinates, received.duration_since(completed), received)
                        });
                    }
                    #[cfg(all(test, feature = "meta-server"))]
                    {
                        self.route_output = reply
                            .route_completed
                            .map(|completed| (completed, Instant::now()));
                    }
                    self.output = reply.frame;
                    self.charge = Some(reply.charge);
                    self.output_written = 0;
                    self.deadline = deadline(options.write_timeout);
                    self.pending = None;
                    *progressed = true;
                }
                Ok(None) | Err(TryRecvError::Disconnected) => return false,
                Err(TryRecvError::Empty) => return true,
            }
        }
        if !self.output.is_empty() {
            if self.output_written < self.output.len() {
                match self.stream.write(&self.output[self.output_written..]) {
                    Ok(0) => return false,
                    Ok(n) => {
                        self.output_written += n;
                        *progressed = true;
                    }
                    Err(e)
                        if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) =>
                    {
                        return true
                    }
                    Err(_) => return false,
                }
            }
            if self.output_written == self.output.len() {
                match self.stream.flush() {
                    Ok(()) => {}
                    Err(error)
                        if matches!(
                            error.kind(),
                            ErrorKind::WouldBlock | ErrorKind::Interrupted
                        ) =>
                    {
                        return true
                    }
                    Err(_) => return false,
                }
                #[cfg(all(test, feature = "meta-server"))]
                if let Some((completed, received)) = self.route_output.take() {
                    eprintln!(
                        "NATIVE_METADATA_ROUTE_OUTPUT handoff_ns={} flush_ns={}",
                        (received - completed).as_nanos(), received.elapsed().as_nanos(),
                    );
                }
                if self.close_after_write {
                    return false;
                }
                #[cfg(test)]
                if let Some(((volume, chunk), handoff, received)) = self.create_output.take() {
                    eprintln!(
                        "NATIVE_REPLICA_SOCKET_REPLY volume={volume} chunk={chunk} reply_handoff_ns={} reply_flush_ns={}",
                        handoff.as_nanos(), received.elapsed().as_nanos(),
                    );
                }
                self.output = Vec::new();
                self.charge = None;
                self.header_read = 0;
                self.payload_read = 0;
                self.deadline = deadline(options.read_timeout);
            }
            return true;
        }
        if self.header_read < HEADER_BYTES {
            match self.stream.read(&mut self.header[self.header_read..]) {
                Ok(0) => return false,
                Ok(n) => {
                    self.header_read += n;
                    *progressed = true;
                }
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {
                    return true
                }
                Err(_) => return false,
            }
            if self.header_read < HEADER_BYTES {
                return true;
            }
            requests.fetch_add(1, Ordering::Relaxed);
            let length = u32::from_be_bytes(self.header[2..6].try_into().unwrap()) as usize;
            let error = check_stamp(self.header[0]).err().or_else(|| {
                (length > options.max_payload_bytes).then(|| {
                    ObjectError::InvalidArgument(format!(
                        "a node frame declares a {length}-byte payload, past the {}-byte bound",
                        options.max_payload_bytes
                    ))
                })
            });
            if let Some(error) = error {
                failures.fetch_add(1, Ordering::Relaxed);
                self.close_after_write = true;
                return self.respond(
                    crate::cluster::message::encode_bounded_failure(
                        StatusCode::for_error(&error),
                        &error.to_string(),
                        options.max_payload_bytes,
                    ),
                    budget,
                    options,
                );
            }
            let Some(charge) = budget.reserve(length) else {
                return false;
            };
            self.charge = Some(charge);
            self.payload = vec![0; length];
        }
        if self.payload_read < self.payload.len() {
            match self.stream.read(&mut self.payload[self.payload_read..]) {
                Ok(0) => return false,
                Ok(n) => {
                    self.payload_read += n;
                    *progressed = true;
                }
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {
                    return true
                }
                Err(_) => return false,
            }
            if self.payload_read < self.payload.len() {
                return true;
            }
        }
        if self.capture_peer_fingerprint {
            self.peer_fingerprint = self.stream.authenticated_client_fingerprint();
            self.capture_peer_fingerprint = false;
        }
        let (reply, rx) = mpsc::sync_channel(1);
        let job = Job {
            code: self.header[1],
            #[cfg(test)]
            probe_dispatch: trace_native_probe_dispatch(self.header[1], &self.payload),
            #[cfg(all(test, feature = "meta-server"))]
            route_queued: trace_metadata_route(self.header[1]).then(Instant::now),
            #[cfg(test)]
            create_dispatch: trace_native_create_dispatch(self.header[1], &self.payload),
            peer_fingerprint: self.peer_fingerprint,
            payload: std::mem::take(&mut self.payload),
            charge: self
                .charge
                .take()
                .expect("complete frames hold a reservation"),
            reply,
            budget: budget.clone(),
            wake: self.wake.clone(),
        };
        if jobs.try_send(job).is_err() {
            return false;
        }
        self.pending = Some(rx);
        self.deadline = deadline(options.read_timeout);
        *progressed = true;
        true
    }
}
/// Execution concurrency does not enlarge this loop's connection or byte budgets.
pub(super) fn accept_loop_with_authenticated_responders(
    listener: TcpListener,
    requests: &AtomicU64,
    failures: &AtomicU64,
    responders: Vec<impl FnMut(u8, &[u8], Option<[u8; 32]>) -> Vec<u8> + Send>,
    stop: Arc<ServerShutdown>,
    options: Options,
    dispatch: Dispatch,
) {
    let responders = responders
        .into_iter()
        .map(|mut respond| move |code, payload: Vec<u8>, peer| {
            Response::<fn(Completion)>::Immediate(respond(code, &payload, peer))
        })
        .collect();
    accept_loop_with_peer_context(
        listener, requests, failures, responders, stop, options, dispatch, true,
    );
}

#[cfg(test)]
fn accept_loop_with_deferred_responders<D: FnOnce(Completion)>(
    listener: TcpListener,
    requests: &AtomicU64,
    failures: &AtomicU64,
    responders: Vec<impl FnMut(u8, &[u8]) -> Response<D> + Send>,
    stop: Arc<ServerShutdown>,
    options: Options,
    dispatch: Dispatch,
) {
    let responders = responders.into_iter()
        .map(|mut respond| move |code, payload: Vec<u8>| respond(code, &payload))
        .collect();
    accept_loop_with_owned_deferred_responders(
        listener, requests, failures, responders, stop, options, dispatch,
    );
}

/// The input reservation outlives decoding even when its buffer moves into a request.
pub(super) fn accept_loop_with_owned_deferred_responders<D: FnOnce(Completion)>(
    listener: TcpListener,
    requests: &AtomicU64,
    failures: &AtomicU64,
    responders: Vec<impl FnMut(u8, Vec<u8>) -> Response<D> + Send>,
    stop: Arc<ServerShutdown>,
    options: Options,
    dispatch: Dispatch,
) {
    let responders = responders.into_iter()
        .map(|mut respond| move |code, payload, _peer| respond(code, payload))
        .collect();
    accept_loop_with_peer_context(
        listener, requests, failures, responders, stop, options, dispatch, false,
    );
}

fn accept_loop_with_peer_context<D: FnOnce(Completion)>(
    listener: TcpListener,
    requests: &AtomicU64,
    failures: &AtomicU64,
    responders: Vec<impl FnMut(u8, Vec<u8>, Option<[u8; 32]>) -> Response<D> + Send>,
    stop: Arc<ServerShutdown>,
    options: Options,
    dispatch: Dispatch,
    capture_peer_fingerprint: bool,
) {
    let budget = Budget {
        used: Arc::new(AtomicUsize::new(0)),
        limit: options
            .max_payload_bytes
            .saturating_add(HEADER_BYTES)
            .saturating_mul(2),
    };
    let readiness = readiness::Waiter::new(&stop).ok();
    let wake = readiness.as_ref().map(|waiter| waiter.notifier());
    let jobs = dispatch.jobs;
    let rx = dispatch.receiver;
    std::thread::scope(|scope| {
        for mut respond in responders {
            let worker_stop = Arc::clone(&stop);
            let rx = Arc::clone(&rx);
            scope.spawn(move || loop {
                let job = {
                    let receiver = rx.lock().unwrap_or_else(|e| e.into_inner());
                    if worker_stop.is_stopped() {
                        break;
                    }
                    match receiver.recv_timeout(Duration::from_millis(100)) {
                        Ok(job) => job,
                        Err(mpsc::RecvTimeoutError::Timeout) => continue,
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                };
                if worker_stop.is_stopped() {
                    break;
                }
                #[cfg(test)]
                let started = job.probe_dispatch.map(|_| Instant::now());
                #[cfg(test)]
                let create_dispatch = job.create_dispatch.map(|(coordinates, queued)| {
                    let started = Instant::now();
                    (coordinates, started.duration_since(queued), started)
                });
                #[cfg(all(test, feature = "meta-server"))]
                let route_started = job.route_queued.map(|_| Instant::now());
                let response = respond(job.code, job.payload, job.peer_fingerprint);
                #[cfg(all(test, feature = "meta-server"))]
                let route_timing = job.route_queued.zip(route_started).map(|(queued, started)| {
                    (started - queued, started.elapsed())
                });
                #[cfg(test)]
                if let Some(((phase, queued), started)) = job.probe_dispatch.zip(started) {
                    eprintln!(
                        "NATIVE_REPLICA_PROBE_DISPATCH phase={phase} queue_ns={} service_ns={}",
                        (started - queued).as_nanos(), started.elapsed().as_nanos(),
                    );
                }
                let completion = Completion {
                    charge: Some(job.charge),
                    reply: Some(job.reply),
                    budget: job.budget,
                    wake: job.wake,
                    #[cfg(test)]
                    create_dispatch,
                    #[cfg(all(test, feature = "meta-server"))]
                    trace_route: job.route_queued.is_some(),
                };
                match response {
                    Response::Immediate(output) => completion.finish(output),
                    Response::Deferred(submit) => submit(completion),
                }
                #[cfg(all(test, feature = "meta-server"))]
                if let Some((queue, service)) = route_timing {
                    eprintln!(
                        "NATIVE_METADATA_ROUTE_RESPONDER queue_ns={} service_ns={}",
                        queue.as_nanos(), service.as_nanos(),
                    );
                }
            });
        }
        let mut connections: Vec<Connection> = Vec::new();
        while !stop.is_stopped() {
            let mut progressed = false;
            // Bound accept work so a connection burst cannot starve existing frames.
            for _ in 0..16 {
                if connections.len() >= options.connections_per_worker.max(1) {
                    break;
                }
                match listener.accept() {
                    Ok((stream, _)) => {
                        progressed = true;
                        if stream.set_nonblocking(true).is_err() {
                            continue;
                        }
                        let _ = stream.set_nodelay(true);
                        let active = match stop.track(&stream) {
                            Ok(Some(active)) => active,
                            Ok(None) => break,
                            Err(_) => continue,
                        };
                        if let Ok(connection) =
                            Connection::new(stream, active, &options, wake.as_ref(), capture_peer_fingerprint)
                        {
                            connections.push(connection);
                        }
                    }
                    Err(_) => break,
                }
            }
            let mut i = 0;
            while i < connections.len() && !stop.is_stopped() {
                if connections[i].step(
                    requests,
                    failures,
                    &jobs,
                    &options,
                    &budget,
                    &mut progressed,
                ) {
                    i += 1;
                } else {
                    connections.swap_remove(i);
                    progressed = true;
                }
            }
            if !progressed {
                match &readiness {
                    Some(waiter) => {
                        waiter.wait(
                            &listener,
                            &connections,
                            options.connections_per_worker.max(1),
                            &stop,
                        );
                    }
                    None => {
                        stop.wait_for(Duration::from_millis(1));
                    }
                }
            }
        }
        drop(connections);
        drop(jobs);
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn one_io_loop_can_use_idle_request_executors() {
        exercise_request_executors(2, 1);
    }

    #[test]
    fn independent_executors_share_one_io_loop() {
        exercise_request_executors(1, 2);
    }

    fn exercise_request_executors(io_loops: usize, executors_per_loop: usize) {
        let dispatch = Dispatch::new(2, 128);
        let stop = Arc::new(ServerShutdown::default());
        let (entered, entered_rx) = mpsc::sync_channel(1);
        let (release, release_rx) = mpsc::sync_channel(1);
        let release_rx = Arc::new(Mutex::new(release_rx));
        let mut handles = Vec::new();
        let mut address = None;
        for _ in 0..io_loops {
            // Separate listeners deliberately keep every client on one I/O loop.
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            address.get_or_insert(listener.local_addr().unwrap());
            listener.set_nonblocking(true).unwrap();
            let dispatch = dispatch.clone();
            let stop = Arc::clone(&stop);
            let entered = entered.clone();
            let release_rx = Arc::clone(&release_rx);
            handles.push(std::thread::spawn(move || {
                let responders = (0..executors_per_loop)
                    .map(|_| {
                        let entered = entered.clone();
                        let release_rx = Arc::clone(&release_rx);
                        move |code, _: &[u8], peer: Option<[u8; 32]>| {
                            assert!(peer.is_none());
                            if code == 1 {
                                entered.send(()).unwrap();
                                let _ = release_rx
                                    .lock()
                                    .unwrap()
                                    .recv_timeout(Duration::from_secs(5));
                            }
                            vec![code]
                        }
                    })
                    .collect();
                accept_loop_with_authenticated_responders(
                    listener,
                    &AtomicU64::new(0),
                    &AtomicU64::new(0),
                    responders,
                    stop,
                    Options {
                        tls: None,
                        max_payload_bytes: 64,
                        read_timeout: Duration::from_secs(5),
                        write_timeout: Duration::from_secs(5),
                        connections_per_worker: 128,
                    },
                    dispatch,
                );
            }));
        }
        let mut first = TcpStream::connect(address.unwrap()).unwrap();
        first
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        first
            .write_all(&[super::super::wire::PROTOCOL_STAMP, 1, 0, 0, 0, 0])
            .unwrap();
        let admitted = entered_rx.recv_timeout(Duration::from_secs(2));
        let mut second = TcpStream::connect(address.unwrap()).unwrap();
        second
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let second_result = (|| -> std::io::Result<()> {
            for code in 2..34 {
                second.write_all(&[super::super::wire::PROTOCOL_STAMP, code, 0, 0, 0, 0])?;
                let mut reply = [0];
                second.read_exact(&mut reply)?;
                if reply != [code] {
                    return Err(std::io::Error::new(
                        ErrorKind::InvalidData,
                        "responder returned a different request code",
                    ));
                }
            }
            Ok(())
        })();
        first.set_nonblocking(true).unwrap();
        let blocked_reply = first.peek(&mut [0]);
        first.set_nonblocking(false).unwrap();
        // Always release and join, including on assertion failure.
        release.send(()).unwrap();
        let mut first_reply = [0];
        let first_result = first.read_exact(&mut first_reply);
        stop.stop();
        for handle in handles {
            handle.join().unwrap();
        }
        admitted.unwrap();
        second_result
            .expect("idle executor must keep serving a connection while the first request blocks");
        first_result.unwrap();
        assert!(matches!(blocked_reply, Err(error) if error.kind() == ErrorKind::WouldBlock));
        assert_eq!(first_reply, [1]);
    }
    #[test]
    fn reused_reply_keeps_the_input_reservation_until_release() {
        let budget = Budget {
            used: Arc::new(AtomicUsize::new(0)),
            limit: 64,
        };
        let (sender, receiver) = mpsc::sync_channel(1);
        let completion = Completion {
            charge: Some(budget.reserve(64).unwrap()),
            reply: Some(sender),
            budget: budget.clone(),
            wake: None,
            create_dispatch: None,
            #[cfg(feature = "meta-server")]
            trace_route: false,
        };
        let mut frame = Vec::with_capacity(64);
        frame.extend_from_slice(&[7; 6]);
        let original = frame.as_ptr();
        assert!(completion.covers_reused_capacity(frame.capacity()));
        assert!(!completion.covers_reused_capacity(65));
        completion.finish_reused(frame);
        let reply = receiver.recv().unwrap().unwrap();
        assert_eq!(reply.frame.as_ptr(), original);
        assert_eq!(reply.frame, vec![7; 6]);
        assert!(budget.reserve(1).is_none());
        drop(reply);
        assert_eq!(budget.used.load(Ordering::Acquire), 0);
    }

    #[test]
    fn deferred_completion_retains_budget_and_releases_on_abandonment() {
        let budget = Budget {
            used: Arc::new(AtomicUsize::new(0)),
            limit: 64,
        };
        let (reply, receive) = mpsc::sync_channel(1);
        let completion = Completion {
            charge: Some(budget.reserve(64).unwrap()),
            reply: Some(reply),
            budget: budget.clone(),
            wake: None,
            create_dispatch: None,
            #[cfg(feature = "meta-server")]
            trace_route: false,
        };
        assert!(budget.reserve(1).is_none());
        assert!(matches!(receive.try_recv(), Err(TryRecvError::Empty)));
        completion.finish(vec![7; 32]);
        assert_eq!(budget.used.load(Ordering::Acquire), 32);
        let reply = receive.recv().unwrap().unwrap();
        assert_eq!(reply.frame, vec![7; 32]);
        drop(reply);
        assert_eq!(budget.used.load(Ordering::Acquire), 0);
        let (reply, receive) = mpsc::sync_channel(1);
        let completion = Completion {
            charge: Some(budget.reserve(64).unwrap()),
            reply: Some(reply),
            budget: budget.clone(),
            wake: None,
            create_dispatch: None,
            #[cfg(feature = "meta-server")]
            trace_route: false,
        };
        drop(completion);
        assert!(matches!(
            receive.try_recv(),
            Err(TryRecvError::Disconnected)
        ));
        assert_eq!(budget.used.load(Ordering::Acquire), 0);
    }

    #[test]
    fn deferred_completion_refuses_oversized_reply_and_releases_on_disconnect() {
        let budget = Budget {
            used: Arc::new(AtomicUsize::new(0)),
            limit: 64,
        };
        for disconnected in [false, true] {
            let (reply, receive) = mpsc::sync_channel(1);
            let completion = Completion {
                charge: Some(budget.reserve(64).unwrap()),
                reply: Some(reply),
                budget: budget.clone(),
                wake: None,
                create_dispatch: None,
                #[cfg(feature = "meta-server")]
                trace_route: false,
            };
            if disconnected {
                drop(receive);
                completion.finish(vec![1; 32]);
            } else {
                completion.finish(vec![1; 65]);
                assert!(receive.recv().unwrap().is_none());
            }
            assert_eq!(budget.used.load(Ordering::Acquire), 0);
        }
    }

    #[test]
    fn one_executor_serves_other_connections_before_deferred_completion() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let stop = Arc::new(ServerShutdown::default());
        let worker_stop = Arc::clone(&stop);
        let (pending, receive) = mpsc::sync_channel(1);
        let handle = std::thread::spawn(move || {
            accept_loop_with_deferred_responders(
                listener,
                &AtomicU64::new(0),
                &AtomicU64::new(0),
                vec![move |code, _: &[u8]| {
                    if code == 1 {
                        let pending = pending.clone();
                        Response::Deferred(move |completion: Completion| {
                            let _ = pending.send(completion);
                        })
                    } else {
                        Response::Immediate(vec![code])
                    }
                }],
                worker_stop,
                Options {
                    tls: None,
                    max_payload_bytes: 64,
                    read_timeout: Duration::from_secs(10),
                    write_timeout: Duration::from_secs(10),
                    connections_per_worker: 128,
                },
                Dispatch::new(1, 128),
            );
        });
        let mut first = TcpStream::connect(address).unwrap();
        first
            .set_read_timeout(Some(Duration::from_millis(100)))
            .unwrap();
        first
            .write_all(&[super::super::wire::PROTOCOL_STAMP, 1, 0, 0, 0, 0])
            .unwrap();
        let pending = receive.recv_timeout(Duration::from_secs(5));
        let mut early = [0];
        let early_reply = first.read(&mut early);
        let mut second = TcpStream::connect(address).unwrap();
        second
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        second
            .write_all(&[super::super::wire::PROTOCOL_STAMP, 2, 0, 0, 0, 0])
            .unwrap();
        let mut second_reply = [0];
        let second_result = second.read_exact(&mut second_reply);
        if let Ok(completion) = pending {
            completion.finish(vec![1]);
        }
        first
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut first_reply = [0];
        let first_result = first.read_exact(&mut first_reply);
        // Also abandon a deferred task; dropping it must wake the pending socket.
        first
            .write_all(&[super::super::wire::PROTOCOL_STAMP, 1, 0, 0, 0, 0])
            .unwrap();
        let abandoned = receive.recv_timeout(Duration::from_secs(5));
        drop(abandoned);
        let closed = first.read(&mut early);
        stop.stop();
        handle.join().unwrap();
        assert!(
            matches!(early_reply, Err(ref error) if matches!(error.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock))
        );
        second_result
            .expect("one executor must serve a second connection before persistence completes");
        assert_eq!(second_reply, [2]);
        first_result.unwrap();
        assert_eq!(first_reply, [1]);
        assert_eq!(
            closed.unwrap(),
            0,
            "abandoned completion must disconnect and wake the I/O loop"
        );
    }

    #[test]
    fn frame_budget_bounds_queued_buffers_and_releases_on_disconnect() {
        let budget = Budget {
            used: Arc::new(AtomicUsize::new(0)),
            limit: 64,
        };
        let first = budget.reserve(32).unwrap();
        let second = budget.reserve(32).unwrap();
        assert!(budget.reserve(1).is_none());
        assert!(budget.reserve(usize::MAX).is_none());
        let (tx, rx) = mpsc::sync_channel(1);
        tx.send(Reply {
            frame: vec![0; 32],
            charge: first,
            create_completed: None,
            #[cfg(feature = "meta-server")]
            route_completed: None,
        })
        .unwrap_or_else(|_| panic!("receiver is open"));
        // A client closing before consuming its reply returns the reserved memory.
        drop(rx);
        assert_eq!(budget.used.load(Ordering::Acquire), 32);
        std::thread::spawn(move || drop(second)).join().unwrap();
        assert_eq!(budget.used.load(Ordering::Acquire), 0);
        assert!(budget.reserve(64).is_some());
        assert_eq!(budget.used.load(Ordering::Acquire), 0);
    }
}
