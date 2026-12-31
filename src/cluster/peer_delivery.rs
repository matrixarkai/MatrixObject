// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! A single delivery deadline includes queueing, connection and frame writes.
use std::io::{self, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::{Duration, Instant};

/// How long a receiver keeps a connection that has finished a frame, waiting for the next one.
/// A frame that has started still gets only the receiver's (short) frame budget.
pub(super) const PEER_IDLE_BUDGET: Duration = Duration::from_secs(5);
/// How much earlier than the receiver's idle budget a sender stops trusting a cached socket.
pub(super) const PEER_REUSE_MARGIN: Duration = Duration::from_secs(1);
/// A cached socket is reused only while it is younger than this. It is derived from the receiver's
/// idle budget, so the two can only move together: the sender never starts a frame on a socket the
/// receiver is about to close.
pub(super) const PEER_REUSE_AGE: Duration =
    Duration::from_millis((PEER_IDLE_BUDGET.as_millis() - PEER_REUSE_MARGIN.as_millis()) as u64);
const _: () = assert!(
    PEER_REUSE_AGE.as_millis() + PEER_REUSE_MARGIN.as_millis() <= PEER_IDLE_BUDGET.as_millis(),
    "the sender's reuse age must stay under the receiver's idle budget by the margin"
);

/// Per-worker observations only; a successful send is not a peer acknowledgment.
#[derive(Clone, Default)]
pub(super) struct PeerDeliveryCounters(Arc<DeliveryCounts>);
#[derive(Default)]
struct DeliveryCounts {
    attempted: AtomicU64,
    queue_rejected: AtomicU64,
    expired: AtomicU64,
    connect_failed: AtomicU64,
    write_failed: AtomicU64,
    sent: AtomicU64,
    max_queue_ms: AtomicU64,
    /// Sends that went out on a cached socket instead of a new connection.
    reused: AtomicU64,
    /// Cached sockets dropped before a send because the receiver had already closed them.
    closed_by_peer: AtomicU64,
}
impl PeerDeliveryCounters {
    pub(super) fn queue_rejected(&self) {
        self.0.queue_rejected.fetch_add(1, Ordering::Relaxed);
    }
    pub(super) fn describe(&self) -> String {
        let c = &self.0;
        format!("; peer_attempted={}; peer_queue_rejected={}; peer_expired_before_connect={}; peer_connect_failed={}; peer_write_failed={}; peer_sent={}; peer_max_queue_ms={}; peer_reused={}; peer_closed_by_peer={}", c.attempted.load(Ordering::Relaxed), c.queue_rejected.load(Ordering::Relaxed), c.expired.load(Ordering::Relaxed), c.connect_failed.load(Ordering::Relaxed), c.write_failed.load(Ordering::Relaxed), c.sent.load(Ordering::Relaxed), c.max_queue_ms.load(Ordering::Relaxed), c.reused.load(Ordering::Relaxed), c.closed_by_peer.load(Ordering::Relaxed))
    }
}

/// Queue `packets` for the peers they name. A packet whose peer has no queue is dropped, and one
/// whose queue is full is counted as rejected. The packets a Ready returns after it is durable and
/// the packets a leader hands over before it is durable go through this one rule.
pub(super) fn queue_packets(
    outgoing: &std::collections::BTreeMap<u64, std::sync::mpsc::SyncSender<PeerDelivery>>,
    counters: &PeerDeliveryCounters,
    timeout: Duration,
    packets: Vec<matrixraft::peer_runtime::PeerPacket>,
) {
    for packet in packets {
        if let Some(tx) = outgoing.get(&packet.to) {
            if tx
                .try_send(PeerDelivery::observed(
                    packet.bytes,
                    timeout,
                    counters.clone(),
                ))
                .is_err()
            {
                counters.queue_rejected();
            }
        }
    }
}

pub(super) struct PeerDelivery {
    bytes: Vec<u8>,
    deadline: Instant,
    created: Instant,
    counters: PeerDeliveryCounters,
}
impl PeerDelivery {
    #[cfg(test)]
    pub(super) fn new(bytes: Vec<u8>, timeout: Duration) -> Self {
        Self::observed(bytes, timeout, PeerDeliveryCounters::default())
    }
    pub(super) fn observed(
        bytes: Vec<u8>,
        timeout: Duration,
        counters: PeerDeliveryCounters,
    ) -> Self {
        let created = Instant::now();
        counters.0.attempted.fetch_add(1, Ordering::Relaxed);
        Self {
            bytes,
            deadline: created + timeout,
            created,
            counters,
        }
    }
    #[cfg(test)]
    pub(super) fn send(self, address: &SocketAddr) -> io::Result<()> {
        self.send_with_transport(address, &super::peer_tls::PeerTransport::Plain)
    }
    pub(super) fn send_with_transport(
        self,
        address: &SocketAddr,
        transport: &super::peer_tls::PeerTransport,
    ) -> io::Result<()> {
        let c = &self.counters.0;
        c.max_queue_ms.fetch_max(
            self.created.elapsed().as_millis().min(u128::from(u64::MAX)) as u64,
            Ordering::Relaxed,
        );
        let budget = remaining(self.deadline).inspect_err(|_| {
            c.expired.fetch_add(1, Ordering::Relaxed);
        })?;
        let mut stream = TcpStream::connect_timeout(address, budget).inspect_err(|_| {
            c.connect_failed.fetch_add(1, Ordering::Relaxed);
        })?;
        let result = stream
            .set_nodelay(true)
            .and_then(|()| transport.send(&mut stream, address, &self.bytes, self.deadline));
        if result.is_ok() {
            c.sent.fetch_add(1, Ordering::Relaxed);
        } else {
            c.write_failed.fetch_add(1, Ordering::Relaxed);
        }
        result
    }
}
/// Reuse is opt-in until every receiver in the deployment supports streams.
/// One worker owns one destination and at most one cached socket.
pub(super) struct PeerSender {
    address: SocketAddr,
    transport: super::peer_tls::PeerTransport,
    reuse: bool,
    /// Oldest a cached socket may be and still be reused; [`PEER_REUSE_AGE`] unless a test says so.
    reuse_age: Duration,
    cached: Option<(super::peer_tls::PeerSendStream, Instant)>,
}
impl PeerSender {
    pub(super) fn configured(address: SocketAddr, transport: super::peer_tls::PeerTransport) -> Self {
        Self::new(address, transport, std::env::var_os("MATRIXOBJECT_RAFT_STREAMS").is_some_and(|v| v == "1"))
    }
    fn new(address: SocketAddr, transport: super::peer_tls::PeerTransport, reuse: bool) -> Self {
        Self { address, transport, reuse, reuse_age: PEER_REUSE_AGE, cached: None }
    }
    pub(super) fn send(&mut self, delivery: PeerDelivery) -> io::Result<()> {
        if !self.reuse { return delivery.send_with_transport(&self.address, &self.transport); }
        let c = &delivery.counters.0;
        c.max_queue_ms.fetch_max(delivery.created.elapsed().as_millis().min(u128::from(u64::MAX)) as u64, Ordering::Relaxed);
        remaining(delivery.deadline).inspect_err(|_| { c.expired.fetch_add(1, Ordering::Relaxed); })?;
        // A cached socket is used only while it is younger than `reuse_age` (under the receiver's
        // idle budget) AND the receiver has not closed it: a write to a closed socket succeeds
        // locally and the packet is lost, and a packet must never be replayed after an uncertain
        // write, so the closed socket is found out before the send, not after it.
        let cached = match self.cached.take() {
            Some((stream, used)) if used.elapsed() < self.reuse_age => {
                if stream.peer_closed() {
                    c.closed_by_peer.fetch_add(1, Ordering::Relaxed);
                    None
                } else {
                    Some(stream)
                }
            }
            _ => None,
        };
        let reused = cached.is_some();
        let mut stream = match cached {
            Some(stream) => stream,
            None => super::peer_tls::PeerSendStream::connect(&self.address, &self.transport, delivery.deadline)
                .inspect_err(|_| { c.connect_failed.fetch_add(1, Ordering::Relaxed); })?,
        };
        match stream.send(&delivery.bytes, delivery.deadline) {
            Ok(()) => {
                c.sent.fetch_add(1, Ordering::Relaxed);
                if reused { c.reused.fetch_add(1, Ordering::Relaxed); }
                self.cached = Some((stream, Instant::now()));
                Ok(())
            }
            Err(error) => {
                c.write_failed.fetch_add(1, Ordering::Relaxed);
                // Never replay a packet after an uncertain partial write.
                // Raft will retransmit from its own protocol state.
                Err(error)
            }
        }
    }
}

pub(super) fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "peer packet deadline"))
}
pub(super) fn write_frame_until(
    stream: &mut TcpStream,
    bytes: &[u8],
    deadline: Instant,
) -> io::Result<()> {
    write_frame(bytes, |parts| {
        stream.set_write_timeout(Some(remaining(deadline)?))?;
        stream.write_vectored(parts)
    })
}

fn write_frame(
    bytes: &[u8],
    mut send: impl FnMut(&[io::IoSlice<'_>]) -> io::Result<usize>,
) -> io::Result<()> {
    let length = u32::try_from(bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "peer packet too large"))?
        .to_be_bytes();
    let mut parts = &mut [io::IoSlice::new(&length), io::IoSlice::new(bytes)][..];
    while !parts.is_empty() {
        match send(parts) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "incomplete peer packet",
                ))
            }
            Ok(n) => io::IoSlice::advance_slices(&mut parts, n),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::sync::Arc;
    use std::net::TcpListener;
    use std::sync::mpsc;

    #[test]
    fn peer_frame_resumes_short_writes_without_replaying_the_prefix() {
        for limit in 1..=9 {
            let mut sent = Vec::new();
            let mut calls = 0;
            write_frame(b"hello", |parts| {
                calls += 1;
                if calls == 2 {
                    return Err(io::ErrorKind::Interrupted.into());
                }
                let start = sent.len();
                sent.extend(parts.iter().flat_map(|part| part.iter().copied()).take(limit));
                Ok(sent.len() - start)
            })
            .unwrap();
            assert_eq!(sent, b"\0\0\0\x05hello");
            if limit == 9 {
                assert_eq!(calls, 1);
            }
        }
        assert_eq!(
            write_frame(b"hello", |_| Ok(0)).unwrap_err().kind(),
            io::ErrorKind::WriteZero
        );
    }

    #[test]
    fn sender_stream_reuses_connection_and_drops_expired_cache() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let stop = Arc::new(super::super::shutdown::ServerShutdown::default());
        let worker_stop = stop.clone();
        let (tx, rx) = mpsc::sync_channel(8);
        let worker = std::thread::spawn(move || super::super::peer_receiver::receive(
            listener, tx, &worker_stop, Duration::from_secs(2), None,
        ));
        let mut sender = PeerSender::new(address, super::super::peer_tls::PeerTransport::Plain, true);
        sender.send(PeerDelivery::new(b"one".to_vec(), Duration::from_secs(2))).unwrap();
        let first_port = sender.cached.as_ref().unwrap().0.local_port();
        sender.send(PeerDelivery::new(b"two".to_vec(), Duration::from_secs(2))).unwrap();
        assert_eq!(sender.cached.as_ref().unwrap().0.local_port(), first_port);
        assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), b"one");
        assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), b"two");
        sender.cached.as_mut().unwrap().1 = Instant::now() - PEER_REUSE_AGE - Duration::from_millis(100);
        sender.send(PeerDelivery::new(b"new".to_vec(), Duration::from_secs(2))).unwrap();
        assert_ne!(sender.cached.as_ref().unwrap().0.local_port(), first_port);
        assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), b"new");
        // Hold the peer open so local write shutdown deterministically exercises write failure.
        // A receiver EOF can otherwise trigger a successful reconnect before this send.
        let held_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let held_address = held_listener.local_addr().unwrap();
        let failed_stream = super::super::peer_tls::PeerSendStream::connect(
            &held_address,
            &super::super::peer_tls::PeerTransport::Plain,
            Instant::now() + Duration::from_secs(2),
        )
        .unwrap();
        let (held_peer, _) = held_listener.accept().unwrap();
        sender.cached = Some((failed_stream, Instant::now()));
        sender.cached.as_ref().unwrap().0.stop_writes();
        let counters = PeerDeliveryCounters::default();
        assert!(sender.send(PeerDelivery::observed(b"failed".to_vec(), Duration::from_secs(2), counters.clone())).is_err());
        assert!(sender.cached.is_none());
        assert_eq!(counters.0.write_failed.load(Ordering::Relaxed), 1);
        drop(held_peer);
        sender.send(PeerDelivery::new(b"after".to_vec(), Duration::from_secs(2))).unwrap();
        assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), b"after");
        assert!(rx.try_recv().is_err());
        stop.stop();
        worker.join().unwrap();
    }

    fn receiver_for(
        timeout: Duration,
        idle: Duration,
    ) -> (
        SocketAddr,
        Arc<super::super::shutdown::ServerShutdown>,
        std::thread::JoinHandle<()>,
        mpsc::Receiver<Vec<u8>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let stop = Arc::new(super::super::shutdown::ServerShutdown::default());
        let worker_stop = stop.clone();
        let (tx, rx) = mpsc::sync_channel(8);
        let worker = std::thread::spawn(move || {
            super::super::peer_receiver::receive_observed(
                listener,
                tx,
                &worker_stop,
                timeout,
                idle,
                None,
                &super::super::peer_tls::PeerTransport::Plain,
                &super::super::peer_receiver::PeerReceiveCounters::default(),
            )
        });
        (address, stop, worker, rx)
    }

    #[test]
    fn a_cached_socket_survives_a_pause_longer_than_the_old_fifty_milliseconds() {
        // The cache used to be trusted for 50 ms under a 100 ms receiver budget, so at 10 appends a
        // second (100 ms apart) every message paid a new connection on every node.
        let (address, stop, worker, rx) = receiver_for(Duration::from_secs(2), Duration::from_secs(2));
        let counters = PeerDeliveryCounters::default();
        let mut sender = PeerSender::new(address, super::super::peer_tls::PeerTransport::Plain, true);
        sender.send(PeerDelivery::observed(b"one".to_vec(), Duration::from_secs(2), counters.clone())).unwrap();
        let first_port = sender.cached.as_ref().unwrap().0.local_port();
        std::thread::sleep(Duration::from_millis(150));
        sender.send(PeerDelivery::observed(b"two".to_vec(), Duration::from_secs(2), counters.clone())).unwrap();
        assert_eq!(
            sender.cached.as_ref().unwrap().0.local_port(),
            first_port,
            "a 150 ms pause must reuse the connection"
        );
        assert_eq!(counters.0.reused.load(Ordering::Relaxed), 1);
        assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), b"one");
        assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), b"two");
        stop.stop();
        worker.join().unwrap();
    }

    #[test]
    fn a_socket_the_receiver_closed_is_replaced_before_the_next_send_without_loss_or_duplicate() {
        // The receiver closes a connection idle for 300 ms. The sender's reuse age is set far past
        // that, which is what a receiver with a shorter budget than the sender assumes looks like;
        // the closed socket must be found out BEFORE the write, because a write to it succeeds
        // locally and the packet is lost, and a packet is never replayed after an uncertain write.
        let (address, stop, worker, rx) = receiver_for(Duration::from_secs(2), Duration::from_millis(300));
        let counters = PeerDeliveryCounters::default();
        let mut sender = PeerSender::new(address, super::super::peer_tls::PeerTransport::Plain, true);
        sender.reuse_age = Duration::from_secs(60);
        sender.send(PeerDelivery::observed(b"one".to_vec(), Duration::from_secs(2), counters.clone())).unwrap();
        let first_port = sender.cached.as_ref().unwrap().0.local_port();
        assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), b"one");
        std::thread::sleep(Duration::from_millis(900));
        sender.send(PeerDelivery::observed(b"two".to_vec(), Duration::from_secs(2), counters.clone())).unwrap();
        assert_ne!(sender.cached.as_ref().unwrap().0.local_port(), first_port, "the closed socket must not be reused");
        assert_eq!(counters.0.closed_by_peer.load(Ordering::Relaxed), 1);
        assert_eq!(counters.0.reused.load(Ordering::Relaxed), 0);
        assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), b"two", "the message after a close must arrive");
        std::thread::sleep(Duration::from_millis(100));
        assert!(rx.try_recv().is_err(), "no message may be delivered twice");
        stop.stop();
        worker.join().unwrap();
    }

    #[test]
    fn the_reuse_age_stays_under_the_receivers_idle_budget_by_the_margin() {
        assert!(PEER_REUSE_AGE + PEER_REUSE_MARGIN <= PEER_IDLE_BUDGET);
        assert!(PEER_REUSE_AGE > Duration::from_millis(50), "the window was 50 ms and is meant to be longer");
    }

    #[test]
    fn delivery_observations_distinguish_queue_expiry_connection_and_success() {
        let counters = PeerDeliveryCounters::default();
        let isolated = PeerDeliveryCounters::default();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let (tx, rx) = mpsc::sync_channel(1);
        let mut expired = PeerDelivery::observed(vec![1], Duration::from_secs(1), counters.clone());
        expired.created = Instant::now() - Duration::from_secs(2);
        expired.deadline = Instant::now() - Duration::from_secs(1);
        tx.try_send(expired).ok().unwrap();
        if tx
            .try_send(PeerDelivery::observed(
                vec![2],
                Duration::from_secs(1),
                counters.clone(),
            ))
            .is_err()
        {
            counters.queue_rejected();
        }
        assert_eq!(
            rx.recv().unwrap().send(&address).unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        PeerDelivery::observed(b"sent".to_vec(), Duration::from_secs(2), counters.clone())
            .send(&address)
            .unwrap();
        let (mut stream, _) = listener.accept().unwrap();
        let mut bytes = Vec::new();
        stream.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, [0, 0, 0, 4, b's', b'e', b'n', b't']);
        // Port zero cannot be a listening destination.
        assert!(
            PeerDelivery::observed(vec![3], Duration::from_secs(1), counters.clone())
                .send(&"127.0.0.1:0".parse().unwrap())
                .is_err()
        );
        let c = &counters.0;
        assert_eq!(c.attempted.load(Ordering::Relaxed), 4);
        assert_eq!(c.queue_rejected.load(Ordering::Relaxed), 1);
        assert_eq!(c.expired.load(Ordering::Relaxed), 1);
        assert_eq!(c.connect_failed.load(Ordering::Relaxed), 1);
        assert_eq!(c.write_failed.load(Ordering::Relaxed), 0);
        assert_eq!(c.sent.load(Ordering::Relaxed), 1);
        assert!(c.max_queue_ms.load(Ordering::Relaxed) >= 2000);
        assert_eq!(isolated.0.attempted.load(Ordering::Relaxed), 0);
        assert!(counters.describe().contains("peer_sent=1"));
    }

    #[test]
    fn queued_peer_delivery_expires_before_connect_and_preserves_fresh_frames() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let (tx, rx) = mpsc::sync_channel(8);
        // Queue age is part of the budget; dequeuing must not renew it.
        let old = PeerDelivery {
            bytes: b"old".to_vec(),
            deadline: Instant::now() - Duration::from_secs(1),
            created: Instant::now() - Duration::from_secs(2),
            counters: PeerDeliveryCounters::default(),
        };
        tx.send(old).unwrap();
        assert_eq!(
            rx.recv().unwrap().send(&address).unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        tx.send(PeerDelivery::new(b"fresh".to_vec(), Duration::from_secs(2)))
            .unwrap();
        rx.recv().unwrap().send(&address).unwrap();
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut frame = Vec::new();
        stream.read_to_end(&mut frame).unwrap();
        assert_eq!(frame, [0, 0, 0, 5, b'f', b'r', b'e', b's', b'h']);
        // A connection obtained earlier also cannot renew an expired write budget.
        assert_eq!(
            write_frame_until(
                &mut stream,
                b"late",
                Instant::now() - Duration::from_secs(1)
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::TimedOut
        );
    }
}

#[cfg(test)]
mod queue_packet_tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::mpsc::sync_channel;

    fn packet(to: u64, byte: u8) -> matrixraft::peer_runtime::PeerPacket {
        matrixraft::peer_runtime::PeerPacket {
            to,
            bytes: vec![byte],
        }
    }

    /// The rule shared by the packets a Ready returns after it is durable and the packets a leader
    /// hands over before: each goes to the queue of the peer it names, a full queue is counted and
    /// never waited on, and a packet for a peer with no queue is dropped.
    #[test]
    fn a_packet_goes_to_its_peer_and_a_full_queue_is_counted_not_waited_on() {
        let (one, one_rx) = sync_channel(1);
        let (two, two_rx) = sync_channel(8);
        let outgoing = BTreeMap::from([(1u64, one), (2u64, two)]);
        let counters = PeerDeliveryCounters::default();

        queue_packets(
            &outgoing,
            &counters,
            Duration::from_secs(1),
            vec![packet(1, 10), packet(1, 11), packet(2, 20), packet(9, 90)],
        );

        assert!(one_rx.try_recv().is_ok(), "peer 1 gets its first packet");
        assert!(
            one_rx.try_recv().is_err(),
            "peer 1's queue holds one, so its second packet was dropped, not queued"
        );
        assert!(two_rx.try_recv().is_ok(), "peer 2 gets its packet");
        assert!(two_rx.try_recv().is_err());
        let described = counters.describe();
        assert!(
            described.contains("peer_attempted=3;"),
            "three packets named a peer with a queue: {described}"
        );
        assert!(
            described.contains("peer_queue_rejected=1;"),
            "the second packet to peer 1 found its queue full: {described}"
        );
    }
}
