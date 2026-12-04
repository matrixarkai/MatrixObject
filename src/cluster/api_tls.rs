// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Mutual TLS for bounded storage API connections.
pub use super::tls_config::TlsOptions as ApiTlsOptions;
use std::cell::Cell;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
#[cfg(feature = "peer-tls")]
use std::sync::Mutex;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::{Duration, Instant};

#[cfg(feature = "peer-tls")]
const PROTOCOL: &[u8] = b"matrixobject-api-v1";

#[derive(Clone)]
pub struct ApiTlsConfig {
    _private: (),
    #[cfg(feature = "peer-tls")]
    config: Arc<super::tls_config::TlsConfig>,
}
impl std::fmt::Debug for ApiTlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ApiTlsConfig { authenticated: true }")
    }
}
impl ApiTlsConfig {
    pub(super) fn same_configuration(&self, other: &Self) -> bool {
        #[cfg(feature = "peer-tls")]
        {
            Arc::ptr_eq(&self.config, &other.config)
        }
        #[cfg(not(feature = "peer-tls"))]
        {
            let _ = other;
            true
        }
    }

    pub fn load(options: &ApiTlsOptions) -> io::Result<Self> {
        #[cfg(feature = "peer-tls")]
        {
            Ok(Self {
                _private: (),
                config: Arc::new(super::tls_config::TlsConfig::load(options, PROTOCOL)?),
            })
        }
        #[cfg(not(feature = "peer-tls"))]
        {
            let _ = options;
            Err(invalid("API TLS requires the api-tls or peer-tls feature"))
        }
    }
    pub fn from_env(prefix: &str) -> io::Result<Option<Self>> {
        ApiTlsOptions::from_env(prefix)?
            .as_ref()
            .map(Self::load)
            .transpose()
    }
}
pub(super) fn pin_file(path: &std::path::Path, secure: bool) -> io::Result<()> {
    match std::fs::File::open(path) {
        Ok(file) => {
            let mut bytes = Vec::new();
            file.take(16).read_to_end(&mut bytes)?;
            if secure && bytes == b"tls-v1\n" {
                Ok(())
            } else {
                Err(invalid(
                    "stored API transport requires valid TLS configuration",
                ))
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound && !secure => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)?;
            file.write_all(b"tls-v1\n")?;
            file.sync_all()?;
            #[cfg(unix)]
            std::fs::File::open(
                path.parent()
                    .filter(|parent| !parent.as_os_str().is_empty())
                    .unwrap_or_else(|| std::path::Path::new(".")),
            )?
            .sync_all()?;
            Ok(())
        }
        Err(error) => Err(error),
    }
}
pub(super) fn journal_pin(path: &std::path::Path) -> std::path::PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".api.transport");
    name.into()
}

fn invalid(message: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}
#[cfg(feature = "peer-tls")]
fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or_else(|| io::ErrorKind::TimedOut.into())
}

pub(super) struct ApiSocket {
    socket: TcpStream,
    nonblocking: Arc<AtomicBool>,
    read_deadline: Cell<Option<Instant>>,
    write_deadline: Cell<Option<Instant>>,
    #[cfg(feature = "peer-tls")]
    tls: Option<Arc<Mutex<rustls::Connection>>>,
}
impl std::fmt::Debug for ApiSocket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiSocket")
            .field("peer", &self.socket.peer_addr())
            .finish()
    }
}
impl ApiSocket {
    fn plain(socket: TcpStream, nonblocking: bool) -> Self {
        Self {
            socket,
            nonblocking: Arc::new(AtomicBool::new(nonblocking)),
            read_deadline: Cell::new(None),
            write_deadline: Cell::new(None),
            #[cfg(feature = "peer-tls")]
            tls: None,
        }
    }
    pub(super) fn client(
        socket: TcpStream,
        address: SocketAddr,
        config: Option<&ApiTlsConfig>,
        deadline: Instant,
    ) -> io::Result<Self> {
        #[allow(unused_mut)]
        let mut result = Self::plain(socket, false);
        let Some(config) = config else {
            return Ok(result);
        };
        #[cfg(not(feature = "peer-tls"))]
        {
            let _ = (config, address, deadline);
            Err(invalid("API TLS is unavailable"))
        }
        #[cfg(feature = "peer-tls")]
        {
            let mut connection = rustls::ClientConnection::new(
                config.config.client.clone(),
                rustls::pki_types::ServerName::IpAddress(address.ip().into()),
            )
            .map_err(invalid)?;
            connection.set_buffer_limit(Some(64 * 1024));
            while connection.is_handshaking() || connection.wants_write() {
                while connection.wants_write() {
                    result
                        .socket
                        .set_write_timeout(Some(remaining(deadline)?))?;
                    if connection.write_tls(&mut result.socket)? == 0 {
                        return Err(io::ErrorKind::WriteZero.into());
                    }
                }
                if !connection.is_handshaking() {
                    break;
                }
                result.socket.set_read_timeout(Some(remaining(deadline)?))?;
                if connection.read_tls(&mut result.socket)? == 0 {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                connection.process_new_packets().map_err(invalid)?;
            }
            if connection.alpn_protocol() != Some(PROTOCOL) {
                return Err(invalid("API TLS protocol was not negotiated"));
            }
            result.tls = Some(Arc::new(Mutex::new(rustls::Connection::Client(connection))));
            Ok(result)
        }
    }
    pub(super) fn server(socket: TcpStream, config: Option<&ApiTlsConfig>) -> io::Result<Self> {
        #[allow(unused_mut)]
        let mut result = Self::plain(socket, true);
        if let Some(config) = config {
            #[cfg(not(feature = "peer-tls"))]
            {
                let _ = config;
                return Err(invalid("API TLS is unavailable"));
            }
            #[cfg(feature = "peer-tls")]
            {
                let mut connection =
                    rustls::ServerConnection::new(config.config.server.clone()).map_err(invalid)?;
                connection.set_buffer_limit(Some(64 * 1024));
                result.tls = Some(Arc::new(Mutex::new(rustls::Connection::Server(connection))));
            }
        }
        Ok(result)
    }
    /// Metadata can bind requests to the verified client certificate without trusting the frame.
    pub(super) fn authenticated_client_fingerprint(&self) -> Option<[u8; 32]> {
        #[cfg(feature = "peer-tls")]
        if let Some(tls) = &self.tls {
            let connection = tls.lock().unwrap_or_else(|e| e.into_inner());
            if let rustls::Connection::Server(server) = &*connection {
                if !server.is_handshaking() {
                    return server.peer_certificates()
                        .and_then(|chain| chain.first())
                        .map(|certificate| crate::chunk_integrity::sha256(certificate.as_ref()));
                }
            }
        }
        None
    }
    pub(super) fn raw(&self) -> &TcpStream {
        &self.socket
    }
    pub(super) fn wants_write(&self) -> bool {
        #[cfg(feature = "peer-tls")]
        if let Some(tls) = &self.tls {
            return tls.lock().unwrap_or_else(|e| e.into_inner()).wants_write();
        }
        false
    }
    pub(super) fn try_clone(&self) -> io::Result<Self> {
        Ok(Self {
            socket: self.socket.try_clone()?,
            nonblocking: self.nonblocking.clone(),
            read_deadline: Cell::new(self.read_deadline.get()),
            write_deadline: Cell::new(self.write_deadline.get()),
            #[cfg(feature = "peer-tls")]
            tls: self.tls.clone(),
        })
    }
    pub(super) fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.socket.set_read_timeout(timeout)?;
        self.read_deadline
            .set(timeout.and_then(|value| Instant::now().checked_add(value)));
        Ok(())
    }
    pub(super) fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.socket.set_write_timeout(timeout)?;
        self.write_deadline
            .set(timeout.and_then(|value| Instant::now().checked_add(value)));
        Ok(())
    }
    pub(super) fn set_nonblocking(&self, enabled: bool) -> io::Result<()> {
        if self.nonblocking.load(Ordering::Acquire) == enabled {
            return Ok(());
        }
        self.socket.set_nonblocking(enabled)?;
        self.nonblocking.store(enabled, Ordering::Release);
        Ok(())
    }
    pub(super) fn set_nodelay(&self, enabled: bool) -> io::Result<()> {
        self.socket.set_nodelay(enabled)
    }
    pub(super) fn peer_has_closed(&self) -> io::Result<bool> {
        let was_nonblocking = self.nonblocking.load(Ordering::Acquire);
        if !was_nonblocking {
            self.set_nonblocking(true)?;
        }
        let mut byte = [0];
        let result = match self.socket.peek(&mut byte) {
            Ok(0) => Ok(true),
            Ok(_) => Ok(false),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(false),
            Err(error) => Err(error),
        };
        if !was_nonblocking {
            self.set_nonblocking(false)?;
        }
        result
    }
    pub(super) fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        self.socket.shutdown(how)
    }
    pub(super) fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }
    pub(super) fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.socket.peer_addr()
    }
    #[cfg(feature = "peer-tls")]
    fn write_budget(&self, deadline: Option<Instant>) -> io::Result<()> {
        if !self.nonblocking.load(Ordering::Acquire) {
            if let Some(deadline) = deadline {
                self.socket.set_write_timeout(Some(remaining(deadline)?))?;
            }
        }
        Ok(())
    }
}
impl Read for ApiSocket {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        #[cfg(feature = "peer-tls")]
        if let Some(tls) = &self.tls {
            let mut connection = tls.lock().map_err(|_| invalid("API TLS state poisoned"))?;
            if connection.wants_write() {
                self.write_budget(self.read_deadline.get())?;
                if connection.write_tls(&mut self.socket)? == 0 {
                    return Err(io::ErrorKind::WriteZero.into());
                }
                if connection.wants_write() {
                    return Err(io::ErrorKind::WouldBlock.into());
                }
            }
            if !connection.is_handshaking() && connection.alpn_protocol() != Some(PROTOCOL) {
                return Err(invalid("API TLS protocol was not negotiated"));
            }
            match connection.reader().read(bytes) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                result => return result,
            }
            if !self.nonblocking.load(Ordering::Acquire) {
                if let Some(deadline) = self.read_deadline.get() {
                    self.socket.set_read_timeout(Some(remaining(deadline)?))?;
                }
            }
            if connection.read_tls(&mut (&mut self.socket).take(64 * 1024))? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            connection.process_new_packets().map_err(invalid)?;
            if !connection.is_handshaking() && connection.alpn_protocol() != Some(PROTOCOL) {
                return Err(invalid("API TLS protocol was not negotiated"));
            }
            connection.reader().read(bytes)
        } else {
            self.socket.read(bytes)
        }
        #[cfg(not(feature = "peer-tls"))]
        {
            self.socket.read(bytes)
        }
    }
}
impl Write for ApiSocket {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.flush()?;
        #[cfg(feature = "peer-tls")]
        if let Some(tls) = &self.tls {
            let mut connection = tls.lock().map_err(|_| invalid("API TLS state poisoned"))?;
            if connection.is_handshaking() || connection.alpn_protocol() != Some(PROTOCOL) {
                return Err(invalid("API TLS is not authenticated"));
            }
            return connection
                .writer()
                .write(&bytes[..bytes.len().min(64 * 1024)]);
        }
        self.socket.write(bytes)
    }
    fn write_vectored(&mut self, slices: &[io::IoSlice<'_>]) -> io::Result<usize> {
        self.flush()?;
        #[cfg(feature = "peer-tls")]
        if let Some(tls) = &self.tls {
            let mut connection = tls.lock().map_err(|_| invalid("API TLS state poisoned"))?;
            if connection.is_handshaking() || connection.alpn_protocol() != Some(PROTOCOL) {
                return Err(invalid("API TLS is not authenticated"));
            }
            let mut total = 0;
            for slice in slices {
                let count = slice.len().min(64 * 1024 - total);
                if count == 0 {
                    if total == 64 * 1024 {
                        break;
                    }
                    continue;
                }
                match connection.writer().write(&slice[..count]) {
                    Ok(written) => {
                        total += written;
                        if written < count {
                            break;
                        }
                    }
                    Err(_) if total > 0 => break,
                    Err(error) => return Err(error),
                }
            }
            return Ok(total);
        }
        self.socket.write_vectored(slices)
    }
    fn flush(&mut self) -> io::Result<()> {
        #[cfg(feature = "peer-tls")]
        if let Some(tls) = &self.tls {
            let mut connection = tls.lock().map_err(|_| invalid("API TLS state poisoned"))?;
            if connection.wants_write() {
                self.write_budget(self.write_deadline.get())?;
                if connection.write_tls(&mut self.socket)? == 0 {
                    return Err(io::ErrorKind::WriteZero.into());
                }
                if connection.wants_write() {
                    return Err(io::ErrorKind::WouldBlock.into());
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod socket_state_tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn closed_peer_is_detected_without_consuming_an_open_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (peer, _) = listener.accept().unwrap();
        let socket = ApiSocket::plain(client, false);
        assert!(!socket.peer_has_closed().unwrap());
        drop(peer);
        let deadline = Instant::now() + Duration::from_secs(1);
        while !socket.peer_has_closed().unwrap() && Instant::now() < deadline {
            std::thread::yield_now();
        }
        assert!(socket.peer_has_closed().unwrap());
    }
}

#[cfg(all(
    test,
    feature = "peer-tls",
    feature = "replica-server",
    feature = "meta-server",
    target_os = "linux"
))]
mod tests {
    use super::super::tls_config::tls_test_material::TlsFiles;
    use super::*;
    use crate::cluster::*;
    struct Running {
        stop: Box<dyn Fn()>,
        worker: Option<std::thread::JoinHandle<io::Result<()>>>,
    }
    impl Drop for Running {
        fn drop(&mut self) {
            (self.stop)();
            if let Some(worker) = self.worker.take() {
                worker.join().unwrap().unwrap();
            }
        }
    }
    fn config(files: &TlsFiles) -> ApiTlsConfig {
        ApiTlsConfig::load(&ApiTlsOptions {
            ca_certificate: files.path("ca.pem"),
            certificate: files.path("peer.pem"),
            private_key: files.path("peer.key"),
        })
        .unwrap()
    }
    fn replica(tls: &ApiTlsConfig) -> (String, Running) {
        let server = ReplicaNodeServer::bind(
            "127.0.0.1:0",
            ReplicaNodeOptions {
                tls: Some(tls.clone()),
                worker_threads: 1,
                ..Default::default()
            },
        )
        .unwrap();
        let address = server.local_addr().unwrap().to_string();
        let stop = server.shutdown_handle();
        (
            address,
            Running {
                stop: Box::new(move || stop.stop()),
                worker: Some(std::thread::spawn(move || server.serve())),
            },
        )
    }
    fn options(tls: &ApiTlsConfig) -> ReplicaClientOptions {
        ReplicaClientOptions {
            tls: Some(tls.clone()),
            connect_timeout: Duration::from_secs(2),
            read_timeout: Duration::from_secs(2),
            write_timeout: Duration::from_secs(2),
            ..Default::default()
        }
    }

    #[test]
    fn shared_log_payload_crosses_tls_buffer_boundaries_and_keeps_the_socket_usable() {
        let files = TlsFiles::new();
        let tls = config(&files);
        let server = ReplicaNodeServer::bind_with_journal(
            "127.0.0.1:0",
            ReplicaNodeOptions {
                tls: Some(tls.clone()),
                publication_writes: true,
                ..Default::default()
            },
            &files.path("shared-native.journal"),
        )
        .unwrap();
        let endpoint = server.local_addr().unwrap().to_string();
        let stop = server.shutdown_handle();
        let _running = Running {
            stop: Box::new(move || stop.stop()),
            worker: Some(std::thread::spawn(move || server.serve())),
        };
        let mut client = RemoteReplicaClient::connect_for_native_control(&endpoint, &options(&tls)).unwrap();
        let root = client
            .log_call(LogOpRequest::storage_probe())
            .unwrap()
            .storage_incarnation()
            .unwrap();
        let init = [5; 16];
        client
            .log_call(
                LogOpRequest::initialize_publication(3, 11, 1, 7, init).for_storage(root, init),
            )
            .unwrap();
        let data: Arc<[u8]> = (0..192 * 1024).map(|i| (i % 251) as u8).collect();
        let request = LogOpRequest::append_published(
            3,
            11,
            1,
            7,
            0,
            Vec::new(),
            [8; 16],
            data.len() as u64,
            init,
        )
        .for_storage(root, init);
        let frame = super::super::shared_log_append_request::SharedLogAppendRequest::new(
            request,
            &data,
        )
        .unwrap();
        let reply = client
            .begin_shared_log_before(frame, Some(Instant::now() + Duration::from_secs(2)))
            .unwrap()
            .finish()
            .unwrap();
        let ReplicaReply::LogOp(reply) = reply else {
            panic!("append response missing")
        };
        assert_eq!(reply.published_length, data.len() as u64);
        assert_eq!(reply.durable_length, data.len() as u64);
        let reply = client
            .log_call(
                LogOpRequest::read_initialized_publication(3, 11, 1, 0, data.len() as u32, init)
                    .for_storage(root, init),
            )
            .unwrap();
        assert_eq!(reply.data.as_slice(), data.as_ref());
    }

    #[test]
    fn routed_star_tls_connect_returns_when_quorum_is_ready() {
        use std::sync::mpsc;

        let files = TlsFiles::new();
        let tls = config(&files);
        let nodes: Vec<_> = (0..2).map(|_| replica(&tls)).collect();
        let stalled = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let stalled_endpoint = stalled.local_addr().unwrap().to_string();
        let (accepted_sender, accepted_receiver) = mpsc::channel();
        let (release_sender, release_receiver) = mpsc::channel();
        let stalled_worker = std::thread::spawn(move || {
            let (socket, _) = stalled.accept().unwrap();
            accepted_sender.send(()).unwrap();
            release_receiver.recv().unwrap();
            drop(socket);
        });
        let endpoints = vec![nodes[0].0.clone(), stalled_endpoint, nodes[1].0.clone()];
        let mut client_options = options(&tls);
        client_options.connect_timeout = Duration::from_secs(4);

        let started = Instant::now();
        let set =
            RemoteReplicaSet::connect_routed_quorum(&endpoints, 2, 2, &client_options).unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "a ready star quorum waited for an optional TLS handshake"
        );
        accepted_receiver
            .recv_timeout(Duration::from_secs(1))
            .unwrap();
        release_sender.send(()).unwrap();
        stalled_worker.join().unwrap();
        drop(set);
    }

    #[test]
    fn api_tls_rejects_plaintext_and_foreign_clients_before_mutations() {
        let files = TlsFiles::new();
        let tls = config(&files);
        let (endpoint, _running) = replica(&tls);
        let page = crate::PageId {
            chunk_id: crate::ChunkId::new(1, 1).unwrap(),
            page_index: 0,
        };
        let plain = ReplicaClientOptions {
            read_timeout: Duration::from_millis(300),
            ..Default::default()
        };
        assert!(RemoteReplicaClient::connect(&endpoint, &plain)
            .and_then(|mut client| client.write_chunk(page.clone(), 0, b"plain"))
            .is_err());
        let foreign = TlsFiles::new();
        let stranger = ApiTlsConfig::load(&ApiTlsOptions {
            ca_certificate: files.path("ca.pem"),
            certificate: foreign.path("peer.pem"),
            private_key: foreign.path("peer.key"),
        })
        .unwrap();
        assert!(RemoteReplicaClient::connect(&endpoint, &options(&stranger))
            .and_then(|mut client| client.write_chunk(page, 0, b"foreign"))
            .is_err());
        let mut client = RemoteReplicaClient::connect(&endpoint, &options(&tls)).unwrap();
        assert_eq!(client.ping().unwrap(), 0);
    }

    #[test]
    fn api_tls_checks_server_identity_and_requires_client_certificates() {
        let files = TlsFiles::new();
        let tls = config(&files);
        let (endpoint, _running) = replica(&tls);
        let foreign = TlsFiles::new();
        let wrong_trust = ApiTlsConfig::load(&ApiTlsOptions {
            ca_certificate: foreign.path("ca.pem"),
            certificate: files.path("peer.pem"),
            private_key: files.path("peer.key"),
        })
        .unwrap();
        assert!(RemoteReplicaClient::connect(&endpoint, &options(&wrong_trust)).is_err());

        files.issue("other-address", "127.0.0.2");
        let wrong_address = ApiTlsConfig::load(&ApiTlsOptions {
            ca_certificate: files.path("ca.pem"),
            certificate: files.path("other-address.pem"),
            private_key: files.path("other-address.key"),
        })
        .unwrap();
        let (other_endpoint, _other_running) = replica(&wrong_address);
        assert!(RemoteReplicaClient::connect(&other_endpoint, &options(&tls)).is_err());

        let mut roots = rustls::RootCertStore::empty();
        let ca = std::fs::read(files.path("ca.pem")).unwrap();
        for certificate in rustls_pemfile::certs(&mut ca.as_slice()) {
            roots.add(certificate.unwrap()).unwrap();
        }
        let mut anonymous = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
        anonymous.alpn_protocols = vec![PROTOCOL.to_vec()];
        let mut connection = rustls::ClientConnection::new(
            Arc::new(anonymous),
            rustls::pki_types::ServerName::IpAddress(
                "127.0.0.1".parse::<std::net::IpAddr>().unwrap().into(),
            ),
        )
        .unwrap();
        let mut socket = TcpStream::connect(&endpoint).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        socket
            .set_write_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut stream = rustls::Stream::new(&mut connection, &mut socket);
        // A client can finish its half of TLS before seeing the server's refusal.
        // Either the write or the following read must fail without an API reply.
        let denied = stream.write_all(b"unauthenticated").is_err()
            || stream.read(&mut [0; 1]).map_or(true, |count| count == 0);
        assert!(denied, "anonymous client received application bytes");
        let mut client = RemoteReplicaClient::connect(&endpoint, &options(&tls)).unwrap();
        assert_eq!(client.ping().unwrap(), 0);
    }

    #[test]
    fn metadata_dispatch_distinguishes_authenticated_client_certificates() {
        use super::super::connections::{self, Dispatch, Options};
        use super::super::shutdown::ServerShutdown;
        use super::super::wire::PROTOCOL_STAMP;
        use std::{net::TcpListener, sync::atomic::AtomicU64};

        let files = TlsFiles::new();
        files.issue("other-client", "127.0.0.1");
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let stop = Arc::new(ServerShutdown::default());
        let stop_on_drop = Arc::clone(&stop);
        let tls = config(&files);
        let _running = Running {
            stop: Box::new(move || stop_on_drop.stop()),
            worker: Some(std::thread::spawn(move || {
                connections::accept_loop_with_authenticated_responders(
                    listener, &AtomicU64::new(0), &AtomicU64::new(0),
                    vec![|_, _: &[u8], peer: Option<[u8; 32]>| peer.unwrap().to_vec()],
                    stop,
                    Options {
                        tls: Some(tls),
                        max_payload_bytes: 64,
                        read_timeout: Duration::from_secs(2),
                        write_timeout: Duration::from_secs(2),
                        connections_per_worker: 4,
                    },
                    Dispatch::new(1, 4),
                );
                Ok(())
            })),
        };
        for name in ["peer", "other-client"] {
            let certificate = files.path(format!("{name}.pem"));
            let der = std::fs::read(&certificate).unwrap();
            let leaf = rustls_pemfile::certs(&mut der.as_slice()).next().unwrap().unwrap();
            let expected = crate::chunk_integrity::sha256(leaf.as_ref());
            let tls = ApiTlsConfig::load(&ApiTlsOptions {
                ca_certificate: files.path("ca.pem"),
                certificate,
                private_key: files.path(format!("{name}.key")),
            }).unwrap();
            let tcp = TcpStream::connect(address).unwrap();
            let mut client = ApiSocket::client(
                tcp, address, Some(&tls), Instant::now() + Duration::from_secs(2),
            ).unwrap();
            for _ in 0..2 {
                client.write_all(&[PROTOCOL_STAMP, 1, 0, 0, 0, 0]).unwrap();
                client.flush().unwrap();
                let mut actual = [0; 32];
                client.read_exact(&mut actual).unwrap();
                assert_eq!(actual, expected);
            }
        }
    }

    #[test]
    fn native_publication_admission_uses_the_authenticated_tenant() {
        use super::super::native_object_commands::tests::begin_request;
        use std::{fmt::Write as _, num::NonZeroUsize};

        let files = TlsFiles::new();
        files.issue("second", "127.0.0.1");
        files.issue("unmapped", "127.0.0.1");
        let fingerprint = |name: &str| {
            let pem = std::fs::read(files.path(format!("{name}.pem"))).unwrap();
            let leaf = rustls_pemfile::certs(&mut pem.as_slice()).next().unwrap().unwrap();
            crate::chunk_integrity::sha256(leaf.as_ref())
        };
        let hex = |digest: [u8; 32]| {
            digest.iter().fold(String::with_capacity(64), |mut text, byte| {
                write!(&mut text, "{byte:02x}").unwrap();
                text
            })
        };
        let first = fingerprint("peer");
        let admission = NativeTenantAdmission::parse(
            &format!("{} first\n{} second\n", hex(first), hex(fingerprint("second"))),
            NonZeroUsize::new(1).unwrap(),
        ).unwrap();
        let held = admission.reserve(Some(first)).unwrap();
        let tls = config(&files);
        let mut server = MetaNodeServer::bind(
            "127.0.0.1:0",
            MetaNodeOptions { tls: Some(tls), ..Default::default() },
        ).unwrap();
        server.enable_native_tenant_admission(admission).unwrap();
        let endpoint = server.local_addr().unwrap().to_string();
        let stop = server.shutdown_handle();
        let _running = Running {
            stop: Box::new(move || stop.stop()),
            worker: Some(std::thread::spawn(move || server.serve())),
        };
        let call = |name: &str, key: &str| {
            let tls = ApiTlsConfig::load(&ApiTlsOptions {
                ca_certificate: files.path("ca.pem"),
                certificate: files.path(format!("{name}.pem")),
                private_key: files.path(format!("{name}.key")),
            }).unwrap();
            let mut client = RemoteMetaClient::connect(
                &endpoint, &MetaClientOptions { tls: Some(tls), ..Default::default() },
            ).unwrap();
            client.native_object(begin_request(key)).unwrap_err().to_string()
        };
        assert!(call("peer", "first").contains("native tenant publication limit reached"));
        assert!(call("second", "first").contains("requires durable metadata storage"));
        assert!(call("unmapped", "second").contains("native publication requires a configured tenant"));
        drop(held);
        assert!(call("peer", "second").contains("requires durable metadata storage"));
    }

    #[test]
    fn api_tls_bounds_stalled_handshakes_and_server_shutdown() {
        let files = TlsFiles::new();
        let tls = config(&files);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        let began = Instant::now();
        assert!(RemoteReplicaClient::connect(
            &endpoint,
            &ReplicaClientOptions {
                connect_timeout: Duration::from_millis(100),
                ..options(&tls)
            }
        )
        .is_err());
        assert!(began.elapsed() < Duration::from_secs(1));
        let (endpoint, running) = replica(&tls);
        let mut socket = TcpStream::connect(endpoint).unwrap();
        socket.write_all(&[22, 3]).unwrap();
        let began = Instant::now();
        drop(running);
        assert!(began.elapsed() < Duration::from_secs(1));
    }
}
