use std::collections::HashMap;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt, copy_bidirectional};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, watch};
use tokio::time::Instant;

use crate::error::PgvxError;

use super::{
    InitialPacket, MAX_STARTUP_BYTES, StartupMessage, encode_startup_message,
    extract_and_strip_branch, parse_initial_packet,
};

const BACKEND_DIAL_RETRY_INTERVAL: Duration = Duration::from_millis(50);
const BACKEND_DIAL_TIMEOUT: Duration = Duration::from_secs(10);
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(10);

type FlightSlot = Arc<Mutex<Option<Result<SocketAddr, String>>>>;
type FlightMap = Mutex<HashMap<String, FlightSlot>>;

/// Resolves a Postgres branch name to its backend VM address (waking it if hibernated)
/// and receives active connection updates for idle tracking.
#[async_trait]
pub trait BranchResolver: Send + Sync {
    async fn resolve_and_wake(&self, branch: &str) -> Result<SocketAddr, PgvxError>;
    fn record_activity(&self, branch: &str, active_conns: usize);
}

/// Atomic proxy metrics exported for inspection and diagnostics.
#[derive(Debug, Default)]
pub struct ProxyStats {
    pub active_connections: AtomicUsize,
    pub total_connections: AtomicU64,
    pub wake_events: AtomicU64,
    pub rejected_packets: AtomicU64,
    pub proxy_errors: AtomicU64,
}

/// Async TCP proxy that accepts Postgres clients on a single port, handles `SSLRequest`,
/// routes by `StartupMessage`, coalesces concurrent wakes per branch, and forwards traffic
/// bidirectionally to the resolved backend VM.
pub struct PgProxy {
    listen_addr: SocketAddr,
    shared: Arc<ProxyState>,
}

struct ProxyState {
    resolver: Arc<dyn BranchResolver>,
    startup_timeout: Duration,
    stats: Arc<ProxyStats>,
    flights: FlightMap,
    branch_conns: Arc<StdMutex<HashMap<String, usize>>>,
}

enum HandshakeOutcome {
    Startup(StartupMessage),
    CloseCleanly,
}

enum ReadPacketError {
    Rejected(PgvxError),
    Io(std::io::Error),
}

struct GlobalConnGuard {
    stats: Arc<ProxyStats>,
}

impl GlobalConnGuard {
    fn new(stats: Arc<ProxyStats>) -> Self {
        stats.total_connections.fetch_add(1, Ordering::Relaxed);
        stats.active_connections.fetch_add(1, Ordering::Relaxed);
        Self { stats }
    }
}

impl Drop for GlobalConnGuard {
    fn drop(&mut self) {
        self.stats.active_connections.fetch_sub(1, Ordering::Relaxed);
    }
}

struct BranchConnGuard {
    branch: String,
    branch_conns: Arc<StdMutex<HashMap<String, usize>>>,
    resolver: Arc<dyn BranchResolver>,
}

impl BranchConnGuard {
    fn new(
        branch: String,
        branch_conns: Arc<StdMutex<HashMap<String, usize>>>,
        resolver: Arc<dyn BranchResolver>,
    ) -> Self {
        let mut map = branch_conns
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = map.entry(branch.clone()).or_insert(0);
        *entry += 1;
        let new_count = *entry;
        // Call while holding branch_conns so transitions and notifications stay strictly ordered.
        resolver.record_activity(&branch, new_count);
        drop(map);
        Self {
            branch,
            branch_conns,
            resolver,
        }
    }
}

impl Drop for BranchConnGuard {
    fn drop(&mut self) {
        let mut map = self
            .branch_conns
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let new_count = match map.get_mut(&self.branch) {
            Some(count) if *count > 1 => {
                *count -= 1;
                *count
            }
            Some(_) => {
                map.remove(&self.branch);
                0
            }
            None => 0,
        };
        // Call while holding branch_conns so a stale 0 cannot be delivered after a later 1.
        self.resolver.record_activity(&self.branch, new_count);
    }
}

impl PgProxy {
    pub fn new(
        listen_addr: SocketAddr,
        resolver: Arc<dyn BranchResolver>,
        startup_timeout: Duration,
        stats: Arc<ProxyStats>,
    ) -> Self {
        Self {
            listen_addr,
            shared: Arc::new(ProxyState {
                resolver,
                startup_timeout,
                stats,
                flights: Mutex::new(HashMap::new()),
                branch_conns: Arc::new(StdMutex::new(HashMap::new())),
            }),
        }
    }

    pub async fn serve_with_listener(
        &self,
        listener: TcpListener,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<(), PgvxError> {
        if *shutdown.borrow() {
            return Ok(());
        }

        loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, peer_addr)) => {
                            let _ = stream.set_nodelay(true);
                            let state = self.shared.clone();
                            tokio::spawn(async move {
                                state.handle_connection(stream, peer_addr).await;
                            });
                        }
                        Err(err) => {
                            self.shared.stats.proxy_errors.fetch_add(1, Ordering::Relaxed);
                            tracing::warn!(error = %err, "failed to accept TCP connection");
                            tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                        }
                    }
                }
            }
        }

        Ok(())
    }

    pub async fn serve(&self, shutdown: watch::Receiver<bool>) -> Result<(), PgvxError> {
        let listener = TcpListener::bind(self.listen_addr).await?;
        self.serve_with_listener(listener, shutdown).await
    }
}

impl ProxyState {
    async fn handle_connection(&self, mut client: TcpStream, peer_addr: SocketAddr) {
        let _global_guard = GlobalConnGuard::new(self.stats.clone());

        let startup_msg = match self.read_handshake(&mut client, peer_addr).await {
            Some(HandshakeOutcome::Startup(msg)) => msg,
            Some(HandshakeOutcome::CloseCleanly) | None => return,
        };

        let (branch, stripped) = extract_and_strip_branch(&startup_msg);
        if branch.is_empty() {
            self.stats.rejected_packets.fetch_add(1, Ordering::Relaxed);
            tracing::debug!(peer = %peer_addr, "rejected startup packet with empty branch name");
            return;
        }

        let _branch_guard = BranchConnGuard::new(
            branch.clone(),
            self.branch_conns.clone(),
            self.resolver.clone(),
        );

        let backend_addr = match self.resolve_with_coalescing(&branch).await {
            Ok(addr) => addr,
            Err(err) => {
                self.stats.proxy_errors.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(peer = %peer_addr, branch = %branch, error = %err, "failed to resolve or wake branch");
                return;
            }
        };

        let mut backend = match connect_backend_with_retry(backend_addr).await {
            Ok(stream) => {
                let _ = stream.set_nodelay(true);
                stream
            }
            Err(err) => {
                self.stats.proxy_errors.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(peer = %peer_addr, branch = %branch, backend = %backend_addr, error = %err, "failed to dial branch backend");
                return;
            }
        };

        let encoded = encode_startup_message(&stripped);
        if let Err(err) = backend.write_all(&encoded).await {
            self.stats.proxy_errors.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(peer = %peer_addr, branch = %branch, backend = %backend_addr, error = %err, "failed to forward startup packet");
            return;
        }
        if let Err(err) = backend.flush().await {
            self.stats.proxy_errors.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(peer = %peer_addr, branch = %branch, backend = %backend_addr, error = %err, "failed to flush startup packet");
            return;
        }

        if let Err(err) = copy_bidirectional(&mut client, &mut backend).await {
            self.stats.proxy_errors.fetch_add(1, Ordering::Relaxed);
            tracing::debug!(peer = %peer_addr, branch = %branch, error = %err, "bidirectional proxy copy ended with error");
        }
    }

    async fn read_handshake(
        &self,
        client: &mut TcpStream,
        peer_addr: SocketAddr,
    ) -> Option<HandshakeOutcome> {
        let mut saw_ssl_request = false;
        let handshake = async {
            loop {
                let pkt = match read_next_initial_packet(client).await {
                    Ok(Some(pkt)) => pkt,
                    Ok(None) => return Ok(HandshakeOutcome::CloseCleanly),
                    Err(err) => return Err(err),
                };

                match pkt {
                    InitialPacket::SslRequest => {
                        if saw_ssl_request {
                            return Err(ReadPacketError::Rejected(PgvxError::WireProtocol(
                                "duplicate SSLRequest".to_string(),
                            )));
                        }
                        saw_ssl_request = true;
                        client.write_all(b"N").await.map_err(ReadPacketError::Io)?;
                        client.flush().await.map_err(ReadPacketError::Io)?;
                    }
                    InitialPacket::CancelRequest { pid, secret } => {
                        tracing::debug!(peer = %peer_addr, pid, secret, "closing connection on CancelRequest");
                        return Ok(HandshakeOutcome::CloseCleanly);
                    }
                    InitialPacket::Startup(msg) => {
                        return Ok(HandshakeOutcome::Startup(msg));
                    }
                }
            }
        };

        match tokio::time::timeout(self.startup_timeout, handshake).await {
            Ok(Ok(outcome)) => Some(outcome),
            Ok(Err(ReadPacketError::Rejected(err))) => {
                self.stats.rejected_packets.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(peer = %peer_addr, error = %err, "rejected initial packet");
                None
            }
            Ok(Err(ReadPacketError::Io(err))) => {
                self.stats.proxy_errors.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(peer = %peer_addr, error = %err, "IO error during startup handshake");
                None
            }
            Err(_) => {
                self.stats.rejected_packets.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(peer = %peer_addr, timeout = ?self.startup_timeout, "startup handshake timed out");
                None
            }
        }
    }

    async fn resolve_with_coalescing(&self, branch: &str) -> Result<SocketAddr, PgvxError> {
        let slot = {
            let mut flights = self.flights.lock().await;
            flights
                .entry(branch.to_string())
                .or_insert_with(|| Arc::new(Mutex::new(None)))
                .clone()
        };

        let mut resolved = slot.lock().await;
        if let Some(result) = resolved.as_ref() {
            return match result {
                Ok(addr) => Ok(*addr),
                Err(msg) => Err(PgvxError::Backend(msg.clone())),
            };
        }

        let result = self.resolver.resolve_and_wake(branch).await;
        {
            let mut flights = self.flights.lock().await;
            if flights
                .get(branch)
                .is_some_and(|existing| Arc::ptr_eq(existing, &slot))
            {
                flights.remove(branch);
            }
        }

        match result {
            Ok(addr) => {
                *resolved = Some(Ok(addr));
                self.stats.wake_events.fetch_add(1, Ordering::Relaxed);
                Ok(addr)
            }
            Err(err) => {
                *resolved = Some(Err(err.to_string()));
                Err(err)
            }
        }
    }
}

async fn read_next_initial_packet(
    stream: &mut TcpStream,
) -> Result<Option<InitialPacket>, ReadPacketError> {
    let mut len_buf = [0u8; 4];
    let first = stream
        .read(&mut len_buf[..1])
        .await
        .map_err(ReadPacketError::Io)?;
    if first == 0 {
        return Ok(None);
    }

    if let Err(err) = stream.read_exact(&mut len_buf[1..]).await {
        return Err(if err.kind() == ErrorKind::UnexpectedEof {
            ReadPacketError::Rejected(PgvxError::WireProtocol(
                "client disconnected mid-header".to_string(),
            ))
        } else {
            ReadPacketError::Io(err)
        });
    }

    let declared_len = u32::from_be_bytes(len_buf) as usize;
    if !(8..=MAX_STARTUP_BYTES).contains(&declared_len) {
        return Err(ReadPacketError::Rejected(PgvxError::WireProtocol(format!(
            "declared packet length {declared_len} out of bounds [8, {MAX_STARTUP_BYTES}]"
        ))));
    }

    let mut buf = vec![0u8; declared_len];
    buf[0..4].copy_from_slice(&len_buf);
    if let Err(err) = stream.read_exact(&mut buf[4..]).await {
        return Err(if err.kind() == ErrorKind::UnexpectedEof {
            ReadPacketError::Rejected(PgvxError::WireProtocol(
                "client disconnected mid-startup packet".to_string(),
            ))
        } else {
            ReadPacketError::Io(err)
        });
    }

    parse_initial_packet(&buf)
        .map(Some)
        .map_err(ReadPacketError::Rejected)
}

async fn connect_backend_with_retry(addr: SocketAddr) -> Result<TcpStream, PgvxError> {
    let deadline = Instant::now() + BACKEND_DIAL_TIMEOUT;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(PgvxError::Timeout(format!(
                "timed out connecting to backend {addr} after {BACKEND_DIAL_TIMEOUT:?}"
            )));
        }

        match tokio::time::timeout(remaining, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => return Ok(stream),
            Ok(Err(err)) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(PgvxError::Timeout(format!(
                        "timed out connecting to backend {addr} after {BACKEND_DIAL_TIMEOUT:?}: {err}"
                    )));
                }
                tokio::time::sleep(BACKEND_DIAL_RETRY_INTERVAL.min(remaining)).await;
            }
            Err(_) => {
                return Err(PgvxError::Timeout(format!(
                    "timed out connecting to backend {addr} after {BACKEND_DIAL_TIMEOUT:?}"
                )));
            }
        }
    }
}
