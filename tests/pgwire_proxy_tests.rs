use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use pgvx::error::PgvxError;
use pgvx::pgwire::proxy::{BranchResolver, PgProxy, ProxyStats};
use pgvx::pgwire::{
    CANCEL_REQUEST_CODE, InitialPacket, PROTOCOL_VERSION_3, SSL_REQUEST_CODE, StartupMessage,
    encode_startup_message, parse_initial_packet,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Barrier, watch};
use tokio::task::JoinHandle;

struct TestResolver {
    backend_addr: SocketAddr,
    wake_delay: Duration,
    wake_calls: AtomicUsize,
    fail_first_n: AtomicUsize,
    activity_log: Mutex<Vec<(String, usize)>>,
}

impl TestResolver {
    fn new(backend_addr: SocketAddr, wake_delay: Duration) -> Self {
        Self {
            backend_addr,
            wake_delay,
            wake_calls: AtomicUsize::new(0),
            fail_first_n: AtomicUsize::new(0),
            activity_log: Mutex::new(Vec::new()),
        }
    }

    fn with_fail_first(backend_addr: SocketAddr, fail_first_n: usize) -> Self {
        Self::with_delay_and_fail_first(backend_addr, Duration::ZERO, fail_first_n)
    }

    fn with_delay_and_fail_first(
        backend_addr: SocketAddr,
        wake_delay: Duration,
        fail_first_n: usize,
    ) -> Self {
        Self {
            backend_addr,
            wake_delay,
            wake_calls: AtomicUsize::new(0),
            fail_first_n: AtomicUsize::new(fail_first_n),
            activity_log: Mutex::new(Vec::new()),
        }
    }

    fn last_activity(&self, branch: &str) -> Option<usize> {
        let log = self.activity_log.lock().unwrap();
        log.iter()
            .rev()
            .find(|(b, _)| b == branch)
            .map(|(_, count)| *count)
    }
}

#[async_trait]
impl BranchResolver for TestResolver {
    async fn resolve_and_wake(&self, _branch: &str) -> Result<SocketAddr, PgvxError> {
        let call_idx = self.wake_calls.fetch_add(1, Ordering::SeqCst);
        if !self.wake_delay.is_zero() {
            tokio::time::sleep(self.wake_delay).await;
        }
        if call_idx < self.fail_first_n.load(Ordering::SeqCst) {
            return Err(PgvxError::Backend("transient boot failure".to_string()));
        }
        Ok(self.backend_addr)
    }

    fn record_activity(&self, branch: &str, active_conns: usize) {
        let mut log = self.activity_log.lock().unwrap();
        log.push((branch.to_string(), active_conns));
    }
}

async fn read_packet(stream: &mut TcpStream) -> Vec<u8> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await.unwrap();
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut buf = vec![0u8; len];
    buf[0..4].copy_from_slice(&len_buf);
    stream.read_exact(&mut buf[4..]).await.unwrap();
    buf
}

async fn spawn_echo_backend(expected_user: &'static str) -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let raw = read_packet(&mut sock).await;
                let pkt = parse_initial_packet(&raw).expect("backend received valid startup");
                match pkt {
                    InitialPacket::Startup(msg) => {
                        let user = msg
                            .params
                            .iter()
                            .find(|(k, _)| k == "user")
                            .map(|(_, v)| v.as_str());
                        assert_eq!(user, Some(expected_user));
                    }
                    other => panic!("expected StartupMessage, got {other:?}"),
                }

                let mut buf = [0u8; 1024];
                loop {
                    match sock.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            if sock.write_all(&buf[..n]).await.is_err() {
                                break;
                            }
                        }
                    }
                }
            });
        }
    });
    (addr, task)
}

async fn spawn_proxy(
    resolver: Arc<dyn BranchResolver>,
    startup_timeout: Duration,
) -> (
    SocketAddr,
    Arc<ProxyStats>,
    watch::Sender<bool>,
    JoinHandle<Result<(), PgvxError>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stats = Arc::new(ProxyStats::default());
    let proxy = PgProxy::new(addr, resolver, startup_timeout, stats.clone());
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(async move { proxy.serve_with_listener(listener, rx).await });
    (addr, stats, tx, handle)
}

fn ssl_request_bytes() -> [u8; 8] {
    let mut buf = [0u8; 8];
    buf[0..4].copy_from_slice(&8u32.to_be_bytes());
    buf[4..8].copy_from_slice(&SSL_REQUEST_CODE.to_be_bytes());
    buf
}

fn cancel_request_bytes(pid: i32, secret: i32) -> [u8; 16] {
    let mut buf = [0u8; 16];
    buf[0..4].copy_from_slice(&16u32.to_be_bytes());
    buf[4..8].copy_from_slice(&CANCEL_REQUEST_CODE.to_be_bytes());
    buf[8..12].copy_from_slice(&pid.to_be_bytes());
    buf[12..16].copy_from_slice(&secret.to_be_bytes());
    buf
}

fn startup_bytes(user: &str, database: &str) -> Vec<u8> {
    encode_startup_message(&StartupMessage {
        protocol_version: PROTOCOL_VERSION_3,
        params: vec![
            ("user".to_string(), user.to_string()),
            ("database".to_string(), database.to_string()),
        ],
    })
}

async fn wait_until<F>(timeout: Duration, mut cond: F)
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not satisfied within {timeout:?}");
}

async fn assert_socket_closed(stream: &mut TcpStream) {
    let mut buf = [0u8; 16];
    let res = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf))
        .await
        .expect("timed out waiting for proxy to close socket");
    assert!(matches!(res, Ok(0) | Err(_)), "expected closed socket, got {res:?}");
}

#[tokio::test]
async fn test_ssl_request_denied_then_startup_forwarded_with_stripped_branch() {
    let (backend_addr, backend_task) = spawn_echo_backend("postgres").await;
    let resolver = Arc::new(TestResolver::new(backend_addr, Duration::ZERO));
    let (proxy_addr, stats, shutdown_tx, proxy_task) =
        spawn_proxy(resolver.clone(), Duration::from_secs(2)).await;

    let mut client = TcpStream::connect(proxy_addr).await.unwrap();
    client.write_all(&ssl_request_bytes()).await.unwrap();

    let mut ssl_reply = [0u8; 1];
    client.read_exact(&mut ssl_reply).await.unwrap();
    assert_eq!(ssl_reply, [b'N']);

    client
        .write_all(&startup_bytes("postgres.dev", "app"))
        .await
        .unwrap();

    let payload = b"SELECT 1;";
    client.write_all(payload).await.unwrap();
    let mut echoed = [0u8; 9];
    client.read_exact(&mut echoed).await.unwrap();
    assert_eq!(&echoed, payload);

    drop(client);

    wait_until(Duration::from_secs(2), || {
        stats.active_connections.load(Ordering::SeqCst) == 0
            && resolver.last_activity("dev") == Some(0)
    })
    .await;

    assert_eq!(stats.total_connections.load(Ordering::SeqCst), 1);
    assert_eq!(stats.wake_events.load(Ordering::SeqCst), 1);
    assert_eq!(stats.rejected_packets.load(Ordering::SeqCst), 0);
    assert_eq!(stats.proxy_errors.load(Ordering::SeqCst), 0);

    shutdown_tx.send(true).unwrap();
    proxy_task.await.unwrap().unwrap();
    backend_task.abort();
}

#[tokio::test]
async fn test_concurrent_connections_coalesce_single_wake() {
    const CLIENT_COUNT: usize = 10;

    let (backend_addr, backend_task) = spawn_echo_backend("postgres").await;
    let resolver = Arc::new(TestResolver::new(backend_addr, Duration::from_millis(80)));
    let (proxy_addr, stats, shutdown_tx, proxy_task) =
        spawn_proxy(resolver.clone(), Duration::from_secs(2)).await;

    let barrier = Arc::new(Barrier::new(CLIENT_COUNT));
    let mut clients = Vec::with_capacity(CLIENT_COUNT);
    for idx in 0..CLIENT_COUNT {
        let barrier = barrier.clone();
        clients.push(tokio::spawn(async move {
            let mut client = TcpStream::connect(proxy_addr).await.unwrap();
            barrier.wait().await;
            client
                .write_all(&startup_bytes("postgres.sleepy", "app"))
                .await
                .unwrap();

            let msg = format!("ping-{idx:02}");
            client.write_all(msg.as_bytes()).await.unwrap();
            let mut echoed = vec![0u8; msg.len()];
            client.read_exact(&mut echoed).await.unwrap();
            assert_eq!(echoed, msg.as_bytes());
        }));
    }

    for client in clients {
        client.await.unwrap();
    }

    assert_eq!(resolver.wake_calls.load(Ordering::SeqCst), 1);
    assert_eq!(stats.wake_events.load(Ordering::SeqCst), 1);

    wait_until(Duration::from_secs(2), || {
        stats.active_connections.load(Ordering::SeqCst) == 0
            && resolver.last_activity("sleepy") == Some(0)
    })
    .await;

    shutdown_tx.send(true).unwrap();
    proxy_task.await.unwrap().unwrap();
    backend_task.abort();
}

#[tokio::test]
async fn test_startup_timeout_drops_stalled_client() {
    let (backend_addr, backend_task) = spawn_echo_backend("postgres").await;
    let resolver = Arc::new(TestResolver::new(backend_addr, Duration::ZERO));
    let (proxy_addr, stats, shutdown_tx, proxy_task) =
        spawn_proxy(resolver, Duration::from_millis(150)).await;

    let mut client = TcpStream::connect(proxy_addr).await.unwrap();
    client.write_all(&[0x00, 0x00]).await.unwrap();

    assert_socket_closed(&mut client).await;

    wait_until(Duration::from_secs(2), || {
        stats.rejected_packets.load(Ordering::SeqCst) == 1
            && stats.active_connections.load(Ordering::SeqCst) == 0
    })
    .await;

    shutdown_tx.send(true).unwrap();
    proxy_task.await.unwrap().unwrap();
    backend_task.abort();
}

#[tokio::test]
async fn test_oversized_short_duplicate_ssl_and_cancel_packets() {
    let (backend_addr, backend_task) = spawn_echo_backend("postgres").await;
    let resolver = Arc::new(TestResolver::new(backend_addr, Duration::ZERO));
    let (proxy_addr, stats, shutdown_tx, proxy_task) =
        spawn_proxy(resolver.clone(), Duration::from_secs(2)).await;

    // Oversized declared length header (far beyond MAX_STARTUP_BYTES, no payload sent)
    let mut oversized = TcpStream::connect(proxy_addr).await.unwrap();
    oversized
        .write_all(&0x7FFF_FFFFu32.to_be_bytes())
        .await
        .unwrap();
    assert_socket_closed(&mut oversized).await;

    // Declared length header < 8
    let mut too_short = TcpStream::connect(proxy_addr).await.unwrap();
    too_short.write_all(&4u32.to_be_bytes()).await.unwrap();
    assert_socket_closed(&mut too_short).await;

    // Repeated SSLRequest after receiving 'N'
    let mut dup_ssl = TcpStream::connect(proxy_addr).await.unwrap();
    dup_ssl.write_all(&ssl_request_bytes()).await.unwrap();
    let mut reply = [0u8; 1];
    dup_ssl.read_exact(&mut reply).await.unwrap();
    assert_eq!(reply, [b'N']);
    dup_ssl.write_all(&ssl_request_bytes()).await.unwrap();
    assert_socket_closed(&mut dup_ssl).await;

    // CancelRequest closes cleanly without incrementing rejected_packets or waking branch
    let mut cancel = TcpStream::connect(proxy_addr).await.unwrap();
    cancel
        .write_all(&cancel_request_bytes(1234, 5678))
        .await
        .unwrap();
    assert_socket_closed(&mut cancel).await;

    wait_until(Duration::from_secs(2), || {
        stats.rejected_packets.load(Ordering::SeqCst) == 3
            && stats.active_connections.load(Ordering::SeqCst) == 0
    })
    .await;
    assert_eq!(resolver.wake_calls.load(Ordering::SeqCst), 0);

    shutdown_tx.send(true).unwrap();
    proxy_task.await.unwrap().unwrap();
    backend_task.abort();
}

#[tokio::test]
async fn test_failed_wake_clears_flight_for_retry() {
    let (backend_addr, backend_task) = spawn_echo_backend("postgres").await;
    let resolver = Arc::new(TestResolver::with_fail_first(backend_addr, 1));
    let (proxy_addr, stats, shutdown_tx, proxy_task) =
        spawn_proxy(resolver.clone(), Duration::from_secs(2)).await;

    let mut first = TcpStream::connect(proxy_addr).await.unwrap();
    first
        .write_all(&startup_bytes("postgres.flaky", "app"))
        .await
        .unwrap();
    assert_socket_closed(&mut first).await;

    wait_until(Duration::from_secs(2), || {
        stats.proxy_errors.load(Ordering::SeqCst) == 1
            && stats.active_connections.load(Ordering::SeqCst) == 0
            && resolver.last_activity("flaky") == Some(0)
    })
    .await;

    let mut second = TcpStream::connect(proxy_addr).await.unwrap();
    second
        .write_all(&startup_bytes("postgres.flaky", "app"))
        .await
        .unwrap();
    second.write_all(b"ok").await.unwrap();
    let mut echoed = [0u8; 2];
    second.read_exact(&mut echoed).await.unwrap();
    assert_eq!(&echoed, b"ok");
    drop(second);

    wait_until(Duration::from_secs(2), || {
        stats.active_connections.load(Ordering::SeqCst) == 0
            && resolver.last_activity("flaky") == Some(0)
    })
    .await;
    assert_eq!(resolver.wake_calls.load(Ordering::SeqCst), 2);
    assert_eq!(stats.wake_events.load(Ordering::SeqCst), 1);

    shutdown_tx.send(true).unwrap();
    proxy_task.await.unwrap().unwrap();
    backend_task.abort();
}

#[tokio::test]
async fn test_concurrent_failed_wake_coalesces_then_retries() {
    const CLIENT_COUNT: usize = 10;

    let (backend_addr, backend_task) = spawn_echo_backend("postgres").await;
    let resolver = Arc::new(TestResolver::with_delay_and_fail_first(
        backend_addr,
        Duration::from_millis(80),
        1,
    ));
    let (proxy_addr, stats, shutdown_tx, proxy_task) =
        spawn_proxy(resolver.clone(), Duration::from_secs(2)).await;

    let barrier = Arc::new(Barrier::new(CLIENT_COUNT));
    let mut clients = Vec::with_capacity(CLIENT_COUNT);
    for _ in 0..CLIENT_COUNT {
        let barrier = barrier.clone();
        clients.push(tokio::spawn(async move {
            let mut client = TcpStream::connect(proxy_addr).await.unwrap();
            barrier.wait().await;
            client
                .write_all(&startup_bytes("postgres.flaky-concurrent", "app"))
                .await
                .unwrap();
            assert_socket_closed(&mut client).await;
        }));
    }

    for client in clients {
        client.await.unwrap();
    }

    wait_until(Duration::from_secs(2), || {
        stats.proxy_errors.load(Ordering::SeqCst) == CLIENT_COUNT as u64
            && stats.active_connections.load(Ordering::SeqCst) == 0
            && resolver.last_activity("flaky-concurrent") == Some(0)
    })
    .await;

    assert_eq!(resolver.wake_calls.load(Ordering::SeqCst), 1);
    assert_eq!(stats.wake_events.load(Ordering::SeqCst), 0);

    let mut retry = TcpStream::connect(proxy_addr).await.unwrap();
    retry
        .write_all(&startup_bytes("postgres.flaky-concurrent", "app"))
        .await
        .unwrap();
    retry.write_all(b"retry-ok").await.unwrap();
    let mut echoed = [0u8; 8];
    retry.read_exact(&mut echoed).await.unwrap();
    assert_eq!(&echoed, b"retry-ok");
    drop(retry);

    wait_until(Duration::from_secs(2), || {
        stats.active_connections.load(Ordering::SeqCst) == 0
            && resolver.last_activity("flaky-concurrent") == Some(0)
    })
    .await;
    assert_eq!(resolver.wake_calls.load(Ordering::SeqCst), 2);
    assert_eq!(stats.wake_events.load(Ordering::SeqCst), 1);

    shutdown_tx.send(true).unwrap();
    proxy_task.await.unwrap().unwrap();
    backend_task.abort();
}
