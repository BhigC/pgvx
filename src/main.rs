use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use clap::Parser;
use pgvx::api::{AppState, MetricsRegistry, build_router};
use pgvx::backend::VirtaxBackend;
use pgvx::backend::mock::MockVirtaxBackend;
use pgvx::bench::{BenchSuite, format_bench_markdown};
use pgvx::cli::{BenchCmd, BranchAction, Cli, Command, LabAction, PointAction};
use pgvx::cluster::ClusterController;
use pgvx::config::PgvxConfig;
use pgvx::error::PgvxError;
use pgvx::lab::{LabRunReport, LabSpec, MigrationLab, format_lab_table};
use pgvx::pgwire::proxy::{PgProxy, ProxyStats};
use pgvx::store::Store;
use serde::Serialize;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;

const IDLE_REAPER_INTERVAL: Duration = Duration::from_secs(10);

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    if let Err(err) = run(cli).await {
        eprintln!("error: {err}");
        std::process::exit(1);
    }
}

async fn run(cli: Cli) -> Result<(), PgvxError> {
    let config = cli.to_config();
    match cli.command {
        Command::Init => {
            let backend = build_backend(cli.mock)?;
            let store = Store::open(&config.db_path)?;
            let controller = ClusterController::new(config, backend, store);
            let branch = controller.init_cluster().await?;
            print_json(&branch)?;
        }
        Command::Daemon => {
            let backend = build_backend(cli.mock)?;
            run_daemon(config, backend).await?;
        }
        Command::Branch(cmd) => match cli.api {
            Some(base_url) => run_branch_via_api(&base_url, cmd.action).await?,
            None => {
                let backend = build_backend(cli.mock)?;
                let store = Store::open(&config.db_path)?;
                let controller = ClusterController::new(config, backend, store.clone());
                run_branch_local(controller, store, cmd.action).await?;
            }
        },
        Command::Point(cmd) => match cli.api {
            Some(base_url) => run_point_via_api(&base_url, cmd.action).await?,
            None => {
                let backend = build_backend(cli.mock)?;
                let store = Store::open(&config.db_path)?;
                let controller = ClusterController::new(config, backend, store.clone());
                run_point_local(controller, store, cmd.action).await?;
            }
        },
        Command::Lab(cmd) => match cmd.action {
            LabAction::Run {
                source,
                point,
                variants,
                workload,
                keep_vms,
                json: as_json,
            } => {
                let spec = LabSpec {
                    source_branch: source,
                    point_id: point,
                    variants,
                    workload_sql: workload,
                    keep_vms,
                };
                let report: LabRunReport = match cli.api {
                    Some(base_url) => {
                        let body = serde_json::to_string(&spec)?;
                        let resp = http_request(&base_url, "POST", "/v1/lab/run", Some(&body)).await?;
                        serde_json::from_str(&resp)?
                    }
                    None => {
                        let backend = build_backend(cli.mock)?;
                        let store = Store::open(&config.db_path)?;
                        let network_id = backend.ensure_network(&config.network_name).await?;
                        let controller =
                            ClusterController::new(config, backend.clone(), store.clone());
                        let lab = MigrationLab::new(controller, backend, store, network_id);
                        lab.run(spec).await?
                    }
                };
                if as_json {
                    print_json(&report)?;
                } else {
                    print!("{}", format_lab_table(&report));
                }
            }
        },
        Command::Bench(cmd) => {
            if cli.api.is_some() {
                return Err(PgvxError::Config(
                    "bench runs directly against the backend; omit --api".to_string(),
                ));
            }
            let backend = build_backend(cli.mock)?;
            run_bench(config, backend, cmd).await?;
        }
    }
    Ok(())
}

fn build_backend(use_mock: bool) -> Result<Arc<dyn VirtaxBackend>, PgvxError> {
    if use_mock {
        Ok(Arc::new(MockVirtaxBackend::new()))
    } else {
        Err(PgvxError::Backend(
            "live Virtax backend is not wired yet (added in Task 8); pass --mock or set PGVX_MOCK=1"
                .to_string(),
        ))
    }
}

async fn run_daemon(config: PgvxConfig, backend: Arc<dyn VirtaxBackend>) -> Result<(), PgvxError> {
    let store = Store::open(&config.db_path)?;
    let report = store.reconcile_with_backend(backend.as_ref()).await?;
    tracing::info!(
        updated_ips = report.updated_ips,
        updated_states = report.updated_states,
        pruned_branches = report.pruned_branches,
        "reconciled metadata store with Virtax backend"
    );

    let network_id = backend.ensure_network(&config.network_name).await?;
    let controller = ClusterController::new(config.clone(), backend.clone(), store.clone());
    let lab = MigrationLab::new(controller.clone(), backend, store.clone(), network_id);
    let proxy_stats = Arc::new(ProxyStats::default());
    let metrics = MetricsRegistry::new(proxy_stats.clone());
    let router = build_router(AppState {
        controller: controller.clone(),
        store,
        lab,
        metrics,
    });

    let api_listener = TcpListener::bind(config.api_addr).await?;
    let pg_listener = TcpListener::bind(config.listen_addr).await?;
    tracing::info!(
        api_addr = %config.api_addr,
        listen_addr = %config.listen_addr,
        "pgvx daemon listening"
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let reaper_controller = controller.clone();
    let mut reaper_shutdown = shutdown_rx.clone();
    let reaper_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(IDLE_REAPER_INTERVAL);
        ticker.tick().await;
        loop {
            tokio::select! {
                changed = reaper_shutdown.changed() => {
                    if changed.is_err() || *reaper_shutdown.borrow() {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    match reaper_controller.run_idle_reaper_tick(Utc::now()).await {
                        Ok(hibernated) if !hibernated.is_empty() => {
                            tracing::info!(branches = ?hibernated, "hibernated idle branches");
                        }
                        Ok(_) => {}
                        Err(err) => {
                            tracing::warn!(error = %err, "idle reaper tick failed");
                        }
                    }
                }
            }
        }
    });

    let mut api_shutdown = shutdown_rx.clone();
    let mut api_task = tokio::spawn(async move {
        axum::serve(api_listener, router)
            .with_graceful_shutdown(async move {
                while !*api_shutdown.borrow() {
                    if api_shutdown.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await
            .map_err(PgvxError::from)
    });

    let proxy = PgProxy::new(
        config.listen_addr,
        Arc::new(controller),
        Duration::from_millis(config.startup_timeout_ms),
        proxy_stats,
    );
    let mut proxy_task = tokio::spawn(async move {
        proxy.serve_with_listener(pg_listener, shutdown_rx).await
    });

    let mut fatal_err = None;
    let mut api_done = false;
    let mut proxy_done = false;

    tokio::select! {
        ctrl = tokio::signal::ctrl_c() => {
            if let Err(err) = ctrl {
                fatal_err = Some(PgvxError::Io(err));
            } else {
                tracing::info!("received Ctrl-C; shutting down pgvx daemon");
            }
        }
        res = &mut api_task => {
            api_done = true;
            if let Ok(Err(err)) = res {
                fatal_err = Some(err);
            } else if let Err(err) = res {
                fatal_err = Some(PgvxError::Backend(format!("api server task failed: {err}")));
            }
        }
        res = &mut proxy_task => {
            proxy_done = true;
            if let Ok(Err(err)) = res {
                fatal_err = Some(err);
            } else if let Err(err) = res {
                fatal_err = Some(PgvxError::Backend(format!("proxy task failed: {err}")));
            }
        }
    }

    let _ = shutdown_tx.send(true);
    let _ = reaper_task.await;
    if !api_done {
        let _ = api_task.await;
    }
    if !proxy_done {
        let _ = proxy_task.await;
    }

    if let Some(err) = fatal_err {
        Err(err)
    } else {
        Ok(())
    }
}

async fn run_bench(
    config: PgvxConfig,
    backend: Arc<dyn VirtaxBackend>,
    cmd: BenchCmd,
) -> Result<(), PgvxError> {
    let store = Store::open(&config.db_path)?;
    let controller = ClusterController::new(config.clone(), backend.clone(), store.clone());
    let suite = BenchSuite::new(config, controller, backend, store);
    let report = suite
        .run_all(&cmd.source, cmd.fanout, &cmd.workload)
        .await?;
    if cmd.json {
        print_json(&report)?;
    } else {
        println!("{}", format_bench_markdown(&report));
    }
    Ok(())
}

async fn run_branch_local(
    controller: ClusterController,
    store: Store,
    action: BranchAction,
) -> Result<(), PgvxError> {
    match action {
        BranchAction::List => print_json(&store.list_branches()?)?,
        BranchAction::Fork {
            name,
            from,
            idle_timeout_secs,
        } => {
            let record = controller
                .create_branch(&name, &from, idle_timeout_secs)
                .await?;
            print_json(&record)?;
        }
        BranchAction::Delete { name } => {
            controller.delete_branch(&name).await?;
            print_json(&json!({ "status": "deleted", "name": name }))?;
        }
        BranchAction::Hibernate { name } => {
            controller.hibernate_branch(&name).await?;
            print_json(&json!({ "status": "hibernated", "name": name }))?;
        }
        BranchAction::Wake { name } => {
            let record = controller.wake_branch(&name).await?;
            print_json(&record)?;
        }
        BranchAction::Resize {
            name,
            vcpus,
            memory_mib,
        } => {
            let record = controller.resize_branch(&name, vcpus, memory_mib).await?;
            print_json(&record)?;
        }
        BranchAction::Rollback { name, point } => {
            let record = controller.rollback_branch(&name, &point).await?;
            print_json(&record)?;
        }
    }
    Ok(())
}

async fn run_point_local(
    controller: ClusterController,
    store: Store,
    action: PointAction,
) -> Result<(), PgvxError> {
    match action {
        PointAction::List => print_json(&store.list_points()?)?,
        PointAction::Capture { branch, name } => {
            let point = controller.capture_point(&branch, &name).await?;
            print_json(&point)?;
        }
    }
    Ok(())
}

async fn run_branch_via_api(base_url: &str, action: BranchAction) -> Result<(), PgvxError> {
    let resp = match action {
        BranchAction::List => http_request(base_url, "GET", "/v1/branches", None).await?,
        BranchAction::Fork {
            name,
            from,
            idle_timeout_secs,
        } => {
            let body = json!({
                "name": name,
                "from": from,
                "idle_timeout_secs": idle_timeout_secs,
            })
            .to_string();
            http_request(base_url, "POST", "/v1/branches", Some(&body)).await?
        }
        BranchAction::Delete { name } => {
            let path = format!("/v1/branches/{}", encode_path_segment(&name));
            http_request(base_url, "DELETE", &path, None).await?
        }
        BranchAction::Hibernate { name } => {
            let path = format!("/v1/branches/{}/hibernate", encode_path_segment(&name));
            http_request(base_url, "POST", &path, None).await?
        }
        BranchAction::Wake { name } => {
            let path = format!("/v1/branches/{}/wake", encode_path_segment(&name));
            http_request(base_url, "POST", &path, None).await?
        }
        BranchAction::Resize {
            name,
            vcpus,
            memory_mib,
        } => {
            let path = format!("/v1/branches/{}/resize", encode_path_segment(&name));
            let body = json!({ "vcpus": vcpus, "memory_mib": memory_mib }).to_string();
            http_request(base_url, "POST", &path, Some(&body)).await?
        }
        BranchAction::Rollback { name, point } => {
            let path = format!("/v1/branches/{}/rollback", encode_path_segment(&name));
            let body = json!({ "point_id": point }).to_string();
            http_request(base_url, "POST", &path, Some(&body)).await?
        }
    };
    if !resp.is_empty() {
        println!("{resp}");
    }
    Ok(())
}

async fn run_point_via_api(base_url: &str, action: PointAction) -> Result<(), PgvxError> {
    let resp = match action {
        PointAction::List => http_request(base_url, "GET", "/v1/points", None).await?,
        PointAction::Capture { branch, name } => {
            let body = json!({ "branch": branch, "name": name }).to_string();
            http_request(base_url, "POST", "/v1/points", Some(&body)).await?
        }
    };
    if !resp.is_empty() {
        println!("{resp}");
    }
    Ok(())
}

async fn http_request(
    base_url: &str,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> Result<String, PgvxError> {
    let host_port = base_url
        .trim_end_matches('/')
        .strip_prefix("http://")
        .ok_or_else(|| {
            PgvxError::Config(format!(
                "unsupported --api URL '{base_url}': expected http://host:port"
            ))
        })?;
    let (authority, prefix) = match host_port.split_once('/') {
        Some((auth, rest)) => (auth, format!("/{}", rest.trim_end_matches('/'))),
        None => (host_port, String::new()),
    };
    let full_path = format!("{prefix}{path}");

    let mut stream = TcpStream::connect(authority).await.map_err(|err| {
        PgvxError::Backend(format!("failed to connect to pgvx API {authority}: {err}"))
    })?;
    let req = if let Some(payload) = body {
        format!(
            "{method} {full_path} HTTP/1.1\r\nHost: {authority}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
            payload.len()
        )
    } else {
        format!(
            "{method} {full_path} HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n"
        )
    };
    stream.write_all(req.as_bytes()).await?;
    stream.flush().await?;

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await?;
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| PgvxError::Backend("malformed HTTP response from pgvx API".to_string()))?;
    let head = std::str::from_utf8(&raw[..split])
        .map_err(|err| PgvxError::Backend(format!("invalid UTF-8 HTTP headers: {err}")))?;
    let body_bytes = &raw[split + 4..];
    let status: u16 = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| PgvxError::Backend(format!("malformed HTTP status line: {head}")))?;
    let is_chunked = head.lines().any(|line| {
        let lower = line.to_ascii_lowercase();
        lower.starts_with("transfer-encoding:") && lower.contains("chunked")
    });
    let decoded_bytes = if is_chunked {
        decode_chunked(body_bytes)?
    } else {
        body_bytes.to_vec()
    };
    let decoded_body = String::from_utf8(decoded_bytes)
        .map_err(|err| PgvxError::Backend(format!("invalid UTF-8 API response: {err}")))?;

    if status >= 400 {
        return Err(PgvxError::Backend(format!(
            "API {method} {full_path} returned HTTP {status}: {}",
            decoded_body.trim()
        )));
    }
    Ok(decoded_body)
}

fn encode_path_segment(segment: &str) -> String {
    use std::fmt::Write as _;

    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

fn decode_chunked(mut rest: &[u8]) -> Result<Vec<u8>, PgvxError> {
    let mut out = Vec::new();
    loop {
        let line_end = rest
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| PgvxError::Backend("malformed chunked HTTP response".to_string()))?;
        let size_line = std::str::from_utf8(&rest[..line_end])
            .map_err(|_| PgvxError::Backend("invalid UTF-8 chunk size".to_string()))?;
        let size_hex = size_line.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(size_hex, 16)
            .map_err(|_| PgvxError::Backend(format!("invalid chunk size '{size_hex}'")))?;
        let after_size = &rest[line_end + 2..];
        if size == 0 {
            break;
        }
        let end = size
            .checked_add(2)
            .ok_or_else(|| PgvxError::Backend("truncated chunked HTTP body".to_string()))?;
        if after_size.len() < end || &after_size[size..end] != b"\r\n" {
            return Err(PgvxError::Backend("truncated chunked HTTP body".to_string()));
        }
        out.extend_from_slice(&after_size[..size]);
        rest = &after_size[end..];
    }
    Ok(out)
}

fn print_json<T: Serialize>(value: &T) -> Result<(), PgvxError> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{decode_chunked, encode_path_segment};

    #[test]
    fn test_encode_path_segment_rfc3986() {
        assert_eq!(
            encode_path_segment("AZaz09-._~"),
            "AZaz09-._~"
        );
        assert_eq!(
            encode_path_segment("feat/a b?x=1#y%20"),
            "feat%2Fa%20b%3Fx%3D1%23y%2520"
        );
        assert_eq!(encode_path_segment("é"), "%C3%A9");
    }

    #[test]
    fn test_decode_chunked_valid_and_split_utf8() {
        let raw = b"1\r\n\xC3\r\n1\r\n\xA9\r\n0\r\n\r\n";
        let decoded = decode_chunked(raw).expect("decode split utf8 chunks");
        assert_eq!(String::from_utf8(decoded).expect("utf8"), "é");
    }

    #[test]
    fn test_decode_chunked_rejects_huge_and_malformed_sizes() {
        let overflow_hex = format!("{:x}\r\nab\r\n0\r\n\r\n", usize::MAX);
        assert!(decode_chunked(overflow_hex.as_bytes()).is_err());

        let almost_max_hex = format!("{:x}\r\nab\r\n0\r\n\r\n", usize::MAX - 1);
        assert!(decode_chunked(almost_max_hex.as_bytes()).is_err());

        assert!(decode_chunked(b"4\r\nab\r\n0\r\n\r\n").is_err());
        assert!(decode_chunked(b"2\r\nabXX0\r\n\r\n").is_err());
        assert!(decode_chunked(b"zz\r\n\r\n").is_err());
    }
}
