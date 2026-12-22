use std::sync::Arc;

use clap::Parser;
use pgvx::api::{AppState, MetricsRegistry, build_router};
use pgvx::backend::mock::MockVirtaxBackend;
use pgvx::backend::{ExecResult, VirtaxBackend};
use pgvx::bench::{BenchSuite, format_bench_markdown};
use pgvx::cli::{BranchAction, Cli, Command, LabAction};
use pgvx::cluster::ClusterController;
use pgvx::config::PgvxConfig;
use pgvx::lab::MigrationLab;
use pgvx::pgwire::proxy::ProxyStats;
use pgvx::store::Store;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const SAMPLE_EXPLAIN_JSON: &str = r#"[
  {
    "Plan": {
      "Node Type": "Seq Scan",
      "Shared Hit Blocks": 950,
      "Shared Read Blocks": 50
    },
    "Planning Time": 0.3,
    "Execution Time": 2.5
  }
]"#;

async fn setup_app() -> (
    axum::Router,
    ClusterController,
    Arc<MockVirtaxBackend>,
    Store,
    Arc<ProxyStats>,
) {
    let config = PgvxConfig::default();
    let mock = Arc::new(MockVirtaxBackend::new());
    let store = Store::open_in_memory().expect("open in-memory store");
    let controller = ClusterController::new(config.clone(), mock.clone(), store.clone());
    controller.init_cluster().await.expect("init main branch");
    let network_id = mock
        .ensure_network(&config.network_name)
        .await
        .expect("ensure network");
    let lab = MigrationLab::new(controller.clone(), mock.clone(), store.clone(), network_id);
    let stats = Arc::new(ProxyStats::default());
    let metrics = MetricsRegistry::new(stats.clone());
    let state = AppState {
        controller: controller.clone(),
        store: store.clone(),
        lab,
        metrics,
    };
    (build_router(state), controller, mock, store, stats)
}

async fn send_http(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> (u16, String, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect to test api");
    let payload = body.unwrap_or("");
    let request = if body.is_some() {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
            payload.len()
        )
    } else {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        )
    };
    stream.write_all(request.as_bytes()).await.expect("write request");
    stream.flush().await.expect("flush request");

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.expect("read response");
    let text = String::from_utf8(raw).expect("utf8 http response");
    let (head, resp_body) = text.split_once("\r\n\r\n").expect("split http head/body");
    let status_line = head.lines().next().expect("status line");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .expect("status code")
        .parse()
        .expect("numeric status code");
    (status, head.to_string(), resp_body.to_string())
}

#[tokio::test]
async fn test_api_health_metrics_and_branch_routes() {
    let (router, _controller, mock, _store, stats) = setup_app().await;
    mock.set_exec_handler(|_vm_id, cmd| {
        if cmd
            .iter()
            .any(|arg| arg.contains("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)"))
        {
            ExecResult {
                exit_code: 0,
                stdout: SAMPLE_EXPLAIN_JSON.to_string(),
                stderr: String::new(),
            }
        } else {
            ExecResult {
                exit_code: 0,
                stdout: String::new(),
                stderr: String::new(),
            }
        }
    });
    stats
        .wake_events
        .fetch_add(3, std::sync::atomic::Ordering::Relaxed);
    stats
        .total_connections
        .fetch_add(7, std::sync::atomic::Ordering::Relaxed);
    stats
        .rejected_packets
        .fetch_add(2, std::sync::atomic::Ordering::Relaxed);

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.expect("serve api");
    });

    // GET /health -> 200 {"status":"ok"}
    let (status, _head, body) = send_http(addr, "GET", "/health", None).await;
    assert_eq!(status, 200, "health body: {body}");
    let health_json: Value = serde_json::from_str(&body).expect("parse health json");
    assert_eq!(health_json["status"], "ok");

    // POST /v1/branches -> creates feat branch
    let create_req = json!({ "name": "feat", "from": "main" }).to_string();
    let (status, _head, body) = send_http(addr, "POST", "/v1/branches", Some(&create_req)).await;
    assert_eq!(status, 201, "create branch body: {body}");
    let created: Value = serde_json::from_str(&body).expect("parse created branch");
    assert_eq!(created["name"], "feat");
    assert_eq!(created["parent_branch"], "main");

    // Duplicate branch -> 409 Conflict
    let (status, _head, _body) = send_http(addr, "POST", "/v1/branches", Some(&create_req)).await;
    assert_eq!(status, 409);

    // Invalid branch name -> 400 Bad Request
    let bad_req = json!({ "name": "bad branch!", "from": "main" }).to_string();
    let (status, _head, _body) = send_http(addr, "POST", "/v1/branches", Some(&bad_req)).await;
    assert_eq!(status, 400);

    // GET /v1/branches -> lists main and feat
    let (status, _head, body) = send_http(addr, "GET", "/v1/branches", None).await;
    assert_eq!(status, 200);
    let branches: Vec<Value> = serde_json::from_str(&body).expect("parse branches");
    let names: Vec<&str> = branches
        .iter()
        .filter_map(|b| b["name"].as_str())
        .collect();
    assert!(names.contains(&"main"), "missing main in {names:?}");
    assert!(names.contains(&"feat"), "missing feat in {names:?}");

    // POST /v1/branches/feat/hibernate & /wake
    let (status, _head, body) =
        send_http(addr, "POST", "/v1/branches/feat/hibernate", None).await;
    assert_eq!(status, 200, "hibernate body: {body}");
    let (status, _head, body) = send_http(addr, "POST", "/v1/branches/feat/wake", None).await;
    assert_eq!(status, 200, "wake body: {body}");
    let woke: Value = serde_json::from_str(&body).expect("parse woke branch");
    assert_eq!(woke["state"], "running");

    // GET /metrics -> Prometheus exposition with required counters/gauges
    let (status, head, metrics_body) = send_http(addr, "GET", "/metrics", None).await;
    assert_eq!(status, 200);
    assert!(
        head.to_ascii_lowercase().contains("text/plain"),
        "expected text/plain content-type, got headers:\n{head}"
    );
    assert!(
        metrics_body.contains("pgvx_active_connections"),
        "metrics:\n{metrics_body}"
    );
    assert!(
        metrics_body.contains("pgvx_total_connections 7"),
        "metrics:\n{metrics_body}"
    );
    assert!(
        metrics_body.contains("pgvx_wake_events_total 3"),
        "metrics:\n{metrics_body}"
    );
    assert!(
        metrics_body.contains("pgvx_rejected_packets_total 2"),
        "metrics:\n{metrics_body}"
    );
    assert!(
        metrics_body.contains("pgvx_branches_total{state=\"running\"} 2"),
        "metrics:\n{metrics_body}"
    );

    // POST /v1/branches/main/resize over max -> 400 Bad Request
    let resize_over = json!({ "vcpus": 64, "memory_mib": 131072 }).to_string();
    let (status, _head, body) =
        send_http(addr, "POST", "/v1/branches/main/resize", Some(&resize_over)).await;
    assert_eq!(status, 400, "expected 400 on resize over max, got body: {body}");

    // POST /v1/branches/main/resize within max -> 200 OK
    let resize_ok = json!({ "vcpus": 4, "memory_mib": 4096 }).to_string();
    let (status, _head, body) =
        send_http(addr, "POST", "/v1/branches/main/resize", Some(&resize_ok)).await;
    assert_eq!(status, 200, "resize ok body: {body}");
    let resized: Value = serde_json::from_str(&body).expect("parse resized branch");
    assert_eq!(resized["size"]["vcpus"], 4);
    assert_eq!(resized["size"]["memory_mib"], 4096);

    // POST /v1/points, GET /v1/points, POST /v1/branches/feat/rollback
    let pt_req = json!({ "branch": "feat", "name": "before-mig" }).to_string();
    let (status, _head, body) = send_http(addr, "POST", "/v1/points", Some(&pt_req)).await;
    assert_eq!(status, 201, "create point body: {body}");
    let pt: Value = serde_json::from_str(&body).expect("parse point");
    let pt_id = pt["id"].as_str().expect("point id").to_string();

    let (status, _head, body) = send_http(addr, "GET", "/v1/points", None).await;
    assert_eq!(status, 200);
    let points: Vec<Value> = serde_json::from_str(&body).expect("parse points");
    assert!(points.iter().any(|p| p["id"] == pt_id));

    let rb_req = json!({ "point_id": pt_id }).to_string();
    let (status, _head, body) =
        send_http(addr, "POST", "/v1/branches/feat/rollback", Some(&rb_req)).await;
    assert_eq!(status, 200, "rollback body: {body}");

    // POST /v1/lab/run
    let lab_req = json!({
        "source_branch": "main",
        "point_id": null,
        "variants": [
            { "name": "base", "migration_sql": "" },
            { "name": "idx", "migration_sql": "CREATE INDEX idx_a ON t (a);" }
        ],
        "workload_sql": "SELECT 1",
        "keep_vms": false
    })
    .to_string();
    let (status, _head, body) = send_http(addr, "POST", "/v1/lab/run", Some(&lab_req)).await;
    assert_eq!(status, 200, "lab run body: {body}");
    let lab_report: Value = serde_json::from_str(&body).expect("parse lab report");
    assert_eq!(lab_report["variants"].as_array().unwrap().len(), 2);

    // DELETE /v1/branches/feat -> 204, unknown -> 404
    let (status, _head, _body) = send_http(addr, "DELETE", "/v1/branches/feat", None).await;
    assert_eq!(status, 204);
    let (status, _head, _body) = send_http(addr, "DELETE", "/v1/branches/missing", None).await;
    assert_eq!(status, 404);

    server.abort();
}

#[test]
fn test_cli_parses_lab_and_bench_subcommands() {
    let cli = Cli::try_parse_from(["pgvx", "init"]).expect("parse init");
    assert!(matches!(cli.command, Command::Init));

    let cli = Cli::try_parse_from(["pgvx", "daemon"]).expect("parse daemon");
    assert!(matches!(cli.command, Command::Daemon));

    let cli =
        Cli::try_parse_from(["pgvx", "branch", "fork", "feat", "--from", "main"]).expect("fork");
    match cli.command {
        Command::Branch(cmd) => match cmd.action {
            BranchAction::Fork { name, from, .. } => {
                assert_eq!(name, "feat");
                assert_eq!(from, "main");
            }
            other => panic!("expected Fork, got {other:?}"),
        },
        other => panic!("expected Branch, got {other:?}"),
    }

    let cli = Cli::try_parse_from([
        "pgvx",
        "branch",
        "resize",
        "main",
        "--vcpus",
        "4",
        "--memory-mib",
        "4096",
    ])
    .expect("resize");
    match cli.command {
        Command::Branch(cmd) => match cmd.action {
            BranchAction::Resize {
                name,
                vcpus,
                memory_mib,
            } => {
                assert_eq!(name, "main");
                assert_eq!(vcpus, 4);
                assert_eq!(memory_mib, 4096);
            }
            other => panic!("expected Resize, got {other:?}"),
        },
        other => panic!("expected Branch, got {other:?}"),
    }

    let cli = Cli::try_parse_from([
        "pgvx",
        "lab",
        "run",
        "--source",
        "main",
        "--variant",
        "idx1=CREATE INDEX ...",
        "--workload",
        "SELECT 1",
    ])
    .expect("lab run");
    match cli.command {
        Command::Lab(cmd) => match cmd.action {
            LabAction::Run {
                source,
                variants,
                workload,
                ..
            } => {
                assert_eq!(source, "main");
                assert_eq!(workload, "SELECT 1");
                assert_eq!(variants.len(), 1);
                assert_eq!(variants[0].name, "idx1");
                assert_eq!(variants[0].migration_sql, "CREATE INDEX ...");
            }
        },
        other => panic!("expected Lab, got {other:?}"),
    }

    let cli = Cli::try_parse_from(["pgvx", "bench", "--fanout", "10"]).expect("bench");
    match cli.command {
        Command::Bench(cmd) => {
            assert_eq!(cmd.fanout, 10);
            assert_eq!(cmd.source, "main");
        }
        other => panic!("expected Bench, got {other:?}"),
    }
}

#[tokio::test]
async fn test_bench_suite_produces_markdown_report_on_mock() {
    let config = PgvxConfig::default();
    let mock = Arc::new(MockVirtaxBackend::new());
    let store = Store::open_in_memory().expect("open in-memory store");
    let controller = ClusterController::new(config.clone(), mock.clone(), store.clone());
    let main = controller.init_cluster().await.expect("init main branch");

    mock.set_exec_handler(|_vm_id, cmd| {
        if cmd
            .iter()
            .any(|arg| arg.contains("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)"))
        {
            ExecResult {
                exit_code: 0,
                stdout: SAMPLE_EXPLAIN_JSON.to_string(),
                stderr: String::new(),
            }
        } else {
            ExecResult {
                exit_code: 0,
                stdout: String::new(),
                stderr: String::new(),
            }
        }
    });

    let suite = BenchSuite::new(config, controller, mock.clone(), store.clone());
    let report = suite
        .run_all("main", 4, "SELECT 1")
        .await
        .expect("run bench suite");

    assert_eq!(report.fanout.requested, 4);
    assert_eq!(report.fanout.succeeded, 4);
    assert_eq!(report.fanout.failed, 0);
    assert!(report.warm_vs_cold.warm_explain.is_some());
    assert!(report.warm_vs_cold.cold_explain.is_some());
    assert!(report.wake.wake_ms >= 0.0);
    assert!(report.resize.to_vcpus >= report.resize.from_vcpus);
    assert!(report.resize.to_memory_mib >= report.resize.from_memory_mib);

    // Every temporary benchmark VM must be deleted and main preserved.
    assert!(mock.get_vm(&main.vm_id).await.unwrap().is_some());
    assert_eq!(mock.list_vms().await.unwrap().len(), 1);
    assert!(store.list_points().unwrap().is_empty());

    let md = format_bench_markdown(&report);
    assert!(md.contains("Warm Fork vs Cold Start"), "md:\n{md}");
    assert!(md.contains("Concurrent Fan-out"), "md:\n{md}");
    assert!(md.contains("Hibernate / Wake"), "md:\n{md}");
    assert!(md.contains("Live Resize"), "md:\n{md}");
    assert!(md.contains("95.0%"), "md:\n{md}");
}

#[test]
fn test_format_bench_markdown_sanitizes_multiline_and_pipe_cold_error() {
    use pgvx::bench::{BenchReport, FanoutResult, ResizeResult, WakeResult, WarmVsColdResult};

    let report = BenchReport {
        warm_vs_cold: WarmVsColdResult {
            warm_fork_ms: 10.0,
            warm_latency_ms: 2.0,
            warm_explain: None,
            cold_boot_ms: 100.0,
            cold_latency_ms: 0.0,
            cold_explain: None,
            cold_error: Some("ERROR: bad | token\nLINE 1: SELECT 1\t| fail".to_string()),
        },
        fanout: FanoutResult {
            requested: 0,
            succeeded: 0,
            failed: 0,
            total_wall_ms: 0.0,
            per_vm_ms: vec![],
            p50_ms: 0.0,
            p95_ms: 0.0,
            total_rss_mib: 0,
            avg_rss_mib: 0.0,
            errors: vec![],
        },
        wake: WakeResult {
            vm_id: "vm-1".to_string(),
            hibernate_ms: 5.0,
            wake_ms: 8.0,
            query_ms: 1.0,
            first_query_explain: None,
        },
        resize: ResizeResult {
            vm_id: "vm-1".to_string(),
            from_vcpus: 2,
            from_memory_mib: 2048,
            to_vcpus: 4,
            to_memory_mib: 4096,
            resize_ms: 3.0,
            reload_ms: 1.0,
            post_resize_query_ms: 1.0,
            post_resize_explain: None,
        },
    };

    let md = format_bench_markdown(&report);
    let cold_line = md
        .lines()
        .find(|line| line.starts_with("| Cold start |"))
        .expect("cold start row present");
    assert!(
        cold_line.contains("ERROR: bad \\| token LINE 1: SELECT 1 \\| fail"),
        "expected sanitized cold_status in row, got: {cold_line}"
    );
    assert!(
        !cold_line.contains("bad | token"),
        "raw pipe must be escaped, got: {cold_line}"
    );
}
