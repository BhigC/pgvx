use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use pgvx::backend::live::LiveVirtaxBackend;
use pgvx::backend::{VirtaxBackend, VmState};
use pgvx::cluster::ClusterController;
use pgvx::config::PgvxConfig;
use pgvx::lab::{LabSpec, MigrationLab, VariantSpec};
use pgvx::pgwire::proxy::{PgProxy, ProxyStats};
use pgvx::store::Store;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_postgres::NoTls;
use uuid::Uuid;

fn require_live_test_flag() {
    assert_eq!(
        std::env::var("VIRTAX_LIVE_TEST").as_deref(),
        Ok("1"),
        "set VIRTAX_LIVE_TEST=1 along with VIRTAX_API and VIRTAX_API_KEY to run live Virtax tests"
    );
}

fn pg_password() -> String {
    std::env::var("PGVX_POSTGRES_PASSWORD")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "postgres".to_string())
}

fn test_config() -> (PgvxConfig, String) {
    let suffix = &Uuid::new_v4().simple().to_string()[..8];
    let network_name = format!("pgvx-live-{suffix}");
    let config = PgvxConfig {
        network_name: network_name.clone(),
        startup_timeout_ms: 30_000,
        ..PgvxConfig::default()
    };
    (config, network_name)
}

async fn connect_pg(
    host: &str,
    port: u16,
    options: Option<&str>,
) -> Result<(tokio_postgres::Client, JoinHandle<()>), tokio_postgres::Error> {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(host)
        .port(port)
        .user("postgres")
        .password(pg_password())
        .dbname("postgres");
    if let Some(opts) = options {
        cfg.options(opts);
    }
    let (client, connection) = cfg.connect(NoTls).await?;
    let task = tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok((client, task))
}

async fn cleanup_branch_best_effort(controller: &ClusterController, branch: &str) {
    if let Err(err) = controller.delete_branch(branch).await {
        eprintln!("cleanup warning: delete_branch({branch}) failed: {err}");
    }
}

async fn cleanup_point_best_effort(backend: &LiveVirtaxBackend, store: &Store, point_id: &str) {
    if let Err(err) = backend.delete_point(point_id).await {
        eprintln!("cleanup warning: delete_point({point_id}) failed: {err}");
    }
    let _ = store.delete_point(point_id);
}

#[tokio::test]
#[ignore = "requires live Virtax Linux KVM kernel 6.17+ server; run with VIRTAX_LIVE_TEST=1"]
async fn test_live_init_cluster() {
    require_live_test_flag();
    let backend = Arc::new(LiveVirtaxBackend::from_env().await.expect("connect virtax"));
    let (config, _net) = test_config();
    let store = Store::open_in_memory().expect("open store");
    let controller = ClusterController::new(config, backend.clone(), store);

    let main = controller.init_cluster().await.expect("init main branch");
    let res: Result<(), String> = async {
        let (pg, conn_task) = connect_pg(&main.private_ip, 5432, None)
            .await
            .map_err(|e| format!("connect postgres: {e}"))?;
        let check = async {
            let row = pg
                .query_one("SELECT 1::int4", &[])
                .await
                .map_err(|e| format!("select 1: {e}"))?;
            let val: i32 = row.get(0);
            if val != 1 {
                return Err(format!("expected SELECT 1 = 1, got {val}"));
            }

            let preload_row = pg
                .query_one("SHOW shared_preload_libraries", &[])
                .await
                .map_err(|e| format!("show shared_preload_libraries: {e}"))?;
            let preload: String = preload_row.get(0);
            if !preload.contains("pg_stat_statements") {
                return Err(format!("expected pg_stat_statements in '{preload}'"));
            }
            Ok(())
        }
        .await;
        conn_task.abort();
        check
    }
    .await;

    cleanup_branch_best_effort(&controller, "main").await;
    if let Err(err) = res {
        panic!("{err}");
    }
}

#[tokio::test]
#[ignore = "requires live Virtax Linux KVM kernel 6.17+ server; run with VIRTAX_LIVE_TEST=1"]
async fn test_live_warm_point_fork_and_orphan_cleanup() {
    require_live_test_flag();
    let backend = Arc::new(LiveVirtaxBackend::from_env().await.expect("connect virtax"));
    let (config, _net) = test_config();
    let store = Store::open_in_memory().expect("open store");
    let controller = ClusterController::new(config, backend.clone(), store.clone());

    let main = controller.init_cluster().await.expect("init main branch");
    let mut forked_point_id: Option<String> = None;

    let res: Result<(), String> = async {
        let (main_pg, main_conn) = connect_pg(&main.private_ip, 5432, None)
            .await
            .map_err(|e| format!("connect main: {e}"))?;
        let check = async {
            main_pg
                .batch_execute(
                    "CREATE TABLE t (id int primary key); INSERT INTO t VALUES (1), (2);",
                )
                .await
                .map_err(|e| format!("seed main: {e}"))?;

            let feat = controller
                .create_branch("feat", "main", None)
                .await
                .map_err(|e| format!("fork feat from main: {e}"))?;
            forked_point_id = feat.parent_point_id.clone();

            let (feat_pg, feat_conn) = connect_pg(&feat.private_ip, 5432, None)
                .await
                .map_err(|e| format!("connect feat: {e}"))?;
            let feat_check = async {
                let count_row = feat_pg
                    .query_one("SELECT count(*)::int8 FROM t", &[])
                    .await
                    .map_err(|e| format!("query feat: {e}"))?;
                let feat_count: i64 = count_row.get(0);
                if feat_count != 2 {
                    return Err(format!("expected 2 rows on feat, got {feat_count}"));
                }

                let orphan_row = feat_pg
                    .query_one(
                        "SELECT count(*)::int8 FROM pg_stat_activity \
                         WHERE backend_type = 'client backend' \
                           AND pid <> pg_backend_pid() \
                           AND client_addr IS NOT NULL",
                        &[],
                    )
                    .await
                    .map_err(|e| format!("check orphaned backends: {e}"))?;
                let orphans: i64 = orphan_row.get(0);
                if orphans != 0 {
                    return Err(format!(
                        "expected zero orphaned TCP client backends after fork, got {orphans}"
                    ));
                }

                // Parent connection must remain alive and functional after fork cleanup ran on feat.
                let main_check = main_pg
                    .query_one("SELECT count(*)::int8 FROM t", &[])
                    .await
                    .map_err(|e| format!("query main after fork: {e}"))?;
                let main_count: i64 = main_check.get(0);
                if main_count != 2 {
                    return Err(format!("expected 2 rows on main, got {main_count}"));
                }
                Ok(())
            }
            .await;
            feat_conn.abort();
            feat_check
        }
        .await;
        main_conn.abort();
        check
    }
    .await;

    cleanup_branch_best_effort(&controller, "feat").await;
    if let Some(pt_id) = forked_point_id {
        cleanup_point_best_effort(backend.as_ref(), &store, &pt_id).await;
    }
    cleanup_branch_best_effort(&controller, "main").await;
    if let Err(err) = res {
        panic!("{err}");
    }
}

#[tokio::test]
#[ignore = "requires live Virtax Linux KVM kernel 6.17+ server; run with VIRTAX_LIVE_TEST=1"]
async fn test_live_hibernate_wake_through_proxy() {
    require_live_test_flag();
    let backend = Arc::new(LiveVirtaxBackend::from_env().await.expect("connect virtax"));
    let (config, _net) = test_config();
    let store = Store::open_in_memory().expect("open store");
    let controller = Arc::new(ClusterController::new(config, backend.clone(), store.clone()));

    controller.init_cluster().await.expect("init main branch");
    let hib_res = controller.hibernate_branch("main").await;
    if let Err(err) = hib_res {
        cleanup_branch_best_effort(controller.as_ref(), "main").await;
        panic!("hibernate main: {err}");
    }
    assert_eq!(
        store.get_branch("main").unwrap().unwrap().state,
        VmState::Hibernated
    );

    let listener = TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
        .await
        .expect("bind proxy listener");
    let proxy_addr = listener.local_addr().expect("proxy local addr");
    let stats = Arc::new(ProxyStats::default());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let proxy = PgProxy::new(
        proxy_addr,
        controller.clone(),
        Duration::from_secs(30),
        stats.clone(),
    );
    let proxy_task =
        tokio::spawn(async move { proxy.serve_with_listener(listener, shutdown_rx).await });

    let res: Result<(), String> = async {
        let (pg, conn_task) = connect_pg("127.0.0.1", proxy_addr.port(), Some("-c branch=main"))
            .await
            .map_err(|e| format!("connect through proxy and wake main: {e}"))?;
        let check = async {
            let row = pg
                .query_one("SELECT 42::int4", &[])
                .await
                .map_err(|e| format!("select 42: {e}"))?;
            let val: i32 = row.get(0);
            if val != 42 {
                return Err(format!("expected 42, got {val}"));
            }
            if stats.wake_events.load(Ordering::Relaxed) < 1 {
                return Err("expected at least one proxy wake event".to_string());
            }
            let state = store
                .get_branch("main")
                .map_err(|e| format!("get_branch: {e}"))?
                .ok_or_else(|| "main missing from store".to_string())?
                .state;
            if state != VmState::Running {
                return Err(format!("expected main to be Running, got {state:?}"));
            }
            Ok(())
        }
        .await;
        conn_task.abort();
        check
    }
    .await;

    let _ = shutdown_tx.send(true);
    let _ = proxy_task.await;
    cleanup_branch_best_effort(controller.as_ref(), "main").await;
    if let Err(err) = res {
        panic!("{err}");
    }
}

#[tokio::test]
#[ignore = "requires live Virtax Linux KVM kernel 6.17+ server; run with VIRTAX_LIVE_TEST=1"]
async fn test_live_resize_and_pg_reload() {
    require_live_test_flag();
    let backend = Arc::new(LiveVirtaxBackend::from_env().await.expect("connect virtax"));
    let (config, _net) = test_config();
    let store = Store::open_in_memory().expect("open store");
    let controller = ClusterController::new(config, backend.clone(), store);

    controller.init_cluster().await.expect("init main branch");
    let res: Result<(), String> = async {
        let resized = controller
            .resize_branch("main", 4, 4096)
            .await
            .map_err(|e| format!("resize main to 4 vCPU / 4096 MiB: {e}"))?;
        if resized.size.vcpus != 4 || resized.size.memory_mib != 4096 {
            return Err(format!("unexpected resized shape: {:?}", resized.size));
        }

        let (pg, conn_task) = connect_pg(&resized.private_ip, 5432, None)
            .await
            .map_err(|e| format!("connect resized main: {e}"))?;
        let check = async {
            let eff: String = pg
                .query_one("SHOW effective_cache_size", &[])
                .await
                .map_err(|e| format!("show effective_cache_size: {e}"))?
                .get(0);
            let work_mem: String = pg
                .query_one("SHOW work_mem", &[])
                .await
                .map_err(|e| format!("show work_mem: {e}"))?
                .get(0);
            let workers: String = pg
                .query_one("SHOW max_parallel_workers", &[])
                .await
                .map_err(|e| format!("show max_parallel_workers: {e}"))?
                .get(0);

            if eff != "3GB" {
                return Err(format!("expected effective_cache_size=3GB, got {eff}"));
            }
            if work_mem != "64MB" {
                return Err(format!("expected work_mem=64MB, got {work_mem}"));
            }
            if workers != "4" {
                return Err(format!("expected max_parallel_workers=4, got {workers}"));
            }
            Ok(())
        }
        .await;
        conn_task.abort();
        check
    }
    .await;

    cleanup_branch_best_effort(&controller, "main").await;
    if let Err(err) = res {
        panic!("{err}");
    }
}

#[tokio::test]
#[ignore = "requires live Virtax Linux KVM kernel 6.17+ server; run with VIRTAX_LIVE_TEST=1"]
async fn test_live_migration_lab_parallel_and_cleanup() {
    require_live_test_flag();
    let backend = Arc::new(LiveVirtaxBackend::from_env().await.expect("connect virtax"));
    let (config, _net) = test_config();
    let store = Store::open_in_memory().expect("open store");
    let controller = ClusterController::new(config.clone(), backend.clone(), store.clone());

    let main = controller.init_cluster().await.expect("init main branch");
    let mut point_id: Option<String> = None;

    let res: Result<(), String> = async {
        let (pg, conn_task) = connect_pg(&main.private_ip, 5432, None)
            .await
            .map_err(|e| format!("connect main: {e}"))?;
        let seed_res = async {
            pg.batch_execute(
                "CREATE TABLE lab_items (id int primary key, status text not null);
                 INSERT INTO lab_items SELECT g, CASE WHEN g % 10 = 0 THEN 'open' ELSE 'done' END
                 FROM generate_series(1, 50000) AS g;",
            )
            .await?;
            pg.batch_execute("VACUUM ANALYZE lab_items;").await
        }
        .await
        .map_err(|e| format!("seed lab_items: {e}"));
        conn_task.abort();
        seed_res?;

        let network_id = backend
            .ensure_network(&config.network_name)
            .await
            .map_err(|e| format!("ensure network: {e}"))?;
        let lab = MigrationLab::new(
            controller.clone(),
            backend.clone(),
            store.clone(),
            network_id,
        );
        let report = lab
            .run(LabSpec {
                source_branch: "main".to_string(),
                point_id: None,
                variants: vec![
                    VariantSpec {
                        name: "baseline".to_string(),
                        migration_sql: String::new(),
                    },
                    VariantSpec {
                        name: "indexed".to_string(),
                        migration_sql: "CREATE INDEX idx_lab_items_status ON lab_items (status);"
                            .to_string(),
                    },
                ],
                workload_sql: "SELECT count(*) FROM lab_items WHERE status = 'open'".to_string(),
                keep_vms: false,
            })
            .await
            .map_err(|e| format!("run migration lab: {e}"))?;
        point_id = Some(report.point_id.clone());

        if report.variants.len() != 2 {
            return Err(format!("expected 2 variants, got {}", report.variants.len()));
        }
        for variant in &report.variants {
            if let Some(err) = &variant.error {
                return Err(format!("variant '{}' failed: {err}", variant.name));
            }
            if variant.explain.is_none() {
                return Err(format!("missing EXPLAIN for {}", variant.name));
            }
        }

        // Verify temporary lab VMs were deleted.
        for variant in &report.variants {
            let vm = backend
                .get_vm(&variant.vm_id)
                .await
                .map_err(|e| format!("get_vm({}): {e}", variant.vm_id))?;
            if vm.is_some() {
                return Err(format!(
                    "temporary lab VM {} ({}) was not deleted",
                    variant.vm_id, variant.name
                ));
            }
        }
        Ok(())
    }
    .await;

    if let Some(pt_id) = point_id {
        cleanup_point_best_effort(backend.as_ref(), &store, &pt_id).await;
    }
    cleanup_branch_best_effort(&controller, "main").await;
    if let Err(err) = res {
        panic!("{err}");
    }
}
