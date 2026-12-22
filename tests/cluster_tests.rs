use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use pgvx::backend::mock::MockVirtaxBackend;
use pgvx::backend::{ExecResult, PointInfo, VirtaxBackend, VmInfo, VmSize, VmState};
use pgvx::cluster::postgres::{
    render_postgresql_conf, sql_reload_for_size, sql_terminate_orphaned_backends,
};
use pgvx::cluster::ClusterController;
use pgvx::config::PgvxConfig;
use pgvx::error::PgvxError;
use pgvx::pgwire::proxy::BranchResolver;
use pgvx::store::Store;
use tokio::sync::Notify;

fn make_controller() -> (ClusterController, Arc<MockVirtaxBackend>, Store) {
    let config = PgvxConfig::default();
    let mock = Arc::new(MockVirtaxBackend::new());
    let store = Store::open_in_memory().expect("open in-memory store");
    let controller = ClusterController::new(config, mock.clone(), store.clone());
    (controller, mock, store)
}

#[test]
fn test_render_postgresql_conf_sets_keepalives_and_memory() {
    let size = VmSize {
        vcpus: 2,
        memory_mib: 2048,
        max_vcpus: 8,
        max_memory_mib: 8192,
    };

    let conf = render_postgresql_conf(&size);
    assert!(conf.contains("tcp_keepalives_idle = 5"), "conf:\n{conf}");
    assert!(conf.contains("tcp_keepalives_interval = 2"), "conf:\n{conf}");
    assert!(conf.contains("tcp_keepalives_count = 2"), "conf:\n{conf}");
    assert!(
        conf.contains("shared_preload_libraries = 'pg_stat_statements'"),
        "conf:\n{conf}"
    );
    assert!(conf.contains("listen_addresses = '*'"), "conf:\n{conf}");
    assert!(conf.contains("shared_buffers = '512MB'"), "conf:\n{conf}");
    assert!(
        conf.contains("effective_cache_size = '1536MB'"),
        "conf:\n{conf}"
    );

    let cleanup_sql = sql_terminate_orphaned_backends();
    assert!(cleanup_sql.contains("pg_terminate_backend"));
    assert!(cleanup_sql.contains("backend_type = 'client backend'"));
    assert!(cleanup_sql.contains("pid <> pg_backend_pid()"));
    assert!(cleanup_sql.contains("client_addr IS NOT NULL"));
}

#[tokio::test]
async fn test_create_branch_runs_orphan_backend_cleanup_after_fork() {
    let (controller, mock, _store) = make_controller();
    let main = controller.init_cluster().await.expect("init main");
    let feat = controller
        .create_branch("feat", "main", None)
        .await
        .expect("create feat");

    assert_eq!(feat.parent_branch.as_deref(), Some("main"));
    assert!(feat.parent_point_id.is_some());
    assert_ne!(feat.vm_id, main.vm_id);

    let history = mock.exec_history();
    let feat_cmds: Vec<String> = history
        .iter()
        .filter(|(vm_id, _)| vm_id == &feat.vm_id)
        .map(|(_, cmd)| cmd.join(" "))
        .collect();
    assert!(
        feat_cmds
            .iter()
            .any(|cmd| cmd.contains("pg_terminate_backend")
                && cmd.contains("backend_type = 'client backend'")
                && cmd.contains("pid <> pg_backend_pid()")
                && cmd.contains("client_addr IS NOT NULL")),
        "expected orphan cleanup SQL on feat VM {}, got: {:?}",
        feat.vm_id,
        feat_cmds
    );

    let main_cleanup_ran = history
        .iter()
        .filter(|(vm_id, _)| vm_id == &main.vm_id)
        .any(|(_, cmd)| cmd.join(" ").contains("pg_terminate_backend"));
    assert!(!main_cleanup_ran, "orphan cleanup should not run on parent VM");
}

#[tokio::test]
async fn test_resize_rejects_above_max_size_without_reloading_postgres() {
    let (controller, mock, _store) = make_controller();
    controller.init_cluster().await.expect("init main");

    let err = controller
        .resize_branch("main", 12, 4096)
        .await
        .expect_err("resize above max_vcpus must fail");

    match err {
        PgvxError::ResizeOutOfBounds {
            requested_vcpus,
            requested_memory_mib,
            max_vcpus,
            max_memory_mib,
        } => {
            assert_eq!(requested_vcpus, 12);
            assert_eq!(requested_memory_mib, 4096);
            assert_eq!(max_vcpus, 8);
            assert_eq!(max_memory_mib, 8192);
        }
        other => panic!("expected ResizeOutOfBounds, got {other:?}"),
    }

    let mem_err = controller
        .resize_branch("main", 4, 16384)
        .await
        .expect_err("resize above max_memory_mib must fail");
    assert!(matches!(mem_err, PgvxError::ResizeOutOfBounds { .. }));

    let history = mock.exec_history();
    assert!(
        history.iter().all(|(_, cmd)| {
            let joined = cmd.join(" ");
            !joined.contains("ALTER SYSTEM") && !joined.contains("pg_reload_conf")
        }),
        "expected no reload SQL on rejected resize, got: {history:?}"
    );
}

#[tokio::test]
async fn test_resize_within_bounds_reloads_postgres_settings() {
    let (controller, mock, store) = make_controller();
    let main = controller.init_cluster().await.expect("init main");

    let resized = controller
        .resize_branch("main", 4, 4096)
        .await
        .expect("resize within bounds");
    assert_eq!(resized.size.vcpus, 4);
    assert_eq!(resized.size.memory_mib, 4096);

    let stored = store.get_branch("main").unwrap().expect("main in store");
    assert_eq!(stored.size.vcpus, 4);
    assert_eq!(stored.size.memory_mib, 4096);

    let reload_sql = sql_reload_for_size(4, 4096);
    assert!(reload_sql.contains("effective_cache_size"));
    assert!(reload_sql.contains("work_mem"));
    assert!(reload_sql.contains("max_parallel_workers"));
    assert!(reload_sql.contains("max_parallel_workers_per_gather"));
    assert!(reload_sql.contains("SELECT pg_reload_conf();"));

    let history = mock.exec_history();
    let main_cmd = history
        .iter()
        .filter(|(vm_id, _)| vm_id == &main.vm_id)
        .map(|(_, cmd)| cmd.join(" "))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(main_cmd.contains("ALTER SYSTEM"), "got: {main_cmd}");
    assert!(main_cmd.contains("effective_cache_size"), "got: {main_cmd}");
    assert!(main_cmd.contains("work_mem"), "got: {main_cmd}");
    assert!(main_cmd.contains("max_parallel_workers"), "got: {main_cmd}");
    assert!(
        main_cmd.contains("max_parallel_workers_per_gather"),
        "got: {main_cmd}"
    );
    assert!(
        main_cmd.contains("SELECT pg_reload_conf();"),
        "got: {main_cmd}"
    );
}

#[tokio::test]
async fn test_idle_reaper_hibernates_only_idle_branches_past_ttl() {
    let (controller, mock, store) = make_controller();
    controller.init_cluster().await.expect("init main");
    let branch_a = controller
        .create_branch("a", "main", Some(60))
        .await
        .expect("create a");
    let branch_b = controller
        .create_branch("b", "main", Some(60))
        .await
        .expect("create b");

    let now = Utc::now();
    let stale = (now - Duration::seconds(600)).to_rfc3339();
    let fresh = (now - Duration::seconds(10)).to_rfc3339();

    store.touch_branch_activity("main", &fresh).unwrap();
    store.touch_branch_activity("a", &stale).unwrap();
    store.touch_branch_activity("b", &stale).unwrap();
    controller.record_activity("a", 0);
    // Re-apply stale timestamp after record_activity so "a" simulates being idle past TTL.
    store.touch_branch_activity("a", &stale).unwrap();
    controller.record_activity("b", 1);

    let hibernated = controller
        .run_idle_reaper_tick(now)
        .await
        .expect("reaper tick");
    assert_eq!(hibernated, vec!["a".to_string()]);

    assert_eq!(
        store.get_branch("a").unwrap().unwrap().state,
        VmState::Hibernated
    );
    assert_eq!(
        mock.get_vm(&branch_a.vm_id).await.unwrap().unwrap().state,
        VmState::Hibernated
    );
    assert_eq!(
        store.get_branch("b").unwrap().unwrap().state,
        VmState::Running
    );
    assert_eq!(
        mock.get_vm(&branch_b.vm_id).await.unwrap().unwrap().state,
        VmState::Running
    );
    assert_eq!(
        store.get_branch("main").unwrap().unwrap().state,
        VmState::Running
    );
}

#[tokio::test]
async fn test_rollback_branch_replaces_vm_from_point_and_cleans_orphans() {
    let (controller, mock, store) = make_controller();
    let main = controller.init_cluster().await.expect("init main");
    let point = controller
        .capture_point("main", "before-ddl")
        .await
        .expect("capture point");

    let rolled = controller
        .rollback_branch("main", &point.id)
        .await
        .expect("rollback main");

    assert_ne!(rolled.vm_id, main.vm_id);
    assert_eq!(rolled.parent_point_id.as_deref(), Some(point.id.as_str()));
    assert_eq!(rolled.state, VmState::Running);

    let stored = store.get_branch("main").unwrap().expect("main in store");
    assert_eq!(stored.vm_id, rolled.vm_id);
    assert!(mock.deleted_vms().contains(&main.vm_id));
    assert!(mock.get_vm(&main.vm_id).await.unwrap().is_none());
    assert!(mock.get_vm(&rolled.vm_id).await.unwrap().is_some());

    let history = mock.exec_history();
    assert!(
        history
            .iter()
            .filter(|(vm_id, _)| vm_id == &rolled.vm_id)
            .any(|(_, cmd)| cmd.join(" ").contains("pg_terminate_backend")),
        "expected orphan cleanup on rolled-back VM {}, got: {history:?}",
        rolled.vm_id
    );
}

#[tokio::test]
async fn test_create_and_resolve_reject_invalid_branch_names() {
    let (controller, _mock, _store) = make_controller();
    controller.init_cluster().await.expect("init main");

    let long_name = "a".repeat(64);
    for invalid in ["", "feat/slash", "bad;name", "has space", long_name.as_str()] {
        let create_err = controller
            .create_branch(invalid, "main", None)
            .await
            .expect_err("invalid name must fail create_branch");
        assert!(
            matches!(create_err, PgvxError::Config(_)),
            "expected Config error for {invalid:?}, got {create_err:?}"
        );

        let resolve_err = controller
            .resolve_and_wake(invalid)
            .await
            .expect_err("invalid name must fail resolve_and_wake");
        assert!(
            matches!(resolve_err, PgvxError::Config(_)),
            "expected Config error for {invalid:?}, got {resolve_err:?}"
        );
    }
}

#[tokio::test]
async fn test_resolve_and_wake_hibernated_branch_updates_store() {
    let (controller, mock, store) = make_controller();
    let main = controller.init_cluster().await.expect("init main");
    controller
        .hibernate_branch("main")
        .await
        .expect("hibernate main");
    assert_eq!(
        store.get_branch("main").unwrap().unwrap().state,
        VmState::Hibernated
    );

    let addr = controller
        .resolve_and_wake("main")
        .await
        .expect("resolve and wake");
    let expected: SocketAddr = format!("{}:5432", main.private_ip).parse().unwrap();
    assert_eq!(addr, expected);
    assert_eq!(mock.wake_count(&main.vm_id), 1);
    assert_eq!(
        store.get_branch("main").unwrap().unwrap().state,
        VmState::Running
    );
}

#[tokio::test]
async fn test_resize_rejects_hibernated_branch_without_mutating_size() {
    let (controller, mock, store) = make_controller();
    let main = controller.init_cluster().await.expect("init main");
    controller
        .hibernate_branch("main")
        .await
        .expect("hibernate main");

    let err = controller
        .resize_branch("main", 4, 4096)
        .await
        .expect_err("resize on hibernated branch must fail");
    assert!(
        matches!(err, PgvxError::Backend(ref msg) if msg.contains("must be running to live-resize")),
        "expected Backend error mentioning live-resize, got {err:?}"
    );

    let stored = store.get_branch("main").unwrap().expect("main in store");
    assert_eq!(stored.size.vcpus, 2);
    assert_eq!(stored.size.memory_mib, 2048);
    assert_eq!(stored.state, VmState::Hibernated);

    let vm = mock.get_vm(&main.vm_id).await.unwrap().expect("vm in mock");
    assert_eq!(vm.size.vcpus, 2);
    assert_eq!(vm.size.memory_mib, 2048);

    assert!(
        mock.exec_history().is_empty(),
        "expected no exec_in_vm calls when rejecting hibernated resize"
    );
}

#[tokio::test]
async fn test_wake_branch_refreshes_last_active_at_when_running() {
    let (controller, _mock, store) = make_controller();
    controller.init_cluster().await.expect("init main");

    let stale = (Utc::now() - Duration::seconds(600)).to_rfc3339();
    store.touch_branch_activity("main", &stale).unwrap();

    let woken = controller
        .wake_branch("main")
        .await
        .expect("wake running main");
    let refreshed = DateTime::parse_from_rfc3339(&woken.last_active_at)
        .unwrap()
        .with_timezone(&Utc);
    let stale_dt = DateTime::parse_from_rfc3339(&stale)
        .unwrap()
        .with_timezone(&Utc);
    assert!(
        refreshed > stale_dt,
        "expected refreshed timestamp > stale ({refreshed} vs {stale_dt})"
    );
    assert_eq!(
        store.get_branch("main").unwrap().unwrap().last_active_at,
        woken.last_active_at
    );

    let hibernated = controller
        .run_idle_reaper_tick(Utc::now())
        .await
        .expect("reaper tick");
    assert!(
        hibernated.is_empty(),
        "branch refreshed by wake_branch must not be immediately hibernated"
    );
}

struct PauseHibernateBackend {
    inner: Arc<MockVirtaxBackend>,
    target_vm_id: String,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl VirtaxBackend for PauseHibernateBackend {
    async fn ensure_network(&self, name: &str) -> Result<String, PgvxError> {
        self.inner.ensure_network(name).await
    }
    async fn create_postgres_vm(
        &self,
        name: &str,
        network_id: &str,
        image: &str,
        size: VmSize,
        pg_conf: &str,
    ) -> Result<VmInfo, PgvxError> {
        self.inner
            .create_postgres_vm(name, network_id, image, size, pg_conf)
            .await
    }
    async fn capture_point(&self, vm_id: &str, name: &str) -> Result<PointInfo, PgvxError> {
        self.inner.capture_point(vm_id, name).await
    }
    async fn fork_from_point(
        &self,
        point_id: &str,
        name: &str,
        network_id: &str,
    ) -> Result<VmInfo, PgvxError> {
        self.inner.fork_from_point(point_id, name, network_id).await
    }
    async fn hibernate_vm(&self, vm_id: &str) -> Result<(), PgvxError> {
        if vm_id == self.target_vm_id {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.inner.hibernate_vm(vm_id).await
    }
    async fn wake_vm(&self, vm_id: &str) -> Result<VmInfo, PgvxError> {
        self.inner.wake_vm(vm_id).await
    }
    async fn resize_vm(
        &self,
        vm_id: &str,
        vcpus: u32,
        memory_mib: u32,
    ) -> Result<VmInfo, PgvxError> {
        self.inner.resize_vm(vm_id, vcpus, memory_mib).await
    }
    async fn exec_in_vm(&self, vm_id: &str, cmd: &[String]) -> Result<ExecResult, PgvxError> {
        self.inner.exec_in_vm(vm_id, cmd).await
    }
    async fn get_vm(&self, vm_id: &str) -> Result<Option<VmInfo>, PgvxError> {
        self.inner.get_vm(vm_id).await
    }
    async fn list_vms(&self) -> Result<Vec<VmInfo>, PgvxError> {
        self.inner.list_vms().await
    }
    async fn list_points(&self) -> Result<Vec<PointInfo>, PgvxError> {
        self.inner.list_points().await
    }
    async fn delete_vm(&self, vm_id: &str, remove_disks: bool) -> Result<(), PgvxError> {
        self.inner.delete_vm(vm_id, remove_disks).await
    }
    async fn delete_point(&self, point_id: &str) -> Result<(), PgvxError> {
        self.inner.delete_point(point_id).await
    }
}

#[tokio::test]
async fn test_reaper_does_not_hibernate_branch_with_concurrent_wake() {
    let mock = Arc::new(MockVirtaxBackend::new().with_wake_delay(std::time::Duration::from_millis(40)));
    let store = Store::open_in_memory().expect("open store");
    let setup_controller = ClusterController::new(PgvxConfig::default(), mock.clone(), store.clone());

    let main = setup_controller.init_cluster().await.expect("init main");
    let branch_z = setup_controller
        .create_branch("z", "main", Some(60))
        .await
        .expect("create z");
    let branch_w = setup_controller
        .create_branch("w", "main", Some(60))
        .await
        .expect("create w");

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let hooked = Arc::new(PauseHibernateBackend {
        inner: mock.clone(),
        target_vm_id: main.vm_id.clone(),
        entered: entered.clone(),
        release: release.clone(),
    });
    let controller = ClusterController::new(PgvxConfig::default(), hooked, store.clone());

    let now = Utc::now();
    let stale = (now - Duration::seconds(600)).to_rfc3339();
    store.touch_branch_activity("main", &stale).unwrap();
    store.touch_branch_activity("z", &stale).unwrap();
    store.touch_branch_activity("w", &stale).unwrap();
    controller.hibernate_branch("w").await.expect("hibernate w");

    // Start reaper; it snapshots both "main" and "z" as stale with 0 active conns,
    // then pauses inside hibernate_vm("main").
    let reaper_controller = controller.clone();
    let reaper_task = tokio::spawn(async move { reaper_controller.run_idle_reaper_tick(now).await });

    tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
        .await
        .expect("reaper paused inside hibernate_vm(main)");
    // Before reaper reaches "z", a concurrent wake_branch refreshes "z"'s timestamp.
    controller.wake_branch("z").await.expect("concurrent wake z");
    release.notify_one();

    let hibernated = reaper_task.await.unwrap().expect("reaper result");
    assert_eq!(hibernated, vec!["main".to_string()]);
    assert_eq!(
        store.get_branch("z").unwrap().unwrap().state,
        VmState::Running
    );
    assert_eq!(
        mock.get_vm(&branch_z.vm_id).await.unwrap().unwrap().state,
        VmState::Running
    );

    // Concurrent wake_branch calls on hibernated branch "w" coalesce to a single wake_vm call.
    let w1 = controller.clone();
    let w2 = controller.clone();
    let (r1, r2) = tokio::join!(w1.wake_branch("w"), w2.wake_branch("w"));
    r1.expect("wake w1");
    r2.expect("wake w2");
    assert_eq!(mock.wake_count(&branch_w.vm_id), 1);
}

struct FailHibernateBackend {
    inner: Arc<MockVirtaxBackend>,
    fail_vm_id: String,
}

#[async_trait]
impl VirtaxBackend for FailHibernateBackend {
    async fn ensure_network(&self, name: &str) -> Result<String, PgvxError> {
        self.inner.ensure_network(name).await
    }
    async fn create_postgres_vm(
        &self,
        name: &str,
        network_id: &str,
        image: &str,
        size: VmSize,
        pg_conf: &str,
    ) -> Result<VmInfo, PgvxError> {
        self.inner
            .create_postgres_vm(name, network_id, image, size, pg_conf)
            .await
    }
    async fn capture_point(&self, vm_id: &str, name: &str) -> Result<PointInfo, PgvxError> {
        self.inner.capture_point(vm_id, name).await
    }
    async fn fork_from_point(
        &self,
        point_id: &str,
        name: &str,
        network_id: &str,
    ) -> Result<VmInfo, PgvxError> {
        self.inner.fork_from_point(point_id, name, network_id).await
    }
    async fn hibernate_vm(&self, vm_id: &str) -> Result<(), PgvxError> {
        if vm_id == self.fail_vm_id {
            return Err(PgvxError::Backend(format!("simulated hibernate failure for {vm_id}")));
        }
        self.inner.hibernate_vm(vm_id).await
    }
    async fn wake_vm(&self, vm_id: &str) -> Result<VmInfo, PgvxError> {
        self.inner.wake_vm(vm_id).await
    }
    async fn resize_vm(
        &self,
        vm_id: &str,
        vcpus: u32,
        memory_mib: u32,
    ) -> Result<VmInfo, PgvxError> {
        self.inner.resize_vm(vm_id, vcpus, memory_mib).await
    }
    async fn exec_in_vm(&self, vm_id: &str, cmd: &[String]) -> Result<ExecResult, PgvxError> {
        self.inner.exec_in_vm(vm_id, cmd).await
    }
    async fn get_vm(&self, vm_id: &str) -> Result<Option<VmInfo>, PgvxError> {
        self.inner.get_vm(vm_id).await
    }
    async fn list_vms(&self) -> Result<Vec<VmInfo>, PgvxError> {
        self.inner.list_vms().await
    }
    async fn list_points(&self) -> Result<Vec<PointInfo>, PgvxError> {
        self.inner.list_points().await
    }
    async fn delete_vm(&self, vm_id: &str, remove_disks: bool) -> Result<(), PgvxError> {
        self.inner.delete_vm(vm_id, remove_disks).await
    }
    async fn delete_point(&self, point_id: &str) -> Result<(), PgvxError> {
        self.inner.delete_point(point_id).await
    }
}

#[tokio::test]
async fn test_idle_reaper_continues_after_single_branch_hibernate_error() {
    let mock = Arc::new(MockVirtaxBackend::new());
    let store = Store::open_in_memory().expect("open store");
    let setup_controller = ClusterController::new(PgvxConfig::default(), mock.clone(), store.clone());

    setup_controller.init_cluster().await.expect("init main");
    let mut older = setup_controller
        .create_branch("older", "main", Some(60))
        .await
        .expect("create older");
    let mut newer = setup_controller
        .create_branch("newer", "main", Some(60))
        .await
        .expect("create newer");

    let now = Utc::now();
    let stale = (now - Duration::seconds(600)).to_rfc3339();
    let fresh = (now - Duration::seconds(10)).to_rfc3339();
    older.created_at = (now - Duration::seconds(1200)).to_rfc3339();
    older.last_active_at = stale.clone();
    newer.created_at = (now - Duration::seconds(600)).to_rfc3339();
    newer.last_active_at = stale;
    store.upsert_branch(&older).unwrap();
    store.upsert_branch(&newer).unwrap();
    store.touch_branch_activity("main", &fresh).unwrap();

    let failing_backend = Arc::new(FailHibernateBackend {
        inner: mock.clone(),
        fail_vm_id: older.vm_id.clone(),
    });
    let controller = ClusterController::new(PgvxConfig::default(), failing_backend, store.clone());

    let hibernated = controller
        .run_idle_reaper_tick(now)
        .await
        .expect("reaper must not abort on single branch error");
    assert_eq!(hibernated, vec!["newer".to_string()]);

    assert_eq!(
        store.get_branch("older").unwrap().unwrap().state,
        VmState::Running
    );
    assert_eq!(
        mock.get_vm(&older.vm_id).await.unwrap().unwrap().state,
        VmState::Running
    );
    assert_eq!(
        store.get_branch("newer").unwrap().unwrap().state,
        VmState::Hibernated
    );
    assert_eq!(
        mock.get_vm(&newer.vm_id).await.unwrap().unwrap().state,
        VmState::Hibernated
    );
    assert_eq!(
        store.get_branch("main").unwrap().unwrap().state,
        VmState::Running
    );
}
