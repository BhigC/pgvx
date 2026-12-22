use std::net::SocketAddr;
use std::sync::Arc;

use chrono::{Duration, Utc};
use pgvx::backend::mock::MockVirtaxBackend;
use pgvx::backend::{VirtaxBackend, VmSize, VmState};
use pgvx::cluster::postgres::{
    render_postgresql_conf, sql_reload_for_size, sql_terminate_orphaned_backends,
};
use pgvx::cluster::ClusterController;
use pgvx::config::PgvxConfig;
use pgvx::error::PgvxError;
use pgvx::pgwire::proxy::BranchResolver;
use pgvx::store::Store;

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
    let stale = (now - Duration::seconds(120)).to_rfc3339();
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
