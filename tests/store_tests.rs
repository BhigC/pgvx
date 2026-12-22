use std::net::{IpAddr, Ipv4Addr};

use pgvx::backend::mock::MockVirtaxBackend;
use pgvx::backend::{VirtaxBackend, VmSize, VmState};
use pgvx::store::{
    BranchRecord, LabRunRecord, LabVariantRecord, PointRecord, ReconcileReport, Store,
};
use uuid::Uuid;

fn sample_size() -> VmSize {
    VmSize {
        vcpus: 2,
        memory_mib: 2048,
        max_vcpus: 8,
        max_memory_mib: 8192,
    }
}

#[test]
fn test_store_branch_point_lab_crud_roundtrip() {
    let store = Store::open_in_memory().unwrap();

    let main_branch = BranchRecord {
        name: "main".to_string(),
        vm_id: "vm-main".to_string(),
        parent_branch: None,
        parent_point_id: None,
        private_ip: "10.88.0.1".to_string(),
        state: VmState::Running,
        size: sample_size(),
        idle_timeout_secs: 300,
        last_active_at: "2026-12-22T15:00:00Z".to_string(),
        created_at: "2026-12-22T14:00:00Z".to_string(),
    };
    store.upsert_branch(&main_branch).unwrap();

    let fetched_main = store.get_branch("main").unwrap().expect("main branch");
    assert_eq!(fetched_main, main_branch);
    assert_eq!(store.list_branches().unwrap(), vec![main_branch.clone()]);

    let point = PointRecord {
        id: "pt-1".to_string(),
        name: "before-migration".to_string(),
        branch_name: "main".to_string(),
        source_vm_id: "vm-main".to_string(),
        created_at: "2026-12-22T14:30:00Z".to_string(),
    };
    store.insert_point(&point).unwrap();
    assert_eq!(store.get_point("pt-1").unwrap(), Some(point.clone()));
    assert_eq!(store.list_points().unwrap(), vec![point.clone()]);

    let feat_branch = BranchRecord {
        name: "feat".to_string(),
        vm_id: "vm-feat".to_string(),
        parent_branch: Some("main".to_string()),
        parent_point_id: Some("pt-1".to_string()),
        private_ip: "10.88.0.2".to_string(),
        state: VmState::Hibernated,
        size: sample_size(),
        idle_timeout_secs: 600,
        last_active_at: "2026-12-22T15:05:00Z".to_string(),
        created_at: "2026-12-22T14:31:00Z".to_string(),
    };
    store.upsert_branch(&feat_branch).unwrap();
    assert_eq!(store.list_branches().unwrap().len(), 2);

    // Upserting main again updates in place without removing points.
    let mut updated_main = main_branch.clone();
    updated_main.idle_timeout_secs = 900;
    store.upsert_branch(&updated_main).unwrap();
    assert_eq!(store.get_branch("main").unwrap(), Some(updated_main));
    assert_eq!(store.get_point("pt-1").unwrap(), Some(point.clone()));

    // Runtime & activity updates.
    store
        .touch_branch_activity("feat", "2026-12-22T15:10:00Z")
        .unwrap();
    let resized = VmSize {
        vcpus: 4,
        memory_mib: 4096,
        max_vcpus: 8,
        max_memory_mib: 8192,
    };
    store
        .update_branch_runtime("feat", "10.88.0.22", VmState::Running, &resized)
        .unwrap();
    let fetched_feat = store.get_branch("feat").unwrap().unwrap();
    assert_eq!(fetched_feat.last_active_at, "2026-12-22T15:10:00Z");
    assert_eq!(fetched_feat.private_ip, "10.88.0.22");
    assert_eq!(fetched_feat.state, VmState::Running);
    assert_eq!(fetched_feat.size, resized);

    // Lab run + variants roundtrip.
    let run = LabRunRecord {
        id: "run-1".to_string(),
        source_branch: "main".to_string(),
        point_id: "pt-1".to_string(),
        workload_sql: "SELECT count(*) FROM orders".to_string(),
        created_at: "2026-12-22T15:12:00Z".to_string(),
    };
    store.insert_lab_run(&run).unwrap();

    let variant_a = LabVariantRecord {
        run_id: "run-1".to_string(),
        name: "btree-idx".to_string(),
        migration_sql: "CREATE INDEX idx_orders_created ON orders (created_at);".to_string(),
        ddl_ms: Some(45.2),
        query_ms: Some(1.8),
        shared_blks_hit: Some(980),
        shared_blks_read: Some(20),
        ram_delta_mib: Some(14),
        error: None,
    };
    let variant_b = LabVariantRecord {
        run_id: "run-1".to_string(),
        name: "bad-ddl".to_string(),
        migration_sql: "ALTER TABLE missing ADD COLUMN x int;".to_string(),
        ddl_ms: None,
        query_ms: None,
        shared_blks_hit: None,
        shared_blks_read: None,
        ram_delta_mib: None,
        error: Some("relation \"missing\" does not exist".to_string()),
    };
    store.insert_lab_variant(&variant_a).unwrap();
    store.insert_lab_variant(&variant_b).unwrap();

    let runs = store.list_lab_runs().unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].0, run);
    assert_eq!(runs[0].1, vec![variant_a, variant_b]);

    // Foreign keys enforced: inserting a variant for a missing run_id fails.
    let orphan_variant = LabVariantRecord {
        run_id: "run-missing".to_string(),
        name: "orphan".to_string(),
        migration_sql: "SELECT 1".to_string(),
        ddl_ms: None,
        query_ms: None,
        shared_blks_hit: None,
        shared_blks_read: None,
        ram_delta_mib: None,
        error: None,
    };
    assert!(store.insert_lab_variant(&orphan_variant).is_err());

    // Delete point & branch.
    store.delete_point("pt-1").unwrap();
    assert!(store.get_point("pt-1").unwrap().is_none());
    store.delete_branch("feat").unwrap();
    assert!(store.get_branch("feat").unwrap().is_none());
}

#[tokio::test]
async fn test_reconcile_heals_stale_ips_and_deleted_vms() {
    let backend = MockVirtaxBackend::new();
    let net = backend.ensure_network("pgvx-net").await.unwrap();
    let size = sample_size();

    let main_vm = backend
        .create_postgres_vm("pg-main", &net, "docker.io/library/postgres:17", size.clone(), "")
        .await
        .unwrap();
    let dev_vm = backend
        .create_postgres_vm("pg-dev", &net, "docker.io/library/postgres:17", size.clone(), "")
        .await
        .unwrap();
    let gone_vm = backend
        .create_postgres_vm("pg-gone", &net, "docker.io/library/postgres:17", size.clone(), "")
        .await
        .unwrap();

    let store = Store::open_in_memory().unwrap();
    for (name, vm) in [("main", &main_vm), ("dev", &dev_vm), ("gone", &gone_vm)] {
        store
            .upsert_branch(&BranchRecord {
                name: name.to_string(),
                vm_id: vm.id.clone(),
                parent_branch: None,
                parent_point_id: None,
                private_ip: vm.private_ip.to_string(),
                state: vm.state,
                size: vm.size.clone(),
                idle_timeout_secs: 300,
                last_active_at: "2026-12-22T15:00:00Z".to_string(),
                created_at: "2026-12-22T15:00:00Z".to_string(),
            })
            .unwrap();
    }

    let new_main_ip = IpAddr::V4(Ipv4Addr::new(10, 88, 77, 88));
    backend.set_vm_ip(&main_vm.id, new_main_ip);
    backend.force_state(&dev_vm.id, VmState::Hibernated);
    backend.remove_vm_external(&gone_vm.id);

    let report = store.reconcile_with_backend(&backend).await.unwrap();
    assert_eq!(
        report,
        ReconcileReport {
            updated_ips: 1,
            updated_states: 1,
            pruned_branches: 1,
        }
    );

    let main_after = store.get_branch("main").unwrap().expect("main exists");
    assert_eq!(main_after.private_ip, "10.88.77.88");
    assert_eq!(main_after.state, VmState::Running);

    let dev_after = store.get_branch("dev").unwrap().expect("dev exists");
    assert_eq!(dev_after.state, VmState::Hibernated);

    assert!(store.get_branch("gone").unwrap().is_none());
    assert_eq!(store.list_branches().unwrap().len(), 2);
}

#[test]
fn test_store_open_file_enables_wal_and_persists() {
    let dir = std::env::temp_dir().join(format!("pgvx-store-test-{}", Uuid::new_v4()));
    let db_path = dir.join("pgvx.db");

    {
        let store = Store::open(&db_path).unwrap();
        assert_eq!(store.journal_mode().unwrap().to_lowercase(), "wal");
        store
            .upsert_branch(&BranchRecord {
                name: "main".to_string(),
                vm_id: "vm-1".to_string(),
                parent_branch: None,
                parent_point_id: None,
                private_ip: "10.88.0.1".to_string(),
                state: VmState::Stopped,
                size: sample_size(),
                idle_timeout_secs: 300,
                last_active_at: "2026-12-22T15:00:00Z".to_string(),
                created_at: "2026-12-22T15:00:00Z".to_string(),
            })
            .unwrap();
    }

    let reopened = Store::open(&db_path).unwrap();
    let main_branch = reopened.get_branch("main").unwrap().expect("persisted");
    assert_eq!(main_branch.state, VmState::Stopped);

    let _ = std::fs::remove_dir_all(&dir);
}
