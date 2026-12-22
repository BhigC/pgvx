use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use pgvx::backend::mock::MockVirtaxBackend;
use pgvx::backend::{ExecResult, VirtaxBackend, VmSize, VmState};
use pgvx::config::PgvxConfig;
use pgvx::error::PgvxError;

#[tokio::test]
async fn test_mock_vm_lifecycle_capture_fork_hibernate_wake_resize() {
    let backend = MockVirtaxBackend::new();
    let net = backend.ensure_network("pgvx-net").await.unwrap();
    let size = VmSize {
        vcpus: 2,
        memory_mib: 2048,
        max_vcpus: 8,
        max_memory_mib: 8192,
    };
    let vm = backend
        .create_postgres_vm(
            "pg-main",
            &net,
            "docker.io/library/postgres:17",
            size.clone(),
            "",
        )
        .await
        .unwrap();
    assert_eq!(vm.state, VmState::Running);
    let pt = backend.capture_point(&vm.id, "pt-1").await.unwrap();
    let fork = backend.fork_from_point(&pt.id, "pg-dev", &net).await.unwrap();
    assert_ne!(fork.id, vm.id);
    assert_ne!(fork.private_ip, vm.private_ip);
    assert_eq!(fork.state, VmState::Running);
    backend.hibernate_vm(&fork.id).await.unwrap();
    assert_eq!(
        backend.get_vm(&fork.id).await.unwrap().unwrap().state,
        VmState::Hibernated
    );
    let woken = backend.wake_vm(&fork.id).await.unwrap();
    assert_eq!(woken.state, VmState::Running);
    assert_eq!(backend.wake_count(&fork.id), 1);
    let resized = backend.resize_vm(&fork.id, 4, 4096).await.unwrap();
    assert_eq!((resized.size.vcpus, resized.size.memory_mib), (4, 4096));
    let err = backend.resize_vm(&fork.id, 16, 4096).await.unwrap_err();
    assert!(matches!(err, PgvxError::ResizeOutOfBounds { .. }));
}

#[test]
fn test_config_defaults() {
    let cfg = PgvxConfig::default();
    assert_eq!(cfg.listen_addr, "0.0.0.0:5432".parse::<SocketAddr>().unwrap());
    assert_eq!(cfg.api_addr, "127.0.0.1:7432".parse::<SocketAddr>().unwrap());
    assert_eq!(cfg.db_path, PathBuf::from("pgvx.db"));
    assert_eq!(cfg.network_name, "pgvx-net");
    assert_eq!(cfg.postgres_image, "docker.io/library/postgres:17");
    assert_eq!(cfg.postgres_port, 5432);
    assert_eq!(cfg.default_idle_timeout_secs, 300);
    assert_eq!(
        cfg.default_size,
        VmSize {
            vcpus: 2,
            memory_mib: 2048,
            max_vcpus: 8,
            max_memory_mib: 8192,
        }
    );
    assert_eq!(cfg.startup_timeout_ms, 5000);
    assert_eq!(cfg.max_startup_bytes, 10_000);
}

#[tokio::test]
async fn test_mock_helpers_and_wake_delay_non_blocking() {
    let backend = MockVirtaxBackend::new().with_wake_delay(Duration::from_millis(60));
    let net = backend.ensure_network("pgvx-net").await.unwrap();
    assert_eq!(backend.ensure_network("pgvx-net").await.unwrap(), net);

    let size = PgvxConfig::default().default_size;
    let vm = backend
        .create_postgres_vm("pg-main", &net, "docker.io/library/postgres:17", size, "")
        .await
        .unwrap();

    backend.set_exec_handler(|vm_id, cmd| ExecResult {
        exit_code: 0,
        stdout: format!("{vm_id}:{}", cmd.join(" ")),
        stderr: String::new(),
    });
    let cmd = vec!["psql".to_string(), "-c".to_string(), "SELECT 1".to_string()];
    let res = backend.exec_in_vm(&vm.id, &cmd).await.unwrap();
    assert_eq!(res.exit_code, 0);
    assert_eq!(res.stdout, format!("{}:psql -c SELECT 1", vm.id));
    assert_eq!(backend.exec_history(), vec![(vm.id.clone(), cmd)]);

    let new_ip = IpAddr::V4(Ipv4Addr::new(10, 88, 9, 9));
    backend.set_vm_ip(&vm.id, new_ip);
    assert_eq!(backend.get_vm(&vm.id).await.unwrap().unwrap().private_ip, new_ip);

    backend.force_state(&vm.id, VmState::Hibernated);
    let backend_clone = backend.clone();
    let vm_id = vm.id.clone();
    let start = Instant::now();
    let wake_task = tokio::spawn(async move { backend_clone.wake_vm(&vm_id).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(10)).await;
    // State remains readable while wake_vm sleeps (mutex is not held across .await).
    assert!(backend.get_vm(&vm.id).await.unwrap().is_some());
    assert!(start.elapsed() < Duration::from_millis(55));
    let woken = wake_task.await.unwrap();
    assert_eq!(woken.state, VmState::Running);
    assert!(start.elapsed() >= Duration::from_millis(55));

    let pt = backend.capture_point(&vm.id, "pt-a").await.unwrap();
    assert_eq!(backend.list_points().await.unwrap().len(), 1);
    let fork = backend.fork_from_point(&pt.id, "pg-fork", &net).await.unwrap();
    assert_eq!(backend.list_vms().await.unwrap().len(), 2);

    backend.remove_vm_external(&vm.id);
    assert!(backend.get_vm(&vm.id).await.unwrap().is_none());
    assert!(backend.deleted_vms().is_empty());

    backend.delete_vm(&fork.id, true).await.unwrap();
    assert_eq!(backend.deleted_vms(), vec![fork.id.clone()]);
    backend.delete_point(&pt.id).await.unwrap();
    assert!(backend.list_points().await.unwrap().is_empty());
    assert!(matches!(
        backend.fork_from_point(&pt.id, "pg-missing", &net).await.unwrap_err(),
        PgvxError::PointNotFound(_)
    ));
}
