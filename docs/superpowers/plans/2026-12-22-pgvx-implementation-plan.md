# pgvx Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build `pgvx`, a single Rust binary delivering warm-RAM branching managed Postgres on Virtax with a scale-to-zero wire-protocol proxy, zero-pause fork cleanup, live resize reload, a Speculative Migration Lab, and reproducible benchmarks.

**Architecture:** A single Cargo package exposes a `VirtaxBackend` trait with an in-memory `MockVirtaxBackend` (for local macOS TDD) and a `LiveVirtaxBackend` (wrapping the `virtax` crates.io SDK). Around that boundary live the Tokio Postgres wire proxy (`pgwire`), a WAL-mode bundled SQLite metadata store reconciled with live Virtax state on startup, the `ClusterController`, the parallel `MigrationLab` runner, the `BenchSuite`, an Axum control API with Prometheus `/metrics`, and a `clap` CLI.

**Tech Stack:** Rust 1.100+ (edition 2024), `virtax` (crates.io), `tokio`, `tokio-stream`, `tokio-postgres`, `rusqlite` (bundled), `axum`, `clap`, `serde`, `serde_json`, `thiserror`, `tracing`, `tracing-subscriber`, `async-trait`, `uuid`, `chrono`, `docker.io/library/postgres:17`.

**Spec:** `docs/designs/2026-12-22-pgvx-design.md`

## Global Constraints

- Rust toolchain floor: `rustc >= 1.100.0`, `edition = "2024"`.
- Single binary deliverable: `pgvx` (no Node/frontend build chain, no custom OCI registry required).
- Target host: Linux `x86-64` or `arm64`, `/dev/kvm`, kernel `>= 6.17`, one-server Virtax cluster.
- Default Postgres image: `docker.io/library/postgres:17`; tuned `postgresql.conf` sets `tcp_keepalives_idle = 5`, `tcp_keepalives_interval = 2`, `tcp_keepalives_count = 2`, `shared_preload_libraries = 'pg_stat_statements'`, and `listen_addresses = '*'`.
- Postgres wire proxy listens on one TCP port (default `0.0.0.0:5432`), replies `'N'` to `SSLRequest`, routes via `user.<branch>` or `options` (`-c branch=<name>`), defaults to `main`, and enforces a `5s` startup read timeout and `10_000` byte max startup packet size.
- Local control API and Prometheus `/metrics` listen on `127.0.0.1:7432`.
- Every branch VM is created with an explicit `initial_size` and higher `max_size` ceiling (default initial: `2 vCPU / 2048 MiB`, max: `8 vCPU / 8192 MiB`) so Virtax live `resize` works without reboot.
- All unit tests and mock integration tests pass on macOS without a Linux KVM server (`cargo test`); live cluster tests use `#[ignore]` and gate on `VIRTAX_LIVE_TEST=1`.

## Review Focus

1. Thundering-herd concurrent TCP connections to a hibernated branch must coalesce onto a single `wake()` RPC while every waiting client succeeds (`Task 3: test_concurrent_connections_coalesce_single_wake`).
2. Malformed, truncated, or oversized (> `10_000` bytes) initial Postgres wire packets and `CancelRequest` packets must reject cleanly within the `5s` timeout without panicking or unbounded allocation (`Task 2: test_malformed_and_oversized_startup_packets_rejected`).
3. Variant migration SQL failing midway through a parallel `pgvx lab run` must record the error in `LabRunReport` and destroy all temporary variant VMs and disks (`Task 6: test_lab_cleans_up_all_variant_vms_on_migration_error`).
4. `pgvx branch resize` requesting vCPUs or memory above a branch's `max_size` ceiling must fail fast before calling Virtax and never issue `ALTER SYSTEM` (`Task 5: test_resize_rejects_above_max_size_without_reloading_postgres`).
5. External VM state drift (deleted VM, hibernated VM, or changed IP while the daemon was offline) must be healed by `reconcile_with_backend` before the proxy accepts connections (`Task 4: test_reconcile_heals_stale_ips_and_deleted_vms`).

## File Structure

- `Cargo.toml`: package manifest, dependencies, single binary `pgvx`.
- `src/lib.rs`: crate root exporting all modules.
- `src/error.rs`: typed `PgvxError` enum via `thiserror`.
- `src/config.rs`: `PgvxConfig` with defaults and env/file loading.
- `src/backend/mod.rs`: `VmSize`, `VmState`, `VmInfo`, `PointInfo`, `ExecResult`, and `VirtaxBackend` async trait.
- `src/backend/mock.rs`: `MockVirtaxBackend` with deterministic call logs, simulated wake latency, and fault injection.
- `src/backend/live.rs`: `LiveVirtaxBackend` implementing `VirtaxBackend` via the `virtax` crates.io SDK.
- `src/pgwire/mod.rs`: `InitialPacket`, `StartupMessage`, packet parser/encoder, and branch extraction/stripping.
- `src/pgwire/proxy.rs`: `BranchResolver` trait and `PgProxy` wake-on-connect TCP proxy with single-flight locking.
- `src/store/mod.rs`: bundled SQLite schema (WAL), CRUD records, and `reconcile_with_backend`.
- `src/cluster/postgres.rs`: `postgresql.conf` renderer, orphan-backend SQL, resize `ALTER SYSTEM` + `pg_reload_conf()` SQL.
- `src/cluster/mod.rs`: `ClusterController` implementing branch/point lifecycle, idle reaper, and `BranchResolver`.
- `src/lab/explain.rs`: `ExplainMetrics` and `parse_explain_json`.
- `src/lab/mod.rs`: `MigrationLab` parallel `JoinSet` runner and table formatter.
- `src/bench/mod.rs`: `BenchSuite` covering the 4 live Virtax benchmarks.
- `src/api/mod.rs`: `MetricsRegistry` (Prometheus text output) and Axum HTTP router.
- `src/cli/mod.rs`: `clap` command definitions and handlers.
- `src/main.rs`: binary entrypoint wiring tracing, config, store, controller, proxy, and API.
- `scripts/verify-host.sh`: Linux KVM + kernel 6.17+ + Virtax connectivity preflight script.
- `scripts/demo-seed.sql`: reproducible seed dataset for benchmarks and the demo video.
- `README.md`: hackathon documentation (what it does, how to run it, what is new, benchmarks).
- `tests/`: focused integration tests per subsystem (`backend_mock_tests.rs`, `pgwire_codec_tests.rs`, `pgwire_proxy_tests.rs`, `store_tests.rs`, `cluster_tests.rs`, `lab_tests.rs`, `api_cli_tests.rs`, `live_virtax_tests.rs`).

---

### Task 1: Project Scaffold, Config, Error Types, and `VirtaxBackend` Trait + Mock

**Files:**
- Create: `Cargo.toml`
- Create: `src/lib.rs`
- Create: `src/error.rs`
- Create: `src/config.rs`
- Create: `src/backend/mod.rs`
- Create: `src/backend/mock.rs`
- Test: `tests/backend_mock_tests.rs`

**Interfaces:**
- Consumes: none.
- Produces:
  - `pub enum PgvxError` with variants `Config(String)`, `Backend(String)`, `WireProtocol(String)`, `BranchNotFound(String)`, `BranchAlreadyExists(String)`, `PointNotFound(String)`, `ResizeOutOfBounds { requested_vcpus: u32, requested_memory_mib: u32, max_vcpus: u32, max_memory_mib: u32 }`, `Timeout(String)`, `Store(#[from] rusqlite::Error)`, `Io(#[from] std::io::Error)`, `Sql(String)`, `Json(#[from] serde_json::Error)`.
  - `pub struct PgvxConfig` with defaults: `listen_addr: SocketAddr = "0.0.0.0:5432"`, `api_addr: SocketAddr = "127.0.0.1:7432"`, `db_path: PathBuf = "pgvx.db"`, `network_name: String = "pgvx-net"`, `postgres_image: String = "docker.io/library/postgres:17"`, `postgres_port: u16 = 5432`, `default_idle_timeout_secs: u64 = 300`, `default_size: VmSize` (`2 / 2048 / max 8 / 8192`), `startup_timeout_ms: u64 = 5000`, `max_startup_bytes: usize = 10_000`.
  - `pub struct VmSize { pub vcpus: u32, pub memory_mib: u32, pub max_vcpus: u32, pub max_memory_mib: u32 }`
  - `pub enum VmState { Running, Hibernated, Stopped }`
  - `pub struct VmInfo { pub id: String, pub name: String, pub private_ip: IpAddr, pub state: VmState, pub size: VmSize, pub memory_rss_mib: u64 }`
  - `pub struct PointInfo { pub id: String, pub name: String, pub source_vm_id: String, pub created_at: String }`
  - `pub struct ExecResult { pub exit_code: i32, pub stdout: String, pub stderr: String }`
  - `#[async_trait] pub trait VirtaxBackend: Send + Sync` with methods:
    - `async fn ensure_network(&self, name: &str) -> Result<String, PgvxError>;`
    - `async fn create_postgres_vm(&self, name: &str, network_id: &str, image: &str, size: VmSize, pg_conf: &str) -> Result<VmInfo, PgvxError>;`
    - `async fn capture_point(&self, vm_id: &str, name: &str) -> Result<PointInfo, PgvxError>;`
    - `async fn fork_from_point(&self, point_id: &str, name: &str, network_id: &str) -> Result<VmInfo, PgvxError>;`
    - `async fn hibernate_vm(&self, vm_id: &str) -> Result<(), PgvxError>;`
    - `async fn wake_vm(&self, vm_id: &str) -> Result<VmInfo, PgvxError>;`
    - `async fn resize_vm(&self, vm_id: &str, vcpus: u32, memory_mib: u32) -> Result<VmInfo, PgvxError>;`
    - `async fn exec_in_vm(&self, vm_id: &str, cmd: &[String]) -> Result<ExecResult, PgvxError>;`
    - `async fn get_vm(&self, vm_id: &str) -> Result<Option<VmInfo>, PgvxError>;`
    - `async fn list_vms(&self) -> Result<Vec<VmInfo>, PgvxError>;`
    - `async fn list_points(&self) -> Result<Vec<PointInfo>, PgvxError>;`
    - `async fn delete_vm(&self, vm_id: &str, remove_disks: bool) -> Result<(), PgvxError>;`
    - `async fn delete_point(&self, point_id: &str) -> Result<(), PgvxError>;`
  - `pub struct MockVirtaxBackend` with helpers `new()`, `with_wake_delay(Duration)`, `set_exec_handler(closure)`, `set_vm_ip(vm_id, IpAddr)`, `force_state(vm_id, VmState)`, `remove_vm_external(vm_id)`, `wake_count(vm_id) -> usize`, `exec_history() -> Vec<(String, Vec<String>)>`, `deleted_vms() -> Vec<String>`.

- [ ] **Step 1: Initialize `Cargo.toml` and stub `src/lib.rs` with required dependencies (defer `virtax` crate until Task 8)**
  Include `tokio` (`full`), `tokio-stream`, `tokio-postgres`, `rusqlite` (`bundled`), `axum`, `clap` (`derive`, `env`), `serde` (`derive`), `serde_json`, `thiserror`, `tracing`, `tracing-subscriber` (`env-filter`), `async-trait`, `uuid` (`v4`), `chrono` (`serde`). Set `edition = "2024"` and `rust-version = "1.100"`. Add empty module declarations in `src/lib.rs` for `error`, `config`, `backend`.

- [ ] **Step 2: Write failing tests in `tests/backend_mock_tests.rs`**
  ```rust
  #[tokio::test]
  async fn test_mock_vm_lifecycle_capture_fork_hibernate_wake_resize() {
      let backend = MockVirtaxBackend::new();
      let net = backend.ensure_network("pgvx-net").await.unwrap();
      let size = VmSize { vcpus: 2, memory_mib: 2048, max_vcpus: 8, max_memory_mib: 8192 };
      let vm = backend.create_postgres_vm("pg-main", &net, "docker.io/library/postgres:17", size.clone(), "").await.unwrap();
      assert_eq!(vm.state, VmState::Running);
      let pt = backend.capture_point(&vm.id, "pt-1").await.unwrap();
      let fork = backend.fork_from_point(&pt.id, "pg-dev", &net).await.unwrap();
      assert_ne!(fork.id, vm.id);
      assert_ne!(fork.private_ip, vm.private_ip);
      assert_eq!(fork.state, VmState::Running);
      backend.hibernate_vm(&fork.id).await.unwrap();
      assert_eq!(backend.get_vm(&fork.id).await.unwrap().unwrap().state, VmState::Hibernated);
      let woken = backend.wake_vm(&fork.id).await.unwrap();
      assert_eq!(woken.state, VmState::Running);
      assert_eq!(backend.wake_count(&fork.id), 1);
      let resized = backend.resize_vm(&fork.id, 4, 4096).await.unwrap();
      assert_eq!((resized.size.vcpus, resized.size.memory_mib), (4, 4096));
      let err = backend.resize_vm(&fork.id, 16, 4096).await.unwrap_err();
      assert!(matches!(err, PgvxError::ResizeOutOfBounds { .. }));
  }
  ```

- [ ] **Step 3: Run test to verify it fails**
  Run: `cargo test --test backend_mock_tests`
  Expected: FAIL (missing types and modules).

- [ ] **Step 4: Implement `src/error.rs`, `src/config.rs`, `src/backend/mod.rs`, and `src/backend/mock.rs`**
  Store mock state behind `Arc<Mutex<MockState>>` allocating unique sequential loopback/private IPs (`10.88.0.x`) per VM and tracking `wake_counts`, `exec_history`, and `deleted_vms`. Validate `resize_vm` against `max_vcpus` and `max_memory_mib`, returning `PgvxError::ResizeOutOfBounds` when exceeded.

- [ ] **Step 5: Run test to verify it passes**
  Run: `cargo test --test backend_mock_tests`
  Expected: PASS (1 passed).

- [ ] **Step 6: Commit**
  Run: `git add Cargo.toml Cargo.lock src/lib.rs src/error.rs src/config.rs src/backend/ tests/backend_mock_tests.rs && git commit -m "feat: scaffold pgvx crate, config, errors, and VirtaxBackend mock"`

---

### Task 2: Postgres Wire Protocol Codec (`pgwire`)

**Files:**
- Create: `src/pgwire/mod.rs`
- Modify: `src/lib.rs` (export `pub mod pgwire;`)
- Test: `tests/pgwire_codec_tests.rs`

**Interfaces:**
- Consumes: `PgvxError::WireProtocol`.
- Produces:
  - `pub const MAX_STARTUP_BYTES: usize = 10_000;`
  - `pub const PROTOCOL_VERSION_3: u32 = 196_608;` (`3 << 16`)
  - `pub const SSL_REQUEST_CODE: u32 = 80_877_103;`
  - `pub const CANCEL_REQUEST_CODE: u32 = 80_877_102;`
  - `pub struct StartupMessage { pub protocol_version: u32, pub params: Vec<(String, String)> }`
  - `pub enum InitialPacket { SslRequest, CancelRequest { pid: i32, secret: i32 }, Startup(StartupMessage) }`
  - `pub fn parse_initial_packet(buf: &[u8]) -> Result<InitialPacket, PgvxError>`
  - `pub fn extract_and_strip_branch(msg: &StartupMessage) -> (String, StartupMessage)`
  - `pub fn encode_startup_message(msg: &StartupMessage) -> Vec<u8>`

- [ ] **Step 1: Write failing tests in `tests/pgwire_codec_tests.rs`**
  Include:
  - `test_parse_ssl_request` (8 bytes: length `8`, code `80877103` -> `InitialPacket::SslRequest`).
  - `test_parse_cancel_request` (16 bytes: length `16`, code `80877102`, pid `42`, secret `99` -> `InitialPacket::CancelRequest { pid: 42, secret: 99 }`).
  - `test_extract_branch_from_user_dot_notation` (`user = "postgres.feat-idx"` -> branch `"feat-idx"`, rewritten `user = "postgres"`).
  - `test_extract_branch_from_options_and_default_main` (`options = "-c branch=exp1 -c work_mem=64MB"` -> branch `"exp1"`, rewritten `options = "-c work_mem=64MB"`; plain `user = "postgres"` -> branch `"main"`).
  - `test_encode_roundtrip_startup_message`.
  - `test_malformed_and_oversized_startup_packets_rejected` (Review Focus #2): assert `Err(PgvxError::WireProtocol(_))` for empty slice, length `< 8`, length `> MAX_STARTUP_BYTES`, declared length `!= buf.len()`, missing trailing null terminator, odd number of key/value strings, wrong `CancelRequest` length (e.g. 12 bytes), and unknown protocol code.

- [ ] **Step 2: Run test to verify it fails**
  Run: `cargo test --test pgwire_codec_tests`
  Expected: FAIL (`pgwire` module missing).

- [ ] **Step 3: Implement `src/pgwire/mod.rs`**
  Parse strictly without panics or unchecked slice indexing. For `extract_and_strip_branch`, check `user` containing `.` first (`user.<branch>`), then check `-c branch=<name>` or `--branch=<name>` inside `options`, otherwise default to `"main"`. Strip the branch token so backend Postgres sees valid role names and options. Keep the codec pure (do not reject branch characters here); `ClusterController` validates branch names against `[a-zA-Z0-9_-]{1,63}`.

- [ ] **Step 4: Run test to verify it passes**
  Run: `cargo test --test pgwire_codec_tests`
  Expected: PASS (6 passed).

- [ ] **Step 5: Commit**
  Run: `git add src/lib.rs src/pgwire/mod.rs tests/pgwire_codec_tests.rs && git commit -m "feat: add bounds-checked Postgres initial packet codec and branch routing"`

---

### Task 3: Wake-on-Connect TCP Proxy (`pgwire::proxy`)

**Files:**
- Create: `src/pgwire/proxy.rs`
- Modify: `src/pgwire/mod.rs` (export `pub mod proxy;`)
- Test: `tests/pgwire_proxy_tests.rs`

**Interfaces:**
- Consumes: `InitialPacket`, `parse_initial_packet`, `extract_and_strip_branch`, `encode_startup_message`, `MAX_STARTUP_BYTES`, `PgvxError`.
- Produces:
  - `#[async_trait] pub trait BranchResolver: Send + Sync`
    - `async fn resolve_and_wake(&self, branch: &str) -> Result<SocketAddr, PgvxError>;`
    - `fn record_activity(&self, branch: &str, active_conns: usize);`
  - `pub struct ProxyStats` (atomic counters: `active_connections`, `total_connections`, `wake_events`, `rejected_packets`, `proxy_errors`).
  - `pub struct PgProxy`
    - `pub fn new(listen_addr: SocketAddr, resolver: Arc<dyn BranchResolver>, startup_timeout: Duration, stats: Arc<ProxyStats>) -> Self`
    - `pub async fn serve_with_listener(&self, listener: TcpListener, shutdown: tokio::sync::watch::Receiver<bool>) -> Result<(), PgvxError>`
    - `pub async fn serve(&self, shutdown: tokio::sync::watch::Receiver<bool>) -> Result<(), PgvxError>`

- [ ] **Step 1: Write failing tests in `tests/pgwire_proxy_tests.rs`**
  - `test_ssl_request_denied_then_startup_forwarded_with_stripped_branch`: bind a fake Postgres TCP backend that asserts it receives `user = "postgres"` (not `"postgres.dev"`) and echoes bytes back; connect through `PgProxy`, send `SSLRequest`, assert single byte `b'N'` reply, send `StartupMessage`, verify bidirectional echo and `stats.active_connections` returns to `0` after client closes.
  - `test_concurrent_connections_coalesce_single_wake` (Review Focus #1): create a test `BranchResolver` that sleeps `80 ms` on wake and increments an `AtomicUsize`; spawn 10 concurrent TCP clients targeting branch `"sleepy"` simultaneously; assert all 10 receive backend echo AND the resolver's `wake_calls == 1`.
  - `test_startup_timeout_drops_stalled_client`: open TCP connection, send 2 bytes, wait past `startup_timeout = 150ms`, assert proxy closes socket and increments `stats.rejected_packets`.

- [ ] **Step 2: Run test to verify it fails**
  Run: `cargo test --test pgwire_proxy_tests`
  Expected: FAIL (`pgwire::proxy` missing).

- [ ] **Step 3: Implement `src/pgwire/proxy.rs`**
  Maintain a per-branch single-flight map (`tokio::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<Option<SocketAddr>>>>>`) so concurrent clients hitting a hibernated branch serialize on the same flight lock: the first caller executes `resolver.resolve_and_wake(branch)` and stores `Ok(addr)`, waiting callers in the same flight reuse that address without firing another wake RPC, and the flight entry is removed when resolved (or on error, so retries work). Follow resolution with a backend TCP dial retry loop (`50 ms` backoff up to `10 s`). Use an RAII guard struct to decrement `active_conns` per branch and call `resolver.record_activity(branch, new_count)` even when `copy_bidirectional` errors or panics. Respond to `CancelRequest` by closing cleanly, and enforce `MAX_STARTUP_BYTES` before allocating the packet buffer.

- [ ] **Step 4: Run test to verify it passes**
  Run: `cargo test --test pgwire_proxy_tests`
  Expected: PASS (3 passed).

- [ ] **Step 5: Commit**
  Run: `git add src/pgwire/mod.rs src/pgwire/proxy.rs tests/pgwire_proxy_tests.rs && git commit -m "feat: add wake-on-connect Postgres TCP proxy with single-flight coalescing"`

---

### Task 4: SQLite Metadata Store and Startup Virtax Reconciliation (`store`)

**Files:**
- Create: `src/store/mod.rs`
- Modify: `src/lib.rs` (export `pub mod store;`)
- Test: `tests/store_tests.rs`

**Interfaces:**
- Consumes: `VirtaxBackend`, `VmInfo`, `VmState`, `VmSize`, `PointInfo`, `PgvxError`.
- Produces:
  - `pub struct BranchRecord { pub name: String, pub vm_id: String, pub parent_branch: Option<String>, pub parent_point_id: Option<String>, pub private_ip: String, pub state: VmState, pub size: VmSize, pub idle_timeout_secs: u64, pub last_active_at: String, pub created_at: String }`
  - `pub struct PointRecord { pub id: String, pub name: String, pub branch_name: String, pub source_vm_id: String, pub created_at: String }`
  - `pub struct LabRunRecord { pub id: String, pub source_branch: String, pub point_id: String, pub workload_sql: String, pub created_at: String }`
  - `pub struct LabVariantRecord { pub run_id: String, pub name: String, pub migration_sql: String, pub ddl_ms: Option<f64>, pub query_ms: Option<f64>, pub shared_blks_hit: Option<i64>, pub shared_blks_read: Option<i64>, pub ram_delta_mib: Option<i64>, pub error: Option<String> }`
  - `pub struct ReconcileReport { pub updated_ips: usize, pub updated_states: usize, pub pruned_branches: usize }`
  - `pub struct Store` (thread-safe via `Arc<std::sync::Mutex<Connection>>`) with: `open(path: &Path)`, `open_in_memory()`, `upsert_branch`, `get_branch`, `list_branches`, `delete_branch`, `touch_branch_activity`, `update_branch_runtime`, `insert_point`, `get_point`, `list_points`, `delete_point`, `insert_lab_run`, `insert_lab_variant`, `list_lab_runs`, `reconcile_with_backend(&self, backend: &dyn VirtaxBackend) -> Result<ReconcileReport, PgvxError>`.

- [ ] **Step 1: Write failing tests in `tests/store_tests.rs`**
  - `test_store_branch_point_lab_crud_roundtrip`: insert branch, point, lab run, and variant; read back and verify all fields match.
  - `test_reconcile_heals_stale_ips_and_deleted_vms` (Review Focus #5): seed `main`, `dev`, and `gone` in SQLite; mutate `MockVirtaxBackend` so `main` has a new IP, `dev` is `Hibernated`, and `gone` was deleted externally; run `reconcile_with_backend`; assert `ReconcileReport { updated_ips: 1, updated_states: 1, pruned_branches: 1 }`, `main` reflects the new IP, `dev` reflects `Hibernated`, and `gone` is absent.

- [ ] **Step 2: Run test to verify it fails**
  Run: `cargo test --test store_tests`
  Expected: FAIL (`store` module missing).

- [ ] **Step 3: Implement `src/store/mod.rs`**
  Enable `PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON;`. Store `VmState` as lowercase string (`running`, `hibernated`, `stopped`). In `reconcile_with_backend`, fetch `backend.list_vms().await?` once, index by `vm.id`, prune branches whose `vm_id` is absent, and update `private_ip`, `state`, and `size` where changed.

- [ ] **Step 4: Run test to verify it passes**
  Run: `cargo test --test store_tests`
  Expected: PASS (2 passed).

- [ ] **Step 5: Commit**
  Run: `git add src/lib.rs src/store/mod.rs tests/store_tests.rs && git commit -m "feat: add WAL SQLite store and startup Virtax reconciliation"`

---

### Task 5: Postgres Tuning, Orphan-Backend Cleanup, and Cluster Controller (`cluster`)

**Files:**
- Create: `src/cluster/postgres.rs`
- Create: `src/cluster/mod.rs`
- Modify: `src/lib.rs` (export `pub mod cluster;`)
- Test: `tests/cluster_tests.rs`

**Interfaces:**
- Consumes: `PgvxConfig`, `VirtaxBackend`, `Store`, `BranchResolver`, `VmSize`, `VmState`, `PgvxError`.
- Produces:
  - `pub fn render_postgresql_conf(size: &VmSize) -> String`
  - `pub fn sql_terminate_orphaned_backends() -> &'static str`
  - `pub fn sql_reload_for_size(vcpus: u32, memory_mib: u32) -> String`
  - `pub struct ClusterController` with:
    - `pub fn new(config: PgvxConfig, backend: Arc<dyn VirtaxBackend>, store: Store) -> Self`
    - `pub async fn init_cluster(&self) -> Result<BranchRecord, PgvxError>`
    - `pub async fn create_branch(&self, name: &str, from_branch: &str, idle_timeout_secs: Option<u64>) -> Result<BranchRecord, PgvxError>`
    - `pub async fn delete_branch(&self, name: &str) -> Result<(), PgvxError>`
    - `pub async fn capture_point(&self, branch: &str, point_name: &str) -> Result<PointRecord, PgvxError>`
    - `pub async fn rollback_branch(&self, branch: &str, point_id: &str) -> Result<BranchRecord, PgvxError>`
    - `pub async fn hibernate_branch(&self, branch: &str) -> Result<(), PgvxError>`
    - `pub async fn wake_branch(&self, branch: &str) -> Result<BranchRecord, PgvxError>`
    - `pub async fn resize_branch(&self, branch: &str, vcpus: u32, memory_mib: u32) -> Result<BranchRecord, PgvxError>`
    - `pub async fn run_idle_reaper_tick(&self, now: chrono::DateTime<chrono::Utc>) -> Result<Vec<String>, PgvxError>`
    - `impl BranchResolver for ClusterController`

- [ ] **Step 1: Write failing tests in `tests/cluster_tests.rs`**
  - `test_render_postgresql_conf_sets_keepalives_and_memory`: assert `tcp_keepalives_idle = 5`, `tcp_keepalives_interval = 2`, `tcp_keepalives_count = 2`, `shared_preload_libraries = 'pg_stat_statements'`, `listen_addresses = '*'`, `shared_buffers = '512MB'` (25% of 2048 MiB), `effective_cache_size = '1536MB'` (75% of 2048 MiB).
  - `test_create_branch_runs_orphan_backend_cleanup_after_fork`: create `main`, branch `feat` from `main`, inspect `mock.exec_history()` for `feat.vm_id`, assert `sql_terminate_orphaned_backends()` ran containing `pg_terminate_backend`.
  - `test_resize_rejects_above_max_size_without_reloading_postgres` (Review Focus #4): create `main` with `max_vcpus: 8, max_memory_mib: 8192`; call `resize_branch("main", 12, 4096)`; assert `Err(PgvxError::ResizeOutOfBounds { .. })` and assert zero `ALTER SYSTEM` or `pg_reload_conf` entries in `mock.exec_history()`.
  - `test_resize_within_bounds_reloads_postgres_settings`: call `resize_branch("main", 4, 4096)`, assert `ALTER SYSTEM` updated `effective_cache_size`, `work_mem`, `max_parallel_workers`, `max_parallel_workers_per_gather`, and executed `SELECT pg_reload_conf();`.
  - `test_idle_reaper_hibernates_only_idle_branches_past_ttl`: set branch `a` idle past TTL with 0 active conns and branch `b` with 1 active conn; run tick; assert only `["a"]` hibernated.
  - `test_rollback_branch_replaces_vm_from_point_and_cleans_orphans`.

- [ ] **Step 2: Run test to verify it fails**
  Run: `cargo test --test cluster_tests`
  Expected: FAIL (`cluster` module missing).

- [ ] **Step 3: Implement `src/cluster/postgres.rs` and `src/cluster/mod.rs`**
  Keep `sql_terminate_orphaned_backends()` terminating every `client backend` with `pid <> pg_backend_pid()` and `client_addr IS NOT NULL` (leaving background writer, checkpointer, autovacuum, and the local cleanup session untouched). In `resize_branch`, check `vcpus > branch.size.max_vcpus || memory_mib > branch.size.max_memory_mib` before calling `backend.resize_vm`. Track active connection counts in `Arc<Mutex<HashMap<String, usize>>>` inside `ClusterController` so `record_activity` updates both memory and `store.touch_branch_activity`.

- [ ] **Step 4: Run test to verify it passes**
  Run: `cargo test --test cluster_tests`
  Expected: PASS (6 passed).

- [ ] **Step 5: Commit**
  Run: `git add src/lib.rs src/cluster/ tests/cluster_tests.rs && git commit -m "feat: add Postgres tuning, fork orphan cleanup, and ClusterController"`

---

### Task 6: Speculative Migration Lab (`lab`) and `EXPLAIN (ANALYZE, BUFFERS)` Parser

**Files:**
- Create: `src/lab/explain.rs`
- Create: `src/lab/mod.rs`
- Modify: `src/lib.rs` (export `pub mod lab;`)
- Test: `tests/lab_tests.rs`

**Interfaces:**
- Consumes: `VirtaxBackend`, `Store`, `ClusterController`, `PgvxError`.
- Produces:
  - `pub struct ExplainMetrics { pub planning_time_ms: f64, pub execution_time_ms: f64, pub shared_blks_hit: i64, pub shared_blks_read: i64, pub cache_hit_ratio: f64 }`
  - `pub fn parse_explain_json(raw: &str) -> Result<ExplainMetrics, PgvxError>`
  - `pub struct VariantSpec { pub name: String, pub migration_sql: String }`
  - `pub struct LabSpec { pub source_branch: String, pub point_id: Option<String>, pub variants: Vec<VariantSpec>, pub workload_sql: String, pub keep_vms: bool }`
  - `pub struct VariantResult { pub name: String, pub vm_id: String, pub ddl_ms: Option<f64>, pub explain: Option<ExplainMetrics>, pub ram_delta_mib: Option<i64>, pub error: Option<String> }`
  - `pub struct LabRunReport { pub run_id: String, pub source_branch: String, pub point_id: String, pub total_wall_ms: f64, pub variants: Vec<VariantResult> }`
  - `pub struct MigrationLab` with `new(controller, backend, store, network_id)` and `async fn run(&self, spec: LabSpec) -> Result<LabRunReport, PgvxError>`.
  - `pub fn format_lab_table(report: &LabRunReport) -> String`

- [ ] **Step 1: Write failing tests in `tests/lab_tests.rs`**
  - `test_parse_explain_json_sums_hit_and_read_ratio`: feed realistic Postgres `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` array JSON with `Shared Hit Blocks: 980`, `Shared Read Blocks: 20`, `Planning Time: 0.4`, `Execution Time: 3.2`; assert `cache_hit_ratio` is `0.98` (within `1e-6`), `shared_blks_hit == 980`, `shared_blks_read == 20`.
  - `test_lab_runs_variants_in_parallel_and_persists_report`: configure `MockVirtaxBackend` exec handler to return valid EXPLAIN JSON; run 3 variants with `keep_vms: false`; assert `report.variants.len() == 3`, all 3 variants have `error.is_none()`, all 3 temp VMs are recorded in `mock.deleted_vms()`, and `store.list_lab_runs()` has 1 run with 3 variant rows.
  - `test_lab_cleans_up_all_variant_vms_on_migration_error` (Review Focus #3): make variant `"bad-ddl"` return `exit_code: 1, stderr: "syntax error"`; run 2 variants (`"good"`, `"bad-ddl"`) with `keep_vms: false`; assert `"good"` succeeds, `"bad-ddl"` carries `error: Some(...)`, and BOTH variant VMs are deleted (`mock.deleted_vms().len() == 2`).

- [ ] **Step 2: Run test to verify it fails**
  Run: `cargo test --test lab_tests`
  Expected: FAIL (`lab` module missing).

- [ ] **Step 3: Implement `src/lab/explain.rs` and `src/lab/mod.rs`**
  Run `fork_from_point`, orphan-backend cleanup, migration SQL (`psql` via `exec_in_vm`), and `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) <workload_sql>` inside a `tokio::task::JoinSet` so all variants race concurrently. Ensure each spawned task always runs `backend.delete_vm(&vm.id, true)` when `!spec.keep_vms`, even if migration SQL or EXPLAIN fails, and compute `ram_delta_mib` from `vm.memory_rss_mib` delta if available. Persist the run and variant rows to `Store`.

- [ ] **Step 4: Run test to verify it passes**
  Run: `cargo test --test lab_tests`
  Expected: PASS (3 passed).

- [ ] **Step 5: Commit**
  Run: `git add src/lib.rs src/lab/ tests/lab_tests.rs && git commit -m "feat: add parallel Speculative Migration Lab and EXPLAIN JSON parser"`

---

### Task 7: Benchmark Suite (`bench`), Control HTTP API & Prometheus `/metrics` (`api`), and CLI (`cli` + `main.rs`)

**Files:**
- Create: `src/bench/mod.rs`
- Create: `src/api/mod.rs`
- Create: `src/cli/mod.rs`
- Create: `src/main.rs`
- Modify: `src/lib.rs` (export `pub mod bench; pub mod api; pub mod cli;`)
- Test: `tests/api_cli_tests.rs`

**Interfaces:**
- Consumes: `PgvxConfig`, `ClusterController`, `MigrationLab`, `ProxyStats`, `Store`, `VirtaxBackend`, `parse_explain_json`, `PgvxError`.
- Produces:
  - `pub struct BenchReport { pub warm_vs_cold: WarmVsColdResult, pub fanout: FanoutResult, pub wake: WakeResult, pub resize: ResizeResult }`
  - `pub struct BenchSuite` with `run_all(&self, source_branch: &str, fanout_n: usize, workload_sql: &str) -> Result<BenchReport, PgvxError>` and `format_bench_markdown(report: &BenchReport) -> String`.
  - `pub fn build_router(state: AppState) -> axum::Router` serving:
    - `GET /health` -> `200 OK {"status":"ok"}`
    - `GET /metrics` -> Prometheus text exposition (`pgvx_active_connections`, `pgvx_total_connections`, `pgvx_wake_events_total`, `pgvx_rejected_packets_total`, `pgvx_branches_total{state=...}`)
    - `GET /v1/branches`, `POST /v1/branches`, `DELETE /v1/branches/{name}`, `POST /v1/branches/{name}/hibernate`, `POST /v1/branches/{name}/wake`, `POST /v1/branches/{name}/resize`
    - `GET /v1/points`, `POST /v1/points`, `POST /v1/branches/{name}/rollback`
    - `POST /v1/lab/run`
  - `pub enum Command { Init, Daemon, Branch(BranchCmd), Point(PointCmd), Lab(LabCmd), Bench(BenchCmd) }` via `clap::Parser`.

- [ ] **Step 1: Write failing tests in `tests/api_cli_tests.rs`**
  - `test_api_health_metrics_and_branch_routes`: bind `build_router` on an ephemeral localhost port (`127.0.0.1:0`) and send HTTP/1.1 requests over `tokio::net::TcpStream` (zero extra test dependencies); assert `GET /health` returns `200`, `POST /v1/branches` creates a branch, `GET /v1/branches` lists it, `GET /metrics` contains `pgvx_branches_total` and `pgvx_wake_events_total`, and `POST /v1/branches/main/resize` over max returns `400`.
  - `test_cli_parses_lab_and_bench_subcommands`: verify `Cli::try_parse_from` parses `pgvx init`, `pgvx daemon`, `pgvx branch fork feat --from main`, `pgvx branch resize main --vcpus 4 --memory-mib 4096`, `pgvx lab run --source main --variant idx1="CREATE INDEX ..." --workload "SELECT 1"`, and `pgvx bench --fanout 10`.
  - `test_bench_suite_produces_markdown_report_on_mock`.

- [ ] **Step 2: Run test to verify it fails**
  Run: `cargo test --test api_cli_tests`
  Expected: FAIL (`bench`, `api`, `cli` modules missing).

- [ ] **Step 3: Implement `src/bench/mod.rs`, `src/api/mod.rs`, `src/cli/mod.rs`, and `src/main.rs`**
  In `src/main.rs`, `daemon` reconciles SQLite with the backend before binding the proxy listener (`reconcile_with_backend`), starts the idle reaper interval task (`10 s`), binds the Axum server on `config.api_addr`, binds `PgProxy` on `config.listen_addr`, and shuts down cleanly on `Ctrl-C`. For `CLI` client subcommands (`branch`, `point`, `lab`, `bench`), support running directly against `VIRTAX_API` + `pgvx.db` when the daemon is not running, or posting to `http://127.0.0.1:7432` when `--api` is passed.

- [ ] **Step 4: Run full local test suite to verify pass**
  Run: `cargo test`
  Expected: PASS (all unit and mock integration tests green on macOS).

- [ ] **Step 5: Commit**
  Run: `git add src/lib.rs src/bench/ src/api/ src/cli/ src/main.rs tests/api_cli_tests.rs && git commit -m "feat: add benchmark suite, Axum control API, Prometheus metrics, and CLI"`

---

### Task 8: Live `virtax` SDK Adapter (`backend::live`), Preflight Scripts, Live Tests, and Hackathon README

**Files:**
- Modify: `Cargo.toml` (add `virtax` dependency)
- Create: `src/backend/live.rs`
- Modify: `src/backend/mod.rs` (export `pub mod live;`)
- Modify: `src/main.rs` (wire `LiveVirtaxBackend` when `VIRTAX_API` is set)
- Create: `scripts/verify-host.sh`
- Create: `scripts/demo-seed.sql`
- Create: `tests/live_virtax_tests.rs`
- Create: `README.md`

**Interfaces:**
- Consumes: `virtax::Client` (crates.io), `VirtaxBackend` trait, `PgvxConfig`, `PgvxError`.
- Produces:
  - `pub struct LiveVirtaxBackend` with `pub async fn from_env() -> Result<Self, PgvxError>` implementing `VirtaxBackend`.
  - Executable preflight script `scripts/verify-host.sh` validating `uname -m`, `/dev/kvm`, Linux kernel `>= 6.17`, `systemd`, `glibc >= 2.34`, and optional `VIRTAX_API` reachability.
  - Seed script `scripts/demo-seed.sql` creating a realistic `orders` + `events` schema (1M rows) for measurable buffer-pool hit differences and index migration races.
  - `#[ignore]` integration test suite `tests/live_virtax_tests.rs` gated on `VIRTAX_LIVE_TEST=1`.

- [ ] **Step 1: Add the `virtax` crate and inspect its exact public API**
  Run: `cargo add virtax`
  Inspect the installed crate source in Cargo's registry cache (exact method signatures for `machines()`, `machine()`, `disks()`, `networks()`, `points()`, `MachineHandle::fs`, `exec`, `capture`, `hibernate`, `wake`, `resize`, and starting a machine from a `Point`). Do not guess method names.

- [ ] **Step 2: Write `src/backend/live.rs` implementing `VirtaxBackend` for `LiveVirtaxBackend`**
  Configure `docker.io/library/postgres:17` via `MachineHandle::fs` writing the tuned `postgresql.conf` produced by `render_postgresql_conf`. Attach the machine to the managed private network (`ensure_network`) and map `virtax::Error` to `PgvxError::Backend(err.to_string())`. Wire `LiveVirtaxBackend::from_env()` in `src/main.rs` (printing a clear error if `VIRTAX_API` or `VIRTAX_API_KEY` is missing).

- [ ] **Step 3: Create `scripts/verify-host.sh`, `scripts/demo-seed.sql`, `tests/live_virtax_tests.rs`, and `README.md`**
  - `scripts/verify-host.sh`: `chmod +x`, non-destructive checks, exits non-zero with exact remediation hint if kernel `< 6.17` or `/dev/kvm` is missing.
  - `scripts/demo-seed.sql`: deterministic dataset with `pg_stat_statements` enabled and a warm-cache query suitable for `pgvx lab run`.
  - `tests/live_virtax_tests.rs`: `#[ignore]` tests verifying live `init_cluster`, warm `Point` fork with orphan-backend cleanup, `hibernate`/`wake` through `PgProxy`, live `resize` + `pg_reload_conf()`, and `MigrationLab` parallel run + cleanup.
  - `README.md`: hackathon-compliant documentation covering (1) what `pgvx` does, (2) how it uses Virtax under the hood (CoW `Point`s, eBPF private network, hibernate/wake, live `resize`, `MachineHandle::fs`), (3) how to run it on a single Linux KVM server, (4) what is new (built during the Virtax Holiday Hackathon, 22 Dec 2026 to 2 Jan 2027), and (5) exact `pgvx bench` commands and placeholder-free results section (populate with real output after the live server run).

- [ ] **Step 4: Verify local compilation and non-ignored test suite**
  Run: `cargo check --all-targets && cargo test`
  Expected: PASS with zero compiler errors and all local tests passing.

- [ ] **Step 5: Run live verification on the rented Linux KVM kernel 6.17+ Virtax server**
  Run on the server:
  - `./scripts/verify-host.sh`
  - `VIRTAX_LIVE_TEST=1 cargo test --test live_virtax_tests -- --ignored --nocapture`
  - `pgvx bench --fanout 10`
  Record exact captured numbers in `README.md` before recording the <= 3 minute demo video and submitting at `https://virtax.dev/hackathon/submit/`.

- [ ] **Step 6: Commit**
  Run: `git add Cargo.toml Cargo.lock src/backend/mod.rs src/backend/live.rs src/main.rs scripts/ tests/live_virtax_tests.rs README.md && git commit -m "feat: add live Virtax SDK backend, host preflight, live tests, and README"`
