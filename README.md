# pgvx

`pgvx` is a serverless PostgreSQL branching control plane built on Virtax microVMs. It runs each Postgres branch as its own isolated OCI microVM, puts a single wake-on-connect TCP proxy in front of them, hibernates idle branches, resizes running instances without a restart, and runs parallel migration experiments against a single snapshot point.

## What Was Built (Virtax Holiday Hackathon)

`pgvx` was built during the Virtax Holiday Hackathon (22 Dec 2026 to 2 Jan 2027). Everything in this repository is new work for the hackathon:

- `src/pgwire/`: bounds-checked Postgres initial packet parser (`SSLRequest`, `CancelRequest`, `StartupMessage`), branch extraction from `user.<branch>` or `options` (`-c branch=<name>` / `--branch=<name>`), and an async TCP proxy (`PgProxy`) with single-flight wake coalescing.
- `src/store/`: WAL-mode SQLite metadata store for branches, points, and migration lab history, plus startup reconciliation against live Virtax VM state.
- `src/cluster/`: `ClusterController` managing init, fork, point capture, rollback, hibernate, wake, live resize, idle reaping, and `postgresql.conf` rendering.
- `src/lab/`: parallel `MigrationLab` fanning competing DDL migrations out across warm forks of one `Point` and parsing `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` metrics.
- `src/bench/`: `BenchSuite` measuring warm fork vs cold boot, concurrent fan-out, hibernate/wake, and live resize.
- `src/api/` and `src/cli/`: Axum HTTP control API (`/health`, `/metrics`, `/v1/branches`, `/v1/points`, `/v1/lab/run`), Prometheus exposition output, and the `pgvx` CLI.
- `src/backend/live.rs`: live adapter built on the `virtax` v0.1.25 crates.io SDK.
- `scripts/`: non-destructive host preflight (`scripts/verify-host.sh`) and deterministic 1M-row Postgres seed (`scripts/demo-seed.sql`).

## How `pgvx` Uses Virtax Under the Hood

- **Private networking (`client.networks()`):** `ensure_network` reuses or creates one managed Virtax eBPF private network (`pgvx-net` by default). Each branch microVM attaches its `main` interface to that network and receives a private IPv4 address used by `PgProxy`.
- **OCI microVM bootstrap (`disks().from_image`, `machines().create_oci`, `MachineHandle::fs`):** `create_postgres_vm` builds a boot disk from `docker.io/library/postgres:17`, starts the VM with `Size::new(...).most(...)` so live resize stays bounded, and uses `MachineHandle::fs().user("0").write(...)` to write `/etc/postgresql/pgvx.conf` (short TCP keepalives, `pg_stat_statements`, memory settings, and `max_worker_processes` sized for `max_vcpus.max(vcpus).max(8)`) plus `/docker-entrypoint-initdb.d/00-pgvx.sh`. The bootstrap command waits for both files, executes `docker-entrypoint.sh postgres`, and `pgvx` waits until `pg_isready -h 127.0.0.1 -p 5432 -U postgres` exits `0`.
- **Warm copy-on-write `Point`s (`MachineHandle::capture`, `PointHandle::boot_disk`, `machines().create_from_point`):** Forking and rollback capture or reuse a ready `Point`, copy its boot disk, and start a new microVM on the same private network. Right after booting from a warm RAM snapshot, `pgvx` executes `pg_terminate_backend` over `MachineHandle::exec` against inherited TCP client backends (`backend_type = 'client backend' AND pid <> pg_backend_pid() AND client_addr IS NOT NULL`) so forked branches do not inherit the parent's dead sockets.
- **Hibernate and wake (`MachineHandle::hibernate`, `MachineHandle::wake`):** The idle reaper hibernates running branches past `idle_timeout_secs` when active connection count is zero. When a client connects through `PgProxy`, concurrent connections for the same branch coalesce onto a single `wake` call before forwarding the stripped `StartupMessage`.
- **Live resize (`MachineHandle::resize` + `pg_reload_conf()`):** Running branches resize CPU and memory in place (Virtax requires memory updates in 128 MiB steps from initial size, within `max_vcpus` and `max_memory_mib`). `pgvx` then runs `ALTER SYSTEM` statements plus `SELECT pg_reload_conf();` over `MachineHandle::exec` without restarting Postgres.
- **Memory reporting note (`virtax` v0.1.25):** The `virtax` v0.1.25 `Machine` type does not expose per-VM host RSS; Virtax reports whole-worker `memory_in_use` and cluster-level `memory_used`. Accordingly, `LiveVirtaxBackend` populates `VmInfo::memory_rss_mib` with `0` rather than conflating configured guest memory with host RSS. Check worker or cluster totals via Virtax directly when profiling host RAM savings.

## Running Locally (Mock Mode)

To smoke-test the CLI, proxy, API, and migration lab without a Linux KVM host, pass `--mock` or set `PGVX_MOCK=1`:

```sh
cargo test
cargo run -- --mock init
cargo run -- --mock branch list
```

## Running on a Single Linux KVM Server (Kernel 6.17+)

### Prerequisites

- `x86_64` or `aarch64` Linux host
- Linux kernel `>= 6.17`
- `/dev/kvm` readable and writable
- `systemd` active as PID 1
- `glibc >= 2.34`
- Rust `1.100+`
- A running Virtax control API reachable at `VIRTAX_API` with a valid `VIRTAX_API_KEY`

### Environment Variables

| Variable | Required | Default | Purpose |
| --- | --- | --- | --- |
| `VIRTAX_API` | Live mode | none | Virtax control API endpoint (for example `https://api.example.com` or node IP) |
| `VIRTAX_API_KEY` | Live mode | none | Virtax API key secret |
| `PGVX_POSTGRES_PASSWORD` | No | `postgres` | Password passed to `POSTGRES_PASSWORD` for new Postgres microVMs |
| `PGVX_LISTEN_ADDR` | No | `0.0.0.0:5432` | Postgres TCP proxy listen address |
| `PGVX_API_ADDR` | No | `127.0.0.1:7432` | Axum HTTP control API listen address |
| `PGVX_API` | No | none | Optional running daemon control API base URL (for example `http://127.0.0.1:7432`) |
| `PGVX_DB` | No | `pgvx.db` | Path to the WAL-mode SQLite metadata store |
| `PGVX_NETWORK` | No | `pgvx-net` | Managed Virtax private network name |
| `PGVX_IMAGE` | No | `docker.io/library/postgres:17` | OCI image used for Postgres boot disks |
| `PGVX_MOCK` | No | `false` | Set to `1` or `true` to use the in-memory mock backend |

### Step 1: Preflight Check

```sh
export VIRTAX_API="https://api.example.com"
export VIRTAX_API_KEY="your-virtax-api-key"
./scripts/verify-host.sh
```

`scripts/verify-host.sh` checks architecture, Linux kernel `>= 6.17`, `/dev/kvm`, `systemd`, `glibc >= 2.34`, and optional TCP reachability to `VIRTAX_API`. It exits non-zero with remediation hints if any required check fails.

### Step 2: Initialize and Run the Daemon

```sh
cargo build --release
./target/release/pgvx init
./target/release/pgvx daemon
```

### Step 3: Seed the 1M-Row Demo Dataset

Point `psql` at the `main` branch through the proxy (replace `<password>` with your `PGVX_POSTGRES_PASSWORD`):

```sh
psql "host=127.0.0.1 port=5432 user=postgres password=<password> dbname=postgres options='-c branch=main'" \
  -f scripts/demo-seed.sql
```

### Step 4: Branch, Resize, Hibernate, and Run a Migration Lab

```sh
# Fork a warm branch from main
pgvx --api http://127.0.0.1:7432 branch fork feat-idx --from main

# Connect to a specific branch through the single proxy port
psql "host=127.0.0.1 port=5432 user=postgres password=<password> dbname=postgres options='-c branch=feat-idx'"

# Capture a point, resize live, or hibernate
pgvx --api http://127.0.0.1:7432 point capture --branch main pre-migration
pgvx --api http://127.0.0.1:7432 branch resize main --vcpus 4 --memory-mib 4096
pgvx --api http://127.0.0.1:7432 branch hibernate feat-idx

# Run competing index migrations in parallel from one snapshot point
pgvx --api http://127.0.0.1:7432 lab run \
  --source main \
  --variant no_index="" \
  --variant btree="CREATE INDEX idx_orders_status_cust ON orders (status, customer_id); CREATE INDEX idx_events_order_id ON events (order_id);" \
  --variant partial="CREATE INDEX idx_orders_pending_cust ON orders (customer_id) WHERE status = 'pending'; CREATE INDEX idx_events_order_id ON events (order_id);" \
  --workload "SELECT o.status, count(*), sum(o.amount_cents) FROM orders o JOIN events e ON e.order_id = o.id WHERE o.status = 'pending' AND o.customer_id BETWEEN 1000 AND 2000 GROUP BY o.status"
```

### Step 5: Live Integration Tests

```sh
VIRTAX_LIVE_TEST=1 cargo test --test live_virtax_tests -- --ignored --nocapture
```

## Benchmarks

Run the benchmark suite directly against the backend (omit `--api`):

```sh
# Default 10-way concurrent fan-out with a smoke query
pgvx bench --fanout 10

# Against the seeded 1M-row orders/events workload
pgvx bench --fanout 10 \
  --workload "SELECT o.status, count(*), sum(o.amount_cents) FROM orders o JOIN events e ON e.order_id = o.id WHERE o.status = 'pending' AND o.customer_id BETWEEN 1000 AND 2000 GROUP BY o.status"

# Machine-readable JSON output
pgvx bench --fanout 10 --json
```

`pgvx bench` reports four sections in GitHub-flavored Markdown:

1. Warm fork vs cold start provisioning time, query latency, and buffer cache hit ratio.
2. Concurrent fan-out (`--fanout 10`): succeeded/failed counts, total wall time, p50 and p95 fork latency.
3. Hibernate and wake latency plus first-query cache hit ratio.
4. Live resize latency, `pg_reload_conf()` reload latency, and post-resize query cache hit ratio.

### Benchmark Results

Captured live on a single-node Virtax v0.1.25 cluster (`Ubuntu 24.04`, Linux kernel `7.0.0-1020-azure`, 8 vCPU nested `/dev/kvm`, 15 GiB RAM, `CONFIG_MAPPING_DIRTY_HELPERS=y`) against the seeded 1,000,000-row dataset (`scripts/demo-seed.sql`: 500k `orders` + 500k `events`). Full reproducible CI run and logs: [GitHub Actions Run #4](https://github.com/BhigC/pgvx/actions/runs/52288989544).

- **Local unit & mock integration suite (`cargo test`):** `46 passed, 0 failed`
- **Live Virtax KVM integration suite (`VIRTAX_LIVE_TEST=1 cargo test --test live_virtax_tests -- --ignored --test-threads=1`):** `5 passed, 0 failed` in `104.98s` (`test_live_init_cluster`, `test_live_warm_point_fork_and_orphan_cleanup`, `test_live_hibernate_wake_through_proxy`, `test_live_resize_and_pg_reload`, `test_live_migration_lab_parallel_and_cleanup`).

#### Speculative Migration Lab (`pgvx lab run` on 1M rows, 2 parallel warm forks, total wall: `3574.23 ms`)

| Variant | DDL (ms) | Query (ms) | Plan (ms) | Buf Hit | Buf Read | Hit % | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `idx_customer` | 770.98 | 0.57 | 1.55 | 13 | 3 | 81.2% | ok |
| `idx_status_partial` | 297.18 | 0.12 | 1.91 | 2 | 0 | 100.0% | ok |

#### Warm Fork vs Cold Start

| Path | Provision (ms) | Query (ms) | Cache Hit % | Notes |
| --- | ---: | ---: | ---: | --- |
| Warm fork | 52.26 | 203.48 | 100.0% | 64.7x faster provision than cold OCI boot; first query served 100% from warm `shared_buffers` |
| Cold start | 3382.07 | - | - | Fresh empty `postgres:17` VM without seeded `orders` table |

#### Concurrent Fan-out (`--fanout 10`, 2 GiB per VM on 15.3 GiB worker with default `overcommit = 1.0`)

| Requested | Succeeded | Failed | Wall (ms) | p50 (ms) | p95 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 6 | 4 | 334.60 | 271.82 | 334.17 |

*(On a 15.3 GiB host without overcommit, 6 concurrent 2 GiB warm forks plus `main` (2 GiB) and `0.8 GiB` shared `Point` memory reach the `14.8 / 15.3 GiB` admission cap; setting `overcommit = 2.0` or using a 32 GiB host runs all 10.)*

#### Hibernate / Wake

| Hibernate (ms) | Wake (ms) | First Query (ms) | Cache Hit % |
| ---: | ---: | ---: | ---: |
| 143.51 | 55.07 | 215.25 | 100.0% |

#### Live Resize (`2 vCPU / 2048 MiB` -> `4 vCPU / 4096 MiB`, zero reboot)

| From | To | Resize (ms) | `pg_reload_conf()` (ms) | Post-Resize Query (ms) | Cache Hit % |
| --- | --- | ---: | ---: | ---: | ---: |
| 2 vCPU / 2048 MiB | 4 vCPU / 4096 MiB | 1.63 | 87.62 | 411.77 | 100.0% |
