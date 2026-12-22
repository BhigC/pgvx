use crate::backend::VmSize;

const TERMINATE_ORPHANED_BACKENDS_SQL: &str = "\
SELECT pg_terminate_backend(pid)
FROM pg_stat_activity
WHERE backend_type = 'client backend'
  AND pid <> pg_backend_pid()
  AND client_addr IS NOT NULL;";

/// Renders a tuned `postgresql.conf` tailored to the VM's initial size and max ceiling.
///
/// Short TCP keepalives back up immediate post-fork `pg_terminate_backend` cleanup, and
/// `max_worker_processes` is sized for `max_vcpus` so live `resize` can raise
/// `max_parallel_workers` via `pg_reload_conf()` without restarting Postgres.
pub fn render_postgresql_conf(size: &VmSize) -> String {
    let shared_buffers = shared_buffers_mb(size.memory_mib);
    let effective_cache_size = effective_cache_size_mb(size.memory_mib);
    let work_mem = work_mem_mb(size.memory_mib);
    let max_worker_processes = size.max_vcpus.max(size.vcpus).max(8);
    let (max_parallel_workers, max_parallel_workers_per_gather) = parallel_workers(size.vcpus);

    format!(
        "\
listen_addresses = '*'
tcp_keepalives_idle = 5
tcp_keepalives_interval = 2
tcp_keepalives_count = 2
shared_preload_libraries = 'pg_stat_statements'
shared_buffers = '{shared_buffers}MB'
effective_cache_size = '{effective_cache_size}MB'
work_mem = '{work_mem}MB'
max_worker_processes = {max_worker_processes}
max_parallel_workers = {max_parallel_workers}
max_parallel_workers_per_gather = {max_parallel_workers_per_gather}
"
    )
}

/// Returns SQL that terminates inherited TCP client backends after an unquiesced fork
/// while leaving background workers and the local cleanup session untouched.
pub fn sql_terminate_orphaned_backends() -> &'static str {
    TERMINATE_ORPHANED_BACKENDS_SQL
}

/// Returns `ALTER SYSTEM` statements plus `SELECT pg_reload_conf();` for a live resize.
pub fn sql_reload_for_size(vcpus: u32, memory_mib: u32) -> String {
    let effective_cache_size = effective_cache_size_mb(memory_mib);
    let work_mem = work_mem_mb(memory_mib);
    let (max_parallel_workers, max_parallel_workers_per_gather) = parallel_workers(vcpus);

    format!(
        "\
ALTER SYSTEM SET effective_cache_size = '{effective_cache_size}MB';
ALTER SYSTEM SET work_mem = '{work_mem}MB';
ALTER SYSTEM SET max_parallel_workers = {max_parallel_workers};
ALTER SYSTEM SET max_parallel_workers_per_gather = {max_parallel_workers_per_gather};
SELECT pg_reload_conf();
"
    )
}

/// Builds a `psql` argv invoking a single SQL statement verbatim over the local Unix socket.
pub(crate) fn psql_single_command(sql: &str) -> Vec<String> {
    vec![
        "psql".to_string(),
        "-U".to_string(),
        "postgres".to_string(),
        "-v".to_string(),
        "ON_ERROR_STOP=1".to_string(),
        "-c".to_string(),
        sql.to_string(),
    ]
}

/// Builds a `psql` argv with one `-c` flag per statement so `ALTER SYSTEM` never runs
/// inside Postgres's implicit multi-statement `-c` transaction block.
pub(crate) fn psql_exec_commands(sql: &str) -> Vec<String> {
    let mut cmd = vec![
        "psql".to_string(),
        "-U".to_string(),
        "postgres".to_string(),
        "-v".to_string(),
        "ON_ERROR_STOP=1".to_string(),
    ];
    for stmt in sql.split(';').map(str::trim).filter(|s| !s.is_empty()) {
        cmd.push("-c".to_string());
        cmd.push(format!("{stmt};"));
    }
    cmd
}

fn shared_buffers_mb(memory_mib: u32) -> u64 {
    (u64::from(memory_mib) / 4).max(1)
}

fn effective_cache_size_mb(memory_mib: u32) -> u64 {
    (u64::from(memory_mib) * 3 / 4).max(1)
}

fn work_mem_mb(memory_mib: u32) -> u64 {
    (u64::from(memory_mib) / 64).max(4)
}

fn parallel_workers(vcpus: u32) -> (u32, u32) {
    let max_parallel = vcpus.max(1);
    let per_gather = vcpus / 2;
    (max_parallel, per_gather)
}
