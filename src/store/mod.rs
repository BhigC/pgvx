use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

use rusqlite::{Connection, OptionalExtension, Row, params};
use serde::{Deserialize, Serialize};

use crate::backend::{VirtaxBackend, VmInfo, VmSize, VmState};
use crate::error::PgvxError;

const SCHEMA_SQL: &str = r#"
PRAGMA busy_timeout = 5000;
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS branches (
    name TEXT PRIMARY KEY,
    vm_id TEXT NOT NULL,
    parent_branch TEXT,
    parent_point_id TEXT,
    private_ip TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('running', 'hibernated', 'stopped')),
    vcpus INTEGER NOT NULL,
    memory_mib INTEGER NOT NULL,
    max_vcpus INTEGER NOT NULL,
    max_memory_mib INTEGER NOT NULL,
    idle_timeout_secs INTEGER NOT NULL,
    last_active_at TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS points (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    branch_name TEXT NOT NULL,
    source_vm_id TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lab_runs (
    id TEXT PRIMARY KEY,
    source_branch TEXT NOT NULL,
    point_id TEXT NOT NULL,
    workload_sql TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lab_variants (
    run_id TEXT NOT NULL REFERENCES lab_runs(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    migration_sql TEXT NOT NULL,
    ddl_ms REAL,
    query_ms REAL,
    shared_blks_hit INTEGER,
    shared_blks_read INTEGER,
    ram_delta_mib INTEGER,
    error TEXT,
    PRIMARY KEY (run_id, name)
);
"#;

const BRANCH_COLUMNS: &str = "name, vm_id, parent_branch, parent_point_id, private_ip, state, vcpus, memory_mib, max_vcpus, max_memory_mib, idle_timeout_secs, last_active_at, created_at";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchRecord {
    pub name: String,
    pub vm_id: String,
    pub parent_branch: Option<String>,
    pub parent_point_id: Option<String>,
    pub private_ip: String,
    pub state: VmState,
    pub size: VmSize,
    pub idle_timeout_secs: u64,
    pub last_active_at: String,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PointRecord {
    pub id: String,
    pub name: String,
    pub branch_name: String,
    pub source_vm_id: String,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabRunRecord {
    pub id: String,
    pub source_branch: String,
    pub point_id: String,
    pub workload_sql: String,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LabVariantRecord {
    pub run_id: String,
    pub name: String,
    pub migration_sql: String,
    pub ddl_ms: Option<f64>,
    pub query_ms: Option<f64>,
    pub shared_blks_hit: Option<i64>,
    pub shared_blks_read: Option<i64>,
    pub ram_delta_mib: Option<i64>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileReport {
    pub updated_ips: usize,
    pub updated_states: usize,
    pub pruned_branches: usize,
}

#[derive(Clone)]
pub struct Store {
    conn: Arc<Mutex<Connection>>,
}

impl Store {
    /// Opens (or creates) a WAL-mode SQLite metadata store at `path`.
    pub fn open(path: &Path) -> Result<Self, PgvxError> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        init_connection(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Opens an isolated in-memory SQLite metadata store for unit and integration tests.
    pub fn open_in_memory() -> Result<Self, PgvxError> {
        let conn = Connection::open_in_memory()?;
        init_connection(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Returns the active SQLite `journal_mode` pragma value.
    pub fn journal_mode(&self) -> Result<String, PgvxError> {
        let conn = self.lock_conn()?;
        let mode: String = conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
        Ok(mode)
    }

    pub fn upsert_branch(&self, branch: &BranchRecord) -> Result<(), PgvxError> {
        let idle_timeout = i64::try_from(branch.idle_timeout_secs).map_err(|_| {
            PgvxError::Config(format!(
                "idle_timeout_secs exceeds SQLite INTEGER range: {}",
                branch.idle_timeout_secs
            ))
        })?;
        let conn = self.lock_conn()?;
        // Use ON CONFLICT DO UPDATE rather than INSERT OR REPLACE so child rows are never cascade-deleted.
        conn.execute(
            "INSERT INTO branches (
                name, vm_id, parent_branch, parent_point_id, private_ip, state,
                vcpus, memory_mib, max_vcpus, max_memory_mib,
                idle_timeout_secs, last_active_at, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
            ON CONFLICT(name) DO UPDATE SET
                vm_id = excluded.vm_id,
                parent_branch = excluded.parent_branch,
                parent_point_id = excluded.parent_point_id,
                private_ip = excluded.private_ip,
                state = excluded.state,
                vcpus = excluded.vcpus,
                memory_mib = excluded.memory_mib,
                max_vcpus = excluded.max_vcpus,
                max_memory_mib = excluded.max_memory_mib,
                idle_timeout_secs = excluded.idle_timeout_secs,
                last_active_at = excluded.last_active_at,
                created_at = excluded.created_at",
            params![
                branch.name,
                branch.vm_id,
                branch.parent_branch,
                branch.parent_point_id,
                branch.private_ip,
                vm_state_to_str(branch.state),
                branch.size.vcpus,
                branch.size.memory_mib,
                branch.size.max_vcpus,
                branch.size.max_memory_mib,
                idle_timeout,
                branch.last_active_at,
                branch.created_at,
            ],
        )?;
        Ok(())
    }

    pub fn get_branch(&self, name: &str) -> Result<Option<BranchRecord>, PgvxError> {
        let conn = self.lock_conn()?;
        let sql = format!("SELECT {BRANCH_COLUMNS} FROM branches WHERE name = ?1");
        let branch = conn
            .query_row(&sql, params![name], row_to_branch)
            .optional()?;
        Ok(branch)
    }

    pub fn list_branches(&self) -> Result<Vec<BranchRecord>, PgvxError> {
        let conn = self.lock_conn()?;
        list_branches_on(&conn)
    }

    pub fn delete_branch(&self, name: &str) -> Result<(), PgvxError> {
        let conn = self.lock_conn()?;
        conn.execute("DELETE FROM branches WHERE name = ?1", params![name])?;
        Ok(())
    }

    pub fn touch_branch_activity(&self, name: &str, last_active_at: &str) -> Result<(), PgvxError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE branches SET last_active_at = ?1 WHERE name = ?2",
            params![last_active_at, name],
        )?;
        Ok(())
    }

    pub fn update_branch_runtime(
        &self,
        name: &str,
        private_ip: &str,
        state: VmState,
        size: &VmSize,
    ) -> Result<(), PgvxError> {
        let conn = self.lock_conn()?;
        let affected = update_branch_runtime_on(&conn, name, private_ip, state, size)?;
        if affected == 0 {
            return Err(PgvxError::BranchNotFound(name.to_string()));
        }
        Ok(())
    }

    pub fn insert_point(&self, point: &PointRecord) -> Result<(), PgvxError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO points (id, name, branch_name, source_vm_id, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                point.id,
                point.name,
                point.branch_name,
                point.source_vm_id,
                point.created_at,
            ],
        )?;
        Ok(())
    }

    pub fn get_point(&self, id: &str) -> Result<Option<PointRecord>, PgvxError> {
        let conn = self.lock_conn()?;
        let point = conn
            .query_row(
                "SELECT id, name, branch_name, source_vm_id, created_at FROM points WHERE id = ?1",
                params![id],
                row_to_point,
            )
            .optional()?;
        Ok(point)
    }

    pub fn list_points(&self) -> Result<Vec<PointRecord>, PgvxError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT id, name, branch_name, source_vm_id, created_at
             FROM points
             ORDER BY created_at ASC, id ASC",
        )?;
        let rows = stmt.query_map([], row_to_point)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(PgvxError::from)
    }

    pub fn delete_point(&self, id: &str) -> Result<(), PgvxError> {
        let conn = self.lock_conn()?;
        conn.execute("DELETE FROM points WHERE id = ?1", params![id])?;
        Ok(())
    }

    pub fn insert_lab_run(&self, run: &LabRunRecord) -> Result<(), PgvxError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO lab_runs (id, source_branch, point_id, workload_sql, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                run.id,
                run.source_branch,
                run.point_id,
                run.workload_sql,
                run.created_at,
            ],
        )?;
        Ok(())
    }

    pub fn insert_lab_variant(&self, variant: &LabVariantRecord) -> Result<(), PgvxError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO lab_variants (
                run_id, name, migration_sql, ddl_ms, query_ms,
                shared_blks_hit, shared_blks_read, ram_delta_mib, error
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                variant.run_id,
                variant.name,
                variant.migration_sql,
                variant.ddl_ms,
                variant.query_ms,
                variant.shared_blks_hit,
                variant.shared_blks_read,
                variant.ram_delta_mib,
                variant.error,
            ],
        )?;
        Ok(())
    }

    pub fn list_lab_runs(&self) -> Result<Vec<(LabRunRecord, Vec<LabVariantRecord>)>, PgvxError> {
        let conn = self.lock_conn()?;
        let mut runs_stmt = conn.prepare(
            "SELECT id, source_branch, point_id, workload_sql, created_at
             FROM lab_runs
             ORDER BY created_at ASC, rowid ASC",
        )?;
        let runs = runs_stmt
            .query_map([], |row| {
                Ok(LabRunRecord {
                    id: row.get(0)?,
                    source_branch: row.get(1)?,
                    point_id: row.get(2)?,
                    workload_sql: row.get(3)?,
                    created_at: row.get(4)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;

        let mut variants_stmt = conn.prepare(
            "SELECT run_id, name, migration_sql, ddl_ms, query_ms,
                    shared_blks_hit, shared_blks_read, ram_delta_mib, error
             FROM lab_variants
             ORDER BY rowid ASC",
        )?;
        let variants = variants_stmt
            .query_map([], |row| {
                Ok(LabVariantRecord {
                    run_id: row.get(0)?,
                    name: row.get(1)?,
                    migration_sql: row.get(2)?,
                    ddl_ms: row.get(3)?,
                    query_ms: row.get(4)?,
                    shared_blks_hit: row.get(5)?,
                    shared_blks_read: row.get(6)?,
                    ram_delta_mib: row.get(7)?,
                    error: row.get(8)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;

        let mut by_run: HashMap<String, Vec<LabVariantRecord>> = HashMap::new();
        for variant in variants {
            by_run
                .entry(variant.run_id.clone())
                .or_default()
                .push(variant);
        }

        Ok(runs
            .into_iter()
            .map(|run| {
                let run_variants = by_run.remove(&run.id).unwrap_or_default();
                (run, run_variants)
            })
            .collect())
    }

    /// Reconciles persisted branch records against live Virtax VM state before serving traffic.
    pub async fn reconcile_with_backend(
        &self,
        backend: &dyn VirtaxBackend,
    ) -> Result<ReconcileReport, PgvxError> {
        // Fetch live VM state before locking SQLite so the std mutex is never held across .await.
        let vms = backend.list_vms().await?;
        let vms_by_id: HashMap<&str, &VmInfo> =
            vms.iter().map(|vm| (vm.id.as_str(), vm)).collect();

        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;
        let branches = list_branches_on(&tx)?;

        let mut report = ReconcileReport {
            updated_ips: 0,
            updated_states: 0,
            pruned_branches: 0,
        };

        for branch in branches {
            match vms_by_id.get(branch.vm_id.as_str()) {
                None => {
                    tx.execute("DELETE FROM branches WHERE name = ?1", params![branch.name])?;
                    report.pruned_branches += 1;
                }
                Some(vm) => {
                    let live_ip = vm.private_ip.to_string();
                    let ip_changed = branch.private_ip != live_ip;
                    let state_changed = branch.state != vm.state;
                    let size_changed = branch.size != vm.size;

                    if ip_changed {
                        report.updated_ips += 1;
                    }
                    if state_changed {
                        report.updated_states += 1;
                    }
                    if ip_changed || state_changed || size_changed {
                        update_branch_runtime_on(&tx, &branch.name, &live_ip, vm.state, &vm.size)?;
                    }
                }
            }
        }

        tx.commit()?;
        Ok(report)
    }

    fn lock_conn(&self) -> Result<MutexGuard<'_, Connection>, PgvxError> {
        self.conn
            .lock()
            .map_err(|_| PgvxError::Backend("sqlite store mutex poisoned".to_string()))
    }
}

fn init_connection(conn: &Connection) -> Result<(), PgvxError> {
    conn.execute_batch(SCHEMA_SQL)?;
    Ok(())
}

fn list_branches_on(conn: &Connection) -> Result<Vec<BranchRecord>, PgvxError> {
    let sql = format!("SELECT {BRANCH_COLUMNS} FROM branches ORDER BY created_at ASC, name ASC");
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map([], row_to_branch)?;
    rows.collect::<Result<Vec<_>, _>>().map_err(PgvxError::from)
}

fn update_branch_runtime_on(
    conn: &Connection,
    name: &str,
    private_ip: &str,
    state: VmState,
    size: &VmSize,
) -> Result<usize, PgvxError> {
    let affected = conn.execute(
        "UPDATE branches
         SET private_ip = ?1, state = ?2, vcpus = ?3, memory_mib = ?4, max_vcpus = ?5, max_memory_mib = ?6
         WHERE name = ?7",
        params![
            private_ip,
            vm_state_to_str(state),
            size.vcpus,
            size.memory_mib,
            size.max_vcpus,
            size.max_memory_mib,
            name,
        ],
    )?;
    Ok(affected)
}

fn row_to_branch(row: &Row<'_>) -> Result<BranchRecord, rusqlite::Error> {
    let state_str: String = row.get(5)?;
    let idle_timeout_raw: i64 = row.get(10)?;
    let idle_timeout_secs = u64::try_from(idle_timeout_raw).map_err(|err| {
        rusqlite::Error::FromSqlConversionFailure(10, rusqlite::types::Type::Integer, Box::new(err))
    })?;

    Ok(BranchRecord {
        name: row.get(0)?,
        vm_id: row.get(1)?,
        parent_branch: row.get(2)?,
        parent_point_id: row.get(3)?,
        private_ip: row.get(4)?,
        state: str_to_vm_state(&state_str)?,
        size: VmSize {
            vcpus: row.get(6)?,
            memory_mib: row.get(7)?,
            max_vcpus: row.get(8)?,
            max_memory_mib: row.get(9)?,
        },
        idle_timeout_secs,
        last_active_at: row.get(11)?,
        created_at: row.get(12)?,
    })
}

fn row_to_point(row: &Row<'_>) -> Result<PointRecord, rusqlite::Error> {
    Ok(PointRecord {
        id: row.get(0)?,
        name: row.get(1)?,
        branch_name: row.get(2)?,
        source_vm_id: row.get(3)?,
        created_at: row.get(4)?,
    })
}

fn vm_state_to_str(state: VmState) -> &'static str {
    match state {
        VmState::Running => "running",
        VmState::Hibernated => "hibernated",
        VmState::Stopped => "stopped",
    }
}

fn str_to_vm_state(raw: &str) -> Result<VmState, rusqlite::Error> {
    match raw {
        "running" => Ok(VmState::Running),
        "hibernated" => Ok(VmState::Hibernated),
        "stopped" => Ok(VmState::Stopped),
        other => Err(rusqlite::Error::FromSqlConversionFailure(
            5,
            rusqlite::types::Type::Text,
            format!("invalid VmState '{other}'").into(),
        )),
    }
}
