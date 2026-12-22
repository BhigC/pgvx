pub mod postgres;

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use tokio::sync::{Mutex as AsyncMutex, OnceCell};
use uuid::Uuid;

use crate::backend::{VirtaxBackend, VmState};
use crate::config::PgvxConfig;
use crate::error::PgvxError;
use crate::pgwire::proxy::BranchResolver;
use crate::store::{BranchRecord, PointRecord, Store};

pub use postgres::{render_postgresql_conf, sql_reload_for_size, sql_terminate_orphaned_backends};

use postgres::{psql_exec_commands, psql_single_command};

const MAIN_BRANCH: &str = "main";

/// Coordinates Virtax VM lifecycle, SQLite branch/point metadata, orphan-backend cleanup,
/// live Postgres resize reloads, wake-on-connect resolution, and idle hibernation.
#[derive(Clone)]
pub struct ClusterController {
    config: PgvxConfig,
    backend: Arc<dyn VirtaxBackend>,
    store: Store,
    active_conns: Arc<Mutex<HashMap<String, usize>>>,
    branch_locks: Arc<Mutex<HashMap<String, Arc<AsyncMutex<()>>>>>,
    network_id: Arc<OnceCell<String>>,
}

impl ClusterController {
    pub fn new(config: PgvxConfig, backend: Arc<dyn VirtaxBackend>, store: Store) -> Self {
        Self {
            config,
            backend,
            store,
            active_conns: Arc::new(Mutex::new(HashMap::new())),
            branch_locks: Arc::new(Mutex::new(HashMap::new())),
            network_id: Arc::new(OnceCell::new()),
        }
    }

    pub async fn init_cluster(&self) -> Result<BranchRecord, PgvxError> {
        if self.store.get_branch(MAIN_BRANCH)?.is_some() {
            return Err(PgvxError::BranchAlreadyExists(MAIN_BRANCH.to_string()));
        }

        let network_id = self.ensure_network().await?;
        let pg_conf = render_postgresql_conf(&self.config.default_size);
        let vm = self
            .backend
            .create_postgres_vm(
                &format!("pgvx-{MAIN_BRANCH}"),
                &network_id,
                &self.config.postgres_image,
                self.config.default_size.clone(),
                &pg_conf,
            )
            .await?;

        let now = Utc::now().to_rfc3339();
        let record = BranchRecord {
            name: MAIN_BRANCH.to_string(),
            vm_id: vm.id,
            parent_branch: None,
            parent_point_id: None,
            private_ip: vm.private_ip.to_string(),
            state: vm.state,
            size: vm.size,
            idle_timeout_secs: self.config.default_idle_timeout_secs,
            last_active_at: now.clone(),
            created_at: now,
        };

        if let Err(err) = self.store.upsert_branch(&record) {
            let _ = self.backend.delete_vm(&record.vm_id, true).await;
            return Err(err);
        }

        Ok(record)
    }

    pub async fn create_branch(
        &self,
        name: &str,
        from_branch: &str,
        idle_timeout_secs: Option<u64>,
    ) -> Result<BranchRecord, PgvxError> {
        validate_branch_name(name)?;

        if self.store.get_branch(name)?.is_some() {
            return Err(PgvxError::BranchAlreadyExists(name.to_string()));
        }
        if self.store.get_branch(from_branch)?.is_none() {
            return Err(PgvxError::BranchNotFound(from_branch.to_string()));
        }

        let network_id = self.ensure_network().await?;
        let point_name = format!("fork-{name}-{}", Utc::now().timestamp());
        let point = self.capture_point(from_branch, &point_name).await?;

        let vm = self
            .backend
            .fork_from_point(&point.id, &format!("pgvx-{name}"), &network_id)
            .await?;

        if let Err(err) = self.cleanup_orphaned_backends(&vm.id).await {
            let _ = self.backend.delete_vm(&vm.id, true).await;
            return Err(err);
        }

        let now = Utc::now().to_rfc3339();
        let record = BranchRecord {
            name: name.to_string(),
            vm_id: vm.id,
            parent_branch: Some(from_branch.to_string()),
            parent_point_id: Some(point.id),
            private_ip: vm.private_ip.to_string(),
            state: vm.state,
            size: vm.size,
            idle_timeout_secs: idle_timeout_secs.unwrap_or(self.config.default_idle_timeout_secs),
            last_active_at: now.clone(),
            created_at: now,
        };

        if let Err(err) = self.store.upsert_branch(&record) {
            let _ = self.backend.delete_vm(&record.vm_id, true).await;
            return Err(err);
        }

        Ok(record)
    }

    pub async fn delete_branch(&self, name: &str) -> Result<(), PgvxError> {
        let lock = self.branch_lock(name);
        let _guard = lock.lock().await;

        let branch = self
            .store
            .get_branch(name)?
            .ok_or_else(|| PgvxError::BranchNotFound(name.to_string()))?;

        self.backend.delete_vm(&branch.vm_id, true).await?;
        self.store.delete_branch(name)?;
        self.lock_active_conns().remove(name);
        let mut locks = self
            .branch_locks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if locks
            .get(name)
            .is_some_and(|existing| Arc::ptr_eq(existing, &lock) && Arc::strong_count(existing) == 2)
        {
            locks.remove(name);
        }
        Ok(())
    }

    pub async fn capture_point(
        &self,
        branch: &str,
        point_name: &str,
    ) -> Result<PointRecord, PgvxError> {
        let branch_rec = self
            .store
            .get_branch(branch)?
            .ok_or_else(|| PgvxError::BranchNotFound(branch.to_string()))?;

        let info = self
            .backend
            .capture_point(&branch_rec.vm_id, point_name)
            .await?;

        let record = PointRecord {
            id: info.id,
            name: info.name,
            branch_name: branch.to_string(),
            source_vm_id: info.source_vm_id,
            created_at: info.created_at,
        };

        if let Err(err) = self.store.insert_point(&record) {
            let _ = self.backend.delete_point(&record.id).await;
            return Err(err);
        }

        Ok(record)
    }

    pub async fn rollback_branch(
        &self,
        branch: &str,
        point_id: &str,
    ) -> Result<BranchRecord, PgvxError> {
        let lock = self.branch_lock(branch);
        let _guard = lock.lock().await;

        let old_branch = self
            .store
            .get_branch(branch)?
            .ok_or_else(|| PgvxError::BranchNotFound(branch.to_string()))?;

        if self.store.get_point(point_id)?.is_none() {
            return Err(PgvxError::PointNotFound(point_id.to_string()));
        }

        let network_id = self.ensure_network().await?;
        let suffix = Uuid::new_v4().simple().to_string();
        let new_vm_name = format!("pgvx-{branch}-rb-{}", &suffix[..8]);
        let new_vm = self
            .backend
            .fork_from_point(point_id, &new_vm_name, &network_id)
            .await?;

        if let Err(err) = self.cleanup_orphaned_backends(&new_vm.id).await {
            let _ = self.backend.delete_vm(&new_vm.id, true).await;
            return Err(err);
        }

        let updated = BranchRecord {
            name: old_branch.name,
            vm_id: new_vm.id,
            parent_branch: old_branch.parent_branch,
            parent_point_id: Some(point_id.to_string()),
            private_ip: new_vm.private_ip.to_string(),
            state: new_vm.state,
            size: new_vm.size,
            idle_timeout_secs: old_branch.idle_timeout_secs,
            last_active_at: Utc::now().to_rfc3339(),
            created_at: old_branch.created_at,
        };

        if let Err(err) = self.store.upsert_branch(&updated) {
            let _ = self.backend.delete_vm(&updated.vm_id, true).await;
            return Err(err);
        }

        if let Err(err) = self.backend.delete_vm(&old_branch.vm_id, true).await {
            tracing::warn!(
                branch = %branch,
                old_vm_id = %old_branch.vm_id,
                error = %err,
                "failed to delete old VM after branch rollback"
            );
        }

        Ok(updated)
    }

    pub async fn hibernate_branch(&self, branch: &str) -> Result<(), PgvxError> {
        let lock = self.branch_lock(branch);
        let _guard = lock.lock().await;

        let branch_rec = self
            .store
            .get_branch(branch)?
            .ok_or_else(|| PgvxError::BranchNotFound(branch.to_string()))?;

        if branch_rec.state == VmState::Hibernated {
            return Ok(());
        }

        self.hibernate_locked(&branch_rec).await
    }

    pub async fn wake_branch(&self, branch: &str) -> Result<BranchRecord, PgvxError> {
        let lock = self.branch_lock(branch);
        let _guard = lock.lock().await;

        let mut branch_rec = self
            .store
            .get_branch(branch)?
            .ok_or_else(|| PgvxError::BranchNotFound(branch.to_string()))?;

        if branch_rec.state == VmState::Running {
            let now = Utc::now().to_rfc3339();
            self.store.touch_branch_activity(&branch_rec.name, &now)?;
            branch_rec.last_active_at = now;
            return Ok(branch_rec);
        }

        let vm = self.backend.wake_vm(&branch_rec.vm_id).await?;
        let private_ip = vm.private_ip.to_string();
        self.store
            .update_branch_runtime(&branch_rec.name, &private_ip, vm.state, &vm.size)?;
        let now = Utc::now().to_rfc3339();
        self.store.touch_branch_activity(&branch_rec.name, &now)?;

        branch_rec.private_ip = private_ip;
        branch_rec.state = vm.state;
        branch_rec.size = vm.size;
        branch_rec.last_active_at = now;
        Ok(branch_rec)
    }

    pub async fn resize_branch(
        &self,
        branch: &str,
        vcpus: u32,
        memory_mib: u32,
    ) -> Result<BranchRecord, PgvxError> {
        let lock = self.branch_lock(branch);
        let _guard = lock.lock().await;

        let mut branch_rec = self
            .store
            .get_branch(branch)?
            .ok_or_else(|| PgvxError::BranchNotFound(branch.to_string()))?;

        if vcpus == 0 || memory_mib == 0 {
            return Err(PgvxError::Config(format!(
                "resize target must be positive: got {vcpus} vCPUs / {memory_mib} MiB"
            )));
        }
        if vcpus > branch_rec.size.max_vcpus || memory_mib > branch_rec.size.max_memory_mib {
            return Err(PgvxError::ResizeOutOfBounds {
                requested_vcpus: vcpus,
                requested_memory_mib: memory_mib,
                max_vcpus: branch_rec.size.max_vcpus,
                max_memory_mib: branch_rec.size.max_memory_mib,
            });
        }
        if branch_rec.state != VmState::Running {
            return Err(PgvxError::Backend(format!(
                "branch '{branch}' must be running to live-resize (current state: {:?})",
                branch_rec.state
            )));
        }

        let vm = self
            .backend
            .resize_vm(&branch_rec.vm_id, vcpus, memory_mib)
            .await?;
        let private_ip = vm.private_ip.to_string();
        self.store
            .update_branch_runtime(&branch_rec.name, &private_ip, vm.state, &vm.size)?;

        let reload_sql = sql_reload_for_size(vcpus, memory_mib);
        let res = self
            .backend
            .exec_in_vm(&branch_rec.vm_id, &psql_exec_commands(&reload_sql))
            .await?;
        if res.exit_code != 0 {
            return Err(PgvxError::Sql(format!(
                "postgres reload after resize failed on vm {} (exit {}): {}",
                branch_rec.vm_id,
                res.exit_code,
                res.stderr.trim()
            )));
        }

        branch_rec.private_ip = private_ip;
        branch_rec.state = vm.state;
        branch_rec.size = vm.size;
        Ok(branch_rec)
    }

    pub async fn run_idle_reaper_tick(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Vec<String>, PgvxError> {
        let branches = self.store.list_branches()?;
        let mut hibernated = Vec::new();

        for branch in branches {
            if !is_idle_candidate(&branch, now) || self.active_conn_count(&branch.name) > 0 {
                continue;
            }

            let lock = self.branch_lock(&branch.name);
            let _guard = lock.lock().await;

            // Re-read branch state, activity timestamp, and active conns under the lock
            // so a concurrent wake_branch or record_activity cannot race with hibernate_vm.
            let Some(current) = self.store.get_branch(&branch.name)? else {
                continue;
            };
            if !is_idle_candidate(&current, now) || self.active_conn_count(&current.name) > 0 {
                continue;
            }

            match self.hibernate_locked(&current).await {
                Ok(()) => hibernated.push(current.name),
                Err(err) => {
                    tracing::warn!(
                        branch = %current.name,
                        error = %err,
                        "idle reaper failed to hibernate branch"
                    );
                    continue;
                }
            }
        }

        Ok(hibernated)
    }

    async fn hibernate_locked(&self, branch_rec: &BranchRecord) -> Result<(), PgvxError> {
        self.backend.hibernate_vm(&branch_rec.vm_id).await?;
        self.store.update_branch_runtime(
            &branch_rec.name,
            &branch_rec.private_ip,
            VmState::Hibernated,
            &branch_rec.size,
        )?;
        Ok(())
    }

    fn branch_lock(&self, branch: &str) -> Arc<AsyncMutex<()>> {
        self.branch_locks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(branch.to_string())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }

    async fn ensure_network(&self) -> Result<String, PgvxError> {
        let id = self
            .network_id
            .get_or_try_init(|| self.backend.ensure_network(&self.config.network_name))
            .await?;
        Ok(id.clone())
    }

    async fn cleanup_orphaned_backends(&self, vm_id: &str) -> Result<(), PgvxError> {
        let cmd = psql_single_command(sql_terminate_orphaned_backends());
        let res = self.backend.exec_in_vm(vm_id, &cmd).await?;
        if res.exit_code != 0 {
            return Err(PgvxError::Sql(format!(
                "orphan backend cleanup failed on vm {vm_id} (exit {}): {}",
                res.exit_code,
                res.stderr.trim()
            )));
        }
        Ok(())
    }

    fn active_conn_count(&self, branch: &str) -> usize {
        self.lock_active_conns().get(branch).copied().unwrap_or(0)
    }

    fn lock_active_conns(&self) -> std::sync::MutexGuard<'_, HashMap<String, usize>> {
        self.active_conns
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[async_trait]
impl BranchResolver for ClusterController {
    async fn resolve_and_wake(&self, branch: &str) -> Result<SocketAddr, PgvxError> {
        validate_branch_name(branch)?;
        let record = self.wake_branch(branch).await?;
        let ip: IpAddr = record.private_ip.parse().map_err(|err| {
            PgvxError::Backend(format!(
                "invalid private_ip '{}' for branch '{}': {err}",
                record.private_ip, record.name
            ))
        })?;
        Ok(SocketAddr::new(ip, self.config.postgres_port))
    }

    // Invoked while PgProxy holds its branch_conns mutex: keep strictly synchronous,
    // drop active_conns before locking Store, and never call back into PgProxy.
    fn record_activity(&self, branch: &str, active_conns: usize) {
        {
            let mut map = self.lock_active_conns();
            if active_conns == 0 {
                map.remove(branch);
            } else {
                map.insert(branch.to_string(), active_conns);
            }
        }
        let now = Utc::now().to_rfc3339();
        if let Err(err) = self.store.touch_branch_activity(branch, &now) {
            tracing::warn!(
                branch = %branch,
                error = %err,
                "failed to persist branch activity timestamp"
            );
        }
    }
}

fn is_idle_candidate(branch: &BranchRecord, now: DateTime<Utc>) -> bool {
    if branch.state != VmState::Running {
        return false;
    }
    let last_active = match DateTime::parse_from_rfc3339(&branch.last_active_at) {
        Ok(dt) => dt.with_timezone(&Utc),
        Err(err) => {
            tracing::warn!(
                branch = %branch.name,
                last_active_at = %branch.last_active_at,
                error = %err,
                "skipping branch with unparseable last_active_at"
            );
            return false;
        }
    };
    let elapsed = now.signed_duration_since(last_active);
    if elapsed < TimeDelta::zero() {
        return false;
    }
    let ttl = i64::try_from(branch.idle_timeout_secs).unwrap_or(i64::MAX);
    elapsed.num_seconds() >= ttl
}

fn validate_branch_name(name: &str) -> Result<(), PgvxError> {
    let valid = !name.is_empty()
        && name.len() <= 63
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    if valid {
        Ok(())
    } else {
        Err(PgvxError::Config(format!(
            "invalid branch name '{name}': must match [a-zA-Z0-9_-]{{1,63}}"
        )))
    }
}
