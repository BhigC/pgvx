use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use uuid::Uuid;

use crate::backend::{ExecResult, PointInfo, VirtaxBackend, VmInfo, VmSize, VmState};
use crate::error::PgvxError;

type ExecHandler = Arc<dyn Fn(&str, &[String]) -> ExecResult + Send + Sync>;

struct MockPoint {
    info: PointInfo,
    size: VmSize,
    memory_rss_mib: u64,
}

struct MockState {
    networks: HashMap<String, String>,
    vms: HashMap<String, VmInfo>,
    points: HashMap<String, MockPoint>,
    wake_counts: HashMap<String, usize>,
    exec_history: Vec<(String, Vec<String>)>,
    deleted_vms: Vec<String>,
    exec_handler: Option<ExecHandler>,
    next_ip: u32,
    wake_delay: Duration,
}

impl MockState {
    fn new() -> Self {
        Self {
            networks: HashMap::new(),
            vms: HashMap::new(),
            points: HashMap::new(),
            wake_counts: HashMap::new(),
            exec_history: Vec::new(),
            deleted_vms: Vec::new(),
            exec_handler: None,
            next_ip: 1,
            wake_delay: Duration::ZERO,
        }
    }

    fn alloc_ip(&mut self) -> Result<IpAddr, PgvxError> {
        let idx = self.next_ip;
        if idx >= 254 * 254 {
            return Err(PgvxError::Backend("mock IP pool exhausted".to_string()));
        }
        self.next_ip += 1;
        let third = (idx / 254) as u8;
        let fourth = ((idx % 254) + 1) as u8;
        Ok(IpAddr::V4(Ipv4Addr::new(10, 88, third, fourth)))
    }
}

#[derive(Clone)]
pub struct MockVirtaxBackend {
    state: Arc<Mutex<MockState>>,
}

impl Default for MockVirtaxBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl MockVirtaxBackend {
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(MockState::new())),
        }
    }

    pub fn with_wake_delay(self, delay: Duration) -> Self {
        self.lock_state().wake_delay = delay;
        self
    }

    pub fn set_exec_handler<F>(&self, handler: F)
    where
        F: Fn(&str, &[String]) -> ExecResult + Send + Sync + 'static,
    {
        self.lock_state().exec_handler = Some(Arc::new(handler));
    }

    pub fn set_vm_ip(&self, vm_id: &str, ip: IpAddr) {
        if let Some(vm) = self.lock_state().vms.get_mut(vm_id) {
            vm.private_ip = ip;
        }
    }

    pub fn force_state(&self, vm_id: &str, state: VmState) {
        if let Some(vm) = self.lock_state().vms.get_mut(vm_id) {
            vm.state = state;
        }
    }

    pub fn remove_vm_external(&self, vm_id: &str) {
        self.lock_state().vms.remove(vm_id);
    }

    pub fn wake_count(&self, vm_id: &str) -> usize {
        self.lock_state()
            .wake_counts
            .get(vm_id)
            .copied()
            .unwrap_or(0)
    }

    pub fn exec_history(&self) -> Vec<(String, Vec<String>)> {
        self.lock_state().exec_history.clone()
    }

    pub fn deleted_vms(&self) -> Vec<String> {
        self.lock_state().deleted_vms.clone()
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, MockState> {
        self.state.lock().expect("mock backend mutex poisoned")
    }
}

#[async_trait]
impl VirtaxBackend for MockVirtaxBackend {
    async fn ensure_network(&self, name: &str) -> Result<String, PgvxError> {
        let mut state = self.lock_state();
        if let Some(id) = state.networks.get(name) {
            return Ok(id.clone());
        }
        let id = format!("net-{}", Uuid::new_v4());
        state.networks.insert(name.to_string(), id.clone());
        Ok(id)
    }

    async fn create_postgres_vm(
        &self,
        name: &str,
        _network_id: &str,
        _image: &str,
        size: VmSize,
        _pg_conf: &str,
    ) -> Result<VmInfo, PgvxError> {
        if size.vcpus > size.max_vcpus || size.memory_mib > size.max_memory_mib {
            return Err(PgvxError::ResizeOutOfBounds {
                requested_vcpus: size.vcpus,
                requested_memory_mib: size.memory_mib,
                max_vcpus: size.max_vcpus,
                max_memory_mib: size.max_memory_mib,
            });
        }
        let mut state = self.lock_state();
        let private_ip = state.alloc_ip()?;
        let memory_rss_mib = u64::from(size.memory_mib / 4).max(1);
        let vm = VmInfo {
            id: format!("vm-{}", Uuid::new_v4()),
            name: name.to_string(),
            private_ip,
            state: VmState::Running,
            size,
            memory_rss_mib,
        };
        state.vms.insert(vm.id.clone(), vm.clone());
        Ok(vm)
    }

    async fn capture_point(&self, vm_id: &str, name: &str) -> Result<PointInfo, PgvxError> {
        let mut state = self.lock_state();
        let vm = state
            .vms
            .get(vm_id)
            .ok_or_else(|| PgvxError::Backend(format!("vm not found: {vm_id}")))?;
        let info = PointInfo {
            id: format!("pt-{}", Uuid::new_v4()),
            name: name.to_string(),
            source_vm_id: vm_id.to_string(),
            created_at: Utc::now().to_rfc3339(),
        };
        let point = MockPoint {
            info: info.clone(),
            size: vm.size.clone(),
            memory_rss_mib: vm.memory_rss_mib,
        };
        state.points.insert(info.id.clone(), point);
        Ok(info)
    }

    async fn fork_from_point(
        &self,
        point_id: &str,
        name: &str,
        _network_id: &str,
    ) -> Result<VmInfo, PgvxError> {
        let mut state = self.lock_state();
        let (size, memory_rss_mib) = {
            let point = state
                .points
                .get(point_id)
                .ok_or_else(|| PgvxError::PointNotFound(point_id.to_string()))?;
            (point.size.clone(), point.memory_rss_mib)
        };
        let private_ip = state.alloc_ip()?;
        let vm = VmInfo {
            id: format!("vm-{}", Uuid::new_v4()),
            name: name.to_string(),
            private_ip,
            state: VmState::Running,
            size,
            memory_rss_mib,
        };
        state.vms.insert(vm.id.clone(), vm.clone());
        Ok(vm)
    }

    async fn hibernate_vm(&self, vm_id: &str) -> Result<(), PgvxError> {
        let mut state = self.lock_state();
        let vm = state
            .vms
            .get_mut(vm_id)
            .ok_or_else(|| PgvxError::Backend(format!("vm not found: {vm_id}")))?;
        vm.state = VmState::Hibernated;
        Ok(())
    }

    async fn wake_vm(&self, vm_id: &str) -> Result<VmInfo, PgvxError> {
        let delay = {
            let state = self.lock_state();
            if !state.vms.contains_key(vm_id) {
                return Err(PgvxError::Backend(format!("vm not found: {vm_id}")));
            }
            state.wake_delay
        };
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let mut state = self.lock_state();
        let vm = state
            .vms
            .get_mut(vm_id)
            .ok_or_else(|| PgvxError::Backend(format!("vm not found: {vm_id}")))?;
        vm.state = VmState::Running;
        let updated = vm.clone();
        *state.wake_counts.entry(vm_id.to_string()).or_insert(0) += 1;
        Ok(updated)
    }

    async fn resize_vm(
        &self,
        vm_id: &str,
        vcpus: u32,
        memory_mib: u32,
    ) -> Result<VmInfo, PgvxError> {
        let mut state = self.lock_state();
        let vm = state
            .vms
            .get_mut(vm_id)
            .ok_or_else(|| PgvxError::Backend(format!("vm not found: {vm_id}")))?;
        if vcpus > vm.size.max_vcpus || memory_mib > vm.size.max_memory_mib {
            return Err(PgvxError::ResizeOutOfBounds {
                requested_vcpus: vcpus,
                requested_memory_mib: memory_mib,
                max_vcpus: vm.size.max_vcpus,
                max_memory_mib: vm.size.max_memory_mib,
            });
        }
        vm.size.vcpus = vcpus;
        vm.size.memory_mib = memory_mib;
        Ok(vm.clone())
    }

    async fn exec_in_vm(&self, vm_id: &str, cmd: &[String]) -> Result<ExecResult, PgvxError> {
        let handler = {
            let mut state = self.lock_state();
            if !state.vms.contains_key(vm_id) {
                return Err(PgvxError::Backend(format!("vm not found: {vm_id}")));
            }
            state.exec_history.push((vm_id.to_string(), cmd.to_vec()));
            state.exec_handler.clone()
        };
        if let Some(handler) = handler {
            Ok(handler(vm_id, cmd))
        } else {
            Ok(ExecResult {
                exit_code: 0,
                stdout: String::new(),
                stderr: String::new(),
            })
        }
    }

    async fn get_vm(&self, vm_id: &str) -> Result<Option<VmInfo>, PgvxError> {
        Ok(self.lock_state().vms.get(vm_id).cloned())
    }

    async fn list_vms(&self) -> Result<Vec<VmInfo>, PgvxError> {
        Ok(self.lock_state().vms.values().cloned().collect())
    }

    async fn list_points(&self) -> Result<Vec<PointInfo>, PgvxError> {
        Ok(self
            .lock_state()
            .points
            .values()
            .map(|p| p.info.clone())
            .collect())
    }

    async fn delete_vm(&self, vm_id: &str, _remove_disks: bool) -> Result<(), PgvxError> {
        let mut state = self.lock_state();
        if state.vms.remove(vm_id).is_none() {
            return Err(PgvxError::Backend(format!("vm not found: {vm_id}")));
        }
        state.deleted_vms.push(vm_id.to_string());
        Ok(())
    }

    async fn delete_point(&self, point_id: &str) -> Result<(), PgvxError> {
        let mut state = self.lock_state();
        if state.points.remove(point_id).is_none() {
            return Err(PgvxError::PointNotFound(point_id.to_string()));
        }
        Ok(())
    }
}
