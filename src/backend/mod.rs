pub mod live;
pub mod mock;

use std::net::IpAddr;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::PgvxError;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VmSize {
    pub vcpus: u32,
    pub memory_mib: u32,
    pub max_vcpus: u32,
    pub max_memory_mib: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VmState {
    Running,
    Hibernated,
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VmInfo {
    pub id: String,
    pub name: String,
    pub private_ip: IpAddr,
    pub state: VmState,
    pub size: VmSize,
    pub memory_rss_mib: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PointInfo {
    pub id: String,
    pub name: String,
    pub source_vm_id: String,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecResult {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
}

#[async_trait]
pub trait VirtaxBackend: Send + Sync {
    async fn ensure_network(&self, name: &str) -> Result<String, PgvxError>;
    async fn create_postgres_vm(
        &self,
        name: &str,
        network_id: &str,
        image: &str,
        size: VmSize,
        pg_conf: &str,
    ) -> Result<VmInfo, PgvxError>;
    async fn capture_point(&self, vm_id: &str, name: &str) -> Result<PointInfo, PgvxError>;
    async fn fork_from_point(
        &self,
        point_id: &str,
        name: &str,
        network_id: &str,
    ) -> Result<VmInfo, PgvxError>;
    async fn hibernate_vm(&self, vm_id: &str) -> Result<(), PgvxError>;
    async fn wake_vm(&self, vm_id: &str) -> Result<VmInfo, PgvxError>;
    async fn resize_vm(
        &self,
        vm_id: &str,
        vcpus: u32,
        memory_mib: u32,
    ) -> Result<VmInfo, PgvxError>;
    async fn exec_in_vm(&self, vm_id: &str, cmd: &[String]) -> Result<ExecResult, PgvxError>;
    async fn get_vm(&self, vm_id: &str) -> Result<Option<VmInfo>, PgvxError>;
    async fn list_vms(&self) -> Result<Vec<VmInfo>, PgvxError>;
    async fn list_points(&self) -> Result<Vec<PointInfo>, PgvxError>;
    async fn delete_vm(&self, vm_id: &str, remove_disks: bool) -> Result<(), PgvxError>;
    async fn delete_point(&self, point_id: &str) -> Result<(), PgvxError>;
}
