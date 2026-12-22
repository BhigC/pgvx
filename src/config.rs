use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::backend::VmSize;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgvxConfig {
    pub listen_addr: SocketAddr,
    pub api_addr: SocketAddr,
    pub db_path: PathBuf,
    pub network_name: String,
    pub postgres_image: String,
    pub postgres_port: u16,
    pub default_idle_timeout_secs: u64,
    pub default_size: VmSize,
    pub startup_timeout_ms: u64,
    pub max_startup_bytes: usize,
}

impl Default for PgvxConfig {
    fn default() -> Self {
        Self {
            listen_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 5432),
            api_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7432),
            db_path: PathBuf::from("pgvx.db"),
            network_name: "pgvx-net".to_string(),
            postgres_image: "docker.io/library/postgres:17".to_string(),
            postgres_port: 5432,
            default_idle_timeout_secs: 300,
            default_size: VmSize {
                vcpus: 2,
                memory_mib: 2048,
                max_vcpus: 8,
                max_memory_mib: 8192,
            },
            startup_timeout_ms: 5000,
            max_startup_bytes: 10_000,
        }
    }
}
