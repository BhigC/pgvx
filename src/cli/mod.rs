use std::net::SocketAddr;
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};

use crate::config::PgvxConfig;
use crate::lab::VariantSpec;

#[derive(Debug, Parser)]
#[command(name = "pgvx", version, about = "Serverless PostgreSQL branching on Virtax microVMs")]
pub struct Cli {
    #[arg(long, env = "PGVX_LISTEN_ADDR", default_value = "0.0.0.0:5432", global = true)]
    pub listen_addr: SocketAddr,

    #[arg(long, env = "PGVX_API_ADDR", default_value = "127.0.0.1:7432", global = true)]
    pub api_addr: SocketAddr,

    #[arg(long, env = "PGVX_DB", default_value = "pgvx.db", global = true)]
    pub db_path: PathBuf,

    #[arg(long, env = "PGVX_NETWORK", default_value = "pgvx-net", global = true)]
    pub network_name: String,

    #[arg(
        long,
        env = "PGVX_IMAGE",
        default_value = "docker.io/library/postgres:17",
        global = true
    )]
    pub postgres_image: String,

    /// Optional running daemon control API base URL (e.g. http://127.0.0.1:7432).
    #[arg(long, env = "PGVX_API", global = true)]
    pub api: Option<String>,

    /// Use the in-memory MockVirtaxBackend for local smoke runs.
    #[arg(long, env = "PGVX_MOCK", default_value_t = false, global = true)]
    pub mock: bool,

    #[command(subcommand)]
    pub command: Command,
}

impl Cli {
    pub fn to_config(&self) -> PgvxConfig {
        PgvxConfig {
            listen_addr: self.listen_addr,
            api_addr: self.api_addr,
            db_path: self.db_path.clone(),
            network_name: self.network_name.clone(),
            postgres_image: self.postgres_image.clone(),
            ..PgvxConfig::default()
        }
    }
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Initialize the cluster by creating the `main` PostgreSQL branch.
    Init,
    /// Run the Postgres wake-on-connect proxy, HTTP control API, and idle reaper daemon.
    Daemon,
    /// Manage PostgreSQL database branches.
    Branch(BranchCmd),
    /// Manage snapshot points.
    Point(PointCmd),
    /// Run parallel speculative migration labs against a snapshot point.
    Lab(LabCmd),
    /// Run the pgvx benchmark suite and emit a Markdown or JSON report.
    Bench(BenchCmd),
}

#[derive(Debug, Args)]
pub struct BranchCmd {
    #[command(subcommand)]
    pub action: BranchAction,
}

#[derive(Debug, Subcommand)]
pub enum BranchAction {
    List,
    Fork {
        name: String,
        #[arg(long, default_value = "main")]
        from: String,
        #[arg(long)]
        idle_timeout_secs: Option<u64>,
    },
    Delete {
        name: String,
    },
    Hibernate {
        name: String,
    },
    Wake {
        name: String,
    },
    Resize {
        name: String,
        #[arg(long)]
        vcpus: u32,
        #[arg(long)]
        memory_mib: u32,
    },
    Rollback {
        name: String,
        #[arg(long)]
        point: String,
    },
}

#[derive(Debug, Args)]
pub struct PointCmd {
    #[command(subcommand)]
    pub action: PointAction,
}

#[derive(Debug, Subcommand)]
pub enum PointAction {
    List,
    Capture {
        #[arg(long, default_value = "main")]
        branch: String,
        name: String,
    },
}

#[derive(Debug, Args)]
pub struct LabCmd {
    #[command(subcommand)]
    pub action: LabAction,
}

#[derive(Debug, Subcommand)]
pub enum LabAction {
    Run {
        #[arg(long, default_value = "main")]
        source: String,
        #[arg(long)]
        point: Option<String>,
        #[arg(long = "variant", value_parser = parse_variant_arg, required = true)]
        variants: Vec<VariantSpec>,
        #[arg(long)]
        workload: String,
        #[arg(long, default_value_t = false)]
        keep_vms: bool,
        #[arg(long, default_value_t = false)]
        json: bool,
    },
}

#[derive(Debug, Args)]
pub struct BenchCmd {
    #[arg(long, default_value = "main")]
    pub source: String,
    #[arg(long, default_value_t = 10)]
    pub fanout: usize,
    #[arg(long, default_value = "SELECT 1")]
    pub workload: String,
    #[arg(long, default_value_t = false)]
    pub json: bool,
}

pub fn parse_variant_arg(raw: &str) -> Result<VariantSpec, String> {
    let (name, migration_sql) = raw
        .split_once('=')
        .ok_or_else(|| format!("invalid variant '{raw}': expected NAME=SQL"))?;
    let name = name.trim();
    if name.is_empty() {
        return Err(format!("invalid variant '{raw}': name must not be empty"));
    }
    Ok(VariantSpec {
        name: name.to_string(),
        migration_sql: migration_sql.to_string(),
    })
}
