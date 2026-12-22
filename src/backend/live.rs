use std::net::{IpAddr, Ipv4Addr};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio_stream::StreamExt;
use virtax::{
    Arrival, Bytes, Client, DiskState, Ended, Exec, Machine, Most, Net, Phase, Point, PointState,
    RemoveDisks, Size, Written,
};

use crate::backend::{ExecResult, PointInfo, VirtaxBackend, VmInfo, VmSize, VmState};
use crate::error::PgvxError;

const DEFAULT_POSTGRES_PASSWORD: &str = "postgres";
const DEFAULT_PGDATA: &str = "/var/lib/postgresql/data/pgdata";
const PGVX_CONF_PATH: &str = "/etc/postgresql/pgvx.conf";
const INITDB_INCLUDE_SCRIPT_PATH: &str = "/docker-entrypoint-initdb.d/00-pgvx.sh";
const INITDB_INCLUDE_SCRIPT: &str = "#!/bin/sh\nset -eu\nif ! grep -qF \"include_if_exists = '/etc/postgresql/pgvx.conf'\" \"$PGDATA/postgresql.conf\"; then\n    printf \"\\ninclude_if_exists = '/etc/postgresql/pgvx.conf'\\n\" >> \"$PGDATA/postgresql.conf\"\nfi\n";
const POSTGRES_BOOTSTRAP_CMD: &str = "while [ ! -f /etc/postgresql/pgvx.conf ] || [ ! -f /docker-entrypoint-initdb.d/00-pgvx.sh ]; do sleep 0.05; done; exec docker-entrypoint.sh postgres";
const POSTGRES_READY_TIMEOUT: Duration = Duration::from_secs(60);
const POSTGRES_READY_POLL_INTERVAL: Duration = Duration::from_millis(250);
const MIB_BYTES: u64 = 1024 * 1024;
const PRIMARY_NET_NAME: &str = "main";

/// Live `VirtaxBackend` implementation backed by the `virtax` v0.1.18 Rust SDK.
#[derive(Clone)]
pub struct LiveVirtaxBackend {
    client: Client,
    postgres_password: String,
}

impl std::fmt::Debug for LiveVirtaxBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveVirtaxBackend")
            .field("client", &self.client)
            .field("postgres_password", &"<redacted>")
            .finish()
    }
}

impl LiveVirtaxBackend {
    pub fn new(client: Client) -> Self {
        Self {
            client,
            postgres_password: DEFAULT_POSTGRES_PASSWORD.to_string(),
        }
    }

    pub fn with_postgres_password(mut self, password: impl Into<String>) -> Self {
        self.postgres_password = password.into();
        self
    }

    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Connects to Virtax using `VIRTAX_API` and `VIRTAX_API_KEY`.
    ///
    /// Both variables must be set and non-empty before connecting so missing credentials fail
    /// immediately instead of opening an unauthenticated signing-in client.
    pub async fn from_env() -> Result<Self, PgvxError> {
        let api = std::env::var("VIRTAX_API").ok();
        let api_key = std::env::var("VIRTAX_API_KEY").ok();
        validate_required_env(api.as_deref(), api_key.as_deref())?;

        let client = Client::from_env().await.map_err(map_virtax_err)?;
        let postgres_password = std::env::var("PGVX_POSTGRES_PASSWORD")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| DEFAULT_POSTGRES_PASSWORD.to_string());
        Ok(Self {
            client,
            postgres_password,
        })
    }

    async fn wait_for_postgres_ready(&self, vm_id: &str) -> Result<(), PgvxError> {
        let cmd = vec![
            "pg_isready".to_string(),
            "-h".to_string(),
            "127.0.0.1".to_string(),
            "-p".to_string(),
            "5432".to_string(),
            "-U".to_string(),
            "postgres".to_string(),
        ];
        let deadline = Instant::now() + POSTGRES_READY_TIMEOUT;
        loop {
            let last_detail = match self.exec_in_vm(vm_id, &cmd).await {
                Ok(res) if res.exit_code == 0 => return Ok(()),
                Ok(res) => format!(
                    "exit {}: {} {}",
                    res.exit_code,
                    res.stdout.trim(),
                    res.stderr.trim()
                ),
                Err(err) => err.to_string(),
            };
            if Instant::now() >= deadline {
                return Err(PgvxError::Timeout(format!(
                    "postgres did not become ready on vm {vm_id} within {POSTGRES_READY_TIMEOUT:?} (last: {last_detail})"
                )));
            }
            tokio::time::sleep(POSTGRES_READY_POLL_INTERVAL).await;
        }
    }

    async fn cleanup_vm_best_effort(&self, vm_id: &str, remove_disks: bool) {
        if let Err(err) = self.delete_vm(vm_id, remove_disks).await {
            tracing::warn!(
                vm_id = %vm_id,
                error = %err,
                "failed to clean up Virtax VM after error"
            );
        }
    }

    async fn cleanup_disk_best_effort(&self, disk_id: &virtax::DiskId) {
        if let Err(err) = self.client.disk(disk_id).remove().await {
            tracing::warn!(
                disk_id = %disk_id,
                error = %err,
                "failed to clean up Virtax disk after error"
            );
        }
    }
}

#[async_trait]
impl VirtaxBackend for LiveVirtaxBackend {
    async fn ensure_network(&self, name: &str) -> Result<String, PgvxError> {
        let existing = self
            .client
            .networks()
            .list()
            .name(name)
            .await
            .map_err(map_virtax_err)?;
        if let Some(net) = existing.into_iter().find(|n| n.name == name) {
            return Ok(net.id.to_string());
        }

        let created = self
            .client
            .networks()
            .create()
            .name(name)
            .await
            .map_err(map_virtax_err)?;
        Ok(created.id.to_string())
    }

    async fn create_postgres_vm(
        &self,
        name: &str,
        network_id: &str,
        image: &str,
        size: VmSize,
        pg_conf: &str,
    ) -> Result<VmInfo, PgvxError> {
        if size.vcpus > size.max_vcpus || size.memory_mib > size.max_memory_mib {
            return Err(PgvxError::ResizeOutOfBounds {
                requested_vcpus: size.vcpus,
                requested_memory_mib: size.memory_mib,
                max_vcpus: size.max_vcpus,
                max_memory_mib: size.max_memory_mib,
            });
        }

        let disk = self
            .client
            .disks()
            .from_image(image)
            .name(format!("{name}-boot"))
            .wait()
            .await
            .map_err(map_virtax_err)?;

        match disk.state {
            DiskState::Ready => {}
            DiskState::Failed { why } => {
                self.cleanup_disk_best_effort(&disk.id).await;
                return Err(PgvxError::Backend(format!(
                    "failed to build boot disk from image '{image}': {why}"
                )));
            }
            DiskState::Making { waiting } => {
                self.cleanup_disk_best_effort(&disk.id).await;
                return Err(PgvxError::Backend(format!(
                    "boot disk '{}' is not ready: {}",
                    disk.id,
                    waiting.unwrap_or_else(|| "still making".to_string())
                )));
            }
        }

        let vm_size = Size::new(size.vcpus, Bytes::mib(u64::from(size.memory_mib))).most(
            Most::new()
                .cpus(size.max_vcpus)
                .memory(Bytes::mib(u64::from(size.max_memory_mib))),
        );

        let arrival = match self
            .client
            .machines()
            .create_oci(&disk.id, vm_size)
            .name(name)
            .net(Net::new(PRIMARY_NET_NAME, network_id))
            .env("POSTGRES_PASSWORD", self.postgres_password.clone())
            .env("PGDATA", DEFAULT_PGDATA)
            .command(["sh", "-c", POSTGRES_BOOTSTRAP_CMD])
            .wait()
            .await
        {
            Ok(arrival) => arrival,
            Err(err) => {
                self.cleanup_disk_best_effort(&disk.id).await;
                return Err(map_virtax_err(err));
            }
        };

        let machine = match expect_arrived(arrival, "create_oci") {
            Ok(machine) => machine,
            Err((maybe_id, err)) => {
                if let Some(id) = maybe_id {
                    self.cleanup_vm_best_effort(&id, true).await;
                } else {
                    self.cleanup_disk_best_effort(&disk.id).await;
                }
                return Err(err);
            }
        };
        let vm_id = machine.id.to_string();

        let setup_res = async {
            let fs = self.client.machine(&machine).fs().user("0");
            let conf_bytes = pg_conf.as_bytes().to_vec();
            let conf_len = conf_bytes.len() as u64;
            fs.write(
                PGVX_CONF_PATH,
                tokio_stream::once(conf_bytes),
                Some(0o644),
                Some(Bytes::new(conf_len)),
            )
            .await
            .map_err(map_virtax_err)?;

            let script_bytes = INITDB_INCLUDE_SCRIPT.as_bytes().to_vec();
            let script_len = script_bytes.len() as u64;
            fs.write(
                INITDB_INCLUDE_SCRIPT_PATH,
                tokio_stream::once(script_bytes),
                Some(0o755),
                Some(Bytes::new(script_len)),
            )
            .await
            .map_err(map_virtax_err)?;

            self.wait_for_postgres_ready(&vm_id).await?;

            let live = self
                .client
                .machines()
                .get(&machine)
                .await
                .map_err(map_virtax_err)?;
            machine_to_vm_info(&live)
        }
        .await;

        match setup_res {
            Ok(vm_info) => Ok(vm_info),
            Err(err) => {
                self.cleanup_vm_best_effort(&vm_id, true).await;
                Err(err)
            }
        }
    }

    async fn capture_point(&self, vm_id: &str, name: &str) -> Result<PointInfo, PgvxError> {
        let point = self
            .client
            .machine(vm_id)
            .capture()
            .name(name)
            .wait()
            .await
            .map_err(map_virtax_err)?;

        match &point.state {
            PointState::Ready => Ok(point_to_point_info(&point)),
            PointState::Failed { why } => Err(PgvxError::Backend(format!(
                "point capture failed on vm '{vm_id}': {why}"
            ))),
            PointState::Keeping => Err(PgvxError::Backend(format!(
                "point '{}' is still keeping after wait",
                point.id
            ))),
        }
    }

    async fn fork_from_point(
        &self,
        point_id: &str,
        name: &str,
        network_id: &str,
    ) -> Result<VmInfo, PgvxError> {
        let boot = self
            .client
            .point(point_id)
            .boot_disk()
            .await
            .map_err(map_virtax_err)?;

        let arrival = match self
            .client
            .machines()
            .create_from_point(point_id, &boot.id)
            .name(name)
            .net(Net::new(PRIMARY_NET_NAME, network_id))
            .wait()
            .await
        {
            Ok(arrival) => arrival,
            Err(err) => {
                self.cleanup_disk_best_effort(&boot.id).await;
                return Err(map_virtax_err(err));
            }
        };

        let machine = match expect_arrived(arrival, "create_from_point") {
            Ok(machine) => machine,
            Err((maybe_id, err)) => {
                if let Some(id) = maybe_id {
                    self.cleanup_vm_best_effort(&id, true).await;
                } else {
                    self.cleanup_disk_best_effort(&boot.id).await;
                }
                return Err(err);
            }
        };

        let vm_id = machine.id.to_string();
        match machine_to_vm_info(&machine) {
            Ok(vm_info) => Ok(vm_info),
            Err(err) => {
                self.cleanup_vm_best_effort(&vm_id, true).await;
                Err(err)
            }
        }
    }

    async fn hibernate_vm(&self, vm_id: &str) -> Result<(), PgvxError> {
        let arrival = self
            .client
            .machine(vm_id)
            .hibernate()
            .wait()
            .await
            .map_err(map_virtax_err)?;
        expect_arrived(arrival, "hibernate")
            .map(|_| ())
            .map_err(|(_, err)| err)
    }

    async fn wake_vm(&self, vm_id: &str) -> Result<VmInfo, PgvxError> {
        let arrival = self
            .client
            .machine(vm_id)
            .wake()
            .wait()
            .await
            .map_err(map_virtax_err)?;
        let machine = expect_arrived(arrival, "wake").map_err(|(_, err)| err)?;
        machine_to_vm_info(&machine)
    }

    async fn resize_vm(
        &self,
        vm_id: &str,
        vcpus: u32,
        memory_mib: u32,
    ) -> Result<VmInfo, PgvxError> {
        let current = self
            .client
            .machines()
            .get(vm_id)
            .await
            .map_err(map_virtax_err)?;
        let current_info = machine_to_vm_info(&current)?;
        if vcpus > current_info.size.max_vcpus || memory_mib > current_info.size.max_memory_mib {
            return Err(PgvxError::ResizeOutOfBounds {
                requested_vcpus: vcpus,
                requested_memory_mib: memory_mib,
                max_vcpus: current_info.size.max_vcpus,
                max_memory_mib: current_info.size.max_memory_mib,
            });
        }

        let updated = self
            .client
            .machine(vm_id)
            .resize()
            .cpus(vcpus)
            .memory(Bytes::mib(u64::from(memory_mib)))
            .await
            .map_err(map_virtax_err)?;
        machine_to_vm_info(&updated)
    }

    async fn exec_in_vm(&self, vm_id: &str, cmd: &[String]) -> Result<ExecResult, PgvxError> {
        if cmd.is_empty() {
            return Err(PgvxError::Config(
                "exec command must contain at least a program name".to_string(),
            ));
        }

        let mut stream = self
            .client
            .machine(vm_id)
            .exec(Exec::new(cmd.iter().cloned()), tokio_stream::empty())
            .await
            .map_err(map_virtax_err)?;

        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut exit_code: Option<i32> = None;

        while let Some(item) = stream.next().await {
            match item.map_err(map_virtax_err)? {
                Written::Output(bytes) => stdout.extend_from_slice(&bytes),
                Written::Errors(bytes) => stderr.extend_from_slice(&bytes),
                Written::Exited(Ended::Code(code)) => exit_code = Some(code),
                Written::Exited(Ended::Signal(sig)) => {
                    if !stderr.is_empty() {
                        stderr.push(b'\n');
                    }
                    stderr.extend_from_slice(format!("terminated by signal {sig}").as_bytes());
                    exit_code = Some(signal_exit_code(&sig));
                }
                Written::Taken => {
                    return Err(PgvxError::Backend(format!(
                        "exec stream on vm '{vm_id}' was taken over by another caller"
                    )));
                }
                _ => {}
            }
        }

        let exit_code = exit_code.ok_or_else(|| {
            PgvxError::Backend(format!(
                "exec stream on vm '{vm_id}' ended without exit status"
            ))
        })?;

        Ok(ExecResult {
            exit_code,
            stdout: String::from_utf8_lossy(&stdout).into_owned(),
            stderr: String::from_utf8_lossy(&stderr).into_owned(),
        })
    }

    async fn get_vm(&self, vm_id: &str) -> Result<Option<VmInfo>, PgvxError> {
        match self.client.machines().get(vm_id).await {
            Ok(machine) => Ok(Some(machine_to_vm_info(&machine)?)),
            Err(virtax::Error::Missing(virtax::Missing::NoSuchMachine { .. })) => Ok(None),
            Err(err) => Err(map_virtax_err(err)),
        }
    }

    async fn list_vms(&self) -> Result<Vec<VmInfo>, PgvxError> {
        let machines = self
            .client
            .machines()
            .list()
            .await
            .map_err(map_virtax_err)?;
        machines
            .iter()
            .map(|machine| machine_to_vm_info_with_ip_policy(machine, false))
            .collect()
    }

    async fn list_points(&self) -> Result<Vec<PointInfo>, PgvxError> {
        let points = self
            .client
            .points()
            .list()
            .await
            .map_err(map_virtax_err)?;
        Ok(points.iter().map(point_to_point_info).collect())
    }

    async fn delete_vm(&self, vm_id: &str, remove_disks: bool) -> Result<(), PgvxError> {
        let machine = self
            .client
            .machines()
            .get(vm_id)
            .await
            .map_err(map_virtax_err)?;
        if matches!(machine.phase, Phase::Running | Phase::Paused) {
            let arrival = self
                .client
                .machine(vm_id)
                .stop()
                .force()
                .wait()
                .await
                .map_err(map_virtax_err)?;
            expect_arrived(arrival, "stop").map_err(|(_, err)| err)?;
        }

        let req = self.client.machine(vm_id).remove();
        let req = if remove_disks {
            req.disks(RemoveDisks::All)
        } else {
            req
        };
        req.await.map_err(map_virtax_err)?;
        Ok(())
    }

    async fn delete_point(&self, point_id: &str) -> Result<(), PgvxError> {
        match self.client.point(point_id).remove().await {
            Ok(_) => Ok(()),
            Err(virtax::Error::Missing(virtax::Missing::NoSuchPoint { .. })) => {
                Err(PgvxError::PointNotFound(point_id.to_string()))
            }
            Err(err) => Err(map_virtax_err(err)),
        }
    }
}

fn validate_required_env(api: Option<&str>, api_key: Option<&str>) -> Result<(), PgvxError> {
    if api.map(str::trim).unwrap_or("").is_empty() {
        return Err(PgvxError::Config(
            "VIRTAX_API is not set; export VIRTAX_API and VIRTAX_API_KEY (or pass --mock / set PGVX_MOCK=1)"
                .to_string(),
        ));
    }
    if api_key.map(str::trim).unwrap_or("").is_empty() {
        return Err(PgvxError::Config(
            "VIRTAX_API_KEY is not set; export VIRTAX_API and VIRTAX_API_KEY (or pass --mock / set PGVX_MOCK=1)"
                .to_string(),
        ));
    }
    Ok(())
}

fn map_virtax_err(err: virtax::Error) -> PgvxError {
    PgvxError::Backend(err.to_string())
}

fn expect_arrived(arrival: Arrival, action: &str) -> Result<Machine, (Option<String>, PgvxError)> {
    match arrival {
        Arrival::Arrived(machine) => Ok(machine),
        Arrival::CalledOff {
            machine,
            doing,
            why,
        } => Err((
            Some(machine.id.to_string()),
            PgvxError::Backend(format!(
                "virtax {action} ({doing}) on machine '{}' was called off: {why}",
                machine.id
            )),
        )),
        Arrival::Overtaken(machine) => Err((
            Some(machine.id.to_string()),
            PgvxError::Backend(format!(
                "virtax {action} on machine '{}' was overtaken (now wanted {})",
                machine.id, machine.wanted
            )),
        )),
    }
}

fn machine_to_vm_info(machine: &Machine) -> Result<VmInfo, PgvxError> {
    machine_to_vm_info_with_ip_policy(machine, true)
}

fn machine_to_vm_info_with_ip_policy(machine: &Machine, require_ip: bool) -> Result<VmInfo, PgvxError> {
    let state = match machine.phase {
        Phase::Running => VmState::Running,
        Phase::Hibernated => VmState::Hibernated,
        Phase::Stopped | Phase::Paused | _ => VmState::Stopped,
    };

    let raw_ip = machine
        .shape
        .nets()
        .find_map(|net| net.address.as_deref());
    let private_ip = parse_net_ip(raw_ip, state, machine.id.as_str(), require_ip)?;

    let memory_mib = bytes_to_mib_u32(machine.shape.memory);
    let max_vcpus = machine
        .shape
        .most
        .and_then(|most| most.cpus)
        .unwrap_or(machine.shape.cpus)
        .max(machine.shape.cpus);
    let max_memory_mib = machine
        .shape
        .most
        .and_then(|most| most.memory)
        .map(bytes_to_mib_u32)
        .unwrap_or(memory_mib)
        .max(memory_mib);

    // Virtax v0.1.18 exposes worker-level `memory_in_use` and cluster-level `memory_used`,
    // not per-VM host RSS on `Machine`, so report 0 instead of conflating configured RAM with RSS.
    Ok(VmInfo {
        id: machine.id.to_string(),
        name: machine.name.clone(),
        private_ip,
        state,
        size: VmSize {
            vcpus: machine.shape.cpus,
            memory_mib,
            max_vcpus,
            max_memory_mib,
        },
        memory_rss_mib: 0,
    })
}

fn point_to_point_info(point: &Point) -> PointInfo {
    let created_at = point
        .made
        .map(|t| DateTime::<Utc>::from(t).to_rfc3339())
        .unwrap_or_else(|| Utc::now().to_rfc3339());
    PointInfo {
        id: point.id.to_string(),
        name: point.name.clone(),
        source_vm_id: point.of.to_string(),
        created_at,
    }
}

fn parse_net_ip(
    raw: Option<&str>,
    state: VmState,
    machine_id: &str,
    require_ip: bool,
) -> Result<IpAddr, PgvxError> {
    match raw {
        Some(addr) => {
            let host = addr.split('/').next().unwrap_or(addr).trim();
            host.parse::<IpAddr>().map_err(|err| {
                PgvxError::Backend(format!(
                    "invalid private IP '{addr}' on machine '{machine_id}': {err}"
                ))
            })
        }
        None if state == VmState::Running && require_ip => Err(PgvxError::Backend(format!(
            "running machine '{machine_id}' has no assigned private IP address"
        ))),
        None => {
            if state == VmState::Running {
                tracing::warn!(
                    machine_id = %machine_id,
                    "running Virtax machine has no assigned private IP; reporting 0.0.0.0"
                );
            }
            Ok(IpAddr::V4(Ipv4Addr::UNSPECIFIED))
        }
    }
}

fn bytes_to_mib_u32(bytes: Bytes) -> u32 {
    u32::try_from(bytes.get() / MIB_BYTES).unwrap_or(u32::MAX)
}

fn signal_exit_code(signal: &str) -> i32 {
    if let Ok(num) = signal.parse::<i32>() {
        return 128_i32.saturating_add(num);
    }
    match signal.trim().trim_start_matches("SIG").to_ascii_uppercase().as_str() {
        "HUP" => 129,
        "INT" => 130,
        "QUIT" => 131,
        "KILL" => 137,
        "TERM" => 143,
        _ => 128,
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr};

    use virtax::Bytes;

    use super::{bytes_to_mib_u32, parse_net_ip, signal_exit_code, validate_required_env};
    use crate::backend::VmState;

    #[test]
    fn test_validate_required_env_rejects_missing_or_blank() {
        assert!(validate_required_env(None, Some("secret")).is_err());
        assert!(validate_required_env(Some("  "), Some("secret")).is_err());
        assert!(validate_required_env(Some("https://api.example"), None).is_err());
        assert!(validate_required_env(Some("https://api.example"), Some("")).is_err());
        assert!(validate_required_env(Some("https://api.example"), Some("secret")).is_ok());
    }

    #[test]
    fn test_parse_net_ip_handles_plain_cidr_and_missing() {
        assert_eq!(
            parse_net_ip(Some("10.88.0.5"), VmState::Running, "mch_1", true).unwrap(),
            IpAddr::V4(Ipv4Addr::new(10, 88, 0, 5))
        );
        assert_eq!(
            parse_net_ip(Some("10.88.0.6/24"), VmState::Running, "mch_2", true).unwrap(),
            IpAddr::V4(Ipv4Addr::new(10, 88, 0, 6))
        );
        assert!(parse_net_ip(None, VmState::Running, "mch_3", true).is_err());
        assert_eq!(
            parse_net_ip(None, VmState::Running, "mch_3", false).unwrap(),
            IpAddr::V4(Ipv4Addr::UNSPECIFIED)
        );
        assert_eq!(
            parse_net_ip(None, VmState::Hibernated, "mch_4", true).unwrap(),
            IpAddr::V4(Ipv4Addr::UNSPECIFIED)
        );
    }

    #[test]
    fn test_bytes_to_mib_and_signal_exit_code() {
        assert_eq!(bytes_to_mib_u32(Bytes::gib(4)), 4096);
        assert_eq!(signal_exit_code("SIGTERM"), 143);
        assert_eq!(signal_exit_code("KILL"), 137);
        assert_eq!(signal_exit_code("9"), 137);
        assert_eq!(signal_exit_code("UNKNOWN"), 128);
    }
}
