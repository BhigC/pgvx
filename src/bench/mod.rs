use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Instant;

use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::backend::VirtaxBackend;
use crate::cluster::ClusterController;
use crate::cluster::postgres::{
    psql_exec_commands, psql_single_command, render_postgresql_conf, sql_reload_for_size,
    sql_terminate_orphaned_backends,
};
use crate::config::PgvxConfig;
use crate::error::PgvxError;
use crate::lab::explain::{ExplainMetrics, parse_explain_json};
use crate::store::Store;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WarmVsColdResult {
    pub warm_fork_ms: f64,
    pub warm_latency_ms: f64,
    pub warm_explain: Option<ExplainMetrics>,
    pub cold_boot_ms: f64,
    pub cold_latency_ms: f64,
    pub cold_explain: Option<ExplainMetrics>,
    pub cold_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FanoutResult {
    pub requested: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub total_wall_ms: f64,
    pub per_vm_ms: Vec<f64>,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub total_rss_mib: u64,
    pub avg_rss_mib: f64,
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WakeResult {
    pub vm_id: String,
    pub hibernate_ms: f64,
    pub wake_ms: f64,
    pub query_ms: f64,
    pub first_query_explain: Option<ExplainMetrics>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResizeResult {
    pub vm_id: String,
    pub from_vcpus: u32,
    pub from_memory_mib: u32,
    pub to_vcpus: u32,
    pub to_memory_mib: u32,
    pub resize_ms: f64,
    pub reload_ms: f64,
    pub post_resize_query_ms: f64,
    pub post_resize_explain: Option<ExplainMetrics>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BenchReport {
    pub warm_vs_cold: WarmVsColdResult,
    pub fanout: FanoutResult,
    pub wake: WakeResult,
    pub resize: ResizeResult,
}

/// Runs the four pgvx benchmarks (warm vs cold, concurrent fan-out, hibernate/wake, and live resize)
/// against a single snapshot `Point` captured from `source_branch`.
#[derive(Clone)]
pub struct BenchSuite {
    config: PgvxConfig,
    controller: ClusterController,
    backend: Arc<dyn VirtaxBackend>,
    store: Store,
}

impl BenchSuite {
    pub fn new(
        config: PgvxConfig,
        controller: ClusterController,
        backend: Arc<dyn VirtaxBackend>,
        store: Store,
    ) -> Self {
        Self {
            config,
            controller,
            backend,
            store,
        }
    }

    pub async fn run_all(
        &self,
        source_branch: &str,
        fanout_n: usize,
        workload_sql: &str,
    ) -> Result<BenchReport, PgvxError> {
        let workload = workload_sql.trim().trim_end_matches(';').trim();
        if workload.is_empty() {
            return Err(PgvxError::Config(
                "workload_sql must not be empty".to_string(),
            ));
        }

        let network_id = self
            .backend
            .ensure_network(&self.config.network_name)
            .await?;
        let explain_sql = format!("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {workload};");
        let point_name = format!("bench-{}", Uuid::new_v4());
        let point = self
            .controller
            .capture_point(source_branch, &point_name)
            .await?;

        let result = self
            .run_all_with_point(&point.id, &network_id, fanout_n, &explain_sql)
            .await;

        if let Err(err) = self.backend.delete_point(&point.id).await {
            tracing::warn!(
                point_id = %point.id,
                error = %err,
                "failed to delete temporary benchmark point from backend"
            );
        }
        if let Err(err) = self.store.delete_point(&point.id) {
            tracing::warn!(
                point_id = %point.id,
                error = %err,
                "failed to delete temporary benchmark point from store"
            );
        }

        result
    }

    async fn run_all_with_point(
        &self,
        point_id: &str,
        network_id: &str,
        fanout_n: usize,
        explain_sql: &str,
    ) -> Result<BenchReport, PgvxError> {
        let warm_vs_cold = self
            .bench_warm_vs_cold(point_id, network_id, explain_sql)
            .await?;
        let fanout = self.bench_fanout(point_id, network_id, fanout_n).await?;
        let wake = self.bench_wake(point_id, network_id, explain_sql).await?;
        let resize = self.bench_resize(point_id, network_id, explain_sql).await?;

        Ok(BenchReport {
            warm_vs_cold,
            fanout,
            wake,
            resize,
        })
    }

    async fn bench_warm_vs_cold(
        &self,
        point_id: &str,
        network_id: &str,
        explain_sql: &str,
    ) -> Result<WarmVsColdResult, PgvxError> {
        let suffix = short_id();
        let warm_start = Instant::now();
        let warm_vm = self
            .backend
            .fork_from_point(point_id, &format!("pgvx-bench-warm-{suffix}"), network_id)
            .await?;
        let warm_fork_ms = warm_start.elapsed().as_secs_f64() * 1000.0;

        let warm_res = async {
            cleanup_orphaned(self.backend.as_ref(), &warm_vm.id).await?;
            run_explain(self.backend.as_ref(), &warm_vm.id, explain_sql).await
        }
        .await;
        delete_vm_best_effort(self.backend.as_ref(), &warm_vm.id, "warm bench").await;
        let (warm_latency_ms, warm_explain) = warm_res?;

        let pg_conf = render_postgresql_conf(&self.config.default_size);
        let cold_start = Instant::now();
        let cold_vm = self
            .backend
            .create_postgres_vm(
                &format!("pgvx-bench-cold-{suffix}"),
                network_id,
                &self.config.postgres_image,
                self.config.default_size.clone(),
                &pg_conf,
            )
            .await?;
        let cold_boot_ms = cold_start.elapsed().as_secs_f64() * 1000.0;

        let cold_res = run_explain(self.backend.as_ref(), &cold_vm.id, explain_sql).await;
        delete_vm_best_effort(self.backend.as_ref(), &cold_vm.id, "cold bench").await;
        let (cold_latency_ms, cold_explain, cold_error) = match cold_res {
            Ok((ms, explain)) => (ms, explain, None),
            Err(err) => (0.0, None, Some(err.to_string())),
        };

        Ok(WarmVsColdResult {
            warm_fork_ms,
            warm_latency_ms,
            warm_explain,
            cold_boot_ms,
            cold_latency_ms,
            cold_explain,
            cold_error,
        })
    }

    async fn bench_fanout(
        &self,
        point_id: &str,
        network_id: &str,
        fanout_n: usize,
    ) -> Result<FanoutResult, PgvxError> {
        if fanout_n == 0 {
            return Ok(FanoutResult {
                requested: 0,
                succeeded: 0,
                failed: 0,
                total_wall_ms: 0.0,
                per_vm_ms: Vec::new(),
                p50_ms: 0.0,
                p95_ms: 0.0,
                total_rss_mib: 0,
                avg_rss_mib: 0.0,
                errors: Vec::new(),
            });
        }

        let suffix = short_id();
        let wall_start = Instant::now();
        let mut join_set = JoinSet::new();
        for idx in 0..fanout_n {
            let backend = self.backend.clone();
            let point_id = point_id.to_string();
            let network_id = network_id.to_string();
            let vm_name = format!("pgvx-bench-fanout-{suffix}-{idx}");
            join_set.spawn(async move {
                let start = Instant::now();
                let res = backend.fork_from_point(&point_id, &vm_name, &network_id).await;
                let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
                (elapsed_ms, res)
            });
        }

        let mut per_vm_ms = Vec::with_capacity(fanout_n);
        let mut created_ids = Vec::with_capacity(fanout_n);
        let mut total_rss_mib = 0u64;
        let mut errors = Vec::new();

        while let Some(joined) = join_set.join_next().await {
            match joined {
                Ok((elapsed_ms, Ok(vm))) => {
                    per_vm_ms.push(elapsed_ms);
                    total_rss_mib = total_rss_mib.saturating_add(vm.memory_rss_mib);
                    created_ids.push(vm.id);
                }
                Ok((_, Err(err))) => errors.push(err.to_string()),
                Err(err) => errors.push(format!("fanout task join error: {err}")),
            }
        }
        let total_wall_ms = wall_start.elapsed().as_secs_f64() * 1000.0;

        for vm_id in &created_ids {
            delete_vm_best_effort(self.backend.as_ref(), vm_id, "fanout bench").await;
        }

        let succeeded = created_ids.len();
        let failed = fanout_n.saturating_sub(succeeded);
        let p50_ms = percentile_ms(&per_vm_ms, 50.0);
        let p95_ms = percentile_ms(&per_vm_ms, 95.0);
        let avg_rss_mib = if succeeded == 0 {
            0.0
        } else {
            total_rss_mib as f64 / succeeded as f64
        };

        Ok(FanoutResult {
            requested: fanout_n,
            succeeded,
            failed,
            total_wall_ms,
            per_vm_ms,
            p50_ms,
            p95_ms,
            total_rss_mib,
            avg_rss_mib,
            errors,
        })
    }

    async fn bench_wake(
        &self,
        point_id: &str,
        network_id: &str,
        explain_sql: &str,
    ) -> Result<WakeResult, PgvxError> {
        let vm = self
            .backend
            .fork_from_point(
                point_id,
                &format!("pgvx-bench-wake-{}", short_id()),
                network_id,
            )
            .await?;
        let vm_id = vm.id;

        let res = async {
            let hib_start = Instant::now();
            self.backend.hibernate_vm(&vm_id).await?;
            let hibernate_ms = hib_start.elapsed().as_secs_f64() * 1000.0;

            let wake_start = Instant::now();
            self.backend.wake_vm(&vm_id).await?;
            let wake_ms = wake_start.elapsed().as_secs_f64() * 1000.0;

            cleanup_orphaned(self.backend.as_ref(), &vm_id).await?;
            let (query_ms, first_query_explain) =
                run_explain(self.backend.as_ref(), &vm_id, explain_sql).await?;

            Ok::<_, PgvxError>(WakeResult {
                vm_id: vm_id.clone(),
                hibernate_ms,
                wake_ms,
                query_ms,
                first_query_explain,
            })
        }
        .await;

        delete_vm_best_effort(self.backend.as_ref(), &vm_id, "wake bench").await;
        res
    }

    async fn bench_resize(
        &self,
        point_id: &str,
        network_id: &str,
        explain_sql: &str,
    ) -> Result<ResizeResult, PgvxError> {
        let vm = self
            .backend
            .fork_from_point(
                point_id,
                &format!("pgvx-bench-resize-{}", short_id()),
                network_id,
            )
            .await?;
        let vm_id = vm.id;
        let from_vcpus = vm.size.vcpus;
        let from_memory_mib = vm.size.memory_mib;
        let to_vcpus = vm.size.vcpus.saturating_mul(2).min(vm.size.max_vcpus).max(1);
        let to_memory_mib = vm
            .size
            .memory_mib
            .saturating_mul(2)
            .min(vm.size.max_memory_mib)
            .max(1);

        let res = async {
            cleanup_orphaned(self.backend.as_ref(), &vm_id).await?;

            let resize_start = Instant::now();
            self.backend
                .resize_vm(&vm_id, to_vcpus, to_memory_mib)
                .await?;
            let resize_ms = resize_start.elapsed().as_secs_f64() * 1000.0;

            let reload_sql = sql_reload_for_size(to_vcpus, to_memory_mib);
            let reload_cmd = psql_exec_commands(&reload_sql);
            let reload_start = Instant::now();
            let reload_res = self.backend.exec_in_vm(&vm_id, &reload_cmd).await?;
            let reload_ms = reload_start.elapsed().as_secs_f64() * 1000.0;
            if reload_res.exit_code != 0 {
                return Err(PgvxError::Sql(format!(
                    "postgres reload after benchmark resize failed (exit {}): {}",
                    reload_res.exit_code,
                    reload_res.stderr.trim()
                )));
            }

            let (post_resize_query_ms, post_resize_explain) =
                run_explain(self.backend.as_ref(), &vm_id, explain_sql).await?;

            Ok::<_, PgvxError>(ResizeResult {
                vm_id: vm_id.clone(),
                from_vcpus,
                from_memory_mib,
                to_vcpus,
                to_memory_mib,
                resize_ms,
                reload_ms,
                post_resize_query_ms,
                post_resize_explain,
            })
        }
        .await;

        delete_vm_best_effort(self.backend.as_ref(), &vm_id, "resize bench").await;
        res
    }
}

/// Formats a `BenchReport` as a GitHub-flavored Markdown report.
pub fn format_bench_markdown(report: &BenchReport) -> String {
    let mut out = String::new();
    out.push_str("# pgvx Benchmark Report\n\n");

    out.push_str("## Warm Fork vs Cold Start\n\n");
    out.push_str("| Path | Provision (ms) | Query (ms) | Cache Hit % | Status |\n");
    out.push_str("| --- | ---: | ---: | ---: | --- |\n");
    let _ = writeln!(
        out,
        "| Warm fork | {:.2} | {:.2} | {} | ok |",
        report.warm_vs_cold.warm_fork_ms,
        report.warm_vs_cold.warm_latency_ms,
        fmt_hit_ratio(&report.warm_vs_cold.warm_explain),
    );
    let cold_status = match report.warm_vs_cold.cold_error.as_deref() {
        None => "ok".to_string(),
        Some(err) => err
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .replace('|', "\\|"),
    };
    let _ = writeln!(
        out,
        "| Cold start | {:.2} | {:.2} | {} | {} |\n",
        report.warm_vs_cold.cold_boot_ms,
        report.warm_vs_cold.cold_latency_ms,
        fmt_hit_ratio(&report.warm_vs_cold.cold_explain),
        cold_status,
    );

    out.push_str("## Concurrent Fan-out\n\n");
    out.push_str(
        "| Requested | Succeeded | Failed | Wall (ms) | p50 (ms) | p95 (ms) | Total RSS (MiB) | Avg RSS (MiB) |\n",
    );
    out.push_str("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n");
    let _ = writeln!(
        out,
        "| {} | {} | {} | {:.2} | {:.2} | {:.2} | {} | {:.1} |\n",
        report.fanout.requested,
        report.fanout.succeeded,
        report.fanout.failed,
        report.fanout.total_wall_ms,
        report.fanout.p50_ms,
        report.fanout.p95_ms,
        report.fanout.total_rss_mib,
        report.fanout.avg_rss_mib,
    );
    if !report.fanout.errors.is_empty() {
        out.push_str("Errors:\n");
        for err in &report.fanout.errors {
            let _ = writeln!(out, "- {err}");
        }
        out.push('\n');
    }

    out.push_str("## Hibernate / Wake\n\n");
    out.push_str("| Hibernate (ms) | Wake (ms) | First Query (ms) | Cache Hit % |\n");
    out.push_str("| ---: | ---: | ---: | ---: |\n");
    let _ = writeln!(
        out,
        "| {:.2} | {:.2} | {:.2} | {} |\n",
        report.wake.hibernate_ms,
        report.wake.wake_ms,
        report.wake.query_ms,
        fmt_hit_ratio(&report.wake.first_query_explain),
    );

    out.push_str("## Live Resize\n\n");
    out.push_str(
        "| From | To | Resize (ms) | Reload (ms) | Post-Resize Query (ms) | Cache Hit % |\n",
    );
    out.push_str("| --- | --- | ---: | ---: | ---: | ---: |\n");
    let _ = writeln!(
        out,
        "| {} vCPU / {} MiB | {} vCPU / {} MiB | {:.2} | {:.2} | {:.2} | {} |",
        report.resize.from_vcpus,
        report.resize.from_memory_mib,
        report.resize.to_vcpus,
        report.resize.to_memory_mib,
        report.resize.resize_ms,
        report.resize.reload_ms,
        report.resize.post_resize_query_ms,
        fmt_hit_ratio(&report.resize.post_resize_explain),
    );

    out
}

async fn cleanup_orphaned(backend: &dyn VirtaxBackend, vm_id: &str) -> Result<(), PgvxError> {
    let cmd = psql_single_command(sql_terminate_orphaned_backends());
    let res = backend.exec_in_vm(vm_id, &cmd).await?;
    if res.exit_code != 0 {
        return Err(PgvxError::Sql(format!(
            "orphan backend cleanup failed on vm {vm_id} (exit {}): {}",
            res.exit_code,
            res.stderr.trim()
        )));
    }
    Ok(())
}

async fn run_explain(
    backend: &dyn VirtaxBackend,
    vm_id: &str,
    explain_sql: &str,
) -> Result<(f64, Option<ExplainMetrics>), PgvxError> {
    let mut cmd = psql_single_command(explain_sql);
    if let Some(pos) = cmd.iter().position(|arg| arg == "-c") {
        cmd.insert(pos, "-At".to_string());
    }
    let start = Instant::now();
    let res = backend.exec_in_vm(vm_id, &cmd).await?;
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    if res.exit_code != 0 {
        return Err(PgvxError::Sql(format!(
            "EXPLAIN failed on vm {vm_id} (exit {}): {}",
            res.exit_code,
            res.stderr.trim()
        )));
    }
    let explain = if res.stdout.trim().is_empty() {
        None
    } else {
        Some(parse_explain_json(&res.stdout)?)
    };
    Ok((elapsed_ms, explain))
}

async fn delete_vm_best_effort(backend: &dyn VirtaxBackend, vm_id: &str, label: &str) {
    if let Err(err) = backend.delete_vm(vm_id, true).await {
        tracing::warn!(
            vm_id = %vm_id,
            bench = label,
            error = %err,
            "failed to delete temporary benchmark VM"
        );
    }
}

fn percentile_ms(samples: &[f64], percentile: f64) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_by(f64::total_cmp);
    let rank = ((percentile / 100.0) * sorted.len() as f64).ceil() as usize;
    let idx = rank.saturating_sub(1).min(sorted.len() - 1);
    sorted[idx]
}

fn fmt_hit_ratio(metrics: &Option<ExplainMetrics>) -> String {
    match metrics {
        Some(m) => format!("{:.1}%", m.cache_hit_ratio * 100.0),
        None => "-".to_string(),
    }
}

fn short_id() -> String {
    Uuid::new_v4().simple().to_string()[..8].to_string()
}
