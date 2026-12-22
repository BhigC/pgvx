pub mod explain;

use std::collections::HashSet;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Instant;

use chrono::Utc;
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::backend::VirtaxBackend;
use crate::cluster::ClusterController;
use crate::cluster::postgres::{
    psql_exec_commands, psql_single_command, sql_terminate_orphaned_backends,
};
use crate::error::PgvxError;
use crate::store::{LabRunRecord, LabVariantRecord, Store};

pub use explain::{ExplainMetrics, parse_explain_json};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VariantSpec {
    pub name: String,
    pub migration_sql: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LabSpec {
    pub source_branch: String,
    pub point_id: Option<String>,
    pub variants: Vec<VariantSpec>,
    pub workload_sql: String,
    pub keep_vms: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VariantResult {
    pub name: String,
    pub vm_id: String,
    pub ddl_ms: Option<f64>,
    pub explain: Option<ExplainMetrics>,
    pub ram_delta_mib: Option<i64>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LabRunReport {
    pub run_id: String,
    pub source_branch: String,
    pub point_id: String,
    pub total_wall_ms: f64,
    pub variants: Vec<VariantResult>,
}

/// Runs competing SQL migrations concurrently against warm-RAM forks of a single snapshot `Point`.
#[derive(Clone)]
pub struct MigrationLab {
    controller: ClusterController,
    backend: Arc<dyn VirtaxBackend>,
    store: Store,
    network_id: String,
}

impl MigrationLab {
    pub fn new(
        controller: ClusterController,
        backend: Arc<dyn VirtaxBackend>,
        store: Store,
        network_id: String,
    ) -> Self {
        Self {
            controller,
            backend,
            store,
            network_id,
        }
    }

    pub async fn run(&self, spec: LabSpec) -> Result<LabRunReport, PgvxError> {
        let wall_start = Instant::now();
        let workload = spec.workload_sql.trim().trim_end_matches(';').trim();
        if workload.is_empty() {
            return Err(PgvxError::Config(
                "workload_sql must not be empty".to_string(),
            ));
        }

        let mut seen_names = HashSet::with_capacity(spec.variants.len());
        for variant in &spec.variants {
            if !seen_names.insert(variant.name.as_str()) {
                return Err(PgvxError::Config(format!(
                    "duplicate lab variant name '{}'",
                    variant.name
                )));
            }
        }

        let run_id = format!("lab-{}", Uuid::new_v4());
        let point_id = match spec.point_id {
            Some(id) => {
                if self.store.get_point(&id)?.is_none() {
                    return Err(PgvxError::PointNotFound(id));
                }
                id
            }
            None => {
                let point_name = format!("lab-{run_id}");
                self.controller
                    .capture_point(&spec.source_branch, &point_name)
                    .await?
                    .id
            }
        };

        let explain_sql = format!("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {workload};");
        let run_short = &run_id[..run_id.len().min(12)];

        let mut join_set = JoinSet::new();
        for (idx, variant) in spec.variants.iter().cloned().enumerate() {
            let backend = self.backend.clone();
            let point_id = point_id.clone();
            let network_id = self.network_id.clone();
            let explain_sql = explain_sql.clone();
            let vm_name = format!(
                "pgvx-lab-{run_short}-{idx}-{}",
                sanitize_vm_segment(&variant.name)
            );
            let keep_vms = spec.keep_vms;

            join_set.spawn(async move {
                let res = run_variant(
                    backend,
                    &point_id,
                    &vm_name,
                    &network_id,
                    variant,
                    &explain_sql,
                    keep_vms,
                )
                .await;
                (idx, res)
            });
        }

        // Drain every task before returning any join error so sibling temp VMs still clean up.
        let mut indexed_results = Vec::with_capacity(spec.variants.len());
        let mut first_join_err = None;
        while let Some(joined) = join_set.join_next().await {
            match joined {
                Ok(entry) => indexed_results.push(entry),
                Err(err) => {
                    if first_join_err.is_none() {
                        first_join_err = Some(err);
                    }
                }
            }
        }
        if let Some(err) = first_join_err {
            return Err(PgvxError::Backend(format!("lab variant task failed: {err}")));
        }

        indexed_results.sort_by_key(|(idx, _)| *idx);
        let variants: Vec<VariantResult> =
            indexed_results.into_iter().map(|(_, res)| res).collect();
        let total_wall_ms = wall_start.elapsed().as_secs_f64() * 1000.0;

        let run_record = LabRunRecord {
            id: run_id.clone(),
            source_branch: spec.source_branch.clone(),
            point_id: point_id.clone(),
            workload_sql: spec.workload_sql,
            created_at: Utc::now().to_rfc3339(),
        };
        self.store.insert_lab_run(&run_record)?;
        for (variant_spec, variant_res) in spec.variants.iter().zip(variants.iter()) {
            let variant_record = LabVariantRecord {
                run_id: run_id.clone(),
                name: variant_res.name.clone(),
                migration_sql: variant_spec.migration_sql.clone(),
                ddl_ms: variant_res.ddl_ms,
                query_ms: variant_res.explain.as_ref().map(|e| e.execution_time_ms),
                shared_blks_hit: variant_res.explain.as_ref().map(|e| e.shared_blks_hit),
                shared_blks_read: variant_res.explain.as_ref().map(|e| e.shared_blks_read),
                ram_delta_mib: variant_res.ram_delta_mib,
                error: variant_res.error.clone(),
            };
            self.store.insert_lab_variant(&variant_record)?;
        }

        Ok(LabRunReport {
            run_id,
            source_branch: spec.source_branch,
            point_id,
            total_wall_ms,
            variants,
        })
    }
}

/// Formats a `LabRunReport` as a side-by-side plain-text comparison table.
pub fn format_lab_table(report: &LabRunReport) -> String {
    const HEADERS: [&str; 9] = [
        "Variant",
        "DDL (ms)",
        "Query (ms)",
        "Plan (ms)",
        "Buf Hit",
        "Buf Read",
        "Hit %",
        "RAM Δ (MiB)",
        "Status",
    ];

    let rows: Vec<[String; 9]> = report
        .variants
        .iter()
        .map(|v| {
            let ddl = v
                .ddl_ms
                .map(|ms| format!("{ms:.2}"))
                .unwrap_or_else(|| "-".to_string());
            let (query, plan, hit, read, ratio) = match &v.explain {
                Some(e) => (
                    format!("{:.2}", e.execution_time_ms),
                    format!("{:.2}", e.planning_time_ms),
                    e.shared_blks_hit.to_string(),
                    e.shared_blks_read.to_string(),
                    format!("{:.1}%", e.cache_hit_ratio * 100.0),
                ),
                None => (
                    "-".to_string(),
                    "-".to_string(),
                    "-".to_string(),
                    "-".to_string(),
                    "-".to_string(),
                ),
            };
            let ram = v
                .ram_delta_mib
                .map(|d| {
                    if d > 0 {
                        format!("+{d}")
                    } else {
                        d.to_string()
                    }
                })
                .unwrap_or_else(|| "-".to_string());
            let status = match &v.error {
                None => "ok".to_string(),
                Some(err) => {
                    let collapsed = err.split_whitespace().collect::<Vec<_>>().join(" ");
                    format!("ERR: {collapsed}")
                }
            };
            [v.name.clone(), ddl, query, plan, hit, read, ratio, ram, status]
        })
        .collect();

    let mut widths = HEADERS.map(|h| h.chars().count());
    for row in &rows {
        for (i, cell) in row.iter().enumerate() {
            widths[i] = widths[i].max(cell.chars().count());
        }
    }

    let mut out = String::new();
    let _ = writeln!(
        out,
        "Run: {} | Branch: {} | Point: {} | Wall: {:.2} ms",
        report.run_id, report.source_branch, report.point_id, report.total_wall_ms
    );
    write_row(&mut out, &HEADERS, &widths);
    let sep: Vec<String> = widths.iter().map(|w| "-".repeat(*w)).collect();
    let sep_refs: Vec<&str> = sep.iter().map(String::as_str).collect();
    write_row(&mut out, &sep_refs, &widths);
    for row in &rows {
        let refs: Vec<&str> = row.iter().map(String::as_str).collect();
        write_row(&mut out, &refs, &widths);
    }
    out
}

async fn run_variant(
    backend: Arc<dyn VirtaxBackend>,
    point_id: &str,
    vm_name: &str,
    network_id: &str,
    variant: VariantSpec,
    explain_sql: &str,
    keep_vms: bool,
) -> VariantResult {
    let vm = match backend.fork_from_point(point_id, vm_name, network_id).await {
        Ok(vm) => vm,
        Err(err) => {
            return VariantResult {
                name: variant.name,
                vm_id: String::new(),
                ddl_ms: None,
                explain: None,
                ram_delta_mib: None,
                error: Some(err.to_string()),
            };
        }
    };

    let vm_id = vm.id;
    let baseline_rss = vm.memory_rss_mib;

    let mut result = execute_variant(
        backend.as_ref(),
        &vm_id,
        baseline_rss,
        &variant,
        explain_sql,
    )
    .await;

    if !keep_vms
        && let Err(err) = backend.delete_vm(&vm_id, true).await
    {
        tracing::warn!(
            vm_id = %vm_id,
            variant = %variant.name,
            error = %err,
            "failed to delete temporary lab variant VM"
        );
        match result.error {
            Some(ref mut existing) => {
                existing.push_str(&format!("; cleanup failed: {err}"));
            }
            None => {
                result.error = Some(format!("cleanup failed: {err}"));
            }
        }
    }

    result
}

async fn execute_variant(
    backend: &dyn VirtaxBackend,
    vm_id: &str,
    baseline_rss_mib: u64,
    variant: &VariantSpec,
    explain_sql: &str,
) -> VariantResult {
    let mut result = VariantResult {
        name: variant.name.clone(),
        vm_id: vm_id.to_string(),
        ddl_ms: None,
        explain: None,
        ram_delta_mib: None,
        error: None,
    };

    let cleanup_cmd = psql_single_command(sql_terminate_orphaned_backends());
    let cleanup_res = match backend.exec_in_vm(vm_id, &cleanup_cmd).await {
        Ok(res) => res,
        Err(err) => {
            result.error = Some(format!("orphan backend cleanup failed: {err}"));
            return result;
        }
    };
    if cleanup_res.exit_code != 0 {
        result.error = Some(format!(
            "orphan backend cleanup failed (exit {}): {}",
            cleanup_res.exit_code,
            cleanup_res.stderr.trim()
        ));
        return result;
    }

    let migration_cmd = psql_exec_commands(&variant.migration_sql);
    if migration_cmd.iter().any(|arg| arg == "-c") {
        let ddl_start = Instant::now();
        let mig_res = match backend.exec_in_vm(vm_id, &migration_cmd).await {
            Ok(res) => res,
            Err(err) => {
                result.error = Some(format!("migration failed: {err}"));
                return result;
            }
        };
        let elapsed_ms = ddl_start.elapsed().as_secs_f64() * 1000.0;
        if mig_res.exit_code != 0 {
            result.error = Some(format!(
                "migration failed (exit {}): {}",
                mig_res.exit_code,
                mig_res.stderr.trim()
            ));
            return result;
        }
        result.ddl_ms = Some(elapsed_ms);
    } else {
        result.ddl_ms = Some(0.0);
    }

    let explain_cmd = psql_json_command(explain_sql);
    let explain_res = match backend.exec_in_vm(vm_id, &explain_cmd).await {
        Ok(res) => res,
        Err(err) => {
            result.error = Some(format!("EXPLAIN failed: {err}"));
            return result;
        }
    };
    if explain_res.exit_code != 0 {
        result.error = Some(format!(
            "EXPLAIN failed (exit {}): {}",
            explain_res.exit_code,
            explain_res.stderr.trim()
        ));
        return result;
    }
    match parse_explain_json(&explain_res.stdout) {
        Ok(metrics) => result.explain = Some(metrics),
        Err(err) => {
            result.error = Some(format!("failed to parse EXPLAIN JSON: {err}"));
            return result;
        }
    }

    match backend.get_vm(vm_id).await {
        Ok(Some(after_vm)) => {
            result.ram_delta_mib = compute_ram_delta(baseline_rss_mib, after_vm.memory_rss_mib);
        }
        Ok(None) => {}
        Err(err) => {
            tracing::warn!(
                vm_id = %vm_id,
                variant = %variant.name,
                error = %err,
                "failed to query VM RSS after lab variant run"
            );
        }
    }

    result
}

fn psql_json_command(sql: &str) -> Vec<String> {
    let mut cmd = psql_single_command(sql);
    // Insert -At before -c so psql emits raw unaligned JSON without headers or row counts.
    if let Some(pos) = cmd.iter().position(|arg| arg == "-c") {
        cmd.insert(pos, "-At".to_string());
    }
    cmd
}

fn compute_ram_delta(before_mib: u64, after_mib: u64) -> Option<i64> {
    let before = i64::try_from(before_mib).ok()?;
    let after = i64::try_from(after_mib).ok()?;
    Some(after.saturating_sub(before))
}

fn sanitize_vm_segment(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect()
}

fn write_row(out: &mut String, cells: &[&str], widths: &[usize]) {
    for (i, (cell, width)) in cells.iter().zip(widths.iter()).enumerate() {
        if i > 0 {
            out.push_str("  ");
        }
        let _ = write!(out, "{cell:<width$}");
    }
    out.push('\n');
}
