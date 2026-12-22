use serde::{Deserialize, Serialize};

use crate::error::PgvxError;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExplainMetrics {
    pub planning_time_ms: f64,
    pub execution_time_ms: f64,
    pub shared_blks_hit: i64,
    pub shared_blks_read: i64,
    pub cache_hit_ratio: f64,
}

#[derive(Deserialize)]
struct ExplainEnvelope {
    #[serde(rename = "Plan")]
    plan: ExplainPlan,
    #[serde(rename = "Planning Time", default)]
    planning_time_ms: f64,
    #[serde(rename = "Execution Time", default)]
    execution_time_ms: f64,
}

#[derive(Deserialize)]
struct ExplainPlan {
    #[serde(rename = "Shared Hit Blocks", default)]
    shared_hit_blocks: i64,
    #[serde(rename = "Shared Read Blocks", default)]
    shared_read_blocks: i64,
}

/// Parses Postgres `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` output into summary metrics.
///
/// Postgres reports cumulative buffer counts on the root `Plan` node (child `Plans` are already
/// rolled into the parent totals) and omits zero-valued buffer fields, so this reads the root
/// node directly and defaults absent counters to `0`.
pub fn parse_explain_json(raw: &str) -> Result<ExplainMetrics, PgvxError> {
    let envelopes: Vec<ExplainEnvelope> = serde_json::from_str(raw)?;
    let entry = envelopes
        .into_iter()
        .next()
        .ok_or_else(|| PgvxError::Sql("empty EXPLAIN JSON output".to_string()))?;

    let shared_blks_hit = entry.plan.shared_hit_blocks;
    let shared_blks_read = entry.plan.shared_read_blocks;
    let total = shared_blks_hit.saturating_add(shared_blks_read);
    let cache_hit_ratio = if total <= 0 {
        0.0
    } else {
        shared_blks_hit as f64 / total as f64
    };

    Ok(ExplainMetrics {
        planning_time_ms: entry.planning_time_ms,
        execution_time_ms: entry.execution_time_ms,
        shared_blks_hit,
        shared_blks_read,
        cache_hit_ratio,
    })
}
