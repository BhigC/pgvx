use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;

use crate::backend::VmState;
use crate::cluster::ClusterController;
use crate::error::PgvxError;
use crate::lab::{LabSpec, MigrationLab};
use crate::pgwire::proxy::ProxyStats;
use crate::store::{BranchRecord, Store};

const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Renders live proxy and branch counters in Prometheus text exposition format.
#[derive(Clone)]
pub struct MetricsRegistry {
    proxy_stats: Arc<ProxyStats>,
}

impl MetricsRegistry {
    pub fn new(proxy_stats: Arc<ProxyStats>) -> Self {
        Self { proxy_stats }
    }

    pub fn proxy_stats(&self) -> &Arc<ProxyStats> {
        &self.proxy_stats
    }

    pub fn render(&self, branches: &[BranchRecord]) -> String {
        let mut running = 0usize;
        let mut hibernated = 0usize;
        let mut stopped = 0usize;
        for branch in branches {
            match branch.state {
                VmState::Running => running += 1,
                VmState::Hibernated => hibernated += 1,
                VmState::Stopped => stopped += 1,
            }
        }

        let active_conns = self.proxy_stats.active_connections.load(Ordering::Relaxed);
        let total_conns = self.proxy_stats.total_connections.load(Ordering::Relaxed);
        let wake_events = self.proxy_stats.wake_events.load(Ordering::Relaxed);
        let rejected = self.proxy_stats.rejected_packets.load(Ordering::Relaxed);
        let proxy_errors = self.proxy_stats.proxy_errors.load(Ordering::Relaxed);

        let mut out = String::new();
        let _ = writeln!(out, "# HELP pgvx_active_connections Currently open Postgres client connections.");
        let _ = writeln!(out, "# TYPE pgvx_active_connections gauge");
        let _ = writeln!(out, "pgvx_active_connections {active_conns}");

        let _ = writeln!(out, "# HELP pgvx_total_connections Total accepted Postgres client connections.");
        let _ = writeln!(out, "# TYPE pgvx_total_connections counter");
        let _ = writeln!(out, "pgvx_total_connections {total_conns}");

        let _ = writeln!(out, "# HELP pgvx_wake_events_total Total branch resolve/wake events executed by the proxy.");
        let _ = writeln!(out, "# TYPE pgvx_wake_events_total counter");
        let _ = writeln!(out, "pgvx_wake_events_total {wake_events}");

        let _ = writeln!(out, "# HELP pgvx_rejected_packets_total Total startup packets rejected by the proxy.");
        let _ = writeln!(out, "# TYPE pgvx_rejected_packets_total counter");
        let _ = writeln!(out, "pgvx_rejected_packets_total {rejected}");

        let _ = writeln!(out, "# HELP pgvx_proxy_errors_total Total proxy errors encountered while forwarding traffic.");
        let _ = writeln!(out, "# TYPE pgvx_proxy_errors_total counter");
        let _ = writeln!(out, "pgvx_proxy_errors_total {proxy_errors}");

        let _ = writeln!(out, "# HELP pgvx_branches_total Number of branches grouped by VM state.");
        let _ = writeln!(out, "# TYPE pgvx_branches_total gauge");
        let _ = writeln!(out, "pgvx_branches_total{{state=\"running\"}} {running}");
        let _ = writeln!(out, "pgvx_branches_total{{state=\"hibernated\"}} {hibernated}");
        let _ = writeln!(out, "pgvx_branches_total{{state=\"stopped\"}} {stopped}");
        out
    }
}

#[derive(Clone)]
pub struct AppState {
    pub controller: ClusterController,
    pub store: Store,
    pub lab: MigrationLab,
    pub metrics: MetricsRegistry,
}

pub struct ApiError(PgvxError);

impl From<PgvxError> for ApiError {
    fn from(err: PgvxError) -> Self {
        Self(err)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match &self.0 {
            PgvxError::ResizeOutOfBounds { .. } | PgvxError::Config(_) => StatusCode::BAD_REQUEST,
            PgvxError::BranchNotFound(_) | PgvxError::PointNotFound(_) => StatusCode::NOT_FOUND,
            PgvxError::BranchAlreadyExists(_) => StatusCode::CONFLICT,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (status, Json(json!({ "error": self.0.to_string() }))).into_response()
    }
}

#[derive(Debug, Deserialize)]
struct CreateBranchRequest {
    name: String,
    #[serde(default = "default_main_branch", alias = "from_branch")]
    from: String,
    idle_timeout_secs: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct ResizeRequest {
    vcpus: u32,
    memory_mib: u32,
}

#[derive(Debug, Deserialize)]
struct CreatePointRequest {
    #[serde(default = "default_main_branch")]
    branch: String,
    name: String,
}

#[derive(Debug, Deserialize)]
struct RollbackRequest {
    point_id: String,
}

fn default_main_branch() -> String {
    "main".to_string()
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/metrics", get(metrics))
        .route("/v1/branches", get(list_branches).post(create_branch))
        .route("/v1/branches/{name}", delete(delete_branch))
        .route("/v1/branches/{name}/hibernate", post(hibernate_branch))
        .route("/v1/branches/{name}/wake", post(wake_branch))
        .route("/v1/branches/{name}/resize", post(resize_branch))
        .route("/v1/branches/{name}/rollback", post(rollback_branch))
        .route("/v1/points", get(list_points).post(create_point))
        .route("/v1/lab/run", post(run_lab))
        .with_state(state)
}

async fn health() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({ "status": "ok" })))
}

async fn metrics(State(state): State<AppState>) -> Result<Response, ApiError> {
    let branches = state.store.list_branches()?;
    let body = state.metrics.render(&branches);
    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, PROMETHEUS_CONTENT_TYPE)],
        body,
    )
        .into_response())
}

async fn list_branches(State(state): State<AppState>) -> Result<impl IntoResponse, ApiError> {
    let branches = state.store.list_branches()?;
    Ok((StatusCode::OK, Json(branches)))
}

async fn create_branch(
    State(state): State<AppState>,
    Json(req): Json<CreateBranchRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let record = state
        .controller
        .create_branch(&req.name, &req.from, req.idle_timeout_secs)
        .await?;
    Ok((StatusCode::CREATED, Json(record)))
}

async fn delete_branch(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    state.controller.delete_branch(&name).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn hibernate_branch(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    state.controller.hibernate_branch(&name).await?;
    Ok((
        StatusCode::OK,
        Json(json!({ "status": "hibernated", "name": name })),
    ))
}

async fn wake_branch(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let record = state.controller.wake_branch(&name).await?;
    Ok((StatusCode::OK, Json(record)))
}

async fn resize_branch(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Json(req): Json<ResizeRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let record = state
        .controller
        .resize_branch(&name, req.vcpus, req.memory_mib)
        .await?;
    Ok((StatusCode::OK, Json(record)))
}

async fn rollback_branch(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Json(req): Json<RollbackRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let record = state.controller.rollback_branch(&name, &req.point_id).await?;
    Ok((StatusCode::OK, Json(record)))
}

async fn list_points(State(state): State<AppState>) -> Result<impl IntoResponse, ApiError> {
    let points = state.store.list_points()?;
    Ok((StatusCode::OK, Json(points)))
}

async fn create_point(
    State(state): State<AppState>,
    Json(req): Json<CreatePointRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let point = state
        .controller
        .capture_point(&req.branch, &req.name)
        .await?;
    Ok((StatusCode::CREATED, Json(point)))
}

async fn run_lab(
    State(state): State<AppState>,
    Json(spec): Json<LabSpec>,
) -> Result<impl IntoResponse, ApiError> {
    let report = state.lab.run(spec).await?;
    Ok((StatusCode::OK, Json(report)))
}
