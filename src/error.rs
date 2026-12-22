use thiserror::Error;

#[derive(Debug, Error)]
pub enum PgvxError {
    #[error("configuration error: {0}")]
    Config(String),
    #[error("backend error: {0}")]
    Backend(String),
    #[error("wire protocol error: {0}")]
    WireProtocol(String),
    #[error("branch not found: {0}")]
    BranchNotFound(String),
    #[error("branch already exists: {0}")]
    BranchAlreadyExists(String),
    #[error("point not found: {0}")]
    PointNotFound(String),
    #[error(
        "resize out of bounds: requested {requested_vcpus} vCPUs / {requested_memory_mib} MiB, max {max_vcpus} vCPUs / {max_memory_mib} MiB"
    )]
    ResizeOutOfBounds {
        requested_vcpus: u32,
        requested_memory_mib: u32,
        max_vcpus: u32,
        max_memory_mib: u32,
    },
    #[error("timeout: {0}")]
    Timeout(String),
    #[error("store error: {0}")]
    Store(#[from] rusqlite::Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("sql error: {0}")]
    Sql(String),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}
