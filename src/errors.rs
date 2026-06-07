use thiserror::Error;

/// All errors that can be returned by ferro operations.
#[derive(Debug, Error)]
pub enum FerroError {
    /// Configuration error (missing file, invalid JSON, missing field).
    #[error("ferro config error: {0}")]
    Config(String),

    /// AWS API error.
    #[error("ferro AWS error: {0}")]
    Aws(String),

    /// Some tasks succeeded and some failed.
    #[error("ferro partial failure: {succeeded} succeeded, {failed} failed")]
    Partial {
        results: Vec<Option<serde_json::Value>>,
        errors: Vec<Option<String>>,
        failed: usize,
        succeeded: usize,
    },

    /// Workers were reduced due to vCPU quota. Job runs with fewer workers.
    #[error("ferro quota: requested {requested} workers, got {actual} (quota limited)")]
    Quota { requested: usize, actual: usize },

    /// Estimated job cost exceeds the configured max_cost limit.
    #[error("ferro cost limit: estimated ${estimated:.2}/hr exceeds limit ${limit:.2}")]
    CostLimit { limit: f64, estimated: f64 },

    /// Polling timed out before all tasks completed.
    #[error("ferro timeout: session {session_id} did not complete in time")]
    Timeout { session_id: String },

    /// AWS resource setup step failed (cluster, role, bucket, etc.).
    #[error("ferro setup failed at {step:?}: {cause} — {remediation}")]
    Setup {
        step: String,
        cause: String,
        remediation: String,
    },

    /// JSON serialization or deserialization error.
    #[error("ferro serialize: {0}")]
    Serialize(#[from] serde_json::Error),

    /// I/O error (e.g. reading config file).
    #[error("ferro io: {0}")]
    Io(#[from] std::io::Error),
}

/// Convenience alias for `Result<T, FerroError>`.
pub type Result<T> = std::result::Result<T, FerroError>;
