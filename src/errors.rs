use thiserror::Error;

/// All errors that can be returned by ferro operations.
///
/// Handling the errors of a [`map`](crate::map) call (the README's example;
/// `map` needs its item and output types spelled out when nothing else
/// constrains them):
///
/// ```rust,no_run
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Serialize, Deserialize)]
/// # struct Item { value: f64 }
/// # #[derive(Serialize, Deserialize)]
/// # struct Output { squared: f64 }
/// # async fn run(items: Vec<Item>, opts: ferro::MapOptions) {
/// use ferro::FerroError;
///
/// match ferro::map::<Item, Output>("square", items, opts).await {
///     Ok(results) => { /* all succeeded */ }
///     Err(FerroError::Partial { results, errors, failed, succeeded }) => {
///         eprintln!("{failed} items failed, {succeeded} succeeded");
///         // results[i] is Some(val) for successes, None for failures
///         // errors[i]  is Some("msg") for failures, None for successes
///     }
///     Err(FerroError::Timeout { session_id, timeout_seconds, status }) => {
///         // ferro has stopped the session's workers and cleaned up.
///         eprintln!(
///             "session {session_id} timed out after {timeout_seconds}s: {}/{} tasks done",
///             status.tasks_complete, status.tasks_total
///         );
///     }
///     Err(FerroError::Quota { quota_name, quota_value, .. }) => {
///         eprintln!("{quota_name} is {quota_value} vCPUs, too low for even one worker");
///     }
///     Err(e) => eprintln!("error: {e}"),
/// }
/// # }
/// ```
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

    /// The Fargate vCPU quota fits none of the requested workers. Nothing
    /// was written to S3 or launched. (When it fits some of them, ferro
    /// prints a warning and runs with fewer instead.)
    #[error(
        "ferro quota: requested {requested} workers, quota {quota_name} = {quota_value} vCPUs fits {actual}"
    )]
    Quota {
        requested: usize,
        actual: usize,
        quota_name: String,
        quota_value: f64,
    },

    /// Estimated job cost exceeds the configured max_cost limit. ferro checks
    /// before launching anything, so `partial_results` is always empty.
    #[error("ferro cost limit: estimated ${estimated:.2}/hr exceeds limit ${limit:.2}")]
    CostLimit {
        limit: f64,
        estimated: f64,
        partial_results: Vec<serde_json::Value>,
    },

    /// Polling timed out before all tasks completed. ferro stops the
    /// session's workers and cleans up before returning this.
    #[error("ferro timeout: session {session_id} did not complete in {timeout_seconds}s ({} of {} tasks finished)", status.tasks_complete + status.tasks_failed, status.tasks_total)]
    Timeout {
        session_id: String,
        timeout_seconds: u64,
        /// The session's state when the timeout passed (boxed to keep
        /// `FerroError` small).
        status: Box<SessionStatus>,
    },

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

/// A session's state, with the fields of the contract's `SessionStatus`.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SessionStatus {
    pub session_id: String,
    /// `initializing`, `running`, `complete`, `failed` or `partial`.
    pub status: String,
    pub tasks_total: usize,
    /// Tasks whose status is `done`.
    pub tasks_complete: usize,
    /// Tasks whose status is `failed` or `partial`.
    pub tasks_failed: usize,
    pub workers_active: usize,
    pub elapsed_seconds: f64,
    /// USD; 0 until the session completes.
    pub cost_actual: f64,
    /// USD per hour.
    pub cost_estimate: f64,
}
