use aws_config::BehaviorVersion;
use aws_sdk_s3::Client as S3Client;

use crate::errors::{FerroError, Result};
use crate::registry::call_registered;
use crate::serialize::{deserialize_task, serialize_result};

/// Returns `true` if the binary is running in worker mode.
///
/// Worker mode is active when `BURST_WORKER=1` is set in the environment
/// or when `--ferro-worker` appears in the command-line arguments.
///
/// Place this at the very top of `main()`:
/// ```rust,ignore
/// #[tokio::main]
/// async fn main() {
///     if ferro::is_worker() {
///         std::process::exit(ferro::run_worker().await);
///     }
///     // ... normal application code
/// }
/// ```
pub fn is_worker() -> bool {
    if std::env::var("BURST_WORKER").as_deref() == Ok("1") {
        return true;
    }
    std::env::args().any(|a| a == "--ferro-worker")
}

/// Executes the worker lifecycle: download task → run function → upload result.
///
/// Reads `BURST_SESSION_ID`, `BURST_TASK_ID`, `BURST_S3_BUCKET`, `BURST_REGION`,
/// and `BURST_FUNCTION_NAME` from the environment. Returns an exit code suitable
/// for `std::process::exit`.
pub async fn run_worker() -> i32 {
    match worker_main().await {
        Ok(()) => 0,
        Err(e) => {
            tracing::error!("ferro worker error: {e}");
            eprintln!("ferro worker error: {e}");
            1
        }
    }
}

async fn worker_main() -> Result<()> {
    let session_id = std::env::var("BURST_SESSION_ID")
        .ok()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| FerroError::Config("missing BURST_SESSION_ID".into()))?;

    let task_id = std::env::var("BURST_TASK_ID")
        .ok()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| FerroError::Config("missing BURST_TASK_ID".into()))?;

    let bucket = std::env::var("BURST_S3_BUCKET")
        .ok()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| FerroError::Config("missing BURST_S3_BUCKET".into()))?;

    let region = std::env::var("BURST_REGION")
        .ok()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| FerroError::Config("missing BURST_REGION".into()))?;

    let fn_name = std::env::var("BURST_FUNCTION_NAME")
        .ok()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| FerroError::Config("missing BURST_FUNCTION_NAME".into()))?;

    tracing::info!(
        session_id = %session_id,
        task_id = %task_id,
        fn_name = %fn_name,
        "ferro worker starting"
    );

    let aws_cfg = aws_config::defaults(BehaviorVersion::latest())
        .region(
            aws_config::meta::region::RegionProviderChain::default_provider()
                .or_else(aws_sdk_s3::config::Region::new(region.clone())),
        )
        .load()
        .await;
    let s3 = S3Client::new(&aws_cfg);

    let status_key = format!("sessions/{session_id}/tasks/{task_id}.status");
    let task_key = format!("sessions/{session_id}/tasks/{task_id}.task");
    let result_key = format!("sessions/{session_id}/tasks/{task_id}.result");

    // Signal "running"
    put_text(&s3, &bucket, &status_key, "running").await?;

    // Download task
    let task_data = get_bytes(&s3, &bucket, &task_key).await.map_err(|e| {
        FerroError::Aws(format!("downloading task {task_key}: {e}"))
    })?;

    let payload = match deserialize_task(&task_data) {
        Ok(p) => p,
        Err(e) => {
            let msg = format!("deserializing task: {e}");
            tracing::error!("{msg}");
            let _ = put_text(&s3, &bucket, &status_key, "failed").await;
            return Err(FerroError::Aws(msg));
        }
    };

    let n = payload.items.len();
    let mut results: Vec<Option<serde_json::Value>> = vec![None; n];
    let mut errors: Vec<Option<String>> = vec![None; n];
    let mut any_failed = false;

    for (i, item) in payload.items.into_iter().enumerate() {
        match call_registered(&fn_name, item) {
            Ok(val) => {
                results[i] = Some(val);
            }
            Err(e) => {
                tracing::warn!(item_index = i, error = %e, "item failed");
                errors[i] = Some(e);
                any_failed = true;
            }
        }
    }

    // Upload result
    let result_data = serialize_result(results, errors).map_err(|e| {
        FerroError::Aws(format!("serializing result: {e}"))
    })?;

    put_bytes(&s3, &bucket, &result_key, result_data).await.map_err(|e| {
        FerroError::Aws(format!("uploading result: {e}"))
    })?;

    let status = if any_failed { "partial" } else { "done" };
    put_text(&s3, &bucket, &status_key, status).await?;

    tracing::info!(status = status, "ferro worker complete");
    Ok(())
}

// ---------- S3 helpers ----------

async fn get_bytes(s3: &S3Client, bucket: &str, key: &str) -> std::result::Result<Vec<u8>, String> {
    let out = s3
        .get_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    out.body
        .collect()
        .await
        .map(|b| b.into_bytes().to_vec())
        .map_err(|e| e.to_string())
}

async fn put_bytes(
    s3: &S3Client,
    bucket: &str,
    key: &str,
    body: Vec<u8>,
) -> std::result::Result<(), String> {
    s3.put_object()
        .bucket(bucket)
        .key(key)
        .body(aws_sdk_s3::primitives::ByteStream::from(body))
        .send()
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

async fn put_text(s3: &S3Client, bucket: &str, key: &str, text: &str) -> Result<()> {
    put_bytes(s3, bucket, key, text.as_bytes().to_vec())
        .await
        .map_err(|e| FerroError::Aws(format!("writing {key}: {e}")))
}
