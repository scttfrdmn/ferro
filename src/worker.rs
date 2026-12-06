use std::panic::{catch_unwind, AssertUnwindSafe};

use aws_config::BehaviorVersion;
use aws_sdk_s3::Client as S3Client;

use crate::errors::{FerroError, Result};
use crate::registry::call_registered;
use crate::serialize::{deserialize_task, serialize_result};
use crate::session::{s3_error_key, s3_result_key, s3_status_key, s3_task_key};
use crate::store::{ObjectStore, S3Store};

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
///
/// A panic in the registered function fails only the item being processed;
/// its error is `panic: <message>`. Once the task is marked `running`, any
/// other failure (the task cannot be downloaded or parsed, the result cannot
/// be uploaded) writes the task's `.error` and status `failed` before this
/// returns 1, so the caller reports one error per item of the chunk. A worker
/// that exits before that (e.g. a missing env var) is detected by the caller
/// through ECS.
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

fn required_env(name: &str) -> Result<String> {
    std::env::var(name)
        .ok()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| FerroError::Config(format!("missing {name}")))
}

async fn worker_main() -> Result<()> {
    let session_id = required_env("BURST_SESSION_ID")?;
    let task_id = required_env("BURST_TASK_ID")?;
    let bucket = required_env("BURST_S3_BUCKET")?;
    let region = required_env("BURST_REGION")?;
    let fn_name = required_env("BURST_FUNCTION_NAME")?;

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
    let store = S3Store::new(S3Client::new(&aws_cfg), bucket);
    run_task(&store, &session_id, &task_id, &fn_name).await
}

/// Marks the task running, calls the registered function on each item, then
/// uploads the result and the final status (`done`, or `partial` if any item
/// failed). After the task is marked running, a failure writes `.error` and
/// status `failed` (best effort) before returning the error.
pub(crate) async fn run_task<S: ObjectStore>(
    store: &S,
    session_id: &str,
    task_id: &str,
    fn_name: &str,
) -> Result<()> {
    let status_key = s3_status_key(session_id, task_id);
    store
        .put(&status_key, b"running".to_vec())
        .await
        .map_err(|e| FerroError::Aws(format!("writing running status: {e}")))?;

    match process_task(store, session_id, task_id, fn_name).await {
        Ok(status) => {
            tracing::info!(status = status, "ferro worker complete");
            Ok(())
        }
        Err(msg) => {
            mark_task_failed(store, session_id, task_id, &msg).await;
            Err(FerroError::Aws(msg))
        }
    }
}

/// Runs the task after it is marked running and returns its final status, or
/// the message to record in `.error`.
async fn process_task<S: ObjectStore>(
    store: &S,
    session_id: &str,
    task_id: &str,
    fn_name: &str,
) -> std::result::Result<&'static str, String> {
    let task_key = s3_task_key(session_id, task_id);
    let task_data = store
        .get(&task_key)
        .await
        .map_err(|e| format!("downloading task: {e}"))?
        .ok_or_else(|| format!("downloading task: {task_key} does not exist"))?;
    let payload = deserialize_task(&task_data).map_err(|e| format!("deserializing task: {e}"))?;

    let n = payload.items.len();
    let mut results: Vec<Option<serde_json::Value>> = vec![None; n];
    let mut errors: Vec<Option<String>> = vec![None; n];
    let mut any_failed = false;

    for (i, item) in payload.items.into_iter().enumerate() {
        match call_item(fn_name, item) {
            Ok(val) => results[i] = Some(val),
            Err(e) => {
                tracing::warn!(item_index = i, error = %e, "item failed");
                errors[i] = Some(e);
                any_failed = true;
            }
        }
    }

    let result_data =
        serialize_result(results, errors).map_err(|e| format!("serializing result: {e}"))?;
    store
        .put(&s3_result_key(session_id, task_id), result_data)
        .await
        .map_err(|e| format!("uploading result: {e}"))?;

    let status = if any_failed { "partial" } else { "done" };
    store
        .put(
            &s3_status_key(session_id, task_id),
            status.as_bytes().to_vec(),
        )
        .await
        .map_err(|e| format!("writing {status} status: {e}"))?;
    Ok(status)
}

/// The error recorded for an item whose function returned `Err` with an
/// empty message. In the result payload an item failed if and only if its
/// error string is non-empty, so an empty one would read as a success.
pub(crate) const EMPTY_ERROR_MESSAGE: &str = "error with empty message";

/// Calls the registered function on one item. A panic becomes the item's
/// error, `panic: <message>`; the panic hook has already printed it with its
/// location to stderr (CloudWatch Logs on ECS). An empty error message
/// becomes [`EMPTY_ERROR_MESSAGE`].
fn call_item(
    fn_name: &str,
    item: serde_json::Value,
) -> std::result::Result<serde_json::Value, String> {
    match catch_unwind(AssertUnwindSafe(|| call_registered(fn_name, item))) {
        Ok(Err(e)) if e.is_empty() => Err(EMPTY_ERROR_MESSAGE.to_string()),
        Ok(result) => result,
        Err(payload) => Err(format!("panic: {}", panic_message(payload.as_ref()))),
    }
}

fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

/// Writes `msg` as the task's `.error`, then sets its status to `failed`.
/// Best effort: write failures are only logged.
async fn mark_task_failed<S: ObjectStore>(store: &S, session_id: &str, task_id: &str, msg: &str) {
    tracing::error!(task_id = %task_id, error = %msg, "ferro task failed");
    if let Err(e) = store
        .put(&s3_error_key(session_id, task_id), msg.as_bytes().to_vec())
        .await
    {
        eprintln!("ferro worker: writing error for {task_id}: {e}");
    }
    if let Err(e) = store
        .put(&s3_status_key(session_id, task_id), b"failed".to_vec())
        .await
    {
        eprintln!("ferro worker: writing failed status for {task_id}: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serialize::{deserialize_result, serialize_task};
    use crate::store::mem::MemStore;

    const SID: &str = "rs-20260101-00000000";
    const TID: &str = "task-0000";

    #[tokio::test]
    async fn missing_task_writes_error_and_failed() {
        let store = MemStore::new();
        let err = run_task(&store, SID, TID, "worker_test_double")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("downloading task"), "{err}");
        assert_eq!(
            store.text(&s3_status_key(SID, TID)).as_deref(),
            Some("failed")
        );
        let msg = store.text(&s3_error_key(SID, TID)).unwrap();
        assert!(msg.starts_with("downloading task:"), "{msg}");
        assert_eq!(store.text(&s3_result_key(SID, TID)), None);
    }

    #[tokio::test]
    async fn unreadable_task_writes_error_and_failed() {
        let store = MemStore::new();
        store.insert(&s3_task_key(SID, TID), "not json");
        run_task(&store, SID, TID, "worker_test_double")
            .await
            .unwrap_err();
        assert_eq!(
            store.text(&s3_status_key(SID, TID)).as_deref(),
            Some("failed")
        );
        let msg = store.text(&s3_error_key(SID, TID)).unwrap();
        assert!(msg.starts_with("deserializing task:"), "{msg}");
    }

    #[tokio::test]
    async fn download_error_writes_error_and_failed() {
        let store = MemStore::new();
        store.fail_reads_of(&s3_task_key(SID, TID));
        run_task(&store, SID, TID, "worker_test_double")
            .await
            .unwrap_err();
        assert_eq!(
            store.text(&s3_status_key(SID, TID)).as_deref(),
            Some("failed")
        );
        assert!(store
            .text(&s3_error_key(SID, TID))
            .unwrap()
            .contains("injected failure"));
    }

    #[tokio::test]
    async fn panic_fails_only_its_item() {
        crate::registry::register("worker_test_panic_on_2", |x: i64| {
            if x == 2 {
                panic!("boom on {x}");
            }
            Ok::<i64, String>(x * 10)
        });
        let store = MemStore::new();
        let items = vec![
            serde_json::json!(1),
            serde_json::json!(2),
            serde_json::json!(3),
        ];
        store.insert(
            &s3_task_key(SID, TID),
            serialize_task("worker_test_panic_on_2", 0, items).unwrap(),
        );
        run_task(&store, SID, TID, "worker_test_panic_on_2")
            .await
            .unwrap();

        assert_eq!(
            store.text(&s3_status_key(SID, TID)).as_deref(),
            Some("partial")
        );
        let data = store.text(&s3_result_key(SID, TID)).unwrap();
        let payload = deserialize_result(data.as_bytes()).unwrap();
        assert_eq!(
            payload.results,
            vec![
                Some(serde_json::json!(10)),
                None,
                Some(serde_json::json!(30))
            ]
        );
        assert_eq!(
            payload.errors,
            vec![None, Some("panic: boom on 2".to_string()), None]
        );
        assert_eq!(store.text(&s3_error_key(SID, TID)), None);
    }

    #[tokio::test]
    async fn success_writes_result_and_done() {
        crate::registry::register("worker_test_double", |x: i64| Ok::<i64, String>(x * 2));
        let store = MemStore::new();
        store.insert(
            &s3_task_key(SID, TID),
            serialize_task("worker_test_double", 0, vec![serde_json::json!(21)]).unwrap(),
        );
        run_task(&store, SID, TID, "worker_test_double")
            .await
            .unwrap();
        assert_eq!(
            store.text(&s3_status_key(SID, TID)).as_deref(),
            Some("done")
        );
        let payload =
            deserialize_result(store.text(&s3_result_key(SID, TID)).unwrap().as_bytes()).unwrap();
        assert_eq!(payload.results, vec![Some(serde_json::json!(42))]);
    }
}
