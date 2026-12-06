use std::time::{Duration, Instant};

use aws_config::BehaviorVersion;
use aws_sdk_ecs::types::{
    AssignPublicIp, AwsVpcConfiguration, CapacityProviderStrategyItem, Compatibility,
    ContainerDefinition, ContainerOverride, CpuArchitecture, KeyValuePair, LaunchType,
    LogConfiguration, LogDriver, NetworkConfiguration, NetworkMode, OsFamily, RuntimePlatform,
    TaskOverride,
};
use aws_sdk_s3::Client as S3Client;
use chrono::Utc;
use serde::{Deserialize, Serialize};

use crate::config::Config;
use crate::cost::{
    actual_cost_line, chunks_line, completed_line, cost_alert_line, cost_estimate_line,
    estimate_cost, estimate_cost_per_hour, processing_line, quota_warning_lines, start_line,
    submitted_line, SUBMITTING_LINE,
};
use crate::ecs::{session_task_family, Cluster, EcsCluster};
use crate::errors::{FerroError, Result};
use crate::image::{normalize_arch, verify_worker_image, EcrRegistry, WorkerImage};
use crate::quota::{fargate_vcpu_quota, workers_within_quota};
use crate::serialize::{deserialize_result, deserialize_task, serialize_task, ResultPayload};
use crate::store::{ObjectStore, S3Store};
use crate::watch::TaskWatcher;

/// Library version embedded in manifests: the crate version.
pub const LIBRARY_VERSION: &str = env!("CARGO_PKG_VERSION");

// ---------- ID helpers ----------

/// Generates a session ID in the format `rs-{yyyymmdd}-{random8hex}`.
///
/// The random component is 4 bytes (8 hex chars) from a cryptographically
/// secure source via the `uuid` crate.
pub fn generate_session_id() -> String {
    let date = Utc::now().format("%Y%m%d");
    // Use uuid v4 randomness — take first 4 bytes of the random portion
    let rand_part = uuid::Uuid::new_v4();
    let bytes = rand_part.as_bytes();
    let rand_hex = hex::encode(&bytes[0..4]);
    format!("rs-{date}-{rand_hex}")
}

/// Returns a zero-padded task ID string for index `n`.
///
/// ```
/// assert_eq!(ferro::session::task_id(0),    "task-0000");
/// assert_eq!(ferro::session::task_id(9999), "task-9999");
/// ```
pub fn task_id(n: usize) -> String {
    format!("task-{n:04}")
}

// ---------- Chunking ----------

/// Splits `items` into at most `n_chunks` equal-sized chunks.
/// The last chunk absorbs any remainder.
pub fn chunk_items<T>(items: Vec<T>, n_chunks: usize) -> Vec<Vec<T>> {
    if n_chunks == 0 || items.is_empty() {
        return Vec::new();
    }
    let n = n_chunks.min(items.len());
    let size = items.len() / n;
    let mut chunks: Vec<Vec<T>> = Vec::with_capacity(n);
    let mut iter = items.into_iter();
    for i in 0..n {
        if i == n - 1 {
            // Last chunk: collect all remaining items
            chunks.push(iter.by_ref().collect());
        } else {
            chunks.push(iter.by_ref().take(size).collect());
        }
    }
    chunks
}

// ---------- Manifest ----------

/// Manifest written to `sessions/{id}/manifest.json`.
/// Schema matches all other burst family libraries exactly.
#[derive(Debug, Serialize, Deserialize)]
pub struct Manifest {
    pub session_id: String,
    pub language: String,
    pub status: String,
    pub tasks_total: usize,
    pub tasks_complete: usize,
    pub tasks_failed: usize,
    pub workers_active: usize,
    pub cost_actual: f64,
    pub cost_estimate_per_hour: f64,
    pub created_at: String,
    /// RFC 3339, updated on every write.
    pub updated_at: String,
    /// Seconds since the workers were launched; 0 before.
    pub elapsed_seconds: f64,
    pub chunk_count: usize,
    pub task_count: usize,
    pub workers_requested: usize,
    pub workers_actual: usize,
    pub cpu: u32,
    pub memory_gb: u32,
    pub backend: String,
    pub spot: bool,
    pub region: String,
    pub env_hash: String,
    pub library_version: String,
}

// ---------- S3 key helpers ----------

pub fn s3_task_key(session_id: &str, tid: &str) -> String {
    format!("sessions/{session_id}/tasks/{tid}.task")
}
pub fn s3_result_key(session_id: &str, tid: &str) -> String {
    format!("sessions/{session_id}/tasks/{tid}.result")
}
pub fn s3_status_key(session_id: &str, tid: &str) -> String {
    format!("sessions/{session_id}/tasks/{tid}.status")
}
/// Key of a task's error text, written only when the task failed as a whole.
pub fn s3_error_key(session_id: &str, tid: &str) -> String {
    format!("sessions/{session_id}/tasks/{tid}.error")
}
pub fn s3_manifest_key(session_id: &str) -> String {
    format!("sessions/{session_id}/manifest.json")
}

// ---------- Run options ----------

/// Resolved options for a single burst session.
#[derive(Debug, Clone)]
pub struct RunOptions {
    pub workers: usize,
    pub cpu: u32,
    pub memory_gb: u32,
    pub backend: String,
    pub spot: bool,
    pub max_cost: f64,
    /// Print the cost alert line when the hourly estimate exceeds this (0 = never).
    pub cost_alert: f64,
    pub timeout_secs: u64,
    pub region: String,
    /// Full ECR image URI for the worker container.
    pub image_uri: String,
    /// CPU architecture: `"arm64"` for Graviton, `"x86_64"` (default) for
    /// Intel/AMD; `"amd64"` and `"aarch64"` are accepted too.
    pub arch: String,
    /// If true, return `Ok` with `None` entries for failed items instead of
    /// returning `Err(FerroError::Partial)`.
    pub tolerant: bool,
}

impl RunOptions {
    /// Builds `RunOptions` from `MapOptions`, filling defaults from `Config`.
    pub fn from_map_options(opts: &crate::MapOptions, cfg: &Config) -> Self {
        RunOptions {
            workers: if opts.workers > 0 {
                opts.workers
            } else {
                cfg.default_workers
            },
            cpu: if opts.cpu > 0 {
                opts.cpu
            } else {
                cfg.default_cpu
            },
            memory_gb: if opts.memory_gb > 0 {
                opts.memory_gb
            } else {
                cfg.default_memory_gb
            },
            backend: if opts.backend.is_empty() {
                cfg.backend.clone()
            } else {
                opts.backend.clone()
            },
            spot: opts.spot.unwrap_or(cfg.spot),
            max_cost: if opts.max_cost > 0.0 {
                opts.max_cost
            } else {
                cfg.max_cost_per_job
            },
            cost_alert: if opts.cost_alert > 0.0 {
                opts.cost_alert
            } else {
                cfg.cost_alert_threshold
            },
            timeout_secs: opts.timeout_secs,
            region: if opts.region.is_empty() {
                cfg.region.clone()
            } else {
                opts.region.clone()
            },
            image_uri: opts.image_uri.clone(),
            arch: if opts.arch.is_empty() {
                "x86_64".to_string()
            } else {
                opts.arch.clone()
            },
            tolerant: opts.tolerant,
        }
    }
}

// ---------- Core orchestration ----------

/// Runs a complete burst session end-to-end, printing the contract's console
/// lines along the way:
///
/// 1. Check the hourly cost estimate against `max_cost` ([`FerroError::CostLimit`]).
/// 2. Read the Fargate vCPU quota: if it fits fewer workers than requested,
///    warn and use that many; if it fits none, return [`FerroError::Quota`].
/// 3. Resolve the worker image and check it is in ECR.
/// 4. Write the manifest (`initializing`) and upload one `.task` per chunk.
/// 5. Find the default VPC's network, register the task definition, write
///    the manifest (`running`) and launch one ECS task per chunk, in waves
///    that wait for each other if the quota limits them.
/// 6. Poll S3 status files every 2 s, and every 15 s ask ECS whether
///    unfinished tasks' workers are alive; a task whose worker stopped
///    without a final status is marked `failed`.
/// 7. Download + flatten results; a task that failed as a whole contributes
///    one error per item of its chunk.
/// 8. Write the manifest (`complete`, or `failed` after an error or timeout,
///    with task counts and the actual cost), delete the `.task`, `.result`,
///    `.status` and `.error` files and deregister the task definition. After
///    an error or timeout the session's still-running ECS tasks are stopped
///    first. The manifest is kept.
pub async fn run_session(
    cfg: &Config,
    items_json: Vec<serde_json::Value>,
    fn_name: &str,
    opts: &RunOptions,
) -> Result<Vec<Option<serde_json::Value>>> {
    let session_id = generate_session_id();
    let total_items = items_json.len();
    tracing::info!(
        session_id = %session_id,
        fn_name = %fn_name,
        items = total_items,
        "ferro session starting"
    );

    // Pre-flight cost check, before anything touches AWS
    let cost_per_hour = estimate_cost_per_hour(opts.cpu, opts.memory_gb, opts.workers);
    if opts.max_cost > 0.0 && cost_per_hour > opts.max_cost {
        return Err(FerroError::CostLimit {
            limit: opts.max_cost,
            estimated: cost_per_hour,
            partial_results: Vec::new(),
        });
    }

    let aws_cfg = build_aws_config(&opts.region).await;
    let s3 = s3_client(&aws_cfg);
    let ecs_client = aws_sdk_ecs::Client::new(&aws_cfg);
    let ec2_client = aws_sdk_ec2::Client::new(&aws_cfg);

    // Quota: fewer workers if the vCPU quota is short, an error if none fit
    let (quota_name, quota_vcpu) = fargate_vcpu_quota(
        &aws_sdk_servicequotas::Client::new(&aws_cfg),
        opts.spot,
        cfg.fargate_quota_vcpu,
    )
    .await;
    let workers = workers_within_quota(opts.workers, opts.cpu, &quota_name, quota_vcpu)?;
    if workers < opts.workers {
        let cpu = f64::from(opts.cpu);
        for line in quota_warning_lines(
            opts.workers,
            workers,
            opts.workers as f64 * cpu,
            workers as f64 * cpu,
        ) {
            println!("{line}");
        }
    }
    if opts.cost_alert > 0.0 && cost_per_hour > opts.cost_alert {
        println!("{}", cost_alert_line(opts.cost_alert));
    }

    // Resolve the worker image and check it is in ECR before writing anything.
    let mut opts = opts.clone();
    opts.arch = normalize_arch(&opts.arch)?.to_string();
    let env_hash = if opts.image_uri.is_empty() {
        let img = WorkerImage::current(&opts.arch)?;
        verify_worker_image(&EcrRegistry::new(&aws_cfg, &cfg.ecr_base_uri), &img).await?;
        opts.image_uri = img.uri(&cfg.ecr_base_uri);
        img.env_hash
    } else {
        // A caller-built image: the running binary's hash does not describe it.
        String::new()
    };
    let opts = &opts;

    println!("{}", start_line(workers));
    println!("{}", cost_estimate_line(cost_per_hour));
    println!("{}", processing_line(total_items, workers));

    // Chunk items
    let chunks = chunk_items(items_json, workers);
    let n_chunks = chunks.len();
    let chunk_sizes: Vec<usize> = chunks.iter().map(Vec::len).collect();
    println!("{}", chunks_line(n_chunks, total_items / n_chunks.max(1)));

    let store = S3Store::new(s3.clone(), &cfg.s3_bucket);
    let cluster = EcsCluster {
        client: ecs_client.clone(),
        cluster: cfg.ecs_cluster.clone(),
    };

    let now = Utc::now().to_rfc3339();
    let mut manifest = Manifest {
        session_id: session_id.clone(),
        language: "rust".to_string(),
        status: "initializing".to_string(),
        tasks_total: n_chunks,
        tasks_complete: 0,
        tasks_failed: 0,
        workers_active: 0,
        cost_actual: 0.0,
        cost_estimate_per_hour: cost_per_hour,
        created_at: now.clone(),
        updated_at: now,
        elapsed_seconds: 0.0,
        chunk_count: n_chunks,
        task_count: n_chunks,
        workers_requested: opts.workers,
        workers_actual: workers,
        cpu: opts.cpu,
        memory_gb: opts.memory_gb,
        backend: opts.backend.clone(),
        spot: opts.spot,
        region: opts.region.clone(),
        env_hash,
        library_version: LIBRARY_VERSION.to_string(),
    };
    write_manifest_to(&store, &manifest).await?;

    // From here on, every exit path updates the manifest and cleans up.
    let mut task_def_arn: Option<String> = None;
    let mut launched_at: Option<Instant> = None;
    let mut watcher = TaskWatcher::new(&store, Some(&cluster), &session_id, n_chunks);
    watcher.progress = true;
    watcher.timeout_secs = opts.timeout_secs;
    watcher.cost_estimate = cost_per_hour;
    let deadline =
        (opts.timeout_secs > 0).then(|| Instant::now() + Duration::from_secs(opts.timeout_secs));

    let outcome = async {
        println!("{SUBMITTING_LINE}");
        upload_tasks(&s3, &cfg.s3_bucket, &session_id, fn_name, chunks).await?;

        let (subnets, sg) = default_network(&ec2_client).await?;
        let arn = register_task_definition(&ecs_client, cfg, &session_id, opts).await?;
        task_def_arn = Some(arn.clone());

        manifest.status = "running".to_string();
        manifest.updated_at = Utc::now().to_rfc3339();
        let _ = write_manifest_to(&store, &manifest).await;

        launched_at = Some(Instant::now());
        let base = TaskLaunchCtx {
            session_id: &session_id,
            task_def_arn: &arn,
            fn_name,
            index: 0,
            subnets: &subnets,
            sg: &sg,
        };
        let ecs = &ecs_client;
        let wave_size = compute_wave_size(quota_vcpu, opts.cpu, n_chunks);
        launch_in_waves(&mut watcher, n_chunks, wave_size, deadline, |i| {
            run_one_task(ecs, cfg, TaskLaunchCtx { index: i, ..base }, opts)
        })
        .await?;
        println!("{}", submitted_line(n_chunks));
        tracing::info!("ferro workers launched");

        // Poll until all tasks reach terminal status; workers whose ECS task
        // stopped without one are marked failed.
        watcher.wait(0, n_chunks, deadline).await?;
        tracing::info!("ferro all tasks terminal");

        download_payloads(&store, &session_id, n_chunks, Some(&chunk_sizes)).await
    }
    .await;

    // Final manifest, console lines and cleanup
    let elapsed = launched_at.map(|t| t.elapsed()).unwrap_or_default();
    let cost_actual = estimate_cost(
        opts.cpu,
        opts.memory_gb,
        workers,
        elapsed.as_secs_f64() / 3600.0,
    );
    let (done, failed) = watcher.counts();
    manifest.status = if outcome.is_ok() {
        "complete"
    } else {
        "failed"
    }
    .to_string();
    manifest.tasks_complete = done;
    manifest.tasks_failed = failed;
    manifest.cost_actual = cost_actual;
    manifest.elapsed_seconds = elapsed.as_secs_f64();
    manifest.updated_at = Utc::now().to_rfc3339();
    if let Err(e) = write_manifest_to(&store, &manifest).await {
        tracing::warn!(error = %e, "ferro: writing the final manifest failed");
    }
    if outcome.is_ok() {
        println!();
        println!("{}", completed_line(elapsed));
        println!("{}", actual_cost_line(cost_actual));
    }
    finish_session(
        &store,
        &cluster,
        &session_id,
        n_chunks,
        task_def_arn.as_deref(),
        outcome.is_err(),
    )
    .await;

    flatten_payloads(outcome?, opts.tolerant)
}

/// Launches tasks `0..task_count` with `launch`, `wave_size` at a time,
/// waiting for each wave's tasks to finish (with `watcher`'s liveness checks)
/// before launching the next.
pub(crate) async fn launch_in_waves<S, C, F, Fut>(
    watcher: &mut TaskWatcher<'_, S, C>,
    task_count: usize,
    wave_size: usize,
    deadline: Option<Instant>,
    mut launch: F,
) -> Result<()>
where
    S: ObjectStore,
    C: Cluster,
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let wave_size = wave_size.max(1);
    let mut launched = 0;
    while launched < task_count {
        let end = (launched + wave_size).min(task_count);
        for i in launched..end {
            launch(i).await?;
        }
        if end < task_count {
            watcher.wait(launched, end, deadline).await?;
        }
        launched = end;
    }
    Ok(())
}

/// Cleans up after a session: if `stop_workers` (the session failed or
/// timed out), stops its ECS tasks that are still running; then deletes its
/// task files and deregisters its task definition. Best effort: failures are
/// logged. The manifest is kept.
pub(crate) async fn finish_session<S: ObjectStore, C: Cluster>(
    store: &S,
    cluster: &C,
    session_id: &str,
    task_count: usize,
    task_def_arn: Option<&str>,
    stop_workers: bool,
) {
    if stop_workers && task_def_arn.is_some() {
        match cluster.list_session_tasks(session_id).await {
            Ok(tasks) => {
                for t in tasks.iter().filter(|t| t.last_status != "STOPPED") {
                    if let Err(e) = cluster
                        .stop_task(&t.task_arn, "ferro: session failed or timed out")
                        .await
                    {
                        tracing::warn!(task = %t.task_arn, error = %e, "ferro cleanup: stopping task failed");
                    }
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "ferro cleanup: cannot list the session's tasks to stop them");
            }
        }
    }

    let keys: Vec<String> = (0..task_count)
        .flat_map(|i| {
            let tid = task_id(i);
            [
                s3_task_key(session_id, &tid),
                s3_result_key(session_id, &tid),
                s3_status_key(session_id, &tid),
                s3_error_key(session_id, &tid),
            ]
        })
        .collect();
    if let Err(e) = store.delete_all(&keys).await {
        tracing::warn!(error = %e, "ferro cleanup: deleting task files failed");
    }

    if let Some(arn) = task_def_arn {
        if let Err(e) = cluster.deregister_task_definition(arn).await {
            tracing::warn!(error = %e, "ferro cleanup: deregistering the task definition failed");
        }
    }
    tracing::debug!(session_id = %session_id, "ferro cleanup complete");
}

/// Flattens the chunks' result payloads into input order. Returns
/// [`FerroError::Partial`] if any item failed, unless `tolerant`.
///
/// An item failed if and only if its error string is non-empty (aji's rule).
/// A successful item's entry is `Some`, even when its value is JSON `null`
/// (a function returning `()` or `None`); a failed item's is `None`.
pub(crate) fn flatten_payloads(
    payloads: Vec<ResultPayload>,
    tolerant: bool,
) -> Result<Vec<Option<serde_json::Value>>> {
    let mut all_results: Vec<Option<serde_json::Value>> = Vec::new();
    let mut all_errors: Vec<Option<String>> = Vec::new();
    let mut failed = 0usize;
    let mut succeeded = 0usize;

    for payload in payloads {
        let mut errors = payload.errors.into_iter();
        for val in payload.results {
            match errors.next().flatten().filter(|e| !e.is_empty()) {
                Some(err) => {
                    failed += 1;
                    all_results.push(None);
                    all_errors.push(Some(err));
                }
                None => {
                    succeeded += 1;
                    all_results.push(Some(val.unwrap_or(serde_json::Value::Null)));
                    all_errors.push(None);
                }
            }
        }
    }

    if failed > 0 && !tolerant {
        tracing::warn!(
            failed = failed,
            succeeded = succeeded,
            "ferro partial failure"
        );
        return Err(FerroError::Partial {
            results: all_results,
            errors: all_errors,
            failed,
            succeeded,
        });
    }

    if failed > 0 {
        tracing::warn!(
            failed = failed,
            succeeded = succeeded,
            "ferro partial failure (tolerant mode — returning None for failed items)"
        );
    } else {
        tracing::info!(succeeded = succeeded, "ferro session complete");
    }
    Ok(all_results)
}

// ---------- AWS config helper ----------

/// Loads the AWS SDK config for `region`. The region is set explicitly, so
/// `MapOptions::region`, the config file's `region` and a worker's
/// `BURST_REGION` win over `AWS_REGION`, `AWS_DEFAULT_REGION` and the
/// profile. Credentials still come from the SDK's default chain.
pub async fn build_aws_config(region: &str) -> aws_config::SdkConfig {
    aws_config::defaults(BehaviorVersion::latest())
        .region(aws_config::Region::new(region.to_owned()))
        .load()
        .await
}

/// Builds the S3 client sessions and workers use, with path-style
/// addressing, so caller and worker address the bucket the same way,
/// including against S3-compatible endpoints (`AWS_ENDPOINT_URL`).
pub(crate) fn s3_client(aws_cfg: &aws_config::SdkConfig) -> S3Client {
    S3Client::from_conf(
        aws_sdk_s3::config::Builder::from(aws_cfg)
            .force_path_style(true)
            .build(),
    )
}

// ---------- S3 helpers ----------

pub async fn upload_tasks(
    s3: &S3Client,
    bucket: &str,
    session_id: &str,
    fn_name: &str,
    chunks: Vec<Vec<serde_json::Value>>,
) -> Result<()> {
    let semaphore = std::sync::Arc::new(tokio::sync::Semaphore::new(20));
    let mut handles = Vec::with_capacity(chunks.len());

    for (idx, chunk) in chunks.into_iter().enumerate() {
        let permit = semaphore.clone().acquire_owned().await.unwrap();
        let s3 = s3.clone();
        let bucket = bucket.to_string();
        let session_id = session_id.to_string();
        let fn_name = fn_name.to_string();

        handles.push(tokio::spawn(async move {
            let _permit = permit;
            let data = serialize_task(&fn_name, idx, chunk)?;
            let tid = task_id(idx);
            let key = s3_task_key(&session_id, &tid);
            s3.put_object()
                .bucket(&bucket)
                .key(&key)
                .body(aws_sdk_s3::primitives::ByteStream::from(data))
                .send()
                .await
                .map_err(|e| FerroError::Aws(format!("uploading task {key}: {e}")))?;
            Ok::<(), FerroError>(())
        }));
    }

    for h in handles {
        h.await
            .map_err(|e| FerroError::Aws(format!("task upload join error: {e}")))??;
    }
    Ok(())
}

pub(crate) async fn write_manifest_to<S: ObjectStore>(
    store: &S,
    manifest: &Manifest,
) -> Result<()> {
    let key = s3_manifest_key(&manifest.session_id);
    let data = serde_json::to_vec(manifest)?;
    store
        .put(&key, data)
        .await
        .map_err(|e| FerroError::Aws(format!("writing manifest: {e}")))
}

pub async fn write_manifest(s3: &S3Client, bucket: &str, manifest: &Manifest) -> Result<()> {
    let key = s3_manifest_key(&manifest.session_id);
    let data = serde_json::to_vec(manifest)?;
    s3.put_object()
        .bucket(bucket)
        .key(&key)
        .body(aws_sdk_s3::primitives::ByteStream::from(data))
        .send()
        .await
        .map_err(|e| FerroError::Aws(format!("writing manifest: {e}")))?;
    Ok(())
}

// ---------- ECS launch ----------

/// Registers the session's task definition and returns its ARN.
async fn register_task_definition(
    ecs: &aws_sdk_ecs::Client,
    cfg: &Config,
    session_id: &str,
    opts: &RunOptions,
) -> Result<String> {
    let family = session_task_family(session_id);
    let cpu_str = format!("{}", opts.cpu * 1024);
    let memory_str = format!("{}", opts.memory_gb * 1024);

    let static_env = worker_environment(session_id, &cfg.s3_bucket, &opts.region);
    let log_config = worker_log_configuration(&opts.region)?;

    let container_def = ContainerDefinition::builder()
        .name("worker")
        .image(&opts.image_uri)
        .essential(true)
        .set_environment(Some(static_env))
        .log_configuration(log_config)
        .build();

    let runtime_platform = RuntimePlatform::builder()
        .cpu_architecture(if opts.arch == "arm64" {
            CpuArchitecture::Arm64
        } else {
            CpuArchitecture::X8664
        })
        .operating_system_family(OsFamily::Linux)
        .build();

    let task_def_out = ecs
        .register_task_definition()
        .family(&family)
        .network_mode(NetworkMode::Awsvpc)
        .requires_compatibilities(Compatibility::Fargate)
        .cpu(&cpu_str)
        .memory(&memory_str)
        .execution_role_arn(&cfg.execution_role_arn)
        .task_role_arn(&cfg.task_role_arn)
        .container_definitions(container_def)
        .runtime_platform(runtime_platform)
        .send()
        .await
        .map_err(|e| FerroError::Aws(format!("registering task definition: {e}")))?;

    let task_def_arn = task_def_out
        .task_definition()
        .and_then(|td| td.task_definition_arn())
        .ok_or_else(|| FerroError::Aws("no task definition ARN returned".to_string()))?
        .to_string();
    tracing::debug!(task_def_arn = %task_def_arn, "registered ECS task definition");
    Ok(task_def_arn)
}

/// Returns the default VPC's subnets and its `default` security group.
async fn default_network(ec2: &aws_sdk_ec2::Client) -> Result<(Vec<String>, String)> {
    let vpc_id = get_default_vpc_id(ec2).await?;
    let subnets = get_vpc_subnets(ec2, &vpc_id).await?;
    let sg = get_default_security_group(ec2, &vpc_id).await?;
    Ok((subnets, sg))
}

/// The environment baked into the session's task definition. Each task adds
/// `BURST_TASK_ID` and `BURST_FUNCTION_NAME` as container overrides.
fn worker_environment(session_id: &str, bucket: &str, region: &str) -> Vec<KeyValuePair> {
    [
        ("BURST_SESSION_ID", session_id),
        ("BURST_S3_BUCKET", bucket),
        ("BURST_REGION", region),
        ("BURST_LANG", "rust"),
        ("BURST_WORKER", "1"),
    ]
    .into_iter()
    .map(|(name, value)| KeyValuePair::builder().name(name).value(value).build())
    .collect()
}

/// Worker logs go to `/burst/workers` with stream prefix `burst`, as for
/// every burst library, so streams are `burst/worker/{ecs-task-id}`.
fn worker_log_configuration(region: &str) -> Result<LogConfiguration> {
    LogConfiguration::builder()
        .log_driver(LogDriver::Awslogs)
        .options("awslogs-group", "/burst/workers")
        .options("awslogs-region", region)
        .options("awslogs-stream-prefix", "burst")
        .options("awslogs-create-group", "true")
        .build()
        .map_err(|e| FerroError::Aws(format!("building log configuration: {e}")))
}

fn compute_wave_size(quota_vcpu: f64, cpu_per_task: u32, task_count: usize) -> usize {
    if quota_vcpu > 0.0 && cpu_per_task > 0 {
        let ws = (quota_vcpu as usize) / (cpu_per_task as usize);
        if ws > 0 && ws < task_count {
            return ws;
        }
    }
    task_count
}

#[derive(Clone, Copy)]
struct TaskLaunchCtx<'a> {
    session_id: &'a str,
    task_def_arn: &'a str,
    fn_name: &'a str,
    index: usize,
    subnets: &'a [String],
    sg: &'a str,
}

async fn run_one_task(
    ecs: &aws_sdk_ecs::Client,
    cfg: &Config,
    ctx: TaskLaunchCtx<'_>,
    opts: &RunOptions,
) -> Result<()> {
    let task_def_arn = ctx.task_def_arn;
    let fn_name = ctx.fn_name;
    let index = ctx.index;
    let subnets = ctx.subnets;
    let sg = ctx.sg;
    let tid = task_id(index);

    // Per-task environment overrides (set at RunTask time)
    let per_task_env = vec![
        KeyValuePair::builder()
            .name("BURST_TASK_ID")
            .value(&tid)
            .build(),
        KeyValuePair::builder()
            .name("BURST_FUNCTION_NAME")
            .value(fn_name)
            .build(),
    ];

    let container_override = ContainerOverride::builder()
        .name("worker")
        .set_environment(Some(per_task_env))
        .build();

    let task_override = TaskOverride::builder()
        .container_overrides(container_override)
        .build();

    let vpc_cfg = AwsVpcConfiguration::builder()
        .set_subnets(Some(subnets.to_vec()))
        .set_security_groups(Some(vec![sg.to_string()]))
        .assign_public_ip(AssignPublicIp::Enabled)
        .build()
        .map_err(|e| FerroError::Aws(format!("building VPC config: {e}")))?;

    let net_cfg = NetworkConfiguration::builder()
        .awsvpc_configuration(vpc_cfg)
        .build();

    let mut req = ecs
        .run_task()
        .cluster(&cfg.ecs_cluster)
        .task_definition(task_def_arn)
        .network_configuration(net_cfg)
        .overrides(task_override)
        // startedBy identifies the session in the ECS console and CLI.
        .started_by(ctx.session_id);

    if opts.spot {
        req = req.capacity_provider_strategy(
            CapacityProviderStrategyItem::builder()
                .capacity_provider("FARGATE_SPOT")
                .weight(1)
                .build()
                .map_err(|e| FerroError::Aws(format!("building capacity provider: {e}")))?,
        );
    } else {
        req = req.launch_type(LaunchType::Fargate);
    }

    let out = req
        .send()
        .await
        .map_err(|e| FerroError::Aws(format!("RunTask for {tid}: {e}")))?;

    if let Some(f) = out.failures().first() {
        return Err(FerroError::Aws(format!(
            "ECS task failure for {tid}: {} — {}",
            f.reason().unwrap_or("unknown"),
            f.detail().unwrap_or("")
        )));
    }

    tracing::debug!(task_id = %tid, "launched ECS task");
    Ok(())
}

// ---------- VPC helpers ----------

async fn get_default_vpc_id(ec2: &aws_sdk_ec2::Client) -> Result<String> {
    let vpcs = ec2
        .describe_vpcs()
        .filters(
            aws_sdk_ec2::types::Filter::builder()
                .name("isDefault")
                .values("true")
                .build(),
        )
        .send()
        .await
        .map_err(|e| FerroError::Aws(format!("describing VPCs: {e}")))?;

    let vpc_id = vpcs
        .vpcs()
        .first()
        .and_then(|v| v.vpc_id())
        .ok_or_else(|| FerroError::Setup {
            step: "find default VPC".to_string(),
            cause: "no default VPC found in region".to_string(),
            remediation: "create a default VPC with `aws ec2 create-default-vpc`".to_string(),
        })?
        .to_string();
    Ok(vpc_id)
}

async fn get_vpc_subnets(ec2: &aws_sdk_ec2::Client, vpc_id: &str) -> Result<Vec<String>> {
    let subnets_out = ec2
        .describe_subnets()
        .filters(
            aws_sdk_ec2::types::Filter::builder()
                .name("vpc-id")
                .values(vpc_id)
                .build(),
        )
        .send()
        .await
        .map_err(|e| FerroError::Aws(format!("describing subnets: {e}")))?;

    let ids: Vec<String> = subnets_out
        .subnets()
        .iter()
        .filter_map(|s| s.subnet_id())
        .map(|s| s.to_string())
        .collect();

    if ids.is_empty() {
        return Err(FerroError::Setup {
            step: "find default VPC subnets".to_string(),
            cause: "no subnets found in default VPC".to_string(),
            remediation: "ensure your default VPC has subnets".to_string(),
        });
    }
    Ok(ids)
}

/// The filters for the `default` security group of the VPC `vpc_id`. Every
/// VPC has a group named `default`, so the name alone can match another VPC's.
fn default_security_group_filters(vpc_id: &str) -> Vec<aws_sdk_ec2::types::Filter> {
    vec![
        aws_sdk_ec2::types::Filter::builder()
            .name("vpc-id")
            .values(vpc_id)
            .build(),
        aws_sdk_ec2::types::Filter::builder()
            .name("group-name")
            .values("default")
            .build(),
    ]
}

async fn get_default_security_group(ec2: &aws_sdk_ec2::Client, vpc_id: &str) -> Result<String> {
    let out = ec2
        .describe_security_groups()
        .set_filters(Some(default_security_group_filters(vpc_id)))
        .send()
        .await
        .map_err(|e| FerroError::Aws(format!("describing security groups: {e}")))?;

    out.security_groups()
        .first()
        .and_then(|sg| sg.group_id())
        .map(|s| s.to_string())
        .ok_or_else(|| FerroError::Setup {
            step: "find default security group".to_string(),
            cause: format!("no default security group found in VPC {vpc_id}"),
            remediation: "ensure the default VPC has a default security group".to_string(),
        })
}

// ---------- Polling ----------

/// Polls the task status objects every 2 seconds until tasks `0..task_count`
/// all have a terminal status (`done`, `partial` or `failed`), or returns
/// [`FerroError::Timeout`] once `deadline` passes.
///
/// This reads S3 only. `map` additionally asks ECS whether the workers are
/// alive, so a worker that dies without writing a final status fails its
/// chunk instead of being waited on until the deadline.
pub async fn poll_results(
    s3: &S3Client,
    bucket: &str,
    session_id: &str,
    task_count: usize,
    deadline: Option<Instant>,
) -> Result<()> {
    let store = S3Store::new(s3.clone(), bucket);
    let mut watcher = TaskWatcher::<_, EcsCluster>::new(&store, None, session_id, task_count);
    watcher.timeout_secs = deadline
        .map(|d| {
            d.saturating_duration_since(Instant::now())
                .as_secs_f64()
                .round() as u64
        })
        .unwrap_or(0);
    watcher.wait(0, task_count, deadline).await
}

// ---------- Result download ----------

/// Downloads the result payloads of tasks `0..task_count`, in task order.
///
/// A task whose status is `failed` and that has no `.result` (its worker
/// failed before or after running the items, or died) gets a payload with one
/// error per item of its chunk, each carrying the task's `.error` text
/// (`"task failed"` if there is none). The item count is read from the
/// task's `.task` object.
pub async fn download_results(
    s3: &S3Client,
    bucket: &str,
    session_id: &str,
    task_count: usize,
) -> Result<Vec<ResultPayload>> {
    let store = S3Store::new(s3.clone(), bucket);
    download_payloads(&store, session_id, task_count, None).await
}

/// Like [`download_results`], with each chunk's item count given by
/// `chunk_sizes` when the caller knows it.
pub(crate) async fn download_payloads<S: ObjectStore>(
    store: &S,
    session_id: &str,
    task_count: usize,
    chunk_sizes: Option<&[usize]>,
) -> Result<Vec<ResultPayload>> {
    let semaphore = std::sync::Arc::new(tokio::sync::Semaphore::new(20));
    let mut handles = Vec::with_capacity(task_count);

    for i in 0..task_count {
        let permit = semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| FerroError::Aws(format!("result download semaphore: {e}")))?;
        let store = store.clone();
        let session_id = session_id.to_string();
        let chunk_size = chunk_sizes.and_then(|sizes| sizes.get(i).copied());

        handles.push(tokio::spawn(async move {
            let _permit = permit;
            download_payload(&store, &session_id, i, chunk_size).await
        }));
    }

    let mut payloads = Vec::with_capacity(task_count);
    for h in handles {
        let payload = h
            .await
            .map_err(|e| FerroError::Aws(format!("result download join error: {e}")))??;
        payloads.push(payload);
    }
    Ok(payloads)
}

/// Returns task `idx`'s result payload; see [`download_results`].
async fn download_payload<S: ObjectStore>(
    store: &S,
    session_id: &str,
    idx: usize,
    chunk_size: Option<usize>,
) -> Result<ResultPayload> {
    let tid = task_id(idx);
    let result_key = s3_result_key(session_id, &tid);
    if let Some(data) = store.get(&result_key).await? {
        return deserialize_result(&data);
    }

    // No .result: only a task that failed as a whole may lack one.
    let status = store
        .get(&s3_status_key(session_id, &tid))
        .await?
        .map(|b| String::from_utf8_lossy(&b).trim().to_string())
        .unwrap_or_default();
    if status != "failed" {
        return Err(FerroError::Aws(format!(
            "result {result_key} is missing (task status {status:?})"
        )));
    }

    let msg = store
        .get(&s3_error_key(session_id, &tid))
        .await?
        .map(|b| String::from_utf8_lossy(&b).trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "task failed".to_string());

    let n = match chunk_size {
        Some(n) => n,
        None => count_task_items(store, session_id, &tid).await?,
    };
    Ok(failed_task_payload(n, &msg))
}

/// Returns the number of items in a task's `.task` object.
async fn count_task_items<S: ObjectStore>(store: &S, session_id: &str, tid: &str) -> Result<usize> {
    let key = s3_task_key(session_id, tid);
    let data = store.get(&key).await?.ok_or_else(|| {
        FerroError::Aws(format!(
            "task {key} is missing, so its failed items cannot be counted"
        ))
    })?;
    Ok(deserialize_task(&data)?.items.len())
}

/// The result of a task that failed as a whole: `n` items, each with no
/// result and the error `msg`.
pub(crate) fn failed_task_payload(n: usize, msg: &str) -> ResultPayload {
    ResultPayload {
        results: vec![None; n],
        errors: vec![Some(msg.to_string()); n],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifests_report_the_crate_version() {
        assert_eq!(LIBRARY_VERSION, env!("CARGO_PKG_VERSION"));
        assert_eq!(LIBRARY_VERSION, "0.2.0");
    }
    use crate::ecs::fake::FakeCluster;
    use crate::ecs::{ContainerState, EcsTask};
    use crate::serialize::serialize_result;
    use crate::store::mem::MemStore;
    use crate::worker::run_task;

    const SID: &str = "rs-20260101-00000000";

    fn put_task(store: &MemStore, i: usize, fn_name: &str, items: &[i64]) {
        let items = items.iter().map(|x| serde_json::json!(x)).collect();
        store.insert(
            &s3_task_key(SID, &task_id(i)),
            serialize_task(fn_name, i, items).unwrap(),
        );
    }

    fn fast_watcher<'a>(
        store: &'a MemStore,
        cluster: Option<&'a FakeCluster>,
        n: usize,
    ) -> TaskWatcher<'a, MemStore, FakeCluster> {
        let mut w = TaskWatcher::new(store, cluster, SID, n);
        w.poll_every = Duration::from_millis(5);
        w.liveness_every = Duration::ZERO;
        w
    }

    fn partial(
        r: Result<Vec<Option<serde_json::Value>>>,
    ) -> (
        Vec<Option<serde_json::Value>>,
        Vec<Option<String>>,
        usize,
        usize,
    ) {
        match r {
            Err(FerroError::Partial {
                results,
                errors,
                failed,
                succeeded,
            }) => (results, errors, failed, succeeded),
            other => panic!("expected Partial, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn unreadable_task_fails_its_chunk_and_keeps_the_rest() {
        crate::registry::register("session_test_double", |x: i64| Ok::<i64, String>(x * 2));
        let store = MemStore::new();
        put_task(&store, 0, "session_test_double", &[1, 2]);
        store.insert(&s3_task_key(SID, &task_id(1)), "{not a task");
        put_task(&store, 2, "session_test_double", &[5, 6, 7]);
        for i in 0..3 {
            let _ = run_task(&store, SID, &task_id(i), "session_test_double").await;
        }

        fast_watcher(&store, None, 3)
            .wait(0, 3, None)
            .await
            .unwrap();
        let payloads = download_payloads(&store, SID, 3, Some(&[2, 2, 3]))
            .await
            .unwrap();
        let (results, errors, failed, succeeded) = partial(flatten_payloads(payloads, false));

        let j = |x: i64| Some(serde_json::json!(x));
        assert_eq!(results, vec![j(2), j(4), None, None, j(10), j(12), j(14)]);
        assert_eq!((failed, succeeded), (2, 5));
        assert!(errors[0].is_none() && errors[4].is_none());
        let msg = errors[2].as_deref().unwrap();
        assert!(msg.starts_with("deserializing task:"), "{msg}");
        assert_eq!(errors[2], errors[3]);
    }

    #[tokio::test]
    async fn failed_task_without_error_object_says_task_failed() {
        let store = MemStore::new();
        store.insert(&s3_status_key(SID, &task_id(0)), "failed");
        put_task(&store, 0, "unused", &[1, 2, 3]);
        // No chunk sizes: the item count comes from the .task object.
        let payloads = download_payloads(&store, SID, 1, None).await.unwrap();
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].results, vec![None, None, None]);
        assert_eq!(payloads[0].errors, vec![Some("task failed".to_string()); 3]);
    }

    #[tokio::test]
    async fn missing_result_of_a_done_task_is_an_error() {
        let store = MemStore::new();
        store.insert(&s3_status_key(SID, &task_id(0)), "done");
        let err = download_payloads(&store, SID, 1, Some(&[1]))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("is missing"), "{err}");
    }

    #[tokio::test]
    async fn dead_worker_fails_its_chunk_instead_of_hanging() {
        // Task 0 finished; task 1's worker was OOM-killed after writing "running".
        let store = MemStore::new();
        store.insert(&s3_status_key(SID, &task_id(0)), "done");
        store.insert(
            &s3_result_key(SID, &task_id(0)),
            serialize_result(vec![Some(serde_json::json!("a"))], vec![None]).unwrap(),
        );
        store.insert(&s3_status_key(SID, &task_id(1)), "running");
        let cluster = FakeCluster::new();
        cluster.set_tasks(vec![EcsTask {
            burst_task_id: task_id(1),
            last_status: "STOPPED".into(),
            containers: vec![ContainerState {
                exit_code: Some(137),
                reason: "OutOfMemoryError: Container killed due to memory usage".into(),
            }],
            ..Default::default()
        }]);

        // No deadline: this returned only because the dead worker was detected.
        tokio::time::timeout(
            Duration::from_secs(5),
            fast_watcher(&store, Some(&cluster), 2).wait(0, 2, None),
        )
        .await
        .expect("waiting should end once ECS reports the worker stopped")
        .unwrap();

        let payloads = download_payloads(&store, SID, 2, Some(&[1, 2]))
            .await
            .unwrap();
        let (results, errors, failed, succeeded) = partial(flatten_payloads(payloads, false));
        assert_eq!(results, vec![Some(serde_json::json!("a")), None, None]);
        assert_eq!((failed, succeeded), (2, 1));
        let want =
            "ECS task stopped: OutOfMemoryError: Container killed due to memory usage (exit 137)";
        assert_eq!(errors[1].as_deref(), Some(want));
        assert_eq!(errors[2].as_deref(), Some(want));
    }

    #[test]
    fn flatten_counts_only_non_empty_errors_as_failures() {
        let payloads = vec![ResultPayload {
            // A null result with no error is a successful null (e.g. `()`).
            results: vec![None, Some(serde_json::json!(2)), None, None],
            errors: vec![None, Some(String::new()), Some("bad".into()), None],
        }];
        let (results, errors, failed, succeeded) = partial(flatten_payloads(payloads, false));
        assert_eq!(
            results,
            vec![
                Some(serde_json::Value::Null),
                Some(serde_json::json!(2)),
                None,
                Some(serde_json::Value::Null)
            ]
        );
        assert_eq!(errors, vec![None, None, Some("bad".to_string()), None]);
        assert_eq!((failed, succeeded), (1, 3));
    }

    #[test]
    fn flatten_without_failures_keeps_null_outputs() {
        let payloads = vec![ResultPayload {
            results: vec![None, Some(serde_json::json!(1))],
            errors: vec![None, None],
        }];
        assert_eq!(
            flatten_payloads(payloads, false).unwrap(),
            vec![Some(serde_json::Value::Null), Some(serde_json::json!(1))]
        );
    }

    #[tokio::test]
    async fn empty_error_from_the_function_is_a_failure_end_to_end() {
        crate::registry::register("session_test_empty_err", |x: i64| {
            if x == 2 {
                Err(String::new())
            } else {
                Ok(x)
            }
        });
        let store = MemStore::new();
        put_task(&store, 0, "session_test_empty_err", &[1, 2, 3]);
        run_task(&store, SID, &task_id(0), "session_test_empty_err")
            .await
            .unwrap();
        let payloads = download_payloads(&store, SID, 1, Some(&[3])).await.unwrap();
        let (results, errors, failed, succeeded) = partial(flatten_payloads(payloads, false));
        assert_eq!(
            results,
            vec![Some(serde_json::json!(1)), None, Some(serde_json::json!(3))]
        );
        assert_eq!(
            errors[1].as_deref(),
            Some(crate::worker::EMPTY_ERROR_MESSAGE)
        );
        assert_eq!((failed, succeeded), (1, 2));
    }

    fn test_config(spot: bool) -> Config {
        serde_json::from_value(serde_json::json!({
            "region": "us-east-1",
            "s3_bucket": "b",
            "ecs_cluster": "burst-cluster",
            "ecr_base_uri": "123456789012.dkr.ecr.us-east-1.amazonaws.com",
            "execution_role_arn": "arn:aws:iam::123456789012:role/burst-execution-role",
            "task_role_arn": "arn:aws:iam::123456789012:role/burst-task-role",
            "spot": spot
        }))
        .unwrap()
    }

    #[test]
    fn spot_option_overrides_config_both_ways() {
        let on = test_config(true);
        let off = test_config(false);
        let opts = |o: crate::MapOptions, c: &Config| RunOptions::from_map_options(&o, c).spot;
        assert!(!opts(crate::MapOptions::new().spot(false), &on));
        assert!(opts(crate::MapOptions::new().spot(true), &off));
        assert!(opts(crate::MapOptions::new(), &on));
        assert!(!opts(crate::MapOptions::new(), &off));
    }

    #[tokio::test]
    async fn explicit_region_wins_over_the_sdk_region_chain() {
        std::env::set_var("AWS_REGION", "eu-west-1");
        let cfg = build_aws_config("us-east-2").await;
        std::env::remove_var("AWS_REGION");
        assert_eq!(cfg.region().map(|r| r.as_ref()), Some("us-east-2"));
        let s3 = s3_client(&cfg);
        assert_eq!(s3.config().region().map(|r| r.as_ref()), Some("us-east-2"));
    }

    #[test]
    fn security_group_is_looked_up_in_the_default_vpc() {
        let filters = default_security_group_filters("vpc-0abc");
        let pairs: Vec<(&str, Vec<&str>)> = filters
            .iter()
            .map(|f| {
                (
                    f.name().unwrap(),
                    f.values().iter().map(String::as_str).collect(),
                )
            })
            .collect();
        assert_eq!(
            pairs,
            vec![
                ("vpc-id", vec!["vpc-0abc"]),
                ("group-name", vec!["default"])
            ]
        );
    }

    #[test]
    fn task_definition_environment_and_logs_follow_the_contract() {
        let env: Vec<(String, String)> = worker_environment(SID, "my-bucket", "us-west-2")
            .iter()
            .map(|kv| {
                (
                    kv.name().unwrap().to_string(),
                    kv.value().unwrap().to_string(),
                )
            })
            .collect();
        let want = [
            ("BURST_SESSION_ID", SID),
            ("BURST_S3_BUCKET", "my-bucket"),
            ("BURST_REGION", "us-west-2"),
            ("BURST_LANG", "rust"),
            ("BURST_WORKER", "1"),
        ];
        assert_eq!(
            env,
            want.iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<Vec<_>>()
        );

        let logs = worker_log_configuration("us-west-2").unwrap();
        let opts = logs.options().unwrap();
        assert_eq!(opts["awslogs-group"], "/burst/workers");
        assert_eq!(opts["awslogs-stream-prefix"], "burst");
        assert_eq!(opts["awslogs-region"], "us-west-2");
    }

    #[tokio::test]
    async fn waves_wait_for_the_previous_wave() {
        let store = MemStore::new();
        let mut w = fast_watcher(&store, None, 5);
        let launched =
            std::sync::Arc::new(std::sync::Mutex::new(Vec::<(usize, Vec<String>)>::new()));
        let log = launched.clone();
        let st = store.clone();
        launch_in_waves(&mut w, 5, 2, None, move |i| {
            // Record what had finished when task i was launched, then let
            // the "worker" finish at once.
            let finished: Vec<String> = (0..5)
                .filter(|j| st.text(&s3_status_key(SID, &task_id(*j))).is_some())
                .map(task_id)
                .collect();
            log.lock().unwrap().push((i, finished));
            st.insert(&s3_status_key(SID, &task_id(i)), "done");
            async { Ok(()) }
        })
        .await
        .unwrap();

        let launched = launched.lock().unwrap();
        let order: Vec<usize> = launched.iter().map(|(i, _)| *i).collect();
        assert_eq!(order, vec![0, 1, 2, 3, 4]);
        // Task 2 (second wave) was launched only after tasks 0 and 1 were done,
        // and task 4 only after 2 and 3.
        assert!(launched[2].1.contains(&task_id(0)) && launched[2].1.contains(&task_id(1)));
        assert!(launched[4].1.contains(&task_id(3)));
    }

    #[tokio::test]
    async fn wave_launch_error_stops_launching() {
        let store = MemStore::new();
        let mut w = fast_watcher(&store, None, 3);
        let err = launch_in_waves(&mut w, 3, 3, None, |i| async move {
            if i == 1 {
                Err(FerroError::Aws("RunTask for task-0001: capacity".into()))
            } else {
                Ok(())
            }
        })
        .await
        .unwrap_err();
        assert!(err.to_string().contains("task-0001"), "{err}");
    }

    fn running(tid: &str, arn: &str) -> EcsTask {
        EcsTask {
            task_arn: arn.into(),
            burst_task_id: tid.into(),
            last_status: "RUNNING".into(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn successful_session_deletes_task_files_and_deregisters() {
        let store = MemStore::new();
        store.insert(&s3_manifest_key(SID), "{}");
        for i in 0..2 {
            let tid = task_id(i);
            for key in [
                s3_task_key(SID, &tid),
                s3_result_key(SID, &tid),
                s3_status_key(SID, &tid),
            ] {
                store.insert(&key, "x");
            }
        }
        store.insert(&s3_error_key(SID, &task_id(1)), "boom");
        let cluster = FakeCluster::new();
        cluster.set_tasks(vec![running(&task_id(0), "arn:task/0")]);

        finish_session(&store, &cluster, SID, 2, Some("arn:td/burst-x:1"), false).await;

        assert_eq!(store.keys(), vec![s3_manifest_key(SID)]);
        assert_eq!(
            *cluster.deregistered.lock().unwrap(),
            vec!["arn:td/burst-x:1"]
        );
        // A successful session does not stop anything.
        assert!(cluster.stopped.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn failed_session_stops_running_workers_first() {
        let store = MemStore::new();
        store.insert(&s3_task_key(SID, &task_id(0)), "x");
        let cluster = FakeCluster::new();
        cluster.set_tasks(vec![
            running(&task_id(0), "arn:task/0"),
            EcsTask {
                last_status: "STOPPED".into(),
                ..running(&task_id(1), "arn:task/1")
            },
        ]);

        finish_session(&store, &cluster, SID, 2, Some("arn:td/burst-x:1"), true).await;

        assert_eq!(*cluster.stopped.lock().unwrap(), vec!["arn:task/0"]);
        assert_eq!(
            *cluster.deregistered.lock().unwrap(),
            vec!["arn:td/burst-x:1"]
        );
        assert!(store.keys().is_empty());
    }

    #[tokio::test]
    async fn failure_before_registering_only_deletes_files() {
        let store = MemStore::new();
        store.insert(&s3_task_key(SID, &task_id(0)), "x");
        let cluster = FakeCluster::new();
        cluster.set_tasks(vec![running(&task_id(0), "arn:task/other")]);
        finish_session(&store, &cluster, SID, 1, None, true).await;
        assert!(store.keys().is_empty());
        assert!(cluster.stopped.lock().unwrap().is_empty());
        assert!(cluster.deregistered.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn manifest_round_trips_with_lifecycle_fields() {
        let store = MemStore::new();
        let m = Manifest {
            session_id: SID.into(),
            language: "rust".into(),
            status: "complete".into(),
            tasks_total: 2,
            tasks_complete: 1,
            tasks_failed: 1,
            workers_active: 0,
            cost_actual: 0.01,
            cost_estimate_per_hour: 0.5,
            created_at: "2026-01-01T00:00:00+00:00".into(),
            updated_at: "2026-01-01T00:01:00+00:00".into(),
            elapsed_seconds: 60.0,
            chunk_count: 2,
            task_count: 2,
            workers_requested: 2,
            workers_actual: 2,
            cpu: 1,
            memory_gb: 2,
            backend: "fargate".into(),
            spot: false,
            region: "us-east-1".into(),
            env_hash: "abc".into(),
            library_version: LIBRARY_VERSION.into(),
        };
        write_manifest_to(&store, &m).await.unwrap();
        let v: serde_json::Value =
            serde_json::from_str(&store.text(&s3_manifest_key(SID)).unwrap()).unwrap();
        assert_eq!(v["status"], "complete");
        assert_eq!(v["updated_at"], "2026-01-01T00:01:00+00:00");
        assert_eq!(v["elapsed_seconds"], 60.0);
        assert_eq!(v["tasks_complete"], 1);
        assert_eq!(v["tasks_failed"], 1);
        assert_eq!(v["cost_actual"], 0.01);
    }

    #[tokio::test]
    async fn tolerant_flatten_returns_none_for_a_failed_chunk() {
        let payloads = vec![
            failed_task_payload(2, "task failed"),
            ResultPayload {
                results: vec![Some(serde_json::json!(1))],
                errors: vec![None],
            },
        ];
        let out = flatten_payloads(payloads, true).unwrap();
        assert_eq!(out, vec![None, None, Some(serde_json::json!(1))]);
    }
}
