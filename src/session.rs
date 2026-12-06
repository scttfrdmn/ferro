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
use tokio::time::sleep;

use crate::config::Config;
use crate::errors::{FerroError, Result};
use crate::serialize::{deserialize_result, serialize_task};

/// Library version embedded in manifests.
pub const LIBRARY_VERSION: &str = "0.1.0";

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
    pub timeout_secs: u64,
    pub region: String,
    /// Full ECR image URI for the worker container.
    pub image_uri: String,
    /// CPU architecture: `"arm64"` for Graviton, `"x86_64"` (default) for Intel/AMD.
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
            spot: opts.spot || cfg.spot,
            max_cost: if opts.max_cost > 0.0 {
                opts.max_cost
            } else {
                cfg.max_cost_per_job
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

/// Runs a complete burst session end-to-end:
/// 1. Cost check
/// 2. Chunk items → serialize → upload to S3
/// 3. Write manifest
/// 4. Launch ECS Fargate tasks (one per chunk)
/// 5. Poll S3 status files every 2 s until all tasks reach a terminal state
/// 6. Download + flatten results
/// 7. Fire-and-forget cleanup of `.task`, `.result`, `.status` files
pub async fn run_session(
    cfg: &Config,
    items_json: Vec<serde_json::Value>,
    fn_name: &str,
    opts: &RunOptions,
) -> Result<Vec<Option<serde_json::Value>>> {
    let session_id = generate_session_id();
    tracing::info!(
        session_id = %session_id,
        fn_name = %fn_name,
        items = items_json.len(),
        "ferro session starting"
    );

    // Pre-flight cost check
    let cost_per_hour = estimate_cost_per_hour(opts.cpu, opts.memory_gb, opts.workers);
    if opts.max_cost > 0.0 && cost_per_hour > opts.max_cost {
        return Err(FerroError::CostLimit {
            limit: opts.max_cost,
            estimated: cost_per_hour,
        });
    }

    let aws_cfg = build_aws_config(&opts.region).await;
    let s3 = S3Client::from_conf(
        aws_sdk_s3::config::Builder::from(&aws_cfg)
            .force_path_style(true)
            .build(),
    );
    let ecs_client = aws_sdk_ecs::Client::new(&aws_cfg);
    let ec2_client = aws_sdk_ec2::Client::new(&aws_cfg);

    // Chunk items
    let chunks = chunk_items(items_json, opts.workers);
    let n_chunks = chunks.len();
    tracing::info!(
        chunks = n_chunks,
        workers_requested = opts.workers,
        "ferro chunked items"
    );

    // Upload task files concurrently
    upload_tasks(&s3, &cfg.s3_bucket, &session_id, fn_name, chunks).await?;
    tracing::info!("ferro tasks uploaded to S3");

    // Write initial manifest
    let manifest = Manifest {
        session_id: session_id.clone(),
        language: "rust".to_string(),
        status: "running".to_string(),
        tasks_total: n_chunks,
        tasks_complete: 0,
        tasks_failed: 0,
        workers_active: 0,
        cost_actual: 0.0,
        cost_estimate_per_hour: cost_per_hour,
        created_at: Utc::now().to_rfc3339(),
        chunk_count: n_chunks,
        task_count: n_chunks,
        workers_requested: opts.workers,
        workers_actual: n_chunks,
        cpu: opts.cpu,
        memory_gb: opts.memory_gb,
        backend: opts.backend.clone(),
        spot: opts.spot,
        region: opts.region.clone(),
        env_hash: String::new(),
        library_version: LIBRARY_VERSION.to_string(),
    };
    write_manifest(&s3, &cfg.s3_bucket, &manifest).await?;

    // Launch ECS tasks
    launch_workers(
        &ecs_client,
        &ec2_client,
        cfg,
        &session_id,
        fn_name,
        n_chunks,
        opts,
    )
    .await?;
    tracing::info!("ferro workers launched");

    // Poll until all tasks reach terminal status
    let deadline = if opts.timeout_secs > 0 {
        Some(Instant::now() + Duration::from_secs(opts.timeout_secs))
    } else {
        None
    };
    poll_results(&s3, &cfg.s3_bucket, &session_id, n_chunks, deadline).await?;
    tracing::info!("ferro all tasks terminal");

    // Download results in order
    let payloads = download_results(&s3, &cfg.s3_bucket, &session_id, n_chunks).await?;

    // Fire-and-forget cleanup (manifest is kept)
    {
        let s3_clone = s3.clone();
        let bucket_clone = cfg.s3_bucket.clone();
        let sid_clone = session_id.clone();
        tokio::spawn(async move {
            cleanup_task_files(&s3_clone, &bucket_clone, &sid_clone, n_chunks).await;
        });
    }

    // Flatten and check for partial failures
    let mut all_results: Vec<Option<serde_json::Value>> = Vec::new();
    let mut all_errors: Vec<Option<String>> = Vec::new();
    let mut failed = 0usize;
    let mut succeeded = 0usize;

    for payload in payloads {
        for (val, err) in payload.results.into_iter().zip(payload.errors) {
            let has_err = err.as_deref().is_some_and(|e| !e.is_empty());
            if has_err {
                failed += 1;
                all_results.push(None);
            } else {
                succeeded += 1;
                all_results.push(val);
            }
            all_errors.push(err);
        }
    }

    if failed > 0 && !opts.tolerant {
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

pub async fn build_aws_config(region: &str) -> aws_config::SdkConfig {
    let region_owned = region.to_owned();
    aws_config::defaults(BehaviorVersion::latest())
        .region(
            aws_config::meta::region::RegionProviderChain::default_provider()
                .or_else(aws_sdk_s3::config::Region::new(region_owned)),
        )
        .load()
        .await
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

async fn launch_workers(
    ecs: &aws_sdk_ecs::Client,
    ec2: &aws_sdk_ec2::Client,
    cfg: &Config,
    session_id: &str,
    fn_name: &str,
    task_count: usize,
    opts: &RunOptions,
) -> Result<()> {
    let family = format!("burst-{session_id}");
    let cpu_str = format!("{}", opts.cpu * 1024);
    let memory_str = format!("{}", opts.memory_gb * 1024);

    // Static environment baked into the task definition
    let static_env = vec![
        KeyValuePair::builder()
            .name("BURST_SESSION_ID")
            .value(session_id)
            .build(),
        KeyValuePair::builder()
            .name("BURST_S3_BUCKET")
            .value(&cfg.s3_bucket)
            .build(),
        KeyValuePair::builder()
            .name("BURST_REGION")
            .value(&opts.region)
            .build(),
        KeyValuePair::builder()
            .name("BURST_WORKER")
            .value("1")
            .build(),
    ];

    let log_config = LogConfiguration::builder()
        .log_driver(LogDriver::Awslogs)
        .options("awslogs-group", "/burst/workers")
        .options("awslogs-region", &opts.region)
        .options("awslogs-stream-prefix", "worker")
        .options("awslogs-create-group", "true")
        .build()
        .map_err(|e| FerroError::Aws(format!("building log configuration: {e}")))?;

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

    // Determine wave size from vCPU quota
    let wave_size = compute_wave_size(cfg.fargate_quota_vcpu, opts.cpu, task_count);

    // Discover default VPC networking
    let subnets = get_default_vpc_subnets(ec2).await?;
    let sg = get_default_security_group(ec2).await?;

    let mut launched = 0;
    while launched < task_count {
        let end = (launched + wave_size).min(task_count);
        for i in launched..end {
            run_one_task(
                ecs,
                cfg,
                &TaskLaunchCtx {
                    task_def_arn: &task_def_arn,
                    fn_name,
                    index: i,
                    subnets: &subnets,
                    sg: &sg,
                },
                opts,
            )
            .await?;
        }
        launched = end;
    }

    Ok(())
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

struct TaskLaunchCtx<'a> {
    task_def_arn: &'a str,
    fn_name: &'a str,
    index: usize,
    subnets: &'a [String],
    sg: &'a str,
}

async fn run_one_task(
    ecs: &aws_sdk_ecs::Client,
    cfg: &Config,
    ctx: &TaskLaunchCtx<'_>,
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
        .overrides(task_override);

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

async fn get_default_vpc_subnets(ec2: &aws_sdk_ec2::Client) -> Result<Vec<String>> {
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

    let subnets_out = ec2
        .describe_subnets()
        .filters(
            aws_sdk_ec2::types::Filter::builder()
                .name("vpc-id")
                .values(&vpc_id)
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

async fn get_default_security_group(ec2: &aws_sdk_ec2::Client) -> Result<String> {
    let out = ec2
        .describe_security_groups()
        .filters(
            aws_sdk_ec2::types::Filter::builder()
                .name("group-name")
                .values("default")
                .build(),
        )
        .send()
        .await
        .map_err(|e| FerroError::Aws(format!("describing security groups: {e}")))?;

    out.security_groups()
        .first()
        .and_then(|sg| sg.group_id())
        .map(|s| s.to_string())
        .ok_or_else(|| FerroError::Setup {
            step: "find default security group".to_string(),
            cause: "no default security group found".to_string(),
            remediation: "create a default security group or specify one manually".to_string(),
        })
}

// ---------- Polling ----------

pub async fn poll_results(
    s3: &S3Client,
    bucket: &str,
    session_id: &str,
    task_count: usize,
    deadline: Option<Instant>,
) -> Result<()> {
    loop {
        if let Some(dl) = deadline {
            if Instant::now() >= dl {
                return Err(FerroError::Timeout {
                    session_id: session_id.to_string(),
                });
            }
        }

        let (done, _failed) = count_task_statuses(s3, bucket, session_id, task_count).await;
        tracing::debug!(done = done, total = task_count, "ferro polling status");

        if done >= task_count {
            return Ok(());
        }

        sleep(Duration::from_secs(2)).await;
    }
}

async fn count_task_statuses(
    s3: &S3Client,
    bucket: &str,
    session_id: &str,
    task_count: usize,
) -> (usize, usize) {
    let mut done = 0usize;
    let mut failed = 0usize;

    for i in 0..task_count {
        let tid = task_id(i);
        let key = s3_status_key(session_id, &tid);
        if let Ok(out) = s3.get_object().bucket(bucket).key(&key).send().await {
            if let Ok(bytes) = out.body.collect().await {
                match bytes.into_bytes().as_ref() {
                    b"done" => done += 1,
                    b"failed" | b"partial" => {
                        done += 1;
                        failed += 1;
                    }
                    _ => {}
                }
            }
        }
    }
    (done, failed)
}

// ---------- Result download ----------

pub async fn download_results(
    s3: &S3Client,
    bucket: &str,
    session_id: &str,
    task_count: usize,
) -> Result<Vec<crate::serialize::ResultPayload>> {
    let semaphore = std::sync::Arc::new(tokio::sync::Semaphore::new(20));
    let mut handles = Vec::with_capacity(task_count);

    for i in 0..task_count {
        let permit = semaphore.clone().acquire_owned().await.unwrap();
        let s3 = s3.clone();
        let bucket = bucket.to_string();
        let session_id = session_id.to_string();

        handles.push(tokio::spawn(async move {
            let _permit = permit;
            let tid = task_id(i);
            let key = s3_result_key(&session_id, &tid);
            let out = s3
                .get_object()
                .bucket(&bucket)
                .key(&key)
                .send()
                .await
                .map_err(|e| FerroError::Aws(format!("downloading result {key}: {e}")))?;
            let bytes = out
                .body
                .collect()
                .await
                .map_err(|e| FerroError::Aws(format!("reading result body {key}: {e}")))?
                .into_bytes();
            deserialize_result(&bytes)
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

// ---------- Cleanup ----------

async fn cleanup_task_files(s3: &S3Client, bucket: &str, session_id: &str, task_count: usize) {
    for i in 0..task_count {
        let tid = task_id(i);
        for key in [
            s3_task_key(session_id, &tid),
            s3_result_key(session_id, &tid),
            s3_status_key(session_id, &tid),
        ] {
            if let Err(e) = s3.delete_object().bucket(bucket).key(&key).send().await {
                tracing::warn!(key = %key, error = %e, "cleanup: delete failed");
            }
        }
    }
    tracing::debug!(session_id = %session_id, "ferro cleanup complete");
}

// ---------- Cost estimation ----------

/// Rough Fargate cost estimate (us-west-2 on-demand rates).
fn estimate_cost_per_hour(cpu: u32, memory_gb: u32, workers: usize) -> f64 {
    // $0.04048/vCPU/hr + $0.004445/GB/hr (approximate)
    let per_worker = (cpu as f64) * 0.04048 + (memory_gb as f64) * 0.004445;
    per_worker * (workers as f64)
}
