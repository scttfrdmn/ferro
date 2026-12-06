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
use crate::ecs::{session_task_family, EcsCluster};
use crate::errors::{FerroError, Result};
use crate::image::{normalize_arch, verify_worker_image, EcrRegistry, WorkerImage};
use crate::serialize::{deserialize_result, deserialize_task, serialize_task, ResultPayload};
use crate::store::{ObjectStore, S3Store};
use crate::watch::TaskWatcher;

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
/// 5. Poll S3 status files every 2 s until all tasks reach a terminal state,
///    and every 15 s ask ECS whether unfinished tasks' workers are alive; a
///    task whose worker stopped without a final status is marked `failed`
/// 6. Download + flatten results; a task that failed as a whole contributes
///    one error per item of its chunk
/// 7. Fire-and-forget cleanup of `.task`, `.result`, `.status`, `.error` files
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
    let s3 = s3_client(&aws_cfg);
    let ecs_client = aws_sdk_ecs::Client::new(&aws_cfg);
    let ec2_client = aws_sdk_ec2::Client::new(&aws_cfg);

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

    // Chunk items
    let chunks = chunk_items(items_json, opts.workers);
    let n_chunks = chunks.len();
    let chunk_sizes: Vec<usize> = chunks.iter().map(Vec::len).collect();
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
        env_hash,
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

    // Poll until all tasks reach terminal status; workers whose ECS task
    // stopped without one are marked failed.
    let deadline = if opts.timeout_secs > 0 {
        Some(Instant::now() + Duration::from_secs(opts.timeout_secs))
    } else {
        None
    };
    let store = S3Store::new(s3.clone(), &cfg.s3_bucket);
    let cluster = EcsCluster {
        client: ecs_client.clone(),
        cluster: cfg.ecs_cluster.clone(),
    };
    TaskWatcher::new(&store, Some(&cluster), &session_id, n_chunks)
        .wait(0, n_chunks, deadline)
        .await?;
    tracing::info!("ferro all tasks terminal");

    // Download results in order
    let payloads = download_payloads(&store, &session_id, n_chunks, Some(&chunk_sizes)).await?;

    // Fire-and-forget cleanup (manifest is kept)
    {
        let s3_clone = s3.clone();
        let bucket_clone = cfg.s3_bucket.clone();
        let sid_clone = session_id.clone();
        tokio::spawn(async move {
            cleanup_task_files(&s3_clone, &bucket_clone, &sid_clone, n_chunks).await;
        });
    }

    flatten_payloads(payloads, opts.tolerant)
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

    // Determine wave size from vCPU quota
    let wave_size = compute_wave_size(cfg.fargate_quota_vcpu, opts.cpu, task_count);

    // Discover default VPC networking
    let vpc_id = get_default_vpc_id(ec2).await?;
    let subnets = get_vpc_subnets(ec2, &vpc_id).await?;
    let sg = get_default_security_group(ec2, &vpc_id).await?;

    let mut launched = 0;
    while launched < task_count {
        let end = (launched + wave_size).min(task_count);
        for i in launched..end {
            run_one_task(
                ecs,
                cfg,
                &TaskLaunchCtx {
                    session_id,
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
    TaskWatcher::<_, EcsCluster>::new(&store, None, session_id, task_count)
        .wait(0, task_count, deadline)
        .await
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

// ---------- Cleanup ----------

async fn cleanup_task_files(s3: &S3Client, bucket: &str, session_id: &str, task_count: usize) {
    for i in 0..task_count {
        let tid = task_id(i);
        for key in [
            s3_task_key(session_id, &tid),
            s3_result_key(session_id, &tid),
            s3_status_key(session_id, &tid),
            s3_error_key(session_id, &tid),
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

#[cfg(test)]
mod tests {
    use super::*;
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
