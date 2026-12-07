# API reference

The crate root re-exports the items most programs use:

| Item | Kind | Defined in |
|---|---|---|
| [`map`](#map), [`map_tolerant`](#map_tolerant) | `async fn` | crate root |
| [`MapOptions`](#mapoptions), [`Pool`](#pool) | struct | crate root |
| [`register!`](#register-macro) | macro | `registry` |
| [`register`](#register) | fn | `registry` |
| [`is_worker`](#is_worker), [`run_worker`](#run_worker) | fn, `async fn` | `worker` |
| [`load_config`](#load_config), [`Config`](#config) | fn, struct | `config` |
| [`FerroError`](#ferroerror), [`Result`](#result) | enum, type alias | `errors` |

The modules `config`, `errors`, `registry`, `serialize`, `session` and `worker`
are public as well; see [Lower-level modules](#lower-level-modules).

All `async` functions need a Tokio runtime.

## `pub async fn map<T, U>(fn_name: &str, items: Vec<T>, opts: MapOptions) -> Result<Vec<U>>` { #map }

```rust
where
    T: Serialize + Send + 'static,
    U: DeserializeOwned + Send + 'static,
```

Runs the function registered as `fn_name` on every item across Fargate workers
and returns the results in input order. Loads the config file on every call.

| Parameter | Type | Meaning |
|---|---|---|
| `fn_name` | `&str` | Name the function was registered under. The worker binary must register the same name. |
| `items` | `Vec<T>` | Inputs. Each is converted to JSON with `serde_json`. |
| `opts` | `MapOptions` | Worker count, size, image and limits; see [`MapOptions`](#mapoptions). |

**Returns** `Vec<U>` with one result per item, `results[i]` for `items[i]`.

**Errors**

| Error | When |
|---|---|
| `FerroError::Config` | Config file missing, unreadable or invalid. |
| `FerroError::CostLimit` | Estimated hourly cost exceeds the cost ceiling. Nothing is uploaded or launched. |
| `FerroError::Setup` | No default VPC, no subnets in it, or no security group named `default`. |
| `FerroError::Partial` | At least one item's function returned `Err`. |
| `FerroError::Timeout` | `opts.timeout` passed before every task finished. |
| `FerroError::Aws` | An S3 or ECS call failed, ECS reported a task launch failure, or a result object was missing. Also returned for a failed item when `opts` has `tolerant(true)`. |
| `FerroError::Serialize` | An item could not be converted to JSON, or a result could not be converted to `U`. |

## `pub async fn map_tolerant<T, U>(fn_name: &str, items: Vec<T>, opts: MapOptions) -> Result<Vec<Option<U>>>` { #map_tolerant }

```rust
where
    T: Serialize + Send + 'static,
    U: DeserializeOwned + Send + 'static,
```

Like [`map`](#map), but never returns `FerroError::Partial`. Sets
`tolerant(true)` on `opts`.

**Returns** `Vec<Option<U>>` in input order: `Some(result)` where the function
succeeded, `None` where it returned `Err`. The error messages are not returned;
use `map` and match `FerroError::Partial` if you need them.

**Errors** The same as `map` except `Partial`. A result that cannot be converted
to `U` is reported as `FerroError::Aws` ("deserializing result[i]: ..."), not
`FerroError::Serialize`.

## `pub struct MapOptions` { #mapoptions }

Builder for one map call. Implements `Debug`, `Clone` and `Default` (same as
`new()`). The fields are private; set them with the methods below. A zero or
empty value means "unset" and is filled in when the call runs:

| Option | Type | Unset value | Used when unset |
|---|---|---|---|
| `workers` | `usize` | `0` | Config `default_workers` (10 if absent from the file) |
| `cpu` | `u32` | `0` | Config `default_cpu` (2) |
| `memory_gb` | `u32` | `0` | Config `default_memory_gb` (4) |
| `backend` | `String` | `""` | Config `backend` (`"fargate"`) |
| `spot` | `bool` | `false` | Spot is used if either this or config `spot` is `true` |
| `max_cost` | `f64` | `0.0` | Config `max_cost_per_job`; `0` means no limit |
| `timeout` | `u64` | `0` | No timeout |
| `region` | `String` | `""` | Config `region` |
| `image_uri` | `String` | `""` | Nothing; an empty image is sent to ECS |
| `arch` | `String` | `""` | `"x86_64"` |
| `tolerant` | `bool` | `false` | Not tolerant |

### `pub fn new() -> Self` { #mapoptions-new }

Returns options with every value unset.

### `pub fn workers(mut self, n: usize) -> Self` { #mapoptions-workers }

Number of chunks, and so of ECS tasks. With fewer items than workers, each item
gets its own task.

### `pub fn cpu(mut self, cpu: u32) -> Self` { #mapoptions-cpu }

vCPUs per task, in whole vCPUs. ferro registers the task definition with
`cpu × 1024` CPU units and `memory_gb × 1024` MiB. A combination Fargate does
not accept fails at registration with `FerroError::Aws`. A worker calls the
function on its items one at a time, so extra vCPUs help only if the function
uses them itself.

### `pub fn memory_gb(mut self, gb: u32) -> Self` { #mapoptions-memory_gb }

Memory per task in GB.

### `pub fn backend(mut self, b: impl Into<String>) -> Self` { #mapoptions-backend }

Compute backend, `"fargate"` or `"ec2"`. The value is written to the session
manifest. Tasks always launch on Fargate; `"ec2"` does not change how they
launch.

### `pub fn spot(mut self, spot: bool) -> Self` { #mapoptions-spot }

`true` launches tasks with the `FARGATE_SPOT` capacity provider instead of the
`FARGATE` launch type. Spot tasks can be interrupted. `spot(false)` does not
override `"spot": true` in the config file.

### `pub fn max_cost(mut self, usd: f64) -> Self` { #mapoptions-max_cost }

Cost ceiling in USD per hour. Before uploading anything, ferro estimates
`workers × (cpu × 0.04048 + memory_gb × 0.004445)` USD per hour (fixed
us-west-2 on-demand Fargate rates, regardless of region, Spot or architecture)
and returns `FerroError::CostLimit` if the estimate is higher.

### `pub fn timeout(mut self, secs: u64) -> Self` { #mapoptions-timeout }

Seconds to wait for every task to finish before returning
`FerroError::Timeout`. Checked at the start of each polling round; rounds are
2 seconds apart. `0` waits forever. ECS tasks keep running after a timeout.

### `pub fn region(mut self, r: impl Into<String>) -> Self` { #mapoptions-region }

Region for this call. It is passed to workers as `BURST_REGION`, used for the
CloudWatch Logs configuration and written to the manifest. For ferro's own S3,
ECS and EC2 clients it is only the fallback: a region found by the AWS SDK's
default provider chain (environment or AWS profile) takes precedence.

### `pub fn image_uri(mut self, uri: impl Into<String>) -> Self` { #mapoptions-image_uri }

Full ECR image URI for the worker container, e.g.
`123456789012.dkr.ecr.us-west-2.amazonaws.com/my-image:latest`. Set it on every
call: ferro does not derive a URI from the config, and when it is unset the task
definition is registered with an empty image. See
[Architecture](architecture.md#worker-image).

### `pub fn arch(mut self, arch: impl Into<String>) -> Self` { #mapoptions-arch }

CPU architecture of the task. `"arm64"` selects ARM64 (Graviton); any other
value, and the default, selects X86_64. Must match the image.

### `pub fn tolerant(mut self, v: bool) -> Self` { #mapoptions-tolerant }

`true` stops failed items from producing `FerroError::Partial`. Use it through
[`map_tolerant`](#map_tolerant) or [`Pool::map_tolerant`](#pool-map_tolerant),
which set it for you. With plain `map`, a failed item under `tolerant(true)`
becomes `FerroError::Aws` ("result[i] is null but no partial error was
raised").

## `pub struct Pool` { #pool }

Holds a loaded config and one `MapOptions` for repeated calls. Implements
`Debug` and `Clone`.

### `pub async fn new(opts: MapOptions) -> Result<Self>` { #pool-new }

Loads the config file once. Returns `FerroError::Config` if it is missing or
invalid. Later edits to the file are not picked up by this pool.

### `pub async fn map<T, U>(&self, fn_name: &str, items: Vec<T>) -> Result<Vec<U>>` { #pool-map }

Same bounds, return value and errors as [`map`](#map), using the pool's config
and options. Per-call option overrides are not supported; create another `Pool`
for different options.

### `pub async fn map_tolerant<T, U>(&self, fn_name: &str, items: Vec<T>) -> Result<Vec<Option<U>>>` { #pool-map_tolerant }

Same as [`map_tolerant`](#map_tolerant), using the pool's config and options.

## `register!($name:expr, $f:expr)` { #register-macro }

Macro. Expands to `ferro::registry::register($name, $f)`.

```rust
ferro::register!("double", |x: i64| Ok::<i64, String>(x * 2));
```

## `pub fn register<F, T, U>(name: &str, f: F)` { #register }

```rust
where
    T: DeserializeOwned + 'static,
    U: Serialize + 'static,
    F: Fn(T) -> std::result::Result<U, String> + Send + Sync + 'static,
```

Adds `f` to a process-wide registry under `name`. Registering the same name
again replaces the earlier function. Call it before the
[`is_worker`](#is_worker) check, with the same names in the submitting process
and in the worker (they are the same binary).

The function is synchronous. In a worker, ferro converts each JSON item to `T`,
calls `f`, and converts `Ok(U)` back to JSON. These become per-item errors:

| Cause | Item error message |
|---|---|
| `f` returns `Err(msg)` | `msg` |
| Item does not deserialize as `T` | `deserialize input: ...` |
| Result does not serialize | `serialize output: ...` |
| `name` not registered in the worker | `function "name" not registered — call ferro::register() before map()` |

An empty error string counts as success, so return a non-empty message.

**Panics** if the registry mutex is poisoned (only after an earlier panic while
it was held).

## `pub fn is_worker() -> bool` { #is_worker }

Returns `true` when the environment variable `BURST_WORKER` is `1` or a
command-line argument equals `--ferro-worker`. ferro sets `BURST_WORKER=1` in
every task definition it registers.

## `pub async fn run_worker() -> i32` { #run_worker }

Processes one task and returns a process exit code. Pass it to
`std::process::exit`.

Reads these environment variables, all required and non-empty:

| Variable | Set by ferro in |
|---|---|
| `BURST_SESSION_ID` | Task definition |
| `BURST_S3_BUCKET` | Task definition |
| `BURST_REGION` | Task definition |
| `BURST_TASK_ID` | `RunTask` container override |
| `BURST_FUNCTION_NAME` | `RunTask` container override |

**Returns** `0` when the result and status were written, including when some
items failed (status `partial`). Returns `1` on a missing variable, an S3 error
or an unreadable task file, after logging the error and writing
`ferro worker error: ...` to stderr. See
[Architecture](architecture.md#worker-mode) for the steps.

## `pub fn load_config() -> Result<Config>` { #load_config }

Reads and parses the file named by `BURST_CONFIG_PATH`, or
`~/.burst/config.json` if that variable is unset.

**Errors** `FerroError::Config` if the home directory cannot be found, the file
cannot be read (the message says to run `burst-core setup`), or the JSON does
not parse into [`Config`](#config).

## `pub struct Config` { #config }

The shared burst config file. Implements `Debug`, `Clone` and `Deserialize`; all
fields are public. Keys ferro does not know (for example
`cost_alert_threshold`) are ignored.

| Field | Type | Default if absent | Meaning |
|---|---|---|---|
| `region` | `String` | required | AWS region. |
| `s3_bucket` | `String` | required | Bucket for session data. |
| `ecs_cluster` | `String` | required | ECS cluster that runs the tasks. |
| `ecr_base_uri` | `String` | required | ECR registry base URI. Parsed but not otherwise used by ferro. |
| `execution_role_arn` | `String` | required | ECS task execution role. |
| `task_role_arn` | `String` | required | ECS task role (S3 access for workers). |
| `default_workers` | `usize` | `10` | Workers when `MapOptions::workers` is unset. |
| `default_cpu` | `u32` | `2` | vCPUs when `MapOptions::cpu` is unset. |
| `default_memory_gb` | `u32` | `4` | Memory (GB) when `MapOptions::memory_gb` is unset. |
| `backend` | `String` | `"fargate"` | Recorded in the manifest; see [`backend`](#mapoptions-backend). |
| `spot` | `bool` | `false` | Use Fargate Spot. |
| `fargate_quota_vcpu` | `f64` | `0` | vCPU quota used to group task launches; see [Architecture](architecture.md#ecs-launch). |
| `max_cost_per_job` | `f64` | `0` | Cost ceiling when `MapOptions::max_cost` is unset, compared with the hourly estimate. `0` means no limit. |

A `null` value, such as `"max_cost_per_job": null`, fails to parse: the defaults
apply only to absent keys. Write `0` instead.

## `pub enum FerroError` { #ferroerror }

The error type of [`ferro::Result`](#result). It implements `std::error::Error`
and `Display` (messages start with `ferro`).

| Variant | Returned when |
|---|---|
| `Config(String)` | The config file is missing, unreadable or invalid; in a worker, a required environment variable is missing. |
| `Aws(String)` | An AWS call failed, ECS reported a launch failure, a result object was missing, or a result could not be assembled (see [`map_tolerant`](#map_tolerant) and [`tolerant`](#mapoptions-tolerant)). |
| `Partial { results: Vec<Option<serde_json::Value>>, errors: Vec<Option<String>>, failed: usize, succeeded: usize }` | `map` or `Pool::map` finished and at least one item failed. `results[i]` is `Some` for a success and `None` for a failure; `errors[i]` is `Some(message)` for a failure. Both are in input order. |
| `Quota { requested: usize, actual: usize }` | Defined but not returned by any ferro function. |
| `CostLimit { limit: f64, estimated: f64 }` | The hourly estimate exceeds the ceiling. Raised before any upload or launch. |
| `Timeout { session_id: String }` | The timeout passed before every task finished. |
| `Setup { step: String, cause: String, remediation: String }` | `map` could not find the default VPC, its subnets, or a security group named `default`. |
| `Serialize(serde_json::Error)` | An item failed to serialize, or a result failed to deserialize into `U` in `map` / `Pool::map`. |
| `Io(std::io::Error)` | A `From<std::io::Error>` conversion exists, but no ferro function returns it; config read errors come back as `Config`. |

### Mapping to burst-core error types

| burst-core | ferro | Notes |
|---|---|---|
| `BurstPartialError` | `FerroError::Partial` | Fields `results`, `errors`, `failed`, `succeeded`. |
| `BurstQuotaError` | `FerroError::Quota` | Never returned. ferro does not query quotas; it only groups launches by `fargate_quota_vcpu`. |
| `BurstCostLimitError` | `FerroError::CostLimit` | Checked before launch, so it carries no partial results. |
| `BurstTimeoutError` | `FerroError::Timeout` | Carries only `session_id`. |
| `BurstSetupError` | `FerroError::Setup` | Raised for network discovery during `map`. ferro does not provision resources; `burst-core setup` does. |

`Config`, `Aws`, `Serialize` and `Io` have no burst-core counterpart.

## `pub type Result<T> = std::result::Result<T, FerroError>;` { #result }

Returned by `map`, `map_tolerant`, `Pool`, `load_config` and the `serialize`
and `session` functions. `async fn main() -> ferro::Result<()>` works with `?`.

## Lower-level modules

`map`, `map_tolerant` and `Pool` are built from these public pieces. The
integration tests use them to exercise the S3 path without ECS. In the
signatures, `S3Client` is `aws_sdk_s3::Client` and `Instant` is
`std::time::Instant`.

### `ferro::registry`

```rust
pub type BoxedFn = Box<
    dyn Fn(serde_json::Value) -> std::result::Result<serde_json::Value, String>
        + Send
        + Sync
        + 'static,
>;

pub fn call_registered(
    name: &str,
    item: serde_json::Value,
) -> std::result::Result<serde_json::Value, String>
```

`call_registered` runs the function registered as `name` on one JSON item.
`register` is described [above](#register).

### `ferro::serialize`

```rust
pub struct TaskPayload {
    pub items: Vec<serde_json::Value>,
    pub function: String,
    pub chunk_index: usize,
}

pub struct ResultPayload {
    pub results: Vec<Option<serde_json::Value>>,
    pub errors: Vec<Option<String>>,
}

pub fn serialize_task(fn_name: &str, chunk_index: usize, items: Vec<serde_json::Value>) -> Result<Vec<u8>>
pub fn deserialize_task(data: &[u8]) -> Result<TaskPayload>
pub fn serialize_result(results: Vec<Option<serde_json::Value>>, errors: Vec<Option<String>>) -> Result<Vec<u8>>
pub fn deserialize_result(data: &[u8]) -> Result<ResultPayload>
```

JSON encoders and decoders for the `.task` and `.result` objects. The formats
are on the [Architecture](architecture.md#serialization) page. Errors are
`FerroError::Serialize`.

### `ferro::session`

```rust
pub const LIBRARY_VERSION: &str = "0.1.0";

pub fn generate_session_id() -> String
pub fn task_id(n: usize) -> String
pub fn chunk_items<T>(items: Vec<T>, n_chunks: usize) -> Vec<Vec<T>>

pub fn s3_task_key(session_id: &str, tid: &str) -> String
pub fn s3_result_key(session_id: &str, tid: &str) -> String
pub fn s3_status_key(session_id: &str, tid: &str) -> String
pub fn s3_manifest_key(session_id: &str) -> String

pub struct Manifest { /* public fields, see Architecture */ }
pub struct RunOptions { /* public fields: the resolved MapOptions */ }
impl RunOptions {
    pub fn from_map_options(opts: &crate::MapOptions, cfg: &Config) -> Self
}

pub async fn run_session(
    cfg: &Config,
    items_json: Vec<serde_json::Value>,
    fn_name: &str,
    opts: &RunOptions,
) -> Result<Vec<Option<serde_json::Value>>>
pub async fn build_aws_config(region: &str) -> aws_config::SdkConfig
pub async fn upload_tasks(
    s3: &S3Client,
    bucket: &str,
    session_id: &str,
    fn_name: &str,
    chunks: Vec<Vec<serde_json::Value>>,
) -> Result<()>
pub async fn write_manifest(s3: &S3Client, bucket: &str, manifest: &Manifest) -> Result<()>
pub async fn poll_results(
    s3: &S3Client,
    bucket: &str,
    session_id: &str,
    task_count: usize,
    deadline: Option<Instant>,
) -> Result<()>
pub async fn download_results(
    s3: &S3Client,
    bucket: &str,
    session_id: &str,
    task_count: usize,
) -> Result<Vec<crate::serialize::ResultPayload>>
```

| Item | Purpose |
|---|---|
| `LIBRARY_VERSION` | Written to the manifest's `library_version`. |
| `generate_session_id` | `rs-{yyyymmdd}-{8 hex}`. |
| `task_id` | `task-0000`, `task-0001`, ... |
| `chunk_items` | Splits into at most `n_chunks` chunks of `len / n` items; the last chunk takes the remainder. Returns no chunks for empty input or `n_chunks == 0`. |
| `s3_*_key` | Object keys under `sessions/{session_id}/`. |
| `RunOptions::from_map_options` | Fills unset `MapOptions` values from `Config` (the table under [`MapOptions`](#mapoptions)). |
| `run_session` | The whole session: cost check, upload, manifest, launch, poll, download, cleanup. Returns `None` for failed items, or `FerroError::Partial` unless `opts.tolerant`. |
| `build_aws_config` | AWS SDK config with `region` as the fallback region. |
| `upload_tasks` | Writes one `.task` object per chunk, up to 20 at a time. |
| `write_manifest` | Writes `manifest.json`. |
| `poll_results` | Reads every `.status` object every 2 seconds until all are terminal or `deadline` passes. |
| `download_results` | Reads every `.result` object, up to 20 at a time, in task order. |
