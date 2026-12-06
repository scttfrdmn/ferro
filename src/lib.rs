//! # ferro
//!
//! Cloud bursting for Rust — distributed parallel map via AWS ECS/Fargate.
//!
//! The same binary you build IS the worker: register functions with
//! [`register`], add the worker check at the top of `main`, push the binary's
//! worker image with [`setup`], then call [`map`] to distribute work across
//! AWS Fargate.
//!
//! ## Quick start
//!
//! ```rust,no_run
//! use ferro::{MapOptions, SetupOptions, register, is_worker, run_worker, map};
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Debug, Serialize, Deserialize)]
//! struct Item { value: f64 }
//!
//! #[derive(Debug, Serialize, Deserialize)]
//! struct Output { result: f64 }
//!
//! fn process(item: Item) -> Result<Output, String> {
//!     Ok(Output { result: item.value * 2.0 })
//! }
//!
//! #[tokio::main]
//! async fn main() {
//!     // Register before the worker check
//!     register!("process", process);
//!
//!     if is_worker() {
//!         std::process::exit(run_worker().await);
//!     }
//!
//!     // Build and push this binary's worker image (a no-op once it is in ECR)
//!     ferro::setup(SetupOptions::new()).await.unwrap();
//!
//!     let items: Vec<Item> = (0..100).map(|i| Item { value: i as f64 }).collect();
//!     let results: Vec<Output> = map(
//!         "process",
//!         items,
//!         MapOptions::new().workers(10),
//!     )
//!     .await
//!     .unwrap();
//!
//!     println!("got {} results", results.len());
//! }
//! ```

pub mod config;
pub mod cost;
mod ecs;
pub mod errors;
pub mod image;
mod quota;
pub mod registry;
pub mod serialize;
pub mod session;
mod store;
mod watch;
pub mod worker;

pub use config::{load_config, Config};
pub use errors::{FerroError, Result, SessionStatus};
pub use image::{setup, SetupOptions};
pub use registry::register;
pub use worker::{is_worker, run_worker};

use serde::de::DeserializeOwned;
use serde::Serialize;

// ---------- MapOptions ----------

/// Builder for configuring a burst map operation.
///
/// All fields are optional — unset fields fall back to `~/.burst/config.json`
/// defaults.
#[derive(Debug, Clone)]
pub struct MapOptions {
    /// Number of ECS workers to launch.
    pub(crate) workers: usize,
    /// vCPUs per worker (valid Fargate values: 1, 2, 4, 8, 16).
    pub(crate) cpu: u32,
    /// Memory in GB per worker.
    pub(crate) memory_gb: u32,
    /// Compute backend: `"fargate"` (default) or `"ec2"`.
    pub(crate) backend: String,
    /// Use Fargate Spot for lower cost (with possible interruption). `None`
    /// uses the config file's `spot`.
    pub(crate) spot: Option<bool>,
    /// Maximum cost ceiling in USD/hr. Returns [`FerroError::CostLimit`] if exceeded.
    pub(crate) max_cost: f64,
    /// Cost alert threshold in USD/hr: above it, a warning line is printed.
    pub(crate) cost_alert: f64,
    /// Timeout in seconds. Returns [`FerroError::Timeout`] if exceeded.
    pub(crate) timeout_secs: u64,
    /// Override AWS region from config.
    pub(crate) region: String,
    /// Full ECR image URI for the worker container. If empty, the image
    /// [`setup`] pushed for the running binary:
    /// `{ecr_base_uri}/burst-workers-rust:{env_hash}-{arch}`.
    pub(crate) image_uri: String,
    /// CPU architecture of the workers: `"x86_64"` (default, also `"amd64"`)
    /// or `"arm64"` (Graviton, also `"aarch64"`).
    pub(crate) arch: String,
    /// If true, use tolerant-map behavior: return `None` for failed items instead of
    /// returning `Err(FerroError::Partial)`.
    pub(crate) tolerant: bool,
}

impl Default for MapOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl MapOptions {
    /// Creates a new `MapOptions` with all defaults (values filled from config at runtime).
    pub fn new() -> Self {
        MapOptions {
            workers: 0,
            cpu: 0,
            memory_gb: 0,
            backend: String::new(),
            spot: None,
            max_cost: 0.0,
            cost_alert: 0.0,
            timeout_secs: 0,
            region: String::new(),
            image_uri: String::new(),
            arch: String::new(),
            tolerant: false,
        }
    }

    /// Sets the number of ECS workers to launch.
    #[must_use]
    pub fn workers(mut self, n: usize) -> Self {
        self.workers = n;
        self
    }

    /// Sets the number of vCPUs per worker: 1, 2, 4, 8 or 16 (Fargate's
    /// whole-vCPU sizes).
    #[must_use]
    pub fn cpu(mut self, cpu: u32) -> Self {
        self.cpu = cpu;
        self
    }

    /// Sets the memory in GB per worker.
    #[must_use]
    pub fn memory_gb(mut self, gb: u32) -> Self {
        self.memory_gb = gb;
        self
    }

    /// Sets the compute backend (`"fargate"` or `"ec2"`).
    #[must_use]
    pub fn backend(mut self, b: impl Into<String>) -> Self {
        self.backend = b.into();
        self
    }

    /// Enables or disables Fargate Spot, overriding the config file's `spot`.
    #[must_use]
    pub fn spot(mut self, spot: bool) -> Self {
        self.spot = Some(spot);
        self
    }

    /// Sets a maximum cost ceiling in USD per hour: if the estimated hourly
    /// cost of the requested workers exceeds it, `map` returns
    /// [`FerroError::CostLimit`] before launching anything. Overrides the
    /// config file's `max_cost_per_job`, which is compared the same way.
    #[must_use]
    pub fn max_cost(mut self, usd: f64) -> Self {
        self.max_cost = usd;
        self
    }

    /// Prints `⚠ Estimated cost exceeds alert threshold of $X` when the
    /// estimated hourly cost exceeds `usd`. Overrides the config file's
    /// `cost_alert_threshold`.
    #[must_use]
    pub fn cost_alert(mut self, usd: f64) -> Self {
        self.cost_alert = usd;
        self
    }

    /// Sets a timeout in seconds for waiting on results. There is no default
    /// timeout. When it passes, `map` stops the session's workers, cleans up
    /// and returns [`FerroError::Timeout`].
    #[must_use]
    pub fn timeout(mut self, secs: u64) -> Self {
        self.timeout_secs = secs;
        self
    }

    /// Overrides the AWS region from config.
    #[must_use]
    pub fn region(mut self, r: impl Into<String>) -> Self {
        self.region = r.into();
        self
    }

    /// Sets the full ECR image URI for the worker container.
    ///
    /// Use this when you manage your own image build pipeline; the image must
    /// run your binary with `--ferro-worker` (or rely on `BURST_WORKER=1`,
    /// which the task definition sets). If not set, `map` uses the image
    /// [`setup`] pushed for the running binary,
    /// `{ecr_base_uri}/burst-workers-rust:{env_hash}-{arch}`, and returns
    /// [`FerroError::Setup`] if ECR does not have it.
    #[must_use]
    pub fn image_uri(mut self, uri: impl Into<String>) -> Self {
        self.image_uri = uri.into();
        self
    }

    /// Sets the CPU architecture for the worker container.
    ///
    /// Use `"arm64"` (or `"aarch64"`) for Graviton (cheaper, more efficient)
    /// or `"x86_64"` (default, or `"amd64"`) for Intel/AMD. Must match the
    /// architecture of the container image: pass the same value to
    /// [`SetupOptions::arch`].
    #[must_use]
    pub fn arch(mut self, arch: impl Into<String>) -> Self {
        self.arch = arch.into();
        self
    }

    /// If `true`, a run returns `None` for failed items instead of
    /// [`FerroError::Partial`]. This is what [`map_tolerant`] and
    /// [`Pool::map_tolerant`] do whatever this is set to; [`map`] and
    /// [`Pool::map`] ignore it, because their `Vec<U>` cannot hold a failed
    /// item, and always return [`FerroError::Partial`] when an item fails.
    #[must_use]
    pub fn tolerant(mut self, v: bool) -> Self {
        self.tolerant = v;
        self
    }
}

// ---------- map ----------

/// Distributes `items` across AWS Fargate workers, calling the function
/// registered under `fn_name` on each item. Returns results in the same order
/// as the input. Empty `items` return an empty `Vec` without reading the
/// config or calling AWS.
///
/// All items are serialized as JSON, split into chunks, uploaded to S3, and
/// each chunk is processed by a separate ECS task running this same binary.
///
/// # Errors
/// - [`FerroError::Config`] — config file missing or invalid
/// - [`FerroError::CostLimit`] — estimated cost exceeds `opts.max_cost`
/// - [`FerroError::Partial`] — some items failed, including when all did
///   (contains the other results). A chunk whose worker failed as a whole
///   contributes one error per item. [`MapOptions::tolerant`] does not change
///   this.
/// - [`FerroError::Timeout`] — polling timed out
/// - [`FerroError::Serialize`] — an item or a result does not (de)serialize
/// - [`FerroError::Aws`] — AWS API error
pub async fn map<T, U>(fn_name: &str, items: Vec<T>, opts: MapOptions) -> Result<Vec<U>>
where
    T: Serialize + Send + 'static,
    U: DeserializeOwned + Send + 'static,
{
    if items.is_empty() {
        return Ok(Vec::new());
    }
    let cfg = load_config()?;
    let run_opts = strict_run_options(&opts, &cfg);
    let raw = session::run_session(&cfg, to_json_items(items)?, fn_name, &run_opts).await?;
    assemble(raw)
}

// ---------- map_tolerant ----------

/// Like [`map`] but never returns [`FerroError::Partial`].
///
/// Returns `Vec<Option<U>>` — `None` where an individual item's function
/// invocation failed (or its chunk's worker failed as a whole), `Some(U)`
/// where it succeeded. Only returns `Err` for infrastructure failures (S3
/// upload/download, ECS launch, etc.). Empty `items` return an empty `Vec`
/// without reading the config or calling AWS.
///
/// # Errors
/// - [`FerroError::Config`] — config file missing or invalid
/// - [`FerroError::CostLimit`] — estimated cost exceeds `opts.max_cost`
/// - [`FerroError::Timeout`] — polling timed out
/// - [`FerroError::Serialize`] — an item or a result does not (de)serialize
/// - [`FerroError::Aws`] — AWS API error
pub async fn map_tolerant<T, U>(
    fn_name: &str,
    items: Vec<T>,
    opts: MapOptions,
) -> Result<Vec<Option<U>>>
where
    T: Serialize + Send + 'static,
    U: DeserializeOwned + Send + 'static,
{
    if items.is_empty() {
        return Ok(Vec::new());
    }
    let cfg = load_config()?;
    let run_opts = tolerant_run_options(&opts, &cfg);
    let raw = session::run_session(&cfg, to_json_items(items)?, fn_name, &run_opts).await?;
    assemble_tolerant(raw)
}

// ---------- shared by map, map_tolerant and Pool ----------

/// Run options for [`map`] and [`Pool::map`]: never tolerant.
fn strict_run_options(opts: &MapOptions, cfg: &Config) -> session::RunOptions {
    let mut run_opts = session::RunOptions::from_map_options(opts, cfg);
    run_opts.tolerant = false;
    run_opts
}

/// Run options for [`map_tolerant`] and [`Pool::map_tolerant`]: always tolerant.
fn tolerant_run_options(opts: &MapOptions, cfg: &Config) -> session::RunOptions {
    let mut run_opts = session::RunOptions::from_map_options(opts, cfg);
    run_opts.tolerant = true;
    run_opts
}

fn to_json_items<T: Serialize>(items: Vec<T>) -> Result<Vec<serde_json::Value>> {
    items
        .into_iter()
        .map(|item| serde_json::to_value(item).map_err(FerroError::from))
        .collect()
}

/// Deserializes a strict run's results. Every entry is `Some`: a failed item
/// made the run return [`FerroError::Partial`]. A `null` value is a
/// successful `null` (e.g. `()` or `None`).
fn assemble<U: DeserializeOwned>(raw: Vec<Option<serde_json::Value>>) -> Result<Vec<U>> {
    raw.into_iter()
        .enumerate()
        .map(|(i, v)| {
            let val = v.ok_or_else(|| {
                FerroError::Aws(format!(
                    "result[{i}] is missing but no partial error was raised"
                ))
            })?;
            serde_json::from_value::<U>(val).map_err(FerroError::from)
        })
        .collect()
}

/// Deserializes a tolerant run's results: `None` stays `None` (a failed item).
fn assemble_tolerant<U: DeserializeOwned>(
    raw: Vec<Option<serde_json::Value>>,
) -> Result<Vec<Option<U>>> {
    raw.into_iter()
        .map(|v| {
            v.map(|val| serde_json::from_value::<U>(val).map_err(FerroError::from))
                .transpose()
        })
        .collect()
}

// ---------- Pool ----------

/// A reusable handle that amortizes config loading across multiple `map` calls.
///
/// Preferred over bare [`map`] when running many jobs in a loop.
#[derive(Debug, Clone)]
pub struct Pool {
    cfg: Config,
    opts: MapOptions,
}

impl Pool {
    /// Creates a new pool, loading and validating the burst config immediately.
    ///
    /// # Errors
    /// Returns [`FerroError::Config`] if the config file is missing or invalid.
    pub async fn new(opts: MapOptions) -> Result<Self> {
        let cfg = load_config()?;
        Ok(Pool { cfg, opts })
    }

    /// Runs a burst map using this pool's pre-loaded config and options.
    ///
    /// The pool's `MapOptions` are used as defaults; per-call overrides are
    /// not currently supported (create a new pool if you need different options).
    /// Errors are as for [`map`]; in particular a failed item is always
    /// [`FerroError::Partial`], even for a pool built with
    /// [`MapOptions::tolerant`].
    pub async fn map<T, U>(&self, fn_name: &str, items: Vec<T>) -> Result<Vec<U>>
    where
        T: Serialize + Send + 'static,
        U: DeserializeOwned + Send + 'static,
    {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let run_opts = strict_run_options(&self.opts, &self.cfg);
        let raw =
            session::run_session(&self.cfg, to_json_items(items)?, fn_name, &run_opts).await?;
        assemble(raw)
    }

    /// Like [`Pool::map`] but never returns [`FerroError::Partial`].
    ///
    /// Returns `Vec<Option<U>>` — `None` where an individual item failed,
    /// `Some(U)` where it succeeded.
    pub async fn map_tolerant<T, U>(&self, fn_name: &str, items: Vec<T>) -> Result<Vec<Option<U>>>
    where
        T: Serialize + Send + 'static,
        U: DeserializeOwned + Send + 'static,
    {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let run_opts = tolerant_run_options(&self.opts, &self.cfg);
        let raw =
            session::run_session(&self.cfg, to_json_items(items)?, fn_name, &run_opts).await?;
        assemble_tolerant(raw)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn cfg() -> Config {
        serde_json::from_value(json!({
            "region": "us-east-1",
            "s3_bucket": "b",
            "ecs_cluster": "burst-cluster",
            "ecr_base_uri": "123456789012.dkr.ecr.us-east-1.amazonaws.com",
            "execution_role_arn": "arn:aws:iam::123456789012:role/burst-execution-role",
            "task_role_arn": "arn:aws:iam::123456789012:role/burst-task-role"
        }))
        .unwrap()
    }

    #[test]
    fn map_is_never_tolerant_and_map_tolerant_always_is() {
        let tolerant = MapOptions::new().tolerant(true);
        assert!(!strict_run_options(&tolerant, &cfg()).tolerant);
        assert!(tolerant_run_options(&MapOptions::new(), &cfg()).tolerant);
    }

    #[test]
    fn strict_assembly_of_null_outputs() {
        // () and None outputs are JSON null; they used to be FerroError::Aws.
        let units: Vec<()> = assemble(vec![Some(json!(null)), Some(json!(null))]).unwrap();
        assert_eq!(units.len(), 2);
        let opts: Vec<Option<i64>> = assemble(vec![Some(json!(null)), Some(json!(3))]).unwrap();
        assert_eq!(opts, vec![None, Some(3)]);
    }

    #[test]
    fn tolerant_assembly_keeps_failed_items_as_none() {
        let out: Vec<Option<i64>> =
            assemble_tolerant(vec![Some(json!(1)), None, Some(json!(3))]).unwrap();
        assert_eq!(out, vec![Some(1), None, Some(3)]);
        let units: Vec<Option<()>> = assemble_tolerant(vec![Some(json!(null)), None]).unwrap();
        assert_eq!(units, vec![Some(()), None]);
    }

    #[test]
    fn undeserializable_result_is_serialize_in_both_paths() {
        let raw = vec![Some(json!("not a number"))];
        let strict = assemble::<i64>(raw.clone()).unwrap_err();
        assert!(matches!(strict, FerroError::Serialize(_)), "{strict:?}");
        let tolerant = assemble_tolerant::<i64>(raw).unwrap_err();
        assert!(matches!(tolerant, FerroError::Serialize(_)), "{tolerant:?}");
    }

    #[tokio::test]
    async fn empty_input_needs_no_config_or_aws() {
        // Point the config at a file that does not exist: map must not read it.
        std::env::set_var("BURST_CONFIG_PATH", "/nonexistent/ferro-test/config.json");
        let out: Vec<i64> = map("anything", Vec::<i64>::new(), MapOptions::new())
            .await
            .unwrap();
        assert!(out.is_empty());
        let out: Vec<Option<i64>> = map_tolerant("anything", Vec::<i64>::new(), MapOptions::new())
            .await
            .unwrap();
        assert!(out.is_empty());
        std::env::remove_var("BURST_CONFIG_PATH");
    }
}
