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
mod ecs;
pub mod errors;
pub mod image;
pub mod registry;
pub mod serialize;
pub mod session;
mod store;
mod watch;
pub mod worker;

pub use config::{load_config, Config};
pub use errors::{FerroError, Result};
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
    /// vCPUs per worker (valid Fargate values: 0.25, 0.5, 1, 2, 4, 8, 16).
    pub(crate) cpu: u32,
    /// Memory in GB per worker.
    pub(crate) memory_gb: u32,
    /// Compute backend: `"fargate"` (default) or `"ec2"`.
    pub(crate) backend: String,
    /// Use Fargate Spot for lower cost (with possible interruption).
    pub(crate) spot: bool,
    /// Maximum cost ceiling in USD/hr. Returns [`FerroError::CostLimit`] if exceeded.
    pub(crate) max_cost: f64,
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
            spot: false,
            max_cost: 0.0,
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

    /// Sets the number of vCPUs per worker.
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

    /// Enables or disables Fargate Spot.
    #[must_use]
    pub fn spot(mut self, spot: bool) -> Self {
        self.spot = spot;
        self
    }

    /// Sets a maximum cost ceiling in USD/hr.
    #[must_use]
    pub fn max_cost(mut self, usd: f64) -> Self {
        self.max_cost = usd;
        self
    }

    /// Sets a timeout in seconds for waiting on results.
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

    /// If `true`, use tolerant-map behavior: return `None` for failed items instead of
    /// returning `Err(FerroError::Partial)`. Infrastructure errors (S3, ECS, etc.) still
    /// propagate as `Err`.
    #[must_use]
    pub fn tolerant(mut self, v: bool) -> Self {
        self.tolerant = v;
        self
    }
}

// ---------- map ----------

/// Distributes `items` across AWS Fargate workers, calling the function
/// registered under `fn_name` on each item. Returns results in the same order
/// as the input.
///
/// All items are serialized as JSON, split into chunks, uploaded to S3, and
/// each chunk is processed by a separate ECS task running this same binary.
///
/// # Errors
/// - [`FerroError::Config`] — config file missing or invalid
/// - [`FerroError::CostLimit`] — estimated cost exceeds `opts.max_cost`
/// - [`FerroError::Partial`] — some tasks failed (contains partial results)
/// - [`FerroError::Timeout`] — polling timed out
/// - [`FerroError::Aws`] — AWS API error
pub async fn map<T, U>(fn_name: &str, items: Vec<T>, opts: MapOptions) -> Result<Vec<U>>
where
    T: Serialize + Send + 'static,
    U: DeserializeOwned + Send + 'static,
{
    let cfg = load_config()?;
    let run_opts = session::RunOptions::from_map_options(&opts, &cfg);

    // Serialize all items to JSON values
    let items_json: Vec<serde_json::Value> = items
        .into_iter()
        .map(|item| serde_json::to_value(item).map_err(FerroError::from))
        .collect::<Result<Vec<_>>>()?;

    let raw_results = session::run_session(&cfg, items_json, fn_name, &run_opts).await?;

    // Deserialize results into U
    raw_results
        .into_iter()
        .enumerate()
        .map(|(i, v)| {
            let val = v.ok_or_else(|| {
                FerroError::Aws(format!(
                    "result[{i}] is null but no partial error was raised"
                ))
            })?;
            serde_json::from_value::<U>(val).map_err(FerroError::from)
        })
        .collect()
}

// ---------- map_tolerant ----------

/// Like [`map`] but never returns [`FerroError::Partial`].
///
/// Returns `Vec<Option<U>>` — `None` where an individual item's function
/// invocation failed, `Some(U)` where it succeeded. Only returns `Err` for
/// infrastructure failures (S3 upload/download, ECS launch, etc.).
///
/// # Errors
/// - [`FerroError::Config`] — config file missing or invalid
/// - [`FerroError::CostLimit`] — estimated cost exceeds `opts.max_cost`
/// - [`FerroError::Timeout`] — polling timed out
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
    let opts = opts.tolerant(true);
    let cfg = load_config()?;
    let run_opts = session::RunOptions::from_map_options(&opts, &cfg);

    let items_json: Vec<serde_json::Value> = items
        .into_iter()
        .map(|item| serde_json::to_value(item).map_err(FerroError::from))
        .collect::<Result<Vec<_>>>()?;

    let raw_results = session::run_session(&cfg, items_json, fn_name, &run_opts).await?;

    // Deserialize each Option<Value> → Option<U>
    raw_results
        .into_iter()
        .enumerate()
        .map(|(i, v)| match v {
            None => Ok(None),
            Some(val) => serde_json::from_value::<U>(val)
                .map(Some)
                .map_err(|e| FerroError::Aws(format!("deserializing result[{i}]: {e}"))),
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
    pub async fn map<T, U>(&self, fn_name: &str, items: Vec<T>) -> Result<Vec<U>>
    where
        T: Serialize + Send + 'static,
        U: DeserializeOwned + Send + 'static,
    {
        let run_opts = session::RunOptions::from_map_options(&self.opts, &self.cfg);

        let items_json: Vec<serde_json::Value> = items
            .into_iter()
            .map(|item| serde_json::to_value(item).map_err(FerroError::from))
            .collect::<Result<Vec<_>>>()?;

        let raw_results = session::run_session(&self.cfg, items_json, fn_name, &run_opts).await?;

        raw_results
            .into_iter()
            .enumerate()
            .map(|(i, v)| {
                let val = v.ok_or_else(|| {
                    FerroError::Aws(format!(
                        "result[{i}] is null but no partial error was raised"
                    ))
                })?;
                serde_json::from_value::<U>(val).map_err(FerroError::from)
            })
            .collect()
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
        let tolerant_opts = self.opts.clone().tolerant(true);
        let run_opts = session::RunOptions::from_map_options(&tolerant_opts, &self.cfg);

        let items_json: Vec<serde_json::Value> = items
            .into_iter()
            .map(|item| serde_json::to_value(item).map_err(FerroError::from))
            .collect::<Result<Vec<_>>>()?;

        let raw_results = session::run_session(&self.cfg, items_json, fn_name, &run_opts).await?;

        raw_results
            .into_iter()
            .enumerate()
            .map(|(i, v)| match v {
                None => Ok(None),
                Some(val) => serde_json::from_value::<U>(val)
                    .map(Some)
                    .map_err(|e| FerroError::Aws(format!("deserializing result[{i}]: {e}"))),
            })
            .collect()
    }
}
