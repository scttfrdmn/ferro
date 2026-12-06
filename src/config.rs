use serde::Deserialize;
use std::path::PathBuf;

use crate::errors::{FerroError, Result};

/// Configuration loaded from `~/.burst/config.json` (or `BURST_CONFIG_PATH`).
///
/// All fields match the shared burst family config schema.
#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    /// AWS region, e.g. `"us-west-2"`.
    pub region: String,

    /// S3 bucket name for session data.
    pub s3_bucket: String,

    /// ECS cluster name.
    pub ecs_cluster: String,

    /// ECR base URI, e.g. `"123456789012.dkr.ecr.us-west-2.amazonaws.com"`.
    pub ecr_base_uri: String,

    /// IAM execution role ARN for ECS tasks.
    pub execution_role_arn: String,

    /// IAM task role ARN for ECS tasks.
    pub task_role_arn: String,

    /// Default number of workers to launch.
    #[serde(default = "default_workers")]
    pub default_workers: usize,

    /// Default vCPUs per worker.
    #[serde(default = "default_cpu")]
    pub default_cpu: u32,

    /// Default memory in GB per worker.
    #[serde(default = "default_memory_gb")]
    pub default_memory_gb: u32,

    /// Compute backend: `"fargate"` or `"ec2"`.
    #[serde(default = "default_backend")]
    pub backend: String,

    /// Whether to use Fargate Spot.
    #[serde(default)]
    pub spot: bool,

    /// Fargate vCPU quota, used when the Service Quotas API cannot be read
    /// (0 = unknown).
    #[serde(default, deserialize_with = "null_as_zero")]
    pub fargate_quota_vcpu: f64,

    /// Maximum estimated cost in USD per hour of the job's workers (`null`
    /// or 0 = unlimited). See [`MapOptions::max_cost`](crate::MapOptions::max_cost).
    #[serde(default, deserialize_with = "null_as_zero")]
    pub max_cost_per_job: f64,

    /// Print a warning when the estimated hourly cost exceeds this many USD
    /// (`null` or 0 = no alert).
    #[serde(default, deserialize_with = "null_as_zero")]
    pub cost_alert_threshold: f64,
}

/// Reads a number that may be `null`, as in the contract's example config.
fn null_as_zero<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<f64, D::Error> {
    Ok(Option::<f64>::deserialize(d)?.unwrap_or(0.0))
}

fn default_workers() -> usize {
    10
}
fn default_cpu() -> u32 {
    2
}
fn default_memory_gb() -> u32 {
    4
}
fn default_backend() -> String {
    "fargate".to_string()
}

/// Loads the burst config from `BURST_CONFIG_PATH` or `~/.burst/config.json`.
///
/// # Errors
/// Returns `FerroError::Config` if the file is missing or cannot be parsed.
pub fn load_config() -> Result<Config> {
    let path = config_path()?;
    tracing::debug!("loading burst config from {}", path.display());
    let data = std::fs::read_to_string(&path).map_err(|e| {
        FerroError::Config(format!(
            "cannot read config file {}: {} — run `burst-core setup` to create it",
            path.display(),
            e
        ))
    })?;
    let cfg: Config = serde_json::from_str(&data).map_err(|e| {
        FerroError::Config(format!("invalid config JSON in {}: {}", path.display(), e))
    })?;
    Ok(cfg)
}

/// Returns the path to the burst config file.
fn config_path() -> Result<PathBuf> {
    if let Ok(p) = std::env::var("BURST_CONFIG_PATH") {
        return Ok(PathBuf::from(p));
    }
    let home = dirs::home_dir()
        .ok_or_else(|| FerroError::Config("cannot determine home directory".to_string()))?;
    Ok(home.join(".burst").join("config.json"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_contract_example_config() {
        // ARCHITECTURE.md, "Configuration".
        let cfg: Config = serde_json::from_str(
            r#"{
              "region": "us-east-1",
              "s3_bucket": "burst-123456789012-us-east-1",
              "ecs_cluster": "burst-cluster",
              "ecr_base_uri": "123456789012.dkr.ecr.us-east-1.amazonaws.com",
              "execution_role_arn": "arn:aws:iam::123456789012:role/burst-execution-role",
              "task_role_arn": "arn:aws:iam::123456789012:role/burst-task-role",
              "default_cpu": 2,
              "default_memory_gb": 4,
              "default_workers": 10,
              "max_cost_per_job": null,
              "cost_alert_threshold": null,
              "backend": "fargate",
              "spot": false
            }"#,
        )
        .unwrap();
        assert_eq!(cfg.max_cost_per_job, 0.0);
        assert_eq!(cfg.cost_alert_threshold, 0.0);
        assert_eq!(cfg.fargate_quota_vcpu, 0.0);
    }

    #[test]
    fn parses_numbers_written_by_burst_core_setup() {
        let cfg: Config = serde_json::from_str(
            r#"{
              "region": "us-east-1", "s3_bucket": "b", "ecs_cluster": "c",
              "ecr_base_uri": "e", "execution_role_arn": "x", "task_role_arn": "t",
              "max_cost_per_job": 5, "cost_alert_threshold": 2.5, "fargate_quota_vcpu": 0
            }"#,
        )
        .unwrap();
        assert_eq!(cfg.max_cost_per_job, 5.0);
        assert_eq!(cfg.cost_alert_threshold, 2.5);
    }
}
