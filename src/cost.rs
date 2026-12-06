//! Cost estimates and the console lines every burst library prints.
//!
//! The rates and line formats are burst-core's (`internal/cost/cost.go`), so
//! ferro's output is identical to aji's (ARCHITECTURE.md, "Cost Reporting
//! Format").

use std::time::Duration;

/// Fargate on-demand price per vCPU-hour (us-east-1), burst-core's estimate.
pub const FARGATE_VCPU_PER_HOUR: f64 = 0.04048;
/// Fargate on-demand price per GB-hour (us-east-1), burst-core's estimate.
pub const FARGATE_GB_PER_HOUR: f64 = 0.004445;

/// Returns the estimated USD cost of `workers` workers of `cpu` vCPUs and
/// `memory_gb` GB running for `hours`.
pub fn estimate_cost(cpu: u32, memory_gb: u32, workers: usize, hours: f64) -> f64 {
    let workers = workers as f64;
    f64::from(cpu) * workers * hours * FARGATE_VCPU_PER_HOUR
        + f64::from(memory_gb) * workers * hours * FARGATE_GB_PER_HOUR
}

/// Returns the estimated USD cost per hour of `workers` workers.
pub fn estimate_cost_per_hour(cpu: u32, memory_gb: u32, workers: usize) -> f64 {
    estimate_cost(cpu, memory_gb, workers, 1.0)
}

/// `🚀 Starting burst cluster with 50 workers`
pub fn start_line(workers: usize) -> String {
    format!("🚀 Starting burst cluster with {workers} workers")
}

/// `💰 Estimated cost: ~$2.80/hour`
pub fn cost_estimate_line(per_hour: f64) -> String {
    format!("💰 Estimated cost: ~${per_hour:.2}/hour")
}

/// `📊 Processing 1000 items with 50 workers`
pub fn processing_line(total: usize, workers: usize) -> String {
    format!("📊 Processing {total} items with {workers} workers")
}

/// `📦 Created 50 chunks (avg 20 items per chunk)`
pub fn chunks_line(chunks: usize, avg_items: usize) -> String {
    format!("📦 Created {chunks} chunks (avg {avg_items} items per chunk)")
}

/// Printed just before tasks are submitted.
pub const SUBMITTING_LINE: &str = "🚀 Submitting tasks...";

/// `✓ Submitted 50 tasks`
pub fn submitted_line(n: usize) -> String {
    format!("✓ Submitted {n} tasks")
}

/// `⏳ Progress: 42/100 tasks (15.3s elapsed)`
pub fn progress_line(done: usize, total: usize, elapsed: Duration) -> String {
    format!(
        "⏳ Progress: {done}/{total} tasks ({} elapsed)",
        format_duration(elapsed)
    )
}

/// `✓ Completed in 45.2s`
pub fn completed_line(elapsed: Duration) -> String {
    format!("✓ Completed in {}", format_duration(elapsed))
}

/// `💰 Actual cost: $1.23`
pub fn actual_cost_line(actual: f64) -> String {
    format!("💰 Actual cost: ${actual:.2}")
}

/// The two-line quota warning:
///
/// ```text
/// ⚠ Requested 100 workers (200 vCPUs) but quota allows 16 workers (32 vCPUs)
/// ⚠ Using 16 workers instead. Request quota increase: https://console.aws.amazon.com/servicequotas/
/// ```
pub fn quota_warning_lines(
    requested: usize,
    actual: usize,
    requested_vcpu: f64,
    actual_vcpu: f64,
) -> [String; 2] {
    [
        format!(
            "⚠ Requested {requested} workers ({requested_vcpu:.0} vCPUs) but quota allows \
             {actual} workers ({actual_vcpu:.0} vCPUs)"
        ),
        format!(
            "⚠ Using {actual} workers instead. Request quota increase: \
             https://console.aws.amazon.com/servicequotas/"
        ),
    ]
}

/// `⚠ Estimated cost exceeds alert threshold of $5.00`
pub fn cost_alert_line(threshold: f64) -> String {
    format!("⚠ Estimated cost exceeds alert threshold of ${threshold:.2}")
}

/// Formats a duration like burst-core: `15.3s`, or `2m 4.5s` from a minute on.
pub fn format_duration(d: Duration) -> String {
    let secs = d.as_secs_f64();
    if secs < 60.0 {
        return format!("{secs:.1}s");
    }
    let mins = (secs / 60.0).floor();
    format!("{}m {:.1}s", mins as u64, secs - mins * 60.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Expected strings are the examples in burst-core's internal/cost/cost.go
    // and ARCHITECTURE.md.

    #[test]
    fn lines_match_burst_core() {
        assert_eq!(start_line(50), "🚀 Starting burst cluster with 50 workers");
        assert_eq!(cost_estimate_line(2.8), "💰 Estimated cost: ~$2.80/hour");
        assert_eq!(
            processing_line(1000, 50),
            "📊 Processing 1000 items with 50 workers"
        );
        assert_eq!(
            chunks_line(50, 20),
            "📦 Created 50 chunks (avg 20 items per chunk)"
        );
        assert_eq!(SUBMITTING_LINE, "🚀 Submitting tasks...");
        assert_eq!(submitted_line(50), "✓ Submitted 50 tasks");
        assert_eq!(
            progress_line(42, 100, Duration::from_millis(15_300)),
            "⏳ Progress: 42/100 tasks (15.3s elapsed)"
        );
        assert_eq!(
            completed_line(Duration::from_millis(45_200)),
            "✓ Completed in 45.2s"
        );
        assert_eq!(actual_cost_line(1.234), "💰 Actual cost: $1.23");
        assert_eq!(
            quota_warning_lines(100, 16, 200.0, 32.0),
            [
                "⚠ Requested 100 workers (200 vCPUs) but quota allows 16 workers (32 vCPUs)"
                    .to_string(),
                "⚠ Using 16 workers instead. Request quota increase: https://console.aws.amazon.com/servicequotas/"
                    .to_string()
            ]
        );
        assert_eq!(
            cost_alert_line(5.0),
            "⚠ Estimated cost exceeds alert threshold of $5.00"
        );
    }

    #[test]
    fn durations() {
        assert_eq!(format_duration(Duration::from_millis(15_300)), "15.3s");
        assert_eq!(format_duration(Duration::from_millis(124_500)), "2m 4.5s");
        assert_eq!(format_duration(Duration::from_secs(60)), "1m 0.0s");
    }

    #[test]
    fn estimates_use_burst_core_rates() {
        // 50 workers × (4 vCPU × 0.04048 + 8 GB × 0.004445) = 9.874
        let per_hour = estimate_cost_per_hour(4, 8, 50);
        assert!((per_hour - 9.874).abs() < 1e-9, "{per_hour}");
        assert!((estimate_cost(4, 8, 50, 0.5) - per_hour / 2.0).abs() < 1e-9);
    }
}
