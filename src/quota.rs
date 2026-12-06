//! The Fargate vCPU quota that limits how many workers a session can run,
//! following aji's `quota.go`.

use crate::errors::{FerroError, Result};

/// Service Quotas code of the Fargate On-Demand vCPU quota.
pub(crate) const QUOTA_CODE_ON_DEMAND: &str = "L-3032A538";
/// Service Quotas code of the Fargate Spot vCPU quota.
pub(crate) const QUOTA_CODE_SPOT: &str = "L-36FBB829";

/// The quota names reported in [`FerroError::Quota`]'s `quota_name`, as aji
/// reports them.
pub(crate) fn quota_name(spot: bool) -> String {
    if spot {
        format!("Fargate Spot vCPU resource count ({QUOTA_CODE_SPOT})")
    } else {
        format!("Fargate On-Demand vCPU resource count ({QUOTA_CODE_ON_DEMAND})")
    }
}

/// Returns the name and value of the Fargate vCPU quota that limits a job:
/// the Spot quota for a Spot job, the On-Demand one otherwise, read from
/// Service Quotas. If it cannot be read, `fallback` (the config file's
/// `fargate_quota_vcpu`) is used; 0 means unknown.
pub(crate) async fn fargate_vcpu_quota(
    client: &aws_sdk_servicequotas::Client,
    spot: bool,
    fallback: f64,
) -> (String, f64) {
    let code = if spot {
        QUOTA_CODE_SPOT
    } else {
        QUOTA_CODE_ON_DEMAND
    };
    let value = client
        .get_service_quota()
        .service_code("fargate")
        .quota_code(code)
        .send()
        .await
        .ok()
        .and_then(|out| out.quota().and_then(|q| q.value()));
    match value {
        Some(v) => (quota_name(spot), v),
        None => {
            tracing::debug!(
                quota_code = code,
                fallback,
                "cannot read the Fargate vCPU quota; using the config value"
            );
            (quota_name(spot), fallback)
        }
    }
}

/// Returns how many of `requested` workers of `cpu` vCPUs each fit in a vCPU
/// quota of `quota_vcpu`. A quota of 0 or less is unknown and allows all of
/// them. If not even one fits, returns [`FerroError::Quota`] with `actual` 0.
pub(crate) fn workers_within_quota(
    requested: usize,
    cpu: u32,
    quota_name: &str,
    quota_vcpu: f64,
) -> Result<usize> {
    if quota_vcpu <= 0.0 || cpu == 0 {
        return Ok(requested);
    }
    let fit = (quota_vcpu as usize) / (cpu as usize);
    if fit >= requested {
        return Ok(requested);
    }
    if fit == 0 {
        return Err(FerroError::Quota {
            requested,
            actual: 0,
            quota_name: quota_name.to_string(),
            quota_value: quota_vcpu,
        });
    }
    Ok(fit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fits_all_some_or_none() {
        let name = quota_name(false);
        assert_eq!(workers_within_quota(10, 2, &name, 0.0).unwrap(), 10);
        assert_eq!(workers_within_quota(10, 2, &name, 20.0).unwrap(), 10);
        assert_eq!(workers_within_quota(10, 2, &name, 64.0).unwrap(), 10);
        assert_eq!(workers_within_quota(10, 4, &name, 18.0).unwrap(), 4);
        match workers_within_quota(10, 8, &name, 6.0).unwrap_err() {
            FerroError::Quota {
                requested,
                actual,
                quota_name,
                quota_value,
            } => {
                assert_eq!((requested, actual), (10, 0));
                assert_eq!(
                    quota_name,
                    "Fargate On-Demand vCPU resource count (L-3032A538)"
                );
                assert_eq!(quota_value, 6.0);
            }
            other => panic!("expected Quota, got {other:?}"),
        }
    }

    #[test]
    fn spot_quota_name() {
        assert_eq!(
            quota_name(true),
            "Fargate Spot vCPU resource count (L-36FBB829)"
        );
    }
}
