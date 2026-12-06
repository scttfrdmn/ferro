//! ECS's view of a session's workers, behind a trait so liveness checks can be
//! tested without AWS.

use std::future::Future;

use aws_sdk_ecs::types::DesiredStatus;

use crate::errors::{FerroError, Result};

/// The ECS task definition family registered for a session; each session
/// registers its own.
pub(crate) fn session_task_family(session_id: &str) -> String {
    format!("burst-{session_id}")
}

/// One ECS task launched for a session.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct EcsTask {
    pub(crate) task_arn: String,
    /// The task's `BURST_TASK_ID` container override (e.g. `task-0003`), or
    /// empty if it has none.
    pub(crate) burst_task_id: String,
    /// `PROVISIONING`, `PENDING`, `RUNNING`, ..., `STOPPED`.
    pub(crate) last_status: String,
    /// e.g. `EssentialContainerExited`, `TaskFailedToStart`, `SpotInterruption`.
    pub(crate) stop_code: String,
    pub(crate) stopped_reason: String,
    pub(crate) containers: Vec<ContainerState>,
}

/// One container's exit state within an [`EcsTask`].
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct ContainerState {
    /// `None` if the container never ran or has not exited.
    pub(crate) exit_code: Option<i32>,
    /// e.g. `OutOfMemoryError: Container killed due to memory usage`.
    pub(crate) reason: String,
}

/// The ECS operations a session uses on its workers.
pub(crate) trait Cluster: Send + Sync {
    /// Returns the session's tasks in the cluster whose desired status is
    /// RUNNING or STOPPED. ECS keeps stopped tasks visible for about an hour.
    fn list_session_tasks(
        &self,
        session_id: &str,
    ) -> impl Future<Output = Result<Vec<EcsTask>>> + Send;

    /// Stops a running task.
    fn stop_task(&self, task_arn: &str, reason: &str) -> impl Future<Output = Result<()>> + Send;

    /// Deregisters a task definition revision.
    fn deregister_task_definition(&self, arn: &str) -> impl Future<Output = Result<()>> + Send;
}

/// A [`Cluster`] backed by the ECS API.
#[derive(Clone, Debug)]
pub(crate) struct EcsCluster {
    pub(crate) client: aws_sdk_ecs::Client,
    pub(crate) cluster: String,
}

impl Cluster for EcsCluster {
    async fn list_session_tasks(&self, session_id: &str) -> Result<Vec<EcsTask>> {
        let family = session_task_family(session_id);
        let mut arns: Vec<String> = Vec::new();
        // ListTasks accepts family together with desiredStatus; a task can
        // move from RUNNING to STOPPED between the two calls.
        for desired in [DesiredStatus::Running, DesiredStatus::Stopped] {
            let mut pages = self
                .client
                .list_tasks()
                .cluster(&self.cluster)
                .family(&family)
                .desired_status(desired.clone())
                .into_paginator()
                .send();
            while let Some(page) = pages.next().await {
                let page = page.map_err(|e| {
                    FerroError::Aws(format!(
                        "listing {} tasks for session {session_id}: {e}",
                        desired.as_str()
                    ))
                })?;
                for arn in page.task_arns() {
                    if !arns.contains(arn) {
                        arns.push(arn.clone());
                    }
                }
            }
        }

        let mut tasks = Vec::with_capacity(arns.len());
        // DescribeTasks accepts at most 100 tasks.
        for batch in arns.chunks(100) {
            let out = self
                .client
                .describe_tasks()
                .cluster(&self.cluster)
                .set_tasks(Some(batch.to_vec()))
                .send()
                .await
                .map_err(|e| {
                    FerroError::Aws(format!("describing tasks for session {session_id}: {e}"))
                })?;
            tasks.extend(out.tasks().iter().map(ecs_task_from));
        }
        Ok(tasks)
    }

    async fn stop_task(&self, task_arn: &str, reason: &str) -> Result<()> {
        self.client
            .stop_task()
            .cluster(&self.cluster)
            .task(task_arn)
            .reason(reason)
            .send()
            .await
            .map_err(|e| FerroError::Aws(format!("stopping task {task_arn}: {e}")))?;
        Ok(())
    }

    async fn deregister_task_definition(&self, arn: &str) -> Result<()> {
        self.client
            .deregister_task_definition()
            .task_definition(arn)
            .send()
            .await
            .map_err(|e| FerroError::Aws(format!("deregistering task definition {arn}: {e}")))?;
        Ok(())
    }
}

fn ecs_task_from(t: &aws_sdk_ecs::types::Task) -> EcsTask {
    let burst_task_id = t
        .overrides()
        .map(|o| o.container_overrides())
        .unwrap_or_default()
        .iter()
        .flat_map(|co| co.environment())
        .find(|kv| kv.name() == Some("BURST_TASK_ID"))
        .and_then(|kv| kv.value())
        .unwrap_or_default()
        .to_string();
    EcsTask {
        task_arn: t.task_arn().unwrap_or_default().to_string(),
        burst_task_id,
        last_status: t.last_status().unwrap_or_default().to_string(),
        stop_code: t
            .stop_code()
            .map(|c| c.as_str().to_string())
            .unwrap_or_default(),
        stopped_reason: t.stopped_reason().unwrap_or_default().to_string(),
        containers: t
            .containers()
            .iter()
            .map(|c| ContainerState {
                exit_code: c.exit_code(),
                reason: c.reason().unwrap_or_default().to_string(),
            })
            .collect(),
    }
}

/// Returns the ECS task to report for a burst task if every ECS task launched
/// for it has stopped, or `None` if there is none (ECS has no record, or not
/// yet) or one is still alive.
pub(crate) fn stopped_task<'a>(tasks: &[&'a EcsTask]) -> Option<&'a EcsTask> {
    if tasks.is_empty() || tasks.iter().any(|t| t.last_status != "STOPPED") {
        return None;
    }
    tasks.last().copied()
}

/// Describes why a worker's ECS task stopped, e.g.
/// `ECS task stopped: OutOfMemoryError: Container killed due to memory usage (exit 137)`.
pub(crate) fn stopped_task_reason(t: &EcsTask) -> String {
    let mut detail = t
        .containers
        .iter()
        .map(|c| c.reason.as_str())
        .find(|r| !r.is_empty())
        .unwrap_or_default();
    if detail.is_empty() {
        detail = &t.stopped_reason;
    }
    if detail.is_empty() {
        detail = &t.stop_code;
    }
    if detail.is_empty() {
        detail = "no reason reported";
    }
    let mut msg = format!("ECS task stopped: {detail}");
    if let Some(code) = t.containers.iter().find_map(|c| c.exit_code) {
        msg.push_str(&format!(" (exit {code})"));
    }
    msg
}

#[cfg(test)]
pub(crate) mod fake {
    //! A [`Cluster`] whose tasks tests set directly.

    use std::sync::{Arc, Mutex};

    use super::{Cluster, EcsTask};
    use crate::errors::{FerroError, Result};

    #[derive(Clone, Default)]
    pub(crate) struct FakeCluster {
        pub(crate) tasks: Arc<Mutex<Vec<EcsTask>>>,
        /// If set, `list_session_tasks` fails with this message.
        pub(crate) error: Arc<Mutex<Option<String>>>,
        pub(crate) list_calls: Arc<Mutex<usize>>,
        /// ARNs passed to `stop_task`, in order.
        pub(crate) stopped: Arc<Mutex<Vec<String>>>,
        /// ARNs passed to `deregister_task_definition`, in order.
        pub(crate) deregistered: Arc<Mutex<Vec<String>>>,
    }

    impl FakeCluster {
        pub(crate) fn new() -> Self {
            Self::default()
        }

        pub(crate) fn set_tasks(&self, tasks: Vec<EcsTask>) {
            *self.tasks.lock().unwrap() = tasks;
        }

        pub(crate) fn fail_with(&self, msg: &str) {
            *self.error.lock().unwrap() = Some(msg.to_string());
        }
    }

    impl Cluster for FakeCluster {
        async fn list_session_tasks(&self, _session_id: &str) -> Result<Vec<EcsTask>> {
            *self.list_calls.lock().unwrap() += 1;
            if let Some(msg) = self.error.lock().unwrap().clone() {
                return Err(FerroError::Aws(msg));
            }
            Ok(self.tasks.lock().unwrap().clone())
        }

        async fn stop_task(&self, task_arn: &str, _reason: &str) -> Result<()> {
            self.stopped.lock().unwrap().push(task_arn.to_string());
            Ok(())
        }

        async fn deregister_task_definition(&self, arn: &str) -> Result<()> {
            self.deregistered.lock().unwrap().push(arn.to_string());
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(status: &str) -> EcsTask {
        EcsTask {
            burst_task_id: "task-0000".into(),
            last_status: status.into(),
            ..Default::default()
        }
    }

    #[test]
    fn stopped_task_needs_every_task_stopped() {
        let stopped = task("STOPPED");
        let running = task("RUNNING");
        assert_eq!(stopped_task(&[]), None);
        assert_eq!(stopped_task(&[&stopped, &running]), None);
        assert_eq!(stopped_task(&[&stopped]), Some(&stopped));
    }

    #[test]
    fn stopped_task_reason_prefers_container_reason_and_adds_exit_code() {
        let t = EcsTask {
            stop_code: "EssentialContainerExited".into(),
            stopped_reason: "Essential container in task exited".into(),
            containers: vec![ContainerState {
                exit_code: Some(137),
                reason: "OutOfMemoryError: Container killed due to memory usage".into(),
            }],
            ..task("STOPPED")
        };
        assert_eq!(
            stopped_task_reason(&t),
            "ECS task stopped: OutOfMemoryError: Container killed due to memory usage (exit 137)"
        );
    }

    #[test]
    fn stopped_task_reason_falls_back_to_task_fields() {
        let t = EcsTask {
            stop_code: "TaskFailedToStart".into(),
            stopped_reason: "CannotPullContainerError: image not found".into(),
            ..task("STOPPED")
        };
        assert_eq!(
            stopped_task_reason(&t),
            "ECS task stopped: CannotPullContainerError: image not found"
        );
        let t = EcsTask {
            stop_code: "SpotInterruption".into(),
            ..task("STOPPED")
        };
        assert_eq!(
            stopped_task_reason(&t),
            "ECS task stopped: SpotInterruption"
        );
        assert_eq!(
            stopped_task_reason(&task("STOPPED")),
            "ECS task stopped: no reason reported"
        );
    }
}
