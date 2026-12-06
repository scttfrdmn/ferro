//! Waiting for a session's tasks: S3 status polling plus ECS liveness checks.

use std::time::{Duration, Instant};

use crate::cost::progress_line;
use crate::ecs::{stopped_task, stopped_task_reason, Cluster, EcsTask};
use crate::errors::{FerroError, Result, SessionStatus};
use crate::session::{s3_error_key, s3_status_key, task_id};
use crate::store::ObjectStore;

/// How often the caller reads task status objects.
pub(crate) const STATUS_POLL_INTERVAL: Duration = Duration::from_secs(2);
/// How often the caller asks ECS whether unfinished tasks' workers are alive.
pub(crate) const LIVENESS_CHECK_INTERVAL: Duration = Duration::from_secs(15);

/// Reports whether a task status object's content is final.
pub(crate) fn is_terminal_status(s: &str) -> bool {
    matches!(s, "done" | "failed" | "partial")
}

/// Polls the S3 status objects of a session's tasks. When it has a cluster,
/// it also asks ECS every `liveness_every` whether the workers of unfinished
/// tasks are alive. A task whose ECS task stopped without writing a terminal
/// status (OOM kill, image pull failure, crash, Spot interruption, missing env
/// var) gets its `.error` and status `failed` written by the watcher, so
/// collection reports one error per item of that chunk instead of waiting.
///
/// ECS keeps stopped tasks visible for about an hour and finds them by the
/// session's task definition family, so a worker that died longer ago than
/// that cannot be detected; waiting then relies on the timeout.
pub(crate) struct TaskWatcher<'a, S, C> {
    store: &'a S,
    cluster: Option<&'a C>,
    session_id: &'a str,
    pub(crate) poll_every: Duration,
    pub(crate) liveness_every: Duration,
    /// Last status read per task index.
    statuses: Vec<String>,
    liveness_warned: bool,
    started: Instant,
    /// Print a progress line whenever the number of finished tasks changes.
    pub(crate) progress: bool,
    last_progress: Option<usize>,
    /// Reported in [`FerroError::Timeout`].
    pub(crate) timeout_secs: u64,
    /// Reported in [`FerroError::Timeout`]'s status, USD per hour.
    pub(crate) cost_estimate: f64,
}

impl<'a, S: ObjectStore, C: Cluster> TaskWatcher<'a, S, C> {
    pub(crate) fn new(
        store: &'a S,
        cluster: Option<&'a C>,
        session_id: &'a str,
        task_count: usize,
    ) -> Self {
        TaskWatcher {
            store,
            cluster,
            session_id,
            poll_every: STATUS_POLL_INTERVAL,
            liveness_every: LIVENESS_CHECK_INTERVAL,
            statuses: vec![String::new(); task_count],
            liveness_warned: false,
            started: Instant::now(),
            progress: false,
            last_progress: None,
            timeout_secs: 0,
            cost_estimate: 0.0,
        }
    }

    /// The session's state as last read, with `status` as its status.
    pub(crate) fn session_status(&self, status: &str) -> SessionStatus {
        let (done, failed) = self.counts();
        SessionStatus {
            session_id: self.session_id.to_string(),
            status: status.to_string(),
            tasks_total: self.statuses.len(),
            tasks_complete: done,
            tasks_failed: failed,
            workers_active: 0,
            elapsed_seconds: self.started.elapsed().as_secs_f64(),
            cost_actual: 0.0,
            cost_estimate: self.cost_estimate,
        }
    }

    /// Waits until tasks `[start, end)` all have a terminal status. Returns
    /// [`FerroError::Timeout`] if `deadline` passes first.
    pub(crate) async fn wait(
        &mut self,
        start: usize,
        end: usize,
        deadline: Option<Instant>,
    ) -> Result<()> {
        let mut last_liveness = Instant::now();
        loop {
            self.refresh(start, end).await;
            if self.cluster.is_some()
                && !self.all_terminal(start, end)
                && last_liveness.elapsed() >= self.liveness_every
            {
                self.check_liveness(start, end).await;
                last_liveness = Instant::now();
            }
            let (done, failed) = self.counts();
            tracing::debug!(
                done,
                failed,
                total = self.statuses.len(),
                "ferro polling status"
            );
            if self.progress && self.last_progress != Some(done + failed) {
                println!(
                    "{}",
                    progress_line(done + failed, self.statuses.len(), self.started.elapsed())
                );
                self.last_progress = Some(done + failed);
            }
            if self.all_terminal(start, end) {
                return Ok(());
            }
            let mut pause = self.poll_every;
            if let Some(dl) = deadline {
                let now = Instant::now();
                if now >= dl {
                    return Err(FerroError::Timeout {
                        session_id: self.session_id.to_string(),
                        timeout_seconds: self.timeout_secs,
                        status: Box::new(self.session_status("running")),
                    });
                }
                pause = pause.min(dl - now);
            }
            tokio::time::sleep(pause).await;
        }
    }

    /// Re-reads the status of every unfinished task in `[start, end)`. A
    /// missing or unreadable status leaves the task pending.
    async fn refresh(&mut self, start: usize, end: usize) {
        for i in start..end {
            if is_terminal_status(&self.statuses[i]) {
                continue;
            }
            let key = s3_status_key(self.session_id, &task_id(i));
            if let Ok(Some(data)) = self.store.get(&key).await {
                self.statuses[i] = String::from_utf8_lossy(&data).trim().to_string();
            }
        }
    }

    fn all_terminal(&self, start: usize, end: usize) -> bool {
        self.statuses[start..end]
            .iter()
            .all(|s| is_terminal_status(s))
    }

    /// Returns the number of `done` tasks and of `failed` or `partial` tasks,
    /// as last read.
    pub(crate) fn counts(&self) -> (usize, usize) {
        let done = self.statuses.iter().filter(|s| *s == "done").count();
        let failed = self
            .statuses
            .iter()
            .filter(|s| matches!(s.as_str(), "failed" | "partial"))
            .count();
        (done, failed)
    }

    /// Asks ECS for the session's tasks and marks every unfinished task in
    /// `[start, end)` whose worker has stopped as failed. If ECS cannot be
    /// queried, nothing is marked and polling carries on with S3 only.
    async fn check_liveness(&mut self, start: usize, end: usize) {
        let Some(cluster) = self.cluster else {
            return;
        };
        let tasks: Vec<EcsTask> = match cluster.list_session_tasks(self.session_id).await {
            Ok(tasks) => tasks,
            Err(e) => {
                if !self.liveness_warned {
                    println!(
                        "⚠ Cannot check ECS task state ({e}); waiting on S3 status files only"
                    );
                }
                self.liveness_warned = true;
                return;
            }
        };

        for i in start..end {
            if is_terminal_status(&self.statuses[i]) {
                continue;
            }
            let tid = task_id(i);
            let mine: Vec<&EcsTask> = tasks.iter().filter(|t| t.burst_task_id == tid).collect();
            let Some(stopped) = stopped_task(&mine) else {
                continue;
            };
            // The worker may have written its final status just before it exited.
            let status_key = s3_status_key(self.session_id, &tid);
            match self.store.get(&status_key).await {
                Ok(Some(data)) => {
                    let s = String::from_utf8_lossy(&data).trim().to_string();
                    if is_terminal_status(&s) {
                        self.statuses[i] = s;
                        continue;
                    }
                }
                Ok(None) => {}
                Err(_) => continue, // cannot tell; try again at the next check
            }
            let reason = stopped_task_reason(stopped);
            tracing::warn!(task_id = %tid, reason = %reason, "ferro worker stopped without a final status");
            let error_key = s3_error_key(self.session_id, &tid);
            if self
                .store
                .put(&error_key, reason.into_bytes())
                .await
                .is_err()
            {
                continue;
            }
            if self
                .store
                .put(&status_key, b"failed".to_vec())
                .await
                .is_err()
            {
                continue;
            }
            self.statuses[i] = "failed".to_string();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ecs::fake::FakeCluster;
    use crate::ecs::ContainerState;
    use crate::store::mem::MemStore;

    const SID: &str = "rs-20260101-00000000";

    fn status_key(i: usize) -> String {
        s3_status_key(SID, &task_id(i))
    }

    fn fast<'a>(
        store: &'a MemStore,
        cluster: Option<&'a FakeCluster>,
        n: usize,
    ) -> TaskWatcher<'a, MemStore, FakeCluster> {
        let mut w = TaskWatcher::new(store, cluster, SID, n);
        w.poll_every = Duration::from_millis(5);
        w.liveness_every = Duration::ZERO;
        w
    }

    fn oom_stopped(tid: &str) -> EcsTask {
        EcsTask {
            task_arn: format!("arn:aws:ecs:us-east-1:123:task/burst-cluster/{tid}"),
            burst_task_id: tid.to_string(),
            last_status: "STOPPED".into(),
            stop_code: "EssentialContainerExited".into(),
            containers: vec![ContainerState {
                exit_code: Some(137),
                reason: "OutOfMemoryError: Container killed due to memory usage".into(),
            }],
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn returns_when_all_terminal() {
        let store = MemStore::new();
        store.insert(&status_key(0), "done");
        store.insert(&status_key(1), "partial");
        store.insert(&status_key(2), "failed");
        let mut w = fast(&store, None, 3);
        w.wait(0, 3, None).await.unwrap();
        assert_eq!(w.counts(), (1, 2));
    }

    #[tokio::test]
    async fn stopped_worker_is_marked_failed_instead_of_waiting() {
        let store = MemStore::new();
        store.insert(&status_key(0), "done");
        store.insert(&status_key(1), "running"); // the worker died after this
        let cluster = FakeCluster::new();
        cluster.set_tasks(vec![
            EcsTask {
                burst_task_id: task_id(0),
                last_status: "STOPPED".into(),
                ..Default::default()
            },
            oom_stopped(&task_id(1)),
        ]);
        let mut w = fast(&store, Some(&cluster), 2);
        let deadline = Instant::now() + Duration::from_secs(5);
        w.wait(0, 2, Some(deadline)).await.unwrap();

        assert_eq!(store.text(&status_key(1)).as_deref(), Some("failed"));
        assert_eq!(
            store.text(&s3_error_key(SID, &task_id(1))).as_deref(),
            Some("ECS task stopped: OutOfMemoryError: Container killed due to memory usage (exit 137)")
        );
        // A task that finished normally is left alone.
        assert_eq!(store.text(&status_key(0)).as_deref(), Some("done"));
        assert_eq!(store.text(&s3_error_key(SID, &task_id(0))), None);
    }

    #[tokio::test]
    async fn worker_that_never_wrote_a_status_is_marked_failed() {
        // e.g. a missing env var: the worker exits before writing anything.
        let store = MemStore::new();
        let cluster = FakeCluster::new();
        cluster.set_tasks(vec![oom_stopped(&task_id(0))]);
        let mut w = fast(&store, Some(&cluster), 1);
        w.wait(0, 1, Some(Instant::now() + Duration::from_secs(5)))
            .await
            .unwrap();
        assert_eq!(store.text(&status_key(0)).as_deref(), Some("failed"));
    }

    #[tokio::test]
    async fn running_worker_is_not_marked() {
        let store = MemStore::new();
        store.insert(&status_key(0), "running");
        let cluster = FakeCluster::new();
        cluster.set_tasks(vec![EcsTask {
            burst_task_id: task_id(0),
            last_status: "RUNNING".into(),
            ..Default::default()
        }]);
        let mut w = fast(&store, Some(&cluster), 1);
        let err = w
            .wait(0, 1, Some(Instant::now() + Duration::from_millis(50)))
            .await
            .unwrap_err();
        assert!(matches!(err, FerroError::Timeout { .. }), "{err:?}");
        assert_eq!(store.text(&status_key(0)).as_deref(), Some("running"));
    }

    #[tokio::test]
    async fn timeout_reports_seconds_and_status() {
        let store = MemStore::new();
        store.insert(&status_key(0), "done");
        store.insert(&status_key(1), "partial");
        store.insert(&status_key(2), "running");
        let mut w = fast(&store, None, 3);
        w.timeout_secs = 30;
        w.cost_estimate = 1.5;
        let err = w
            .wait(0, 3, Some(Instant::now() + Duration::from_millis(20)))
            .await
            .unwrap_err();
        match err {
            FerroError::Timeout {
                session_id,
                timeout_seconds,
                status,
            } => {
                assert_eq!(session_id, SID);
                assert_eq!(timeout_seconds, 30);
                assert_eq!(status.status, "running");
                assert_eq!(
                    (
                        status.tasks_total,
                        status.tasks_complete,
                        status.tasks_failed
                    ),
                    (3, 1, 1)
                );
                assert_eq!(status.cost_estimate, 1.5);
                assert!(status.elapsed_seconds > 0.0);
            }
            other => panic!("expected Timeout, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn ecs_error_falls_back_to_s3_status() {
        let store = MemStore::new();
        store.insert(&status_key(0), "running");
        let cluster = FakeCluster::new();
        cluster.fail_with("AccessDeniedException: not authorized to perform ecs:ListTasks");
        let mut w = fast(&store, Some(&cluster), 1);
        let err = w
            .wait(0, 1, Some(Instant::now() + Duration::from_millis(50)))
            .await
            .unwrap_err();
        assert!(matches!(err, FerroError::Timeout { .. }), "{err:?}");
        assert!(w.liveness_warned);
        assert!(*cluster.list_calls.lock().unwrap() >= 1);
        // Once the worker finishes, waiting ends normally.
        store.insert(&status_key(0), "done");
        w.wait(0, 1, None).await.unwrap();
    }

    #[tokio::test]
    async fn final_status_written_just_before_exit_wins() {
        let store = MemStore::new();
        let cluster = FakeCluster::new();
        cluster.set_tasks(vec![oom_stopped(&task_id(0))]);
        let mut w = fast(&store, Some(&cluster), 1);
        // The first read finds nothing; the worker's "done" lands before the
        // liveness check re-reads the status.
        w.refresh(0, 1).await;
        store.insert(&status_key(0), "done");
        w.check_liveness(0, 1).await;
        assert_eq!(store.text(&status_key(0)).as_deref(), Some("done"));
        assert_eq!(store.text(&s3_error_key(SID, &task_id(0))), None);
    }

    #[tokio::test]
    async fn waits_only_for_the_requested_range() {
        let store = MemStore::new();
        store.insert(&status_key(0), "done");
        store.insert(&status_key(1), "done");
        let mut w = fast(&store, None, 4);
        w.wait(0, 2, None).await.unwrap();
    }
}
