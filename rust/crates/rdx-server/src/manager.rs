//! Bounded-concurrency asynchronous task manager and executor abstraction.

use std::collections::{HashMap, VecDeque};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};

use chrono::Utc;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};

use crate::model::{SubmitResult, TaskInfo, TaskStatus};

/// Abstraction for executing a submitted Addax job configuration.
pub trait TaskExecutor: Send + Sync + 'static {
    /// Runs a single job synchronously on a worker thread.
    ///
    /// Implementations should periodically observe `cancelled` and abort early
    /// when it becomes `true`.
    fn execute(
        &self,
        job_content: &str,
        is_yaml: bool,
        params: &HashMap<String, String>,
        cancelled: &AtomicBool,
    ) -> Result<(), String>;
}

/// Parses raw JSON or YAML job content with variable substitution into a [`Configuration`].
pub fn parse_job_config(
    job_content: &str,
    is_yaml: bool,
    params: &HashMap<String, String>,
) -> Result<Configuration, AddaxException> {
    let parsed = if is_yaml {
        Configuration::from_yaml_with_props(job_content, params)
    } else {
        Configuration::from_json_with_props(job_content, params)
    };
    parsed.map_err(|err| AddaxException::new(ErrorCode::ConfigError, err.to_string()))
}

struct QueuedTask {
    task_id: String,
    job_content: String,
    is_yaml: bool,
    params: HashMap<String, String>,
    cancelled: Arc<AtomicBool>,
}

struct QueueState {
    items: VecDeque<QueuedTask>,
    shutting_down: bool,
}

struct TaskRecord {
    info: TaskInfo,
    cancelled: Arc<AtomicBool>,
}

struct RegistryState {
    tasks: HashMap<String, TaskRecord>,
    order: Vec<String>,
}

struct SharedState {
    queue: Mutex<QueueState>,
    notify: Condvar,
    registry: Mutex<RegistryState>,
    next_id: AtomicU64,
    executor: Arc<dyn TaskExecutor>,
}

/// Thread-safe, bounded-concurrency task registry and worker pool.
pub struct TaskManager {
    state: Arc<SharedState>,
    workers: Mutex<Vec<JoinHandle<()>>>,
    max_concurrency: usize,
}

impl TaskManager {
    /// Creates a new [`TaskManager`] with at most `max_concurrency` worker threads.
    ///
    /// A value of `0` is clamped to `1`.
    #[must_use]
    pub fn new(max_concurrency: usize, executor: Arc<dyn TaskExecutor>) -> Self {
        let worker_count = max_concurrency.max(1);
        let state = Arc::new(SharedState {
            queue: Mutex::new(QueueState {
                items: VecDeque::new(),
                shutting_down: false,
            }),
            notify: Condvar::new(),
            registry: Mutex::new(RegistryState {
                tasks: HashMap::new(),
                order: Vec::new(),
            }),
            next_id: AtomicU64::new(1),
            executor,
        });

        let mut workers = Vec::with_capacity(worker_count);
        for index in 0..worker_count {
            let worker_state = Arc::clone(&state);
            let fallback_state = Arc::clone(&state);
            let builder = thread::Builder::new().name(format!("rdx-task-worker-{index}"));
            let handle = match builder.spawn(move || worker_loop(&worker_state)) {
                Ok(handle) => handle,
                Err(_) => thread::spawn(move || worker_loop(&fallback_state)),
            };
            workers.push(handle);
        }

        Self {
            state,
            workers: Mutex::new(workers),
            max_concurrency: worker_count,
        }
    }

    /// Returns the configured maximum number of concurrently executing tasks.
    #[must_use]
    pub const fn max_concurrency(&self) -> usize {
        self.max_concurrency
    }

    /// Submits a job for asynchronous execution and returns its assigned task id.
    pub fn submit(
        &self,
        job_content: impl AsRef<str>,
        is_yaml: bool,
        params: HashMap<String, String>,
    ) -> Result<SubmitResult, AddaxException> {
        let content = job_content.as_ref();
        if content.trim().is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "job content must not be empty",
            ));
        }

        let seq = self.state.next_id.fetch_add(1, Ordering::Relaxed);
        let task_id = format!("task-{}-{seq:06}", Utc::now().timestamp_millis());
        let submit_time = now_rfc3339();
        let cancelled = Arc::new(AtomicBool::new(false));

        let info = TaskInfo {
            task_id: task_id.clone(),
            status: TaskStatus::Pending,
            submit_time,
            start_time: None,
            end_time: None,
            error: None,
            params: params.clone(),
        };

        {
            let mut registry = lock_unpoisoned(&self.state.registry);
            registry.order.push(task_id.clone());
            registry.tasks.insert(
                task_id.clone(),
                TaskRecord {
                    info,
                    cancelled: Arc::clone(&cancelled),
                },
            );
        }

        let queued = QueuedTask {
            task_id: task_id.clone(),
            job_content: content.to_owned(),
            is_yaml,
            params,
            cancelled,
        };

        let rejected = {
            let mut queue = lock_unpoisoned(&self.state.queue);
            if queue.shutting_down {
                true
            } else {
                queue.items.push_back(queued);
                self.state.notify.notify_one();
                false
            }
        };

        if rejected {
            let mut registry = lock_unpoisoned(&self.state.registry);
            registry.tasks.remove(&task_id);
            registry.order.retain(|id| id != &task_id);
            return Err(AddaxException::new(
                ErrorCode::ShutDownTask,
                "task manager is shutting down",
            ));
        }

        Ok(SubmitResult {
            task_id,
            status: TaskStatus::Pending,
        })
    }

    /// Returns a snapshot of the task with the given `task_id`, if present.
    #[must_use]
    pub fn status(&self, task_id: &str) -> Option<TaskInfo> {
        let registry = lock_unpoisoned(&self.state.registry);
        registry
            .tasks
            .get(task_id)
            .map(|record| record.info.clone())
    }

    /// Returns snapshots of all known tasks in submission order.
    #[must_use]
    pub fn list(&self) -> Vec<TaskInfo> {
        let registry = lock_unpoisoned(&self.state.registry);
        registry
            .order
            .iter()
            .filter_map(|id| registry.tasks.get(id).map(|record| record.info.clone()))
            .collect()
    }

    /// Requests cancellation of the task with the given `task_id`.
    ///
    /// Returns `None` if no such task exists, or `Some(TaskInfo)` with the updated
    /// (or already-terminal) task snapshot.
    #[must_use]
    pub fn cancel(&self, task_id: &str) -> Option<TaskInfo> {
        let mut registry = lock_unpoisoned(&self.state.registry);
        let record = registry.tasks.get_mut(task_id)?;
        if !record.info.status.is_terminal() {
            record.cancelled.store(true, Ordering::Release);
            record.info.status = TaskStatus::Cancelled;
            record.info.end_time = Some(now_rfc3339());
            record.info.error = Some("Task cancelled".to_owned());
        }
        Some(record.info.clone())
    }

    /// Gracefully shuts down the task manager, cancelling queued/running tasks and
    /// joining all worker threads.
    pub fn shutdown(&self) {
        let drained: Vec<String> = {
            let mut queue = lock_unpoisoned(&self.state.queue);
            queue.shutting_down = true;
            queue.items.drain(..).map(|task| task.task_id).collect()
        };
        self.state.notify.notify_all();

        {
            let mut registry = lock_unpoisoned(&self.state.registry);
            let now = now_rfc3339();
            for record in registry.tasks.values_mut() {
                if !record.info.status.is_terminal() {
                    record.cancelled.store(true, Ordering::Release);
                }
            }
            for task_id in drained {
                if let Some(record) = registry.tasks.get_mut(&task_id)
                    && !record.info.status.is_terminal()
                {
                    record.cancelled.store(true, Ordering::Release);
                    record.info.status = TaskStatus::Cancelled;
                    record.info.end_time = Some(now.clone());
                    record.info.error = Some("Task manager shutting down".to_owned());
                }
            }
        }

        let handles: Vec<JoinHandle<()>> = {
            let mut workers = lock_unpoisoned(&self.workers);
            workers.drain(..).collect()
        };
        for handle in handles {
            let _ = handle.join();
        }
    }
}

impl Drop for TaskManager {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn worker_loop(state: &SharedState) {
    loop {
        let task = {
            let mut queue = lock_unpoisoned(&state.queue);
            while queue.items.is_empty() && !queue.shutting_down {
                queue = state
                    .notify
                    .wait(queue)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            match queue.items.pop_front() {
                Some(task) => task,
                None => break,
            }
        };

        if task.cancelled.load(Ordering::Acquire) {
            continue;
        }

        let should_run = {
            let mut registry = lock_unpoisoned(&state.registry);
            if let Some(record) = registry.tasks.get_mut(&task.task_id)
                && !record.info.status.is_terminal()
                && !task.cancelled.load(Ordering::Acquire)
            {
                record.info.status = TaskStatus::Running;
                record.info.start_time = Some(now_rfc3339());
                true
            } else {
                false
            }
        };

        if !should_run {
            continue;
        }

        let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
            state.executor.execute(
                &task.job_content,
                task.is_yaml,
                &task.params,
                &task.cancelled,
            )
        }));

        let (final_status, final_error) = if task.cancelled.load(Ordering::Acquire) {
            (TaskStatus::Cancelled, Some("Task cancelled".to_owned()))
        } else {
            match outcome {
                Ok(Ok(())) => (TaskStatus::Succeeded, None),
                Ok(Err(err)) => (TaskStatus::Failed, Some(err)),
                Err(payload) => (TaskStatus::Failed, Some(extract_panic_message(payload))),
            }
        };

        let mut registry = lock_unpoisoned(&state.registry);
        if let Some(record) = registry.tasks.get_mut(&task.task_id)
            && !record.info.status.is_terminal()
        {
            record.info.status = final_status;
            record.info.end_time = Some(now_rfc3339());
            record.info.error = final_error;
        }
    }
}

fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn now_rfc3339() -> String {
    Utc::now().to_rfc3339()
}

fn extract_panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(msg) = payload.downcast_ref::<&str>() {
        format!("task executor panicked: {msg}")
    } else if let Some(msg) = payload.downcast_ref::<String>() {
        format!("task executor panicked: {msg}")
    } else {
        "task executor panicked".to_owned()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::time::{Duration, Instant};

    use super::*;

    struct ImmediateExecutor {
        result: Result<(), String>,
    }

    impl TaskExecutor for ImmediateExecutor {
        fn execute(
            &self,
            _job_content: &str,
            _is_yaml: bool,
            _params: &HashMap<String, String>,
            _cancelled: &AtomicBool,
        ) -> Result<(), String> {
            self.result.clone()
        }
    }

    struct ConcurrencyProbeExecutor {
        active: Arc<AtomicUsize>,
        max_observed: Arc<AtomicUsize>,
        delay: Duration,
    }

    impl TaskExecutor for ConcurrencyProbeExecutor {
        fn execute(
            &self,
            _job_content: &str,
            _is_yaml: bool,
            _params: &HashMap<String, String>,
            cancelled: &AtomicBool,
        ) -> Result<(), String> {
            let current = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_observed.fetch_max(current, Ordering::SeqCst);
            let deadline = Instant::now() + self.delay;
            while Instant::now() < deadline {
                if cancelled.load(Ordering::Acquire) {
                    self.active.fetch_sub(1, Ordering::SeqCst);
                    return Err("cancelled".to_owned());
                }
                thread::sleep(Duration::from_millis(5));
            }
            self.active.fetch_sub(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn wait_for_terminal(manager: &TaskManager, task_id: &str) -> TaskInfo {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Some(info) = manager.status(task_id)
                && info.status.is_terminal()
            {
                return info;
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("timed out waiting for task {task_id}");
    }

    #[test]
    fn parse_job_config_supports_json_and_yaml() {
        let mut params = HashMap::new();
        params.insert("rows".to_owned(), "10".to_owned());

        let json_cfg = parse_job_config(r#"{"job":{"count":${rows}}}"#, false, &params)
            .expect("parse json config");
        assert_eq!(json_cfg.get_int("job.count").expect("get int"), Some(10));

        let yaml_cfg =
            parse_job_config("job:\n  count: ${rows}\n", true, &params).expect("parse yaml config");
        assert_eq!(yaml_cfg.get_int("job.count").expect("get int"), Some(10));
    }

    #[test]
    fn manager_respects_max_concurrency_bound() {
        let active = Arc::new(AtomicUsize::new(0));
        let max_observed = Arc::new(AtomicUsize::new(0));
        let executor = Arc::new(ConcurrencyProbeExecutor {
            active: Arc::clone(&active),
            max_observed: Arc::clone(&max_observed),
            delay: Duration::from_millis(50),
        });

        let manager = TaskManager::new(2, executor);
        let mut ids = Vec::new();
        for i in 0..6 {
            let res = manager
                .submit(format!(r#"{{"job":{{"id":{i}}}}}"#), false, HashMap::new())
                .expect("submit task");
            ids.push(res.task_id);
        }

        for id in &ids {
            let info = wait_for_terminal(&manager, id);
            assert_eq!(info.status, TaskStatus::Succeeded);
            assert!(info.start_time.is_some());
            assert!(info.end_time.is_some());
        }

        assert!(max_observed.load(Ordering::SeqCst) <= 2);
        assert_eq!(manager.list().len(), 6);
        manager.shutdown();
    }

    #[test]
    fn manager_rejects_empty_job_and_post_shutdown_submissions() {
        let manager = TaskManager::new(1, Arc::new(ImmediateExecutor { result: Ok(()) }));
        let empty_err = manager
            .submit("   ", false, HashMap::new())
            .expect_err("empty job must fail");
        assert_eq!(empty_err.error_code(), ErrorCode::ConfigError);

        manager.shutdown();
        let shutdown_err = manager
            .submit(r#"{"job":{}}"#, false, HashMap::new())
            .expect_err("post-shutdown submit must fail");
        assert_eq!(shutdown_err.error_code(), ErrorCode::ShutDownTask);
    }
}
