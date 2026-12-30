//! TaskGroup execution container managing concurrent reader/writer task pairs,
//! writer-starts-first scheduling, failover retries, and per-task communication aggregation,
//! mirroring `com.wgzhao.addax.core.taskgroup.TaskGroupContainer`.

use std::collections::{HashMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{Sender, unbounded};
use rdx_core_types::core_constant::{
    CORE_CONTAINER_TASK_FAIL_OVER_MAX_RETRY_TIMES, CORE_CONTAINER_TASK_FAIL_OVER_MAX_WAIT_IN_MSEC,
    CORE_CONTAINER_TASK_FAIL_OVER_RETRY_INTERVAL_IN_MSEC,
    CORE_CONTAINER_TASK_GROUP_REPORT_INTERVAL, CORE_CONTAINER_TASK_GROUP_SLEEP_INTERVAL,
    CORE_STATISTICS_COLLECTOR_PLUGIN_MAX_DIRTY_NUMBER,
};
use rdx_core_types::{AddaxException, ErrorCode, PluginType, State};
use rdx_element::TransformerRegistry;

use crate::channel::{ChannelConfig, MemoryChannel};
use crate::communication::{Communication, current_time_millis};
use crate::error_limit::ErrorRecordChecker;
use crate::exchanger::{BufferedRecordExchanger, BufferedRecordTransformerExchanger};
use crate::job_assign::{TaskConfig, TaskGroupConfig};
use crate::logger::{RuntimeLogger, current_thread_name};
use crate::spi::{
    DEFAULT_MAX_DIRTY_NUMBER, PluginRegistry, RecordSender, StdoutPluginCollector,
    TaskPluginCollector,
};
use crate::{RuntimeResult, from_config_error, from_element_error};

/// Default task failover max retry attempts (`JobConfig.java`: `1`, meaning 1 total attempt / 0 retries).
pub const DEFAULT_MAX_RETRY_TIMES: usize = 1;
/// Default task failover cooling interval in milliseconds (`JobConfig.java`: `10_000` ms).
pub const DEFAULT_RETRY_INTERVAL_MS: u64 = 10_000;
/// Default task failover max termination wait in milliseconds (`JobConfig.java`: `60_000` ms).
pub const DEFAULT_MAX_WAIT_MS: u64 = 60_000;
/// Default taskGroup loop sleep interval in milliseconds (`JobConfig.java`: `100` ms).
pub const DEFAULT_TG_SLEEP_INTERVAL_MS: u64 = 100;
/// Default taskGroup report interval in milliseconds (`JobConfig.java`: `10_000` ms).
pub const DEFAULT_TG_REPORT_INTERVAL_MS: u64 = 10_000;

/// Shared handle allowing `TaskGroupContainer` to publish snapshots to `StandAloneScheduler`.
pub type TaskGroupCommMap = Arc<Mutex<HashMap<usize, Communication>>>;

/// Shared completion notification pair `(Mutex<bool>, Condvar)` waking `StandAloneScheduler`.
pub type SchedulerSignal = Arc<(Mutex<bool>, Condvar)>;

struct ActiveAttempt {
    task_config: TaskConfig,
    attempt_count: usize,
    channel: Arc<MemoryChannel>,
    task_comm: Arc<Communication>,
    support_fail_over: Arc<AtomicBool>,
    remaining_workers: Arc<AtomicUsize>,
    writer_handle: Option<JoinHandle<()>>,
    reader_handle: Option<JoinHandle<()>>,
    error_count_released: bool,
}

impl ActiveAttempt {
    fn is_workers_done(&self) -> bool {
        self.remaining_workers.load(Ordering::Acquire) == 0
    }

    fn interrupt_and_join(&mut self) {
        self.channel.interrupt();
        if let Some(h) = self.writer_handle.take() {
            let _ = h.join();
        }
        if let Some(h) = self.reader_handle.take() {
            let _ = h.join();
        }
    }

    fn release_discarded_errors(&mut self, job_error_counter: &AtomicI64) {
        if self.error_count_released {
            return;
        }
        self.error_count_released = true;
        let discarded = self.task_comm.total_error_records();
        if discarded > 0 {
            let _ = job_error_counter.fetch_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                Some(cur.saturating_sub(discarded).max(0))
            });
        }
    }
}

struct PendingRetry {
    task_config: TaskConfig,
    next_attempt_count: usize,
    ready_at: Instant,
}

/// Shared runtime handles passed from `StandAloneScheduler` to each [`TaskGroupContainer`].
#[derive(Clone)]
pub struct TaskGroupContext {
    /// Plugin registry for instantiating reader and writer tasks.
    pub registry: PluginRegistry,
    /// Error-limit checker enforced on dirty records.
    pub error_checker: ErrorRecordChecker,
    /// Shared job-wide dirty record counter for immediate `errorLimit.record` enforcement.
    pub job_error_counter: Arc<AtomicI64>,
    /// Shared cancellation flag set by the scheduler on job failure.
    pub cancel_flag: Arc<AtomicBool>,
    /// Shared map where each task group publishes its aggregated [`Communication`].
    pub tg_comms: TaskGroupCommMap,
    /// Condvar signal waking the scheduler when a task group finishes or fails.
    pub scheduler_signal: SchedulerSignal,
    /// Runtime logger.
    pub logger: RuntimeLogger,
}

#[derive(Clone, Copy)]
struct AttemptSettings {
    tg_id: usize,
    channel_cfg: ChannelConfig,
    max_dirty_number: i32,
}

/// Executes all tasks assigned to a single task group with bounded concurrency,
/// writer-starts-first ordering, and optional failover retries.
pub struct TaskGroupContainer {
    tg_config: TaskGroupConfig,
    registry: PluginRegistry,
    error_checker: ErrorRecordChecker,
    job_error_counter: Arc<AtomicI64>,
    cancel_flag: Arc<AtomicBool>,
    tg_comms: TaskGroupCommMap,
    scheduler_signal: SchedulerSignal,
    logger: RuntimeLogger,
}

impl TaskGroupContainer {
    /// Creates a new [`TaskGroupContainer`].
    #[must_use]
    pub fn new(tg_config: TaskGroupConfig, ctx: TaskGroupContext) -> Self {
        Self {
            tg_config,
            registry: ctx.registry,
            error_checker: ctx.error_checker,
            job_error_counter: ctx.job_error_counter,
            cancel_flag: ctx.cancel_flag,
            tg_comms: ctx.tg_comms,
            scheduler_signal: ctx.scheduler_signal,
            logger: ctx.logger,
        }
    }

    /// Runs all tasks in this task group until all succeed, a non-retryable failure occurs,
    /// or `cancel_flag` is triggered by the scheduler.
    ///
    /// # Errors
    ///
    /// Returns the first non-retryable [`AddaxException`] encountered.
    pub fn start(&self) -> RuntimeResult<()> {
        let tg_id = self.tg_config.task_group_id;
        let channel_count = self.tg_config.channel_number.max(1);
        let task_count = self.tg_config.tasks.len();
        let thread_name = current_thread_name();

        let sleep_interval_ms = u64::try_from(
            self.tg_config
                .config
                .get_long_or(
                    CORE_CONTAINER_TASK_GROUP_SLEEP_INTERVAL,
                    i64::try_from(DEFAULT_TG_SLEEP_INTERVAL_MS).unwrap_or(100),
                )
                .map_err(from_config_error)?
                .max(1),
        )
        .unwrap_or(DEFAULT_TG_SLEEP_INTERVAL_MS);

        let report_interval_ms = self
            .tg_config
            .config
            .get_long_or(
                CORE_CONTAINER_TASK_GROUP_REPORT_INTERVAL,
                i64::try_from(DEFAULT_TG_REPORT_INTERVAL_MS).unwrap_or(10_000),
            )
            .map_err(from_config_error)?
            .max(1);

        let max_retry_times = usize::try_from(
            self.tg_config
                .config
                .get_int_or(
                    CORE_CONTAINER_TASK_FAIL_OVER_MAX_RETRY_TIMES,
                    i32::try_from(DEFAULT_MAX_RETRY_TIMES).unwrap_or(1),
                )
                .map_err(from_config_error)?
                .max(1),
        )
        .unwrap_or(DEFAULT_MAX_RETRY_TIMES);

        let retry_interval_ms = u64::try_from(
            self.tg_config
                .config
                .get_long_or(
                    CORE_CONTAINER_TASK_FAIL_OVER_RETRY_INTERVAL_IN_MSEC,
                    i64::try_from(DEFAULT_RETRY_INTERVAL_MS).unwrap_or(10_000),
                )
                .map_err(from_config_error)?
                .max(0),
        )
        .unwrap_or(DEFAULT_RETRY_INTERVAL_MS);

        let _max_wait_ms = u64::try_from(
            self.tg_config
                .config
                .get_long_or(
                    CORE_CONTAINER_TASK_FAIL_OVER_MAX_WAIT_IN_MSEC,
                    i64::try_from(DEFAULT_MAX_WAIT_MS).unwrap_or(60_000),
                )
                .map_err(from_config_error)?
                .max(1),
        )
        .unwrap_or(DEFAULT_MAX_WAIT_MS);

        let max_dirty_number = self
            .tg_config
            .config
            .get_int_or(
                CORE_STATISTICS_COLLECTOR_PLUGIN_MAX_DIRTY_NUMBER,
                DEFAULT_MAX_DIRTY_NUMBER,
            )
            .map_err(from_config_error)?;

        let channel_cfg = ChannelConfig::from_config(&self.tg_config.config)?;

        self.logger.info(
            &thread_name,
            "TaskGroupContainer",
            &format!(
                "The taskGroupId=[{tg_id}] started [{channel_count}] channels for [{task_count}] tasks."
            ),
        );

        let bps_msg = if channel_cfg.byte_speed <= 0 {
            format!(
                "The Channel set byte_speed_limit to {}, No bps activated.",
                channel_cfg.byte_speed
            )
        } else {
            format!(
                "The Channel set byte_speed_limit to {} B/s.",
                channel_cfg.byte_speed
            )
        };
        self.logger.info(&thread_name, "Channel", &bps_msg);

        let tps_msg = if channel_cfg.record_speed <= 0 {
            format!(
                "The Channel set record_speed_limit to {}, No tps activated.",
                channel_cfg.record_speed
            )
        } else {
            format!(
                "The Channel set record_speed_limit to {} rec/s.",
                channel_cfg.record_speed
            )
        };
        self.logger.info(&thread_name, "Channel", &tps_msg);

        // Register initial per-task Communication objects.
        let mut task_comms: HashMap<usize, Arc<Communication>> = HashMap::with_capacity(task_count);
        let mut pending_queue: VecDeque<(TaskConfig, usize)> = VecDeque::with_capacity(task_count);
        for task in &self.tg_config.tasks {
            task_comms.insert(task.task_id, Arc::new(Communication::new()));
            pending_queue.push_back((task.clone(), 1));
        }

        let mut active: Vec<ActiveAttempt> = Vec::with_capacity(channel_count);
        let mut pending_retries: Vec<PendingRetry> = Vec::new();
        let (event_tx, event_rx) = unbounded::<usize>();
        let mut last_report_ms: i64 = 0;

        let attempt_settings = AttemptSettings {
            tg_id,
            channel_cfg,
            max_dirty_number,
        };

        let run_result: RuntimeResult<()> = 'run: loop {
            if self.cancel_flag.load(Ordering::Acquire) {
                shutdown_all(&mut active);
                break Err(AddaxException::new(
                    ErrorCode::ShutDownTask,
                    format!("TaskGroup [{tg_id}] cancelled by scheduler"),
                ));
            }

            // Promote cooled-down retries back to pending_queue.
            let now = Instant::now();
            let mut idx = 0;
            while idx < pending_retries.len() {
                if now >= pending_retries[idx].ready_at {
                    let retry = pending_retries.swap_remove(idx);
                    pending_queue.push_back((retry.task_config, retry.next_attempt_count));
                } else {
                    idx += 1;
                }
            }

            // Launch tasks up to `channel_count`.
            while active.len() < channel_count {
                let Some((task_cfg, attempt_count)) = pending_queue.pop_front() else {
                    break;
                };
                let task_comm = Arc::clone(
                    task_comms
                        .entry(task_cfg.task_id)
                        .or_insert_with(|| Arc::new(Communication::new())),
                );
                match self.spawn_attempt(
                    attempt_settings,
                    task_cfg,
                    attempt_count,
                    task_comm,
                    event_tx.clone(),
                ) {
                    Ok(attempt) => active.push(attempt),
                    Err(err) => {
                        shutdown_all(&mut active);
                        self.publish_group_comm(tg_id, &task_comms, Some(&err));
                        break 'run Err(err);
                    }
                }
            }

            // Inspect finished or failed active attempts.
            let mut fatal_err: Option<AddaxException> = None;
            let mut i = 0;
            while i < active.len() {
                let state = active[i].task_comm.state();
                let workers_done = active[i].is_workers_done();

                if state == State::Failed {
                    let mut failed = active.swap_remove(i);
                    let err = failed.task_comm.throwable().unwrap_or_else(|| {
                        AddaxException::new(ErrorCode::RuntimeError, "Task failed without cause")
                    });
                    failed.interrupt_and_join();

                    let over_limit = err.has_error_code_in_chain(ErrorCode::OverLimitError);
                    let failover_ok = failed.support_fail_over.load(Ordering::Acquire);
                    let under_retry_limit = failed.attempt_count < max_retry_times;

                    if !over_limit && failover_ok && under_retry_limit {
                        failed.release_discarded_errors(&self.job_error_counter);
                        let fresh_comm = Arc::new(Communication::new());
                        task_comms.insert(failed.task_config.task_id, fresh_comm);
                        self.logger.warn(
                            &thread_name,
                            "TaskGroupContainer",
                            &format!(
                                "Task [{}] attempt [{}] failed, scheduling failover retry [{}]: {}",
                                failed.task_config.task_id,
                                failed.attempt_count,
                                failed.attempt_count + 1,
                                err.message()
                            ),
                        );
                        pending_retries.push(PendingRetry {
                            task_config: failed.task_config,
                            next_attempt_count: failed.attempt_count + 1,
                            ready_at: Instant::now() + Duration::from_millis(retry_interval_ms),
                        });
                    } else {
                        fatal_err = Some(err);
                        break;
                    }
                } else if workers_done {
                    let mut completed = active.swap_remove(i);
                    completed.interrupt_and_join();
                    if completed.task_comm.state() == State::Failed {
                        let err = completed.task_comm.throwable().unwrap_or_else(|| {
                            AddaxException::new(
                                ErrorCode::RuntimeError,
                                "Task failed during teardown",
                            )
                        });
                        fatal_err = Some(err);
                        break;
                    }
                    completed.task_comm.mark_success();
                } else {
                    i += 1;
                }
            }

            if let Some(err) = fatal_err {
                shutdown_all(&mut active);
                self.publish_group_comm(tg_id, &task_comms, Some(&err));
                break Err(err);
            }

            // Periodic report to scheduler.
            let now_ms = current_time_millis();
            if now_ms.saturating_sub(last_report_ms) > report_interval_ms {
                self.publish_group_comm(tg_id, &task_comms, None);
                last_report_ms = now_ms;
            }

            // All tasks done!
            if active.is_empty() && pending_queue.is_empty() && pending_retries.is_empty() {
                self.publish_group_comm(tg_id, &task_comms, None);
                break Ok(());
            }

            // Sleep until either a worker finishes or sleep_interval elapses.
            let wait_dur = Duration::from_millis(sleep_interval_ms);
            let _ = event_rx.recv_timeout(wait_dur);
            while event_rx.try_recv().is_ok() {}
        };

        self.notify_scheduler();
        run_result
    }

    fn spawn_attempt(
        &self,
        settings: AttemptSettings,
        task_config: TaskConfig,
        attempt_count: usize,
        task_comm: Arc<Communication>,
        event_tx: Sender<usize>,
    ) -> RuntimeResult<ActiveAttempt> {
        let tg_id = settings.tg_id;
        let max_dirty_number = settings.max_dirty_number;
        let task_id = task_config.task_id;
        let channel = Arc::new(MemoryChannel::new(
            settings.channel_cfg,
            Arc::clone(&task_comm),
        ));
        let support_fail_over = Arc::new(AtomicBool::new(false));
        let remaining_workers = Arc::new(AtomicUsize::new(2));

        let writer_task = self.registry.create_writer_task(&task_config.writer_name)?;
        let reader_task = self.registry.create_reader_task(&task_config.reader_name)?;

        let pipeline = if task_config.transformers.is_empty() {
            None
        } else {
            let tx_registry = TransformerRegistry::with_builtins();
            Some(
                tx_registry
                    .build_pipeline(&task_config.transformers)
                    .map_err(from_element_error)?,
            )
        };

        let writer_collector: Arc<dyn TaskPluginCollector> = Arc::new(StdoutPluginCollector::new(
            PluginType::Writer,
            Arc::clone(&task_comm),
            max_dirty_number,
            Some(self.error_checker),
            Some(Arc::clone(&self.job_error_counter)),
            self.logger.clone(),
        ));
        let reader_collector: Arc<dyn TaskPluginCollector> = Arc::new(StdoutPluginCollector::new(
            PluginType::Reader,
            Arc::clone(&task_comm),
            max_dirty_number,
            Some(self.error_checker),
            Some(Arc::clone(&self.job_error_counter)),
            self.logger.clone(),
        ));

        // 1. Spawn Writer FIRST (Addax writer-starts-first invariant).
        let writer_handle = {
            let mut writer_task = writer_task;
            let writer_param = task_config.writer_parameter.clone();
            let writer_channel = Arc::clone(&channel);
            let writer_comm = Arc::clone(&task_comm);
            let writer_sfo = Arc::clone(&support_fail_over);
            let writer_rem = Arc::clone(&remaining_workers);
            let writer_tx = event_tx.clone();
            let writer_logger = self.logger.clone();
            let writer_thread_name = format!("writer-{tg_id}-{task_id}");

            thread::Builder::new()
                .name(writer_thread_name.clone())
                .spawn(move || {
                    let mut receiver = BufferedRecordExchanger::new(
                        Arc::clone(&writer_channel),
                        Arc::clone(&writer_collector),
                    );
                    let run_res = catch_unwind(AssertUnwindSafe(|| -> RuntimeResult<()> {
                        writer_task.init(&writer_param, Arc::clone(&writer_collector))?;
                        writer_sfo.store(writer_task.support_fail_over(), Ordering::Release);
                        writer_task.prepare()?;
                        writer_task.start_write(&mut receiver)?;
                        writer_task.post()?;
                        Ok(())
                    }));

                    let destroy_res = catch_unwind(AssertUnwindSafe(|| writer_task.destroy()));

                    match run_res {
                        Ok(Ok(())) => {
                            if let Ok(Err(e)) = destroy_res {
                                writer_logger.error(
                                    &writer_thread_name,
                                    "WriterRunner",
                                    &format!("Writer destroy error: {e}"),
                                );
                            }
                        }
                        Ok(Err(err)) => {
                            writer_logger.error(
                                &writer_thread_name,
                                "WriterRunner",
                                &format!("Writer Runner Received Exceptions:\n{err}"),
                            );
                            writer_comm.mark_failure(Some(err));
                            writer_channel.interrupt();
                        }
                        Err(_) => {
                            let err = AddaxException::new(
                                ErrorCode::RuntimeError,
                                "Writer task panicked during execution",
                            );
                            writer_logger.error(&writer_thread_name, "WriterRunner", err.message());
                            writer_comm.mark_failure(Some(err));
                            writer_channel.interrupt();
                        }
                    }

                    writer_rem.fetch_sub(1, Ordering::AcqRel);
                    let _ = writer_tx.send(task_id);
                })
                .map_err(|e| {
                    AddaxException::with_cause(
                        ErrorCode::RuntimeError,
                        format!("Failed to spawn writer thread for task {task_id}"),
                        e,
                    )
                })?
        };

        // 2. Spawn Reader SECOND.
        let mut writer_handle = Some(writer_handle);
        let reader_handle = {
            let mut reader_task = reader_task;
            let reader_param = task_config.reader_parameter.clone();
            let reader_channel = Arc::clone(&channel);
            let reader_comm = Arc::clone(&task_comm);
            let reader_rem = Arc::clone(&remaining_workers);
            let reader_tx = event_tx;
            let reader_logger = self.logger.clone();
            let reader_thread_name = format!("reader-{tg_id}-{task_id}");

            thread::Builder::new()
                .name(reader_thread_name.clone())
                .spawn(move || {
                    let mut sender: Box<dyn RecordSender> = match pipeline {
                        Some(p) => Box::new(BufferedRecordTransformerExchanger::new(
                            Arc::clone(&reader_channel),
                            Arc::clone(&reader_collector),
                            p,
                        )),
                        None => Box::new(BufferedRecordExchanger::new(
                            Arc::clone(&reader_channel),
                            Arc::clone(&reader_collector),
                        )),
                    };

                    let run_res = catch_unwind(AssertUnwindSafe(|| -> RuntimeResult<()> {
                        reader_task.init(&reader_param, Arc::clone(&reader_collector))?;
                        reader_task.prepare()?;
                        reader_task.start_read(sender.as_mut())?;
                        sender.terminate()?;
                        reader_task.post()?;
                        Ok(())
                    }));

                    let destroy_res = catch_unwind(AssertUnwindSafe(|| reader_task.destroy()));

                    match run_res {
                        Ok(Ok(())) => {
                            if let Ok(Err(e)) = destroy_res {
                                reader_logger.error(
                                    &reader_thread_name,
                                    "ReaderRunner",
                                    &format!("Reader destroy error: {e}"),
                                );
                            }
                        }
                        Ok(Err(err)) => {
                            reader_logger.error(
                                &reader_thread_name,
                                "ReaderRunner",
                                &format!("Reader runner Received Exceptions:\n{err}"),
                            );
                            reader_comm.mark_failure(Some(err));
                            reader_channel.interrupt();
                        }
                        Err(_) => {
                            let err = AddaxException::new(
                                ErrorCode::RuntimeError,
                                "Reader task panicked during execution",
                            );
                            reader_logger.error(&reader_thread_name, "ReaderRunner", err.message());
                            reader_comm.mark_failure(Some(err));
                            reader_channel.interrupt();
                        }
                    }

                    reader_rem.fetch_sub(1, Ordering::AcqRel);
                    let _ = reader_tx.send(task_id);
                })
                .map_err(|e| {
                    channel.interrupt();
                    if let Some(wh) = writer_handle.take() {
                        let _ = wh.join();
                    }
                    AddaxException::with_cause(
                        ErrorCode::RuntimeError,
                        format!("Failed to spawn reader thread for task {task_id}"),
                        e,
                    )
                })?
        };

        Ok(ActiveAttempt {
            task_config,
            attempt_count,
            channel,
            task_comm,
            support_fail_over,
            remaining_workers,
            writer_handle,
            reader_handle: Some(reader_handle),
            error_count_released: false,
        })
    }

    fn publish_group_comm(
        &self,
        tg_id: usize,
        task_comms: &HashMap<usize, Arc<Communication>>,
        failure: Option<&AddaxException>,
    ) {
        let agg = Communication::new_aggregate();
        for comm in task_comms.values() {
            agg.merge_from(comm);
        }
        if let Some(err) = failure {
            agg.mark_failure(Some(err.clone()));
        }
        agg.set_timestamp(current_time_millis());

        let mut guard = self
            .tg_comms
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(tg_id, agg);
    }

    fn notify_scheduler(&self) {
        let (lock, cvar) = &*self.scheduler_signal;
        let mut notified = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *notified = true;
        cvar.notify_all();
    }
}

fn shutdown_all(active: &mut Vec<ActiveAttempt>) {
    for attempt in active.iter() {
        attempt.channel.interrupt();
    }
    for attempt in active.iter_mut() {
        attempt.interrupt_and_join();
    }
    active.clear();
}
