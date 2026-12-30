//! Standalone task-group scheduler mirroring
//! `com.wgzhao.addax.core.job.scheduler.StandAloneScheduler`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use rdx_config::Configuration;
use rdx_core_types::core_constant::{
    CORE_CONTAINER_JOB_REPORT_INTERVAL, CORE_CONTAINER_JOB_SLEEP_INTERVAL,
};
use rdx_core_types::{AddaxException, ErrorCode, State};

use crate::communication::{Communication, current_time_millis};
use crate::error_limit::ErrorRecordChecker;
use crate::job_assign::TaskGroupConfig;
use crate::logger::{RuntimeLogger, current_thread_name, format_stats_line};
use crate::spi::PluginRegistry;
use crate::taskgroup::{SchedulerSignal, TaskGroupCommMap, TaskGroupContainer, TaskGroupContext};
use crate::{RuntimeResult, from_config_error};

/// Default job progress report interval in ms (`conf/core.json`: `10_000` ms).
pub const DEFAULT_JOB_REPORT_INTERVAL_MS: i64 = 10_000;
/// Default job scheduler sleep interval in ms (`conf/core.json`: `3_000` ms).
pub const DEFAULT_JOB_SLEEP_INTERVAL_MS: u64 = 3_000;

/// Launches all [`TaskGroupConfig`] threads, monitors aggregated job-level [`Communication`],
/// enforces [`ErrorRecordChecker`] limits live, and cascades cancellation on failure.
pub struct StandAloneScheduler {
    config: Configuration,
    registry: PluginRegistry,
    error_checker: ErrorRecordChecker,
    total_stage: usize,
    tg_comms: TaskGroupCommMap,
    logger: RuntimeLogger,
}

impl StandAloneScheduler {
    /// Creates a new [`StandAloneScheduler`].
    #[must_use]
    pub fn new(
        config: Configuration,
        registry: PluginRegistry,
        error_checker: ErrorRecordChecker,
        total_stage: usize,
        logger: RuntimeLogger,
    ) -> Self {
        Self {
            config,
            registry,
            error_checker,
            total_stage,
            tg_comms: Arc::new(Mutex::new(HashMap::new())),
            logger,
        }
    }

    /// Collects the aggregated job-level [`Communication`] across all registered task groups.
    #[must_use]
    pub fn collect_job_communication(&self) -> Communication {
        let agg = Communication::new_aggregate();
        let guard = self
            .tg_comms
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for comm in guard.values() {
            agg.merge_from(comm);
        }
        agg.set_timestamp(current_time_millis());
        agg
    }

    /// Schedules and monitors all `task_group_configs` until every group finishes or fails.
    ///
    /// # Errors
    ///
    /// Returns the first failure [`AddaxException`] (including [`ErrorCode::OverLimitError`]).
    pub fn schedule(&self, task_group_configs: Vec<TaskGroupConfig>) -> RuntimeResult<()> {
        if task_group_configs.is_empty() {
            return Ok(());
        }

        let thread_name = current_thread_name();
        let report_interval_ms = self
            .config
            .get_long_or(
                CORE_CONTAINER_JOB_REPORT_INTERVAL,
                DEFAULT_JOB_REPORT_INTERVAL_MS,
            )
            .map_err(from_config_error)?
            .max(1);
        let sleep_interval_ms = u64::try_from(
            self.config
                .get_long_or(
                    CORE_CONTAINER_JOB_SLEEP_INTERVAL,
                    i64::try_from(DEFAULT_JOB_SLEEP_INTERVAL_MS).unwrap_or(3_000),
                )
                .map_err(from_config_error)?
                .max(1),
        )
        .unwrap_or(DEFAULT_JOB_SLEEP_INTERVAL_MS);

        // Seed initial RUNNING Communication for each taskGroupId before launching threads.
        {
            let mut guard = self
                .tg_comms
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.clear();
            for tg in &task_group_configs {
                guard.insert(tg.task_group_id, Communication::new());
            }
        }

        let job_error_counter = Arc::new(AtomicI64::new(0));
        let cancel_flag = Arc::new(AtomicBool::new(false));
        let signal: SchedulerSignal = Arc::new((Mutex::new(false), Condvar::new()));

        let mut handles: Vec<JoinHandle<RuntimeResult<()>>> =
            Vec::with_capacity(task_group_configs.len());

        let base_ctx = TaskGroupContext {
            registry: self.registry.clone(),
            error_checker: self.error_checker,
            job_error_counter,
            cancel_flag: Arc::clone(&cancel_flag),
            tg_comms: Arc::clone(&self.tg_comms),
            scheduler_signal: Arc::clone(&signal),
            logger: self.logger.clone(),
        };

        for tg_cfg in task_group_configs {
            let tg_id = tg_cfg.task_group_id;
            let container = TaskGroupContainer::new(tg_cfg, base_ctx.clone());

            let handle = thread::Builder::new()
                .name(format!("taskGroup-{tg_id}"))
                .spawn(move || container.start())
                .map_err(|e| {
                    cancel_flag.store(true, Ordering::Release);
                    AddaxException::with_cause(
                        ErrorCode::RuntimeError,
                        format!("Failed to spawn taskGroup-{tg_id}"),
                        e,
                    )
                })?;
            handles.push(handle);
        }

        let mut last_report_ms = current_time_millis();
        let mut last_comm = Communication::new_aggregate();
        last_comm.set_timestamp(last_report_ms);

        let monitor_result: RuntimeResult<()> = loop {
            let now_comm = self.collect_job_communication();
            let now_ms = current_time_millis();

            if now_ms.saturating_sub(last_report_ms) > report_interval_ms {
                let report = Communication::build_report_communication(
                    &now_comm,
                    &last_comm,
                    self.total_stage,
                );
                self.logger.info(
                    &thread_name,
                    "StandAloneJobContainerCommunicator",
                    &format_stats_line(&report),
                );
                last_report_ms = now_ms;
                last_comm = now_comm.clone();
            }

            // Live error-limit checks (both record count and percentage).
            if let Err(err) = self.error_checker.check_record_limit_comm(&now_comm) {
                cancel_flag.store(true, Ordering::Release);
                break Err(err);
            }
            if let Err(err) = self.error_checker.check_percentage_limit(&now_comm) {
                cancel_flag.store(true, Ordering::Release);
                break Err(err);
            }

            match now_comm.state() {
                State::Succeeded => {
                    self.logger.info(
                        &thread_name,
                        "StandAloneScheduler",
                        "The scheduler has completed all tasks.",
                    );
                    break Ok(());
                }
                State::Failed => {
                    cancel_flag.store(true, Ordering::Release);
                    let err = now_comm.throwable().unwrap_or_else(|| {
                        AddaxException::new(
                            ErrorCode::RuntimeError,
                            "TaskGroup failed without error cause",
                        )
                    });
                    break Err(err);
                }
                State::Running => {}
            }

            // Wait for any TaskGroup completion signal or sleep_interval.
            let (lock, cvar) = &*signal;
            let guard = lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if *guard {
                let mut g = guard;
                *g = false;
            } else {
                let (mut after_wait, _) = cvar
                    .wait_timeout(guard, Duration::from_millis(sleep_interval_ms))
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                *after_wait = false;
            }
        };

        // Always join every TaskGroup thread so no background threads leak.
        let mut thread_err: Option<AddaxException> = None;
        for handle in handles {
            match handle.join() {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    if thread_err.is_none() {
                        thread_err = Some(e);
                    }
                }
                Err(_) => {
                    if thread_err.is_none() {
                        thread_err = Some(AddaxException::new(
                            ErrorCode::RuntimeError,
                            "TaskGroup thread panicked",
                        ));
                    }
                }
            }
        }

        monitor_result.and_then(|()| match thread_err {
            Some(err) => Err(err),
            None => Ok(()),
        })
    }
}
