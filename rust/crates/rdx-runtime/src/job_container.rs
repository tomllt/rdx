//! Job-level execution lifecycle container mirroring
//! `com.wgzhao.addax.core.job.JobContainer`.

use std::sync::{Arc, Mutex};

use rdx_config::Configuration;
use rdx_core_types::core_constant::{
    CORE_CONTAINER_TASK_GROUP_CHANNEL, CORE_TRANSPORT_CHANNEL_SPEED_BYTE,
    CORE_TRANSPORT_CHANNEL_SPEED_RECORD, JOB_CONTENT_READER_NAME, JOB_CONTENT_READER_PARAMETER,
    JOB_CONTENT_TRANSFORMER, JOB_CONTENT_WRITER_NAME, JOB_CONTENT_WRITER_PARAMETER,
    JOB_SETTING_DRY_RUN, JOB_SETTING_SPEED_BYTE, JOB_SETTING_SPEED_CHANNEL,
    JOB_SETTING_SPEED_RECORD,
};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::TransformerConfig;

use crate::communication::{Communication, current_time_millis};
use crate::error_limit::ErrorRecordChecker;
use crate::job_assign::{JobAssignUtil, TaskConfig};
use crate::logger::{
    RuntimeLogger, SummaryStats, current_thread_name, format_stats_line, format_summary_table,
};
use crate::scheduler::StandAloneScheduler;
use crate::spi::{JobPluginCollector, PluginContext, PluginRegistry, ReaderJob, WriterJob};
use crate::{RuntimeResult, from_config_error};

/// Default channels per task group (`conf/core.json`: `5`).
pub const DEFAULT_CHANNELS_PER_TASK_GROUP: usize = 5;

struct LifecycleRun<'a> {
    thread_name: &'a str,
    start_timestamp_ms: i64,
    is_dry_run: bool,
    reader_name: &'a str,
    writer_name: &'a str,
    reader_job: &'a mut dyn ReaderJob,
    writer_job: &'a mut dyn WriterJob,
    reader_ctx: &'a PluginContext,
    writer_ctx: &'a PluginContext,
    final_comm_holder: &'a Arc<Mutex<Communication>>,
}

/// Final execution report returned by [`JobContainer::start`] and [`crate::Engine::start`].
#[derive(Debug, Clone)]
pub struct JobReport {
    /// Final aggregated job-level [`Communication`].
    pub communication: Communication,
    /// Structured summary statistics matching Addax's end-of-job summary table.
    pub summary: SummaryStats,
}

/// Orchestrates the full Addax job lifecycle:
/// `validate -> init (R->W) -> [dryRun: pre_check -> destroy] | [prepare (R->W) -> split (R->W, 1:1) -> schedule -> post (W->R) -> destroy (W->R) -> log_statistics]`.
pub struct JobContainer {
    config: Configuration,
    registry: PluginRegistry,
    logger: RuntimeLogger,
}

impl JobContainer {
    /// Creates a new [`JobContainer`].
    #[must_use]
    pub const fn new(
        config: Configuration,
        registry: PluginRegistry,
        logger: RuntimeLogger,
    ) -> Self {
        Self {
            config,
            registry,
            logger,
        }
    }

    /// Runs the complete job lifecycle and returns a [`JobReport`].
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on plugin validation, config, split mismatch,
    /// error-limit breach, or task execution failure.
    pub fn start(&self) -> RuntimeResult<JobReport> {
        let thread_name = current_thread_name();
        let start_timestamp_ms = current_time_millis();

        self.logger.info(
            &thread_name,
            "JobContainer",
            "The jobContainer begins to process the job.",
        );

        let is_dry_run = self
            .config
            .get_bool_or(JOB_SETTING_DRY_RUN, false)
            .map_err(from_config_error)?;

        let reader_name = self.required_plugin_name(JOB_CONTENT_READER_NAME)?;
        let writer_name = self.required_plugin_name(JOB_CONTENT_WRITER_NAME)?;

        self.validate_plugins(&reader_name, &writer_name, &thread_name)?;

        let job_id = self
            .config
            .get_long_or("core.container.job.id", 0)
            .unwrap_or(0);
        let job_thread_name = format!("job-{job_id}");

        let reader_param = self
            .config
            .get_configuration(JOB_CONTENT_READER_PARAMETER)
            .map_err(from_config_error)?
            .unwrap_or_else(Configuration::new_default);
        let writer_param = self
            .config
            .get_configuration(JOB_CONTENT_WRITER_PARAMETER)
            .map_err(from_config_error)?
            .unwrap_or_else(Configuration::new_default);

        let job_exec = || -> RuntimeResult<JobReport> {
            let job_thread = current_thread_name();
            let mut reader_job = self.registry.create_reader_job(&reader_name)?;
            let mut writer_job = self.registry.create_writer_job(&writer_name)?;

            let final_comm_holder: Arc<Mutex<Communication>> =
                Arc::new(Mutex::new(Communication::new_aggregate()));
            let msg_holder = Arc::clone(&final_comm_holder);
            let job_collector = JobPluginCollector::from_fn(move || {
                msg_holder
                    .lock()
                    .map_or_else(|e| e.into_inner().messages(), |g| g.messages())
            });

            let reader_ctx = PluginContext {
                plugin_job_conf: reader_param.clone(),
                peer_plugin_job_conf: writer_param.clone(),
                peer_plugin_name: None,
                job_plugin_collector: job_collector.clone(),
            };
            let writer_ctx = PluginContext {
                plugin_job_conf: writer_param,
                peer_plugin_job_conf: reader_param,
                peer_plugin_name: Some(reader_name.clone()),
                job_plugin_collector: job_collector,
            };

            let mut run = LifecycleRun {
                thread_name: &job_thread,
                start_timestamp_ms,
                is_dry_run,
                reader_name: &reader_name,
                writer_name: &writer_name,
                reader_job: reader_job.as_mut(),
                writer_job: writer_job.as_mut(),
                reader_ctx: &reader_ctx,
                writer_ctx: &writer_ctx,
                final_comm_holder: &final_comm_holder,
            };
            let lifecycle_res = self.run_lifecycle(&mut run);

            // Always execute destroy (Writer -> Reader), even if an earlier phase failed.
            if let Err(err) = writer_job.destroy() {
                self.logger.error(
                    &job_thread,
                    "JobContainer",
                    &format!("The Writer.Job [{writer_name}] destroy failed: {err}"),
                );
            }
            if let Err(err) = reader_job.destroy() {
                self.logger.error(
                    &job_thread,
                    "JobContainer",
                    &format!("The Reader.Job [{reader_name}] destroy failed: {err}"),
                );
            }

            lifecycle_res
        };

        std::thread::scope(|s| {
            let handle = std::thread::Builder::new()
                .name(job_thread_name.clone())
                .spawn_scoped(s, job_exec)
                .map_err(|e| {
                    AddaxException::with_cause(
                        ErrorCode::RuntimeError,
                        format!("Failed to spawn {job_thread_name} thread"),
                        e,
                    )
                })?;
            handle.join().unwrap_or_else(|_| {
                Err(AddaxException::new(
                    ErrorCode::RuntimeError,
                    format!("Job thread {job_thread_name} panicked"),
                ))
            })
        })
    }

    fn required_plugin_name(&self, key: &str) -> RuntimeResult<String> {
        self.config
            .get_string(key)
            .map_err(from_config_error)?
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                AddaxException::new(
                    ErrorCode::RequiredValue,
                    format!("The configuration item '{key}' is required"),
                )
            })
    }

    fn validate_plugins(
        &self,
        reader_name: &str,
        writer_name: &str,
        thread_name: &str,
    ) -> RuntimeResult<()> {
        self.logger.info(
            thread_name,
            "JobContainer",
            "The jobContainer begins to validate the plugins ...",
        );
        if !self.registry.has_reader(reader_name) {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                format!("The plugin '{reader_name}' has not installed yet"),
            ));
        }
        if !self.registry.has_writer(writer_name) {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                format!("The plugin '{writer_name}' has not installed yet"),
            ));
        }

        if let Ok(tx_list) = self
            .config
            .get_list_configuration("job.content.transformer")
            && !tx_list.is_empty()
        {
            for (idx, tx) in tx_list.iter().enumerate() {
                let name = tx.get_string("name").ok().flatten().unwrap_or_default();
                let is_native = matches!(
                    name.as_str(),
                    "dx_substr"
                        | "dx_pad"
                        | "dx_replace"
                        | "dx_filter"
                        | "dx_map"
                        | "dx_null_to_default"
                        | "dx_groovy"
                );
                self.logger.info(
                    thread_name,
                    "TransformerUtil",
                    &format!(
                        " {} of transformer validated. name={name}, isNative={is_native}",
                        idx + 1
                    ),
                );
            }
            self.logger.info(
                thread_name,
                "TransformerUtil",
                &format!("Validated {} transformer configuration(s).", tx_list.len()),
            );
        }
        Ok(())
    }

    fn run_lifecycle(&self, run: &mut LifecycleRun<'_>) -> RuntimeResult<JobReport> {
        let thread_name = run.thread_name;
        let start_timestamp_ms = run.start_timestamp_ms;
        let is_dry_run = run.is_dry_run;
        let reader_name = run.reader_name;
        let writer_name = run.writer_name;
        let reader_ctx = run.reader_ctx;
        let writer_ctx = run.writer_ctx;
        let final_comm_holder = run.final_comm_holder;

        // 1. init (Reader -> Writer)
        run.reader_job.init(reader_ctx)?;
        run.writer_job.init(writer_ctx)?;

        // Dry-run path: init -> pre_check (R->W) -> destroy (handled by caller), skip stats.
        if is_dry_run {
            run.reader_job.pre_check(reader_ctx)?;
            run.writer_job.pre_check(writer_ctx)?;
            let end_timestamp_ms = current_time_millis();
            let comm = Communication::new_aggregate();
            let summary = build_summary_stats(
                &comm,
                start_timestamp_ms,
                end_timestamp_ms,
                start_timestamp_ms,
                end_timestamp_ms,
            );
            return Ok(JobReport {
                communication: comm,
                summary,
            });
        }

        // 2. prepare (Reader -> Writer)
        self.logger.info(
            thread_name,
            "JobContainer",
            &format!("The Reader.Job [{reader_name}] perform prepare work ."),
        );
        run.reader_job.prepare(reader_ctx)?;

        self.logger.info(
            thread_name,
            "JobContainer",
            &format!("The Writer.Job [{writer_name}] perform prepare work ."),
        );
        run.writer_job.prepare(writer_ctx)?;

        // 3. split (channel calculation -> Reader::split -> Writer::split -> 1:1 pairing)
        let need_channel = self.adjust_channel_number()?;
        self.logger.info(
            thread_name,
            "JobContainer",
            &format!("Job set Channel-Number to {need_channel} channel(s)."),
        );

        let reader_splits = run.reader_job.split(need_channel)?;
        if reader_splits.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                "The number of tasks divided by the reader's job cannot be less than or equal to zero",
            ));
        }
        self.logger.info(
            thread_name,
            "JobContainer",
            &format!(
                "The Reader.Job [{reader_name}] is divided into [{}] task(s).",
                reader_splits.len()
            ),
        );

        let writer_splits = run.writer_job.split(reader_splits.len())?;
        if writer_splits.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                "The number of tasks divided by the writer's job cannot be less than or equal to zero",
            ));
        }
        if reader_splits.len() != writer_splits.len() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!(
                    "Number of reader tasks ({}) does not match writer tasks ({})",
                    reader_splits.len(),
                    writer_splits.len()
                ),
            ));
        }
        self.logger.info(
            thread_name,
            "JobContainer",
            &format!(
                "The Writer.Job [{writer_name}] is divided into [{}] task(s).",
                writer_splits.len()
            ),
        );

        let transformers = self.parse_transformers()?;
        let tasks: Vec<TaskConfig> = reader_splits
            .into_iter()
            .zip(writer_splits)
            .enumerate()
            .map(
                |(task_id, (reader_parameter, writer_parameter))| TaskConfig {
                    task_id,
                    reader_name: reader_name.to_owned(),
                    reader_parameter,
                    writer_name: writer_name.to_owned(),
                    writer_parameter,
                    transformers: transformers.clone(),
                },
            )
            .collect();

        // 4. schedule
        let actual_channel = need_channel.min(tasks.len()).max(1);
        let channels_per_tg = usize::try_from(
            self.config
                .get_int_or(
                    CORE_CONTAINER_TASK_GROUP_CHANNEL,
                    i32::try_from(DEFAULT_CHANNELS_PER_TASK_GROUP).unwrap_or(5),
                )
                .map_err(from_config_error)?
                .max(1),
        )
        .unwrap_or(DEFAULT_CHANNELS_PER_TASK_GROUP);

        let tg_configs =
            JobAssignUtil::assign_fairly(&self.config, &tasks, actual_channel, channels_per_tg)?;

        self.logger.info(
            thread_name,
            "JobContainer",
            &format!(
                "The Scheduler launches [{}] taskGroup(s).",
                tg_configs.len()
            ),
        );

        let error_checker = ErrorRecordChecker::from_config(&self.config)?;
        let scheduler = StandAloneScheduler::new(
            self.config.clone(),
            self.registry.clone(),
            error_checker,
            tasks.len(),
            self.logger.clone(),
        );

        let transfer_start_ms = current_time_millis();
        scheduler.schedule(tg_configs)?;
        let transfer_end_ms = current_time_millis();

        let final_comm = scheduler.collect_job_communication();
        error_checker.check_limit(&final_comm)?;

        // Publish final communication so JobPluginCollector exposes task messages to Job::post.
        {
            let mut guard = final_comm_holder
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *guard = final_comm.clone();
        }

        // 5. post (Writer -> Reader)
        self.logger.info(
            thread_name,
            "JobContainer",
            &format!("The Writer.Job [{writer_name}] perform post work."),
        );
        run.writer_job.post(writer_ctx)?;

        self.logger.info(
            thread_name,
            "JobContainer",
            &format!("The Reader.Job [{reader_name}] perform post work."),
        );
        run.reader_job.post(reader_ctx)?;

        // 6. logStatistics
        let end_timestamp_ms = current_time_millis();
        let summary = build_summary_stats(
            &final_comm,
            start_timestamp_ms,
            end_timestamp_ms,
            transfer_start_ms,
            transfer_end_ms,
        );

        let zero_comm = Communication::new_aggregate();
        zero_comm.set_timestamp(transfer_start_ms);
        let report_comm =
            Communication::build_report_communication(&final_comm, &zero_comm, tasks.len());

        self.logger.info(
            thread_name,
            "StandAloneJobContainerCommunicator",
            &format_stats_line(&report_comm),
        );
        self.logger
            .info(thread_name, "JobContainer", &format_summary_table(&summary));

        Ok(JobReport {
            communication: final_comm,
            summary,
        })
    }

    /// Calculates the target channel count from global byte/record speed limits or explicit
    /// `job.setting.speed.channel`, mirroring `JobContainer.adjustChannelNumber()`.
    fn adjust_channel_number(&self) -> RuntimeResult<usize> {
        let global_byte_limit = self
            .config
            .get_long_or(JOB_SETTING_SPEED_BYTE, -1)
            .map_err(from_config_error)?;
        let global_record_limit = self
            .config
            .get_long_or(JOB_SETTING_SPEED_RECORD, -1)
            .map_err(from_config_error)?;

        let mut need_channel_by_byte: Option<usize> = None;
        if global_byte_limit > 0 {
            let channel_byte_limit = self
                .config
                .get_long_or(CORE_TRANSPORT_CHANNEL_SPEED_BYTE, -1)
                .map_err(from_config_error)?;
            if channel_byte_limit <= 0 {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    "Under the condition of total bps limit, the bps value of a single channel cannot be empty or non-positive",
                ));
            }
            let count = usize::try_from((global_byte_limit / channel_byte_limit).max(1))
                .unwrap_or(usize::MAX);
            need_channel_by_byte = Some(count);
        }

        let mut need_channel_by_record: Option<usize> = None;
        if global_record_limit > 0 {
            let channel_record_limit = self
                .config
                .get_long_or(CORE_TRANSPORT_CHANNEL_SPEED_RECORD, -1)
                .map_err(from_config_error)?;
            if channel_record_limit <= 0 {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    "Under the condition of total tps limit, the tps value of a single channel cannot be empty or non-positive",
                ));
            }
            let count = usize::try_from((global_record_limit / channel_record_limit).max(1))
                .unwrap_or(usize::MAX);
            need_channel_by_record = Some(count);
        }

        match (need_channel_by_byte, need_channel_by_record) {
            (Some(b), Some(r)) => Ok(b.min(r).max(1)),
            (Some(b), None) => Ok(b.max(1)),
            (None, Some(r)) => Ok(r.max(1)),
            (None, None) => {
                let explicit = self
                    .config
                    .get_int_or(JOB_SETTING_SPEED_CHANNEL, 1)
                    .map_err(from_config_error)?;
                Ok(usize::try_from(explicit.max(1)).unwrap_or(1))
            }
        }
    }

    fn parse_transformers(&self) -> RuntimeResult<Vec<TransformerConfig>> {
        let Some(raw) = self
            .config
            .get(JOB_CONTENT_TRANSFORMER)
            .map_err(from_config_error)?
        else {
            return Ok(Vec::new());
        };
        if raw.is_null() {
            return Ok(Vec::new());
        }
        serde_json::from_value::<Vec<TransformerConfig>>(raw.clone()).map_err(|e| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("Invalid transformer configuration: {e}"),
            )
        })
    }
}

fn build_summary_stats(
    comm: &Communication,
    start_timestamp_ms: i64,
    end_timestamp_ms: i64,
    transfer_start_ms: i64,
    transfer_end_ms: i64,
) -> SummaryStats {
    let total_costs_secs = end_timestamp_ms.saturating_sub(start_timestamp_ms) / 1000;
    let transfer_costs_secs = (transfer_end_ms.saturating_sub(transfer_start_ms) / 1000).max(1);
    let total_bytes = comm.read_succeed_bytes();
    let byte_speed_per_sec = total_bytes / transfer_costs_secs;
    let record_speed_per_sec = comm.read_succeed_records() / transfer_costs_secs;

    SummaryStats {
        start_timestamp_ms,
        end_timestamp_ms,
        total_costs_secs,
        total_bytes,
        byte_speed_per_sec,
        record_speed_per_sec,
        total_read_records: comm.total_read_records(),
        total_error_records: comm.total_error_records(),
        transformer_succeed_records: comm.transformer_succeed_records(),
        transformer_failed_records: comm.transformer_failed_records(),
        transformer_filter_records: comm.transformer_filter_records(),
    }
}
