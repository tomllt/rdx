//! Pure-Rust port of Addax's runtime execution layer (`Engine`, `JobContainer`,
//! `StandAloneScheduler`, `TaskGroupContainer`, `MemoryChannel`, `BufferedRecordExchanger`,
//! `BufferedRecordTransformerExchanger`, `JobAssignUtil`, `ErrorRecordChecker`,
//! `Communication`, plugin SPI, and Addax-compatible logging).

#![forbid(unsafe_code)]

pub mod channel;
pub mod communication;
pub mod engine;
pub mod error_limit;
pub mod exchanger;
pub mod job_assign;
pub mod job_container;
pub mod logger;
pub mod scheduler;
pub mod spi;
pub mod taskgroup;

use rdx_core_types::{AddaxException, ErrorCode};

pub use channel::{
    ChannelConfig, DEFAULT_BUFFER_SIZE, DEFAULT_CHANNEL_BYTE_CAPACITY, DEFAULT_CHANNEL_CAPACITY,
    DEFAULT_FLOW_CONTROL_INTERVAL_MS, MemoryChannel,
};
pub use communication::{
    BYTE_SPEED, Communication, PERCENTAGE, READ_FAILED_BYTES, READ_FAILED_RECORDS,
    READ_SUCCEED_BYTES, READ_SUCCEED_RECORDS, RECORD_SPEED, STAGE, TOTAL_ERROR_BYTES,
    TOTAL_ERROR_RECORDS, TOTAL_READ_BYTES, TOTAL_READ_RECORDS, TRANSFORMER_FAILED_RECORDS,
    TRANSFORMER_FILTER_RECORDS, TRANSFORMER_SUCCEED_RECORDS, TRANSFORMER_USED_TIME,
    WAIT_READER_TIME, WAIT_WRITER_TIME, WRITE_FAILED_BYTES, WRITE_FAILED_RECORDS,
    WRITE_RECEIVED_BYTES, WRITE_RECEIVED_RECORDS, WRITE_SUCCEED_BYTES, WRITE_SUCCEED_RECORDS,
    current_time_millis,
};
pub use engine::{DEFAULT_ADDAX_VERSION, Engine};
pub use error_limit::ErrorRecordChecker;
pub use exchanger::{BufferedRecordExchanger, BufferedRecordTransformerExchanger};
pub use job_assign::{JobAssignUtil, LOAD_BALANCE_RESOURCE_MARK, TaskConfig, TaskGroupConfig};
pub use job_container::{DEFAULT_CHANNELS_PER_TASK_GROUP, JobContainer, JobReport};
pub use logger::{
    LogLevel, LogSink, RuntimeLogger, SummaryStats, current_thread_name, format_banner,
    format_stats_line, format_summary_table, format_timestamp_local, format_unit_time,
};
pub use scheduler::{
    DEFAULT_JOB_REPORT_INTERVAL_MS, DEFAULT_JOB_SLEEP_INTERVAL_MS, StandAloneScheduler,
};
pub use spi::{
    DEFAULT_MAX_DIRTY_NUMBER, JobPluginCollector, PluginContext, PluginFactory, PluginRegistry,
    ReaderFactory, ReaderJob, ReaderTask, RecordReceiver, RecordSender, StdoutPluginCollector,
    TaskPluginCollector, WriterFactory, WriterJob, WriterTask,
};
pub use taskgroup::{
    DEFAULT_MAX_RETRY_TIMES, DEFAULT_MAX_WAIT_MS, DEFAULT_RETRY_INTERVAL_MS,
    DEFAULT_TG_REPORT_INTERVAL_MS, DEFAULT_TG_SLEEP_INTERVAL_MS, SchedulerSignal, TaskGroupCommMap,
    TaskGroupContainer, TaskGroupContext,
};

/// Standard result type for `rdx-runtime` operations.
pub type RuntimeResult<T> = Result<T, AddaxException>;

/// Converts an [`rdx_config::ConfigError`] into an [`AddaxException`] preserving its [`ErrorCode`].
#[must_use]
pub fn from_config_error(err: rdx_config::ConfigError) -> AddaxException {
    let code = ErrorCode::from_code(err.code().code()).unwrap_or(ErrorCode::RuntimeError);
    AddaxException::new(code, err.message())
}

/// Converts an [`rdx_element::AddaxError`] into an [`AddaxException`] preserving its [`ErrorCode`].
#[must_use]
pub fn from_element_error(err: rdx_element::AddaxError) -> AddaxException {
    let code = ErrorCode::from_code(err.code().code()).unwrap_or(ErrorCode::RuntimeError);
    AddaxException::new(code, err.message())
}
