//! Decoupled runtime callback traits (`DriverLogger`, `NoopLogger`, `RecordEmitter`,
//! `RecordStream`) and error conversion helpers for `rdx-rdbms-drivers`.

use rdx_config::{ConfigError, Configuration, ErrorCode as ConfigErrorCode};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{AddaxError as ElementError, DefaultRecord, ErrorCode as ElementErrorCode};

/// Lightweight logging callback decoupled from any concrete logging framework.
pub trait DriverLogger {
    /// Emits an informational log message under the given Addax logger name.
    fn info(&self, logger: &str, msg: &str);
    /// Emits a warning log message under the given Addax logger name.
    fn warn(&self, logger: &str, msg: &str);
    /// Emits an error log message under the given Addax logger name.
    fn error(&self, logger: &str, msg: &str);
}

/// No-op [`DriverLogger`] implementation that silently discards all log messages.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopLogger;

impl DriverLogger for NoopLogger {
    fn info(&self, _logger: &str, _msg: &str) {}
    fn warn(&self, _logger: &str, _msg: &str) {}
    fn error(&self, _logger: &str, _msg: &str) {}
}

/// Reader-side sink for emitting parsed [`DefaultRecord`]s and collecting dirty records.
pub trait RecordEmitter {
    /// Emits a successfully parsed record downstream.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on fatal transport or shutdown errors.
    fn send(&mut self, record: DefaultRecord) -> Result<(), AddaxException>;

    /// Reports a dirty record that failed parsing or type conversion without aborting the task.
    fn dirty(&mut self, record: Option<DefaultRecord>, msg: &str);
}

/// Writer-side pull stream yielding [`DefaultRecord`]s and collecting dirty records.
pub trait RecordStream {
    /// Pulls the next record from upstream, returning `Ok(None)` at end-of-stream.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on fatal transport or shutdown errors.
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException>;

    /// Reports a dirty record that could not be serialized or written by the driver.
    fn dirty(&mut self, record: DefaultRecord, msg: &str);
}

/// Clones `base` into `count` independent [`Configuration`] slices (at least 1).
#[must_use]
pub fn split_configs(base: &Configuration, count: usize) -> Vec<Configuration> {
    let slices = count.max(1);
    (0..slices).map(|_| base.clone()).collect()
}

/// Maps a [`ConfigError`] from `rdx-config` into [`AddaxException`].
#[must_use]
pub fn config_err_to_addax(err: ConfigError) -> AddaxException {
    let code = match err.code() {
        ConfigErrorCode::RequiredValue => ErrorCode::RequiredValue,
        ConfigErrorCode::IllegalValue => ErrorCode::IllegalValue,
        ConfigErrorCode::ConfigError => ErrorCode::ConfigError,
        ConfigErrorCode::PermissionError => ErrorCode::PermissionError,
        ConfigErrorCode::ConnectError => ErrorCode::ConnectError,
        ConfigErrorCode::LoginError => ErrorCode::LoginError,
        ConfigErrorCode::ConvertNotSupport => ErrorCode::ConvertNotSupport,
        ConfigErrorCode::NotSupportType => ErrorCode::NotSupportType,
        ConfigErrorCode::ConvertOverFlow => ErrorCode::ConvertOverFlow,
        ConfigErrorCode::EncodingError => ErrorCode::EncodingError,
        ConfigErrorCode::ExecuteFail => ErrorCode::ExecuteFail,
        ConfigErrorCode::IoError => ErrorCode::IoError,
        ConfigErrorCode::RuntimeError => ErrorCode::RuntimeError,
        ConfigErrorCode::ShutDownTask => ErrorCode::ShutDownTask,
        ConfigErrorCode::WaitTimeExceed => ErrorCode::WaitTimeExceed,
        ConfigErrorCode::TaskHungExpired => ErrorCode::TaskHungExpired,
        ConfigErrorCode::PluginInstallError => ErrorCode::PluginInstallError,
        ConfigErrorCode::PluginInitError => ErrorCode::PluginInitError,
        ConfigErrorCode::OverLimitError => ErrorCode::OverLimitError,
    };
    AddaxException::new(code, err.message())
}

/// Maps an [`ElementError`] from `rdx-element` into [`AddaxException`].
#[must_use]
pub fn element_err_to_addax(err: ElementError) -> AddaxException {
    let code = match err.code() {
        ElementErrorCode::RequiredValue => ErrorCode::RequiredValue,
        ElementErrorCode::IllegalValue => ErrorCode::IllegalValue,
        ElementErrorCode::ConfigError => ErrorCode::ConfigError,
        ElementErrorCode::PermissionError => ErrorCode::PermissionError,
        ElementErrorCode::ConnectError => ErrorCode::ConnectError,
        ElementErrorCode::LoginError => ErrorCode::LoginError,
        ElementErrorCode::ConvertNotSupport => ErrorCode::ConvertNotSupport,
        ElementErrorCode::NotSupportType => ErrorCode::NotSupportType,
        ElementErrorCode::ConvertOverFlow => ErrorCode::ConvertOverFlow,
        ElementErrorCode::EncodingError => ErrorCode::EncodingError,
        ElementErrorCode::ExecuteFail => ErrorCode::ExecuteFail,
        ElementErrorCode::IoError => ErrorCode::IoError,
        ElementErrorCode::RuntimeError => ErrorCode::RuntimeError,
        ElementErrorCode::ShutDownTask => ErrorCode::ShutDownTask,
        ElementErrorCode::WaitTimeExceed => ErrorCode::WaitTimeExceed,
        ElementErrorCode::TaskHungExpired => ErrorCode::TaskHungExpired,
        ElementErrorCode::PluginInstallError => ErrorCode::PluginInstallError,
        ElementErrorCode::PluginInitError => ErrorCode::PluginInitError,
        ElementErrorCode::OverLimitError => ErrorCode::OverLimitError,
    };
    AddaxException::new(code, err.message())
}
