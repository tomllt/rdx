//! Decoupled runtime callback traits (`StorageLogger`, `RecordEmitter`, `RecordStream`)
//! and shared helper utilities for `rdx-storage`.

use encoding_rs::Encoding;
use rdx_compress_gen::ErrorKind as CompressErrorKind;
use rdx_config::{ConfigError, Configuration, ErrorCode as ConfigErrorCode};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{AddaxError as ElementError, DefaultRecord, ErrorCode as ElementErrorCode};

/// Lightweight logging callback decoupled from any concrete logging framework.
pub trait StorageLogger {
    /// Emits an informational log message under the given Addax logger name.
    fn info(&self, logger: &str, msg: &str);
    /// Emits a warning log message under the given Addax logger name.
    fn warn(&self, logger: &str, msg: &str);
    /// Emits an error log message under the given Addax logger name.
    fn error(&self, logger: &str, msg: &str);
}

/// No-op [`StorageLogger`] implementation that silently discards all log messages.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopLogger;

impl StorageLogger for NoopLogger {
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

    /// Reports a dirty record that could not be serialized by the writer.
    fn dirty(&mut self, record: DefaultRecord, msg: &str);
}

/// Clones `base` into `count` independent [`Configuration`] slices.
#[must_use]
pub fn split_configs(base: &Configuration, count: usize) -> Vec<Configuration> {
    (0..count).map(|_| base.clone()).collect()
}

/// Maps a [`ConfigError`] from `rdx-config` into [`AddaxException`].
#[must_use]
pub(crate) fn config_err_to_addax(err: ConfigError) -> AddaxException {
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
pub(crate) fn element_err_to_addax(err: ElementError) -> AddaxException {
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

/// Maps a compression error from `rdx-compress-gen` into [`AddaxException`].
#[must_use]
pub(crate) fn compress_err_to_addax(err: rdx_compress_gen::Error) -> AddaxException {
    let code = match err.kind() {
        CompressErrorKind::ConfigError | CompressErrorKind::UnsupportedCodec => {
            ErrorCode::ConfigError
        }
        CompressErrorKind::IllegalValue => ErrorCode::IllegalValue,
        CompressErrorKind::IoError | CompressErrorKind::CorruptStream => ErrorCode::IoError,
    };
    AddaxException::new(code, err.to_string())
}

/// Resolves a character encoding label via `encoding_rs`, returning `ErrorCode::NotSupportType`
/// if the encoding is unknown.
pub(crate) fn resolve_encoding(name: &str) -> Result<&'static Encoding, AddaxException> {
    let trimmed = name.trim();
    if let Some(enc) = Encoding::for_label(trimmed.as_bytes()) {
        return Ok(enc);
    }
    if trimmed.eq_ignore_ascii_case("US-ASCII") || trimmed.eq_ignore_ascii_case("ASCII") {
        return Ok(encoding_rs::WINDOWS_1252);
    }
    Err(AddaxException::new(
        ErrorCode::NotSupportType,
        format!("The encoding [{trimmed}] is unsupported yet."),
    ))
}
