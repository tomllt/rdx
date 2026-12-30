#![forbid(unsafe_code)]
//! Pure-Rust port of Addax Google BigQuery plugins (`bigqueryreader` and `bigquerywriter`)
//! communicating with the BigQuery REST API v2 over pure-Rust `rustls` TLS.

pub mod bq_client;
pub mod bq_reader;
pub mod bq_writer;

pub use bq_client::{
    BigQueryCell, BigQueryClient, BigQueryConfig, BigQueryDatasetReference, BigQueryErrorProto,
    BigQueryFieldSchema, BigQueryInsertAllRequest, BigQueryInsertAllResponse, BigQueryInsertError,
    BigQueryInsertRow, BigQueryJobReference, BigQueryQueryRequest, BigQueryQueryResponse,
    BigQueryRow, BigQueryTableSchema, DEFAULT_BIGQUERY_ENDPOINT, DEFAULT_TIMEOUT_MS,
};
pub use bq_reader::{BigQueryReaderJob, BigQueryReaderTask, bq_cell_to_column};
pub use bq_writer::{BigQueryWriterJob, BigQueryWriterTask, WriteDisposition, column_to_bq_json};
pub use rdx_storage::{NoopLogger, RecordEmitter, RecordStream, StorageLogger, split_configs};

use rdx_config::{ConfigError, Configuration, ErrorCode as ConfigErrorCode};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{AddaxError as ElementError, ErrorCode as ElementErrorCode};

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

/// Reads the first non-blank string value found across `keys` in `config`.
pub(crate) fn get_first_non_blank(
    config: &Configuration,
    keys: &[&str],
) -> Result<Option<String>, AddaxException> {
    for &key in keys {
        if let Some(raw) = config.get_string(key).map_err(config_err_to_addax)? {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return Ok(Some(trimmed.to_owned()));
            }
        }
    }
    Ok(None)
}

/// Reads a positive `u64` parameter from `config`, returning `default` if absent.
pub(crate) fn parse_positive_u64(
    config: &Configuration,
    key: &str,
    default: u64,
) -> Result<u64, AddaxException> {
    let Some(raw) = config.get_long(key).map_err(config_err_to_addax)? else {
        return Ok(default);
    };
    if raw <= 0 {
        return Err(AddaxException::illegal_config_value(key, raw));
    }
    u64::try_from(raw).map_err(|_| AddaxException::illegal_config_value(key, raw))
}

/// Reads a positive `usize` parameter from `config`, returning `default` if absent.
pub(crate) fn parse_positive_usize(
    config: &Configuration,
    key: &str,
    default: usize,
) -> Result<usize, AddaxException> {
    let Some(raw) = config.get_long(key).map_err(config_err_to_addax)? else {
        return Ok(default);
    };
    if raw <= 0 {
        return Err(AddaxException::illegal_config_value(key, raw));
    }
    usize::try_from(raw).map_err(|_| AddaxException::illegal_config_value(key, raw))
}
