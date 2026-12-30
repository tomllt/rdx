#![forbid(unsafe_code)]
//! Pure-Rust Delta Lake reader & writer (`deltalakereader`, `deltalakewriter`)
//! writing real on-disk `_delta_log/<20-digit-version>.json` NDJSON commits
//! and real `.parquet` data files via `rdx_hdfs::parquet_codec`.

pub mod delta_log;
pub mod delta_reader;
pub mod delta_writer;

pub use delta_log::{DeltaAdd, DeltaMetaData, DeltaProtocol, DeltaRemove, DeltaSnapshot};
pub use delta_reader::{DeltaLakeReaderJob, DeltaLakeReaderTask};
pub use delta_writer::{DeltaLakeWriterJob, DeltaLakeWriterTask};
pub use rdx_storage::{NoopLogger, RecordEmitter, RecordStream, StorageLogger, split_configs};

use rdx_config::{ConfigError, Configuration, ErrorCode as ConfigErrorCode};
use rdx_core_types::{AddaxException, ErrorCode};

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

pub(crate) fn extract_string_list(
    config: &Configuration,
    key: &str,
) -> Result<Vec<String>, AddaxException> {
    let Some(val) = config.get(key).map_err(config_err_to_addax)? else {
        return Ok(Vec::new());
    };
    match val {
        serde_json::Value::String(s) => {
            let t = s.trim();
            if t.is_empty() {
                Ok(Vec::new())
            } else {
                Ok(vec![t.to_owned()])
            }
        }
        serde_json::Value::Array(arr) => Ok(arr
            .iter()
            .filter_map(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect()),
        _ => Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!("parameter '{key}' must be a string or array of strings"),
        )),
    }
}
