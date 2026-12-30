#![forbid(unsafe_code)]
//! Pure-Rust Apache Iceberg v2 reader & writer (`icebergreader`, `icebergwriter`)
//! supporting real on-disk Hadoop catalog tables (`metadata/version-hint.text`,
//! `metadata/v<N>.metadata.json`, `metadata/snap-*.json`, `data/*.parquet`)
//! and optional Iceberg REST Catalog HTTP lookup.

pub mod iceberg_meta;
pub mod iceberg_reader;
pub mod iceberg_writer;

pub use iceberg_meta::{IcebergSnapshot, IcebergTableMetadata, resolve_table_root};
pub use iceberg_reader::{IcebergReaderJob, IcebergReaderTask};
pub use iceberg_writer::{IcebergWriterJob, IcebergWriterTask};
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
