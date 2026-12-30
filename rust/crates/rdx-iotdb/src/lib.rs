#![forbid(unsafe_code)]
//! Pure-Rust port of Addax Apache IoTDB plugins (`iotdbreader` and `iotdbwriter`)
//! communicating over the IoTDB REST API v2 (`reqwest` + `rustls-tls`).

pub mod iotdb_client;
pub mod iotdb_reader;
pub mod iotdb_writer;

pub use iotdb_client::{
    DEFAULT_IOTDB_REST_PORT, IotdbClient, IotdbConfig, IotdbDialect, IotdbQueryResult,
    IotdbTabletPayload, parse_datetime_ms, parse_split_interval_ms, resolve_endpoint,
};
pub use iotdb_reader::{IotdbReaderJob, IotdbReaderTask};
pub use iotdb_writer::{IotdbWriterJob, IotdbWriterTask, column_to_iotdb_json, format_sql_literal};
pub use rdx_storage::{NoopLogger, RecordEmitter, RecordStream, StorageLogger, split_configs};

use rdx_config::{ConfigError, Configuration, ErrorCode as ConfigErrorCode};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{AddaxError as ElementError, ErrorCode as ElementErrorCode};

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

pub(crate) fn extract_connection_value(
    config: &Configuration,
) -> Result<Option<&serde_json::Value>, AddaxException> {
    let conn = config.get("connection").map_err(config_err_to_addax)?;
    Ok(match conn {
        Some(serde_json::Value::Array(arr)) => arr.first(),
        Some(obj @ serde_json::Value::Object(_)) => Some(obj),
        _ => None,
    })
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
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(Vec::new())
            } else {
                Ok(vec![trimmed.to_owned()])
            }
        }
        serde_json::Value::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                if let Some(s) = item.as_str() {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() {
                        out.push(trimmed.to_owned());
                    }
                }
            }
            Ok(out)
        }
        _ => Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!("parameter '{key}' must be a string or array of strings"),
        )),
    }
}

pub(crate) fn extract_conn_string_list(conn: Option<&serde_json::Value>, key: &str) -> Vec<String> {
    let Some(val) = conn.and_then(|c| c.get(key)) else {
        return Vec::new();
    };
    match val {
        serde_json::Value::String(s) => {
            let t = s.trim();
            if t.is_empty() {
                Vec::new()
            } else {
                vec![t.to_owned()]
            }
        }
        serde_json::Value::Array(arr) => arr
            .iter()
            .filter_map(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect(),
        _ => Vec::new(),
    }
}
