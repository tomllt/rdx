#![forbid(unsafe_code)]
//! Pure-Rust HDFS (`hdfsreader`, `hdfswriter`) and Hive (`hivereader`) plugins,
//! plus reusable binary `parquet_codec`, `orc_codec`, and `seq_codec` modules
//! shared with Lakehouse crates (`rdx-deltalake`, `rdx-iceberg`, `rdx-paimon`).

pub mod hdfs_reader;
pub mod hdfs_writer;
pub mod hive_reader;
pub mod orc_codec;
pub mod parquet_codec;
pub mod seq_codec;
pub mod webhdfs;

pub use hdfs_reader::{HdfsReaderJob, HdfsReaderTask};
pub use hdfs_writer::{HdfsWriterJob, HdfsWriterTask};
pub use hive_reader::{HiveReaderJob, HiveReaderTask};
pub use orc_codec::{OrcColumnSchema, OrcType, read_orc, write_orc};
pub use parquet_codec::{
    ParquetColumnSchema, ParquetCompression, ParquetType, read_parquet, write_parquet,
};
pub use rdx_storage::{NoopLogger, RecordEmitter, RecordStream, StorageLogger, split_configs};
pub use seq_codec::{read_sequence_file, write_sequence_file};
pub use webhdfs::{HdfsFs, HdfsLocation, parse_hdfs_location};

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

pub(crate) fn check_kerberos_supported(config: &Configuration) -> Result<(), AddaxException> {
    let have_krb = config
        .get_bool_or("haveKerberos", false)
        .map_err(config_err_to_addax)?;
    if have_krb {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "Kerberos authentication (haveKerberos=true) is not supported in pure-Rust HDFS/Hive plugins without a GSSAPI library",
        ));
    }
    Ok(())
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
