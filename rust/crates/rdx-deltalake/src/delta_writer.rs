//! Addax-compatible `deltalakewriter` plugin (`DeltaLakeWriterJob` + `DeltaLakeWriterTask`).

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::Utc;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::DefaultRecord;
use rdx_hdfs::parquet_codec::{
    ParquetColumnSchema, ParquetCompression, ParquetType, write_parquet,
};
use rdx_storage::{RecordStream, StorageLogger, split_configs};
use serde_json::{Value, json};

use crate::config_err_to_addax;
use crate::delta_log::{format_schema_string, list_versions, load_snapshot, write_commit_log};

const LOGGER_JOB: &str = "DeltaLakeWriter$Job";
const LOGGER_TASK: &str = "DeltaLakeWriter$Task";
static FILE_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone)]
struct WriterOptions {
    path: PathBuf,
    schema: Vec<ParquetColumnSchema>,
    write_mode: String,
    partition_columns: Vec<String>,
}

impl WriterOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let raw_path = config
            .get_string("path")
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AddaxException::missing_config("path"))?;
        let schema = parse_columns(config)?;
        let write_mode = config
            .get_string_or("writeMode", "append")
            .map_err(config_err_to_addax)?
            .trim()
            .to_ascii_lowercase();
        if !matches!(write_mode.as_str(), "append" | "overwrite") {
            return Err(AddaxException::illegal_config_value(
                "writeMode",
                &write_mode,
            ));
        }
        let partition_columns = crate::extract_string_list(config, "partitionColumn")?;
        Ok(Self {
            path: PathBuf::from(raw_path),
            schema,
            write_mode,
            partition_columns,
        })
    }
}

fn parse_columns(config: &Configuration) -> Result<Vec<ParquetColumnSchema>, AddaxException> {
    let Some(raw) = config.get("column").map_err(config_err_to_addax)? else {
        return Err(AddaxException::missing_config("column"));
    };
    let Value::Array(arr) = raw else {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "deltalakewriter 'column' must be an array",
        ));
    };
    let mut out = Vec::with_capacity(arr.len());
    for (i, item) in arr.iter().enumerate() {
        match item {
            Value::String(name) => out.push(ParquetColumnSchema {
                name: name.trim().to_owned(),
                col_type: ParquetType::Utf8,
                nullable: true,
            }),
            Value::Object(map) => {
                let name = map
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map_or_else(|| format!("col_{i}"), str::to_owned);
                let col_type_raw = map.get("type").and_then(Value::as_str).unwrap_or("string");
                let nullable = map.get("nullable").and_then(Value::as_bool).unwrap_or(true);
                out.push(ParquetColumnSchema {
                    name,
                    col_type: ParquetType::parse(col_type_raw)?,
                    nullable,
                });
            }
            _ => {}
        }
    }
    if out.is_empty() {
        return Err(AddaxException::missing_config("column"));
    }
    Ok(out)
}

/// Job coordinator for `deltalakewriter`.
#[derive(Debug, Clone)]
pub struct DeltaLakeWriterJob {
    config: Configuration,
    options: Option<WriterOptions>,
}

impl DeltaLakeWriterJob {
    /// Creates a new [`DeltaLakeWriterJob`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
        }
    }

    /// Validates configuration parameters.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let opts = WriterOptions::from_config(&self.config)?;
        self.options = Some(opts);
        Ok(())
    }

    /// Logs resolved target Delta table path and write mode.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            self.init()?;
        }
        if let Some(opts) = &self.options {
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared deltalakewriter (path={}, mode={})",
                    opts.path.display(),
                    opts.write_mode
                ),
            );
        }
        Ok(())
    }

    /// Splits into `mandatory_number` task configurations.
    pub fn split(&self, mandatory_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.options.is_none() {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "DeltaLakeWriterJob::init must be called before split",
            ));
        }
        Ok(split_configs(&self.config, mandatory_number.max(1)))
    }

    /// Job-level post hook.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Completed deltalakewriter job");
        Ok(())
    }
}

/// Task executor for `deltalakewriter`.
#[derive(Debug, Clone)]
pub struct DeltaLakeWriterTask {
    options: WriterOptions,
}

impl DeltaLakeWriterTask {
    /// Creates a new [`DeltaLakeWriterTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = WriterOptions::from_config(&config)?;
        Ok(Self { options })
    }

    /// Task-level prepare hook.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Writes records to a new Parquet file and appends a real `_delta_log` commit.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut records: Vec<DefaultRecord> = Vec::new();
        while let Some(rec) = stream.next_record()? {
            records.push(rec);
        }

        let ts = Utc::now().timestamp_millis();
        let existing_versions = list_versions(&self.options.path).unwrap_or_default();
        let next_version = existing_versions.last().map_or(0, |v| v + 1);
        let prev_files = if self.options.write_mode == "overwrite" && !existing_versions.is_empty()
        {
            load_snapshot(&self.options.path, None)?.active_files
        } else {
            Vec::new()
        };

        let seq = FILE_SEQ.fetch_add(1, Ordering::Relaxed);
        let rel_file = format!("part-{next_version:05}-{seq:06}.snappy.parquet");
        let full_file = self.options.path.join(&rel_file);
        fs::create_dir_all(&self.options.path)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;

        let parquet_bytes =
            write_parquet(&self.options.schema, &records, ParquetCompression::Snappy)?;
        fs::write(&full_file, &parquet_bytes)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;

        let mut actions: Vec<Value> = Vec::new();
        actions.push(json!({
            "commitInfo": {
                "timestamp": ts,
                "operation": if self.options.write_mode == "overwrite" { "WRITE" } else { "APPEND" }
            }
        }));
        if next_version == 0 {
            actions.push(json!({
                "protocol": { "minReaderVersion": 1, "minWriterVersion": 2 }
            }));
            actions.push(json!({
                "metaData": {
                    "id": format!("rdx-delta-{ts}-{seq}"),
                    "schemaString": format_schema_string(&self.options.schema),
                    "partitionColumns": self.options.partition_columns,
                    "format": { "provider": "parquet", "options": {} }
                }
            }));
        }
        for old in prev_files {
            actions.push(json!({
                "remove": {
                    "path": old,
                    "deletionTimestamp": ts,
                    "dataChange": true
                }
            }));
        }
        actions.push(json!({
            "add": {
                "path": rel_file,
                "size": parquet_bytes.len() as u64,
                "modificationTime": ts,
                "dataChange": true
            }
        }));
        let commit_path = write_commit_log(&self.options.path, next_version, &actions)?;
        logger.info(
            LOGGER_TASK,
            &format!(
                "Committed Delta v{next_version} ({} records) to {}",
                records.len(),
                commit_path.display()
            ),
        );
        Ok(())
    }

    /// Task-level post hook.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }
}
