//! Addax-compatible `paimonwriter` plugin (`PaimonWriterJob` + `PaimonWriterTask`).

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
use serde_json::Value;

use crate::config_err_to_addax;
use crate::paimon_meta::{
    PaimonSnapshot, ensure_schema_file, load_snapshot, read_latest_snapshot_id,
    read_snapshot_files, resolve_paimon_table_root, write_snapshot_commit,
};

const LOGGER_JOB: &str = "PaimonWriter$Job";
const LOGGER_TASK: &str = "PaimonWriter$Task";
static FILE_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone)]
struct WriterOptions {
    table_root: PathBuf,
    schema: Vec<ParquetColumnSchema>,
    write_mode: String,
}

impl WriterOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let table_root = resolve_paimon_table_root(config)?;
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
        Ok(Self {
            table_root,
            schema,
            write_mode,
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
            "paimonwriter 'column' must be an array",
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

/// Job coordinator for `paimonwriter`.
#[derive(Debug, Clone)]
pub struct PaimonWriterJob {
    config: Configuration,
    options: Option<WriterOptions>,
}

impl PaimonWriterJob {
    /// Creates a new [`PaimonWriterJob`].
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

    /// Logs resolved target Paimon table root.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            self.init()?;
        }
        if let Some(opts) = &self.options {
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared paimonwriter (root={}, mode={})",
                    opts.table_root.display(),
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
                "PaimonWriterJob::init must be called before split",
            ));
        }
        Ok(split_configs(&self.config, mandatory_number.max(1)))
    }

    /// Job-level post hook.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Completed paimonwriter job");
        Ok(())
    }
}

/// Task executor for `paimonwriter`.
#[derive(Debug, Clone)]
pub struct PaimonWriterTask {
    options: WriterOptions,
}

impl PaimonWriterTask {
    /// Creates a new [`PaimonWriterTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = WriterOptions::from_config(&config)?;
        Ok(Self { options })
    }

    /// Task-level prepare hook.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Writes a new Parquet file under `bucket-0/` and commits a Paimon snapshot.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut records: Vec<DefaultRecord> = Vec::new();
        while let Some(rec) = stream.next_record()? {
            records.push(rec);
        }

        ensure_schema_file(&self.options.table_root, &self.options.schema)?;
        let bucket_dir = self.options.table_root.join("bucket-0");
        fs::create_dir_all(&bucket_dir)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;

        let prev_id = read_latest_snapshot_id(&self.options.table_root).unwrap_or(0);
        let next_id = prev_id + 1;
        let mut active_files = if self.options.write_mode == "overwrite" || prev_id == 0 {
            Vec::new()
        } else {
            let prev_snap = load_snapshot(&self.options.table_root, Some(prev_id), None)?;
            read_snapshot_files(&self.options.table_root, &prev_snap).unwrap_or_default()
        };

        let seq = FILE_SEQ.fetch_add(1, Ordering::Relaxed);
        let rel_data = format!("bucket-0/data-{next_id:05}-{seq:06}.parquet");
        let parquet_bytes =
            write_parquet(&self.options.schema, &records, ParquetCompression::Snappy)?;
        fs::write(self.options.table_root.join(&rel_data), &parquet_bytes)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
        active_files.push(rel_data);

        let snap = PaimonSnapshot {
            version: 3,
            id: next_id,
            schema_id: 0,
            base_manifest_list: format!("manifest-list-{next_id}"),
            commit_kind: if self.options.write_mode == "overwrite" {
                "OVERWRITE".to_owned()
            } else {
                "APPEND".to_owned()
            },
            time_millis: Utc::now().timestamp_millis(),
        };
        write_snapshot_commit(&self.options.table_root, &snap, &active_files)?;
        logger.info(
            LOGGER_TASK,
            &format!(
                "Committed Paimon snapshot-{next_id} ({} records)",
                records.len()
            ),
        );
        Ok(())
    }

    /// Task-level post hook.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }
}
