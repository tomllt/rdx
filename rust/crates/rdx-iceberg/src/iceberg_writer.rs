//! Addax-compatible `icebergwriter` plugin (`IcebergWriterJob` + `IcebergWriterTask`).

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
use crate::iceberg_meta::{
    IcebergSnapshot, IcebergTableMetadata, load_latest_metadata, resolve_data_files,
    resolve_table_root, schema_to_json_fields, write_metadata_commit,
};

const LOGGER_JOB: &str = "IcebergWriter$Job";
const LOGGER_TASK: &str = "IcebergWriter$Task";
static FILE_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone)]
struct WriterOptions {
    table_root: PathBuf,
    schema: Vec<ParquetColumnSchema>,
    write_mode: String,
}

impl WriterOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let table_root = resolve_table_root(config)?;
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
            "icebergwriter 'column' must be an array",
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

/// Job coordinator for `icebergwriter`.
#[derive(Debug, Clone)]
pub struct IcebergWriterJob {
    config: Configuration,
    options: Option<WriterOptions>,
}

impl IcebergWriterJob {
    /// Creates a new [`IcebergWriterJob`].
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

    /// Logs resolved target Iceberg table root.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            self.init()?;
        }
        if let Some(opts) = &self.options {
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared icebergwriter (root={}, mode={})",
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
                "IcebergWriterJob::init must be called before split",
            ));
        }
        Ok(split_configs(&self.config, mandatory_number.max(1)))
    }

    /// Job-level post hook.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Completed icebergwriter job");
        Ok(())
    }
}

/// Task executor for `icebergwriter`.
#[derive(Debug, Clone)]
pub struct IcebergWriterTask {
    options: WriterOptions,
}

impl IcebergWriterTask {
    /// Creates a new [`IcebergWriterTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = WriterOptions::from_config(&config)?;
        Ok(Self { options })
    }

    /// Task-level prepare hook.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Writes a new Parquet data file and commits an Iceberg v2 snapshot metadata revision.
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
        let data_dir = self.options.table_root.join("data");
        fs::create_dir_all(&data_dir)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;

        let (next_ver, mut meta, mut active_files) =
            match load_latest_metadata(&self.options.table_root) {
                Ok((ver, existing)) => {
                    let prev_files = if self.options.write_mode == "overwrite" {
                        Vec::new()
                    } else {
                        resolve_data_files(&self.options.table_root, &existing, None, None, None)
                            .unwrap_or_default()
                    };
                    (ver + 1, existing, prev_files)
                }
                Err(_) => {
                    let empty = IcebergTableMetadata {
                        format_version: 2,
                        table_uuid: format!("rdx-iceberg-{ts}"),
                        location: self.options.table_root.to_string_lossy().into_owned(),
                        fields: schema_to_json_fields(&self.options.schema),
                        current_snapshot_id: -1,
                        snapshots: Vec::new(),
                    };
                    (1, empty, Vec::new())
                }
            };

        let seq = FILE_SEQ.fetch_add(1, Ordering::Relaxed);
        let snap_id = next_ver as i64;
        let rel_data = format!("data/part-{next_ver:05}-{seq:06}.parquet");
        let parquet_bytes =
            write_parquet(&self.options.schema, &records, ParquetCompression::Snappy)?;
        fs::write(self.options.table_root.join(&rel_data), &parquet_bytes)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;

        active_files.push(rel_data.clone());
        let parent_id = if meta.current_snapshot_id >= 0 {
            Some(meta.current_snapshot_id)
        } else {
            None
        };
        let snapshot = IcebergSnapshot {
            snapshot_id: snap_id,
            parent_snapshot_id: parent_id,
            timestamp_ms: ts,
            manifest_list: format!("metadata/snap-{snap_id}.json"),
            operation: self.options.write_mode.clone(),
            added_files: vec![rel_data],
        };
        meta.current_snapshot_id = snap_id;
        meta.snapshots.push(snapshot.clone());

        write_metadata_commit(
            &self.options.table_root,
            next_ver,
            &meta,
            &snapshot,
            &active_files,
        )?;
        logger.info(
            LOGGER_TASK,
            &format!(
                "Committed Iceberg v{next_ver} snapshot={snap_id} ({} records)",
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
