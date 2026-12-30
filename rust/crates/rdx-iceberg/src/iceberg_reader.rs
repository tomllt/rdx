//! Addax-compatible `icebergreader` plugin (`IcebergReaderJob` + `IcebergReaderTask`).

use std::fs;
use std::path::PathBuf;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_hdfs::parquet_codec::{ParquetColumnSchema, read_parquet};
use rdx_storage::{RecordEmitter, StorageLogger};
use serde_json::json;

use crate::iceberg_meta::{load_latest_metadata, resolve_data_files, resolve_table_root};
use crate::{config_err_to_addax, extract_string_list};

const LOGGER_JOB: &str = "IcebergReader$Job";
const LOGGER_TASK: &str = "IcebergReader$Task";

#[derive(Debug, Clone)]
struct ReaderOptions {
    table_root: PathBuf,
    snapshot_id: Option<i64>,
    start_snapshot_id: Option<i64>,
    end_snapshot_id: Option<i64>,
}

impl ReaderOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let table_root = resolve_table_root(config)?;
        let snapshot_id = config.get_long("snapshotId").map_err(config_err_to_addax)?;
        let start_snapshot_id = config
            .get_long("startSnapshotId")
            .map_err(config_err_to_addax)?;
        let end_snapshot_id = config
            .get_long("endSnapshotId")
            .map_err(config_err_to_addax)?;
        Ok(Self {
            table_root,
            snapshot_id,
            start_snapshot_id,
            end_snapshot_id,
        })
    }
}

/// Job coordinator for `icebergreader`.
#[derive(Debug, Clone)]
pub struct IcebergReaderJob {
    config: Configuration,
    options: Option<ReaderOptions>,
    data_files: Vec<String>,
}

impl IcebergReaderJob {
    /// Creates a new [`IcebergReaderJob`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
            data_files: Vec::new(),
        }
    }

    /// Validates configuration and resolves Iceberg snapshot data files.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let opts = ReaderOptions::from_config(&self.config)?;
        let (_, meta) = load_latest_metadata(&opts.table_root)?;
        self.data_files = resolve_data_files(
            &opts.table_root,
            &meta,
            opts.snapshot_id,
            opts.start_snapshot_id,
            opts.end_snapshot_id,
        )?;
        self.options = Some(opts);
        Ok(())
    }

    /// Logs resolved file count.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            self.init()?;
        }
        logger.info(
            LOGGER_JOB,
            &format!("Prepared icebergreader (files={})", self.data_files.len()),
        );
        Ok(())
    }

    /// Splits data files across `advice_number` slices.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        let Some(opts) = &self.options else {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "IcebergReaderJob::init must be called before split",
            ));
        };
        if self.data_files.is_empty() {
            let mut slice = self.config.clone();
            let _ = slice
                .set("tableRoot", json!(opts.table_root.to_string_lossy()))
                .map_err(config_err_to_addax)?;
            let _ = slice
                .set("assignedFiles", json!(Vec::<String>::new()))
                .map_err(config_err_to_addax)?;
            return Ok(vec![slice]);
        }
        let chunk_size = self.data_files.len().div_ceil(advice_number.max(1));
        let mut out = Vec::new();
        for chunk in self.data_files.chunks(chunk_size) {
            let mut slice = self.config.clone();
            let _ = slice
                .set("tableRoot", json!(opts.table_root.to_string_lossy()))
                .map_err(config_err_to_addax)?;
            let _ = slice
                .set("assignedFiles", json!(chunk))
                .map_err(config_err_to_addax)?;
            out.push(slice);
        }
        Ok(out)
    }

    /// Job-level post hook.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Completed icebergreader job");
        Ok(())
    }
}

/// Task executor for `icebergreader`.
#[derive(Debug, Clone)]
pub struct IcebergReaderTask {
    table_root: PathBuf,
    columns: Vec<String>,
    files: Vec<String>,
}

impl IcebergReaderTask {
    /// Creates a new [`IcebergReaderTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let table_root = if let Some(tr) = config
            .get_string("tableRoot")
            .map_err(config_err_to_addax)?
            .filter(|s| !s.trim().is_empty())
        {
            PathBuf::from(tr)
        } else {
            resolve_table_root(&config)?
        };
        let columns = extract_string_list(&config, "column")?;
        let files = if config
            .get("assignedFiles")
            .map_err(config_err_to_addax)?
            .is_some()
        {
            extract_string_list(&config, "assignedFiles")?
        } else {
            let snapshot_id = config.get_long("snapshotId").map_err(config_err_to_addax)?;
            let start_snapshot_id = config
                .get_long("startSnapshotId")
                .map_err(config_err_to_addax)?;
            let end_snapshot_id = config
                .get_long("endSnapshotId")
                .map_err(config_err_to_addax)?;
            let (_, meta) = load_latest_metadata(&table_root)?;
            resolve_data_files(
                &table_root,
                &meta,
                snapshot_id,
                start_snapshot_id,
                end_snapshot_id,
            )?
        };
        Ok(Self {
            table_root,
            columns,
            files,
        })
    }

    /// Reads assigned Parquet files and emits projected records.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut emitted = 0usize;
        for rel in &self.files {
            let full = self.table_root.join(rel);
            let bytes = fs::read(&full).map_err(|e| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!("failed to read Iceberg Parquet {}: {e}", full.display()),
                )
            })?;
            let (schema, rows) = read_parquet(&bytes)?;
            for row in rows {
                emitter.send(project(&row, &schema, &self.columns))?;
                emitted += 1;
            }
        }
        logger.info(
            LOGGER_TASK,
            &format!("Finished icebergreader task (emitted {emitted} records)"),
        );
        Ok(())
    }
}

fn project(
    row: &DefaultRecord,
    schema: &[ParquetColumnSchema],
    requested: &[String],
) -> DefaultRecord {
    if requested.is_empty() || (requested.len() == 1 && requested[0] == "*") {
        return row.clone();
    }
    let mut out = DefaultRecord::new();
    for name in requested {
        if let Some(idx) = schema.iter().position(|c| c.name == *name) {
            out.add_column(
                row.get_column(idx)
                    .cloned()
                    .unwrap_or_else(|| Column::from_string(None::<String>)),
            );
        } else {
            out.add_column(Column::from_string(None::<String>));
        }
    }
    out
}
