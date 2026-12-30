//! Addax-compatible `paimonreader` plugin (`PaimonReaderJob` + `PaimonReaderTask`).

use std::fs;
use std::path::PathBuf;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_hdfs::parquet_codec::{ParquetColumnSchema, read_parquet};
use rdx_storage::{RecordEmitter, StorageLogger};
use serde_json::json;

use crate::paimon_meta::{load_snapshot, read_snapshot_files, resolve_paimon_table_root};
use crate::{config_err_to_addax, extract_string_list};

const LOGGER_JOB: &str = "PaimonReader$Job";
const LOGGER_TASK: &str = "PaimonReader$Task";

#[derive(Debug, Clone)]
struct ReaderOptions {
    table_root: PathBuf,
    snapshot_id: Option<i64>,
    tag_name: Option<String>,
}

impl ReaderOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let table_root = resolve_paimon_table_root(config)?;
        let snapshot_id = config.get_long("snapshotId").map_err(config_err_to_addax)?;
        let tag_name = config
            .get_string("tagName")
            .map_err(config_err_to_addax)?
            .filter(|s| !s.trim().is_empty());
        Ok(Self {
            table_root,
            snapshot_id,
            tag_name,
        })
    }
}

/// Job coordinator for `paimonreader`.
#[derive(Debug, Clone)]
pub struct PaimonReaderJob {
    config: Configuration,
    options: Option<ReaderOptions>,
    files: Vec<String>,
}

impl PaimonReaderJob {
    /// Creates a new [`PaimonReaderJob`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
            files: Vec::new(),
        }
    }

    /// Validates configuration and resolves Paimon snapshot Parquet files.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let opts = ReaderOptions::from_config(&self.config)?;
        let snap = load_snapshot(&opts.table_root, opts.snapshot_id, opts.tag_name.as_deref())?;
        self.files = read_snapshot_files(&opts.table_root, &snap)?;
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
            &format!("Prepared paimonreader (files={})", self.files.len()),
        );
        Ok(())
    }

    /// Splits data files across `advice_number` slices.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        let Some(opts) = &self.options else {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "PaimonReaderJob::init must be called before split",
            ));
        };
        if self.files.is_empty() {
            let mut slice = self.config.clone();
            let _ = slice
                .set("tableRoot", json!(opts.table_root.to_string_lossy()))
                .map_err(config_err_to_addax)?;
            let _ = slice
                .set("assignedFiles", json!(Vec::<String>::new()))
                .map_err(config_err_to_addax)?;
            return Ok(vec![slice]);
        }
        let chunk_size = self.files.len().div_ceil(advice_number.max(1));
        let mut out = Vec::new();
        for chunk in self.files.chunks(chunk_size) {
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
        logger.info(LOGGER_JOB, "Completed paimonreader job");
        Ok(())
    }
}

/// Task executor for `paimonreader`.
#[derive(Debug, Clone)]
pub struct PaimonReaderTask {
    table_root: PathBuf,
    columns: Vec<String>,
    files: Vec<String>,
}

impl PaimonReaderTask {
    /// Creates a new [`PaimonReaderTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let table_root = if let Some(tr) = config
            .get_string("tableRoot")
            .map_err(config_err_to_addax)?
            .filter(|s| !s.trim().is_empty())
        {
            PathBuf::from(tr)
        } else {
            resolve_paimon_table_root(&config)?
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
            let tag_name = config
                .get_string("tagName")
                .map_err(config_err_to_addax)?
                .filter(|s| !s.trim().is_empty());
            let snap = load_snapshot(&table_root, snapshot_id, tag_name.as_deref())?;
            read_snapshot_files(&table_root, &snap)?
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
                    format!("failed to read Paimon Parquet {}: {e}", full.display()),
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
            &format!("Finished paimonreader task (emitted {emitted} records)"),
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
