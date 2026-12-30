//! Addax-compatible `deltalakereader` plugin (`DeltaLakeReaderJob` + `DeltaLakeReaderTask`).

use std::fs;
use std::path::PathBuf;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_hdfs::parquet_codec::{ParquetColumnSchema, read_parquet};
use rdx_storage::{RecordEmitter, StorageLogger};
use serde_json::json;

use crate::delta_log::load_snapshot;
use crate::{config_err_to_addax, extract_string_list};

const LOGGER_JOB: &str = "DeltaLakeReader$Job";
const LOGGER_TASK: &str = "DeltaLakeReader$Task";

#[derive(Debug, Clone)]
struct ReaderOptions {
    path: PathBuf,
    version: Option<u64>,
    columns: Vec<String>,
}

impl ReaderOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let raw_path = config
            .get_string("path")
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AddaxException::missing_config("path"))?;
        let version = match config.get_long("version").map_err(config_err_to_addax)? {
            Some(v) if v < 0 => return Err(AddaxException::illegal_config_value("version", v)),
            Some(v) => Some(v as u64),
            None => None,
        };
        let columns = extract_string_list(config, "column")?;
        Ok(Self {
            path: PathBuf::from(raw_path),
            version,
            columns,
        })
    }
}

/// Job coordinator for `deltalakereader`.
#[derive(Debug, Clone)]
pub struct DeltaLakeReaderJob {
    config: Configuration,
    options: Option<ReaderOptions>,
    assigned_files: Vec<String>,
    resolved_version: Option<u64>,
}

impl DeltaLakeReaderJob {
    /// Creates a new [`DeltaLakeReaderJob`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
            assigned_files: Vec::new(),
            resolved_version: None,
        }
    }

    /// Validates configuration and resolves the Delta snapshot.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let opts = ReaderOptions::from_config(&self.config)?;
        let snap = load_snapshot(&opts.path, opts.version)?;
        self.assigned_files = snap.active_files;
        self.resolved_version = Some(snap.version);
        self.options = Some(opts);
        Ok(())
    }

    /// Logs resolved Delta version and file count.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            self.init()?;
        }
        logger.info(
            LOGGER_JOB,
            &format!(
                "Prepared deltalakereader (version={:?}, active_files={})",
                self.resolved_version,
                self.assigned_files.len()
            ),
        );
        Ok(())
    }

    /// Splits active Parquet files across `advice_number` slices.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        let Some(ver) = self.resolved_version else {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "DeltaLakeReaderJob::init must be called before split",
            ));
        };
        if self.assigned_files.is_empty() {
            let mut slice = self.config.clone();
            let _ = slice
                .set("version", json!(ver))
                .map_err(config_err_to_addax)?;
            let _ = slice
                .set("assignedFiles", json!(Vec::<String>::new()))
                .map_err(config_err_to_addax)?;
            return Ok(vec![slice]);
        }
        let chunk_size = self.assigned_files.len().div_ceil(advice_number.max(1));
        let mut out = Vec::new();
        for chunk in self.assigned_files.chunks(chunk_size) {
            let mut slice = self.config.clone();
            let _ = slice
                .set("version", json!(ver))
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
        logger.info(LOGGER_JOB, "Completed deltalakereader job");
        Ok(())
    }
}

/// Task executor for `deltalakereader`.
#[derive(Debug, Clone)]
pub struct DeltaLakeReaderTask {
    options: ReaderOptions,
    files: Vec<String>,
}

impl DeltaLakeReaderTask {
    /// Creates a new [`DeltaLakeReaderTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = ReaderOptions::from_config(&config)?;
        let assigned = extract_string_list(&config, "assignedFiles")?;
        let files = if config
            .get("assignedFiles")
            .map_err(config_err_to_addax)?
            .is_some()
        {
            assigned
        } else {
            load_snapshot(&options.path, options.version)?.active_files
        };
        Ok(Self { options, files })
    }

    /// Reads assigned Parquet files and emits projected records.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut emitted = 0usize;
        for rel in &self.files {
            let full = self.options.path.join(rel);
            let bytes = fs::read(&full).map_err(|e| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!("failed to read Delta Parquet file {}: {e}", full.display()),
                )
            })?;
            let (schema, rows) = read_parquet(&bytes)?;
            for row in rows {
                let rec = project(&row, &schema, &self.options.columns);
                emitter.send(rec)?;
                emitted += 1;
            }
        }
        logger.info(
            LOGGER_TASK,
            &format!("Finished deltalakereader task (emitted {emitted} records)"),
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
