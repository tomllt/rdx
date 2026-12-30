//! Addax-compatible `hdfswriter` plugin (`HdfsWriterJob` + `HdfsWriterTask`)
//! supporting `TEXT`, `CSV`, `PARQUET`, `ORC`, and `SEQ` over local `file:///` and WebHDFS.

use std::io::Write;

use bzip2::Compression as BzCompression;
use bzip2::write::BzEncoder;
use flate2::Compression as GzCompression;
use flate2::write::GzEncoder;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::DefaultRecord;
use rdx_storage::{RecordStream, StorageLogger, split_configs};
use serde_json::Value;

use crate::orc_codec::{OrcColumnSchema, OrcType, write_orc};
use crate::parquet_codec::{ParquetColumnSchema, ParquetCompression, ParquetType, write_parquet};
use crate::seq_codec::write_sequence_file;
use crate::webhdfs::{HdfsFs, parse_hdfs_location};
use crate::{check_kerberos_supported, config_err_to_addax, element_err_to_addax};

const LOGGER_JOB: &str = "HdfsWriter$Job";
const LOGGER_TASK: &str = "HdfsWriter$Task";

#[derive(Debug, Clone)]
struct ColumnDef {
    name: String,
    col_type: String,
}

#[derive(Debug, Clone)]
struct WriterOptions {
    default_fs: String,
    path: String,
    file_name: String,
    file_type: String,
    write_mode: String,
    field_delimiter: String,
    null_format: String,
    compress: String,
    columns: Vec<ColumnDef>,
    username: Option<String>,
}

impl WriterOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        check_kerberos_supported(config)?;
        let default_fs = config
            .get_string_or("defaultFS", "file:///")
            .map_err(config_err_to_addax)?;
        let path = config
            .get_string("path")
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AddaxException::missing_config("path"))?;
        let file_name = config
            .get_string("fileName")
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AddaxException::missing_config("fileName"))?;
        let file_type = config
            .get_string_or("fileType", "TEXT")
            .map_err(config_err_to_addax)?
            .trim()
            .to_ascii_uppercase();
        if !matches!(
            file_type.as_str(),
            "TEXT" | "CSV" | "PARQUET" | "ORC" | "SEQ"
        ) {
            return Err(AddaxException::illegal_config_value("fileType", &file_type));
        }
        let write_mode = config
            .get_string_or("writeMode", "append")
            .map_err(config_err_to_addax)?
            .trim()
            .to_ascii_lowercase();
        if !matches!(
            write_mode.as_str(),
            "append" | "nonconflict" | "truncate" | "overwrite"
        ) {
            return Err(AddaxException::illegal_config_value(
                "writeMode",
                &write_mode,
            ));
        }
        let field_delimiter = config
            .get_string_or("fieldDelimiter", "\t")
            .map_err(config_err_to_addax)?;
        let null_format = config
            .get_string_or("nullFormat", "\\N")
            .map_err(config_err_to_addax)?;
        let compress = config
            .get_string_or("compress", "")
            .map_err(config_err_to_addax)?
            .trim()
            .to_ascii_lowercase();
        let username = config
            .get_string("username")
            .map_err(config_err_to_addax)?
            .filter(|s| !s.trim().is_empty());

        let columns = parse_writer_columns(config)?;
        Ok(Self {
            default_fs,
            path,
            file_name,
            file_type,
            write_mode,
            field_delimiter,
            null_format,
            compress,
            columns,
            username,
        })
    }

    fn output_file_path(&self) -> String {
        let base = self.path.trim_end_matches('/');
        let ext = match self.file_type.as_str() {
            "PARQUET" => ".parquet",
            "ORC" => ".orc",
            "SEQ" => ".seq",
            "CSV" => ".csv",
            _ => "",
        };
        let comp_ext = match (self.file_type.as_str(), self.compress.as_str()) {
            ("TEXT" | "CSV", "gzip" | "gz") => ".gz",
            ("TEXT" | "CSV", "bzip2" | "bz2") => ".bz2",
            ("TEXT" | "CSV", "zstd" | "zst") => ".zst",
            _ => "",
        };
        let fname = if !ext.is_empty() && self.file_name.ends_with(ext) {
            self.file_name.clone()
        } else {
            format!("{}{ext}{comp_ext}", self.file_name)
        };
        format!("{base}/{fname}")
    }
}

fn parse_writer_columns(config: &Configuration) -> Result<Vec<ColumnDef>, AddaxException> {
    let Some(raw) = config.get("column").map_err(config_err_to_addax)? else {
        return Ok(Vec::new());
    };
    let Value::Array(arr) = raw else {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "hdfswriter 'column' must be an array",
        ));
    };
    let mut defs = Vec::with_capacity(arr.len());
    for (i, item) in arr.iter().enumerate() {
        match item {
            Value::String(name) => defs.push(ColumnDef {
                name: name.trim().to_owned(),
                col_type: "string".to_owned(),
            }),
            Value::Object(map) => {
                let name = map
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map_or_else(|| format!("col_{i}"), str::to_owned);
                let col_type = map
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("string")
                    .trim()
                    .to_ascii_lowercase();
                defs.push(ColumnDef { name, col_type });
            }
            _ => {}
        }
    }
    Ok(defs)
}

/// Job coordinator for `hdfswriter`.
#[derive(Debug, Clone)]
pub struct HdfsWriterJob {
    config: Configuration,
    options: Option<WriterOptions>,
}

impl HdfsWriterJob {
    /// Creates a new [`HdfsWriterJob`].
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

    /// Prepares target directory according to `writeMode`.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            self.init()?;
        }
        let Some(opts) = &self.options else {
            return Ok(());
        };
        let loc = parse_hdfs_location(&opts.default_fs, opts.username.as_deref())?;
        let fs = HdfsFs::new(loc)?;
        if opts.write_mode == "truncate" || opts.write_mode == "overwrite" {
            let _ = fs.delete(&opts.path, true);
        }
        fs.mkdirs(&opts.path)?;
        logger.info(
            LOGGER_JOB,
            &format!(
                "Prepared hdfswriter (path={}, fileType={}, writeMode={})",
                opts.path, opts.file_type, opts.write_mode
            ),
        );
        Ok(())
    }

    /// Splits into `mandatory_number` task configurations.
    pub fn split(&self, mandatory_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.options.is_none() {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "HdfsWriterJob::init must be called before split",
            ));
        }
        Ok(split_configs(&self.config, mandatory_number.max(1)))
    }

    /// Job-level post hook.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Completed hdfswriter job");
        Ok(())
    }
}

/// Task executor for `hdfswriter`.
#[derive(Debug, Clone)]
pub struct HdfsWriterTask {
    options: WriterOptions,
    fs: HdfsFs,
}

impl HdfsWriterTask {
    /// Creates a new [`HdfsWriterTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = WriterOptions::from_config(&config)?;
        let loc = parse_hdfs_location(&options.default_fs, options.username.as_deref())?;
        let fs = HdfsFs::new(loc)?;
        Ok(Self { options, fs })
    }

    /// Task-level prepare hook.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Consumes records and writes them out in the configured HDFS format.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut records: Vec<DefaultRecord> = Vec::new();
        while let Some(rec) = stream.next_record()? {
            records.push(rec);
        }

        let target = self.options.output_file_path();
        let bytes = match self.options.file_type.as_str() {
            "PARQUET" => {
                let schema = build_parquet_schema(&self.options.columns, &records)?;
                let codec = ParquetCompression::parse(Some(&self.options.compress))?;
                write_parquet(&schema, &records, codec)?
            }
            "ORC" => {
                let schema = build_orc_schema(&self.options.columns, &records)?;
                let comp = if self.options.compress.is_empty() {
                    None
                } else {
                    Some(self.options.compress.as_str())
                };
                write_orc(&schema, &records, comp)?
            }
            "SEQ" => write_sequence_file(&records, &self.options.field_delimiter)?,
            _ => {
                let mut text = String::new();
                for rec in &records {
                    let mut fields = Vec::with_capacity(rec.column_number());
                    for c in 0..rec.column_number() {
                        let s = match rec.get_column(c).filter(|col| !col.is_null()) {
                            None => self.options.null_format.clone(),
                            Some(col) => col
                                .as_string()
                                .map_err(element_err_to_addax)?
                                .unwrap_or_else(|| self.options.null_format.clone()),
                        };
                        fields.push(s);
                    }
                    text.push_str(&fields.join(&self.options.field_delimiter));
                    text.push('\n');
                }
                compress_text(text.as_bytes(), &self.options.compress)?
            }
        };

        self.fs.write_file(&target, &bytes, true)?;
        logger.info(
            LOGGER_TASK,
            &format!(
                "Wrote {} record(s) ({} bytes) to {}",
                records.len(),
                bytes.len(),
                target
            ),
        );
        Ok(())
    }

    /// Task-level post hook.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }
}

fn build_parquet_schema(
    defs: &[ColumnDef],
    records: &[DefaultRecord],
) -> Result<Vec<ParquetColumnSchema>, AddaxException> {
    if !defs.is_empty() {
        return defs
            .iter()
            .map(|d| {
                Ok(ParquetColumnSchema {
                    name: d.name.clone(),
                    col_type: ParquetType::parse(&d.col_type)?,
                    nullable: true,
                })
            })
            .collect();
    }
    let width = records.first().map_or(0, DefaultRecord::column_number);
    Ok((0..width)
        .map(|i| ParquetColumnSchema {
            name: format!("col_{i}"),
            col_type: ParquetType::Utf8,
            nullable: true,
        })
        .collect())
}

fn build_orc_schema(
    defs: &[ColumnDef],
    records: &[DefaultRecord],
) -> Result<Vec<OrcColumnSchema>, AddaxException> {
    if !defs.is_empty() {
        return defs
            .iter()
            .map(|d| {
                Ok(OrcColumnSchema {
                    name: d.name.clone(),
                    col_type: OrcType::parse(&d.col_type)?,
                })
            })
            .collect();
    }
    let width = records.first().map_or(0, DefaultRecord::column_number);
    Ok((0..width)
        .map(|i| OrcColumnSchema {
            name: format!("col_{i}"),
            col_type: OrcType::String,
        })
        .collect())
}

fn compress_text(raw: &[u8], compress: &str) -> Result<Vec<u8>, AddaxException> {
    match compress {
        "" | "none" => Ok(raw.to_vec()),
        "gzip" | "gz" => {
            let mut enc = GzEncoder::new(Vec::new(), GzCompression::default());
            enc.write_all(raw)
                .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
            enc.finish()
                .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))
        }
        "bzip2" | "bz2" => {
            let mut enc = BzEncoder::new(Vec::new(), BzCompression::default());
            enc.write_all(raw)
                .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
            enc.finish()
                .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))
        }
        "zstd" | "zst" => zstd::stream::encode_all(raw, 3)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string())),
        "snappy" => snap::raw::Encoder::new()
            .compress_vec(raw)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string())),
        other => Err(AddaxException::illegal_config_value("compress", other)),
    }
}
