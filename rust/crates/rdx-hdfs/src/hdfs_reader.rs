//! Addax-compatible `hdfsreader` plugin (`HdfsReaderJob` + `HdfsReaderTask`)
//! supporting `TEXT`, `CSV`, `PARQUET`, `ORC`, and `SEQ` over local `file:///` and WebHDFS.

use std::io::Read;

use bzip2::read::BzDecoder;
use flate2::read::GzDecoder;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_storage::{RecordEmitter, StorageLogger};
use serde_json::{Value, json};

use crate::orc_codec::read_orc;
use crate::parquet_codec::read_parquet;
use crate::seq_codec::read_sequence_file;
use crate::webhdfs::{HdfsFs, parse_hdfs_location};
use crate::{check_kerberos_supported, config_err_to_addax, extract_string_list};

const LOGGER_JOB: &str = "HdfsReader$Job";
const LOGGER_TASK: &str = "HdfsReader$Task";

#[derive(Debug, Clone)]
struct ColumnSpec {
    index: Option<usize>,
    constant: Option<String>,
    col_type: String,
}

#[derive(Debug, Clone)]
struct ReaderOptions {
    default_fs: String,
    paths: Vec<String>,
    file_type: String,
    field_delimiter: String,
    null_format: String,
    compress: String,
    columns: Vec<ColumnSpec>,
    wildcard: bool,
    username: Option<String>,
}

impl ReaderOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        check_kerberos_supported(config)?;
        let default_fs = config
            .get_string_or("defaultFS", "file:///")
            .map_err(config_err_to_addax)?;
        let paths = extract_string_list(config, "path")?;
        if paths.is_empty() {
            return Err(AddaxException::missing_config("path"));
        }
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

        let (wildcard, columns) = parse_reader_columns(config)?;
        Ok(Self {
            default_fs,
            paths,
            file_type,
            field_delimiter,
            null_format,
            compress,
            columns,
            wildcard,
            username,
        })
    }
}

fn parse_reader_columns(config: &Configuration) -> Result<(bool, Vec<ColumnSpec>), AddaxException> {
    let Some(raw) = config.get("column").map_err(config_err_to_addax)? else {
        return Ok((true, Vec::new()));
    };
    let Value::Array(arr) = raw else {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "hdfsreader 'column' must be an array",
        ));
    };
    if arr.is_empty() || (arr.len() == 1 && arr[0].as_str() == Some("*")) {
        return Ok((true, Vec::new()));
    }
    let mut specs = Vec::with_capacity(arr.len());
    for (i, item) in arr.iter().enumerate() {
        match item {
            Value::String(s) if s.trim() == "*" => return Ok((true, Vec::new())),
            Value::String(_) => specs.push(ColumnSpec {
                index: Some(i),
                constant: None,
                col_type: "string".to_owned(),
            }),
            Value::Object(map) => {
                let index = map
                    .get("index")
                    .and_then(Value::as_u64)
                    .and_then(|v| usize::try_from(v).ok());
                let constant = map.get("value").and_then(|v| {
                    if v.is_null() {
                        None
                    } else {
                        Some(v.as_str().map_or_else(|| v.to_string(), str::to_owned))
                    }
                });
                let col_type = map
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("string")
                    .to_ascii_lowercase();
                specs.push(ColumnSpec {
                    index,
                    constant,
                    col_type,
                });
            }
            _ => {}
        }
    }
    Ok((false, specs))
}

/// Job coordinator for `hdfsreader`.
#[derive(Debug, Clone)]
pub struct HdfsReaderJob {
    config: Configuration,
    options: Option<ReaderOptions>,
    source_files: Vec<String>,
}

impl HdfsReaderJob {
    /// Creates a new [`HdfsReaderJob`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
            source_files: Vec::new(),
        }
    }

    /// Validates configuration parameters.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let opts = ReaderOptions::from_config(&self.config)?;
        self.options = Some(opts);
        Ok(())
    }

    /// Resolves source file list from local filesystem or WebHDFS.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            self.init()?;
        }
        let Some(opts) = &self.options else {
            return Ok(());
        };
        let loc = parse_hdfs_location(&opts.default_fs, opts.username.as_deref())?;
        let fs = HdfsFs::new(loc)?;
        let mut all = Vec::new();
        for p in &opts.paths {
            all.extend(fs.list_files(p)?);
        }
        logger.info(
            LOGGER_JOB,
            &format!(
                "Prepared hdfsreader (fileType={}, files={})",
                opts.file_type,
                all.len()
            ),
        );
        self.source_files = all;
        Ok(())
    }

    /// Splits source files across `advice_number` slices.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.options.is_none() {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "HdfsReaderJob::init must be called before split",
            ));
        }
        let slices = advice_number.max(1);
        if self.source_files.is_empty() {
            return Ok(Vec::new());
        }
        let chunk_size = self.source_files.len().div_ceil(slices);
        let mut out = Vec::new();
        for chunk in self.source_files.chunks(chunk_size) {
            let mut slice = self.config.clone();
            let _ = slice
                .set("sourceFiles", json!(chunk))
                .map_err(config_err_to_addax)?;
            out.push(slice);
        }
        Ok(out)
    }

    /// Job-level post hook.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Completed hdfsreader job");
        Ok(())
    }
}

/// Task executor for `hdfsreader`.
#[derive(Debug, Clone)]
pub struct HdfsReaderTask {
    options: ReaderOptions,
    source_files: Vec<String>,
    fs: HdfsFs,
}

impl HdfsReaderTask {
    /// Creates a new [`HdfsReaderTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = ReaderOptions::from_config(&config)?;
        let mut source_files = extract_string_list(&config, "sourceFiles")?;
        let loc = parse_hdfs_location(&options.default_fs, options.username.as_deref())?;
        let fs = HdfsFs::new(loc)?;
        if source_files.is_empty() {
            for p in &options.paths {
                source_files.extend(fs.list_files(p)?);
            }
        }
        Ok(Self {
            options,
            source_files,
            fs,
        })
    }

    /// Reads every assigned file and emits [`DefaultRecord`] rows into `emitter`.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut total = 0usize;
        for file_path in &self.source_files {
            logger.info(
                LOGGER_TASK,
                &format!("Reading {} ({})", file_path, self.options.file_type),
            );
            let raw = self.fs.read_file(file_path)?;
            let records = match self.options.file_type.as_str() {
                "PARQUET" => {
                    let (_, recs) = read_parquet(&raw)?;
                    recs
                }
                "ORC" => {
                    let (_, recs) = read_orc(&raw)?;
                    recs
                }
                "SEQ" => read_sequence_file(&raw, &self.options.field_delimiter)?,
                _ => {
                    let decoded = decompress_text(&raw, file_path, &self.options.compress)?;
                    let text = String::from_utf8(decoded).map_err(|err| {
                        AddaxException::new(
                            ErrorCode::EncodingError,
                            format!("invalid UTF-8 in '{file_path}': {err}"),
                        )
                    })?;
                    parse_delimited_records(
                        &text,
                        &self.options.field_delimiter,
                        &self.options.null_format,
                    )
                }
            };
            for rec in records {
                let projected = project_record(&rec, &self.options);
                emitter.send(projected)?;
                total += 1;
            }
        }
        logger.info(
            LOGGER_TASK,
            &format!("Finished hdfsreader task (emitted {total} records)"),
        );
        Ok(())
    }
}

fn decompress_text(raw: &[u8], path: &str, compress: &str) -> Result<Vec<u8>, AddaxException> {
    let effective = if !compress.is_empty() {
        compress
    } else if path.ends_with(".gz") {
        "gzip"
    } else if path.ends_with(".bz2") {
        "bzip2"
    } else if path.ends_with(".zst") {
        "zstd"
    } else {
        ""
    };
    match effective {
        "" | "none" => Ok(raw.to_vec()),
        "gzip" | "gz" => {
            let mut dec = GzDecoder::new(raw);
            let mut out = Vec::new();
            dec.read_to_end(&mut out)
                .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
            Ok(out)
        }
        "bzip2" | "bz2" => {
            let mut dec = BzDecoder::new(raw);
            let mut out = Vec::new();
            dec.read_to_end(&mut out)
                .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
            Ok(out)
        }
        "zstd" | "zst" => zstd::stream::decode_all(raw)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string())),
        "snappy" => snap::raw::Decoder::new()
            .decompress_vec(raw)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string())),
        other => Err(AddaxException::illegal_config_value("compress", other)),
    }
}

fn parse_delimited_records(text: &str, delimiter: &str, null_format: &str) -> Vec<DefaultRecord> {
    let mut out = Vec::new();
    for line in text.lines() {
        if line.is_empty() {
            continue;
        }
        let mut rec = DefaultRecord::new();
        for field in line.split(delimiter) {
            if field == null_format {
                rec.add_column(Column::from_string(None::<String>));
            } else {
                rec.add_column(Column::from_string(Some(field.to_owned())));
            }
        }
        out.push(rec);
    }
    out
}

fn project_record(rec: &DefaultRecord, opts: &ReaderOptions) -> DefaultRecord {
    if opts.wildcard {
        return rec.clone();
    }
    let mut out = DefaultRecord::new();
    for spec in &opts.columns {
        if let Some(ref c) = spec.constant {
            out.add_column(cast_string_col(Some(c.clone()), &spec.col_type));
        } else if let Some(idx) = spec.index {
            match rec.get_column(idx) {
                Some(col) => {
                    let typed = if opts.file_type == "TEXT"
                        || opts.file_type == "CSV"
                        || opts.file_type == "SEQ"
                    {
                        let s = col.as_string().ok().flatten();
                        cast_string_col(s, &spec.col_type)
                    } else {
                        col.clone()
                    };
                    out.add_column(typed);
                }
                None => out.add_column(Column::from_string(None::<String>)),
            }
        } else {
            out.add_column(Column::from_string(None::<String>));
        }
    }
    out
}

fn cast_string_col(val: Option<String>, col_type: &str) -> Column {
    let Some(s) = val else {
        return Column::from_string(None::<String>);
    };
    match col_type {
        "long" | "int" | "bigint" | "integer" => s.parse::<i64>().map_or_else(
            |_| Column::from_string(Some(s)),
            |v| Column::from_i64(Some(v)),
        ),
        "double" | "float" | "decimal" => s
            .parse::<f64>()
            .ok()
            .and_then(|v| Column::from_f64(Some(v)).ok())
            .unwrap_or_else(|| Column::from_string(Some(s))),
        "bool" | "boolean" => match s.to_ascii_lowercase().as_str() {
            "true" | "1" => Column::from_bool(Some(true)),
            "false" | "0" => Column::from_bool(Some(false)),
            _ => Column::from_string(Some(s)),
        },
        _ => Column::from_string(Some(s)),
    }
}
