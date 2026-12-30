//! Local dBASE III/IV (`.dbf`) file reader plugin ported from
//! `com.wgzhao.addax.plugin.reader.dbfreader.DbfReader`.

use std::fs::File;
use std::io::BufReader;
use std::path::Path;

use encoding_rs::Encoding;
use rdx_config::{ConfigError, Configuration, ErrorCode as ConfigErrorCode};
use rdx_core_types::base::{constant, key};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnCast, DefaultRecord, TimestampValue};
use rdx_storage::{FileHelper, RecordEmitter, StorageLogger};
use serde_json::Value;

use crate::dbf_codec::{
    DbfFieldSpec, DbfFieldType, DbfReader, DbfValue, encode_text, resolve_encoding,
};

const JOB_LOGGER: &str = "DbfReader$Job";
const TASK_LOGGER: &str = "DbfReader$Task";
const EXCLUDE_PATTERN_KEY: &str = "excludePattern";

/// Supported target column types in `dbfreader` configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReaderColumnType {
    String,
    Long,
    Double,
    Boolean,
    Date,
    Timestamp,
    Bytes,
}

impl ReaderColumnType {
    fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "STRING" | "CHAR" | "CHARACTER" => Some(Self::String),
            "LONG" | "INT" | "INTEGER" | "BIGINT" => Some(Self::Long),
            "DOUBLE" | "FLOAT" | "DECIMAL" | "NUMERIC" => Some(Self::Double),
            "BOOLEAN" | "BOOL" | "LOGICAL" => Some(Self::Boolean),
            "DATE" | "DATETIME" => Some(Self::Date),
            "TIMESTAMP" => Some(Self::Timestamp),
            "BYTES" | "BINARY" => Some(Self::Bytes),
            _ => None,
        }
    }

    const fn canonical_name(self) -> &'static str {
        match self {
            Self::String => "STRING",
            Self::Long => "LONG",
            Self::Double => "DOUBLE",
            Self::Boolean => "BOOLEAN",
            Self::Date => "DATE",
            Self::Timestamp => "TIMESTAMP",
            Self::Bytes => "BYTES",
        }
    }
}

/// Source selector for an explicit column entry.
#[derive(Debug, Clone)]
enum ColumnSource {
    Index(usize),
    Name(String),
    Constant(String),
}

/// Parsed column projection descriptor from the `column` configuration list.
#[derive(Debug, Clone)]
struct ColumnSpec {
    source: ColumnSource,
    col_type: ReaderColumnType,
    format: Option<String>,
}

/// Column selector resolved against a concrete DBF file's header fields.
#[derive(Debug, Clone)]
enum ResolvedSource {
    FieldIndex(usize),
    Constant(String),
}

struct ResolvedColumnSpec {
    source: ResolvedSource,
    col_type: ReaderColumnType,
    format: Option<String>,
}

/// Job-level coordinator mirroring `DbfReader.Job`.
#[derive(Debug, Clone)]
pub struct DbfReaderJob {
    origin_config: Configuration,
    paths: Vec<String>,
    source_files: Vec<String>,
}

impl DbfReaderJob {
    /// Creates a new `DbfReaderJob` wrapping the reader plugin parameter configuration.
    #[must_use]
    pub fn new(origin_config: Configuration) -> Self {
        Self {
            origin_config,
            paths: Vec::new(),
            source_files: Vec::new(),
        }
    }

    /// Validates `path`, `encoding`, and `column` configuration parameters.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing or invalid configuration values.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        self.paths = parse_paths(&self.origin_config)?;
        let encoding = self
            .origin_config
            .get_unnecessary_value(key::ENCODING, constant::DEFAULT_ENCODING)
            .map_err(config_err_to_addax)?;
        let _ = resolve_encoding(&encoding)?;
        let _ = parse_column_specs(&self.origin_config)?;
        Ok(())
    }

    /// Discovers source `.dbf` files from configured paths, directories, or glob patterns.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if no matching files are found.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let exclude_pattern = self
            .origin_config
            .get_string(EXCLUDE_PATTERN_KEY)
            .map_err(config_err_to_addax)?;
        self.source_files =
            FileHelper::build_source_targets(&self.paths, exclude_pattern.as_deref(), logger);

        if self.source_files.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!(
                    "Cannot find any DBF file in path: {:?}, assuring the path(s) exists and has right permission",
                    self.paths
                ),
            ));
        }

        logger.info(
            JOB_LOGGER,
            &format!("{} file(s) to be read", self.source_files.len()),
        );
        Ok(())
    }

    /// Splits discovered source files into at most `advice_number` task slice configurations.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if setting `sourceFiles` on a cloned configuration fails.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        let split_number = self.source_files.len().min(advice_number.max(1));
        let grouped = FileHelper::split_source_files(&self.source_files, split_number);
        let mut splits = Vec::with_capacity(grouped.len());
        for files in grouped {
            let mut slice_conf = self.origin_config.clone();
            let json_files = Value::Array(files.into_iter().map(Value::String).collect());
            slice_conf
                .set(key::SOURCE_FILES, json_files)
                .map_err(config_err_to_addax)?;
            splits.push(slice_conf);
        }
        Ok(splits)
    }

    /// Post-job cleanup hook (no-op for local DBF files).
    ///
    /// # Errors
    ///
    /// Always returns `Ok(())`.
    pub fn post(&mut self, _logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Returns the resolved list of source files after [`Self::prepare`].
    #[must_use]
    pub fn source_files(&self) -> &[String] {
        &self.source_files
    }

    /// Returns a reference to the underlying job configuration.
    #[must_use]
    pub const fn config(&self) -> &Configuration {
        &self.origin_config
    }
}

/// Task-level executor mirroring `DbfReader.Task`.
#[derive(Debug, Clone)]
pub struct DbfReaderTask {
    source_files: Vec<String>,
    encoding: &'static Encoding,
    null_format: Option<String>,
    columns: Option<Vec<ColumnSpec>>,
}

impl DbfReaderTask {
    /// Initializes a `DbfReaderTask` from a split slice configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on unsupported encoding or invalid column specifications.
    pub fn new(slice_config: Configuration) -> Result<Self, AddaxException> {
        let source_files = slice_config
            .get_string_list(key::SOURCE_FILES)
            .map_err(config_err_to_addax)?;
        let encoding_name = slice_config
            .get_unnecessary_value(key::ENCODING, constant::DEFAULT_ENCODING)
            .map_err(config_err_to_addax)?;
        let encoding = resolve_encoding(&encoding_name)?;
        let null_format = slice_config
            .get_string(key::NULL_FORMAT)
            .map_err(config_err_to_addax)?;
        let columns = parse_column_specs(&slice_config)?;

        Ok(Self {
            source_files,
            encoding,
            null_format,
            columns,
        })
    }

    /// Reads all assigned `.dbf` files and emits parsed [`DefaultRecord`]s to `emitter`.
    ///
    /// Row-level conversion errors are routed to `emitter.dirty(...)` without aborting
    /// the remaining rows.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if a file is missing (`ConfigError`), cannot be opened or
    /// has a corrupt header (`IoError`), has an out-of-bounds index or unknown column name
    /// (`IllegalValue`), or if `emitter.send(...)` returns a fatal error.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        for file_path in &self.source_files {
            if file_path.trim().is_empty() {
                logger.warn(TASK_LOGGER, "source file name is blank, continue...");
                continue;
            }
            logger.info(TASK_LOGGER, &format!("begin reading file : [{file_path}]"));

            let path = Path::new(file_path);
            if !path.exists() {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!("The DBF file '{file_path}' does not exist"),
                ));
            }
            if !path.is_file() {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!("The path '{file_path}' is not a regular file"),
                ));
            }

            let file = File::open(path).map_err(|err| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!("Failed to open DBF file '{file_path}': {err}"),
                )
            })?;
            let mut reader = DbfReader::new(BufReader::new(file), self.encoding)?;
            let fields = reader.fields().to_vec();

            let resolved_specs = match self.columns.as_deref() {
                Some(specs) => Some(resolve_specs(specs, &fields, file_path)?),
                None => None,
            };

            while let Some(values) = reader.next_record()? {
                self.emit_row(&values, &fields, resolved_specs.as_deref(), emitter, logger)?;
            }
        }
        Ok(())
    }

    fn emit_row(
        &self,
        values: &[DbfValue],
        fields: &[DbfFieldSpec],
        resolved_specs: Option<&[ResolvedColumnSpec]>,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut record = DefaultRecord::new();

        let Some(specs) = resolved_specs else {
            for (val, field) in values.iter().zip(fields.iter()) {
                match convert_wildcard_value(val, field, self.null_format.as_deref()) {
                    Ok(col) => record.add_column(col),
                    Err(msg) => {
                        logger.error(TASK_LOGGER, &msg);
                        emitter.dirty(Some(record), &msg);
                        return Ok(());
                    }
                }
            }
            return emitter.send(record);
        };

        for spec in specs {
            let converted = match &spec.source {
                ResolvedSource::Constant(const_val) => convert_str_to_column(
                    const_val,
                    spec.col_type,
                    spec.format.as_deref(),
                    self.null_format.as_deref(),
                    self.encoding,
                ),
                ResolvedSource::FieldIndex(idx) => match values.get(*idx) {
                    Some(val) => convert_dbf_value_to_column(
                        val,
                        spec.col_type,
                        spec.format.as_deref(),
                        self.null_format.as_deref(),
                        self.encoding,
                    ),
                    None => Err(format!(
                        "The column index [{idx}] is out of range [{}]",
                        values.len()
                    )),
                },
            };

            match converted {
                Ok(col) => record.add_column(col),
                Err(msg) => {
                    logger.error(TASK_LOGGER, &msg);
                    emitter.dirty(Some(record), &msg);
                    return Ok(());
                }
            }
        }

        emitter.send(record)
    }
}

fn resolve_specs(
    specs: &[ColumnSpec],
    fields: &[DbfFieldSpec],
    file_path: &str,
) -> Result<Vec<ResolvedColumnSpec>, AddaxException> {
    let mut resolved = Vec::with_capacity(specs.len());
    for spec in specs {
        let source = match &spec.source {
            ColumnSource::Constant(val) => ResolvedSource::Constant(val.clone()),
            ColumnSource::Index(idx) => {
                if *idx >= fields.len() {
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!(
                            "Column index {idx} is out of bounds for DBF file '{file_path}' with {} field(s)",
                            fields.len()
                        ),
                    ));
                }
                ResolvedSource::FieldIndex(*idx)
            }
            ColumnSource::Name(name) => {
                let idx = fields
                    .iter()
                    .position(|f| f.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| {
                        AddaxException::new(
                            ErrorCode::IllegalValue,
                            format!("Column name '{name}' not found in DBF file '{file_path}'"),
                        )
                    })?;
                ResolvedSource::FieldIndex(idx)
            }
        };
        resolved.push(ResolvedColumnSpec {
            source,
            col_type: spec.col_type,
            format: spec.format.clone(),
        });
    }
    Ok(resolved)
}

fn parse_paths(conf: &Configuration) -> Result<Vec<String>, AddaxException> {
    let raw_path = conf.get(key::PATH).map_err(config_err_to_addax)?;
    let Some(val) = raw_path else {
        return Err(AddaxException::new(
            ErrorCode::RequiredValue,
            "The parameter 'path' is required.",
        ));
    };

    if val.is_array() {
        let paths = conf
            .get_string_list(key::PATH)
            .map_err(config_err_to_addax)?;
        if paths.is_empty() || paths.iter().all(|p| p.trim().is_empty()) {
            return Err(AddaxException::new(
                ErrorCode::RequiredValue,
                "Nothing to read due to no file path specified.",
            ));
        }
        return Ok(paths);
    }

    let single = conf.get_string(key::PATH).map_err(config_err_to_addax)?;
    match single {
        Some(s) if !s.trim().is_empty() => Ok(vec![s]),
        _ => Err(AddaxException::new(
            ErrorCode::RequiredValue,
            "The parameter 'path' is required.",
        )),
    }
}

fn parse_column_specs(conf: &Configuration) -> Result<Option<Vec<ColumnSpec>>, AddaxException> {
    let Some(raw_list) = conf.get_list(key::COLUMN).map_err(config_err_to_addax)? else {
        return Ok(None);
    };
    if raw_list.is_empty() {
        return Ok(None);
    }
    if raw_list.len() == 1
        && let Some(s) = raw_list[0].as_str()
        && (s == "*" || s == "'*'")
    {
        return Ok(None);
    }

    let mut specs = Vec::with_capacity(raw_list.len());
    for item in raw_list {
        let Some(obj) = item.as_object() else {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "Column entry in [column] must be a JSON object",
            ));
        };

        let raw_type = obj
            .get(key::TYPE)
            .and_then(json_scalar_to_string)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                AddaxException::new(ErrorCode::NotSupportType, "Column type must not be blank")
            })?;
        let col_type = ReaderColumnType::parse(&raw_type).ok_or_else(|| {
            AddaxException::new(
                ErrorCode::NotSupportType,
                format!("Unsupported column type: '{raw_type}'"),
            )
        })?;

        let index = match obj.get(key::INDEX) {
            None | Some(Value::Null) => None,
            Some(Value::Number(n)) => {
                let i = n
                    .as_i64()
                    .ok_or_else(|| AddaxException::illegal_config_value(key::INDEX, n))?;
                let u = usize::try_from(i)
                    .map_err(|_| AddaxException::illegal_config_value(key::INDEX, i))?;
                Some(u)
            }
            Some(Value::String(s)) => {
                let i: i64 = s
                    .parse()
                    .map_err(|_| AddaxException::illegal_config_value(key::INDEX, s))?;
                let u = usize::try_from(i)
                    .map_err(|_| AddaxException::illegal_config_value(key::INDEX, i))?;
                Some(u)
            }
            Some(other) => {
                return Err(AddaxException::illegal_config_value(key::INDEX, other));
            }
        };

        let name = obj
            .get(key::NAME)
            .and_then(json_scalar_to_string)
            .filter(|s| !s.trim().is_empty());
        let value = obj.get(key::VALUE).and_then(json_scalar_to_string);
        let format = obj
            .get(key::FORMAT)
            .and_then(json_scalar_to_string)
            .filter(|s| !s.trim().is_empty());

        let selector_count = usize::from(index.is_some())
            + usize::from(name.is_some())
            + usize::from(value.is_some());
        if selector_count == 0 {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "You must configure one of 'index', 'name', or 'value' for each column",
            ));
        }
        if selector_count > 1 {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "You can ONLY specify one of 'index', 'name', or 'value' for each column",
            ));
        }

        let source = if let Some(idx) = index {
            ColumnSource::Index(idx)
        } else if let Some(field_name) = name {
            ColumnSource::Name(field_name)
        } else {
            // INFALLIBLE: selector_count == 1 with index=None and name=None guarantees value=Some
            ColumnSource::Constant(value.unwrap_or_default())
        };

        specs.push(ColumnSpec {
            source,
            col_type,
            format,
        });
    }

    Ok(Some(specs))
}

fn convert_wildcard_value(
    val: &DbfValue,
    field: &DbfFieldSpec,
    null_format: Option<&str>,
) -> Result<Column, String> {
    let default_type = match field.field_type {
        DbfFieldType::Character => ReaderColumnType::String,
        DbfFieldType::Numeric => {
            if field.decimal_count > 0 {
                ReaderColumnType::Double
            } else {
                ReaderColumnType::Long
            }
        }
        DbfFieldType::Float | DbfFieldType::Double => ReaderColumnType::Double,
        DbfFieldType::Logical => ReaderColumnType::Boolean,
        DbfFieldType::Date => ReaderColumnType::Date,
        DbfFieldType::Integer => ReaderColumnType::Long,
    };

    match val {
        DbfValue::Null => Ok(null_column_for(default_type)),
        DbfValue::Character(s) => {
            if null_format.is_some_and(|nf| nf == s) {
                Ok(Column::null_string())
            } else {
                Ok(Column::from_string(Some(s.as_str())))
            }
        }
        DbfValue::Integer(v) => {
            if null_format.is_some_and(|nf| nf == v.to_string()) {
                Ok(Column::null_long())
            } else {
                Ok(Column::from_i64(Some(*v)))
            }
        }
        DbfValue::Float(v) => {
            if null_format.is_some_and(|nf| nf == v.to_string()) {
                return Ok(Column::null_double());
            }
            if v.is_finite() {
                Column::from_f64(Some(*v))
                    .map_err(|err| format!("Failed to convert float [{v}]: {err}"))
            } else {
                Ok(Column::from_string(Some(v.to_string())))
            }
        }
        DbfValue::Logical(b) => {
            let text = if *b { "true" } else { "false" };
            if null_format.is_some_and(|nf| nf == text) {
                Ok(Column::null_bool())
            } else {
                Ok(Column::from_bool(Some(*b)))
            }
        }
        DbfValue::Date(d) => Ok(Column::date_from_naive_date(Some(*d))),
    }
}

fn convert_dbf_value_to_column(
    val: &DbfValue,
    col_type: ReaderColumnType,
    format: Option<&str>,
    null_format: Option<&str>,
    encoding: &'static Encoding,
) -> Result<Column, String> {
    match val {
        DbfValue::Null => Ok(null_column_for(col_type)),
        DbfValue::Character(s) => convert_str_to_column(s, col_type, format, null_format, encoding),
        DbfValue::Integer(v) => {
            if null_format.is_some_and(|nf| nf == v.to_string()) {
                return Ok(null_column_for(col_type));
            }
            match col_type {
                ReaderColumnType::Long => Ok(Column::from_i64(Some(*v))),
                ReaderColumnType::Double => Ok(Column::from_double_i64(Some(*v))),
                ReaderColumnType::String => Ok(Column::from_string(Some(v.to_string()))),
                ReaderColumnType::Boolean => Ok(Column::from_bool(Some(*v != 0))),
                ReaderColumnType::Date => Ok(Column::date_from_epoch_millis(Some(*v))),
                ReaderColumnType::Timestamp => Ok(Column::from_timestamp_millis(*v)),
                ReaderColumnType::Bytes => Ok(Column::from_bytes(Some(encode_text(
                    &v.to_string(),
                    encoding,
                )))),
            }
        }
        DbfValue::Float(v) => {
            if null_format.is_some_and(|nf| nf == v.to_string()) {
                return Ok(null_column_for(col_type));
            }
            match col_type {
                ReaderColumnType::Long => {
                    if !v.is_finite() {
                        return Err(format!("Cast value [{v}] to type [LONG] failure"));
                    }
                    Column::from_long_str(Some(&v.to_string()))
                        .map_err(|_| format!("Cast value [{v}] to type [LONG] failure"))
                }
                ReaderColumnType::Double => Column::from_f64(Some(*v))
                    .map_err(|_| format!("Cast value [{v}] to type [DOUBLE] failure")),
                ReaderColumnType::String => Ok(Column::from_string(Some(v.to_string()))),
                ReaderColumnType::Boolean => {
                    if !v.is_finite() {
                        return Err(format!("Cast value [{v}] to type [BOOLEAN] failure"));
                    }
                    Ok(Column::from_bool(Some(*v != 0.0)))
                }
                ReaderColumnType::Bytes => Ok(Column::from_bytes(Some(encode_text(
                    &v.to_string(),
                    encoding,
                )))),
                ReaderColumnType::Date | ReaderColumnType::Timestamp => Err(format!(
                    "Cast value [{v}] to type [{}] failure",
                    col_type.canonical_name()
                )),
            }
        }
        DbfValue::Logical(b) => {
            let text = if *b { "true" } else { "false" };
            if null_format.is_some_and(|nf| nf == text) {
                return Ok(null_column_for(col_type));
            }
            match col_type {
                ReaderColumnType::Boolean => Ok(Column::from_bool(Some(*b))),
                ReaderColumnType::String => Ok(Column::from_string(Some(text))),
                ReaderColumnType::Long => Ok(Column::from_i64(Some(i64::from(*b)))),
                ReaderColumnType::Double => Column::from_f64(Some(if *b { 1.0 } else { 0.0 }))
                    .map_err(|_| format!("Cast value [{b}] to type [DOUBLE] failure")),
                ReaderColumnType::Date | ReaderColumnType::Timestamp | ReaderColumnType::Bytes => {
                    Err(format!(
                        "Cast value [{b}] to type [{}] failure",
                        col_type.canonical_name()
                    ))
                }
            }
        }
        DbfValue::Date(d) => match col_type {
            ReaderColumnType::Date => Ok(Column::date_from_naive_date(Some(*d))),
            ReaderColumnType::Timestamp => {
                let ts = Column::date_from_naive_date(Some(*d))
                    .as_timestamp()
                    .map_err(|_| format!("Cast date [{d}] to type [TIMESTAMP] failure"))?;
                Ok(Column::from_timestamp(ts))
            }
            ReaderColumnType::String => {
                Ok(Column::from_string(Some(d.format("%Y-%m-%d").to_string())))
            }
            ReaderColumnType::Long => {
                let ms = Column::date_from_naive_date(Some(*d))
                    .as_long()
                    .map_err(|_| format!("Cast date [{d}] to type [LONG] failure"))?;
                Ok(Column::from_i64(ms))
            }
            ReaderColumnType::Double | ReaderColumnType::Boolean | ReaderColumnType::Bytes => {
                Err(format!(
                    "Cast date [{d}] to type [{}] failure",
                    col_type.canonical_name()
                ))
            }
        },
    }
}

fn convert_str_to_column(
    raw: &str,
    col_type: ReaderColumnType,
    format: Option<&str>,
    null_format: Option<&str>,
    encoding: &'static Encoding,
) -> Result<Column, String> {
    if null_format.is_some_and(|nf| nf == raw) {
        return Ok(null_column_for(col_type));
    }

    let result = match col_type {
        ReaderColumnType::String => Ok(Column::from_string(Some(raw))),
        ReaderColumnType::Long => Column::from_long_str(Some(raw)).map_err(|_| ()),
        ReaderColumnType::Double => {
            let col = Column::from_double_str(Some(raw));
            col.as_double().map(|_| col).map_err(|_| ())
        }
        ReaderColumnType::Boolean => Column::from_bool_str(Some(raw)).map_err(|_| ()),
        ReaderColumnType::Date => {
            let cast_cfg = ColumnCast::current();
            ColumnCast::parse_date_column(Some(raw), format, &cast_cfg).map_err(|_| ())
        }
        ReaderColumnType::Timestamp => TimestampValue::parse_java_str(raw)
            .map(|ts| Column::from_timestamp(Some(ts)))
            .map_err(|_| ()),
        ReaderColumnType::Bytes => Ok(Column::from_bytes(Some(encode_text(raw, encoding)))),
    };

    result.map_err(|()| {
        format!(
            "Cast value [{raw}] to type [{}] failure",
            col_type.canonical_name()
        )
    })
}

const fn null_column_for(col_type: ReaderColumnType) -> Column {
    match col_type {
        ReaderColumnType::String => Column::null_string(),
        ReaderColumnType::Long => Column::null_long(),
        ReaderColumnType::Double => Column::null_double(),
        ReaderColumnType::Boolean => Column::null_bool(),
        ReaderColumnType::Date => Column::null_date(),
        ReaderColumnType::Timestamp => Column::null_timestamp(),
        ReaderColumnType::Bytes => Column::null_bytes(),
    }
}

pub(crate) fn json_scalar_to_string(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Number(n) => Some(n.to_string()),
        Value::Array(_) | Value::Object(_) => Some(v.to_string()),
    }
}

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
