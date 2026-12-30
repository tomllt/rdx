//! Local Excel workbook reader plugin ported from
//! `com.wgzhao.addax.plugin.reader.excelreader.ExcelReader`.
//!
//! Supports `.xlsx`, `.xlsm`, `.xlsb`, `.xls`, and `.ods` files via pure-Rust `calamine`.

use std::path::Path;

use calamine::{Data, Reader, open_workbook_auto};
use chrono::{Duration, NaiveDate, NaiveDateTime};
use rdx_config::{ConfigError, Configuration, ErrorCode as ConfigErrorCode};
use rdx_core_types::base::{constant, key};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnCast, DefaultRecord, TimestampValue};
use rdx_storage::{FileHelper, RecordEmitter, StorageLogger};
use serde_json::Value;

const JOB_LOGGER: &str = "ExcelReader$Job";
const TASK_LOGGER: &str = "ExcelReader$Task";
const EXCLUDE_PATTERN_KEY: &str = "excludePattern";
const SHEET_KEY: &str = "sheet";
const SHEET_NAME_KEY: &str = "sheetName";
const SHEET_INDEX_KEY: &str = "sheetIndex";

/// Target worksheet selector parsed from `sheet`, `sheetName`, or `sheetIndex`.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SheetSelector {
    Name(String),
    Index(usize),
}

impl Default for SheetSelector {
    fn default() -> Self {
        Self::Index(0)
    }
}

/// Supported target column types in `excelreader` configuration.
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
            "STRING" => Some(Self::String),
            "LONG" | "INT" | "INTEGER" | "BIGINT" => Some(Self::Long),
            "DOUBLE" | "FLOAT" | "DECIMAL" => Some(Self::Double),
            "BOOLEAN" | "BOOL" => Some(Self::Boolean),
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

/// Parsed column projection descriptor from the `column` configuration list.
#[derive(Debug, Clone)]
struct ColumnSpec {
    index: Option<usize>,
    value: Option<String>,
    col_type: ReaderColumnType,
    format: Option<String>,
}

/// Job-level coordinator mirroring `ExcelReader.Job`.
#[derive(Debug, Clone)]
pub struct ExcelReaderJob {
    origin_config: Configuration,
    paths: Vec<String>,
    source_files: Vec<String>,
}

impl ExcelReaderJob {
    /// Creates a new `ExcelReaderJob` wrapping the reader plugin parameter configuration.
    #[must_use]
    pub fn new(origin_config: Configuration) -> Self {
        Self {
            origin_config,
            paths: Vec::new(),
            source_files: Vec::new(),
        }
    }

    /// Validates `path`, `sheet`/`sheetName`/`sheetIndex`, `skipHeader`, and `column`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing or invalid configuration values.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        self.paths = parse_paths(&self.origin_config)?;
        let _ = parse_sheet_selector(&self.origin_config)?;
        let _ = self
            .origin_config
            .get_bool_or(key::SKIP_HEADER, constant::DEFAULT_SKIP_HEADER)
            .map_err(config_err_to_addax)?;
        let _ = parse_column_specs(&self.origin_config)?;
        Ok(())
    }

    /// Discovers source workbooks from configured paths, directories, or glob patterns.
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
                    "Cannot find any file in path: {:?}, assuring the path(s) exists and has right permission",
                    self.paths
                ),
            ));
        }

        logger.info(
            JOB_LOGGER,
            &format!(
                "The number of files to read is: [{}]",
                self.source_files.len()
            ),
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

    /// Post-job cleanup hook (no-op for local Excel files).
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

/// Task-level executor mirroring `ExcelReader.Task`.
#[derive(Debug, Clone)]
pub struct ExcelReaderTask {
    source_files: Vec<String>,
    sheet: SheetSelector,
    skip_header: bool,
    null_format: Option<String>,
    columns: Option<Vec<ColumnSpec>>,
}

impl ExcelReaderTask {
    /// Initializes an `ExcelReaderTask` from a split slice configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on invalid sheet, header, or column settings.
    pub fn new(slice_config: Configuration) -> Result<Self, AddaxException> {
        let source_files = slice_config
            .get_string_list(key::SOURCE_FILES)
            .map_err(config_err_to_addax)?;
        let sheet = parse_sheet_selector(&slice_config)?;
        let skip_header = slice_config
            .get_bool_or(key::SKIP_HEADER, constant::DEFAULT_SKIP_HEADER)
            .map_err(config_err_to_addax)?;
        let null_format = slice_config
            .get_string(key::NULL_FORMAT)
            .map_err(config_err_to_addax)?;
        let columns = parse_column_specs(&slice_config)?;

        Ok(Self {
            source_files,
            sheet,
            skip_header,
            null_format,
            columns,
        })
    }

    /// Reads all assigned Excel workbooks and emits parsed [`DefaultRecord`]s to `emitter`.
    ///
    /// Row-level cell conversion failures, out-of-range indices, and Excel formula error cells
    /// are routed to `emitter.dirty(...)` without aborting the remaining rows.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if a workbook file does not exist (`ConfigError`), cannot be
    /// opened (`IoError`), does not contain the requested sheet (`ConfigError`), or if
    /// `emitter.send(...)` returns a fatal error.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        for file_path in &self.source_files {
            logger.info(TASK_LOGGER, &format!("Begin to read file {file_path}"));
            let path = Path::new(file_path);
            if !path.exists() {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!("The Excel file '{file_path}' does not exist"),
                ));
            }
            if !path.is_file() {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!("The path '{file_path}' is not a regular file"),
                ));
            }

            let mut workbook = open_workbook_auto(path).map_err(|err| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!("Failed to open Excel workbook '{file_path}': {err}"),
                )
            })?;

            let sheet_names: Vec<String> = workbook.sheet_names().to_vec();
            let target_sheet = resolve_sheet_name(&self.sheet, &sheet_names, file_path)?;

            let range = workbook.worksheet_range(&target_sheet).map_err(|err| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!(
                        "Failed to read sheet '{target_sheet}' from workbook '{file_path}': {err}"
                    ),
                )
            })?;

            let mut header_pending = self.skip_header;
            for row in range.rows() {
                if header_pending {
                    header_pending = false;
                    continue;
                }
                self.emit_row(row, emitter, logger)?;
            }
        }
        Ok(())
    }

    fn emit_row(
        &self,
        row: &[Data],
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut record = DefaultRecord::new();

        let Some(specs) = self.columns.as_deref() else {
            for cell in row {
                match convert_wildcard_cell(cell, self.null_format.as_deref()) {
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
            let converted = if let Some(const_val) = spec.value.as_deref() {
                convert_str_to_column(
                    const_val,
                    spec.col_type,
                    spec.format.as_deref(),
                    self.null_format.as_deref(),
                )
            } else if let Some(idx) = spec.index {
                match row.get(idx) {
                    Some(cell) => convert_data_to_column(
                        cell,
                        spec.col_type,
                        spec.format.as_deref(),
                        self.null_format.as_deref(),
                    ),
                    None => Err(format!(
                        "The column index [{idx}] is out of range [{}]",
                        row.len()
                    )),
                }
            } else {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    "Column specification requires either 'index' or 'value'",
                ));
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

fn parse_paths(conf: &Configuration) -> Result<Vec<String>, AddaxException> {
    let raw_path = conf.get(key::PATH).map_err(config_err_to_addax)?;
    let Some(val) = raw_path else {
        return Err(AddaxException::new(
            ErrorCode::RequiredValue,
            "The required item 'path' is not found",
        ));
    };

    if val.is_array() {
        let paths = conf
            .get_string_list(key::PATH)
            .map_err(config_err_to_addax)?;
        if paths.is_empty() || paths.iter().all(|p| p.trim().is_empty()) {
            return Err(AddaxException::new(
                ErrorCode::RequiredValue,
                "The required item 'path' is not found",
            ));
        }
        return Ok(paths);
    }

    let single = conf.get_string(key::PATH).map_err(config_err_to_addax)?;
    match single {
        Some(s) if !s.trim().is_empty() => Ok(vec![s]),
        _ => Err(AddaxException::new(
            ErrorCode::RequiredValue,
            "The required item 'path' is not found",
        )),
    }
}

fn parse_sheet_selector(conf: &Configuration) -> Result<SheetSelector, AddaxException> {
    if let Some(raw_sheet) = conf.get(SHEET_KEY).map_err(config_err_to_addax)? {
        return match raw_sheet {
            Value::String(name) => {
                if name.trim().is_empty() {
                    Err(AddaxException::illegal_config_value(SHEET_KEY, name))
                } else {
                    Ok(SheetSelector::Name(name.clone()))
                }
            }
            Value::Number(num) => {
                let idx_i64 = num
                    .as_i64()
                    .ok_or_else(|| AddaxException::illegal_config_value(SHEET_KEY, num))?;
                let idx = usize::try_from(idx_i64)
                    .map_err(|_| AddaxException::illegal_config_value(SHEET_KEY, idx_i64))?;
                Ok(SheetSelector::Index(idx))
            }
            other => Err(AddaxException::illegal_config_value(SHEET_KEY, other)),
        };
    }

    if let Some(name) = conf
        .get_string(SHEET_NAME_KEY)
        .map_err(config_err_to_addax)?
        .filter(|s| !s.trim().is_empty())
    {
        return Ok(SheetSelector::Name(name));
    }

    if let Some(idx_i32) = conf.get_int(SHEET_INDEX_KEY).map_err(config_err_to_addax)? {
        let idx = usize::try_from(idx_i32)
            .map_err(|_| AddaxException::illegal_config_value(SHEET_INDEX_KEY, idx_i32))?;
        return Ok(SheetSelector::Index(idx));
    }

    Ok(SheetSelector::default())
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
            .ok_or_else(|| AddaxException::missing_config(key::TYPE))?;
        let col_type = ReaderColumnType::parse(&raw_type).ok_or_else(|| {
            AddaxException::new(
                ErrorCode::NotSupportType,
                format!("Unsupported column type [{raw_type}]"),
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

        let value = obj.get(key::VALUE).and_then(json_scalar_to_string);
        let format = obj
            .get(key::FORMAT)
            .and_then(json_scalar_to_string)
            .filter(|s| !s.trim().is_empty());

        if index.is_none() && value.is_none() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "You must configure one of 'index' or 'value' for each column",
            ));
        }
        if index.is_some() && value.is_some() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "You can ONLY specify one of 'index' or 'value' for each column",
            ));
        }

        specs.push(ColumnSpec {
            index,
            value,
            col_type,
            format,
        });
    }

    Ok(Some(specs))
}

fn resolve_sheet_name(
    selector: &SheetSelector,
    sheet_names: &[String],
    file_path: &str,
) -> Result<String, AddaxException> {
    match selector {
        SheetSelector::Name(name) => {
            if sheet_names.iter().any(|s| s == name) {
                Ok(name.clone())
            } else {
                Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!(
                        "Sheet '{name}' not found in workbook '{file_path}' (available sheets: {sheet_names:?})"
                    ),
                ))
            }
        }
        SheetSelector::Index(idx) => sheet_names.get(*idx).cloned().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!(
                    "Sheet index [{idx}] out of range for workbook '{file_path}' (total sheets: {})",
                    sheet_names.len()
                ),
            )
        }),
    }
}

fn convert_wildcard_cell(cell: &Data, null_format: Option<&str>) -> Result<Column, String> {
    match cell {
        Data::Empty => Ok(Column::null_string()),
        Data::Int(v) => {
            if null_format.is_some_and(|nf| nf == v.to_string()) {
                Ok(Column::null_string())
            } else {
                Ok(Column::from_i64(Some(*v)))
            }
        }
        Data::Float(v) => {
            if null_format.is_some_and(|nf| nf == v.to_string()) {
                return Ok(Column::null_string());
            }
            if v.is_finite() {
                Column::from_f64(Some(*v))
                    .map_err(|err| format!("Failed to convert float [{v}]: {err}"))
            } else {
                Ok(Column::from_string(Some(v.to_string())))
            }
        }
        Data::String(s) | Data::DateTimeIso(s) | Data::DurationIso(s) => {
            if null_format.is_some_and(|nf| nf == s) {
                Ok(Column::null_string())
            } else {
                Ok(Column::from_string(Some(s.as_str())))
            }
        }
        Data::Bool(b) => {
            let text = if *b { "true" } else { "false" };
            if null_format.is_some_and(|nf| nf == text) {
                Ok(Column::null_string())
            } else {
                Ok(Column::from_bool(Some(*b)))
            }
        }
        Data::DateTime(dt) => {
            let serial = dt.as_f64();
            if let Some(ndt) = excel_serial_to_naive_datetime(serial) {
                Ok(Column::date_from_naive_datetime(Some(ndt)))
            } else {
                Column::from_f64(Some(serial))
                    .map_err(|err| format!("Failed to convert Excel datetime [{serial}]: {err}"))
            }
        }
        Data::Error(err) => Err(format!("Excel cell error: {err}")),
    }
}

fn convert_data_to_column(
    cell: &Data,
    col_type: ReaderColumnType,
    format: Option<&str>,
    null_format: Option<&str>,
) -> Result<Column, String> {
    match cell {
        Data::Empty => Ok(null_column_for(col_type)),
        Data::Error(err) => Err(format!("Excel cell error: {err}")),
        Data::String(s) | Data::DateTimeIso(s) | Data::DurationIso(s) => {
            convert_str_to_column(s, col_type, format, null_format)
        }
        Data::Int(v) => {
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
                ReaderColumnType::Bytes => Ok(Column::from_bytes(Some(v.to_string().into_bytes()))),
            }
        }
        Data::Float(v) => {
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
                ReaderColumnType::Date => {
                    let ndt = excel_serial_to_naive_datetime(*v)
                        .ok_or_else(|| format!("Cast value [{v}] to type [DATE] failure"))?;
                    Ok(Column::date_from_naive_datetime(Some(ndt)))
                }
                ReaderColumnType::Timestamp => {
                    let ndt = excel_serial_to_naive_datetime(*v)
                        .ok_or_else(|| format!("Cast value [{v}] to type [TIMESTAMP] failure"))?;
                    let ts = Column::date_from_naive_datetime(Some(ndt))
                        .as_timestamp()
                        .map_err(|_| format!("Cast value [{v}] to type [TIMESTAMP] failure"))?;
                    Ok(Column::from_timestamp(ts))
                }
                ReaderColumnType::Bytes => Ok(Column::from_bytes(Some(v.to_string().into_bytes()))),
            }
        }
        Data::Bool(b) => {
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
        Data::DateTime(dt) => {
            let serial = dt.as_f64();
            let ndt = excel_serial_to_naive_datetime(serial).ok_or_else(|| {
                format!(
                    "Cast Excel datetime [{serial}] to type [{}] failure",
                    col_type.canonical_name()
                )
            })?;
            match col_type {
                ReaderColumnType::Date => Ok(Column::date_from_naive_datetime(Some(ndt))),
                ReaderColumnType::Timestamp => {
                    let ts = Column::date_from_naive_datetime(Some(ndt))
                        .as_timestamp()
                        .map_err(|_| {
                            format!("Cast Excel datetime [{serial}] to type [TIMESTAMP] failure")
                        })?;
                    Ok(Column::from_timestamp(ts))
                }
                ReaderColumnType::String => Ok(Column::from_string(Some(
                    ndt.format("%Y-%m-%d %H:%M:%S").to_string(),
                ))),
                ReaderColumnType::Double => Column::from_f64(Some(serial)).map_err(|_| {
                    format!("Cast Excel datetime [{serial}] to type [DOUBLE] failure")
                }),
                ReaderColumnType::Long => {
                    let ms = Column::date_from_naive_datetime(Some(ndt))
                        .as_long()
                        .map_err(|_| {
                            format!("Cast Excel datetime [{serial}] to type [LONG] failure")
                        })?;
                    Ok(Column::from_i64(ms))
                }
                ReaderColumnType::Boolean | ReaderColumnType::Bytes => Err(format!(
                    "Cast Excel datetime [{serial}] to type [{}] failure",
                    col_type.canonical_name()
                )),
            }
        }
    }
}

fn convert_str_to_column(
    raw: &str,
    col_type: ReaderColumnType,
    format: Option<&str>,
    null_format: Option<&str>,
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
        ReaderColumnType::Bytes => Ok(Column::from_bytes(Some(raw.as_bytes().to_vec()))),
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

fn excel_serial_to_naive_datetime(serial: f64) -> Option<NaiveDateTime> {
    if !serial.is_finite() {
        return None;
    }
    let whole_days = serial.trunc();
    if !(-3_000_000.0..=3_000_000.0).contains(&whole_days) {
        return None;
    }
    let days = whole_days as i64;
    let frac = serial - whole_days;
    let millis = (frac * 86_400_000.0).round() as i64;
    let epoch = NaiveDate::from_ymd_opt(1899, 12, 30)?.and_hms_opt(0, 0, 0)?;
    epoch.checked_add_signed(Duration::days(days) + Duration::milliseconds(millis))
}

fn json_scalar_to_string(v: &Value) -> Option<String> {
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
