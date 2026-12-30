//! Local dBASE III/IV (`.dbf`) file writer plugin ported from
//! `com.wgzhao.addax.plugin.writer.dbfwriter.DbfWriter`.

use std::fs::{self, OpenOptions};
use std::io::BufWriter;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Local, NaiveDate};
use encoding_rs::Encoding;
use rdx_config::Configuration;
use rdx_core_types::base::{constant, key};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnCast, ColumnType};
use rdx_storage::{RecordStream, StorageLogger, split_configs};
use serde_json::Value;

use crate::dbf_codec::{DbfFieldSpec, DbfFieldType, DbfValue, DbfWriter, resolve_encoding};
use crate::dbf_reader::{config_err_to_addax, json_scalar_to_string};

const JOB_LOGGER: &str = "DbfWriter$Job";
const TASK_LOGGER: &str = "DbfWriter$Task";
const DEFAULT_WRITE_MODE: &str = "truncate";

/// Supported `writeMode` values for `dbfwriter`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DbfWriteMode {
    Truncate,
    Overwrite,
    NonConflict,
}

impl DbfWriteMode {
    fn parse(raw: &str) -> Result<Self, AddaxException> {
        match raw.trim() {
            "truncate" => Ok(Self::Truncate),
            "overwrite" => Ok(Self::Overwrite),
            "nonConflict" => Ok(Self::NonConflict),
            other => Err(AddaxException::illegal_config_value_with_message(
                key::WRITE_MODE,
                other,
                "supported writeMode values for dbfwriter are 'truncate', 'overwrite', and 'nonConflict'",
            )),
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::Truncate => "truncate",
            Self::Overwrite => "overwrite",
            Self::NonConflict => "nonConflict",
        }
    }
}

/// Job-level coordinator mirroring `DbfWriter.Job`.
#[derive(Debug, Clone)]
pub struct DbfWriterJob {
    config: Configuration,
    path: String,
    file_name: String,
    write_mode: DbfWriteMode,
}

impl DbfWriterJob {
    /// Creates a new `DbfWriterJob` wrapping the writer plugin parameter configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            path: String::new(),
            file_name: String::new(),
            write_mode: DbfWriteMode::Truncate,
        }
    }

    /// Validates `path`, `fileName` (appending `.dbf` if missing), `encoding`, `writeMode`,
    /// and `column` descriptors, creating the target directory if absent.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing/invalid parameters, file-as-directory conflict,
    /// unsupported encoding/type, or directory creation failure.
    pub fn init(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let path_str = self
            .config
            .get_necessary_value(key::PATH)
            .map_err(config_err_to_addax)?;
        let raw_file_name = self
            .config
            .get_necessary_value(key::FILE_NAME)
            .map_err(config_err_to_addax)?;

        let normalized_name = normalize_dbf_file_name(&raw_file_name)?;
        if normalized_name != raw_file_name {
            self.config
                .set(key::FILE_NAME, Value::String(normalized_name.clone()))
                .map_err(config_err_to_addax)?;
        }

        let encoding_name = self
            .config
            .get_unnecessary_value(key::ENCODING, constant::DEFAULT_ENCODING)
            .map_err(config_err_to_addax)?;
        let _ = resolve_encoding(&encoding_name)?;

        let write_mode_str = self
            .config
            .get_unnecessary_value(key::WRITE_MODE, DEFAULT_WRITE_MODE)
            .map_err(config_err_to_addax)?;
        let write_mode = DbfWriteMode::parse(&write_mode_str)?;
        self.config
            .set(
                key::WRITE_MODE,
                Value::String(write_mode.as_str().to_owned()),
            )
            .map_err(config_err_to_addax)?;

        let _ = parse_writer_fields(&self.config)?;

        let dir = Path::new(&path_str);
        if dir.is_file() {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!("Path [{path_str}] is a regular file instead of a directory"),
            ));
        }
        if !dir.exists() {
            fs::create_dir_all(dir).map_err(|err| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("Failed to create directory '{path_str}': {err}"),
                )
            })?;
        } else {
            let meta = fs::metadata(dir).map_err(|err| {
                AddaxException::new(
                    ErrorCode::PermissionError,
                    format!("Cannot access directory '{path_str}': {err}"),
                )
            })?;
            if meta.permissions().readonly() {
                return Err(AddaxException::new(
                    ErrorCode::PermissionError,
                    format!("No write permission on directory '{path_str}'"),
                ));
            }
        }

        self.path = path_str;
        self.file_name = normalized_name;
        self.write_mode = write_mode;
        logger.info(
            JOB_LOGGER,
            &format!(
                "Initialized DbfWriterJob for target [{}] with writeMode [{}]",
                Path::new(&self.path).join(&self.file_name).display(),
                self.write_mode.as_str()
            ),
        );
        Ok(())
    }

    /// Enforces `writeMode` (`nonConflict` rejects an existing target file with `IllegalValue`;
    /// `truncate` and `overwrite` remove an existing target file before writing).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on `nonConflict` collision or file removal I/O error.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let target = Path::new(&self.path).join(&self.file_name);
        match self.write_mode {
            DbfWriteMode::NonConflict => {
                if target.exists() {
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!(
                            "The file [{}] already exists under nonConflict writeMode",
                            target.display()
                        ),
                    ));
                }
            }
            DbfWriteMode::Truncate | DbfWriteMode::Overwrite => {
                if target.exists() {
                    logger.info(
                        JOB_LOGGER,
                        &format!(
                            "Removing existing file [{}] under writeMode [{}]",
                            target.display(),
                            self.write_mode.as_str()
                        ),
                    );
                    fs::remove_file(&target).map_err(|err| {
                        AddaxException::new(
                            ErrorCode::IoError,
                            format!(
                                "Failed to remove existing file [{}]: {err}",
                                target.display()
                            ),
                        )
                    })?;
                }
            }
        }
        Ok(())
    }

    /// Splits writer configuration. Because a `.dbf` file is written as a single binary table,
    /// this returns a single cloned configuration slice via [`rdx_storage::split_configs`].
    ///
    /// # Errors
    ///
    /// Always returns `Ok(...)` with one configuration slice.
    pub fn split(
        &self,
        _mandatory_number: usize,
        _logger: &dyn StorageLogger,
    ) -> Result<Vec<Configuration>, AddaxException> {
        Ok(split_configs(&self.config, 1))
    }

    /// Post-job hook (no-op for local DBF files).
    ///
    /// # Errors
    ///
    /// Always returns `Ok(())`.
    pub fn post(&mut self, _logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Returns a reference to the current job configuration.
    #[must_use]
    pub const fn config(&self) -> &Configuration {
        &self.config
    }
}

/// Task-level executor mirroring `DbfWriter.Task`.
#[derive(Debug, Clone)]
pub struct DbfWriterTask {
    target_path: PathBuf,
    encoding: &'static Encoding,
    write_mode: DbfWriteMode,
    fields: Vec<DbfFieldSpec>,
}

impl DbfWriterTask {
    /// Initializes a `DbfWriterTask` from a split slice configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `path`, `fileName`, `encoding`, `writeMode`, or `column`
    /// is missing or invalid.
    pub fn new(slice_config: Configuration) -> Result<Self, AddaxException> {
        let path_str = slice_config
            .get_necessary_value(key::PATH)
            .map_err(config_err_to_addax)?;
        let raw_file_name = slice_config
            .get_necessary_value(key::FILE_NAME)
            .map_err(config_err_to_addax)?;
        let file_name = normalize_dbf_file_name(&raw_file_name)?;
        let encoding_name = slice_config
            .get_unnecessary_value(key::ENCODING, constant::DEFAULT_ENCODING)
            .map_err(config_err_to_addax)?;
        let encoding = resolve_encoding(&encoding_name)?;
        let write_mode_str = slice_config
            .get_unnecessary_value(key::WRITE_MODE, DEFAULT_WRITE_MODE)
            .map_err(config_err_to_addax)?;
        let write_mode = DbfWriteMode::parse(&write_mode_str)?;
        let fields = parse_writer_fields(&slice_config)?;

        let target_path = Path::new(&path_str).join(file_name);

        Ok(Self {
            target_path,
            encoding,
            write_mode,
            fields,
        })
    }

    /// Ensures the parent directory exists and validates `nonConflict` before writing.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if the target directory cannot be created or if the file
    /// already exists in `nonConflict` mode.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        if let Some(parent) = self.target_path.parent()
            && !parent.as_os_str().is_empty()
            && !parent.exists()
        {
            fs::create_dir_all(parent).map_err(|err| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!(
                        "Failed to create parent directory [{}]: {err}",
                        parent.display()
                    ),
                )
            })?;
        }
        if self.write_mode == DbfWriteMode::NonConflict && self.target_path.exists() {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!(
                    "The file [{}] already exists under nonConflict writeMode",
                    self.target_path.display()
                ),
            ));
        }
        Ok(())
    }

    /// Streams records from `stream` into a binary `.dbf` file at [`Self::output_path`].
    ///
    /// Row-level column conversion errors are routed to `stream.dirty(...)` without aborting
    /// the remaining records.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on `nonConflict` collision, file creation/write/seek failure,
    /// or upstream stream error.
    pub fn start_write(
        &mut self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        logger.info(
            TASK_LOGGER,
            &format!("Begin writing DBF file [{}]", self.target_path.display()),
        );

        let file = match self.write_mode {
            DbfWriteMode::NonConflict => {
                if self.target_path.exists() {
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!(
                            "The file [{}] already exists under nonConflict writeMode",
                            self.target_path.display()
                        ),
                    ));
                }
                OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&self.target_path)
                    .map_err(|err| {
                        AddaxException::new(
                            ErrorCode::IoError,
                            format!(
                                "Failed to create DBF file [{}]: {err}",
                                self.target_path.display()
                            ),
                        )
                    })?
            }
            DbfWriteMode::Truncate | DbfWriteMode::Overwrite => OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&self.target_path)
                .map_err(|err| {
                    AddaxException::new(
                        ErrorCode::IoError,
                        format!(
                            "Failed to create DBF file [{}]: {err}",
                            self.target_path.display()
                        ),
                    )
                })?,
        };

        let mut writer = DbfWriter::new(BufWriter::new(file), self.fields.clone(), self.encoding)?;

        while let Some(record) = stream.next_record()? {
            let mut row_values = Vec::with_capacity(self.fields.len());
            let mut dirty_msg: Option<String> = None;

            for (idx, field) in self.fields.iter().enumerate() {
                match record.get_column(idx) {
                    None => row_values.push(DbfValue::Null),
                    Some(col) => match serialize_column(col, field) {
                        Ok(val) => row_values.push(val),
                        Err(msg) => {
                            dirty_msg = Some(msg);
                            break;
                        }
                    },
                }
            }

            if let Some(msg) = dirty_msg {
                logger.error(TASK_LOGGER, &msg);
                stream.dirty(record, &msg);
                continue;
            }

            if let Err(err) = writer.write_record(&row_values) {
                if matches!(
                    err.error_code(),
                    ErrorCode::ConvertNotSupport | ErrorCode::ConvertOverFlow
                ) {
                    let msg = err.to_string();
                    logger.error(TASK_LOGGER, &msg);
                    stream.dirty(record, &msg);
                    continue;
                }
                return Err(err);
            }
        }

        let written = writer.finish()?;
        logger.info(
            TASK_LOGGER,
            &format!(
                "Finished writing DBF file [{}] ({written} record(s))",
                self.target_path.display()
            ),
        );
        Ok(())
    }

    /// Post-task hook (no-op for local DBF files).
    ///
    /// # Errors
    ///
    /// Always returns `Ok(())`.
    pub fn post(&mut self, _logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Returns the resolved `.dbf` output file path.
    #[must_use]
    pub fn output_path(&self) -> &Path {
        &self.target_path
    }
}

fn normalize_dbf_file_name(raw: &str) -> Result<String, AddaxException> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AddaxException::missing_config(key::FILE_NAME));
    }
    if trimmed.to_ascii_lowercase().ends_with(".dbf") {
        Ok(trimmed.to_owned())
    } else {
        Ok(format!("{trimmed}.dbf"))
    }
}

fn parse_writer_fields(conf: &Configuration) -> Result<Vec<DbfFieldSpec>, AddaxException> {
    let raw_list = conf
        .get_list(key::COLUMN)
        .map_err(config_err_to_addax)?
        .ok_or_else(|| AddaxException::missing_config(key::COLUMN))?;
    if raw_list.is_empty() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "The 'column' list for dbfwriter must not be empty",
        ));
    }

    let mut fields = Vec::with_capacity(raw_list.len());
    for item in raw_list {
        let Some(obj) = item.as_object() else {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "Each entry in 'column' for dbfwriter must be a JSON object",
            ));
        };

        let name = obj
            .get(key::NAME)
            .and_then(json_scalar_to_string)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| AddaxException::missing_config(key::NAME))?;

        let raw_type = obj
            .get(key::TYPE)
            .and_then(json_scalar_to_string)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| AddaxException::missing_config(key::TYPE))?;

        let field_type = match raw_type.trim().to_ascii_lowercase().as_str() {
            "char" | "character" | "string" | "varchar" => DbfFieldType::Character,
            "numeric" | "number" | "decimal" => DbfFieldType::Numeric,
            "float" => DbfFieldType::Float,
            "logical" | "bool" | "boolean" => DbfFieldType::Logical,
            "date" => DbfFieldType::Date,
            "int" | "integer" | "long" | "bigint" => DbfFieldType::Integer,
            "double" => DbfFieldType::Double,
            other => {
                return Err(AddaxException::new(
                    ErrorCode::NotSupportType,
                    format!("Unsupported DBF writer column type '{other}'"),
                ));
            }
        };

        let explicit_len = parse_optional_u8(obj.get(key::LENGTH), key::LENGTH)?;
        let explicit_scale = parse_optional_u8(obj.get(key::SCALE), key::SCALE)?;

        let length = match field_type {
            DbfFieldType::Logical => 1,
            DbfFieldType::Date => 8,
            DbfFieldType::Integer => 4,
            DbfFieldType::Double => 8,
            DbfFieldType::Character | DbfFieldType::Numeric | DbfFieldType::Float => {
                explicit_len.unwrap_or_else(|| field_type.default_length())
            }
        };
        let decimal_count = match field_type {
            DbfFieldType::Numeric => explicit_scale.unwrap_or(0),
            DbfFieldType::Float => explicit_scale.unwrap_or(4),
            DbfFieldType::Character
            | DbfFieldType::Logical
            | DbfFieldType::Date
            | DbfFieldType::Integer
            | DbfFieldType::Double => 0,
        };

        fields.push(DbfFieldSpec::new(name, field_type, length, decimal_count)?);
    }

    Ok(fields)
}

fn parse_optional_u8(val: Option<&Value>, key_name: &str) -> Result<Option<u8>, AddaxException> {
    match val {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => {
            let i = n
                .as_i64()
                .ok_or_else(|| AddaxException::illegal_config_value(key_name, n))?;
            let u =
                u8::try_from(i).map_err(|_| AddaxException::illegal_config_value(key_name, i))?;
            Ok(Some(u))
        }
        Some(Value::String(s)) => {
            let i: i64 = s
                .trim()
                .parse()
                .map_err(|_| AddaxException::illegal_config_value(key_name, s))?;
            let u =
                u8::try_from(i).map_err(|_| AddaxException::illegal_config_value(key_name, i))?;
            Ok(Some(u))
        }
        Some(other) => Err(AddaxException::illegal_config_value(key_name, other)),
    }
}

/// Exhaustively serializes all 12 [`ColumnType`] variants into a [`DbfValue`]
/// compatible with `field`.
fn serialize_column(column: &Column, field: &DbfFieldSpec) -> Result<DbfValue, String> {
    if column.is_null() {
        return Ok(DbfValue::Null);
    }

    match column.column_type() {
        ColumnType::Null => Ok(DbfValue::Null),
        ColumnType::Bad => Err(format!(
            "Cannot serialize Bad column into DBF field '{}'",
            field.name
        )),
        ColumnType::Int | ColumnType::Long => {
            let Some(v) = column
                .as_long()
                .map_err(|e| format!("Failed to read Long for DBF field '{}': {e}", field.name))?
            else {
                return Ok(DbfValue::Null);
            };
            match field.field_type {
                DbfFieldType::Integer | DbfFieldType::Numeric => Ok(DbfValue::Integer(v)),
                DbfFieldType::Float | DbfFieldType::Double => Ok(DbfValue::Float(v as f64)),
                DbfFieldType::Character => Ok(DbfValue::Character(v.to_string())),
                DbfFieldType::Logical => Ok(DbfValue::Logical(v != 0)),
                DbfFieldType::Date => epoch_millis_to_naive_date(v)
                    .map(DbfValue::Date)
                    .ok_or_else(|| {
                        format!(
                            "Cannot convert Long [{v}] to DBF Date field '{}'",
                            field.name
                        )
                    }),
            }
        }
        ColumnType::Double => {
            let Some(v) = column.as_double().map_err(|e| {
                format!("Failed to read Double for DBF field '{}': {e}", field.name)
            })?
            else {
                return Ok(DbfValue::Null);
            };
            match field.field_type {
                DbfFieldType::Numeric | DbfFieldType::Float | DbfFieldType::Double => {
                    Ok(DbfValue::Float(v))
                }
                DbfFieldType::Integer => Ok(DbfValue::Integer(v.trunc() as i64)),
                DbfFieldType::Character => Ok(DbfValue::Character(v.to_string())),
                DbfFieldType::Logical => Ok(DbfValue::Logical(v != 0.0)),
                DbfFieldType::Date => Err(format!(
                    "Cannot convert Double [{v}] to DBF Date field '{}'",
                    field.name
                )),
            }
        }
        ColumnType::Bool => {
            let Some(b) = column
                .as_boolean()
                .map_err(|e| format!("Failed to read Bool for DBF field '{}': {e}", field.name))?
            else {
                return Ok(DbfValue::Null);
            };
            match field.field_type {
                DbfFieldType::Logical => Ok(DbfValue::Logical(b)),
                DbfFieldType::Character => Ok(DbfValue::Character(
                    if b { "true" } else { "false" }.to_owned(),
                )),
                DbfFieldType::Integer | DbfFieldType::Numeric => {
                    Ok(DbfValue::Integer(i64::from(b)))
                }
                DbfFieldType::Float | DbfFieldType::Double => {
                    Ok(DbfValue::Float(if b { 1.0 } else { 0.0 }))
                }
                DbfFieldType::Date => Err(format!(
                    "Cannot convert Bool [{b}] to DBF Date field '{}'",
                    field.name
                )),
            }
        }
        ColumnType::Date => match field.field_type {
            DbfFieldType::Date => column.as_local_date().map(DbfValue::Date).ok_or_else(|| {
                format!(
                    "Failed to extract civil Date for DBF field '{}'",
                    field.name
                )
            }),
            DbfFieldType::Character => {
                let text = column
                    .as_string()
                    .map_err(|e| {
                        format!("Failed to format Date for DBF field '{}': {e}", field.name)
                    })?
                    .unwrap_or_default();
                Ok(DbfValue::Character(text))
            }
            DbfFieldType::Integer | DbfFieldType::Numeric => {
                let ms = column
                    .as_long()
                    .map_err(|e| {
                        format!(
                            "Failed to convert Date to epoch millis for '{}': {e}",
                            field.name
                        )
                    })?
                    .unwrap_or(0);
                Ok(DbfValue::Integer(ms))
            }
            DbfFieldType::Float | DbfFieldType::Double | DbfFieldType::Logical => Err(format!(
                "Cannot convert Date column to DBF {:?} field '{}'",
                field.field_type, field.name
            )),
        },
        ColumnType::Timestamp => {
            let Some(ts) = column.as_timestamp().map_err(|e| {
                format!(
                    "Failed to read Timestamp for DBF field '{}': {e}",
                    field.name
                )
            })?
            else {
                return Ok(DbfValue::Null);
            };
            match field.field_type {
                DbfFieldType::Date => epoch_millis_to_naive_date(ts.epoch_millis)
                    .map(DbfValue::Date)
                    .ok_or_else(|| {
                        format!("Timestamp out of range for DBF Date field '{}'", field.name)
                    }),
                DbfFieldType::Character => Ok(DbfValue::Character(ts.to_java_string())),
                DbfFieldType::Integer | DbfFieldType::Numeric => {
                    Ok(DbfValue::Integer(ts.epoch_millis))
                }
                DbfFieldType::Float | DbfFieldType::Double => {
                    Ok(DbfValue::Float(ts.epoch_millis as f64))
                }
                DbfFieldType::Logical => Err(format!(
                    "Cannot convert Timestamp column to DBF Logical field '{}'",
                    field.name
                )),
            }
        }
        ColumnType::Bytes => {
            let Some(text) = column.as_string().map_err(|e| {
                format!("Failed to decode Bytes for DBF field '{}': {e}", field.name)
            })?
            else {
                return Ok(DbfValue::Null);
            };
            serialize_string_for_field(&text, field)
        }
        ColumnType::String | ColumnType::Array | ColumnType::JavaObject => {
            let Some(text) = column.as_string().map_err(|e| {
                format!(
                    "Failed to convert {:?} column to string for DBF field '{}': {e}",
                    column.column_type(),
                    field.name
                )
            })?
            else {
                return Ok(DbfValue::Null);
            };
            serialize_string_for_field(&text, field)
        }
    }
}

fn serialize_string_for_field(text: &str, field: &DbfFieldSpec) -> Result<DbfValue, String> {
    match field.field_type {
        DbfFieldType::Character => Ok(DbfValue::Character(text.to_owned())),
        DbfFieldType::Integer => text
            .trim()
            .parse::<i64>()
            .map(DbfValue::Integer)
            .map_err(|_| {
                format!(
                    "Cannot parse '{text}' as Integer for DBF field '{}'",
                    field.name
                )
            }),
        DbfFieldType::Numeric => {
            let trimmed = text.trim();
            if field.decimal_count == 0
                && let Ok(v) = trimmed.parse::<i64>()
            {
                return Ok(DbfValue::Integer(v));
            }
            trimmed.parse::<f64>().map(DbfValue::Float).map_err(|_| {
                format!(
                    "Cannot parse '{text}' as Numeric for DBF field '{}'",
                    field.name
                )
            })
        }
        DbfFieldType::Float | DbfFieldType::Double => text
            .trim()
            .parse::<f64>()
            .map(DbfValue::Float)
            .map_err(|_| {
                format!(
                    "Cannot parse '{text}' as Float/Double for DBF field '{}'",
                    field.name
                )
            }),
        DbfFieldType::Logical => {
            let t = text.trim();
            if t.eq_ignore_ascii_case("true")
                || t.eq_ignore_ascii_case("t")
                || t.eq_ignore_ascii_case("yes")
                || t.eq_ignore_ascii_case("y")
                || t == "1"
            {
                Ok(DbfValue::Logical(true))
            } else if t.eq_ignore_ascii_case("false")
                || t.eq_ignore_ascii_case("f")
                || t.eq_ignore_ascii_case("no")
                || t.eq_ignore_ascii_case("n")
                || t == "0"
            {
                Ok(DbfValue::Logical(false))
            } else {
                Err(format!(
                    "Cannot parse '{text}' as Logical for DBF field '{}'",
                    field.name
                ))
            }
        }
        DbfFieldType::Date => parse_date_string(text).map(DbfValue::Date).ok_or_else(|| {
            format!(
                "Cannot parse '{text}' as Date for DBF field '{}'",
                field.name
            )
        }),
    }
}

fn parse_date_string(text: &str) -> Option<NaiveDate> {
    let trimmed = text.trim();
    if let Ok(d) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
        return Some(d);
    }
    if let Ok(d) = NaiveDate::parse_from_str(trimmed, "%Y%m%d") {
        return Some(d);
    }
    let cast_cfg = ColumnCast::current();
    ColumnCast::parse_date_column(Some(trimmed), None, &cast_cfg)
        .ok()
        .and_then(|c| c.as_local_date())
}

fn epoch_millis_to_naive_date(millis: i64) -> Option<NaiveDate> {
    DateTime::from_timestamp_millis(millis).map(|dt| dt.with_timezone(&Local).date_naive())
}
