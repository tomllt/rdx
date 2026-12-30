//! Local Excel workbook writer plugin ported from
//! `com.wgzhao.addax.plugin.writer.excelwriter.ExcelWriter`.
//!
//! Writes `.xlsx` workbooks using pure-Rust `rust_xlsxwriter`.

use std::fs;
use std::path::{Path, PathBuf};

use rdx_config::Configuration;
use rdx_core_types::base::key;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType};
use rdx_storage::{RecordStream, StorageLogger, split_configs};
use rust_xlsxwriter::{Workbook, Worksheet, XlsxError};
use serde_json::Value;

use crate::excel_reader::config_err_to_addax;

const JOB_LOGGER: &str = "ExcelWriter$Job";
const TASK_LOGGER: &str = "ExcelWriter$Task";
const SHEET_NAME_KEY: &str = "sheetName";
const DEFAULT_SHEET_NAME: &str = "Sheet1";
const DEFAULT_WRITE_MODE: &str = "truncate";

/// Supported `writeMode` values for `excelwriter`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExcelWriteMode {
    Truncate,
    Overwrite,
    NonConflict,
}

impl ExcelWriteMode {
    fn parse(raw: &str) -> Result<Self, AddaxException> {
        match raw.trim() {
            "truncate" => Ok(Self::Truncate),
            "overwrite" => Ok(Self::Overwrite),
            "nonConflict" => Ok(Self::NonConflict),
            other => Err(AddaxException::illegal_config_value_with_message(
                key::WRITE_MODE,
                other,
                "supported writeMode values for excelwriter are 'truncate', 'overwrite', and 'nonConflict'",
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

/// Job-level coordinator mirroring `ExcelWriter.Job`.
#[derive(Debug, Clone)]
pub struct ExcelWriterJob {
    config: Configuration,
    path: String,
    file_name: String,
    write_mode: ExcelWriteMode,
}

impl ExcelWriterJob {
    /// Creates a new `ExcelWriterJob` wrapping the writer plugin parameter configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            path: String::new(),
            file_name: String::new(),
            write_mode: ExcelWriteMode::Truncate,
        }
    }

    /// Validates `path`, `fileName` (appending `.xlsx` if missing, rejecting `.xls`),
    /// `sheetName`, and `writeMode`, creating the target directory if absent.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing/invalid parameters, `.xls` extension,
    /// file-as-directory conflict, or directory creation failure.
    pub fn init(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let path_str = self
            .config
            .get_necessary_value(key::PATH)
            .map_err(config_err_to_addax)?;
        let raw_file_name = self
            .config
            .get_necessary_value(key::FILE_NAME)
            .map_err(config_err_to_addax)?;

        let normalized_name = normalize_xlsx_file_name(&raw_file_name)?;
        if normalized_name != raw_file_name {
            self.config
                .set(key::FILE_NAME, Value::String(normalized_name.clone()))
                .map_err(config_err_to_addax)?;
        }

        let write_mode_str = self
            .config
            .get_unnecessary_value(key::WRITE_MODE, DEFAULT_WRITE_MODE)
            .map_err(config_err_to_addax)?;
        let write_mode = ExcelWriteMode::parse(&write_mode_str)?;
        self.config
            .set(
                key::WRITE_MODE,
                Value::String(write_mode.as_str().to_owned()),
            )
            .map_err(config_err_to_addax)?;

        let _ = parse_sheet_name(&self.config)?;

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
                "Initialized ExcelWriterJob for target [{}] with writeMode [{}]",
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
            ExcelWriteMode::NonConflict => {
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
            ExcelWriteMode::Truncate | ExcelWriteMode::Overwrite => {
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

    /// Splits writer configuration. Because an `.xlsx` workbook is written as a single file,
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

    /// Post-job hook (no-op for local Excel files).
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

/// Task-level executor mirroring `ExcelWriter.Task`.
#[derive(Debug, Clone)]
pub struct ExcelWriterTask {
    target_path: PathBuf,
    sheet_name: String,
    write_mode: ExcelWriteMode,
    header: Vec<String>,
    null_format: Option<String>,
}

impl ExcelWriterTask {
    /// Initializes an `ExcelWriterTask` from a split slice configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `path`, `fileName`, `sheetName`, or `writeMode` is invalid.
    pub fn new(slice_config: Configuration) -> Result<Self, AddaxException> {
        let path_str = slice_config
            .get_necessary_value(key::PATH)
            .map_err(config_err_to_addax)?;
        let raw_file_name = slice_config
            .get_necessary_value(key::FILE_NAME)
            .map_err(config_err_to_addax)?;
        let file_name = normalize_xlsx_file_name(&raw_file_name)?;
        let sheet_name = parse_sheet_name(&slice_config)?;
        let write_mode_str = slice_config
            .get_unnecessary_value(key::WRITE_MODE, DEFAULT_WRITE_MODE)
            .map_err(config_err_to_addax)?;
        let write_mode = ExcelWriteMode::parse(&write_mode_str)?;
        let header = slice_config
            .get_string_list(key::HEADER)
            .map_err(config_err_to_addax)?;
        let null_format = slice_config
            .get_string(key::NULL_FORMAT)
            .map_err(config_err_to_addax)?;

        let target_path = Path::new(&path_str).join(file_name);

        Ok(Self {
            target_path,
            sheet_name,
            write_mode,
            header,
            null_format,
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
        if self.write_mode == ExcelWriteMode::NonConflict && self.target_path.exists() {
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

    /// Streams records from `stream` into a new `.xlsx` workbook and saves it to [`Self::output_path`].
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on `nonConflict` collision, invalid sheet name, row/column
    /// limit overflow, workbook serialization failure, or upstream stream error.
    pub fn start_write(
        &mut self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        logger.info(
            TASK_LOGGER,
            &format!("Begin writing Excel file [{}]", self.target_path.display()),
        );

        if self.write_mode == ExcelWriteMode::NonConflict && self.target_path.exists() {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!(
                    "The file [{}] already exists under nonConflict writeMode",
                    self.target_path.display()
                ),
            ));
        }

        let mut workbook = Workbook::new();
        let worksheet = workbook.add_worksheet();
        worksheet
            .set_name(self.sheet_name.as_str())
            .map_err(|err| {
                AddaxException::illegal_config_value_with_message(
                    SHEET_NAME_KEY,
                    &self.sheet_name,
                    &err.to_string(),
                )
            })?;

        let mut row_idx: u32 = 0;

        if !self.header.is_empty() {
            for (col_i, title) in self.header.iter().enumerate() {
                let col_u16 = col_index_to_u16(col_i)?;
                worksheet
                    .write_string(row_idx, col_u16, title.as_str())
                    .map_err(xlsx_io_err)?;
            }
            row_idx = next_row_index(row_idx)?;
        }

        while let Some(record) = stream.next_record()? {
            let col_count = record.column_number();
            for col_i in 0..col_count {
                let col_u16 = col_index_to_u16(col_i)?;
                let Some(column) = record.get_column(col_i) else {
                    write_null_cell(worksheet, row_idx, col_u16, self.null_format.as_deref())?;
                    continue;
                };

                if column.is_null() {
                    write_null_cell(worksheet, row_idx, col_u16, self.null_format.as_deref())?;
                    continue;
                }

                write_non_null_column(
                    worksheet,
                    row_idx,
                    col_u16,
                    column,
                    self.null_format.as_deref(),
                )?;
            }
            row_idx = next_row_index(row_idx)?;
        }

        workbook.save(&self.target_path).map_err(|err| {
            AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "Failed to save Excel file [{}]: {err}",
                    self.target_path.display()
                ),
            )
        })?;

        logger.info(
            TASK_LOGGER,
            &format!(
                "Finished writing Excel file [{}]",
                self.target_path.display()
            ),
        );
        Ok(())
    }

    /// Post-task hook (no-op for local Excel files).
    ///
    /// # Errors
    ///
    /// Always returns `Ok(())`.
    pub fn post(&mut self, _logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Returns the resolved `.xlsx` output file path.
    #[must_use]
    pub fn output_path(&self) -> &Path {
        &self.target_path
    }
}

fn normalize_xlsx_file_name(raw: &str) -> Result<String, AddaxException> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AddaxException::missing_config(key::FILE_NAME));
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.ends_with(".xls") {
        return Err(AddaxException::new(
            ErrorCode::NotSupportType,
            "Only support new excel format file (.xlsx)",
        ));
    }
    if lower.ends_with(".xlsx") {
        Ok(trimmed.to_owned())
    } else {
        Ok(format!("{trimmed}.xlsx"))
    }
}

fn parse_sheet_name(conf: &Configuration) -> Result<String, AddaxException> {
    match conf
        .get_string(SHEET_NAME_KEY)
        .map_err(config_err_to_addax)?
    {
        None => Ok(DEFAULT_SHEET_NAME.to_owned()),
        Some(name) if name.trim().is_empty() => {
            Err(AddaxException::illegal_config_value(SHEET_NAME_KEY, name))
        }
        Some(name) => Ok(name),
    }
}

fn write_null_cell(
    worksheet: &mut Worksheet,
    row: u32,
    col: u16,
    null_format: Option<&str>,
) -> Result<(), AddaxException> {
    if let Some(nf) = null_format {
        worksheet.write_string(row, col, nf).map_err(xlsx_io_err)?;
    }
    Ok(())
}

fn write_non_null_column(
    worksheet: &mut Worksheet,
    row: u32,
    col: u16,
    column: &Column,
    null_format: Option<&str>,
) -> Result<(), AddaxException> {
    match column.column_type() {
        ColumnType::Null => {
            write_null_cell(worksheet, row, col, null_format)?;
        }
        ColumnType::Int | ColumnType::Long => match column.as_long() {
            Ok(Some(v)) => {
                worksheet
                    .write_number(row, col, v as f64)
                    .map_err(xlsx_io_err)?;
            }
            Ok(None) => write_null_cell(worksheet, row, col, null_format)?,
            Err(_) => {
                if let Ok(Some(text)) = column.as_string() {
                    worksheet
                        .write_string(row, col, text.as_str())
                        .map_err(xlsx_io_err)?;
                }
            }
        },
        ColumnType::Double => match column.as_double() {
            Ok(Some(v)) if v.is_finite() => {
                worksheet.write_number(row, col, v).map_err(xlsx_io_err)?;
            }
            Ok(Some(_)) | Err(_) => {
                if let Ok(Some(text)) = column.as_string() {
                    worksheet
                        .write_string(row, col, text.as_str())
                        .map_err(xlsx_io_err)?;
                }
            }
            Ok(None) => write_null_cell(worksheet, row, col, null_format)?,
        },
        ColumnType::Bool => match column.as_boolean() {
            Ok(Some(b)) => {
                worksheet.write_boolean(row, col, b).map_err(xlsx_io_err)?;
            }
            Ok(None) => write_null_cell(worksheet, row, col, null_format)?,
            Err(_) => {
                if let Ok(Some(text)) = column.as_string() {
                    worksheet
                        .write_string(row, col, text.as_str())
                        .map_err(xlsx_io_err)?;
                }
            }
        },
        ColumnType::String
        | ColumnType::Date
        | ColumnType::Timestamp
        | ColumnType::Bytes
        | ColumnType::Bad
        | ColumnType::Array
        | ColumnType::JavaObject => match column.as_string() {
            Ok(Some(text)) => {
                worksheet
                    .write_string(row, col, text.as_str())
                    .map_err(xlsx_io_err)?;
            }
            Ok(None) => write_null_cell(worksheet, row, col, null_format)?,
            Err(err) => {
                return Err(AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("Failed to convert column to string for Excel cell: {err}"),
                ));
            }
        },
    }
    Ok(())
}

fn col_index_to_u16(col: usize) -> Result<u16, AddaxException> {
    u16::try_from(col).map_err(|_| {
        AddaxException::new(
            ErrorCode::OverLimitError,
            format!("Column index [{col}] exceeds Excel maximum column count"),
        )
    })
}

fn next_row_index(current: u32) -> Result<u32, AddaxException> {
    current.checked_add(1).ok_or_else(|| {
        AddaxException::new(
            ErrorCode::OverLimitError,
            "Row count exceeds Excel maximum row limit",
        )
    })
}

fn xlsx_io_err(err: XlsxError) -> AddaxException {
    AddaxException::new(ErrorCode::IoError, format!("Excel write error: {err}"))
}
