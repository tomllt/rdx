//! Local text/CSV/SQL file writer plugin ported from
//! `com.wgzhao.addax.plugin.writer.txtfilewriter.TxtFileWriter`.

use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io;
use std::path::Path;

use rdx_config::Configuration;
use rdx_core_types::base::key;
use rdx_core_types::{AddaxException, ErrorCode};
use serde_json::Value;

use crate::file_helper::FileHelper;
use crate::traits::{RecordStream, StorageLogger, config_err_to_addax};
use crate::writer_util::StorageWriterUtil;

const JOB_LOGGER: &str = "TxtFileWriter$Job";
const TASK_LOGGER: &str = "TxtFileWriter$Task";

/// Job-level coordinator mirroring `TxtFileWriter.Job`.
#[derive(Debug, Clone)]
pub struct TxtFileWriterJob {
    config: Configuration,
}

impl TxtFileWriterJob {
    /// Creates a new `TxtFileWriterJob` wrapping the writer plugin parameter configuration.
    #[must_use]
    pub const fn new(config: Configuration) -> Self {
        Self { config }
    }

    /// Validates `fileName`, `path` (creating directory if absent), legacy `format` -> `dateFormat`,
    /// shared writer parameters, and compression codec.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing/invalid config, file-as-path conflict, or directory error.
    pub fn init(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let _ = self
            .config
            .get_necessary_value(key::FILE_NAME)
            .map_err(config_err_to_addax)?;
        let path_str = self
            .config
            .get_necessary_value(key::PATH)
            .map_err(config_err_to_addax)?;
        let dir = Path::new(&path_str);

        if dir.is_file() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!(
                    "You need to set the path to a directory, but you set it to a file: {path_str}"
                ),
            ));
        }

        if !dir.exists() {
            fs::create_dir_all(dir).map_err(|err| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("Failed to create directory: {path_str}: {err}"),
                )
            })?;
        } else {
            let meta = fs::metadata(dir).map_err(|err| {
                AddaxException::new(
                    ErrorCode::PermissionError,
                    format!("No write permission on directory: {path_str}: {err}"),
                )
            })?;
            if meta.permissions().readonly() {
                return Err(AddaxException::new(
                    ErrorCode::PermissionError,
                    format!("No write permission on directory: {path_str}"),
                ));
            }
        }

        let date_format_old = self
            .config
            .get_string(key::FORMAT)
            .map_err(config_err_to_addax)?;
        let date_format_new = self
            .config
            .get_string(key::DATE_FORMAT)
            .map_err(config_err_to_addax)?;
        if date_format_new.is_none()
            && let Some(ref old_fmt) = date_format_old
        {
            self.config
                .set(key::DATE_FORMAT, Value::String(old_fmt.clone()))
                .map_err(config_err_to_addax)?;
        }
        if date_format_old.is_some() {
            logger.warn(
                JOB_LOGGER,
                "The `format` item has been deprecated; please use `dateFormat` for configuration.",
            );
        }

        StorageWriterUtil::validate_parameter(&mut self.config, logger)?;
        StorageWriterUtil::validate_compression(&mut self.config)?;
        Ok(())
    }

    /// Executes `writeMode` preparation (`truncate`, `overwrite`, `append`, or `nonConflict`).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on conflict in `nonConflict` mode, unsupported `writeMode`,
    /// or filesystem deletion/read errors.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let path_str = self
            .config
            .get_necessary_value(key::PATH)
            .map_err(config_err_to_addax)?;
        let file_name = self
            .config
            .get_necessary_value(key::FILE_NAME)
            .map_err(config_err_to_addax)?;
        let write_mode = self
            .config
            .get_necessary_value(key::WRITE_MODE)
            .map_err(config_err_to_addax)?;
        let dir = Path::new(&path_str);

        if write_mode.eq_ignore_ascii_case("truncate")
            || write_mode.eq_ignore_ascii_case("overwrite")
        {
            logger.info(
                JOB_LOGGER,
                &format!(
                    "You specify [{write_mode}] as writeMode, begin to clean history files starts with [{file_name}] under this path [{path_str}]."
                ),
            );
            let matching = list_prefix_entries(dir, &file_name, &path_str)?;
            for entry_path in matching {
                let entry_name = entry_path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or_default();
                logger.info(JOB_LOGGER, &format!("delete file [{entry_name}]."));
                let delete_res = if entry_path.is_dir() {
                    fs::remove_dir_all(&entry_path)
                } else {
                    fs::remove_file(&entry_path)
                };
                delete_res.map_err(|err| {
                    AddaxException::new(
                        ErrorCode::IoError,
                        format!(
                            "IOException occurred when clean history files under this path [{path_str}]: {err}"
                        ),
                    )
                })?;
            }
        } else if write_mode == "append" {
            logger.info(
                JOB_LOGGER,
                &format!(
                    "You specify [{write_mode}] as writeMode, so we will NOT clean history files starts with [{file_name}] under this path [{path_str}]."
                ),
            );
        } else if write_mode == "nonConflict" {
            logger.info(
                JOB_LOGGER,
                &format!("You specify [{write_mode}] as writeMode, begin to check the files in [{path_str}]."),
            );
            if dir.exists() {
                let matching = list_prefix_entries(dir, &file_name, &path_str)?;
                if !matching.is_empty() {
                    let names: Vec<String> = matching
                        .iter()
                        .filter_map(|p| {
                            p.file_name()
                                .and_then(|n| n.to_str())
                                .map(ToOwned::to_owned)
                        })
                        .collect();
                    logger.error(
                        JOB_LOGGER,
                        &format!(
                            "The file(s) [{}] already exists under path [{path_str}] with nonConflict writeMode.",
                            names.join(",")
                        ),
                    );
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!("The directory [{path_str}] contains files."),
                    ));
                }
            }
        } else {
            return Err(AddaxException::new(
                ErrorCode::NotSupportType,
                format!(
                    "Only 'truncate', 'append', and 'nonConflict' are supported as write modes, but you provided {write_mode}"
                ),
            ));
        }

        Ok(())
    }

    /// Splits writer configuration across `mandatory_number` parallel task slices.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on directory listing or configuration errors.
    pub fn split(
        &self,
        mandatory_number: usize,
        logger: &dyn StorageLogger,
    ) -> Result<Vec<Configuration>, AddaxException> {
        let path_str = self
            .config
            .get_necessary_value(key::PATH)
            .map_err(config_err_to_addax)?;
        let dir = Path::new(&path_str);
        let mut existing_files = HashSet::new();
        if dir.exists() {
            let entries = fs::read_dir(dir).map_err(|err| {
                AddaxException::new(
                    ErrorCode::PermissionError,
                    format!("Permission denied to access path [{path_str}]: {err}"),
                )
            })?;
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str() {
                    existing_files.insert(name.to_owned());
                }
            }
        }
        StorageWriterUtil::split(&self.config, &existing_files, mandatory_number, logger)
    }

    /// Returns a reference to the current writer configuration.
    #[must_use]
    pub const fn config(&self) -> &Configuration {
        &self.config
    }
}

/// Task-level executor mirroring `TxtFileWriter.Task`.
#[derive(Debug, Clone)]
pub struct TxtFileWriterTask {
    slice_config: Configuration,
    path: String,
    file_name: String,
    file_format: String,
    write_mode: String,
    suffix: String,
}

impl TxtFileWriterTask {
    /// Initializes a `TxtFileWriterTask` from a split slice configuration.
    ///
    /// Note: mirrors Addax's `TxtFileWriter.Task.init()` where omitted `fileFormat` defaults
    /// to `"txt"` for the filename extension (e.g. `wave0` -> `wave0.txt`).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if required keys (`path`, `fileName`, `writeMode`) are missing.
    pub fn new(slice_config: Configuration) -> Result<Self, AddaxException> {
        let path = slice_config
            .get_necessary_value(key::PATH)
            .map_err(config_err_to_addax)?;
        let file_name = slice_config
            .get_necessary_value(key::FILE_NAME)
            .map_err(config_err_to_addax)?;
        let file_format = slice_config
            .get_string_or(key::FILE_FORMAT, "txt")
            .map_err(config_err_to_addax)?;
        let write_mode = slice_config
            .get_necessary_value(key::WRITE_MODE)
            .map_err(config_err_to_addax)?;

        Ok(Self {
            slice_config,
            path,
            file_name,
            file_format,
            write_mode,
            suffix: String::new(),
        })
    }

    /// Finalizes `file_name` extension (appending `.<fileFormat>` when `file_name` has no `.`)
    /// and resolves compression/custom suffix.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on configuration lookup failure.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        if !self.file_name.contains('.') {
            self.file_name = format!("{}.{}", self.file_name, self.file_format);
        }
        let compress = self
            .slice_config
            .get_string(key::COMPRESS)
            .map_err(config_err_to_addax)?;
        let compress_suffix = FileHelper::get_compress_file_suffix(compress.as_deref());
        if !compress_suffix.is_empty() {
            self.suffix = compress_suffix.to_owned();
        } else if let Some(custom_suffix) = self
            .slice_config
            .get_string(key::SUFFIX)
            .map_err(config_err_to_addax)?
            .filter(|s| !s.trim().is_empty())
        {
            self.suffix = custom_suffix;
        } else {
            self.suffix.clear();
        }
        Ok(())
    }

    /// Returns the resolved output file path (call after [`Self::prepare`]).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `path` or `file_name` is blank.
    pub fn output_path(&self) -> Result<String, AddaxException> {
        StorageWriterUtil::build_file_path(&self.path, &self.file_name, &self.suffix)
    }

    /// Opens the target file according to `writeMode` and streams records from `stream`.
    ///
    /// Logs `"begin do write..."`, `"write to file : [{path}]"`, and `"end do write"` under
    /// logger `"TxtFileWriter$Task"`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if appending to an existing compressed file (`ConfigError`),
    /// file creation fails (`IoError` / `PermissionError`), or writing fails.
    pub fn start_write(
        &mut self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        logger.info(TASK_LOGGER, "begin do write...");
        let file_full_path = self.output_path()?;
        logger.info(TASK_LOGGER, &format!("write to file : [{file_full_path}]"));

        let target = Path::new(&file_full_path);
        if self.write_mode == "append" && target.exists() && !self.suffix.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!(
                    "Cannot append to the existing compressed file [{file_full_path}]: compressed output is written as a single stream per run. Remove the file, or use writeMode 'truncate' or 'nonConflict'."
                ),
            ));
        }

        let file = if self.write_mode == "append" {
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(target)
                .map_err(|err| map_file_open_err(err, &file_full_path, &self.file_name))?
        } else {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(target)
                .map_err(|err| map_file_open_err(err, &file_full_path, &self.file_name))?
        };

        StorageWriterUtil::write_to_stream(
            stream,
            file,
            &self.slice_config,
            &self.file_name,
            logger,
        )?;
        logger.info(TASK_LOGGER, "end do write");
        Ok(())
    }
}

fn list_prefix_entries(
    dir: &Path,
    prefix: &str,
    path_str: &str,
) -> Result<Vec<std::path::PathBuf>, AddaxException> {
    let entries = fs::read_dir(dir).map_err(|err| {
        let code = if err.kind() == io::ErrorKind::PermissionDenied {
            ErrorCode::PermissionError
        } else {
            ErrorCode::IoError
        };
        AddaxException::new(
            code,
            format!("Failed to list directory [{path_str}]: {err}"),
        )
    })?;

    let mut matched = Vec::new();
    for entry in entries.flatten() {
        if let Some(name) = entry.file_name().to_str()
            && name.starts_with(prefix)
        {
            matched.push(entry.path());
        }
    }
    matched.sort();
    Ok(matched)
}

fn map_file_open_err(err: io::Error, full_path: &str, file_name: &str) -> AddaxException {
    if err.kind() == io::ErrorKind::PermissionDenied {
        AddaxException::new(
            ErrorCode::PermissionError,
            format!("Permission denied to create file [{full_path}]: {err}"),
        )
    } else {
        AddaxException::new(
            ErrorCode::IoError,
            format!("Fail to create file [{file_name}]: {err}"),
        )
    }
}
