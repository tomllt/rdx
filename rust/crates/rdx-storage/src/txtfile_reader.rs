//! Local text/CSV file reader plugin ported from
//! `com.wgzhao.addax.plugin.reader.txtfilereader.TxtFileReader`.

use std::fs::File;
use std::io;
use std::path::Path;

use rdx_config::Configuration;
use rdx_core_types::base::{constant, key};
use rdx_core_types::{AddaxException, ErrorCode};
use serde_json::Value;

use crate::file_helper::FileHelper;
use crate::reader_util::{StorageReaderUtil, parse_delimited_line};
use crate::traits::{RecordEmitter, StorageLogger, config_err_to_addax};

const JOB_LOGGER: &str = "TxtFileReader$Job";
const TASK_LOGGER: &str = "TxtFileReader$Task";
const EXCLUDE_PATTERN_KEY: &str = "excludePattern";

/// Job-level coordinator mirroring `TxtFileReader.Job`.
#[derive(Debug, Clone)]
pub struct TxtFileReaderJob {
    origin_config: Configuration,
    paths: Vec<String>,
    source_files: Vec<String>,
    has_column_name: bool,
}

impl TxtFileReaderJob {
    /// Creates a new `TxtFileReaderJob` wrapping the reader plugin parameter configuration.
    #[must_use]
    pub const fn new(origin_config: Configuration) -> Self {
        Self {
            origin_config,
            paths: Vec::new(),
            source_files: Vec::new(),
            has_column_name: false,
        }
    }

    /// Initializes and validates the reader configuration (`path`, `column`, `encoding`,
    /// `fieldDelimiter`). When columns use header `name` lookup, full column validation is
    /// deferred until [`Self::prepare`] after header resolution.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing or invalid configuration values.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        self.paths = self.parse_paths()?;
        self.has_column_name = self.has_named_columns()?;
        if !self.has_column_name {
            StorageReaderUtil::validate_parameter(&mut self.origin_config)?;
        }
        Ok(())
    }

    /// Discovers source files from configured paths/globs, resolves header-based column names
    /// when configured, and logs `"The number of files to read is: [N]"`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if no files match or header name resolution fails.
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

        if self.has_column_name {
            let first_file = self.source_files[0].clone();
            self.convert_column_name_to_index(&first_file)?;
            StorageReaderUtil::validate_parameter(&mut self.origin_config)?;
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

    /// Splits discovered source files into at most `advice_number` task configurations.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if setting `sourceFiles` on cloned configs fails.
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

    /// Returns the resolved list of source files after [`Self::prepare`].
    #[must_use]
    pub fn source_files(&self) -> &[String] {
        &self.source_files
    }

    /// Returns a reference to the current job configuration.
    #[must_use]
    pub const fn config(&self) -> &Configuration {
        &self.origin_config
    }

    fn parse_paths(&self) -> Result<Vec<String>, AddaxException> {
        let raw_path = self
            .origin_config
            .get(key::PATH)
            .map_err(config_err_to_addax)?;
        let Some(val) = raw_path else {
            return Err(AddaxException::new(
                ErrorCode::RequiredValue,
                "the path is required",
            ));
        };

        if val.is_array() {
            let paths = self
                .origin_config
                .get_string_list(key::PATH)
                .map_err(config_err_to_addax)?;
            if paths.is_empty() {
                return Err(AddaxException::new(
                    ErrorCode::RequiredValue,
                    "the path is required",
                ));
            }
            return Ok(paths);
        }

        let single = self
            .origin_config
            .get_string(key::PATH)
            .map_err(config_err_to_addax)?;
        match single {
            Some(s) if !s.trim().is_empty() => Ok(vec![s]),
            _ => Err(AddaxException::new(
                ErrorCode::RequiredValue,
                "the path is required",
            )),
        }
    }

    fn has_named_columns(&self) -> Result<bool, AddaxException> {
        let Some(raw_columns) = self
            .origin_config
            .get_list(key::COLUMN)
            .map_err(config_err_to_addax)?
        else {
            return Ok(false);
        };
        if raw_columns.is_empty() {
            return Ok(false);
        }
        if raw_columns.len() == 1
            && let Some(s) = raw_columns[0].as_str()
            && (s == "*" || s == "'*'")
        {
            return Ok(false);
        }

        let columns = self
            .origin_config
            .get_list_configuration(key::COLUMN)
            .map_err(config_err_to_addax)?;
        let mut found_name = false;
        for col in &columns {
            if col
                .get_string(key::NAME)
                .map_err(config_err_to_addax)?
                .is_some()
            {
                let has_index = col
                    .get_int(key::INDEX)
                    .map_err(config_err_to_addax)?
                    .is_some();
                let has_value = col
                    .get_string(key::VALUE)
                    .map_err(config_err_to_addax)?
                    .is_some();
                if has_index || has_value {
                    return Err(AddaxException::new(
                        ErrorCode::ConfigError,
                        "You can ONLY specify one of index, name, or value for each column",
                    ));
                }
                found_name = true;
            }
        }
        Ok(found_name)
    }

    fn convert_column_name_to_index(&mut self, file_name: &str) -> Result<(), AddaxException> {
        let encoding = self
            .origin_config
            .get_string_or(key::ENCODING, constant::DEFAULT_ENCODING)
            .map_err(config_err_to_addax)?;
        let compress = self
            .origin_config
            .get_string(key::COMPRESS)
            .map_err(config_err_to_addax)?;
        let delimiter_str = self
            .origin_config
            .get_string_or(
                key::FIELD_DELIMITER,
                &constant::DEFAULT_FIELD_DELIMITER.to_string(),
            )
            .map_err(config_err_to_addax)?;
        let delimiter_char = {
            let mut chars = delimiter_str.chars();
            match (chars.next(), chars.next()) {
                (Some(ch), None) => ch,
                _ => {
                    return Err(AddaxException::illegal_config_value(
                        key::FIELD_DELIMITER,
                        delimiter_str,
                    ));
                }
            }
        };

        let content =
            FileHelper::read_file_to_string(Path::new(file_name), compress.as_deref(), &encoding)?;
        let Some(header_line) = content.lines().next() else {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!("The file '{file_name}' is empty; cannot resolve column names from header"),
            ));
        };

        let column_names: Vec<String> = if delimiter_char == '\n' || delimiter_char == '\r' {
            vec![header_line.to_owned()]
        } else {
            parse_delimited_line(header_line, delimiter_char)
        };

        let mut columns = self
            .origin_config
            .get_list_configuration(key::COLUMN)
            .map_err(config_err_to_addax)?;
        for col in &mut columns {
            if let Some(name) = col.get_string(key::NAME).map_err(config_err_to_addax)? {
                let idx = column_names
                    .iter()
                    .position(|hdr| hdr.eq_ignore_ascii_case(&name))
                    .ok_or_else(|| {
                        AddaxException::new(
                            ErrorCode::IllegalValue,
                            format!(
                                "The name '{name}' DOES NOT exists in file header: {column_names:?}"
                            ),
                        )
                    })?;
                col.set(key::INDEX, Value::from(idx))
                    .map_err(config_err_to_addax)?;
            }
        }

        let updated = Value::Array(columns.into_iter().map(Configuration::into_value).collect());
        self.origin_config
            .set(key::COLUMN, updated)
            .map_err(config_err_to_addax)?;
        Ok(())
    }
}

/// Task-level executor mirroring `TxtFileReader.Task`.
#[derive(Debug, Clone)]
pub struct TxtFileReaderTask {
    slice_config: Configuration,
    source_files: Vec<String>,
}

impl TxtFileReaderTask {
    /// Initializes a `TxtFileReaderTask` from a split slice configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `sourceFiles` cannot be read from `slice_config`.
    pub fn new(slice_config: Configuration) -> Result<Self, AddaxException> {
        let source_files = slice_config
            .get_string_list(key::SOURCE_FILES)
            .map_err(config_err_to_addax)?;
        Ok(Self {
            slice_config,
            source_files,
        })
    }

    /// Reads every assigned source file in order and emits records to `emitter`.
    ///
    /// Logs `"Reading file {path}"` under logger `"TxtFileReader$Task"` for each file.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing file (`ConfigError`), I/O error (`IoError`),
    /// or fatal downstream emitter error.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        for file_name in &self.source_files {
            logger.info(TASK_LOGGER, &format!("Reading file {file_name}"));
            let file = File::open(file_name).map_err(|err| {
                if err.kind() == io::ErrorKind::NotFound {
                    AddaxException::new(
                        ErrorCode::ConfigError,
                        format!("The file '{file_name}' does not exist"),
                    )
                } else {
                    AddaxException::new(
                        ErrorCode::IoError,
                        format!("Failed to read file '{file_name}': {err}"),
                    )
                }
            })?;
            StorageReaderUtil::read_from_stream(
                file,
                file_name,
                &self.slice_config,
                emitter,
                logger,
            )?;
        }
        Ok(())
    }
}
