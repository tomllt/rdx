//! Pure-Rust port of Addax `streamwriter` (`StreamWriter.java`, `StreamKey.java`).

use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use encoding_rs::Encoding;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};

use crate::traits::{
    RecordStream, encode_string, map_config_err, map_element_err, resolve_encoding,
};

/// Configuration key constants matching `StreamKey.java`.
pub mod keys {
    /// Field delimiter string (default `"\t"`).
    pub const FIELD_DELIMITER: &str = "fieldDelimiter";
    /// Whether to print records to stdout when file mode is inactive (default `true`).
    pub const PRINT: &str = "print";
    /// Output directory path (file mode activates iff both `path` and `fileName` are non-blank).
    pub const PATH: &str = "path";
    /// Output file name (file mode activates iff both `path` and `fileName` are non-blank).
    pub const FILE_NAME: &str = "fileName";
    /// Number of records written before sleeping in file mode (default `0`).
    pub const RECORD_NUM_BEFORE_SLEEP: &str = "recordNumBeforeSleep";
    /// Sleep duration in seconds in file mode (default `0`).
    pub const SLEEP_TIME: &str = "sleepTime";
    /// Null representation (default `"NULL"`).
    pub const NULL_FORMAT: &str = "nullFormat";
    /// Output character encoding (default `"UTF-8"`).
    pub const ENCODING: &str = "encoding";
    /// Optional record limit / print interval key.
    pub const PRINT_INTERVAL: &str = "printInterval";
    /// Default null flag string (`StreamKey.NULL_FLAG`).
    pub const NULL_FLAG: &str = "NULL";
}

/// Maximum number of raw bytes rendered before truncation (`StreamWriter.MAX_BINARY_PREVIEW`).
const MAX_BINARY_PREVIEW: usize = 64;

/// Statistics accumulated by [`StreamWriterTask`] during a write run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StreamWriterStats {
    /// Total number of records consumed from the upstream [`RecordStream`].
    pub record_count: u64,
    /// Total Addax `byte_size` sum across all consumed records.
    pub byte_count: u64,
}

/// Job-level controller for `streamwriter` (`StreamWriter.Job`).
#[derive(Debug, Clone)]
pub struct StreamWriterJob {
    config: Configuration,
}

impl StreamWriterJob {
    /// Creates a new [`StreamWriterJob`] from the plugin parameter configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self { config }
    }

    /// Validates file-mode directory and clears any pre-existing target file when both `path`
    /// and `fileName` are configured.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let path = self.config.get_string(keys::PATH).map_err(map_config_err)?;
        let file_name = self
            .config
            .get_string(keys::FILE_NAME)
            .map_err(map_config_err)?;

        if let (Some(dir), Some(name)) = (path.as_deref(), file_name.as_deref())
            && !dir.trim().is_empty()
            && !name.trim().is_empty()
        {
            validate_file_target(dir, name)?;
        }
        Ok(())
    }

    /// Returns `mandatory_number` clones of the job configuration (`StreamWriter.Job.split`).
    #[must_use]
    pub fn split(&self, mandatory_number: usize) -> Vec<Configuration> {
        (0..mandatory_number).map(|_| self.config.clone()).collect()
    }

    /// Returns the job configuration.
    #[must_use]
    pub const fn config(&self) -> &Configuration {
        &self.config
    }
}

fn validate_file_target(dir: &str, file_name: &str) -> Result<(), AddaxException> {
    let dir_path = Path::new(dir);
    if dir_path.is_file() {
        return Err(AddaxException::as_addax_exception(
            ErrorCode::IllegalValue,
            "The path you configured is a file, not a directory.",
        ));
    }

    fs::create_dir_all(dir_path).map_err(|e| map_fs_err("Failed to create directory", e))?;

    let file_path = build_file_path(dir, file_name);
    if file_path.exists() {
        fs::remove_file(&file_path).map_err(|e| map_fs_err("Failed to delete file", e))?;
    }
    Ok(())
}

fn build_file_path(dir: &str, file_name: &str) -> PathBuf {
    Path::new(dir).join(file_name)
}

fn map_fs_err(context: &str, err: io::Error) -> AddaxException {
    let code = if err.kind() == io::ErrorKind::PermissionDenied {
        ErrorCode::PermissionError
    } else {
        ErrorCode::IoError
    };
    AddaxException::as_addax_exception_with_cause(code, context, err)
}

/// Task-level runner for `streamwriter` (`StreamWriter.Task`).
#[derive(Debug)]
pub struct StreamWriterTask {
    config: Configuration,
    field_delimiter: String,
    print: bool,
    path: Option<String>,
    file_name: Option<String>,
    record_num_before_sleep: i64,
    sleep_time: i64,
    null_format: String,
    encoding: &'static Encoding,
    print_interval: i64,
    stats: StreamWriterStats,
}

impl StreamWriterTask {
    /// Creates a new [`StreamWriterTask`] from a task slice configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            field_delimiter: "\t".to_owned(),
            print: true,
            path: None,
            file_name: None,
            record_num_before_sleep: 0,
            sleep_time: 0,
            null_format: keys::NULL_FLAG.to_owned(),
            encoding: encoding_rs::UTF_8,
            print_interval: 0,
            stats: StreamWriterStats::default(),
        }
    }

    /// Reads and validates task configuration parameters.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        self.field_delimiter = self
            .config
            .get_string_or(keys::FIELD_DELIMITER, "\t")
            .map_err(map_config_err)?;
        self.print = self
            .config
            .get_bool_or(keys::PRINT, true)
            .map_err(map_config_err)?;
        self.path = self.config.get_string(keys::PATH).map_err(map_config_err)?;
        self.file_name = self
            .config
            .get_string(keys::FILE_NAME)
            .map_err(map_config_err)?;
        self.record_num_before_sleep = self
            .config
            .get_long_or(keys::RECORD_NUM_BEFORE_SLEEP, 0)
            .map_err(map_config_err)?;
        self.sleep_time = self
            .config
            .get_long_or(keys::SLEEP_TIME, 0)
            .map_err(map_config_err)?;
        self.null_format = self
            .config
            .get_string_or(keys::NULL_FORMAT, keys::NULL_FLAG)
            .map_err(map_config_err)?;
        self.print_interval = self
            .config
            .get_long_or(keys::PRINT_INTERVAL, 0)
            .map_err(map_config_err)?;

        let encoding_name = self
            .config
            .get_string_or(keys::ENCODING, "UTF-8")
            .map_err(map_config_err)?;
        self.encoding = resolve_encoding(&encoding_name).ok_or_else(|| {
            AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!("Unsupported encoding [{encoding_name}]"),
            )
        })?;

        if self.record_num_before_sleep < 0 {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                "recordNumber must be greater than 0",
            ));
        }
        if self.sleep_time < 0 {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                "sleep time must be greater than 0",
            ));
        }
        if self.print_interval < 0 {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                "printInterval must not be negative",
            ));
        }

        self.stats = StreamWriterStats::default();
        Ok(())
    }

    /// Returns accumulated record and byte counts from the most recent write run.
    #[must_use]
    pub const fn stats(&self) -> StreamWriterStats {
        self.stats
    }

    /// Writes records to the configured file (if both `path` and `fileName` are non-blank) or
    /// to standard output (when `print` is `true`), otherwise drains and counts records.
    pub fn start_write(
        &mut self,
        stream: &mut impl RecordStream,
    ) -> Result<StreamWriterStats, AddaxException> {
        if let (Some(dir), Some(name)) = (self.path.clone(), self.file_name.clone())
            && !dir.trim().is_empty()
            && !name.trim().is_empty()
        {
            return self.write_to_file(stream, &dir, &name);
        }

        let mut stdout = io::stdout();
        self.start_write_to(stream, &mut stdout)
    }

    /// Generic writer entrypoint writing formatted records to any `W: std::io::Write`.
    ///
    /// When `print` is `false`, records are drained and counted in [`StreamWriterStats`]
    /// without writing any bytes to `writer`.
    pub fn start_write_to<W: Write>(
        &mut self,
        stream: &mut impl RecordStream,
        writer: &mut W,
    ) -> Result<StreamWriterStats, AddaxException> {
        self.stats = StreamWriterStats::default();

        while let Some(record) = stream.next_record()? {
            self.stats.record_count += 1;
            self.stats.byte_count += record.byte_size() as u64;

            if !self.print {
                continue;
            }
            if self.print_interval > 0
                && !(self.stats.record_count - 1).is_multiple_of(self.print_interval as u64)
            {
                continue;
            }

            let line = self.record_to_string(&record)?;
            let encoded = encode_string(&line, self.encoding);
            writer.write_all(&encoded).map_err(|e| {
                AddaxException::as_addax_exception_from_cause(ErrorCode::IoError, e)
            })?;
        }

        if self.print {
            writer.flush().map_err(|e| {
                AddaxException::as_addax_exception_from_cause(ErrorCode::IoError, e)
            })?;
        }

        Ok(self.stats)
    }

    fn write_to_file(
        &mut self,
        stream: &mut impl RecordStream,
        dir: &str,
        file_name: &str,
    ) -> Result<StreamWriterStats, AddaxException> {
        self.stats = StreamWriterStats::default();
        let file_path = build_file_path(dir, file_name);
        let file = File::create(&file_path)
            .map_err(|e| AddaxException::as_addax_exception_from_cause(ErrorCode::IoError, e))?;
        let mut writer = BufWriter::new(file);
        let mut since_sleep: i64 = 0;

        while let Some(record) = stream.next_record()? {
            if self.record_num_before_sleep > 0
                && self.sleep_time > 0
                && since_sleep == self.record_num_before_sleep
            {
                let secs = u64::try_from(self.sleep_time).unwrap_or(0);
                thread::sleep(Duration::from_secs(secs));
                since_sleep = 0;
            }

            self.stats.record_count += 1;
            self.stats.byte_count += record.byte_size() as u64;

            let line = self.record_to_string(&record)?;
            let encoded = encode_string(&line, self.encoding);
            writer.write_all(&encoded).map_err(|e| {
                AddaxException::as_addax_exception_from_cause(ErrorCode::IoError, e)
            })?;
            since_sleep += 1;
        }

        writer
            .flush()
            .map_err(|e| AddaxException::as_addax_exception_from_cause(ErrorCode::IoError, e))?;
        Ok(self.stats)
    }

    /// Formats a single [`DefaultRecord`] into a newline-terminated string matching `StreamWriter.java`.
    pub fn record_to_string(&self, record: &DefaultRecord) -> Result<String, AddaxException> {
        let len = record.column_number();
        if len == 0 {
            return Ok("\n".to_owned());
        }

        let mut out = String::new();
        for i in 0..len {
            if i > 0 {
                out.push_str(&self.field_delimiter);
            }
            let cell = self.format_column(record.get_column(i))?;
            out.push_str(&cell);
        }
        out.push('\n');
        Ok(out)
    }

    /// Formats a single nullable [`Column`] matching `StreamWriter.Task.formatColumn`.
    ///
    /// `Column::Bytes` renders as `"0x"` + uppercase hex (capped at 64 bytes with `...(<len> bytes)`),
    /// matching `StreamWriter.java:247-262` and `stream-to-stream-json.stdout` (`0x6164646178`).
    pub fn format_column(&self, column: Option<&Column>) -> Result<String, AddaxException> {
        let Some(col) = column else {
            return Ok(self.null_format.clone());
        };
        if col.is_null() {
            return Ok(self.null_format.clone());
        }

        if let Column::Bytes { value: Some(bytes) } = col {
            return Ok(format_bytes_hex(bytes));
        }

        match col.as_string().map_err(map_element_err)? {
            Some(s) => Ok(s),
            None => Ok(self.null_format.clone()),
        }
    }
}

fn format_bytes_hex(bytes: &[u8]) -> String {
    let len = bytes.len();
    if len == 0 {
        return "0x".to_owned();
    }
    let show = len.min(MAX_BINARY_PREVIEW);
    let mut hex = String::with_capacity(2 + show * 2 + if len > show { 20 } else { 0 });
    hex.push_str("0x");
    for &b in &bytes[..show] {
        let _ = write!(hex, "{b:02X}");
    }
    if len > show {
        let _ = write!(hex, "...({len} bytes)");
    }
    hex
}
