//! Addax-compatible structured logging, ASCII banner, progress snapshot, and job summary table
//! formatters mirroring `conf/logback.xml`, `Engine.java`, `CommunicationTool.java`, and
//! `JobContainer.java`.

use std::fmt;
use std::io::Write;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Local};
use rdx_config::StrUtil;

use crate::communication::Communication;

/// Log severity level matching Logback / Addax `-L` / `-Dloglevel` levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum LogLevel {
    /// Emit all log records.
    All = 0,
    /// Debug and above.
    Debug = 1,
    /// Info and above (Addax default).
    #[default]
    Info = 2,
    /// Warn and above.
    Warn = 3,
    /// Error only.
    Error = 4,
    /// Disable all log output.
    Off = 5,
}

impl LogLevel {
    /// Parses a log level string case-insensitively (e.g., `"info"`, `"DEBUG"`, `"OFF"`).
    /// Unrecognized strings fall back to [`LogLevel::Info`], matching Logback's `Level.toLevel`.
    #[must_use]
    pub fn parse_lossy(level: &str) -> Self {
        match level.trim().to_ascii_uppercase().as_str() {
            "ALL" | "TRACE" => Self::All,
            "DEBUG" => Self::Debug,
            "WARN" | "WARNING" => Self::Warn,
            "ERROR" => Self::Error,
            "OFF" => Self::Off,
            _ => Self::Info,
        }
    }

    /// Returns the canonical uppercase label used in Addax log lines (`%-5level`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::All => "ALL",
            Self::Debug => "DEBUG",
            Self::Info => "INFO",
            Self::Warn => "WARN",
            Self::Error => "ERROR",
            Self::Off => "OFF",
        }
    }
}

impl fmt::Display for LogLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Output destination for [`RuntimeLogger`].
#[derive(Clone)]
pub enum LogSink {
    /// Write directly to standard output (`System.out` in `logback.xml`).
    Stdout,
    /// Write to a caller-supplied thread-safe writer (e.g., in-memory buffer or file).
    Writer(Arc<Mutex<Box<dyn Write + Send>>>),
    /// Discard all log output (useful in unit tests).
    Silent,
}

impl fmt::Debug for LogSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stdout => f.write_str("LogSink::Stdout"),
            Self::Writer(_) => f.write_str("LogSink::Writer(..)"),
            Self::Silent => f.write_str("LogSink::Silent"),
        }
    }
}

/// Configurable Addax runtime logger emitting exact `logback.xml` formatted lines:
/// `YYYY-MM-DD HH:MM:SS.SSS [{thread:>12}] {level:<5} {logger:<20} - {msg}`.
#[derive(Debug, Clone)]
pub struct RuntimeLogger {
    sink: LogSink,
    level: LogLevel,
}

impl Default for RuntimeLogger {
    fn default() -> Self {
        Self::stdout(LogLevel::Info)
    }
}

impl RuntimeLogger {
    /// Creates a logger writing to stdout with the given minimum [`LogLevel`].
    #[must_use]
    pub const fn stdout(level: LogLevel) -> Self {
        Self {
            sink: LogSink::Stdout,
            level,
        }
    }

    /// Creates a logger writing to a custom `Write + Send` sink with the given minimum [`LogLevel`].
    #[must_use]
    pub fn writer<W: Write + Send + 'static>(writer: W, level: LogLevel) -> Self {
        Self {
            sink: LogSink::Writer(Arc::new(Mutex::new(Box::new(writer)))),
            level,
        }
    }

    /// Creates a logger backed by a shared writer handle (allowing callers/tests to inspect output).
    #[must_use]
    pub const fn shared_writer(writer: Arc<Mutex<Box<dyn Write + Send>>>, level: LogLevel) -> Self {
        Self {
            sink: LogSink::Writer(writer),
            level,
        }
    }

    /// Creates a silent logger that discards all output.
    #[must_use]
    pub const fn silent() -> Self {
        Self {
            sink: LogSink::Silent,
            level: LogLevel::Off,
        }
    }

    /// Returns the configured minimum [`LogLevel`].
    #[must_use]
    pub const fn level(&self) -> LogLevel {
        self.level
    }

    /// Returns `true` if a message at `level` will be emitted.
    #[must_use]
    pub fn is_enabled(&self, level: LogLevel) -> bool {
        self.level != LogLevel::Off
            && level != LogLevel::Off
            && level >= self.level
            && !matches!(self.sink, LogSink::Silent)
    }

    /// Formats a single log line without trailing newline using the exact Addax Logback pattern:
    /// `YYYY-MM-DD HH:MM:SS.SSS [{thread:>12}] {level:<5} {logger:<20} - {msg}`.
    #[must_use]
    pub fn format_line(
        timestamp: &str,
        thread_name: &str,
        level: LogLevel,
        logger_name: &str,
        msg: &str,
    ) -> String {
        format!(
            "{timestamp} [{thread_name:>12}] {:<5} {logger_name:<20} - {msg}",
            level.as_str()
        )
    }

    /// Emits a log record at `level`.
    pub fn log(&self, level: LogLevel, thread_name: &str, logger_name: &str, msg: &str) {
        if !self.is_enabled(level) {
            return;
        }
        let ts = Local::now().format("%Y-%m-%d %H:%M:%S%.3f").to_string();
        let line = Self::format_line(&ts, thread_name, level, logger_name, msg);
        match &self.sink {
            LogSink::Stdout => {
                let mut out = std::io::stdout().lock();
                let _ = writeln!(out, "{line}");
                let _ = out.flush();
            }
            LogSink::Writer(w) => {
                if let Ok(mut guard) = w.lock() {
                    let _ = writeln!(guard, "{line}");
                    let _ = guard.flush();
                }
            }
            LogSink::Silent => {}
        }
    }

    /// Emits a `DEBUG` log record.
    pub fn debug(&self, thread_name: &str, logger_name: &str, msg: &str) {
        self.log(LogLevel::Debug, thread_name, logger_name, msg);
    }

    /// Emits an `INFO` log record.
    pub fn info(&self, thread_name: &str, logger_name: &str, msg: &str) {
        self.log(LogLevel::Info, thread_name, logger_name, msg);
    }

    /// Emits a `WARN` log record.
    pub fn warn(&self, thread_name: &str, logger_name: &str, msg: &str) {
        self.log(LogLevel::Warn, thread_name, logger_name, msg);
    }

    /// Emits an `ERROR` log record.
    pub fn error(&self, thread_name: &str, logger_name: &str, msg: &str) {
        self.log(LogLevel::Error, thread_name, logger_name, msg);
    }
}

/// Returns the current thread name, defaulting to `"main"` if unnamed.
#[must_use]
pub fn current_thread_name() -> String {
    std::thread::current().name().unwrap_or("main").to_owned()
}

/// Formats the Addax startup ASCII art banner verbatim, matching `Engine.java:164-170`
/// and `rust/app-cases/stream-to-stream-json.stdout`.
#[must_use]
pub fn format_banner(version: &str) -> String {
    format!(
        "\n  ___      _     _            \n / _ \\    | |   | |           \n/ /_\\ \\ __| | __| | __ ___  __\n|  _  |/ _` |/ _` |/ _` \\ \\/ /\n| | | | (_| | (_| | (_| |>  < \n\\_| |_/\\__,_|\\__,_|\\__,_/_/\\_\\\n:: Addax version ::    (v{version})"
    )
}

/// Formats nanoseconds as thousand-grouped seconds with 3 decimal places and trailing `s`
/// (e.g., `"0.000s"`, `"1,234.567s"`), matching `PerfTrace.unitTime(long)`.
#[must_use]
pub fn format_unit_time(nanos: i64) -> String {
    let clamped = nanos.max(0);
    let seconds = (clamped as f64) / 1_000_000_000.0;
    format_grouped_seconds(seconds)
}

fn format_grouped_seconds(seconds: f64) -> String {
    let formatted = format!("{seconds:.3}");
    let Some((int_part, frac_part)) = formatted.split_once('.') else {
        return format!("{formatted}s");
    };

    let (sign, digits) = if let Some(rest) = int_part.strip_prefix('-') {
        ("-", rest)
    } else {
        ("", int_part)
    };

    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3 + frac_part.len() + 3);
    grouped.push_str(sign);
    let len = digits.len();
    for (idx, ch) in digits.chars().enumerate() {
        if idx > 0 && (len - idx).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(ch);
    }
    grouped.push('.');
    grouped.push_str(frac_part);
    grouped.push('s');
    grouped
}

/// Formats the periodic / final progress snapshot line matching
/// `CommunicationTool.Stringify.getSnapshot(Communication)`.
#[must_use]
pub fn format_stats_line(comm: &Communication) -> String {
    let total_records = comm.total_read_records();
    let total_bytes = comm.total_read_bytes();
    let byte_speed = StrUtil::stringify(comm.byte_speed().max(0));
    let record_speed = comm.record_speed().max(0);
    let error_records = comm.total_error_records();
    let error_bytes = comm.total_error_bytes();
    let wait_writer = format_unit_time(comm.wait_writer_time());
    let wait_reader = format_unit_time(comm.wait_reader_time());
    let percentage = comm.percentage() * 100.0;

    let mut out = format!(
        "Total {total_records} records, {total_bytes} bytes | Speed {byte_speed}/s, {record_speed} records/s | Error {error_records} records, {error_bytes} bytes |  All Task WaitWriterTime {wait_writer} |  All Task WaitReaderTime {wait_reader}"
    );

    let tx_succ = comm.transformer_succeed_records();
    let tx_fail = comm.transformer_failed_records();
    let tx_filter = comm.transformer_filter_records();
    let tx_time = comm.transformer_used_time();
    if tx_time > 0 || tx_succ > 0 || tx_fail > 0 || tx_filter > 0 {
        let tx_time_str = format_unit_time(tx_time);
        out.push_str(&format!(
            " | Transformer Success {tx_succ} records | Transformer Error {tx_fail} records | Transformer Filter {tx_filter} records | Transformer usedTime {tx_time_str}"
        ));
    }

    out.push_str(&format!(" | Percentage {percentage:.2}%"));
    out
}

/// Structured end-of-job summary values matching `JobContainer.logStatistics()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SummaryStats {
    /// Job start timestamp in epoch milliseconds.
    pub start_timestamp_ms: i64,
    /// Job end timestamp in epoch milliseconds.
    pub end_timestamp_ms: i64,
    /// Total wall-clock elapsed seconds (`(end - start) / 1000`).
    pub total_costs_secs: i64,
    /// Transfer-phase bytes (`READ_SUCCEED_BYTES`).
    pub total_bytes: i64,
    /// Average bytes per second (`total_bytes / max(1, transfer_costs_secs)`).
    pub byte_speed_per_sec: i64,
    /// Average records per second (`read_succeed_records / max(1, transfer_costs_secs)`).
    pub record_speed_per_sec: i64,
    /// Total read records (`read_succeed_records + read_failed_records`).
    pub total_read_records: i64,
    /// Total error records (`read_failed_records + write_failed_records`).
    pub total_error_records: i64,
    /// Transformer succeeded record count.
    pub transformer_succeed_records: i64,
    /// Transformer failed record count.
    pub transformer_failed_records: i64,
    /// Transformer filtered record count.
    pub transformer_filter_records: i64,
}

/// Formats an epoch millisecond timestamp as `"yyyy-MM-dd HH:mm:ss"` in local timezone.
#[must_use]
pub fn format_timestamp_local(epoch_ms: i64) -> String {
    DateTime::from_timestamp_millis(epoch_ms).map_or_else(
        || "1970-01-01 00:00:00".to_owned(),
        |dt| {
            dt.with_timezone(&Local)
                .format("%Y-%m-%d %H:%M:%S")
                .to_string()
        },
    )
}

/// Formats the final Addax job summary table matching `JobContainer.java:600-624` and
/// `rust/app-cases/stream-to-stream-json.stdout` verbatim.
#[must_use]
pub fn format_summary_table(stats: &SummaryStats) -> String {
    let start_str = format_timestamp_local(stats.start_timestamp_ms);
    let end_str = format_timestamp_local(stats.end_timestamp_ms);
    let took_str = format!("{}s", stats.total_costs_secs);
    let bps_str = format!("{}/s", StrUtil::stringify(stats.byte_speed_per_sec.max(0)));
    let rps_str = format!("{}rec/s", stats.record_speed_per_sec.max(0));

    let mut out = format!(
        "\n{:<26}: {:<18}\n{:<26}: {:<18}\n{:<26}: {:>19}\n{:<26}: {:>19}\n{:<26}: {:>19}\n{:<26}: {:>19}\n{:<26}: {:>19}\n{:<26}: {:>19}\n",
        "Job start  at",
        start_str,
        "Job end    at",
        end_str,
        "Job took secs",
        took_str,
        "Total   bytes",
        stats.total_bytes,
        "Average   bps",
        bps_str,
        "Average   rps",
        rps_str,
        "Number of rec",
        stats.total_read_records,
        "Failed record",
        stats.total_error_records,
    );

    if stats.transformer_succeed_records
        + stats.transformer_failed_records
        + stats.transformer_filter_records
        > 0
    {
        out.push_str(&format!(
            "{:<26}: {:>19}\n{:<26}: {:>19}\n{:<26}: {:>19}\n",
            "Transformer success rec",
            stats.transformer_succeed_records,
            "Transformer failed  rec",
            stats.transformer_failed_records,
            "Transformer filter  rec",
            stats.transformer_filter_records,
        ));
    }

    out
}
