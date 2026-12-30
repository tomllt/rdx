//! Pure-Rust InfluxDB 2.x Line Protocol, Annotated CSV parser, Reader, and Writer.
//!
//! Ports Addax's `influxdb2reader` and `influxdb2writer` plugins using direct
//! InfluxDB v2 HTTP APIs (`/api/v2/query` and `/api/v2/write`) over `reqwest`
//! with `rustls-tls`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use chrono::DateTime;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord, TimestampValue};
use rdx_storage::{RecordEmitter, RecordStream, StorageLogger, split_configs};
use reqwest::StatusCode;
use reqwest::blocking::Client;
use serde_json::Value;
use url::Url;

use crate::{config_err_to_addax, element_err_to_addax};

const DEFAULT_BATCH_SIZE: usize = 1000;
const DEFAULT_PRECISION: &str = "ms";
const READER_JOB_LOGGER: &str = "InfluxDB2Reader$Job";
const READER_TASK_LOGGER: &str = "InfluxDB2Reader$Task";
const WRITER_JOB_LOGGER: &str = "InfluxDB2Writer$Job";
const WRITER_TASK_LOGGER: &str = "InfluxDB2Writer$Task";

/// Typed field value for InfluxDB 2.x Line Protocol serialization.
#[derive(Debug, Clone, PartialEq)]
pub enum LineProtocolValue {
    /// Signed 64-bit integer field (`123i`).
    Integer(i64),
    /// 64-bit floating-point field (`12.5`).
    Float(f64),
    /// Boolean field (`true` / `false`).
    Boolean(bool),
    /// Quoted string field (`"hello"`).
    String(String),
}

/// Supported InfluxDB 2.x write timestamp precisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WritePrecision {
    /// Seconds (`s`).
    Seconds,
    /// Milliseconds (`ms`).
    Milliseconds,
    /// Microseconds (`us`).
    Microseconds,
    /// Nanoseconds (`ns`).
    Nanoseconds,
}

impl WritePrecision {
    /// Parses a precision string (`"s"`, `"ms"`, `"us"`, `"ns"`, case-insensitive).
    pub fn parse(raw: &str) -> Result<Self, AddaxException> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "s" => Ok(Self::Seconds),
            "ms" => Ok(Self::Milliseconds),
            "us" => Ok(Self::Microseconds),
            "ns" => Ok(Self::Nanoseconds),
            other => Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!("'precision'/'interval' must be one of [s, ms, us, ns], but got [{other}]"),
            )),
        }
    }

    /// Returns the query-parameter string representation (`"s"`, `"ms"`, `"us"`, `"ns"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Seconds => "s",
            Self::Milliseconds => "ms",
            Self::Microseconds => "us",
            Self::Nanoseconds => "ns",
        }
    }

    fn scale_seconds_nanos(self, secs: i64, subsec_nanos: u32) -> i64 {
        match self {
            Self::Seconds => secs,
            Self::Milliseconds => secs
                .saturating_mul(1_000)
                .saturating_add(i64::from(subsec_nanos / 1_000_000)),
            Self::Microseconds => secs
                .saturating_mul(1_000_000)
                .saturating_add(i64::from(subsec_nanos / 1_000)),
            Self::Nanoseconds => secs
                .saturating_mul(1_000_000_000)
                .saturating_add(i64::from(subsec_nanos)),
        }
    }

    fn scale_timestamp_value(self, ts: TimestampValue) -> i64 {
        let secs = ts.epoch_millis.div_euclid(1_000);
        self.scale_seconds_nanos(secs, ts.nanos)
    }
}

/// Escapes an InfluxDB Line Protocol measurement name (`,` and space).
fn escape_measurement(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            ',' | ' ' => {
                out.push('\\');
                out.push(ch);
            }
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            _ => out.push(ch),
        }
    }
    out
}

/// Escapes an InfluxDB Line Protocol tag key, tag value, or field key (`,`, `=`, space).
fn escape_tag_or_field_key(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            ',' | '=' | ' ' => {
                out.push('\\');
                out.push(ch);
            }
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            _ => out.push(ch),
        }
    }
    out
}

/// Escapes an InfluxDB Line Protocol string field value (`\` and `"`).
fn escape_string_field_value(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 2);
    out.push('"');
    for ch in input.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            _ => out.push(ch),
        }
    }
    out.push('"');
    out
}

/// Formats a single InfluxDB 2.x Line Protocol record.
///
/// Tag keys and field keys are emitted in deterministic sorted order (`BTreeMap`),
/// with measurement, tags, field keys, and typed field values properly escaped.
pub fn format_line_protocol(
    measurement: &str,
    tags: &BTreeMap<String, String>,
    fields: &BTreeMap<String, LineProtocolValue>,
    timestamp: Option<i64>,
) -> Result<String, AddaxException> {
    if measurement.trim().is_empty() {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            "InfluxDB line protocol measurement must not be empty",
        ));
    }
    if fields.is_empty() {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            "InfluxDB line protocol requires at least one field",
        ));
    }

    let mut line = escape_measurement(measurement);

    for (k, v) in tags {
        if k.trim().is_empty() {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                "InfluxDB line protocol tag key must not be empty",
            ));
        }
        if v.is_empty() {
            continue;
        }
        line.push(',');
        line.push_str(&escape_tag_or_field_key(k));
        line.push('=');
        line.push_str(&escape_tag_or_field_key(v));
    }

    line.push(' ');
    let mut first_field = true;
    for (k, v) in fields {
        if k.trim().is_empty() {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                "InfluxDB line protocol field key must not be empty",
            ));
        }
        if !first_field {
            line.push(',');
        }
        first_field = false;
        line.push_str(&escape_tag_or_field_key(k));
        line.push('=');
        match v {
            LineProtocolValue::Integer(n) => {
                let _ = write!(line, "{n}i");
            }
            LineProtocolValue::Float(f) => {
                if !f.is_finite() {
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!("InfluxDB line protocol field [{k}] has non-finite float [{f}]"),
                    ));
                }
                let _ = write!(line, "{f}");
            }
            LineProtocolValue::Boolean(b) => {
                line.push_str(if *b { "true" } else { "false" });
            }
            LineProtocolValue::String(s) => {
                line.push_str(&escape_string_field_value(s));
            }
        }
    }

    if let Some(ts) = timestamp {
        let _ = write!(line, " {ts}");
    }

    Ok(line)
}

/// Parses RFC4180 CSV text into rows of string cells, preserving empty lines as empty rows.
fn parse_rfc4180_rows(input: &str) -> Result<Vec<Vec<String>>, AddaxException> {
    let mut rows: Vec<Vec<String>> = Vec::new();
    let mut current_row: Vec<String> = Vec::new();
    let mut field = String::new();
    let mut in_quotes = false;
    let mut field_started = false;

    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if in_quotes {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    let _ = chars.next();
                    field.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                field.push(ch);
            }
        } else {
            match ch {
                '"' if !field_started => {
                    in_quotes = true;
                    field_started = true;
                }
                ',' => {
                    current_row.push(std::mem::take(&mut field));
                    field_started = false;
                }
                '\r' => {
                    if chars.peek() == Some(&'\n') {
                        let _ = chars.next();
                    }
                    if !current_row.is_empty() || !field.is_empty() || field_started {
                        current_row.push(std::mem::take(&mut field));
                    }
                    rows.push(std::mem::take(&mut current_row));
                    field_started = false;
                }
                '\n' => {
                    if !current_row.is_empty() || !field.is_empty() || field_started {
                        current_row.push(std::mem::take(&mut field));
                    }
                    rows.push(std::mem::take(&mut current_row));
                    field_started = false;
                }
                other => {
                    field.push(other);
                    field_started = true;
                }
            }
        }
    }

    if in_quotes {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            "Malformed annotated CSV: unterminated quoted field",
        ));
    }

    if !current_row.is_empty() || !field.is_empty() || field_started {
        current_row.push(field);
        rows.push(current_row);
    }

    Ok(rows)
}

fn is_internal_flux_column(name: &str) -> bool {
    name.is_empty() || matches!(name, "result" | "table" | "_start" | "_stop")
}

fn parse_csv_cell(raw: &str, datatype: Option<&str>) -> Result<Column, AddaxException> {
    let dt = datatype.unwrap_or("string").trim();
    if raw.is_empty() {
        return Ok(match dt {
            "long" | "unsignedLong" => Column::null_long(),
            "double" => Column::null_double(),
            "boolean" => Column::null_bool(),
            "dateTime:RFC3339" | "dateTime:RFC3339Nano" => Column::null_timestamp(),
            "base64Binary" => Column::null_bytes(),
            _ => Column::null_string(),
        });
    }

    match dt {
        "long" => {
            let parsed = raw.parse::<i64>().map_err(|e| {
                AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("Failed to parse InfluxDB long value [{raw}]: {e}"),
                )
            })?;
            Ok(Column::from_i64(Some(parsed)))
        }
        "unsignedLong" => {
            if let Ok(v) = raw.parse::<i64>() {
                Ok(Column::from_i64(Some(v)))
            } else {
                Ok(Column::from_string(Some(raw)))
            }
        }
        "double" => {
            let parsed = raw.parse::<f64>().map_err(|e| {
                AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("Failed to parse InfluxDB double value [{raw}]: {e}"),
                )
            })?;
            Column::from_f64(Some(parsed)).map_err(element_err_to_addax)
        }
        "boolean" => Column::from_bool_str(Some(raw)).map_err(element_err_to_addax),
        "dateTime:RFC3339" | "dateTime:RFC3339Nano" => {
            if let Ok(dt_parsed) = DateTime::parse_from_rfc3339(raw) {
                let ts = TimestampValue::from_seconds_nanos(
                    dt_parsed.timestamp(),
                    dt_parsed.timestamp_subsec_nanos(),
                );
                Ok(Column::from_timestamp(Some(ts)))
            } else {
                Ok(Column::from_string(Some(raw)))
            }
        }
        "base64Binary" => {
            let decoded = BASE64_STANDARD.decode(raw).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("Failed to decode InfluxDB base64Binary value: {e}"),
                )
            })?;
            Ok(Column::from_bytes(Some(decoded)))
        }
        _ => Ok(Column::from_string(Some(raw))),
    }
}

/// Parses an InfluxDB 2.x Annotated CSV response into [`DefaultRecord`]s.
///
/// Skips `#datatype`, `#group`, `#default` annotation lines and blank separator lines,
/// supports multi-table Flux responses, and projects either the requested `columns`
/// or all non-internal columns when `columns` is empty or `["*"]`.
pub fn parse_annotated_csv(
    csv_body: &str,
    columns: &[String],
) -> Result<Vec<DefaultRecord>, AddaxException> {
    let trimmed_body = csv_body.trim_start_matches('\u{feff}');
    let rows = parse_rfc4180_rows(trimmed_body)?;
    let requested: Vec<&str> = columns
        .iter()
        .map(String::as_str)
        .filter(|c| !c.trim().is_empty() && *c != "*")
        .collect();

    let mut records = Vec::new();
    let mut current_datatypes: Option<Vec<String>> = None;
    let mut current_headers: Option<Vec<String>> = None;

    for row in rows {
        let is_blank = row.is_empty() || row.iter().all(|c| c.trim().is_empty());
        if is_blank {
            current_datatypes = None;
            current_headers = None;
            continue;
        }

        if let Some(first) = row.first()
            && first.starts_with('#')
        {
            if first == "#datatype" {
                current_datatypes = Some(row);
            }
            continue;
        }

        let Some(ref headers) = current_headers else {
            current_headers = Some(row);
            continue;
        };

        let mut record = DefaultRecord::new();
        if requested.is_empty() {
            let mut emitted_any = false;
            for (idx, name) in headers.iter().enumerate() {
                if is_internal_flux_column(name) {
                    continue;
                }
                emitted_any = true;
                let cell = row.get(idx).map_or("", String::as_str);
                let dt = current_datatypes
                    .as_ref()
                    .and_then(|dts| dts.get(idx))
                    .map(String::as_str);
                record.add_column(parse_csv_cell(cell, dt)?);
            }
            if !emitted_any {
                for (idx, _name) in headers.iter().enumerate() {
                    let cell = row.get(idx).map_or("", String::as_str);
                    let dt = current_datatypes
                        .as_ref()
                        .and_then(|dts| dts.get(idx))
                        .map(String::as_str);
                    record.add_column(parse_csv_cell(cell, dt)?);
                }
            }
        } else {
            for col_name in &requested {
                if let Some(idx) = headers.iter().position(|h| h == col_name) {
                    let cell = row.get(idx).map_or("", String::as_str);
                    let dt = current_datatypes
                        .as_ref()
                        .and_then(|dts| dts.get(idx))
                        .map(String::as_str);
                    record.add_column(parse_csv_cell(cell, dt)?);
                } else {
                    record.add_column(Column::null_string());
                }
            }
        }
        records.push(record);
    }

    Ok(records)
}

fn build_http_client() -> Result<Client, AddaxException> {
    Client::builder().no_proxy().build().map_err(|e| {
        AddaxException::new(
            ErrorCode::ConnectError,
            format!("Failed to initialize HTTP client for InfluxDB2: {e}"),
        )
    })
}

fn map_http_status(status: StatusCode, body: &str, context: &str) -> AddaxException {
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return AddaxException::new(
            ErrorCode::PermissionError,
            format!("InfluxDB2 {context} authentication/authorization failed ({status}): {body}"),
        );
    }
    AddaxException::new(
        ErrorCode::ExecuteFail,
        format!("InfluxDB2 {context} failed with HTTP {status}: {body}"),
    )
}

fn get_conn_or_root_string(
    config: &Configuration,
    key: &str,
) -> Result<Option<String>, AddaxException> {
    if let Some(conn) = config
        .get_configuration("connection")
        .map_err(config_err_to_addax)?
        && let Some(val) = conn.get_string(key).map_err(config_err_to_addax)?
        && !val.trim().is_empty()
    {
        return Ok(Some(val));
    }
    if let Some(val) = config.get_string(key).map_err(config_err_to_addax)?
        && !val.trim().is_empty()
    {
        return Ok(Some(val));
    }
    Ok(None)
}

fn require_conn_or_root_string(
    config: &Configuration,
    key: &str,
) -> Result<String, AddaxException> {
    get_conn_or_root_string(config, key)?.ok_or_else(|| AddaxException::missing_config(key))
}

fn read_optional_string_list(
    config: &Configuration,
    key: &str,
) -> Result<Vec<String>, AddaxException> {
    let Some(val) = config.get(key).map_err(config_err_to_addax)? else {
        return Ok(Vec::new());
    };
    match val {
        Value::String(s) => {
            if s.trim().is_empty() {
                Ok(Vec::new())
            } else {
                Ok(vec![s.clone()])
            }
        }
        Value::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                match item {
                    Value::String(s) if !s.trim().is_empty() => out.push(s.clone()),
                    _ => {
                        return Err(AddaxException::new(
                            ErrorCode::ConfigError,
                            format!("Every item of '{key}' must be a non-blank string"),
                        ));
                    }
                }
            }
            Ok(out)
        }
        _ => Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!("'{key}' must be a string or list of strings"),
        )),
    }
}

fn flux_quote(value: &str) -> String {
    let escaped = value.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
}

#[derive(Debug, Clone)]
struct InfluxDb2ReaderConfig {
    endpoint: String,
    org: String,
    token: String,
    bucket: Option<String>,
    measurements: Vec<String>,
    range: Vec<String>,
    query: Option<String>,
    columns: Vec<String>,
    limit: Option<i32>,
}

impl InfluxDb2ReaderConfig {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let endpoint = require_conn_or_root_string(config, "endpoint")?;
        let org = require_conn_or_root_string(config, "org")?;
        let token = require_conn_or_root_string(config, "token")?;
        let bucket = get_conn_or_root_string(config, "bucket")?;
        let query = config
            .get_string("query")
            .map_err(config_err_to_addax)?
            .filter(|q| !q.trim().is_empty());

        let mut measurements = Vec::new();
        if let Some(conn) = config
            .get_configuration("connection")
            .map_err(config_err_to_addax)?
        {
            measurements.extend(read_optional_string_list(&conn, "table")?);
            measurements.extend(read_optional_string_list(&conn, "measurement")?);
        }
        if measurements.is_empty() {
            measurements.extend(read_optional_string_list(config, "table")?);
            measurements.extend(read_optional_string_list(config, "measurement")?);
        }

        let range = read_optional_string_list(config, "range")?;
        if query.is_none() {
            if bucket.is_none() {
                return Err(AddaxException::missing_config("bucket"));
            }
            if range.is_empty() {
                return Err(AddaxException::missing_config("range"));
            }
            if range.len() > 2 {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!(
                        "'range' must hold one or two non-blank strings ([start] or [start, stop]), got {}",
                        range.len()
                    ),
                ));
            }
        }

        let limit = config.get_int("limit").map_err(config_err_to_addax)?;
        if let Some(n) = limit
            && n <= 0
        {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!("'limit' must be a positive integer, but got {n}"),
            ));
        }

        let columns: Vec<String> = read_optional_string_list(config, "column")?
            .into_iter()
            .filter(|c| c != "*")
            .collect();

        Ok(Self {
            endpoint,
            org,
            token,
            bucket,
            measurements,
            range,
            query,
            columns,
            limit,
        })
    }

    fn build_flux_query(&self) -> Result<String, AddaxException> {
        if let Some(ref q) = self.query {
            return Ok(q.clone());
        }
        let bucket = self
            .bucket
            .as_deref()
            .ok_or_else(|| AddaxException::missing_config("bucket"))?;
        let start = self
            .range
            .first()
            .ok_or_else(|| AddaxException::missing_config("range"))?;

        let mut stages = Vec::new();
        stages.push(format!("from(bucket: {})", flux_quote(bucket)));
        if let Some(stop) = self.range.get(1) {
            stages.push(format!("  |> range(start: {start}, stop: {stop})"));
        } else {
            stages.push(format!("  |> range(start: {start})"));
        }

        if !self.measurements.is_empty() {
            let pred = self
                .measurements
                .iter()
                .map(|m| format!("r._measurement == {}", flux_quote(m)))
                .collect::<Vec<_>>()
                .join(" or ");
            stages.push(format!("  |> filter(fn: (r) => {pred})"));
        }

        stages.push(
            "  |> pivot(rowKey: [\"_time\"], columnKey: [\"_field\"], valueColumn: \"_value\")"
                .to_owned(),
        );

        if let Some(n) = self.limit {
            stages.push(format!("  |> limit(n: {n})"));
        }

        Ok(stages.join("\n"))
    }
}

/// Job coordinator for `influxdb2reader`.
#[derive(Debug, Clone)]
pub struct InfluxDb2ReaderJob {
    config: Configuration,
}

impl InfluxDb2ReaderJob {
    /// Creates a new `InfluxDb2ReaderJob` from plugin configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self { config }
    }

    /// Initializes the reader job.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Validates required InfluxDB 2.x reader configuration before splitting.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let parsed = InfluxDb2ReaderConfig::from_config(&self.config)?;
        logger.info(
            READER_JOB_LOGGER,
            &format!(
                "Prepared InfluxDB2 reader for endpoint [{}] org [{}]",
                parsed.endpoint, parsed.org
            ),
        );
        Ok(())
    }

    /// Splits the job into reader task configurations.
    pub fn split(&self, _advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        Ok(split_configs(&self.config, 1))
    }

    /// Post-execution hook for `influxdb2reader`.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(READER_JOB_LOGGER, "InfluxDB2 reader job completed");
        Ok(())
    }
}

/// Task executor for `influxdb2reader`.
#[derive(Debug, Clone)]
pub struct InfluxDb2ReaderTask {
    config: InfluxDb2ReaderConfig,
}

impl InfluxDb2ReaderTask {
    /// Creates and validates an `InfluxDb2ReaderTask` from a task slice configuration.
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let parsed = InfluxDb2ReaderConfig::from_config(&config)?;
        Ok(Self { config: parsed })
    }

    /// Executes the Flux query against `/api/v2/query` and emits parsed records.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let flux_query = self.config.build_flux_query()?;
        logger.info(
            READER_TASK_LOGGER,
            &format!("Executing Flux query:\n{flux_query}"),
        );

        let base = self.config.endpoint.trim_end_matches('/');
        let mut url = Url::parse(&format!("{base}/api/v2/query")).map_err(|e| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("Invalid InfluxDB2 endpoint [{}]: {e}", self.config.endpoint),
            )
        })?;
        url.query_pairs_mut().append_pair("org", &self.config.org);

        let client = build_http_client()?;
        let response = client
            .post(url)
            .header("Authorization", format!("Token {}", self.config.token))
            .header("Content-Type", "application/vnd.flux")
            .header("Accept", "application/csv")
            .body(flux_query)
            .send()
            .map_err(|e| {
                AddaxException::new(
                    ErrorCode::ConnectError,
                    format!("Failed to connect to InfluxDB2 query endpoint: {e}"),
                )
            })?;

        let status = response.status();
        let body = response.text().map_err(|e| {
            AddaxException::new(
                ErrorCode::IoError,
                format!("Failed to read InfluxDB2 query response body: {e}"),
            )
        })?;

        if !status.is_success() {
            return Err(map_http_status(status, &body, "query"));
        }

        let records = parse_annotated_csv(&body, &self.config.columns)?;
        for record in records {
            emitter.send(record)?;
        }
        Ok(())
    }
}

fn parse_static_tags(config: &Configuration) -> Result<BTreeMap<String, String>, AddaxException> {
    let raw = match config.get("tags").map_err(config_err_to_addax)? {
        Some(v) => Some(v),
        None => config.get("tag").map_err(config_err_to_addax)?,
    };
    let Some(val) = raw else {
        return Ok(BTreeMap::new());
    };

    let mut out = BTreeMap::new();
    match val {
        Value::Object(map) => {
            for (k, v) in map {
                insert_static_tag(&mut out, k, v)?;
            }
        }
        Value::Array(items) => {
            for item in items {
                let Value::Object(map) = item else {
                    return Err(AddaxException::new(
                        ErrorCode::ConfigError,
                        "Every item of 'tag'/'tags' list must be a {name: value} object",
                    ));
                };
                for (k, v) in map {
                    insert_static_tag(&mut out, k, v)?;
                }
            }
        }
        _ => {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "'tags'/'tag' must be a map or list of {name: value} objects",
            ));
        }
    }
    Ok(out)
}

fn insert_static_tag(
    out: &mut BTreeMap<String, String>,
    key: &str,
    value: &Value,
) -> Result<(), AddaxException> {
    if key.trim().is_empty() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "Static tag name must not be empty",
        ));
    }
    let val_str = match value {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Null | Value::Array(_) | Value::Object(_) => {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!("Static tag [{key}] must hold a scalar value"),
            ));
        }
    };
    out.insert(key.to_owned(), val_str);
    Ok(())
}

#[derive(Debug, Clone)]
struct InfluxDb2WriterConfig {
    endpoint: String,
    org: String,
    bucket: String,
    token: String,
    measurement: String,
    columns: Vec<String>,
    tag_columns: BTreeSet<String>,
    static_tags: BTreeMap<String, String>,
    time_column: Option<String>,
    precision: WritePrecision,
    batch_size: usize,
}

impl InfluxDb2WriterConfig {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let endpoint = require_conn_or_root_string(config, "endpoint")?;
        let org = require_conn_or_root_string(config, "org")?;
        let bucket = require_conn_or_root_string(config, "bucket")?;
        let token = require_conn_or_root_string(config, "token")?;
        let measurement = match get_conn_or_root_string(config, "measurement")? {
            Some(m) => m,
            None => require_conn_or_root_string(config, "table")?,
        };

        let tag_columns_list = read_optional_string_list(config, "tagColumns")?;
        let tag_columns: BTreeSet<String> = tag_columns_list.iter().cloned().collect();
        let field_columns_list = read_optional_string_list(config, "fieldColumns")?;
        let column_list = read_optional_string_list(config, "column")?;
        let time_column = config
            .get_string("timeColumn")
            .map_err(config_err_to_addax)?
            .filter(|s| !s.trim().is_empty());

        let columns = if !column_list.is_empty() {
            if column_list.iter().any(|c| c == "*") {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    "The column list must be explicit and '*' is not supported for InfluxDB2 writer",
                ));
            }
            column_list
        } else if !field_columns_list.is_empty() {
            let mut combined = Vec::new();
            if let Some(ref tc) = time_column {
                combined.push(tc.clone());
            }
            for tc in &tag_columns_list {
                if !combined.contains(tc) {
                    combined.push(tc.clone());
                }
            }
            for fc in &field_columns_list {
                if !combined.contains(fc) {
                    combined.push(fc.clone());
                }
            }
            combined
        } else {
            return Err(AddaxException::missing_config("column"));
        };

        let unique_cols: BTreeSet<&str> = columns.iter().map(String::as_str).collect();
        if unique_cols.len() != columns.len() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!("The column names must be unique, but got {columns:?}"),
            ));
        }

        for tc in &tag_columns {
            if !unique_cols.contains(tc.as_str()) {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!("Tag column [{tc}] is not listed in configured columns {columns:?}"),
                ));
            }
        }

        let static_tags = parse_static_tags(config)?;

        let precision_raw = match config
            .get_string("precision")
            .map_err(config_err_to_addax)?
        {
            Some(p) if !p.trim().is_empty() => p,
            _ => config
                .get_unnecessary_value("interval", DEFAULT_PRECISION)
                .map_err(config_err_to_addax)?,
        };
        let precision = WritePrecision::parse(&precision_raw)?;

        let batch_size_i32 = config
            .get_int_or("batchSize", DEFAULT_BATCH_SIZE as i32)
            .map_err(config_err_to_addax)?;
        if batch_size_i32 <= 0 {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!("'batchSize' must be a positive integer, but got {batch_size_i32}"),
            ));
        }
        let batch_size = usize::try_from(batch_size_i32).map_err(|_| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("'batchSize' is out of range: {batch_size_i32}"),
            )
        })?;

        Ok(Self {
            endpoint,
            org,
            bucket,
            token,
            measurement,
            columns,
            tag_columns,
            static_tags,
            time_column,
            precision,
            batch_size,
        })
    }
}

/// Exhaustively converts any of the 12 [`ColumnType`] variants into a [`LineProtocolValue`].
fn column_to_field_value(column: &Column) -> Result<Option<LineProtocolValue>, AddaxException> {
    if column.is_null() {
        return Ok(None);
    }
    match column.column_type() {
        ColumnType::Null | ColumnType::Bad => Ok(None),
        ColumnType::Int | ColumnType::Long => Ok(column
            .as_long()
            .map_err(element_err_to_addax)?
            .map(LineProtocolValue::Integer)),
        ColumnType::Double => {
            let opt = column.as_double().map_err(element_err_to_addax)?;
            Ok(opt.filter(|v| v.is_finite()).map(LineProtocolValue::Float))
        }
        ColumnType::Bool => Ok(column
            .as_boolean()
            .map_err(element_err_to_addax)?
            .map(LineProtocolValue::Boolean)),
        ColumnType::String => Ok(column
            .as_string()
            .map_err(element_err_to_addax)?
            .map(LineProtocolValue::String)),
        ColumnType::Date | ColumnType::Timestamp => {
            let opt = column.as_string().map_err(element_err_to_addax)?;
            Ok(opt.map(LineProtocolValue::String))
        }
        ColumnType::Bytes => {
            let opt = column.as_bytes().map_err(element_err_to_addax)?;
            Ok(opt.map(|bytes| LineProtocolValue::String(BASE64_STANDARD.encode(bytes))))
        }
        ColumnType::Array | ColumnType::JavaObject => Ok(column
            .as_string()
            .map_err(element_err_to_addax)?
            .map(LineProtocolValue::String)),
    }
}

/// Exhaustively converts any of the 12 [`ColumnType`] variants into a tag string value.
fn column_to_tag_value(column: &Column) -> Result<Option<String>, AddaxException> {
    if column.is_null() {
        return Ok(None);
    }
    match column.column_type() {
        ColumnType::Null | ColumnType::Bad => Ok(None),
        ColumnType::Int | ColumnType::Long => Ok(column
            .as_long()
            .map_err(element_err_to_addax)?
            .map(|v| v.to_string())),
        ColumnType::Double => Ok(column
            .as_double()
            .map_err(element_err_to_addax)?
            .filter(|v| v.is_finite())
            .map(|v| v.to_string())),
        ColumnType::Bool => Ok(column
            .as_boolean()
            .map_err(element_err_to_addax)?
            .map(|v| v.to_string())),
        ColumnType::String
        | ColumnType::Date
        | ColumnType::Timestamp
        | ColumnType::Array
        | ColumnType::JavaObject => column.as_string().map_err(element_err_to_addax),
        ColumnType::Bytes => Ok(column
            .as_bytes()
            .map_err(element_err_to_addax)?
            .map(|bytes| BASE64_STANDARD.encode(bytes))),
    }
}

/// Exhaustively converts a timestamp [`Column`] into an epoch integer in `precision`.
fn column_to_timestamp(
    column: &Column,
    precision: WritePrecision,
) -> Result<Option<i64>, AddaxException> {
    if column.is_null() {
        return Ok(None);
    }
    match column.column_type() {
        ColumnType::Null | ColumnType::Bad => Ok(None),
        ColumnType::Int | ColumnType::Long => column.as_long().map_err(element_err_to_addax),
        ColumnType::Double => {
            let opt = column.as_long().map_err(element_err_to_addax)?;
            Ok(opt)
        }
        ColumnType::Date | ColumnType::Timestamp => {
            let opt = column.as_timestamp().map_err(element_err_to_addax)?;
            Ok(opt.map(|ts| precision.scale_timestamp_value(ts)))
        }
        ColumnType::String => {
            let Some(raw) = column.as_string().map_err(element_err_to_addax)? else {
                return Ok(None);
            };
            parse_timestamp_string(&raw, precision).map(Some)
        }
        ColumnType::Bool | ColumnType::Bytes | ColumnType::Array | ColumnType::JavaObject => {
            Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!(
                    "Timestamp column cannot be of type {:?}",
                    column.column_type()
                ),
            ))
        }
    }
}

fn parse_timestamp_string(raw: &str, precision: WritePrecision) -> Result<i64, AddaxException> {
    let trimmed = raw.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Ok(precision.scale_seconds_nanos(dt.timestamp(), dt.timestamp_subsec_nanos()));
    }
    if let Ok(ts) = TimestampValue::parse_java_str(trimmed) {
        return Ok(precision.scale_timestamp_value(ts));
    }
    if let Ok(epoch) = trimmed.parse::<i64>() {
        return Ok(epoch);
    }
    Err(AddaxException::new(
        ErrorCode::ExecuteFail,
        format!(
            "Failed to parse InfluxDB timestamp [{trimmed}]; expected RFC3339, 'yyyy-mm-dd hh:mm:ss[.f]', or integer epoch"
        ),
    ))
}

/// Job coordinator for `influxdb2writer`.
#[derive(Debug, Clone)]
pub struct InfluxDb2WriterJob {
    config: Configuration,
}

impl InfluxDb2WriterJob {
    /// Creates a new `InfluxDb2WriterJob` from plugin configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self { config }
    }

    /// Initializes the writer job.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Validates writer configuration before task execution.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let parsed = InfluxDb2WriterConfig::from_config(&self.config)?;
        logger.info(
            WRITER_JOB_LOGGER,
            &format!(
                "Prepared InfluxDB2 writer for endpoint [{}] bucket [{}] measurement [{}]",
                parsed.endpoint, parsed.bucket, parsed.measurement
            ),
        );
        Ok(())
    }

    /// Splits the writer job into `advice_number` (at least 1) task slices.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        Ok(split_configs(&self.config, advice_number.max(1)))
    }

    /// Post-execution hook for `influxdb2writer`.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(WRITER_JOB_LOGGER, "InfluxDB2 writer job completed");
        Ok(())
    }
}

/// Task executor for `influxdb2writer`.
#[derive(Debug, Clone)]
pub struct InfluxDb2WriterTask {
    config: InfluxDb2WriterConfig,
}

impl InfluxDb2WriterTask {
    /// Creates and validates an `InfluxDb2WriterTask` from a task slice configuration.
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let parsed = InfluxDb2WriterConfig::from_config(&config)?;
        Ok(Self { config: parsed })
    }

    /// Prepares the writer task.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(
            WRITER_TASK_LOGGER,
            &format!(
                "Starting InfluxDB2 writer task for bucket [{}] measurement [{}]",
                self.config.bucket, self.config.measurement
            ),
        );
        Ok(())
    }

    /// Reads records from `stream`, batches them into Line Protocol payloads, and writes to `/api/v2/write`.
    pub fn start_write(
        &mut self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<usize, AddaxException> {
        let client = build_http_client()?;
        let write_url = self.build_write_url()?;

        let mut batch: Vec<String> = Vec::with_capacity(self.config.batch_size);
        let mut total_written = 0usize;
        let mut skipped = 0usize;

        while let Some(record) = stream.next_record()? {
            match self.record_to_line(&record)? {
                Some(line) => {
                    batch.push(line);
                    if batch.len() >= self.config.batch_size {
                        self.flush_batch(&client, &write_url, &batch)?;
                        total_written += batch.len();
                        batch.clear();
                    }
                }
                None => {
                    skipped += 1;
                }
            }
        }

        if !batch.is_empty() {
            self.flush_batch(&client, &write_url, &batch)?;
            total_written += batch.len();
            batch.clear();
        }

        if skipped > 0 {
            logger.warn(
                WRITER_TASK_LOGGER,
                &format!(
                    "{skipped} record(s) held no non-null field value and were skipped for InfluxDB2"
                ),
            );
        }

        Ok(total_written)
    }

    /// Post-execution hook for `influxdb2writer` task.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(WRITER_TASK_LOGGER, "InfluxDB2 writer task finished");
        Ok(())
    }

    fn build_write_url(&self) -> Result<Url, AddaxException> {
        let base = self.config.endpoint.trim_end_matches('/');
        let mut url = Url::parse(&format!("{base}/api/v2/write")).map_err(|e| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("Invalid InfluxDB2 endpoint [{}]: {e}", self.config.endpoint),
            )
        })?;
        url.query_pairs_mut()
            .append_pair("org", &self.config.org)
            .append_pair("bucket", &self.config.bucket)
            .append_pair("precision", self.config.precision.as_str());
        Ok(url)
    }

    fn flush_batch(
        &self,
        client: &Client,
        url: &Url,
        lines: &[String],
    ) -> Result<(), AddaxException> {
        let payload = lines.join("\n");
        let response = client
            .post(url.clone())
            .header("Authorization", format!("Token {}", self.config.token))
            .header("Content-Type", "text/plain; charset=utf-8")
            .body(payload)
            .send()
            .map_err(|e| {
                AddaxException::new(
                    ErrorCode::ConnectError,
                    format!("Failed to connect to InfluxDB2 write endpoint: {e}"),
                )
            })?;

        let status = response.status();
        let body = response.text().map_err(|e| {
            AddaxException::new(
                ErrorCode::IoError,
                format!("Failed to read InfluxDB2 write response body: {e}"),
            )
        })?;

        if !status.is_success() {
            return Err(map_http_status(status, &body, "write"));
        }

        Ok(())
    }

    fn record_to_line(&self, record: &DefaultRecord) -> Result<Option<String>, AddaxException> {
        let col_count = record.column_number();
        let configured_len = self.config.columns.len();

        let (timestamp, data_offset, time_col_index) = if let Some(ref tc_name) =
            self.config.time_column
        {
            if let Some(pos) = self.config.columns.iter().position(|c| c == tc_name) {
                if col_count != configured_len {
                    return Err(AddaxException::new(
                        ErrorCode::ConfigError,
                        format!(
                            "Record has {col_count} column(s) but InfluxDB2 writer expects {configured_len}"
                        ),
                    ));
                }
                let ts = match record.get_column(pos) {
                    Some(col) => column_to_timestamp(col, self.config.precision)?,
                    None => None,
                };
                (ts, 0usize, Some(pos))
            } else if col_count == configured_len + 1 {
                let ts = match record.get_column(0) {
                    Some(col) => column_to_timestamp(col, self.config.precision)?,
                    None => None,
                };
                (ts, 1usize, None)
            } else {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!(
                        "timeColumn [{tc_name}] not found in columns {:?} and record column count {col_count} != {}",
                        self.config.columns,
                        configured_len + 1
                    ),
                ));
            }
        } else if col_count == configured_len + 1 {
            // Standard Addax convention: column 0 is timestamp, columns 1.. map to `column`.
            let ts = match record.get_column(0) {
                Some(col) => column_to_timestamp(col, self.config.precision)?,
                None => None,
            };
            (ts, 1usize, None)
        } else if col_count == configured_len {
            (None, 0usize, None)
        } else {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!(
                    "Record holds {col_count} column(s) but InfluxDB2 writer expects {configured_len} or {}",
                    configured_len + 1
                ),
            ));
        };

        let mut tags = self.config.static_tags.clone();
        let mut fields = BTreeMap::new();

        for (i, col_name) in self.config.columns.iter().enumerate() {
            if time_col_index == Some(i) {
                continue;
            }
            let Some(col) = record.get_column(i + data_offset) else {
                continue;
            };
            if self.config.tag_columns.contains(col_name) {
                if let Some(tag_val) = column_to_tag_value(col)?
                    && !tag_val.is_empty()
                {
                    tags.insert(col_name.clone(), tag_val);
                }
            } else if let Some(field_val) = column_to_field_value(col)? {
                fields.insert(col_name.clone(), field_val);
            }
        }

        if fields.is_empty() {
            return Ok(None);
        }

        let line = format_line_protocol(&self.config.measurement, &tags, &fields, timestamp)?;
        Ok(Some(line))
    }
}
