//! Global and explicit `ColumnCast` configuration, timezone resolution, date/time parsing &
//! formatting, and character encoding conversions mirroring `ColumnCast.java` and `ColumnEntry.java`.

use std::sync::{Arc, LazyLock, RwLock};

use chrono::{
    DateTime, Datelike, FixedOffset, LocalResult, NaiveDate, NaiveDateTime, NaiveTime, TimeZone,
};
use chrono_tz::Tz;
use encoding_rs::{EncoderResult, Encoding};
use serde::{Deserialize, Serialize};

use crate::column::{Column, DatePayload, DateSubType};
use crate::error::{AddaxError, Result};

/// Default datetime format (`ColumnCast.java:258`).
pub const DEFAULT_DATETIME_FORMAT: &str = "yyyy-MM-dd HH:mm:ss";
/// Default date format (`ColumnCast.java:259`).
pub const DEFAULT_DATE_FORMAT: &str = "yyyy-MM-dd";
/// Default time format (`ColumnCast.java:260`).
pub const DEFAULT_TIME_FORMAT: &str = "HH:mm:ss";
/// Default code-level timezone (`ColumnCast.java:262`). Shipped `conf/core.json` uses `"PRC"`.
pub const DEFAULT_CODE_TIMEZONE: &str = "GMT+8";
/// Default shipped `conf/core.json` timezone (`core.json:14`).
pub const DEFAULT_CORE_JSON_TIMEZONE: &str = "PRC";
/// Default encoding (`ColumnCast.java:263`).
pub const DEFAULT_ENCODING: &str = "UTF-8";

/// Resolved column timezone supporting IANA zones (including `PRC` with historical LMT and
/// 1986–1991 Chinese DST) and fixed `GMT±H[:MM]` offsets, with silent GMT fallback matching
/// `java.util.TimeZone.getTimeZone`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnTimeZone {
    /// IANA timezone via `chrono-tz` (e.g., `PRC`, `Asia/Shanghai`, `America/New_York`).
    Iana(Tz),
    /// Fixed UTC offset (e.g., `GMT+8`, `GMT-05:30`, `UTC`).
    Fixed(FixedOffset),
}

impl ColumnTimeZone {
    /// Parses a Java timezone ID (`"PRC"`, `"GMT+8"`, `"GMT-05:30"`, `"UTC"`, `"Asia/Shanghai"`).
    /// Unrecognized IDs silently fall back to `GMT` (`+00:00`), matching `TimeZone.getTimeZone`.
    #[must_use]
    pub fn parse(spec: &str) -> Self {
        let trimmed = spec.trim();
        if trimmed.eq_ignore_ascii_case("GMT")
            || trimmed.eq_ignore_ascii_case("UTC")
            || trimmed == "Z"
        {
            return Self::utc();
        }

        if let Some(offset) = parse_fixed_gmt_offset(trimmed) {
            return Self::Fixed(offset);
        }

        if let Ok(tz) = trimmed.parse::<Tz>() {
            return Self::Iana(tz);
        }

        Self::utc()
    }

    /// UTC / GMT (`+00:00`).
    #[must_use]
    pub const fn utc() -> Self {
        // INFALLIBLE: offset 0 is always a valid FixedOffset
        Self::Fixed(FixedOffset::east_opt(0).expect("UTC offset 0 is valid"))
    }

    /// Converts a civil `NaiveDateTime` to epoch milliseconds in this timezone.
    #[must_use]
    pub fn local_to_epoch_millis(self, ndt: NaiveDateTime) -> i64 {
        match self {
            Self::Fixed(offset) => offset
                .from_local_datetime(&ndt)
                .single()
                .map_or(0, |dt| dt.timestamp_millis()),
            Self::Iana(tz) => match tz.from_local_datetime(&ndt) {
                LocalResult::Single(dt) => dt.timestamp_millis(),
                LocalResult::Ambiguous(earliest, _) => earliest.timestamp_millis(),
                LocalResult::None => {
                    // Spring-forward DST gap: Java ZonedDateTime.of advances by the gap duration (typically 1h).
                    let shifted = ndt + chrono::Duration::hours(1);
                    match tz.from_local_datetime(&shifted) {
                        LocalResult::Single(dt) | LocalResult::Ambiguous(dt, _) => {
                            dt.timestamp_millis()
                        }
                        LocalResult::None => ndt.and_utc().timestamp_millis(),
                    }
                }
            },
        }
    }

    /// Formats epoch milliseconds using a `chrono` strftime pattern in this timezone.
    pub fn format_epoch_millis(self, millis: i64, chrono_fmt: &str) -> Result<String> {
        let utc_dt = DateTime::from_timestamp_millis(millis).ok_or_else(|| {
            AddaxError::convert_not_support(format!("Timestamp millis out of range: {millis}"))
        })?;
        let rendered = match self {
            Self::Fixed(offset) => utc_dt.with_timezone(&offset).format(chrono_fmt).to_string(),
            Self::Iana(tz) => utc_dt.with_timezone(&tz).format(chrono_fmt).to_string(),
        };
        Ok(rendered)
    }

    /// Formats a civil `NaiveDateTime` attached to this timezone using a `chrono` strftime pattern.
    #[must_use]
    pub fn format_local_in_zone(self, ndt: NaiveDateTime, chrono_fmt: &str) -> String {
        let millis = self.local_to_epoch_millis(ndt);
        self.format_epoch_millis(millis, chrono_fmt)
            .unwrap_or_else(|_| ndt.format(chrono_fmt).to_string())
    }
}

fn parse_fixed_gmt_offset(spec: &str) -> Option<FixedOffset> {
    let rest = if let Some(r) = spec
        .strip_prefix("GMT")
        .or_else(|| spec.strip_prefix("UTC"))
        .or_else(|| spec.strip_prefix("gmt"))
        .or_else(|| spec.strip_prefix("utc"))
    {
        r
    } else if spec.starts_with('+') || spec.starts_with('-') {
        spec
    } else {
        return None;
    };

    let (sign, digits) = if let Some(d) = rest.strip_prefix('+') {
        (1i32, d)
    } else {
        let d = rest.strip_prefix('-')?;
        (-1i32, d)
    };

    let (hours, minutes): (i32, i32) = if let Some((h, m)) = digits.split_once(':') {
        (h.parse().ok()?, m.parse().ok()?)
    } else if digits.len() == 4 && digits.bytes().all(|b| b.is_ascii_digit()) {
        (digits[..2].parse().ok()?, digits[2..].parse().ok()?)
    } else {
        (digits.parse().ok()?, 0)
    };

    if !(0..=18).contains(&hours) || !(0..=59).contains(&minutes) {
        return None;
    }
    let total_secs = sign * (hours * 3600 + minutes * 60);
    FixedOffset::east_opt(total_secs)
}

/// Configuration for `ColumnCast` (`common.column.*`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnCastConfig {
    /// `common.column.datetimeFormat` (default `"yyyy-MM-dd HH:mm:ss"`).
    pub datetime_format: String,
    /// `common.column.dateFormat` (default `"yyyy-MM-dd"`).
    pub date_format: String,
    /// `common.column.timeFormat` (default `"HH:mm:ss"`).
    pub time_format: String,
    /// `common.column.extraFormats` (code default `[]`, `core.json` default `["yyyyMMdd"]`).
    pub extra_formats: Vec<String>,
    /// `common.column.timeZone` (code default `"GMT+8"`, `core.json` default `"PRC"`).
    pub time_zone_name: String,
    /// Parsed `ColumnTimeZone`.
    pub time_zone: ColumnTimeZone,
    /// `common.column.encoding` (default `"UTF-8"`).
    pub encoding: String,
}

impl Default for ColumnCastConfig {
    /// Returns the default configuration matching shipped `conf/core.json`
    /// (`timeZone = "PRC"`, `extraFormats = ["yyyyMMdd"]`, `encoding = "utf-8"`).
    fn default() -> Self {
        Self::core_json_defaults()
    }
}

impl ColumnCastConfig {
    /// Configuration matching shipped `core/src/main/conf/core.json`.
    #[must_use]
    pub fn core_json_defaults() -> Self {
        Self {
            datetime_format: DEFAULT_DATETIME_FORMAT.to_string(),
            date_format: DEFAULT_DATE_FORMAT.to_string(),
            time_format: DEFAULT_TIME_FORMAT.to_string(),
            extra_formats: vec!["yyyyMMdd".to_string()],
            time_zone_name: DEFAULT_CORE_JSON_TIMEZONE.to_string(),
            time_zone: ColumnTimeZone::parse(DEFAULT_CORE_JSON_TIMEZONE),
            encoding: "utf-8".to_string(),
        }
    }

    /// Configuration matching unbound Java code defaults (`GMT+8`, empty `extraFormats`, `UTF-8`).
    #[must_use]
    pub fn code_defaults() -> Self {
        Self {
            datetime_format: DEFAULT_DATETIME_FORMAT.to_string(),
            date_format: DEFAULT_DATE_FORMAT.to_string(),
            time_format: DEFAULT_TIME_FORMAT.to_string(),
            extra_formats: Vec::new(),
            time_zone_name: DEFAULT_CODE_TIMEZONE.to_string(),
            time_zone: ColumnTimeZone::parse(DEFAULT_CODE_TIMEZONE),
            encoding: DEFAULT_ENCODING.to_string(),
        }
    }

    /// Sets `time_zone_name` and updates the resolved `time_zone`.
    #[must_use]
    pub fn with_time_zone(mut self, tz: impl Into<String>) -> Self {
        let name = tz.into();
        self.time_zone = ColumnTimeZone::parse(&name);
        self.time_zone_name = name;
        self
    }

    /// Sets `encoding`.
    #[must_use]
    pub fn with_encoding(mut self, encoding: impl Into<String>) -> Self {
        self.encoding = encoding.into();
        self
    }

    /// Sets `datetime_format`.
    #[must_use]
    pub fn with_datetime_format(mut self, fmt: impl Into<String>) -> Self {
        self.datetime_format = fmt.into();
        self
    }

    /// Sets `date_format`.
    #[must_use]
    pub fn with_date_format(mut self, fmt: impl Into<String>) -> Self {
        self.date_format = fmt.into();
        self
    }

    /// Sets `time_format`.
    #[must_use]
    pub fn with_time_format(mut self, fmt: impl Into<String>) -> Self {
        self.time_format = fmt.into();
        self
    }

    /// Sets `extra_formats`.
    #[must_use]
    pub fn with_extra_formats(mut self, formats: Vec<String>) -> Self {
        self.extra_formats = formats;
        self
    }
}

static GLOBAL_CAST_CONFIG: LazyLock<RwLock<Arc<ColumnCastConfig>>> =
    LazyLock::new(|| RwLock::new(Arc::new(ColumnCastConfig::core_json_defaults())));

/// Process-wide `ColumnCast` facade mirroring `com.wgzhao.addax.core.element.ColumnCast`.
pub struct ColumnCast;

impl ColumnCast {
    /// Binds a new global `ColumnCastConfig` (called at job startup by `Engine`).
    pub fn bind(config: ColumnCastConfig) {
        if let Ok(mut guard) = GLOBAL_CAST_CONFIG.write() {
            *guard = Arc::new(config);
        }
    }

    /// Returns a snapshot of the currently bound global `ColumnCastConfig`.
    #[must_use]
    pub fn current() -> Arc<ColumnCastConfig> {
        GLOBAL_CAST_CONFIG
            .read()
            .map(|g| Arc::clone(&g))
            .unwrap_or_else(|_| Arc::new(ColumnCastConfig::core_json_defaults()))
    }

    /// Returns the currently bound `ColumnTimeZone`.
    #[must_use]
    pub fn time_zone() -> ColumnTimeZone {
        Self::current().time_zone
    }

    /// Parses a string into epoch milliseconds using the configured formats in priority order:
    /// `datetimeFormat` -> `dateFormat` -> `timeFormat` -> `extraFormats`.
    pub fn string_to_date(text: &str, cfg: &ColumnCastConfig) -> Result<i64> {
        let formats = all_formats(cfg);
        for pattern in &formats {
            if let Some(millis) = try_parse_epoch_millis(text, pattern, cfg.time_zone) {
                return Ok(millis);
            }
        }
        Err(AddaxError::convert_not_support(
            "String type cannot be converted to Date.",
        ))
    }

    /// Parses a date/time string into a civil `DateColumn` (or `EpochMillis` if the pattern
    /// contains an explicit offset/zone), mirroring `ColumnCast.parseDateColumn`.
    pub fn parse_date_column(
        text: Option<&str>,
        explicit_format: Option<&str>,
        cfg: &ColumnCastConfig,
    ) -> Result<Column> {
        let Some(value) = text else {
            return Ok(Column::null_date());
        };
        if let Some(fmt) = explicit_format
            && !fmt.trim().is_empty()
        {
            if let Some(col) = try_parse_date_column(value, fmt) {
                return Ok(col);
            }
            return Err(AddaxError::convert_not_support(format!(
                "String[{value}] cannot be parsed with format [{fmt}]."
            )));
        }
        for pattern in all_formats(cfg) {
            if let Some(col) = try_parse_date_column(value, pattern) {
                return Ok(col);
            }
        }
        Err(AddaxError::convert_not_support(
            "String type cannot be converted to Date.",
        ))
    }

    /// Encodes a string into bytes using `cfg.encoding`.
    /// Unmappable characters are replaced with `'?'` (`0x3F`), matching Java `String.getBytes(charset)`.
    pub fn string_to_bytes(text: &str, cfg: &ColumnCastConfig) -> Result<Vec<u8>> {
        let enc = resolve_encoding(&cfg.encoding).ok_or_else(|| {
            AddaxError::convert_not_support("String type cannot be converted to Bytes.")
        })?;

        if std::ptr::eq(enc, encoding_rs::UTF_8) {
            return Ok(text.as_bytes().to_vec());
        }

        let mut encoder = enc.new_encoder();
        let mut out = Vec::with_capacity(text.len());
        let mut buf = [0u8; 256];
        let mut remaining = text;

        loop {
            let (result, read, written) =
                encoder.encode_from_utf8_without_replacement(remaining, &mut buf, true);
            out.extend_from_slice(&buf[..written]);
            remaining = &remaining[read..];
            match result {
                EncoderResult::InputEmpty => break,
                EncoderResult::OutputFull => {}
                EncoderResult::Unmappable(_) => {
                    // Java CharsetEncoder replaces unmappable characters with '?' (0x3F).
                    out.push(b'?');
                }
            }
        }

        Ok(out)
    }

    /// Decodes bytes into a `String` using `cfg.encoding`.
    /// Malformed byte sequences are replaced with `U+FFFD`, matching Java `new String(bytes, charset)`.
    pub fn bytes_to_string(bytes: &[u8], cfg: &ColumnCastConfig) -> Result<String> {
        let enc = resolve_encoding(&cfg.encoding).ok_or_else(|| {
            AddaxError::convert_not_support(format!(
                "Unsupported encoding [{}] when converting Bytes to String.",
                cfg.encoding
            ))
        })?;
        let (decoded, _had_errors) = enc.decode_without_bom_handling(bytes);
        Ok(decoded.into_owned())
    }

    /// Formats a `Date` column into a string using `cfg` (`DateCast.asString`).
    pub fn date_to_string(
        payload: Option<&DatePayload>,
        sub_type: DateSubType,
        cfg: &ColumnCastConfig,
    ) -> Result<Option<String>> {
        let Some(raw) = payload else {
            return Ok(None);
        };

        let formatted = match sub_type {
            DateSubType::Date => {
                let fmt = java_pattern_to_chrono(&cfg.date_format);
                match raw {
                    DatePayload::CivilDate(d) => {
                        if pattern_has_time_or_zone(&fmt) {
                            let ndt = d.and_hms_opt(0, 0, 0).unwrap_or_default();
                            cfg.time_zone.format_local_in_zone(ndt, &fmt)
                        } else {
                            d.format(&fmt).to_string()
                        }
                    }
                    DatePayload::CivilDateTime(dt) => {
                        if pattern_has_zone(&fmt) {
                            cfg.time_zone.format_local_in_zone(*dt, &fmt)
                        } else {
                            dt.format(&fmt).to_string()
                        }
                    }
                    DatePayload::CivilTime(t) => {
                        let ndt = NaiveDate::from_ymd_opt(1970, 1, 1)
                            .unwrap_or_default()
                            .and_time(*t);
                        cfg.time_zone.format_local_in_zone(ndt, &fmt)
                    }
                    DatePayload::EpochMillis(ms) => cfg.time_zone.format_epoch_millis(*ms, &fmt)?,
                }
            }
            DateSubType::Time => {
                let fmt = java_pattern_to_chrono(&cfg.time_format);
                match raw {
                    DatePayload::CivilTime(t) => {
                        if pattern_has_date_or_zone(&fmt) {
                            let ndt = NaiveDate::from_ymd_opt(1970, 1, 1)
                                .unwrap_or_default()
                                .and_time(*t);
                            cfg.time_zone.format_local_in_zone(ndt, &fmt)
                        } else {
                            t.format(&fmt).to_string()
                        }
                    }
                    DatePayload::CivilDateTime(dt) => {
                        if pattern_has_zone(&fmt) {
                            cfg.time_zone.format_local_in_zone(*dt, &fmt)
                        } else {
                            dt.format(&fmt).to_string()
                        }
                    }
                    DatePayload::CivilDate(d) => {
                        let ndt = d.and_hms_opt(0, 0, 0).unwrap_or_default();
                        cfg.time_zone.format_local_in_zone(ndt, &fmt)
                    }
                    DatePayload::EpochMillis(ms) => cfg.time_zone.format_epoch_millis(*ms, &fmt)?,
                }
            }
            DateSubType::DateTime => {
                let fmt = java_pattern_to_chrono(&cfg.datetime_format);
                match raw {
                    DatePayload::CivilDateTime(dt) => {
                        if pattern_has_zone(&fmt) {
                            cfg.time_zone.format_local_in_zone(*dt, &fmt)
                        } else {
                            dt.format(&fmt).to_string()
                        }
                    }
                    DatePayload::CivilDate(d) => {
                        let ndt = d.and_hms_opt(0, 0, 0).unwrap_or_default();
                        if pattern_has_zone(&fmt) {
                            cfg.time_zone.format_local_in_zone(ndt, &fmt)
                        } else {
                            ndt.format(&fmt).to_string()
                        }
                    }
                    DatePayload::CivilTime(t) => {
                        let ndt = NaiveDate::from_ymd_opt(1970, 1, 1)
                            .unwrap_or_default()
                            .and_time(*t);
                        if pattern_has_zone(&fmt) {
                            cfg.time_zone.format_local_in_zone(ndt, &fmt)
                        } else {
                            ndt.format(&fmt).to_string()
                        }
                    }
                    DatePayload::EpochMillis(ms) => cfg.time_zone.format_epoch_millis(*ms, &fmt)?,
                }
            }
        };

        Ok(Some(formatted))
    }
}

/// Reader column descriptor mirroring `com.wgzhao.addax.core.element.ColumnEntry`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnEntry {
    /// Zero-based column index.
    pub index: Option<usize>,
    /// Column type name (e.g., `"string"`, `"long"`, `"date"`).
    #[serde(rename = "type")]
    pub col_type: Option<String>,
    /// Constant value override.
    pub value: Option<String>,
    /// Explicit date/time format pattern.
    pub format: Option<String>,
}

fn all_formats(cfg: &ColumnCastConfig) -> Vec<&str> {
    let mut out = Vec::with_capacity(3 + cfg.extra_formats.len());
    out.push(cfg.datetime_format.as_str());
    out.push(cfg.date_format.as_str());
    out.push(cfg.time_format.as_str());
    for extra in &cfg.extra_formats {
        out.push(extra.as_str());
    }
    out
}

fn resolve_encoding(name: &str) -> Option<&'static Encoding> {
    let trimmed = name.trim();
    if let Some(enc) = Encoding::for_label(trimmed.as_bytes()) {
        return Some(enc);
    }
    // Common Java charset aliases
    if trimmed.eq_ignore_ascii_case("US-ASCII") || trimmed.eq_ignore_ascii_case("ASCII") {
        return Some(encoding_rs::WINDOWS_1252);
    }
    None
}

fn try_parse_epoch_millis(text: &str, java_pattern: &str, tz: ColumnTimeZone) -> Option<i64> {
    let chrono_fmt = java_pattern_to_chrono(java_pattern);

    if pattern_has_zone(&chrono_fmt)
        && let Ok(dt) = DateTime::parse_from_str(text, &chrono_fmt)
    {
        return Some(dt.timestamp_millis());
    }

    if let Ok(ndt) = NaiveDateTime::parse_from_str(text, &chrono_fmt) {
        return Some(tz.local_to_epoch_millis(ndt));
    }

    if let Ok(nd) = NaiveDate::parse_from_str(text, &chrono_fmt) {
        let ndt = nd.and_hms_opt(0, 0, 0)?;
        return Some(tz.local_to_epoch_millis(ndt));
    }

    if let Ok(nt) = NaiveTime::parse_from_str(text, &chrono_fmt) {
        let ndt = NaiveDate::from_ymd_opt(1970, 1, 1)?.and_time(nt);
        return Some(tz.local_to_epoch_millis(ndt));
    }

    None
}

fn try_parse_date_column(text: &str, java_pattern: &str) -> Option<Column> {
    let chrono_fmt = java_pattern_to_chrono(java_pattern);

    if pattern_has_zone(&chrono_fmt)
        && let Ok(dt) = DateTime::parse_from_str(text, &chrono_fmt)
    {
        return Some(Column::date_from_epoch_millis(Some(dt.timestamp_millis())));
    }

    if let Ok(ndt) = NaiveDateTime::parse_from_str(text, &chrono_fmt) {
        return Some(Column::date_from_naive_datetime(Some(ndt)));
    }

    if let Ok(nd) = NaiveDate::parse_from_str(text, &chrono_fmt) {
        let ndt = nd.and_hms_opt(0, 0, 0)?;
        return Some(Column::date_from_naive_datetime(Some(ndt)));
    }

    if let Ok(nt) = NaiveTime::parse_from_str(text, &chrono_fmt) {
        let ndt = NaiveDate::from_ymd_opt(1970, 1, 1)?.and_time(nt);
        return Some(Column::date_from_naive_datetime(Some(ndt)));
    }

    None
}

/// Translates a Java `DateTimeFormatter` / `SimpleDateFormat` pattern into a `chrono` strftime pattern.
#[must_use]
pub fn java_pattern_to_chrono(pattern: &str) -> String {
    let chars: Vec<char> = pattern.chars().collect();
    let mut out = String::with_capacity(pattern.len() + 8);
    let mut i = 0;

    while i < chars.len() {
        let ch = chars[i];
        if ch == '\'' {
            // Quoted literal in Java date patterns ('' represents a literal ')
            i += 1;
            if i < chars.len() && chars[i] == '\'' {
                out.push('\'');
                i += 1;
                continue;
            }
            while i < chars.len() {
                if chars[i] == '\'' {
                    if i + 1 < chars.len() && chars[i + 1] == '\'' {
                        out.push('\'');
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    if chars[i] == '%' {
                        out.push_str("%%");
                    } else {
                        out.push(chars[i]);
                    }
                    i += 1;
                }
            }
            continue;
        }

        if ch == '%' {
            out.push_str("%%");
            i += 1;
            continue;
        }

        if ch.is_ascii_alphabetic() {
            let start = i;
            while i < chars.len() && chars[i] == ch {
                i += 1;
            }
            let count = i - start;
            match ch {
                'y' | 'Y' => {
                    if count == 2 {
                        out.push_str("%y");
                    } else {
                        out.push_str("%Y");
                    }
                }
                'M' => match count {
                    1 | 2 => out.push_str("%m"),
                    3 => out.push_str("%b"),
                    _ => out.push_str("%B"),
                },
                'd' => out.push_str("%d"),
                'H' => out.push_str("%H"),
                'h' => out.push_str("%I"),
                'm' => out.push_str("%M"),
                's' => out.push_str("%S"),
                'S' => match count {
                    3 => out.push_str("%3f"),
                    6 => out.push_str("%6f"),
                    9 => out.push_str("%9f"),
                    _ => out.push_str("%f"),
                },
                'a' => out.push_str("%p"),
                'E' => {
                    if count >= 4 {
                        out.push_str("%A");
                    } else {
                        out.push_str("%a");
                    }
                }
                'D' => out.push_str("%j"),
                'Z' => out.push_str("%z"),
                'X' => {
                    if count >= 3 {
                        out.push_str("%:z");
                    } else if count == 2 {
                        out.push_str("%z");
                    } else {
                        out.push_str("%#z");
                    }
                }
                'z' => out.push_str("%Z"),
                _ => {
                    for _ in 0..count {
                        out.push(ch);
                    }
                }
            }
        } else {
            out.push(ch);
            i += 1;
        }
    }

    out
}

fn pattern_has_zone(chrono_fmt: &str) -> bool {
    chrono_fmt.contains("%z")
        || chrono_fmt.contains("%:z")
        || chrono_fmt.contains("%#z")
        || chrono_fmt.contains("%Z")
}

fn pattern_has_time_or_zone(chrono_fmt: &str) -> bool {
    pattern_has_zone(chrono_fmt)
        || chrono_fmt.contains("%H")
        || chrono_fmt.contains("%I")
        || chrono_fmt.contains("%M")
        || chrono_fmt.contains("%S")
}

fn pattern_has_date_or_zone(chrono_fmt: &str) -> bool {
    pattern_has_zone(chrono_fmt)
        || chrono_fmt.contains("%Y")
        || chrono_fmt.contains("%y")
        || chrono_fmt.contains("%m")
        || chrono_fmt.contains("%d")
}

/// Formats a `NaiveDateTime` and nanosecond component using `java.sql.Timestamp.toString()` rules
/// (`yyyy-mm-dd hh:mm:ss.fffffffff`, trimming trailing fractional zeros down to at least `.0`).
#[must_use]
pub fn format_java_timestamp_local(epoch_millis: i64, nanos: u32) -> String {
    let dt = DateTime::from_timestamp_millis(epoch_millis)
        .map(|u| u.with_timezone(&chrono::Local).naive_local())
        .unwrap_or_default();

    let year = dt.year();
    let month = dt.month();
    let day = dt.day();
    let time = dt.time();

    let frac = if nanos == 0 {
        "0".to_string()
    } else {
        let padded = format!("{nanos:09}");
        let trimmed = padded.trim_end_matches('0');
        if trimmed.is_empty() {
            "0".to_string()
        } else {
            trimmed.to_string()
        }
    };

    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}.{frac}",
        chrono::Timelike::hour(&time),
        chrono::Timelike::minute(&time),
        chrono::Timelike::second(&time),
    )
}
