//! Typed nullable `Column` values and the complete 7x9 Addax conversion matrix.

use std::fmt;
use std::str::FromStr;

use chrono::{
    DateTime, Local, LocalResult, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Timelike,
};
use num_bigint::{BigInt, Sign};
use num_traits::{ToPrimitive, Zero};
use serde::{Deserialize, Serialize};

use crate::cast::{ColumnCast, ColumnCastConfig, format_java_timestamp_local};
use crate::decimal::{BigDecimal, format_java_double_plain};
use crate::error::{AddaxError, Result};
use crate::overflow::{validate_double_not_overflow, validate_long_not_overflow};

/// Computes Java `String.length()` (UTF-16 code unit count), used by Addax for `byteSize`
/// and string indexing in `dx_substr`, `dx_pad`, and `dx_replace`.
#[must_use]
pub fn utf16_len(s: &str) -> usize {
    if s.is_ascii() {
        s.len()
    } else {
        s.encode_utf16().count()
    }
}

/// Column type enum mirroring all 12 variants of `com.wgzhao.addax.core.element.Column.Type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ColumnType {
    /// Placeholder error variant.
    Bad,
    /// Placeholder null variant.
    Null,
    /// Unused integer variant (`LongColumn` is used for `Integer`).
    Int,
    /// 64-bit integer or arbitrary-precision `BigInteger`.
    Long,
    /// Decimal / floating-point stored lazily as raw string.
    Double,
    /// UTF-16 length-accounted string.
    String,
    /// Boolean cell.
    Bool,
    /// Date / Time / DateTime cell.
    Date,
    /// Raw byte array cell.
    Bytes,
    /// Nanosecond-precision SQL timestamp cell.
    Timestamp,
    /// Placeholder array variant.
    Array,
    /// Placeholder Java object variant.
    JavaObject,
}

/// Internal storage of `LongColumn` (`Long` fast-path vs `BigInteger` fallback).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LongValue {
    /// Signed 64-bit integer (`[-2^63, 2^63 - 1]`).
    I64(i64),
    /// Arbitrary-precision integer outside 64-bit signed range.
    Big(Box<BigInt>),
}

impl LongValue {
    /// Returns `true` if the value is zero.
    #[must_use]
    pub fn is_zero(&self) -> bool {
        match self {
            Self::I64(v) => *v == 0,
            Self::Big(bi) => bi.is_zero(),
        }
    }

    /// Converts to `BigInt`.
    #[must_use]
    pub fn to_big_int(&self) -> BigInt {
        match self {
            Self::I64(v) => BigInt::from(*v),
            Self::Big(bi) => (**bi).clone(),
        }
    }

    /// Low 64 bits matching Java `BigInteger.longValue()` (two's complement truncation).
    #[must_use]
    pub fn wrapping_i64(&self) -> i64 {
        match self {
            Self::I64(v) => *v,
            Self::Big(bi) => {
                let (sign, digits) = bi.to_u64_digits();
                let low = digits.first().copied().unwrap_or(0);
                match sign {
                    Sign::Minus => (low.wrapping_neg()) as i64,
                    Sign::NoSign => 0,
                    Sign::Plus => low as i64,
                }
            }
        }
    }
}

impl fmt::Display for LongValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::I64(v) => write!(f, "{v}"),
            Self::Big(bi) => write!(f, "{bi}"),
        }
    }
}

/// Date subtype mirroring `DateColumn.DateType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DateSubType {
    /// Civil date only.
    Date,
    /// Wall-clock time of day only.
    Time,
    /// Date and time (default).
    DateTime,
}

/// Internal payload of `DateColumn`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatePayload {
    /// Unix epoch milliseconds (`DateColumn(Long / Date / Timestamp)`).
    EpochMillis(i64),
    /// Civil calendar date (`DateColumn(LocalDate / java.sql.Date)`).
    CivilDate(NaiveDate),
    /// Wall-clock time of day (`DateColumn(LocalTime / java.sql.Time)`).
    CivilTime(NaiveTime),
    /// Civil date and time (`DateColumn(LocalDateTime)`).
    CivilDateTime(NaiveDateTime),
}

/// Nanosecond-precision SQL timestamp mirroring `java.sql.Timestamp`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TimestampValue {
    /// Epoch milliseconds (whole seconds * 1000 + nanos / 1_000_000).
    pub epoch_millis: i64,
    /// Nanosecond-of-second (`0..=999_999_999`).
    pub nanos: u32,
}

impl TimestampValue {
    /// Creates a `TimestampValue` from epoch milliseconds.
    #[must_use]
    pub fn from_epoch_millis(epoch_millis: i64) -> Self {
        let sub_ms = u32::try_from(epoch_millis.rem_euclid(1000)).unwrap_or(0);
        Self {
            epoch_millis,
            nanos: sub_ms * 1_000_000,
        }
    }

    /// Creates a `TimestampValue` from epoch seconds and nanosecond-of-second.
    #[must_use]
    pub fn from_seconds_nanos(secs: i64, nanos: u32) -> Self {
        let clamped_nanos = nanos % 1_000_000_000;
        let epoch_millis = secs
            .saturating_mul(1000)
            .saturating_add(i64::from(clamped_nanos / 1_000_000));
        Self {
            epoch_millis,
            nanos: clamped_nanos,
        }
    }

    /// Parses `"yyyy-[m]m-[d]d hh:mm:ss[.f...]"` in local timezone, matching `java.sql.Timestamp.valueOf`.
    pub fn parse_java_str(s: &str) -> Result<Self> {
        let trimmed = s.trim();
        let (date_part, time_part) = trimmed.split_once(' ').ok_or_else(|| {
            AddaxError::illegal_value("Timestamp format must be yyyy-mm-dd hh:mm:ss[.fffffffff]")
        })?;

        let date_parts: Vec<&str> = date_part.split('-').collect();
        if date_parts.len() != 3 {
            return Err(AddaxError::illegal_value(
                "Timestamp format must be yyyy-mm-dd hh:mm:ss[.fffffffff]",
            ));
        }
        let year: i32 = date_parts[0].parse().map_err(|_| {
            AddaxError::illegal_value("Timestamp format must be yyyy-mm-dd hh:mm:ss[.fffffffff]")
        })?;
        let month: u32 = date_parts[1].parse().map_err(|_| {
            AddaxError::illegal_value("Timestamp format must be yyyy-mm-dd hh:mm:ss[.fffffffff]")
        })?;
        let day: u32 = date_parts[2].parse().map_err(|_| {
            AddaxError::illegal_value("Timestamp format must be yyyy-mm-dd hh:mm:ss[.fffffffff]")
        })?;

        let (hms, frac_opt) = match time_part.split_once('.') {
            Some((h, f)) => (h, Some(f)),
            None => (time_part, None),
        };
        let time_parts: Vec<&str> = hms.split(':').collect();
        if time_parts.len() != 3 {
            return Err(AddaxError::illegal_value(
                "Timestamp format must be yyyy-mm-dd hh:mm:ss[.fffffffff]",
            ));
        }
        let hour: u32 = time_parts[0].parse().map_err(|_| {
            AddaxError::illegal_value("Timestamp format must be yyyy-mm-dd hh:mm:ss[.fffffffff]")
        })?;
        let min: u32 = time_parts[1].parse().map_err(|_| {
            AddaxError::illegal_value("Timestamp format must be yyyy-mm-dd hh:mm:ss[.fffffffff]")
        })?;
        let sec: u32 = time_parts[2].parse().map_err(|_| {
            AddaxError::illegal_value("Timestamp format must be yyyy-mm-dd hh:mm:ss[.fffffffff]")
        })?;

        let nanos: u32 = if let Some(frac) = frac_opt {
            if frac.is_empty() || frac.len() > 9 || !frac.bytes().all(|b| b.is_ascii_digit()) {
                return Err(AddaxError::illegal_value(
                    "Timestamp format must be yyyy-mm-dd hh:mm:ss[.fffffffff]",
                ));
            }
            let mut padded = String::from(frac);
            while padded.len() < 9 {
                padded.push('0');
            }
            padded.parse().map_err(|_| {
                AddaxError::illegal_value(
                    "Timestamp format must be yyyy-mm-dd hh:mm:ss[.fffffffff]",
                )
            })?
        } else {
            0
        };

        let nd = NaiveDate::from_ymd_opt(year, month, day).ok_or_else(|| {
            AddaxError::illegal_value("Timestamp format must be yyyy-mm-dd hh:mm:ss[.fffffffff]")
        })?;
        let nt = NaiveTime::from_hms_nano_opt(hour, min, sec, nanos).ok_or_else(|| {
            AddaxError::illegal_value("Timestamp format must be yyyy-mm-dd hh:mm:ss[.fffffffff]")
        })?;
        let ndt = nd.and_time(nt);
        let millis = local_ndt_to_epoch_millis(ndt);
        Ok(Self {
            epoch_millis: millis,
            nanos,
        })
    }

    /// Formats matching `java.sql.Timestamp.toString()`.
    #[must_use]
    pub fn to_java_string(self) -> String {
        format_java_timestamp_local(self.epoch_millis, self.nanos)
    }
}

/// Typed nullable cell mirroring all 7 concrete Addax `Column` subclasses.
#[derive(Debug, Clone, PartialEq)]
pub enum Column {
    /// `BoolColumn` (`BoolColumn.java`).
    Bool {
        /// Nullable boolean payload.
        value: Option<bool>,
        /// Explicit byte size (`1` for `BoolColumn(Boolean)` and `BoolColumn()`, `0` for `BoolColumn((String) null)`).
        byte_size: usize,
    },
    /// `BytesColumn` (`BytesColumn.java`).
    Bytes {
        /// Nullable raw byte array.
        value: Option<Vec<u8>>,
    },
    /// `LongColumn` (`LongColumn.java`).
    Long {
        /// Nullable integer payload (`i64` fast-path or `BigInt`).
        value: Option<LongValue>,
        /// Explicit byte size (`8` for numeric constructors, `utf16_len(s)` for string constructor, `0` for null).
        byte_size: usize,
    },
    /// `DoubleColumn` (`DoubleColumn.java`).
    Double {
        /// Lazily-validated raw decimal string.
        raw: Option<String>,
        /// UTF-16 code unit count of `raw`.
        byte_size: usize,
    },
    /// `StringColumn` (`StringColumn.java`).
    String {
        /// Nullable string payload.
        value: Option<String>,
        /// Cached UTF-16 code unit count (`String.length()`).
        byte_size: usize,
    },
    /// `DateColumn` (`DateColumn.java`).
    Date {
        /// Nullable date/time payload.
        value: Option<DatePayload>,
        /// Subtype (`Date`, `Time`, `DateTime`).
        sub_type: DateSubType,
        /// Nanosecond-of-second (`0..=999_999_999`).
        nanos: u32,
        /// Fractional precision (`-1` if unset).
        precision: i32,
    },
    /// `TimestampColumn` (`TimestampColumn.java`).
    Timestamp {
        /// Nullable `TimestampValue` (`byte_size` is `12` when `Some`, `0` when `None`).
        value: Option<TimestampValue>,
    },
}

impl Column {
    // -------------------------------------------------------------------------
    // Constructors (mirroring every Java subclass constructor & byteSize rule)
    // -------------------------------------------------------------------------

    /// Mirrors `new BoolColumn()` (`rawData = null, byteSize = 1`).
    #[must_use]
    pub const fn null_bool() -> Self {
        Self::Bool {
            value: None,
            byte_size: 1,
        }
    }

    /// Mirrors `new BoolColumn(Boolean bool)` (`byteSize = 1` even when `None`).
    #[must_use]
    pub const fn from_bool(value: Option<bool>) -> Self {
        Self::Bool {
            value,
            byte_size: 1,
        }
    }

    /// Mirrors `new BoolColumn(String data)` (`None` -> `byteSize = 0`, `"true"`/`"false"` -> `byteSize = 1`).
    pub fn from_bool_str(data: Option<&str>) -> Result<Self> {
        let Some(s) = data else {
            return Ok(Self::Bool {
                value: None,
                byte_size: 0,
            });
        };
        if s.eq_ignore_ascii_case("true") {
            Ok(Self::Bool {
                value: Some(true),
                byte_size: 1,
            })
        } else if s.eq_ignore_ascii_case("false") {
            Ok(Self::Bool {
                value: Some(false),
                byte_size: 1,
            })
        } else {
            Err(AddaxError::convert_not_support(format!(
                "Cannot convert String[{s}] to Bool."
            )))
        }
    }

    /// Mirrors `new BytesColumn()` (`rawData = null, byteSize = 0`).
    #[must_use]
    pub const fn null_bytes() -> Self {
        Self::Bytes { value: None }
    }

    /// Mirrors `new BytesColumn(byte[] bytes)`.
    #[must_use]
    pub const fn from_bytes(value: Option<Vec<u8>>) -> Self {
        Self::Bytes { value }
    }

    /// Mirrors `new LongColumn()` (`rawData = null, byteSize = 0`).
    #[must_use]
    pub const fn null_long() -> Self {
        Self::Long {
            value: None,
            byte_size: 0,
        }
    }

    /// Mirrors `new LongColumn(Long data)` (`byteSize = 8` when `Some`, `0` when `None`).
    #[must_use]
    pub const fn from_i64(value: Option<i64>) -> Self {
        match value {
            Some(v) => Self::Long {
                value: Some(LongValue::I64(v)),
                byte_size: 8,
            },
            None => Self::null_long(),
        }
    }

    /// Mirrors `new LongColumn(Integer data)`.
    #[must_use]
    pub fn from_i32(value: Option<i32>) -> Self {
        Self::from_i64(value.map(i64::from))
    }

    /// Mirrors `new LongColumn(BigInteger data)` (`byteSize = 8` even when > 64 bits).
    #[must_use]
    pub fn from_big_int(value: Option<BigInt>) -> Self {
        match value {
            Some(bi) => {
                let lv = match bi.to_i64() {
                    Some(v) => LongValue::I64(v),
                    None => LongValue::Big(Box::new(bi)),
                };
                Self::Long {
                    value: Some(lv),
                    byte_size: 8,
                }
            }
            None => Self::null_long(),
        }
    }

    /// Mirrors `new LongColumn(String data)` (accepts decimal strings by truncating toward zero;
    /// `byteSize = data.length()` in UTF-16 code units).
    pub fn from_long_str(data: Option<&str>) -> Result<Self> {
        let Some(s) = data else {
            return Ok(Self::null_long());
        };
        let byte_size = utf16_len(s);
        if let Ok(v) = s.parse::<i64>() {
            return Ok(Self::Long {
                value: Some(LongValue::I64(v)),
                byte_size,
            });
        }
        let bd = BigDecimal::from_str(s).map_err(|_| {
            AddaxError::convert_not_support(format!("String[{s}] cannot be converted to Long."))
        })?;
        let bi = bd.to_big_int();
        let lv = match bi.to_i64() {
            Some(v) => LongValue::I64(v),
            None => LongValue::Big(Box::new(bi)),
        };
        Ok(Self::Long {
            value: Some(lv),
            byte_size,
        })
    }

    /// Mirrors `new DoubleColumn()` (`rawData = null, byteSize = 0`).
    #[must_use]
    pub const fn null_double() -> Self {
        Self::Double {
            raw: None,
            byte_size: 0,
        }
    }

    /// Mirrors `new DoubleColumn(String data)` (lazy validation — NOT parsed in constructor).
    #[must_use]
    pub fn from_double_str(data: Option<impl Into<String>>) -> Self {
        match data {
            Some(s) => {
                let s = s.into();
                let byte_size = utf16_len(&s);
                Self::Double {
                    raw: Some(s),
                    byte_size,
                }
            }
            None => Self::null_double(),
        }
    }

    /// Mirrors `new DoubleColumn(Double data)`.
    /// Rejects `NaN` / `±Infinity` with `IllegalValue` (matching Java `new BigDecimal("NaN")`).
    pub fn from_f64(data: Option<f64>) -> Result<Self> {
        match data {
            Some(v) => {
                if !v.is_finite() {
                    return Err(AddaxError::illegal_value(format!(
                        "Infinite or NaN value [{v}] cannot be constructed in DoubleColumn(Double)"
                    )));
                }
                let plain = format_java_double_plain(v);
                Ok(Self::from_double_str(Some(plain)))
            }
            None => Ok(Self::null_double()),
        }
    }

    /// Mirrors `new DoubleColumn(Float data)`.
    pub fn from_f32(data: Option<f32>) -> Result<Self> {
        Self::from_f64(data.map(f64::from))
    }

    /// Mirrors `new DoubleColumn(BigDecimal data)` (stores `toPlainString()`).
    #[must_use]
    pub fn from_double_big_decimal(data: Option<&BigDecimal>) -> Self {
        Self::from_double_str(data.map(BigDecimal::to_plain_string))
    }

    /// Mirrors `new DoubleColumn(Long data)`.
    #[must_use]
    pub fn from_double_i64(data: Option<i64>) -> Self {
        Self::from_double_str(data.map(|v| v.to_string()))
    }

    /// Mirrors `new DoubleColumn(BigInteger data)`.
    #[must_use]
    pub fn from_double_big_int(data: Option<&BigInt>) -> Self {
        Self::from_double_str(data.map(ToString::to_string))
    }

    /// Mirrors `new StringColumn()` (`rawData = null, byteSize = 0`).
    #[must_use]
    pub const fn null_string() -> Self {
        Self::String {
            value: None,
            byte_size: 0,
        }
    }

    /// Mirrors `new StringColumn(String rawData)` (`byteSize = rawData.length()` in UTF-16 code units).
    #[must_use]
    pub fn from_string(value: Option<impl Into<String>>) -> Self {
        match value {
            Some(s) => {
                let s = s.into();
                let byte_size = utf16_len(&s);
                Self::String {
                    value: Some(s),
                    byte_size,
                }
            }
            None => Self::null_string(),
        }
    }

    /// Mirrors `new DateColumn()` (`rawData = null, subType = DATETIME, byteSize = 0`).
    #[must_use]
    pub const fn null_date() -> Self {
        Self::Date {
            value: None,
            sub_type: DateSubType::DateTime,
            nanos: 0,
            precision: -1,
        }
    }

    /// Mirrors `new DateColumn(Long stamp)` / `new DateColumn(Date)` / `new DateColumn(Timestamp)`.
    #[must_use]
    pub const fn date_from_epoch_millis(stamp: Option<i64>) -> Self {
        Self::Date {
            value: match stamp {
                Some(ms) => Some(DatePayload::EpochMillis(ms)),
                None => None,
            },
            sub_type: DateSubType::DateTime,
            nanos: 0,
            precision: -1,
        }
    }

    /// Mirrors `new DateColumn(LocalDate date)` (`subType = DATE`).
    #[must_use]
    pub const fn date_from_naive_date(date: Option<NaiveDate>) -> Self {
        Self::Date {
            value: match date {
                Some(d) => Some(DatePayload::CivilDate(d)),
                None => None,
            },
            sub_type: DateSubType::Date,
            nanos: 0,
            precision: -1,
        }
    }

    /// Mirrors `new DateColumn(LocalTime time)` (`subType = TIME`).
    #[must_use]
    pub fn date_from_naive_time(time: Option<NaiveTime>) -> Self {
        let nanos = time.map_or(0, |t| t.nanosecond());
        Self::Date {
            value: time.map(DatePayload::CivilTime),
            sub_type: DateSubType::Time,
            nanos,
            precision: -1,
        }
    }

    /// Mirrors `new DateColumn(LocalTime time, int jdbcPrecision)`.
    #[must_use]
    pub fn date_from_naive_time_with_precision(
        time: Option<NaiveTime>,
        jdbc_precision: i32,
    ) -> Self {
        let mut col = Self::date_from_naive_time(time);
        col.apply_jdbc_precision(jdbc_precision);
        col
    }

    /// Mirrors `new DateColumn(LocalDateTime dateTime)` (`subType = DATETIME`).
    #[must_use]
    pub fn date_from_naive_datetime(dt: Option<NaiveDateTime>) -> Self {
        let nanos = dt.map_or(0, |d| d.nanosecond());
        Self::Date {
            value: dt.map(DatePayload::CivilDateTime),
            sub_type: DateSubType::DateTime,
            nanos,
            precision: -1,
        }
    }

    /// Mirrors `new TimestampColumn()` (`rawData = null, byteSize = 0`).
    #[must_use]
    pub const fn null_timestamp() -> Self {
        Self::Timestamp { value: None }
    }

    /// Mirrors `new TimestampColumn(Timestamp ts)` (`byteSize = 12` when `Some`, `0` when `None`).
    #[must_use]
    pub const fn from_timestamp(value: Option<TimestampValue>) -> Self {
        Self::Timestamp { value }
    }

    /// Mirrors `new TimestampColumn(long ts)`.
    #[must_use]
    pub fn from_timestamp_millis(epoch_millis: i64) -> Self {
        Self::Timestamp {
            value: Some(TimestampValue::from_epoch_millis(epoch_millis)),
        }
    }

    // -------------------------------------------------------------------------
    // Metadata & DateColumn Helpers
    // -------------------------------------------------------------------------

    /// Returns the `ColumnType` enum variant.
    #[must_use]
    pub const fn column_type(&self) -> ColumnType {
        match self {
            Self::Bool { .. } => ColumnType::Bool,
            Self::Bytes { .. } => ColumnType::Bytes,
            Self::Long { .. } => ColumnType::Long,
            Self::Double { .. } => ColumnType::Double,
            Self::String { .. } => ColumnType::String,
            Self::Date { .. } => ColumnType::Date,
            Self::Timestamp { .. } => ColumnType::Timestamp,
        }
    }

    /// Returns Java simple class name (e.g. `"TimestampColumn"`), matching error messages in `FilterTransformer`.
    #[must_use]
    pub const fn java_class_name(&self) -> &'static str {
        match self {
            Self::Bool { .. } => "BoolColumn",
            Self::Bytes { .. } => "BytesColumn",
            Self::Long { .. } => "LongColumn",
            Self::Double { .. } => "DoubleColumn",
            Self::String { .. } => "StringColumn",
            Self::Date { .. } => "DateColumn",
            Self::Timestamp { .. } => "TimestampColumn",
        }
    }

    /// Returns `true` if `rawData` is null.
    #[must_use]
    pub const fn is_null(&self) -> bool {
        match self {
            Self::Bool { value, .. } => value.is_none(),
            Self::Bytes { value } => value.is_none(),
            Self::Long { value, .. } => value.is_none(),
            Self::Double { raw, .. } => raw.is_none(),
            Self::String { value, .. } => value.is_none(),
            Self::Date { value, .. } => value.is_none(),
            Self::Timestamp { value } => value.is_none(),
        }
    }

    /// Returns the exact Addax `byteSize` accounting for this column.
    #[must_use]
    pub fn byte_size(&self) -> usize {
        match self {
            Self::Bool { byte_size, .. }
            | Self::Long { byte_size, .. }
            | Self::Double { byte_size, .. }
            | Self::String { byte_size, .. } => *byte_size,
            Self::Bytes { value } => value.as_ref().map_or(0, Vec::len),
            Self::Date { value, .. } => usize::from(value.is_some()) * 8,
            Self::Timestamp { value } => usize::from(value.is_some()) * 12,
        }
    }

    /// Updates `nanos` on a `Date` column (mirroring `DateColumn.setNanos`).
    pub fn set_nanos(&mut self, new_nanos: u32) {
        if let Self::Date { value, nanos, .. } = self {
            *nanos = new_nanos;
            if new_nanos < 1_000_000_000 {
                match value {
                    Some(DatePayload::CivilTime(lt)) => {
                        if let Some(updated) = lt.with_nanosecond(new_nanos) {
                            *lt = updated;
                        }
                    }
                    Some(DatePayload::CivilDateTime(ldt)) => {
                        if let Some(updated) = ldt.with_nanosecond(new_nanos) {
                            *ldt = updated;
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    /// Applies JDBC precision rule on a `Date` column (`DateColumn.applyJdbcPrecision`).
    pub fn apply_jdbc_precision(&mut self, jdbc_precision: i32) {
        if let Self::Date { precision, .. } = self {
            if jdbc_precision == 10 {
                *precision = 0;
            } else if (12..=17).contains(&jdbc_precision) {
                *precision = jdbc_precision - 11;
            }
        }
    }

    /// Civil `LocalDate` accessor mirroring `DateColumn.asLocalDate()`.
    #[must_use]
    pub fn as_local_date(&self) -> Option<NaiveDate> {
        let Self::Date { value, .. } = self else {
            return None;
        };
        let raw = value.as_ref()?;
        match raw {
            DatePayload::CivilDate(d) => Some(*d),
            DatePayload::CivilDateTime(dt) => Some(dt.date()),
            DatePayload::CivilTime(_) => NaiveDate::from_ymd_opt(1970, 1, 1),
            DatePayload::EpochMillis(ms) => {
                DateTime::from_timestamp_millis(*ms).map(|u| u.with_timezone(&Local).date_naive())
            }
        }
    }

    /// Civil `LocalTime` accessor mirroring `DateColumn.asLocalTime()`.
    #[must_use]
    pub fn as_local_time(&self) -> Option<NaiveTime> {
        let Self::Date { value, nanos, .. } = self else {
            return None;
        };
        let raw = value.as_ref()?;
        match raw {
            DatePayload::CivilTime(t) => Some(*t),
            DatePayload::CivilDateTime(dt) => Some(dt.time()),
            DatePayload::CivilDate(_) => NaiveTime::from_hms_opt(0, 0, 0),
            DatePayload::EpochMillis(ms) => {
                let lt = DateTime::from_timestamp_millis(*ms)?
                    .with_timezone(&Local)
                    .time();
                if *nanos > 0 {
                    lt.with_nanosecond(*nanos).or(Some(lt))
                } else {
                    Some(lt)
                }
            }
        }
    }

    /// Civil `LocalDateTime` accessor mirroring `DateColumn.asLocalDateTime()`.
    #[must_use]
    pub fn as_local_date_time(&self) -> Option<NaiveDateTime> {
        let Self::Date { value, nanos, .. } = self else {
            return None;
        };
        let raw = value.as_ref()?;
        match raw {
            DatePayload::CivilDateTime(dt) => Some(*dt),
            DatePayload::CivilDate(d) => d.and_hms_opt(0, 0, 0),
            DatePayload::CivilTime(t) => {
                NaiveDate::from_ymd_opt(1970, 1, 1).map(|d| d.and_time(*t))
            }
            DatePayload::EpochMillis(ms) => {
                let ldt = DateTime::from_timestamp_millis(*ms)?
                    .with_timezone(&Local)
                    .naive_local();
                if *nanos > 0 {
                    ldt.with_nanosecond(*nanos).or(Some(ldt))
                } else {
                    Some(ldt)
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // 9 Conversion Methods (using globally bound ColumnCast)
    // -------------------------------------------------------------------------

    /// Mirrors `Column.asLong()`.
    pub fn as_long(&self) -> Result<Option<i64>> {
        match self {
            Self::Bool { value, .. } => Ok(value.map(i64::from)),
            Self::Bytes { value } => {
                // NEVER null! Accumulates big-endian unsigned bytes (wrapping on > 8 bytes).
                let bytes = value.as_deref().unwrap_or(&[]);
                let mut acc = 0i64;
                for &b in bytes {
                    acc = acc.wrapping_shl(8).wrapping_add(i64::from(b));
                }
                Ok(Some(acc))
            }
            Self::Long { value, .. } => match value {
                None => Ok(None),
                Some(LongValue::I64(v)) => Ok(Some(*v)),
                Some(LongValue::Big(bi)) => {
                    validate_long_not_overflow(bi)?;
                    Ok(bi.to_i64())
                }
            },
            Self::Double { raw, .. } => {
                if raw.is_none() {
                    return Ok(None);
                }
                let Some(bd) = self.as_big_decimal()? else {
                    return Ok(None);
                };
                let bi = bd.to_big_int();
                validate_long_not_overflow(&bi)?;
                Ok(bi.to_i64())
            }
            Self::String { value, .. } => {
                let Some(s) = value else {
                    return Ok(None);
                };
                validate_double_specific(s)?;
                // StringColumn.asLong() wraps ANY error (including CONVERT_OVER_FLOW!) into CONVERT_NOT_SUPPORT.
                let res: Result<Option<i64>> = (|| {
                    let Some(bi) = self.as_big_integer()? else {
                        return Ok(None);
                    };
                    validate_long_not_overflow(&bi)?;
                    Ok(bi.to_i64())
                })();
                res.map_err(|_| {
                    AddaxError::convert_not_support("String type cannot be converted to Long.")
                })
            }
            Self::Date { value, .. } => {
                let Some(raw) = value else {
                    return Ok(None);
                };
                Ok(Some(date_payload_to_local_millis(raw)))
            }
            Self::Timestamp { value } => Ok(value.map(|ts| ts.epoch_millis)),
        }
    }

    /// Mirrors `Column.asDouble()`.
    pub fn as_double(&self) -> Result<Option<f64>> {
        match self {
            Self::Bool { value, .. } => Ok(value.map(|b| if b { 1.0 } else { 0.0 })),
            Self::Bytes { .. } => {
                // Sic: Addax BytesColumn.java:111 says "Long." in asDouble()!
                Err(AddaxError::convert_not_support(
                    "Bytes type cannot converted to Long.",
                ))
            }
            Self::Long { value, .. } => match value {
                None => Ok(None),
                Some(LongValue::I64(v)) => Ok(Some(*v as f64)),
                Some(LongValue::Big(bi)) => {
                    let bd = BigDecimal::from((**bi).clone());
                    validate_double_not_overflow(&bd)?;
                    Ok(Some(bd.to_f64()))
                }
            },
            Self::Double { raw, .. } => {
                let Some(s) = raw else {
                    return Ok(None);
                };
                // DoubleColumn accepts "NaN", "-Infinity", and "+Infinity" (bare "Infinity" is rejected!).
                match s.as_str() {
                    "NaN" => return Ok(Some(f64::NAN)),
                    "-Infinity" => return Ok(Some(f64::NEG_INFINITY)),
                    "+Infinity" => return Ok(Some(f64::INFINITY)),
                    _ => {}
                }
                let Some(bd) = self.as_big_decimal()? else {
                    return Ok(None);
                };
                validate_double_not_overflow(&bd)?;
                Ok(Some(bd.to_f64()))
            }
            Self::String { value, .. } => {
                let Some(s) = value else {
                    return Ok(None);
                };
                // StringColumn accepts "NaN", "Infinity", and "-Infinity" ("+Infinity" is rejected!).
                match s.as_str() {
                    "NaN" => return Ok(Some(f64::NAN)),
                    "Infinity" => return Ok(Some(f64::INFINITY)),
                    "-Infinity" => return Ok(Some(f64::NEG_INFINITY)),
                    _ => {}
                }
                let Some(bd) = self.as_big_decimal()? else {
                    return Ok(None);
                };
                // validate_double_not_overflow propagates CONVERT_OVER_FLOW directly!
                validate_double_not_overflow(&bd)?;
                Ok(Some(bd.to_f64()))
            }
            Self::Date { .. } => Err(AddaxError::convert_not_support(
                "Date type cannot be converted to Double.",
            )),
            Self::Timestamp { .. } => Err(AddaxError::convert_not_support(
                "Timestamp type cannot be converted to Double.",
            )),
        }
    }

    /// Mirrors `Column.asBoolean()`.
    pub fn as_boolean(&self) -> Result<Option<bool>> {
        match self {
            Self::Bool { value, .. } => Ok(*value),
            Self::Bytes { .. } => Err(AddaxError::convert_not_support(
                "Bytes type cannot converted to Boolean.",
            )),
            Self::Long { value, .. } => Ok(value.as_ref().map(|v| !v.is_zero())),
            Self::Double { .. } => Err(AddaxError::convert_not_support(
                "Double type cannot be converted to Boolean.",
            )),
            Self::String { value, .. } => {
                let Some(s) = value else {
                    return Ok(None);
                };
                if s.eq_ignore_ascii_case("true") {
                    Ok(Some(true))
                } else if s.eq_ignore_ascii_case("false") {
                    Ok(Some(false))
                } else {
                    Err(AddaxError::convert_not_support(
                        "String type cannot be converted to Boolean.",
                    ))
                }
            }
            Self::Date { .. } => Err(AddaxError::convert_not_support(
                "Date type cannot be converted to Boolean.",
            )),
            Self::Timestamp { .. } => Err(AddaxError::convert_not_support(
                "Timestamp type cannot be converted to Boolean.",
            )),
        }
    }

    /// Mirrors `Column.asBigDecimal()`.
    pub fn as_big_decimal(&self) -> Result<Option<BigDecimal>> {
        match self {
            Self::Bool { value, .. } => {
                Ok(value.map(|b| BigDecimal::from(if b { 1i64 } else { 0i64 })))
            }
            Self::Bytes { .. } => Err(AddaxError::convert_not_support(
                "Bytes type cannot converted to BigDecimal.",
            )),
            Self::Long { value, .. } => Ok(value.as_ref().map(|v| match v {
                LongValue::I64(i) => BigDecimal::from(*i),
                LongValue::Big(bi) => BigDecimal::from((**bi).clone()),
            })),
            Self::Double { raw, .. } => {
                let Some(s) = raw else {
                    return Ok(None);
                };
                BigDecimal::from_str(s).map(Some).map_err(|_| {
                    AddaxError::convert_not_support(format!(
                        "String[{s}] cannot be converted to Double."
                    ))
                })
            }
            Self::String { value, .. } => {
                let Some(s) = value else {
                    return Ok(None);
                };
                validate_double_specific(s)?;
                BigDecimal::from_str(s).map(Some).map_err(|_| {
                    AddaxError::convert_not_support(
                        "String type cannot be converted to BigDecimal.",
                    )
                })
            }
            Self::Date { .. } => Err(AddaxError::convert_not_support(
                "Date type cannot be converted to BigDecimal.",
            )),
            Self::Timestamp { .. } => Err(AddaxError::convert_not_support(
                "Timestamp type cannot be converted to BigDecimal.",
            )),
        }
    }

    /// Mirrors `Column.asBigInteger()`.
    pub fn as_big_integer(&self) -> Result<Option<BigInt>> {
        match self {
            Self::Bool { value, .. } => {
                Ok(value.map(|b| BigInt::from(if b { 1i64 } else { 0i64 })))
            }
            Self::Bytes { .. } => Err(AddaxError::convert_not_support(
                "Bytes type cannot converted to BigInteger.",
            )),
            Self::Long { value, .. } => Ok(value.as_ref().map(LongValue::to_big_int)),
            Self::Double { raw, .. } => {
                if raw.is_none() {
                    return Ok(None);
                }
                Ok(self.as_big_decimal()?.map(|bd| bd.to_big_int()))
            }
            Self::String { value, .. } => {
                let Some(s) = value else {
                    return Ok(None);
                };
                validate_double_specific(s)?;
                self.as_big_decimal()
                    .map(|opt| opt.map(|bd| bd.to_big_int()))
                    .map_err(|_| {
                        AddaxError::convert_not_support(format!(
                            "'{s}' cannot be converted to BigInteger."
                        ))
                    })
            }
            Self::Date { .. } => Err(AddaxError::convert_not_support(
                "Date type cannot be converted to BigInteger.",
            )),
            Self::Timestamp { .. } => Err(AddaxError::convert_not_support(
                "Timestamp type cannot be converted to BigInteger.",
            )),
        }
    }

    /// Mirrors `Column.asString()` using the globally bound `ColumnCast`.
    pub fn as_string(&self) -> Result<Option<String>> {
        let cfg = ColumnCast::current();
        self.as_string_with_cast(&cfg)
    }

    /// Mirrors `Column.asString()` using an explicit `ColumnCastConfig`.
    pub fn as_string_with_cast(&self, cfg: &ColumnCastConfig) -> Result<Option<String>> {
        match self {
            Self::Bool { value, .. } => {
                Ok(value.map(|b| if b { "true" } else { "false" }.to_string()))
            }
            Self::Bytes { value } => {
                let Some(bytes) = value else {
                    return Ok(None);
                };
                ColumnCast::bytes_to_string(bytes, cfg).map(Some)
            }
            Self::Long { value, .. } => Ok(value.as_ref().map(ToString::to_string)),
            Self::Double { raw, .. } => Ok(raw.clone()),
            Self::String { value, .. } => Ok(value.clone()),
            Self::Date {
                value, sub_type, ..
            } => ColumnCast::date_to_string(value.as_ref(), *sub_type, cfg),
            Self::Timestamp { value } => Ok(value.map(TimestampValue::to_java_string)),
        }
    }

    /// Mirrors `Column.asDate()` (returning epoch milliseconds) using the globally bound `ColumnCast`.
    pub fn as_date(&self) -> Result<Option<i64>> {
        let cfg = ColumnCast::current();
        self.as_date_with_cast(&cfg)
    }

    /// Mirrors `Column.asDate()` (returning epoch milliseconds) using an explicit `ColumnCastConfig`.
    pub fn as_date_with_cast(&self, cfg: &ColumnCastConfig) -> Result<Option<i64>> {
        match self {
            Self::Bool { .. } => Err(AddaxError::convert_not_support(
                "Bool type cannot be converted to Date.",
            )),
            Self::Bytes { .. } => Err(AddaxError::convert_not_support(
                "Bytes type cannot converted to Date.",
            )),
            Self::Long { .. } => self.as_long(),
            Self::Double { .. } => Err(AddaxError::convert_not_support(
                "Double type cannot be converted to Date.",
            )),
            Self::String { value, .. } => {
                let Some(s) = value else {
                    return Ok(None);
                };
                ColumnCast::string_to_date(s, cfg).map(Some)
            }
            Self::Date { value, .. } => {
                let Some(raw) = value else {
                    return Ok(None);
                };
                Ok(Some(date_payload_to_local_millis(raw)))
            }
            Self::Timestamp { value } => Ok(value.map(|ts| ts.epoch_millis)),
        }
    }

    /// Mirrors `Column.asTimestamp()`.
    pub fn as_timestamp(&self) -> Result<Option<TimestampValue>> {
        match self {
            Self::Bool { .. } => Err(AddaxError::convert_not_support(
                "Bool type cannot be converted to Timestamp.",
            )),
            Self::Bytes { .. } => Err(AddaxError::convert_not_support(
                "Bytes type cannot converted to Timestamp.",
            )),
            Self::Long { value, .. } => match value {
                // Mirrors Java NPE trap when LongColumn.rawData is null in asTimestamp()!
                None => Err(AddaxError::runtime_error(
                    "NullPointerException: LongColumn rawData is null in asTimestamp()",
                )),
                // Mirrors LongColumn.java:166: uses longValue() without overflow validation.
                Some(lv) => Ok(Some(TimestampValue::from_epoch_millis(lv.wrapping_i64()))),
            },
            Self::Double { .. } => Err(AddaxError::convert_not_support(
                "Double type cannot be converted to Timestamp.",
            )),
            Self::String { value, .. } => {
                let Some(s) = value else {
                    return Ok(None);
                };
                TimestampValue::parse_java_str(s).map(Some)
            }
            Self::Date { value, .. } => {
                let Some(raw) = value else {
                    return Ok(None);
                };
                let ts = match raw {
                    DatePayload::EpochMillis(ms) => TimestampValue::from_epoch_millis(*ms),
                    DatePayload::CivilDate(d) => {
                        let ndt = d.and_hms_opt(0, 0, 0).unwrap_or_default();
                        TimestampValue::from_epoch_millis(local_ndt_to_epoch_millis(ndt))
                    }
                    DatePayload::CivilTime(t) => {
                        let ndt = NaiveDate::from_ymd_opt(1970, 1, 1)
                            .unwrap_or_default()
                            .and_time(*t);
                        let ms = local_ndt_to_epoch_millis(ndt);
                        TimestampValue {
                            epoch_millis: ms,
                            nanos: t.nanosecond(),
                        }
                    }
                    DatePayload::CivilDateTime(dt) => {
                        let ms = local_ndt_to_epoch_millis(*dt);
                        TimestampValue {
                            epoch_millis: ms,
                            nanos: dt.nanosecond(),
                        }
                    }
                };
                Ok(Some(ts))
            }
            Self::Timestamp { value } => Ok(*value),
        }
    }

    /// Mirrors `Column.asBytes()` using the globally bound `ColumnCast`.
    /// Note: `Bytes` and `String` columns NEVER return `None` (they return `Some(Vec::new())` when null).
    pub fn as_bytes(&self) -> Result<Option<Vec<u8>>> {
        let cfg = ColumnCast::current();
        self.as_bytes_with_cast(&cfg)
    }

    /// Mirrors `Column.asBytes()` using an explicit `ColumnCastConfig`.
    pub fn as_bytes_with_cast(&self, cfg: &ColumnCastConfig) -> Result<Option<Vec<u8>>> {
        match self {
            Self::Bool { .. } => Err(AddaxError::convert_not_support(
                "Bool type cannot be converted to Bytes.",
            )),
            Self::Bytes { value } => Ok(Some(value.clone().unwrap_or_default())),
            Self::Long { .. } => Err(AddaxError::convert_not_support(
                "Long type cannot be converted to Bytes.",
            )),
            Self::Double { .. } => Err(AddaxError::convert_not_support(
                "Double type cannot be converted to Bytes.",
            )),
            Self::String { value, .. } => {
                let Some(s) = value else {
                    return Ok(Some(Vec::new()));
                };
                ColumnCast::string_to_bytes(s, cfg).map(Some)
            }
            Self::Date { .. } => Err(AddaxError::convert_not_support(
                "Date type cannot be converted to Bytes.",
            )),
            Self::Timestamp { .. } => Err(AddaxError::convert_not_support(
                "Timestamp type cannot be converted to Bytes.",
            )),
        }
    }

    /// Serializes this column into a JSON object mirroring `Column.toString()`.
    #[must_use]
    pub fn to_json_value(&self) -> serde_json::Value {
        let raw_json = match self {
            Self::Bool { value, .. } => serde_json::json!(value),
            Self::Bytes { value } => serde_json::json!(value),
            Self::Long { value, .. } => match value {
                None => serde_json::Value::Null,
                Some(LongValue::I64(v)) => serde_json::json!(v),
                Some(LongValue::Big(bi)) => serde_json::json!(bi.to_string()),
            },
            Self::Double { raw, .. } => serde_json::json!(raw),
            Self::String { value, .. } => serde_json::json!(value),
            Self::Date { value, .. } => match value {
                None => serde_json::Value::Null,
                Some(DatePayload::EpochMillis(ms)) => serde_json::json!(ms),
                Some(DatePayload::CivilDate(d)) => serde_json::json!(d.to_string()),
                Some(DatePayload::CivilTime(t)) => serde_json::json!(t.to_string()),
                Some(DatePayload::CivilDateTime(dt)) => serde_json::json!(dt.to_string()),
            },
            Self::Timestamp { value } => match value {
                None => serde_json::Value::Null,
                Some(ts) => serde_json::json!(ts.to_java_string()),
            },
        };
        serde_json::json!({
            "byteSize": self.byte_size(),
            "rawData": raw_json,
            "type": self.column_type(),
        })
    }
}

fn validate_double_specific(data: &str) -> Result<()> {
    if matches!(data, "NaN" | "Infinity" | "-Infinity") {
        return Err(AddaxError::convert_not_support(format!(
            "'{data}' belongs to the special Double type and cannot be converted to other type."
        )));
    }
    Ok(())
}

fn local_ndt_to_epoch_millis(ndt: NaiveDateTime) -> i64 {
    match Local.from_local_datetime(&ndt) {
        LocalResult::Single(dt) | LocalResult::Ambiguous(dt, _) => dt.timestamp_millis(),
        LocalResult::None => {
            let shifted = ndt + chrono::Duration::hours(1);
            match Local.from_local_datetime(&shifted) {
                LocalResult::Single(dt) | LocalResult::Ambiguous(dt, _) => dt.timestamp_millis(),
                LocalResult::None => ndt.and_utc().timestamp_millis(),
            }
        }
    }
}

fn date_payload_to_local_millis(raw: &DatePayload) -> i64 {
    match raw {
        DatePayload::EpochMillis(ms) => *ms,
        DatePayload::CivilDate(d) => {
            local_ndt_to_epoch_millis(d.and_hms_opt(0, 0, 0).unwrap_or_default())
        }
        DatePayload::CivilTime(t) => {
            let ndt = NaiveDate::from_ymd_opt(1970, 1, 1)
                .unwrap_or_default()
                .and_time(*t);
            local_ndt_to_epoch_millis(ndt)
        }
        DatePayload::CivilDateTime(dt) => local_ndt_to_epoch_millis(*dt),
    }
}
