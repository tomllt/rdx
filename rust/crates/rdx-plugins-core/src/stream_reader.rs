//! Pure-Rust port of Addax `streamreader` (`StreamReader.java`, `ColumnSpec.java`,
//! `Generator.java`, `StreamConstant.java`).

use std::fmt::Write as _;

use chrono::{
    DateTime, Duration, Local, LocalResult, Months, NaiveDate, NaiveDateTime, NaiveTime, TimeZone,
};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, RngCore, SeedableRng};
use rdx_compress_gen::stream_util;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::cast::java_pattern_to_chrono;
use rdx_element::{Column, DefaultRecord, TimestampValue};
use serde_json::Value;

use crate::traits::{RecordEmitter, map_config_err, map_element_err};

/// Configuration key constants matching `StreamConstant.java` and `Key.java`.
pub mod keys {
    /// Column list key (`"column"`).
    pub const COLUMN: &str = "column";
    /// Column data type key (`"type"`).
    pub const TYPE: &str = "type";
    /// Column constant/rule parameter value key (`"value"`).
    pub const VALUE: &str = "value";
    /// Column date format key (`"dateFormat"`).
    pub const DATE_FORMAT: &str = "dateFormat";
    /// Slice record count key (`"sliceRecordCount"`).
    pub const SLICE_RECORD_COUNT: &str = "sliceRecordCount";
    /// Column generation rule key (`"rule"`).
    pub const RULE: &str = "rule";
    /// Legacy random parameter key (`"random"`).
    pub const RANDOM: &str = "random";
    /// Legacy increment parameter key (`"incr"`).
    pub const INCR: &str = "incr";
    /// Optional legacy character-shuffle flag (`"mixup"`).
    pub const MIXUP: &str = "mixup";
    /// Internal slice ordinal injected by `StreamReaderJob::split`.
    pub const SLICE_INDEX: &str = "sliceIndex";
    /// Internal slice count injected by `StreamReaderJob::split`.
    pub const SLICE_COUNT: &str = "sliceCount";
}

const DEFAULT_DATE_FORMAT: &str = "yyyy-MM-dd HH:mm:ss";
const NULL_VALUE: &str = "null";
const TIMESTAMP_LOWER_BOUND: i64 = 1_100_000_000_000;
const TIMESTAMP_UPPER_BOUND: i64 = 2_100_000_000_000;
const ZIP_LOWER_BOUND: i64 = 100_000;
const ZIP_UPPER_BOUND: i64 = 699_000;
const UNIT_HINT: &str = "d/day, M/month, y/year, h/hour, m/minute, s/second, w/week";
const FUNCTION_RULES_HINT: &str = "constant, random, incr";

/// Supported `streamreader` column types (`ColumnSpec.Type`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamColumnType {
    /// UTF-8 string column.
    String,
    /// 64-bit signed integer column.
    Long,
    /// Boolean column (`bool` / `boolean`).
    Bool,
    /// Floating-point decimal column.
    Double,
    /// Civil date/datetime column.
    Date,
    /// Raw byte array column.
    Bytes,
    /// SQL timestamp column.
    Timestamp,
}

impl StreamColumnType {
    /// Parses a column type name case-insensitively (defaulting blank/missing to `String`).
    pub fn parse(raw: Option<&str>) -> Result<Self, AddaxException> {
        let Some(name) = raw else {
            return Ok(Self::String);
        };
        let trimmed = name.trim();
        if trimmed.is_empty() {
            return Ok(Self::String);
        }
        match trimmed.to_ascii_uppercase().as_str() {
            "STRING" => Ok(Self::String),
            "LONG" => Ok(Self::Long),
            "BOOL" | "BOOLEAN" => Ok(Self::Bool),
            "DOUBLE" => Ok(Self::Double),
            "DATE" => Ok(Self::Date),
            "BYTES" => Ok(Self::Bytes),
            "TIMESTAMP" => Ok(Self::Timestamp),
            _ => Err(AddaxException::as_addax_exception(
                ErrorCode::NotSupportType,
                format!("The column type [{name}] is unsupported."),
            )),
        }
    }

    /// Returns the Java enum constant name (e.g., `"STRING"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::String => "STRING",
            Self::Long => "LONG",
            Self::Bool => "BOOL",
            Self::Double => "DOUBLE",
            Self::Date => "DATE",
            Self::Bytes => "BYTES",
            Self::Timestamp => "TIMESTAMP",
        }
    }
}

/// Date increment unit matching `ColumnSpec.DATE_UNITS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DateUnit {
    /// `d` / `day`
    Days,
    /// `M` / `month`
    Months,
    /// `y` / `year`
    Years,
    /// `w` / `week`
    Weeks,
    /// `h` / `hour`
    Hours,
    /// `m` / `minute`
    Minutes,
    /// `s` / `second`
    Seconds,
}

impl DateUnit {
    /// Parses a case-sensitive interval unit (`m` = minute, `M` = month).
    pub fn parse(raw: &str) -> Result<Self, AddaxException> {
        let trimmed = raw.trim();
        match trimmed {
            "d" | "day" => Ok(Self::Days),
            "M" | "month" => Ok(Self::Months),
            "y" | "year" => Ok(Self::Years),
            "w" | "week" => Ok(Self::Weeks),
            "h" | "hour" => Ok(Self::Hours),
            "m" | "minute" => Ok(Self::Minutes),
            "s" | "second" => Ok(Self::Seconds),
            _ => Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!(
                    "The interval unit [{trimmed}] is not valid, the supported units are {UNIT_HINT}"
                ),
            )),
        }
    }

    fn advance(self, base: NaiveDateTime, delta: i64) -> Result<NaiveDateTime, AddaxException> {
        let shifted = match self {
            Self::Days => base.checked_add_signed(Duration::days(delta)),
            Self::Weeks => base.checked_add_signed(Duration::weeks(delta)),
            Self::Hours => base.checked_add_signed(Duration::hours(delta)),
            Self::Minutes => base.checked_add_signed(Duration::minutes(delta)),
            Self::Seconds => base.checked_add_signed(Duration::seconds(delta)),
            Self::Months => add_months_signed(base, delta),
            Self::Years => delta
                .checked_mul(12)
                .and_then(|m| add_months_signed(base, m)),
        };
        shifted.ok_or_else(|| {
            AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!("Date increment overflowed for delta [{delta}]"),
            )
        })
    }
}

fn add_months_signed(base: NaiveDateTime, months: i64) -> Option<NaiveDateTime> {
    if months >= 0 {
        let m = u32::try_from(months).ok()?;
        base.checked_add_months(Months::new(m))
    } else {
        let m = u32::try_from(months.checked_neg()?).ok()?;
        base.checked_sub_months(Months::new(m))
    }
}

/// Built-in synthetic data generators matching `Generator.java` plus `latlng` / `country`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Generator {
    /// Domestic address (`AddressUtil.nextAddress`).
    Address,
    /// Country name (`AddressUtil.nextCountry`).
    Country,
    /// Domestic bank name (`BankUtil.nextBank`).
    Bank,
    /// Domestic company name (`CompanyUtil.nextCompany`).
    Company,
    /// 16-digit credit card number (`BankUtil.nextCreditCard`).
    CreditCard,
    /// 19-digit debit card number (`BankUtil.nextDebitCard`).
    DebitCard,
    /// Email address (`EmailUtil.nextEmail`).
    Email,
    /// 18-character GB/T 11643 ID card number (`IdCardUtil.nextIdCard`).
    IdCard,
    /// Job title (`JobUtil.nextJob`).
    Job,
    /// Latitude in `[-90, 90)` (`GeoUtil.latitude`), alias `lat`.
    Latitude,
    /// Longitude in `[-180, 180]` (`GeoUtil.longitude`), alias `lng`.
    Longitude,
    /// Combined `"lat,lng"` string (`GeoUtil.nextLatLng`).
    LatLng,
    /// Domestic person name (`PersonUtil.nextName`).
    Name,
    /// 11-digit mobile phone number (`PhoneUtil.nextPhoneNumber`).
    Phone,
    /// 10-digit stock account (`StockUtil.nextStockAccount`).
    StockAccount,
    /// 6-digit stock code (`StockUtil.nextStockCode`).
    StockCode,
    /// Random lowercase hyphenated UUID v4.
    Uuid,
    /// 6-digit postal code in `[100000, 699000)`.
    ZipCode,
}

impl Generator {
    /// Normalizes a rule name by trimming, lowercasing ASCII, and stripping `_` and `-`.
    #[must_use]
    pub fn normalize(name: &str) -> String {
        name.trim().to_ascii_lowercase().replace(['_', '-'], "")
    }

    /// Looks up a built-in generator by normalized name or alias (`lat`, `lng`, `latlng`).
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        match Self::normalize(name).as_str() {
            "address" => Some(Self::Address),
            "country" => Some(Self::Country),
            "bank" => Some(Self::Bank),
            "company" => Some(Self::Company),
            "creditcard" => Some(Self::CreditCard),
            "debitcard" => Some(Self::DebitCard),
            "email" => Some(Self::Email),
            "idcard" => Some(Self::IdCard),
            "job" => Some(Self::Job),
            "latitude" | "lat" => Some(Self::Latitude),
            "longitude" | "lng" => Some(Self::Longitude),
            "latlng" => Some(Self::LatLng),
            "name" => Some(Self::Name),
            "phone" => Some(Self::Phone),
            "stockaccount" => Some(Self::StockAccount),
            "stockcode" => Some(Self::StockCode),
            "uuid" => Some(Self::Uuid),
            "zipcode" => Some(Self::ZipCode),
            _ => None,
        }
    }

    /// Comma-separated list of generator names for diagnostic messages.
    #[must_use]
    pub const fn names() -> &'static str {
        "address, bank, company, creditCard, debitCard, email, idCard, job, latitude, longitude, latlng, name, phone, stockAccount, stockCode, uuid, zipCode, country"
    }

    /// Fixed [`StreamColumnType`] produced by this generator.
    #[must_use]
    pub const fn column_type(self) -> StreamColumnType {
        match self {
            Self::Latitude | Self::Longitude => StreamColumnType::Double,
            Self::ZipCode => StreamColumnType::Long,
            Self::Address
            | Self::Country
            | Self::Bank
            | Self::Company
            | Self::CreditCard
            | Self::DebitCard
            | Self::Email
            | Self::IdCard
            | Self::Job
            | Self::LatLng
            | Self::Name
            | Self::Phone
            | Self::StockAccount
            | Self::StockCode
            | Self::Uuid => StreamColumnType::String,
        }
    }

    /// Generates one [`Column`] value using `rng`.
    pub fn generate<R: Rng + RngCore + ?Sized>(
        self,
        rng: &mut R,
    ) -> Result<Column, AddaxException> {
        let col = match self {
            Self::Address => Column::from_string(Some(stream_util::next_address(rng))),
            Self::Country => Column::from_string(Some(stream_util::next_country(rng))),
            Self::Bank => Column::from_string(Some(stream_util::next_bank(rng))),
            Self::Company => Column::from_string(Some(stream_util::next_company(rng))),
            Self::CreditCard => Column::from_string(Some(stream_util::next_credit_card(rng))),
            Self::DebitCard => Column::from_string(Some(stream_util::next_debit_card(rng))),
            Self::Email => Column::from_string(Some(stream_util::next_email(rng))),
            Self::IdCard => Column::from_string(Some(stream_util::next_id_card(rng))),
            Self::Job => Column::from_string(Some(stream_util::next_job(rng))),
            Self::Latitude => {
                Column::from_f64(Some(stream_util::latitude(rng))).map_err(map_element_err)?
            }
            Self::Longitude => {
                Column::from_f64(Some(stream_util::longitude(rng))).map_err(map_element_err)?
            }
            Self::LatLng => {
                let (lat, lng) = stream_util::next_latlng(rng);
                Column::from_string(Some(format!("{lat},{lng}")))
            }
            Self::Name => Column::from_string(Some(stream_util::next_name(rng))),
            Self::Phone => Column::from_string(Some(stream_util::next_phone_number(rng))),
            Self::StockAccount => Column::from_string(Some(stream_util::next_stock_account(rng))),
            Self::StockCode => Column::from_string(Some(stream_util::next_stock_code(rng))),
            Self::Uuid => Column::from_string(Some(random_uuid_v4(rng))),
            Self::ZipCode => {
                Column::from_i64(Some(rng.gen_range(ZIP_LOWER_BOUND..ZIP_UPPER_BOUND)))
            }
        };
        Ok(col)
    }
}

/// Generation rule for a single `streamreader` column (`ColumnSpec.Rule`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnRule {
    /// Fixed constant value (with optional character `mixup` for strings/bytes).
    ConstantValue {
        /// Raw configured string value.
        value: String,
        /// Pre-parsed civil datetime for [`StreamColumnType::Date`].
        date_value: Option<NaiveDateTime>,
        /// Optional legacy `mixup` character-shuffling flag.
        mixup: bool,
    },
    /// Random value in inclusive `[min, max]` (or false:true ratio for `Bool`, length range for `String`/`Bytes`).
    Random {
        /// Lower bound (or false weight for `Bool`).
        min: i64,
        /// Upper bound (or true weight for `Bool`).
        max: i64,
        /// Decimal places for `Double` (`-1` if unset).
        scale: i32,
    },
    /// Arithmetic progression `start + ordinal * step` for `Long`.
    Increment {
        /// Starting value at ordinal 0.
        start: i64,
        /// Step added per ordinal.
        step: i64,
    },
    /// Calendar/duration progression `base + ordinal * step * unit` for `Date`.
    DateIncrement {
        /// Starting civil datetime at ordinal 0.
        base: NaiveDateTime,
        /// Step count per ordinal.
        step: i64,
        /// Step interval unit.
        unit: DateUnit,
    },
    /// Built-in synthetic data generator.
    Generated(Generator),
}

/// Parsed and validated column specification (`ColumnSpec.java`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnSpec {
    /// Column output type.
    pub col_type: StreamColumnType,
    /// Generation rule.
    pub rule: ColumnRule,
}

impl ColumnSpec {
    /// Parses and validates a column [`Configuration`] matching `ColumnSpec.parse`.
    pub fn parse(column: &Configuration) -> Result<Self, AddaxException> {
        let rule_str = column.get_string(keys::RULE).map_err(map_config_err)?;
        if let Some(rule) = rule_str.as_deref()
            && !rule.trim().is_empty()
        {
            return Self::parse_rule_column(column, rule);
        }
        Self::parse_function_column(column)
    }

    fn parse_rule_column(column: &Configuration, rule: &str) -> Result<Self, AddaxException> {
        if let Some(generator) = Generator::from_name(rule) {
            return Self::parse_generated_column(column, generator, rule);
        }

        let normalized = Generator::normalize(rule);
        if !matches!(normalized.as_str(), "constant" | "random" | "incr") {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::NotSupportType,
                format!(
                    "The column rule [{rule}] is unsupported, the supported rules are {}, {FUNCTION_RULES_HINT}.",
                    Generator::names()
                ),
            ));
        }

        let type_str = column.get_string(keys::TYPE).map_err(map_config_err)?;
        let col_type = StreamColumnType::parse(type_str.as_deref())?;
        let date_format = resolve_date_format(column, col_type)?;
        let value = column
            .get_necessary_value_with_code(keys::VALUE, rdx_config::ErrorCode::RequiredValue)
            .map_err(map_config_err)?;
        let mixup = column
            .get_bool_or(keys::MIXUP, false)
            .map_err(map_config_err)?;

        let parsed_rule = match normalized.as_str() {
            "constant" => build_constant_rule(col_type, date_format.as_deref(), value, mixup)?,
            "random" => parse_random(col_type, date_format.as_deref(), &value)?,
            _ => parse_increment(col_type, date_format.as_deref(), &value)?,
        };
        Ok(Self {
            col_type,
            rule: parsed_rule,
        })
    }

    fn parse_generated_column(
        column: &Configuration,
        generator: Generator,
        rule: &str,
    ) -> Result<Self, AddaxException> {
        if let Some(type_name) = column.get_string(keys::TYPE).map_err(map_config_err)?
            && !type_name.trim().is_empty()
        {
            let parsed = StreamColumnType::parse(Some(&type_name))?;
            if parsed != generator.column_type() {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::IllegalValue,
                    format!(
                        "The rule [{rule}] always produces a {} value, the configured type [{type_name}] is not supported.",
                        generator.column_type().as_str()
                    ),
                ));
            }
        }
        Ok(Self {
            col_type: generator.column_type(),
            rule: ColumnRule::Generated(generator),
        })
    }

    fn parse_function_column(column: &Configuration) -> Result<Self, AddaxException> {
        let type_str = column.get_string(keys::TYPE).map_err(map_config_err)?;
        let col_type = StreamColumnType::parse(type_str.as_deref())?;
        let date_format = resolve_date_format(column, col_type)?;

        if let Some(random) = column.get_string(keys::RANDOM).map_err(map_config_err)?
            && !random.trim().is_empty()
        {
            return Ok(Self {
                col_type,
                rule: parse_random(col_type, date_format.as_deref(), &random)?,
            });
        }

        if let Some(incr) = column.get_string(keys::INCR).map_err(map_config_err)?
            && !incr.trim().is_empty()
        {
            return Ok(Self {
                col_type,
                rule: parse_increment(col_type, date_format.as_deref(), &incr)?,
            });
        }

        // Accept empty string `""` when `"value": ""` is explicitly present, matching Java
        // `Configuration.getNecessaryValue(Key.VALUE, REQUIRED_VALUE)` for streamreader.
        let value = match column.get_string(keys::VALUE).map_err(map_config_err)? {
            Some(v) => v,
            None => {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::RequiredValue,
                    "The required item 'value' is not found",
                ));
            }
        };
        let mixup = column
            .get_bool_or(keys::MIXUP, false)
            .map_err(map_config_err)?;
        Ok(Self {
            col_type,
            rule: build_constant_rule(col_type, date_format.as_deref(), value, mixup)?,
        })
    }

    /// Returns `true` when this column always emits the exact same constant value on every row.
    #[must_use]
    pub const fn is_fixed_constant(&self) -> bool {
        matches!(self.rule, ColumnRule::ConstantValue { mixup: false, .. })
    }

    /// Produces the [`Column`] value for global record ordinal `ordinal`.
    pub fn to_column<R: Rng + RngCore + ?Sized>(
        &self,
        ordinal: i64,
        rng: &mut R,
    ) -> Result<Column, AddaxException> {
        match &self.rule {
            ColumnRule::ConstantValue {
                value,
                date_value,
                mixup,
            } => self.constant_column(value, *date_value, *mixup, rng),
            ColumnRule::Random { min, max, scale } => self.random_column(*min, *max, *scale, rng),
            ColumnRule::Increment { start, step } => {
                let v = start.wrapping_add(ordinal.wrapping_mul(*step));
                Ok(Column::from_i64(Some(v)))
            }
            ColumnRule::DateIncrement { base, step, unit } => {
                let delta = ordinal.checked_mul(*step).ok_or_else(|| {
                    AddaxException::as_addax_exception(
                        ErrorCode::IllegalValue,
                        "Date increment step overflow",
                    )
                })?;
                let dt = unit.advance(*base, delta)?;
                Ok(Column::date_from_naive_datetime(Some(dt)))
            }
            ColumnRule::Generated(generator) => generator.generate(rng),
        }
    }

    fn constant_column<R: Rng + ?Sized>(
        &self,
        value: &str,
        date_value: Option<NaiveDateTime>,
        mixup: bool,
        rng: &mut R,
    ) -> Result<Column, AddaxException> {
        if value == NULL_VALUE {
            return Ok(Column::null_string());
        }
        match self.col_type {
            StreamColumnType::String => {
                let out = if mixup {
                    mixup_string(value, rng)
                } else {
                    value.to_owned()
                };
                Ok(Column::from_string(Some(out)))
            }
            StreamColumnType::Long => Column::from_long_str(Some(value)).map_err(map_element_err),
            StreamColumnType::Double => Ok(Column::from_double_str(Some(value))),
            StreamColumnType::Bool => {
                // Matches Java `Boolean.parseBoolean(value)`: only `"true"` (case-insensitive) is true.
                Ok(Column::from_bool(Some(value.eq_ignore_ascii_case("true"))))
            }
            StreamColumnType::Date => Ok(Column::date_from_naive_datetime(date_value)),
            StreamColumnType::Bytes => {
                let out = if mixup {
                    mixup_string(value, rng).into_bytes()
                } else {
                    value.as_bytes().to_vec()
                };
                Ok(Column::from_bytes(Some(out)))
            }
            StreamColumnType::Timestamp => {
                let ts = TimestampValue::parse_java_str(value).map_err(map_element_err)?;
                Ok(Column::from_timestamp(Some(ts)))
            }
        }
    }

    fn random_column<R: Rng + ?Sized>(
        &self,
        min: i64,
        max: i64,
        scale: i32,
        rng: &mut R,
    ) -> Result<Column, AddaxException> {
        match self.col_type {
            StreamColumnType::String => {
                let len = next_len(min, max, rng);
                Ok(Column::from_string(Some(stream_util::random_alphanumeric(
                    rng, len,
                ))))
            }
            StreamColumnType::Bytes => {
                let len = next_len(min, max, rng);
                Ok(Column::from_bytes(Some(
                    stream_util::random_alphanumeric(rng, len).into_bytes(),
                )))
            }
            StreamColumnType::Long => Ok(Column::from_i64(Some(rng.gen_range(min..=max)))),
            StreamColumnType::Double => {
                let raw = rng.gen_range((min as f64)..((max + 1) as f64));
                let rounded = if scale > 0 {
                    round_half_up(raw, scale)
                } else {
                    raw
                };
                Column::from_f64(Some(rounded)).map_err(map_element_err)
            }
            StreamColumnType::Date => {
                let millis = rng.gen_range(min..=max);
                let dt = DateTime::from_timestamp_millis(millis)
                    .map(|u| u.with_timezone(&Local).naive_local())
                    .ok_or_else(|| {
                        AddaxException::as_addax_exception(
                            ErrorCode::IllegalValue,
                            format!("Random timestamp millis [{millis}] out of range"),
                        )
                    })?;
                Ok(Column::date_from_naive_datetime(Some(dt)))
            }
            StreamColumnType::Bool => Ok(Column::from_bool(Some(next_bool(min, max, rng)))),
            StreamColumnType::Timestamp => {
                let millis = rng.gen_range(TIMESTAMP_LOWER_BOUND..TIMESTAMP_UPPER_BOUND);
                Ok(Column::from_timestamp_millis(millis))
            }
        }
    }
}

/// Job-level controller for `streamreader` (`StreamReader.Job`).
#[derive(Debug, Clone)]
pub struct StreamReaderJob {
    config: Configuration,
}

impl StreamReaderJob {
    /// Creates a new [`StreamReaderJob`] from the plugin parameter configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self { config }
    }

    /// Validates and normalizes `column` specifications and `sliceRecordCount`.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let mut columns = self
            .config
            .get_list_configuration(keys::COLUMN)
            .map_err(map_config_err)?;
        if columns.is_empty() {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::RequiredValue,
                "The item column is required.",
            ));
        }

        let mut normalized = Vec::with_capacity(columns.len());
        for col in &mut columns {
            normalize_column(col)?;
            let _ = ColumnSpec::parse(col)?;
            normalized.push(Value::String(col.to_json()));
        }
        let _ = self
            .config
            .set(keys::COLUMN, Value::Array(normalized))
            .map_err(map_config_err)?;

        let slice_record_count = self
            .config
            .get_long(keys::SLICE_RECORD_COUNT)
            .map_err(map_config_err)?;
        match slice_record_count {
            None => {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::RequiredValue,
                    "The item sliceRecordCount is required.",
                ));
            }
            Some(n) if n < 1 => {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::IllegalValue,
                    "The value of item sliceRecordCount must be greater than 0.",
                ));
            }
            Some(_) => {}
        }

        Ok(())
    }

    /// Splits the job into `advice_number` task configurations with disjoint `sliceIndex`/`sliceCount`.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        let mut slices = Vec::with_capacity(advice_number);
        let count_i64 = i64::try_from(advice_number).map_err(|_| {
            AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!("adviceNumber [{advice_number}] exceeds i64::MAX"),
            )
        })?;
        for i in 0..advice_number {
            let mut slice_cfg = self.config.clone();
            let idx_i64 = i64::try_from(i).map_err(|_| {
                AddaxException::as_addax_exception(
                    ErrorCode::IllegalValue,
                    format!("sliceIndex [{i}] exceeds i64::MAX"),
                )
            })?;
            let _ = slice_cfg
                .set(keys::SLICE_INDEX, Value::from(idx_i64))
                .map_err(map_config_err)?;
            let _ = slice_cfg
                .set(keys::SLICE_COUNT, Value::from(count_i64))
                .map_err(map_config_err)?;
            slices.push(slice_cfg);
        }
        Ok(slices)
    }

    /// Returns the normalized job configuration.
    #[must_use]
    pub const fn config(&self) -> &Configuration {
        &self.config
    }
}

/// Task-level runner for `streamreader` (`StreamReader.Task`).
#[derive(Debug)]
pub struct StreamReaderTask {
    config: Configuration,
    columns: Vec<ColumnSpec>,
    slice_record_count: i64,
    slice_index: i64,
    slice_count: i64,
    fixed_value: bool,
    rng: StdRng,
}

impl StreamReaderTask {
    /// Creates a new [`StreamReaderTask`] with an entropy-seeded RNG.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            columns: Vec::new(),
            slice_record_count: 0,
            slice_index: 0,
            slice_count: 1,
            fixed_value: false,
            rng: StdRng::from_entropy(),
        }
    }

    /// Creates a new [`StreamReaderTask`] with a deterministic seed (useful for reproducible tests).
    #[must_use]
    pub fn with_seed(config: Configuration, seed: u64) -> Self {
        Self {
            config,
            columns: Vec::new(),
            slice_record_count: 0,
            slice_index: 0,
            slice_count: 1,
            fixed_value: false,
            rng: StdRng::seed_from_u64(seed),
        }
    }

    /// Parses all column specifications and slice bounds from the task configuration.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let raw_list = self
            .config
            .get_list(keys::COLUMN)
            .map_err(map_config_err)?
            .ok_or_else(|| {
                AddaxException::as_addax_exception(
                    ErrorCode::RequiredValue,
                    "The item column is required.",
                )
            })?;
        if raw_list.is_empty() {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::RequiredValue,
                "The item column is required.",
            ));
        }

        let mut parsed = Vec::with_capacity(raw_list.len());
        for entry in raw_list {
            let mut col_cfg = match entry {
                Value::String(json_str) => {
                    Configuration::from_json(json_str).map_err(map_config_err)?
                }
                Value::Object(_) => Configuration::from_value(entry.clone()),
                _ => {
                    return Err(AddaxException::as_addax_exception(
                        ErrorCode::IllegalValue,
                        "Each column item must be a JSON object or JSON-encoded string.",
                    ));
                }
            };
            normalize_column(&mut col_cfg)?;
            parsed.push(ColumnSpec::parse(&col_cfg)?);
        }

        let slice_record_count = self
            .config
            .get_long(keys::SLICE_RECORD_COUNT)
            .map_err(map_config_err)?;
        match slice_record_count {
            None => {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::RequiredValue,
                    "The item sliceRecordCount is required.",
                ));
            }
            Some(n) if n < 1 => {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::IllegalValue,
                    "The value of item sliceRecordCount must be greater than 0.",
                ));
            }
            Some(n) => self.slice_record_count = n,
        }

        self.slice_index = self
            .config
            .get_long_or(keys::SLICE_INDEX, 0)
            .map_err(map_config_err)?;
        self.slice_count = self
            .config
            .get_long_or(keys::SLICE_COUNT, 1)
            .map_err(map_config_err)?;
        if self.slice_count < 1 {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                "The value of sliceCount must be greater than 0.",
            ));
        }

        self.fixed_value = parsed.iter().all(ColumnSpec::is_fixed_constant);
        self.columns = parsed;
        Ok(())
    }

    /// Generates `slice_record_count` records and emits them to `emitter`.
    pub fn start_read(&mut self, emitter: &mut impl RecordEmitter) -> Result<(), AddaxException> {
        if self.fixed_value {
            // Build one template record and emit a fresh owned clone per row.
            // Unlike upstream Addax `StreamReader.java` (which passes the same mutable `Record`
            // reference on every iteration when `fixedValue == true && sliceRecordCount > 1`,
            // causing cross-row corruption when downstream transformers mutate columns in place),
            // emitting a fresh `DefaultRecord` per row keeps downstream transforms completely isolated.
            let template = self.build_one_record(0)?;
            for _ in 0..self.slice_record_count {
                emitter.send(template.clone())?;
            }
            return Ok(());
        }

        let mut ordinal = self.slice_index;
        for _ in 0..self.slice_record_count {
            let record = self.build_one_record(ordinal)?;
            emitter.send(record)?;
            ordinal = ordinal.wrapping_add(self.slice_count);
        }
        Ok(())
    }

    fn build_one_record(&mut self, ordinal: i64) -> Result<DefaultRecord, AddaxException> {
        let mut record = DefaultRecord::new();
        for spec in &self.columns {
            let col = spec.to_column(ordinal, &mut self.rng)?;
            record.add_column(col);
        }
        Ok(record)
    }
}

fn normalize_column(column: &mut Configuration) -> Result<(), AddaxException> {
    if let Some(rule) = column.get_string(keys::RULE).map_err(map_config_err)?
        && !rule.trim().is_empty()
    {
        drop_if_present(column, keys::RANDOM)?;
        drop_if_present(column, keys::INCR)?;
        if Generator::from_name(&rule).is_some() {
            drop_if_present(column, keys::VALUE)?;
        }
        return Ok(());
    }

    if let Some(val) = column.get_string(keys::VALUE).map_err(map_config_err)?
        && !val.trim().is_empty()
    {
        drop_if_present(column, keys::RANDOM)?;
        drop_if_present(column, keys::INCR)?;
    }
    Ok(())
}

fn drop_if_present(column: &mut Configuration, key: &str) -> Result<(), AddaxException> {
    if let Some(val) = column.get_string(key).map_err(map_config_err)?
        && !val.trim().is_empty()
    {
        let _ = column.remove(key).map_err(map_config_err)?;
    }
    Ok(())
}

fn resolve_date_format(
    column: &Configuration,
    col_type: StreamColumnType,
) -> Result<Option<String>, AddaxException> {
    if col_type == StreamColumnType::Date {
        let fmt = column
            .get_string_or(keys::DATE_FORMAT, DEFAULT_DATE_FORMAT)
            .map_err(map_config_err)?;
        Ok(Some(fmt))
    } else {
        Ok(None)
    }
}

fn build_constant_rule(
    col_type: StreamColumnType,
    date_format: Option<&str>,
    value: String,
    mixup: bool,
) -> Result<ColumnRule, AddaxException> {
    let date_value = if col_type == StreamColumnType::Date && value != NULL_VALUE {
        let fmt = date_format.unwrap_or(DEFAULT_DATE_FORMAT);
        Some(parse_date_time(&value, fmt)?)
    } else {
        None
    };
    Ok(ColumnRule::ConstantValue {
        value,
        date_value,
        mixup,
    })
}

fn parse_random(
    col_type: StreamColumnType,
    date_format: Option<&str>,
    random: &str,
) -> Result<ColumnRule, AddaxException> {
    let fields: Vec<&str> = random.split(',').collect();
    if fields.len() < 2 || fields.len() > 3 {
        return Err(AddaxException::as_addax_exception(
            ErrorCode::IllegalValue,
            format!(
                "Illegal random value [{random}], the supported form is 'minVal, maxVal[, scale]'."
            ),
        ));
    }

    let (min, max) = if col_type == StreamColumnType::Date {
        let fmt = date_format.unwrap_or(DEFAULT_DATE_FORMAT);
        let min_dt = parse_date_time(fields[0].trim(), fmt)?;
        let max_dt = parse_date_time(fields[1].trim(), fmt)?;
        (local_ndt_to_millis(min_dt), local_ndt_to_millis(max_dt))
    } else {
        let min_val = parse_i64(fields[0], keys::RANDOM)?;
        let max_val = parse_i64(fields[1], keys::RANDOM)?;
        if min_val < 0 || max_val < 0 {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!(
                    "The random function's params [{},{}] can not be negative.",
                    fields[0], fields[1]
                ),
            ));
        }
        (min_val, max_val)
    };

    if min > max && col_type != StreamColumnType::Bool {
        return Err(AddaxException::as_addax_exception(
            ErrorCode::IllegalValue,
            format!(
                "The random function's params [{},{}] is not valid, the first param must not be greater than the second one.",
                fields[0], fields[1]
            ),
        ));
    }

    check_random_bounds(col_type, min, max)?;

    let scale = if fields.len() == 3 {
        let parsed = parse_i64(fields[2], "scale")?;
        if parsed < 0 || parsed > i64::from(i32::MAX) {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!("The scale [{}] is out of range.", fields[2].trim()),
            ));
        }
        parsed as i32
    } else {
        -1
    };

    Ok(ColumnRule::Random { min, max, scale })
}

fn check_random_bounds(
    col_type: StreamColumnType,
    min: i64,
    max: i64,
) -> Result<(), AddaxException> {
    if max == i64::MAX {
        return Err(AddaxException::as_addax_exception(
            ErrorCode::IllegalValue,
            "The random function's second param is too large.",
        ));
    }
    if !matches!(
        col_type,
        StreamColumnType::Long | StreamColumnType::Double | StreamColumnType::Date
    ) && (min > i64::from(i32::MAX) || max > i64::from(i32::MAX))
    {
        return Err(AddaxException::as_addax_exception(
            ErrorCode::IllegalValue,
            format!(
                "The random function's params [{min},{max}] are too large for a {} column.",
                col_type.as_str()
            ),
        ));
    }
    Ok(())
}

fn parse_increment(
    col_type: StreamColumnType,
    date_format: Option<&str>,
    incr: &str,
) -> Result<ColumnRule, AddaxException> {
    let fields: Vec<&str> = incr.split(',').collect();
    match col_type {
        StreamColumnType::Long => {
            if fields.len() > 2 {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::IllegalValue,
                    format!(
                        "Illegal incr value [{incr}], the supported form is 'startVal[, step]'."
                    ),
                ));
            }
            let start = parse_i64(fields[0], keys::INCR)?;
            let step = if fields.len() == 2 {
                parse_i64(fields[1], keys::INCR)?
            } else {
                1
            };
            Ok(ColumnRule::Increment { start, step })
        }
        StreamColumnType::Date => {
            if fields.len() > 3 {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::IllegalValue,
                    format!(
                        "Illegal incr value [{incr}], the supported form is 'startDate[, step[, unit]]'."
                    ),
                ));
            }
            let fmt = date_format.unwrap_or(DEFAULT_DATE_FORMAT);
            let base = parse_date_time(fields[0].trim(), fmt)?;
            let step = if fields.len() >= 2 && !fields[1].trim().is_empty() {
                parse_i64(fields[1], keys::INCR)?
            } else {
                1
            };
            let unit = if fields.len() == 3 && !fields[2].trim().is_empty() {
                DateUnit::parse(fields[2])?
            } else {
                DateUnit::Days
            };
            Ok(ColumnRule::DateIncrement { base, step, unit })
        }
        _ => Err(AddaxException::as_addax_exception(
            ErrorCode::NotSupportType,
            format!(
                "The {} type can not support the increment function.",
                col_type.as_str()
            ),
        )),
    }
}

fn parse_i64(field: &str, item: &str) -> Result<i64, AddaxException> {
    let trimmed = field.trim();
    trimmed.parse::<i64>().map_err(|_| {
        AddaxException::as_addax_exception(
            ErrorCode::IllegalValue,
            format!("The {item} item must be numeric, but got [{trimmed}]."),
        )
    })
}

fn parse_date_time(value: &str, date_format: &str) -> Result<NaiveDateTime, AddaxException> {
    // Reject 12-hour `hh` patterns lacking an AM/PM marker, matching ColumnSpec.java:483-489.
    if pattern_has_unquoted_char(date_format, 'h') && !pattern_has_unquoted_char(date_format, 'a') {
        return Err(AddaxException::as_addax_exception(
            ErrorCode::IllegalValue,
            format!(
                "The date value [{value}] does not match the date format [{date_format}]: 'hh' is the hour of a 12 hour clock and needs an AM/PM marker to be readable, use 'HH' for the hour of the day."
            ),
        ));
    }

    let chrono_fmt = java_pattern_to_chrono(date_format);
    if let Ok(ndt) = NaiveDateTime::parse_from_str(value, &chrono_fmt) {
        return Ok(ndt);
    }
    if let Ok(nd) = NaiveDate::parse_from_str(value, &chrono_fmt) {
        return Ok(nd.and_time(NaiveTime::MIN));
    }

    Err(AddaxException::as_addax_exception(
        ErrorCode::IllegalValue,
        format!("The date value [{value}] does not match the date format [{date_format}]."),
    ))
}

fn pattern_has_unquoted_char(pattern: &str, target: char) -> bool {
    let mut in_quotes = false;
    for ch in pattern.chars() {
        if ch == '\'' {
            in_quotes = !in_quotes;
        } else if !in_quotes && ch == target {
            return true;
        }
    }
    false
}

fn local_ndt_to_millis(ndt: NaiveDateTime) -> i64 {
    match Local.from_local_datetime(&ndt) {
        LocalResult::Single(dt) | LocalResult::Ambiguous(dt, _) => dt.timestamp_millis(),
        LocalResult::None => {
            let shifted = ndt + Duration::hours(1);
            match Local.from_local_datetime(&shifted) {
                LocalResult::Single(dt) | LocalResult::Ambiguous(dt, _) => dt.timestamp_millis(),
                LocalResult::None => ndt.and_utc().timestamp_millis(),
            }
        }
    }
}

fn next_len<R: Rng + ?Sized>(min: i64, max: i64, rng: &mut R) -> usize {
    let v = rng.gen_range(min..=max);
    usize::try_from(v).unwrap_or(0)
}

fn next_bool<R: Rng + ?Sized>(min: i64, max: i64, rng: &mut R) -> bool {
    if min == 0 {
        return true;
    }
    if max == 0 {
        return false;
    }
    let total = min.saturating_add(max);
    rng.gen_range(0..total) >= min
}

fn round_half_up(value: f64, scale: i32) -> f64 {
    let factor = 10_f64.powi(scale);
    (value * factor).round() / factor
}

fn mixup_string<R: Rng + ?Sized>(value: &str, rng: &mut R) -> String {
    let mut chars: Vec<char> = value.chars().collect();
    chars.shuffle(rng);
    chars.into_iter().collect()
}

fn random_uuid_v4<R: RngCore + ?Sized>(rng: &mut R) -> String {
    let mut b = [0u8; 16];
    rng.fill_bytes(&mut b);
    // RFC 4122 version 4 and variant 1 bits.
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;

    let mut out = String::with_capacity(36);
    for (idx, byte) in b.iter().enumerate() {
        if matches!(idx, 4 | 6 | 8 | 10) {
            out.push('-');
        }
        let _ = write!(out, "{byte:02x}");
    }
    out
}
