//! Google BigQuery REST API v2 reader (`bigqueryreader`).

use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime};
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord, TimestampValue};
use rdx_storage::{RecordEmitter, StorageLogger, split_configs};
use serde_json::{Value, json};

use crate::bq_client::{
    BigQueryCell, BigQueryClient, BigQueryConfig, BigQueryDatasetReference, BigQueryFieldSchema,
    BigQueryQueryRequest, BigQueryRow, BigQueryTableSchema, base64_decode,
};
use crate::{config_err_to_addax, element_err_to_addax, get_first_non_blank, parse_positive_u64};

const READER_JOB_LOGGER: &str = "BigQueryReader$Job";
const READER_TASK_LOGGER: &str = "BigQueryReader$Task";
const DEFAULT_PAGE_SIZE: u64 = 10_000;
const TASK_QUERY_SQL_KEY: &str = "_taskQuerySql";

#[derive(Debug, Clone)]
struct BigQueryReaderOptions {
    client_config: BigQueryConfig,
    dataset: Option<String>,
    queries: Vec<String>,
    page_size: u64,
    use_legacy_sql: bool,
}

impl BigQueryReaderOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let client_config = BigQueryConfig::from_config(config)?;
        let dataset = get_first_non_blank(config, &["dataset"])?;
        let page_size = parse_positive_u64(config, "pageSize", DEFAULT_PAGE_SIZE)?;
        let use_legacy_sql = config
            .get_bool_or("useLegacySql", false)
            .map_err(config_err_to_addax)?;
        let queries = resolve_queries(config, &client_config.project, dataset.as_deref())?;

        Ok(Self {
            client_config,
            dataset,
            queries,
            page_size,
            use_legacy_sql,
        })
    }
}

/// Job-level lifecycle controller for `bigqueryreader`.
#[derive(Debug, Clone)]
pub struct BigQueryReaderJob {
    config: Configuration,
    options: Option<BigQueryReaderOptions>,
}

impl BigQueryReaderJob {
    /// Creates a new [`BigQueryReaderJob`] from plugin configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
        }
    }

    /// Validates configuration parameters and resolves SQL queries.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if required parameters are missing or invalid.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let options = BigQueryReaderOptions::from_config(&self.config)?;
        self.options = Some(options);
        Ok(())
    }

    /// Prepares the reader job.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if [`Self::init`] has not been called.
    pub fn prepare(&self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let Some(opts) = &self.options else {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "BigQueryReaderJob::init must be called before prepare",
            ));
        };
        logger.info(
            READER_JOB_LOGGER,
            &format!(
                "Prepared BigQueryReader for project '{}' with {} query statement(s)",
                opts.client_config.project,
                opts.queries.len()
            ),
        );
        Ok(())
    }

    /// Splits the reader job into task slice configurations.
    ///
    /// When multiple `querySql` statements are configured, each query produces its own
    /// task slice; otherwise clones the configuration into `advice_number` slices.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if [`Self::init`] has not been called or `advice_number == 0`.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        let Some(opts) = &self.options else {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "BigQueryReaderJob::init must be called before split",
            ));
        };
        if advice_number == 0 {
            return Err(AddaxException::illegal_config_value("adviceNumber", 0));
        }
        if opts.queries.len() > 1 {
            let mut slices = Vec::with_capacity(opts.queries.len());
            for sql in &opts.queries {
                let mut slice = self.config.clone();
                let _ = slice
                    .set(TASK_QUERY_SQL_KEY, json!(sql))
                    .map_err(config_err_to_addax)?;
                slices.push(slice);
            }
            return Ok(slices);
        }
        Ok(split_configs(&self.config, advice_number))
    }

    /// Finalizes the reader job.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if [`Self::init`] has not been called.
    pub fn post(&self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "BigQueryReaderJob::init must be called before post",
            ));
        }
        logger.info(READER_JOB_LOGGER, "Completed BigQueryReader job");
        Ok(())
    }
}

/// Task-level reader executing SQL queries against BigQuery REST API v2 with `pageToken` pagination.
#[derive(Debug)]
pub struct BigQueryReaderTask {
    options: BigQueryReaderOptions,
    client: BigQueryClient,
}

impl BigQueryReaderTask {
    /// Creates a new [`BigQueryReaderTask`] from a task slice configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if configuration or HTTP client initialization fails.
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = BigQueryReaderOptions::from_config(&config)?;
        let client = BigQueryClient::new(options.client_config.clone())?;
        Ok(Self { options, client })
    }

    /// Prepares the reader task before execution.
    ///
    /// # Errors
    ///
    /// Currently infallible; returns `Ok(())`.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Executes configured SQL queries, paginates via `pageToken`, and emits [`DefaultRecord`]s.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on network, auth, SQL, pagination, conversion, or emission errors.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let default_dataset = self
            .options
            .dataset
            .as_ref()
            .map(|ds| BigQueryDatasetReference {
                project_id: self.options.client_config.project.clone(),
                dataset_id: ds.clone(),
            });

        for sql in &self.options.queries {
            logger.info(
                READER_TASK_LOGGER,
                &format!("Executing BigQuery query: {sql}"),
            );
            let request = BigQueryQueryRequest {
                query: sql.clone(),
                use_legacy_sql: self.options.use_legacy_sql,
                max_results: Some(self.options.page_size),
                default_dataset: default_dataset.clone(),
                timeout_ms: Some(self.options.client_config.timeout_ms),
            };

            let first_page = self.client.run_query(&request)?;
            let job_id = first_page
                .job_reference
                .as_ref()
                .and_then(|jr| jr.job_id.clone());
            let mut schema = first_page.schema;
            let mut page_token = first_page.page_token;
            let mut total_emitted: usize = 0;

            total_emitted += emit_page_rows(schema.as_ref(), first_page.rows, emitter)?;

            while let Some(token) = page_token.filter(|t| !t.trim().is_empty()) {
                let Some(ref jid) = job_id else {
                    return Err(AddaxException::new(
                        ErrorCode::ExecuteFail,
                        "BigQuery response returned a pageToken without a jobReference.jobId",
                    ));
                };
                let next_page = self.client.get_query_results(
                    jid,
                    Some(&token),
                    Some(self.options.page_size),
                )?;
                if schema.is_none() && next_page.schema.is_some() {
                    schema = next_page.schema;
                }
                total_emitted += emit_page_rows(schema.as_ref(), next_page.rows, emitter)?;
                page_token = next_page.page_token;
            }

            logger.info(
                READER_TASK_LOGGER,
                &format!("BigQueryReader emitted {total_emitted} row(s) for query"),
            );
        }

        Ok(())
    }

    /// Finalizes the reader task.
    ///
    /// # Errors
    ///
    /// Currently infallible; returns `Ok(())`.
    pub fn post(&self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(READER_TASK_LOGGER, "Completed BigQueryReader task");
        Ok(())
    }
}

fn emit_page_rows(
    schema: Option<&BigQueryTableSchema>,
    rows: Vec<BigQueryRow>,
    emitter: &mut dyn RecordEmitter,
) -> Result<usize, AddaxException> {
    if rows.is_empty() {
        return Ok(0);
    }
    let fields = schema.map_or(&[][..], |s| s.fields.as_slice());
    let mut emitted = 0usize;
    for row in rows {
        let mut record = DefaultRecord::new();
        for (idx, cell) in row.f.iter().enumerate() {
            let col = if let Some(field) = fields.get(idx) {
                bq_cell_to_column(field, cell)?
            } else {
                fallback_cell_to_column(cell)
            };
            record.add_column(col);
        }
        emitter.send(record)?;
        emitted += 1;
    }
    Ok(emitted)
}

/// Converts a single BigQuery REST API v2 `{ "v": ... }` cell using its schema field into a [`Column`].
///
/// Supports `STRING`, `INTEGER`/`INT64`, `FLOAT`/`FLOAT64`, `BOOLEAN`/`BOOL`, `TIMESTAMP`,
/// `BYTES`, `NUMERIC`/`BIGNUMERIC`, `DATE`, `TIME`, `DATETIME`, and `REPEATED`/`STRUCT` cells.
///
/// # Errors
///
/// Returns [`ErrorCode::ConvertNotSupport`] if a non-null cell cannot be parsed into its schema type.
pub fn bq_cell_to_column(
    field: &BigQueryFieldSchema,
    cell: &BigQueryCell,
) -> Result<Column, AddaxException> {
    let normalized_type = field.field_type.trim().to_ascii_uppercase();
    let is_repeated = field
        .mode
        .as_deref()
        .is_some_and(|m| m.trim().eq_ignore_ascii_case("REPEATED"));

    if cell.v.is_null() {
        return Ok(null_column_for(&normalized_type, is_repeated));
    }

    if is_repeated || matches!(normalized_type.as_str(), "RECORD" | "STRUCT" | "ARRAY") {
        let json_str = match &cell.v {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        return Ok(Column::from_string(Some(json_str)));
    }

    match normalized_type.as_str() {
        "INTEGER" | "INT64" | "INT" | "SMALLINT" | "BIGINT" | "TINYINT" | "BYTEINT" => {
            parse_integer_cell(&cell.v)
        }
        "FLOAT" | "FLOAT64" | "NUMERIC" | "DECIMAL" | "BIGNUMERIC" | "BIGDECIMAL" => {
            parse_float_or_numeric_cell(&cell.v)
        }
        "BOOLEAN" | "BOOL" => parse_bool_cell(&cell.v),
        "TIMESTAMP" => parse_timestamp_cell(&cell.v),
        "BYTES" => parse_bytes_cell(&cell.v),
        "DATE" => parse_date_cell(&cell.v),
        "TIME" => parse_time_cell(&cell.v),
        "DATETIME" => parse_datetime_cell(&cell.v),
        _ => Ok(Column::from_string(Some(value_to_string(&cell.v)))),
    }
}

fn fallback_cell_to_column(cell: &BigQueryCell) -> Column {
    if cell.v.is_null() {
        Column::null_string()
    } else {
        Column::from_string(Some(value_to_string(&cell.v)))
    }
}

fn null_column_for(normalized_type: &str, is_repeated: bool) -> Column {
    if is_repeated {
        return Column::null_string();
    }
    match normalized_type {
        "INTEGER" | "INT64" | "INT" | "SMALLINT" | "BIGINT" | "TINYINT" | "BYTEINT" => {
            Column::null_long()
        }
        "FLOAT" | "FLOAT64" | "NUMERIC" | "DECIMAL" | "BIGNUMERIC" | "BIGDECIMAL" => {
            Column::null_double()
        }
        "BOOLEAN" | "BOOL" => Column::null_bool(),
        "TIMESTAMP" => Column::null_timestamp(),
        "BYTES" => Column::null_bytes(),
        "DATE" | "TIME" | "DATETIME" => Column::null_date(),
        _ => Column::null_string(),
    }
}

fn value_to_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn parse_integer_cell(v: &Value) -> Result<Column, AddaxException> {
    match v {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Column::from_i64(Some(i)))
            } else {
                let raw = n.to_string();
                Column::from_long_str(Some(&raw)).map_err(element_err_to_addax)
            }
        }
        Value::String(s) => {
            let trimmed = s.trim();
            if let Ok(i) = trimmed.parse::<i64>() {
                Ok(Column::from_i64(Some(i)))
            } else {
                Column::from_long_str(Some(trimmed)).map_err(element_err_to_addax)
            }
        }
        other => Err(AddaxException::new(
            ErrorCode::ConvertNotSupport,
            format!("Cannot convert BigQuery INTEGER cell '{other}' to Long"),
        )),
    }
}

fn parse_float_or_numeric_cell(v: &Value) -> Result<Column, AddaxException> {
    match v {
        Value::Number(n) => Ok(Column::from_double_str(Some(n.to_string()))),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Ok(Column::null_double());
            }
            if matches!(
                trimmed,
                "NaN" | "Infinity" | "+Infinity" | "-Infinity" | "nan" | "inf" | "-inf"
            ) {
                return Ok(Column::from_double_str(Some(trimmed.to_owned())));
            }
            if trimmed.parse::<f64>().is_err() {
                return Err(AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("Cannot convert BigQuery numeric cell '{trimmed}' to Double"),
                ));
            }
            Ok(Column::from_double_str(Some(trimmed.to_owned())))
        }
        other => Err(AddaxException::new(
            ErrorCode::ConvertNotSupport,
            format!("Cannot convert BigQuery numeric cell '{other}' to Double"),
        )),
    }
}

fn parse_bool_cell(v: &Value) -> Result<Column, AddaxException> {
    match v {
        Value::Bool(b) => Ok(Column::from_bool(Some(*b))),
        Value::String(s) => Column::from_bool_str(Some(s.trim())).map_err(element_err_to_addax),
        other => Err(AddaxException::new(
            ErrorCode::ConvertNotSupport,
            format!("Cannot convert BigQuery BOOLEAN cell '{other}' to Bool"),
        )),
    }
}

fn parse_bytes_cell(v: &Value) -> Result<Column, AddaxException> {
    match v {
        Value::String(s) => {
            let decoded = base64_decode(s)?;
            Ok(Column::from_bytes(Some(decoded)))
        }
        other => Err(AddaxException::new(
            ErrorCode::ConvertNotSupport,
            format!("Cannot convert BigQuery BYTES cell '{other}' from Base64"),
        )),
    }
}

fn parse_timestamp_cell(v: &Value) -> Result<Column, AddaxException> {
    let raw = match v {
        Value::String(s) => s.trim().to_owned(),
        Value::Number(n) => n.to_string(),
        other => {
            return Err(AddaxException::new(
                ErrorCode::ConvertNotSupport,
                format!("Cannot convert BigQuery TIMESTAMP cell '{other}'"),
            ));
        }
    };

    if let Ok(dt) = DateTime::parse_from_rfc3339(&raw) {
        let ts = TimestampValue::from_seconds_nanos(dt.timestamp(), dt.timestamp_subsec_nanos());
        return Ok(Column::from_timestamp(Some(ts)));
    }

    if let Some(ts) = parse_decimal_epoch_seconds(&raw) {
        return Ok(Column::from_timestamp(Some(ts)));
    }

    if let Ok(secs_f) = raw.parse::<f64>()
        && secs_f.is_finite()
    {
        let whole_f = secs_f.floor();
        let frac_f = (secs_f - whole_f).clamp(0.0, 1.0);
        let mut secs = whole_f as i64;
        let mut nanos = (frac_f * 1_000_000_000.0).round() as u32;
        if nanos >= 1_000_000_000 {
            secs = secs.saturating_add(1);
            nanos -= 1_000_000_000;
        }
        return Ok(Column::from_timestamp(Some(
            TimestampValue::from_seconds_nanos(secs, nanos),
        )));
    }

    if let Ok(ts) = TimestampValue::parse_java_str(&raw) {
        return Ok(Column::from_timestamp(Some(ts)));
    }

    Err(AddaxException::new(
        ErrorCode::ConvertNotSupport,
        format!("Cannot parse BigQuery TIMESTAMP value '{raw}'"),
    ))
}

fn parse_decimal_epoch_seconds(raw: &str) -> Option<TimestampValue> {
    if raw.contains('e') || raw.contains('E') {
        return None;
    }
    let (negative, unsigned) = match raw.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, raw.strip_prefix('+').unwrap_or(raw)),
    };
    let (int_part, frac_part) = match unsigned.split_once('.') {
        Some((i, f)) => (i, Some(f)),
        None => (unsigned, None),
    };
    if int_part.is_empty() || !int_part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let whole: i64 = int_part.parse().ok()?;
    let nanos: u32 = if let Some(frac) = frac_part {
        if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let mut padded = String::with_capacity(9);
        for ch in frac.chars().take(9) {
            padded.push(ch);
        }
        while padded.len() < 9 {
            padded.push('0');
        }
        padded.parse().ok()?
    } else {
        0
    };

    if negative {
        if nanos == 0 {
            Some(TimestampValue::from_seconds_nanos(-whole, 0))
        } else {
            Some(TimestampValue::from_seconds_nanos(
                -whole - 1,
                1_000_000_000 - nanos,
            ))
        }
    } else {
        Some(TimestampValue::from_seconds_nanos(whole, nanos))
    }
}

fn parse_date_cell(v: &Value) -> Result<Column, AddaxException> {
    let raw = value_to_string(v);
    let date = NaiveDate::parse_from_str(raw.trim(), "%Y-%m-%d").map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::ConvertNotSupport,
            format!("Cannot parse BigQuery DATE value '{raw}': {err}"),
            err,
        )
    })?;
    Ok(Column::date_from_naive_date(Some(date)))
}

fn parse_time_cell(v: &Value) -> Result<Column, AddaxException> {
    let raw = value_to_string(v);
    let trimmed = raw.trim();
    let time = NaiveTime::parse_from_str(trimmed, "%H:%M:%S%.f")
        .or_else(|_| NaiveTime::parse_from_str(trimmed, "%H:%M:%S"))
        .map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::ConvertNotSupport,
                format!("Cannot parse BigQuery TIME value '{raw}': {err}"),
                err,
            )
        })?;
    Ok(Column::date_from_naive_time(Some(time)))
}

fn parse_datetime_cell(v: &Value) -> Result<Column, AddaxException> {
    let raw = value_to_string(v);
    let normalized = raw.trim().replace(' ', "T");
    let dt = NaiveDateTime::parse_from_str(&normalized, "%Y-%m-%dT%H:%M:%S%.f")
        .or_else(|_| NaiveDateTime::parse_from_str(&normalized, "%Y-%m-%dT%H:%M:%S"))
        .map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::ConvertNotSupport,
                format!("Cannot parse BigQuery DATETIME value '{raw}': {err}"),
                err,
            )
        })?;
    Ok(Column::date_from_naive_datetime(Some(dt)))
}

fn resolve_queries(
    config: &Configuration,
    project: &str,
    dataset: Option<&str>,
) -> Result<Vec<String>, AddaxException> {
    if let Some(task_sql) = get_first_non_blank(config, &[TASK_QUERY_SQL_KEY])? {
        return Ok(vec![task_sql]);
    }

    if let Some(raw_query) = config.get("querySql").map_err(config_err_to_addax)? {
        let mut sqls = Vec::new();
        match raw_query {
            Value::String(s) => {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    sqls.push(trimmed.to_owned());
                }
            }
            Value::Array(arr) => {
                for item in arr {
                    let Some(s) = item.as_str() else {
                        return Err(AddaxException::new(
                            ErrorCode::ConfigError,
                            "All entries in 'querySql' must be strings",
                        ));
                    };
                    let trimmed = s.trim();
                    if !trimmed.is_empty() {
                        sqls.push(trimmed.to_owned());
                    }
                }
            }
            _ => {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    "'querySql' must be a string or list of strings",
                ));
            }
        }
        if sqls.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "'querySql' is configured but contains no non-empty SQL statements",
            ));
        }
        return Ok(sqls);
    }

    let dataset_name = dataset.ok_or_else(|| AddaxException::missing_config("dataset"))?;
    let table_name = get_first_non_blank(config, &["table"])?
        .ok_or_else(|| AddaxException::missing_config("table"))?;
    let columns = parse_reader_columns(config)?;
    let where_clause = get_first_non_blank(config, &["where"])?;

    Ok(vec![build_select_sql(
        project,
        dataset_name,
        &table_name,
        &columns,
        where_clause.as_deref(),
    )?])
}

fn parse_reader_columns(config: &Configuration) -> Result<Vec<String>, AddaxException> {
    let Some(raw) = config.get("column").map_err(config_err_to_addax)? else {
        return Ok(Vec::new());
    };
    let Value::Array(arr) = raw else {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "'column' must be an array of column names",
        ));
    };
    let mut cols = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(s) = item.as_str() else {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "All entries in 'column' must be strings",
            ));
        };
        cols.push(s.to_owned());
    }
    Ok(cols)
}

fn build_select_sql(
    project: &str,
    dataset: &str,
    table: &str,
    columns: &[String],
    where_clause: Option<&str>,
) -> Result<String, AddaxException> {
    let projection = if columns.is_empty() || (columns.len() == 1 && columns[0].trim() == "*") {
        "*".to_owned()
    } else {
        let mut quoted = Vec::with_capacity(columns.len());
        for col in columns {
            let trimmed = col.trim();
            if trimmed.is_empty() {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    "Column list must not contain empty column names",
                ));
            }
            if trimmed == "*" {
                quoted.push("*".to_owned());
            } else if is_simple_identifier(trimmed) {
                quoted.push(format!("`{trimmed}`"));
            } else {
                quoted.push(trimmed.to_owned());
            }
        }
        quoted.join(", ")
    };

    let mut sql = format!("SELECT {projection} FROM `{project}.{dataset}.{table}`");
    if let Some(cond) = where_clause.map(str::trim)
        && !cond.is_empty()
    {
        sql.push_str(" WHERE ");
        sql.push_str(cond);
    }
    Ok(sql)
}

fn is_simple_identifier(name: &str) -> bool {
    if name.is_empty() {
        return false;
    }
    for (idx, ch) in name.chars().enumerate() {
        let valid = ch.is_ascii_alphabetic() || ch == '_' || (idx > 0 && ch.is_ascii_digit());
        if !valid {
            return false;
        }
    }
    true
}
