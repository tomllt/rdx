//! Addax-compatible `iotdbreader` plugin (`IotdbReaderJob` + `IotdbReaderTask`).

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_storage::{RecordEmitter, StorageLogger};
use serde_json::{Value, json};

use crate::iotdb_client::{
    IotdbClient, IotdbConfig, IotdbDialect, parse_datetime_ms, parse_split_interval_ms,
};
use crate::{
    config_err_to_addax, extract_conn_string_list, extract_connection_value, extract_string_list,
};

const LOGGER_JOB: &str = "IotdbReader$Job";
const LOGGER_TASK: &str = "IotdbReader$Task";

#[derive(Debug, Clone)]
struct ReaderOptions {
    client_config: IotdbConfig,
    dialect: IotdbDialect,
    queries: Vec<String>,
    time_column_position: i32,
}

impl ReaderOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let client_config = IotdbConfig::from_config(config)?;
        let raw_dialect = config
            .get_string("sqlDialect")
            .map_err(config_err_to_addax)?;
        let dialect = IotdbDialect::parse(raw_dialect.as_deref())?;
        let time_column_position = config
            .get_int_or("timeColumnPosition", 0)
            .map_err(config_err_to_addax)?;
        if time_column_position < -1 {
            return Err(AddaxException::illegal_config_value(
                "timeColumnPosition",
                time_column_position,
            ));
        }

        let conn = extract_connection_value(config)?;
        let mut explicit_queries = extract_conn_string_list(conn, "querySql");
        if explicit_queries.is_empty() {
            explicit_queries = extract_string_list(config, "querySql")?;
        }

        let queries = if !explicit_queries.is_empty() {
            explicit_queries
        } else {
            let where_clause = config
                .get_string("where")
                .map_err(config_err_to_addax)?
                .map(|s| s.trim().trim_end_matches(';').to_owned())
                .filter(|s| !s.is_empty());
            let ranges = compute_time_ranges(config)?;

            match dialect {
                IotdbDialect::Tree => {
                    let device = config
                        .get_string("device")
                        .map_err(config_err_to_addax)?
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| AddaxException::missing_config("device"))?;
                    let measurements = extract_string_list(config, "measurements")?;
                    if measurements.is_empty() {
                        return Err(AddaxException::missing_config("measurements"));
                    }
                    let proj = if measurements.len() == 1 && measurements[0] == "*" {
                        "*".to_owned()
                    } else {
                        measurements.join(", ")
                    };
                    build_ranged_queries(&proj, &device, where_clause.as_deref(), &ranges)
                }
                IotdbDialect::Table => {
                    let database = config
                        .get_string("database")
                        .map_err(config_err_to_addax)?
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty());
                    let table = extract_string_list(config, "table")?
                        .into_iter()
                        .next()
                        .or_else(|| extract_conn_string_list(conn, "table").into_iter().next())
                        .ok_or_else(|| AddaxException::missing_config("table"))?;
                    let target = match database {
                        Some(db) if !table.contains('.') => format!("{db}.{table}"),
                        _ => table,
                    };
                    let mut columns = extract_string_list(config, "column")?;
                    if columns.is_empty() {
                        columns = extract_conn_string_list(conn, "column");
                    }
                    let proj = if columns.is_empty() || (columns.len() == 1 && columns[0] == "*") {
                        "*".to_owned()
                    } else {
                        columns.join(", ")
                    };
                    build_ranged_queries(&proj, &target, where_clause.as_deref(), &ranges)
                }
            }
        };

        Ok(Self {
            client_config,
            dialect,
            queries,
            time_column_position,
        })
    }
}

fn compute_time_ranges(config: &Configuration) -> Result<Vec<(i64, i64)>, AddaxException> {
    let begin_raw = config
        .get_string("beginDateTime")
        .map_err(config_err_to_addax)?
        .filter(|s| !s.trim().is_empty());
    let end_raw = config
        .get_string("endDateTime")
        .map_err(config_err_to_addax)?
        .filter(|s| !s.trim().is_empty());
    let interval_raw = config
        .get_string("splitInterval")
        .map_err(config_err_to_addax)?
        .filter(|s| !s.trim().is_empty());

    let (Some(b), Some(e)) = (begin_raw, end_raw) else {
        return Ok(Vec::new());
    };
    let begin = parse_datetime_ms(&b)?;
    let end = parse_datetime_ms(&e)?;
    if end <= begin {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            "endDateTime must be greater than beginDateTime",
        ));
    }
    let Some(interval_str) = interval_raw else {
        return Ok(vec![(begin, end)]);
    };
    let step = parse_split_interval_ms(&interval_str)?;
    let mut ranges = Vec::new();
    let mut cur = begin;
    while cur < end {
        let next = cur.saturating_add(step).min(end);
        ranges.push((cur, next));
        cur = next;
    }
    Ok(ranges)
}

fn build_ranged_queries(
    proj: &str,
    target: &str,
    where_clause: Option<&str>,
    ranges: &[(i64, i64)],
) -> Vec<String> {
    if ranges.is_empty() {
        let mut sql = format!("SELECT {proj} FROM {target}");
        if let Some(w) = where_clause {
            sql.push_str(" WHERE ");
            sql.push_str(w);
        }
        return vec![sql];
    }
    ranges
        .iter()
        .map(|(start, end)| {
            let mut conds = vec![format!("time >= {start}"), format!("time < {end}")];
            if let Some(w) = where_clause {
                conds.push(format!("({w})"));
            }
            format!("SELECT {proj} FROM {target} WHERE {}", conds.join(" AND "))
        })
        .collect()
}

/// Job coordinator for `iotdbreader`.
#[derive(Debug, Clone)]
pub struct IotdbReaderJob {
    config: Configuration,
    options: Option<ReaderOptions>,
}

impl IotdbReaderJob {
    /// Creates a new [`IotdbReaderJob`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
        }
    }

    /// Validates configuration parameters and builds query slices.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let opts = ReaderOptions::from_config(&self.config)?;
        self.options = Some(opts);
        Ok(())
    }

    /// Logs resolved dialect and slice count.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            self.init()?;
        }
        if let Some(opts) = &self.options {
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared iotdbreader (dialect={}, endpoint={}, queries={})",
                    opts.dialect.as_str(),
                    opts.client_config.endpoint,
                    opts.queries.len()
                ),
            );
        }
        Ok(())
    }

    /// Splits into one task configuration per query / time-range slice.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        let Some(opts) = &self.options else {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "IotdbReaderJob::init must be called before split",
            ));
        };
        if advice_number == 0 {
            return Err(AddaxException::illegal_config_value("adviceNumber", 0));
        }
        let mut out = Vec::with_capacity(opts.queries.len());
        for sql in &opts.queries {
            let mut slice = self.config.clone();
            let _ = slice
                .set("endpoint", json!(opts.client_config.endpoint))
                .map_err(config_err_to_addax)?;
            let _ = slice
                .set("querySql", json!([sql]))
                .map_err(config_err_to_addax)?;
            let _ = slice
                .set("sqlDialect", json!(opts.dialect.as_str()))
                .map_err(config_err_to_addax)?;
            let _ = slice
                .set("timeColumnPosition", json!(opts.time_column_position))
                .map_err(config_err_to_addax)?;
            out.push(slice);
        }
        Ok(out)
    }

    /// Job-level post hook.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Completed iotdbreader job");
        Ok(())
    }
}

/// Task executor for `iotdbreader`.
#[derive(Debug, Clone)]
pub struct IotdbReaderTask {
    options: ReaderOptions,
    client: IotdbClient,
}

impl IotdbReaderTask {
    /// Creates a new [`IotdbReaderTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = ReaderOptions::from_config(&config)?;
        let client = IotdbClient::new(options.client_config.clone())?;
        Ok(Self { options, client })
    }

    /// Executes each assigned query against IoTDB REST v2 and emits records.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut total = 0usize;
        for sql in &self.options.queries {
            logger.info(LOGGER_TASK, &format!("Executing IoTDB query: {sql}"));
            let res = self.client.query(sql)?;
            let has_time = self.options.dialect == IotdbDialect::Tree && !res.timestamps.is_empty();
            let row_count = if !res.timestamps.is_empty() {
                res.timestamps.len()
            } else {
                res.values.first().map_or(0, Vec::len)
            };

            for row_idx in 0..row_count {
                let mut record = DefaultRecord::new();
                let mut cols: Vec<Column> = Vec::with_capacity(res.values.len() + 1);
                for col_vec in &res.values {
                    let v = col_vec.get(row_idx).unwrap_or(&Value::Null);
                    cols.push(json_to_column(v));
                }
                if has_time && self.options.time_column_position >= 0 {
                    let ts = res.timestamps.get(row_idx).copied();
                    let time_col = Column::from_i64(ts);
                    let pos = usize::try_from(self.options.time_column_position)
                        .unwrap_or(0)
                        .min(cols.len());
                    cols.insert(pos, time_col);
                }
                for col in cols {
                    record.add_column(col);
                }
                emitter.send(record)?;
                total += 1;
            }
        }
        logger.info(
            LOGGER_TASK,
            &format!("Finished iotdbreader task (emitted {total} records)"),
        );
        Ok(())
    }
}

fn json_to_column(val: &Value) -> Column {
    match val {
        Value::Null => Column::from_string(None::<String>),
        Value::Bool(b) => Column::from_bool(Some(*b)),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Column::from_i64(Some(i))
            } else if let Some(f) = n.as_f64() {
                Column::from_f64(Some(f))
                    .unwrap_or_else(|_| Column::from_string(Some(f.to_string())))
            } else {
                Column::from_string(Some(n.to_string()))
            }
        }
        Value::String(s) => Column::from_string(Some(s.clone())),
        other => Column::from_string(Some(other.to_string())),
    }
}
