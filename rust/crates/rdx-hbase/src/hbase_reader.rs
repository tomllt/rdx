//! Addax-compatible `hbase20xreader` plugin (`Hbase20xReaderJob` + `Hbase20xReaderTask`)
//! backed by pure-Rust HBase Stargate REST API.

use std::collections::HashMap;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_storage::{RecordEmitter, StorageLogger, split_configs};
use serde_json::Value;

use crate::config_err_to_addax;
use crate::stargate::{StargateClient, StargateRow};

const LOGGER_JOB: &str = "Hbase20xReader$Job";
const LOGGER_TASK: &str = "Hbase20xReader$Task";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScanMode {
    Normal,
    MultiVersionFixedColumn,
    MultiVersionDynamicColumn,
}

impl ScanMode {
    fn parse(raw: Option<&str>) -> Result<Self, AddaxException> {
        let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(Self::Normal);
        };
        match s.to_ascii_lowercase().as_str() {
            "normal" => Ok(Self::Normal),
            "multiversionfixedcolumn" => Ok(Self::MultiVersionFixedColumn),
            "multiversiondynamiccolumn" => Ok(Self::MultiVersionDynamicColumn),
            other => Err(AddaxException::illegal_config_value("mode", other)),
        }
    }
}

#[derive(Debug, Clone)]
struct ColumnSpec {
    name: Option<String>,
    constant: Option<String>,
    col_type: String,
}

#[derive(Debug, Clone)]
struct ReaderOptions {
    endpoint: String,
    table: String,
    mode: ScanMode,
    columns: Vec<ColumnSpec>,
    start_row: Option<Vec<u8>>,
    end_row: Option<Vec<u8>>,
    max_version: Option<i32>,
    scan_batch_size: i32,
}

impl ReaderOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let endpoint = resolve_stargate_endpoint(config)?;
        let table = config
            .get_string("table")
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AddaxException::missing_config("table"))?;
        let raw_mode = config.get_string("mode").map_err(config_err_to_addax)?;
        let mode = ScanMode::parse(raw_mode.as_deref())?;
        let columns = parse_columns(config, mode)?;
        let is_binary_rk = config
            .get_bool_or("range.isBinaryRowkey", false)
            .map_err(config_err_to_addax)?;
        let start_row = config
            .get_string("range.startRowkey")
            .map_err(config_err_to_addax)?
            .filter(|s| !s.is_empty())
            .map(|s| decode_rowkey(&s, is_binary_rk))
            .transpose()?;
        let end_row = config
            .get_string("range.endRowkey")
            .map_err(config_err_to_addax)?
            .filter(|s| !s.is_empty())
            .map(|s| decode_rowkey(&s, is_binary_rk))
            .transpose()?;
        let max_version = config.get_int("maxVersion").map_err(config_err_to_addax)?;
        let scan_batch_size = config
            .get_int_or("scanBatchSize", 256)
            .map_err(config_err_to_addax)?;
        Ok(Self {
            endpoint,
            table,
            mode,
            columns,
            start_row,
            end_row,
            max_version,
            scan_batch_size,
        })
    }
}

fn resolve_stargate_endpoint(config: &Configuration) -> Result<String, AddaxException> {
    for key in [
        "endpoint",
        "hbaseConfig.hbase.rest.endpoint",
        "hbaseConfig.rest.url",
    ] {
        if let Some(ep) = config
            .get_string(key)
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
        {
            return Ok(ep);
        }
    }
    Err(AddaxException::new(
        ErrorCode::RequiredValue,
        "hbase20xreader requires 'endpoint' or 'hbaseConfig.hbase.rest.endpoint'",
    ))
}

fn parse_columns(
    config: &Configuration,
    mode: ScanMode,
) -> Result<Vec<ColumnSpec>, AddaxException> {
    if mode == ScanMode::MultiVersionDynamicColumn {
        return Ok(Vec::new());
    }
    let Some(raw) = config.get("column").map_err(config_err_to_addax)? else {
        return Err(AddaxException::missing_config("column"));
    };
    let Value::Array(arr) = raw else {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "hbase20xreader 'column' must be an array",
        ));
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        if let Value::Object(map) = item {
            let name = map.get("name").and_then(Value::as_str).map(str::to_owned);
            let constant = map.get("value").and_then(|v| {
                if v.is_null() {
                    None
                } else {
                    Some(v.as_str().map_or_else(|| v.to_string(), str::to_owned))
                }
            });
            let col_type = map
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("string")
                .to_ascii_lowercase();
            out.push(ColumnSpec {
                name,
                constant,
                col_type,
            });
        }
    }
    if out.is_empty() {
        return Err(AddaxException::missing_config("column"));
    }
    Ok(out)
}

fn decode_rowkey(raw: &str, is_binary: bool) -> Result<Vec<u8>, AddaxException> {
    if !is_binary {
        return Ok(raw.as_bytes().to_vec());
    }
    let clean = raw.trim().strip_prefix("0x").unwrap_or(raw.trim());
    if !clean.len().is_multiple_of(2) {
        return Err(AddaxException::illegal_config_value("rowkey", raw));
    }
    let mut out = Vec::with_capacity(clean.len() / 2);
    for i in (0..clean.len()).step_by(2) {
        let b = u8::from_str_radix(&clean[i..i + 2], 16)
            .map_err(|_| AddaxException::illegal_config_value("rowkey", raw))?;
        out.push(b);
    }
    Ok(out)
}

/// Job coordinator for `hbase20xreader`.
#[derive(Debug, Clone)]
pub struct Hbase20xReaderJob {
    config: Configuration,
    options: Option<ReaderOptions>,
}

impl Hbase20xReaderJob {
    /// Creates a new [`Hbase20xReaderJob`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
        }
    }

    /// Validates configuration parameters.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let opts = ReaderOptions::from_config(&self.config)?;
        self.options = Some(opts);
        Ok(())
    }

    /// Logs resolved table and mode.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            self.init()?;
        }
        if let Some(opts) = &self.options {
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared hbase20xreader (table={}, mode={:?})",
                    opts.table, opts.mode
                ),
            );
        }
        Ok(())
    }

    /// Splits into `advice_number` task slices.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.options.is_none() {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "Hbase20xReaderJob::init must be called before split",
            ));
        }
        Ok(split_configs(&self.config, advice_number.max(1)))
    }

    /// Job-level post hook.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Completed hbase20xreader job");
        Ok(())
    }
}

/// Task executor for `hbase20xreader`.
#[derive(Debug, Clone)]
pub struct Hbase20xReaderTask {
    options: ReaderOptions,
    client: StargateClient,
}

impl Hbase20xReaderTask {
    /// Creates a new [`Hbase20xReaderTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = ReaderOptions::from_config(&config)?;
        let client = StargateClient::new(&options.endpoint)?;
        Ok(Self { options, client })
    }

    /// Scans HBase via Stargate REST API and emits records.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let scanner_url = self.client.create_scanner(
            &self.options.table,
            self.options.start_row.as_deref(),
            self.options.end_row.as_deref(),
            self.options.scan_batch_size,
            self.options.max_version,
        )?;
        let mut emitted = 0usize;
        let result = (|| {
            loop {
                let rows = self.client.next_batch(&scanner_url)?;
                if rows.is_empty() {
                    break;
                }
                for row in rows {
                    for rec in row_to_records(&row, &self.options) {
                        emitter.send(rec)?;
                        emitted += 1;
                    }
                }
            }
            Ok(())
        })();
        self.client.delete_scanner(&scanner_url);
        result?;
        logger.info(
            LOGGER_TASK,
            &format!("Finished hbase20xreader task (emitted {emitted} records)"),
        );
        Ok(())
    }
}

fn row_to_records(row: &StargateRow, opts: &ReaderOptions) -> Vec<DefaultRecord> {
    match opts.mode {
        ScanMode::Normal => {
            let mut latest: HashMap<&str, &[u8]> = HashMap::new();
            for c in &row.cells {
                latest.entry(c.column.as_str()).or_insert(&c.value);
            }
            let mut rec = DefaultRecord::new();
            for spec in &opts.columns {
                if let Some(ref const_val) = spec.constant {
                    rec.add_column(convert_bytes(Some(const_val.as_bytes()), &spec.col_type));
                } else if let Some(ref name) = spec.name {
                    if name.eq_ignore_ascii_case("rowkey") {
                        rec.add_column(convert_bytes(Some(&row.key), &spec.col_type));
                    } else {
                        rec.add_column(convert_bytes(
                            latest.get(name.as_str()).copied(),
                            &spec.col_type,
                        ));
                    }
                } else {
                    rec.add_column(Column::from_string(None::<String>));
                }
            }
            vec![rec]
        }
        ScanMode::MultiVersionFixedColumn => {
            let mut out = Vec::new();
            for cell in &row.cells {
                if opts
                    .columns
                    .iter()
                    .any(|s| s.name.as_deref() == Some(cell.column.as_str()))
                {
                    let mut rec = DefaultRecord::new();
                    rec.add_column(Column::from_string(Some(
                        String::from_utf8_lossy(&row.key).into_owned(),
                    )));
                    rec.add_column(Column::from_string(Some(cell.column.clone())));
                    rec.add_column(Column::from_i64(cell.timestamp));
                    rec.add_column(Column::from_string(Some(
                        String::from_utf8_lossy(&cell.value).into_owned(),
                    )));
                    out.push(rec);
                }
            }
            out
        }
        ScanMode::MultiVersionDynamicColumn => row
            .cells
            .iter()
            .map(|cell| {
                let mut rec = DefaultRecord::new();
                rec.add_column(Column::from_string(Some(
                    String::from_utf8_lossy(&row.key).into_owned(),
                )));
                rec.add_column(Column::from_string(Some(cell.column.clone())));
                rec.add_column(Column::from_i64(cell.timestamp));
                rec.add_column(Column::from_string(Some(
                    String::from_utf8_lossy(&cell.value).into_owned(),
                )));
                rec
            })
            .collect(),
    }
}

fn convert_bytes(data: Option<&[u8]>, col_type: &str) -> Column {
    let Some(bytes) = data else {
        return Column::from_string(None::<String>);
    };
    let text = String::from_utf8_lossy(bytes).into_owned();
    match col_type {
        "long" | "int" | "bigint" | "integer" => text.parse::<i64>().map_or_else(
            |_| Column::from_string(Some(text)),
            |v| Column::from_i64(Some(v)),
        ),
        "double" | "float" => text
            .parse::<f64>()
            .ok()
            .and_then(|v| Column::from_f64(Some(v)).ok())
            .unwrap_or_else(|| Column::from_string(Some(text))),
        "bool" | "boolean" => match text.to_ascii_lowercase().as_str() {
            "true" | "1" => Column::from_bool(Some(true)),
            "false" | "0" => Column::from_bool(Some(false)),
            _ => Column::from_string(Some(text)),
        },
        "bytes" | "binary" => Column::from_bytes(Some(bytes.to_vec())),
        _ => Column::from_string(Some(text)),
    }
}
