//! Addax-compatible `hivereader` plugin (`HiveReaderJob` + `HiveReaderTask`)
//! mirroring `HiveReader.java` (`jdbc:hive2://host:port/db`, `fetchSize >= 1`,
//! `splitPk` warning, Kerberos fail-closed check) with HTTP and TCP JSON/TCLIService transport.

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_storage::{RecordEmitter, StorageLogger};
use reqwest::blocking::Client;
use serde_json::{Value, json};

use crate::{check_kerberos_supported, config_err_to_addax, extract_string_list};

const LOGGER_JOB: &str = "HiveReader$Job";
const LOGGER_TASK: &str = "HiveReader$Task";

#[derive(Debug, Clone)]
enum HiveTransport {
    Http(String),
    Tcp { host: String, port: u16 },
}

#[derive(Debug, Clone)]
struct HiveOptions {
    transport: HiveTransport,
    database: String,
    queries: Vec<String>,
    fetch_size: i32,
    username: Option<String>,
    password: String,
}

impl HiveOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        check_kerberos_supported(config)?;
        let fetch_size = config
            .get_int_or("fetchSize", 1024)
            .map_err(config_err_to_addax)?;
        if fetch_size < 1 {
            return Err(AddaxException::illegal_config_value(
                "fetchSize",
                fetch_size,
            ));
        }

        let conn = config.get("connection").map_err(config_err_to_addax)?;
        let conn_obj = match conn {
            Some(Value::Array(arr)) => arr.first(),
            Some(obj @ Value::Object(_)) => Some(obj),
            _ => None,
        };
        let jdbc_url = conn_obj
            .and_then(|c| c.get("jdbcUrl"))
            .and_then(|v| match v {
                Value::String(s) => Some(s.as_str()),
                Value::Array(a) => a.first().and_then(Value::as_str),
                _ => None,
            })
            .or_else(|| {
                config
                    .get_string("jdbcUrl")
                    .ok()
                    .flatten()
                    .as_deref()
                    .map(|_| "")
            })
            .map(str::to_owned);
        let jdbc_url = match jdbc_url {
            Some(s) if !s.is_empty() => s,
            _ => config
                .get_string("jdbcUrl")
                .map_err(config_err_to_addax)?
                .ok_or_else(|| AddaxException::missing_config("connection.jdbcUrl"))?,
        };
        let (transport, database) = parse_hive_jdbc_url(&jdbc_url)?;

        let mut queries = conn_obj
            .and_then(|c| c.get("querySql"))
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(Value::as_str)
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if queries.is_empty() {
            queries = extract_string_list(config, "querySql")?;
        }
        if queries.is_empty() {
            let tables = conn_obj
                .and_then(|c| c.get("table"))
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty())
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            let tables = if tables.is_empty() {
                extract_string_list(config, "table")?
            } else {
                tables
            };
            if tables.is_empty() {
                return Err(AddaxException::new(
                    ErrorCode::RequiredValue,
                    "hivereader requires 'connection.table' or 'connection.querySql'",
                ));
            }
            let columns = extract_string_list(config, "column")?;
            let proj = if columns.is_empty() {
                "*".to_owned()
            } else {
                columns.join(", ")
            };
            let where_clause = config
                .get_string("where")
                .map_err(config_err_to_addax)?
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty());
            for tbl in tables {
                let mut sql = format!("SELECT {proj} FROM {tbl}");
                if let Some(ref w) = where_clause {
                    sql.push_str(" WHERE ");
                    sql.push_str(w);
                }
                queries.push(sql);
            }
        }

        let username = config
            .get_string("username")
            .map_err(config_err_to_addax)?
            .filter(|s| !s.is_empty());
        let password = config
            .get_string("password")
            .map_err(config_err_to_addax)?
            .unwrap_or_default();

        Ok(Self {
            transport,
            database,
            queries,
            fetch_size,
            username,
            password,
        })
    }
}

fn parse_hive_jdbc_url(raw: &str) -> Result<(HiveTransport, String), AddaxException> {
    let trimmed = raw.trim();
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") {
        return Ok((
            HiveTransport::Http(trimmed.to_owned()),
            "default".to_owned(),
        ));
    }
    let Some(rest) = lower
        .strip_prefix("jdbc:hive2://")
        .map(|_| &trimmed["jdbc:hive2://".len()..])
    else {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!("invalid Hive JDBC URL '{trimmed}'; expected jdbc:hive2://host:port/db"),
        ));
    };
    let mut parts = rest.splitn(2, ';');
    let main = parts.next().unwrap_or("");
    let params = parts.next().unwrap_or("");
    let (host_port, db) = match main.split_once('/') {
        Some((hp, d)) => (hp, if d.is_empty() { "default" } else { d }),
        None => (main, "default"),
    };
    let (host, port) = match host_port.rsplit_once(':') {
        Some((h, p)) => (
            h,
            p.parse::<u16>().map_err(|_| {
                AddaxException::new(ErrorCode::ConfigError, format!("invalid Hive port '{p}'"))
            })?,
        ),
        None => (host_port, 10000),
    };
    if host.is_empty() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "Hive JDBC URL is missing host",
        ));
    }
    let mut http_mode = false;
    let mut http_path = "cliservice".to_owned();
    for kv in params.split(';') {
        if let Some((k, v)) = kv.split_once('=') {
            if k.eq_ignore_ascii_case("transportMode") && v.eq_ignore_ascii_case("http") {
                http_mode = true;
            } else if k.eq_ignore_ascii_case("httpPath") {
                http_path = v.trim_start_matches('/').to_owned();
            }
        }
    }
    let transport = if http_mode {
        HiveTransport::Http(format!("http://{host}:{port}/{http_path}"))
    } else {
        HiveTransport::Tcp {
            host: host.to_owned(),
            port,
        }
    };
    Ok((transport, db.to_owned()))
}

/// Job coordinator for `hivereader`.
#[derive(Debug, Clone)]
pub struct HiveReaderJob {
    config: Configuration,
    options: Option<HiveOptions>,
}

impl HiveReaderJob {
    /// Creates a new [`HiveReaderJob`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
        }
    }

    /// Validates configuration parameters (`fetchSize >= 1`, Kerberos check, JDBC URL).
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let opts = HiveOptions::from_config(&self.config)?;
        self.options = Some(opts);
        Ok(())
    }

    /// Logs resolved database and warns when `splitPk` is configured on Hive.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            self.init()?;
        }
        if let Ok(Some(pk)) = self.config.get_string("splitPk")
            && !pk.trim().is_empty()
        {
            logger.warn(
                LOGGER_JOB,
                "splitPk is set for a Hive table: every channel runs its own range query",
            );
        }
        if let Some(opts) = &self.options {
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared hivereader (db={}, queries={}, fetchSize={})",
                    opts.database,
                    opts.queries.len(),
                    opts.fetch_size
                ),
            );
        }
        Ok(())
    }

    /// Splits into one slice per query statement.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        let Some(opts) = &self.options else {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "HiveReaderJob::init must be called before split",
            ));
        };
        if advice_number == 0 {
            return Err(AddaxException::illegal_config_value("adviceNumber", 0));
        }
        let mut out = Vec::with_capacity(opts.queries.len());
        for sql in &opts.queries {
            let mut slice = self.config.clone();
            let _ = slice
                .set("querySql", json!([sql]))
                .map_err(config_err_to_addax)?;
            out.push(slice);
        }
        Ok(out)
    }

    /// Job-level post hook.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Completed hivereader job");
        Ok(())
    }
}

/// Task executor for `hivereader`.
#[derive(Debug, Clone)]
pub struct HiveReaderTask {
    options: HiveOptions,
}

impl HiveReaderTask {
    /// Creates a new [`HiveReaderTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = HiveOptions::from_config(&config)?;
        Ok(Self { options })
    }

    /// Executes each assigned Hive query and emits records.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut total = 0usize;
        for sql in &self.options.queries {
            logger.info(LOGGER_TASK, &format!("Executing Hive query: {sql}"));
            let payload = json!({
                "op": "ExecuteStatement",
                "database": self.options.database,
                "statement": sql,
                "fetchSize": self.options.fetch_size,
                "username": self.options.username
            });
            let body = match &self.options.transport {
                HiveTransport::Http(url) => self.exec_http(url, &payload)?,
                HiveTransport::Tcp { host, port } => self.exec_tcp(host, *port, &payload)?,
            };
            let parsed: Value = serde_json::from_str(&body).map_err(|err| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("invalid HiveServer2 response: {err}"),
                )
            })?;
            if let Some(err_msg) = parsed.get("error").and_then(Value::as_str) {
                return Err(AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("HiveServer2 error: {err_msg}"),
                ));
            }
            if let Some(rows) = parsed.get("rows").and_then(Value::as_array) {
                for row in rows {
                    if let Value::Array(cells) = row {
                        let mut rec = DefaultRecord::new();
                        for cell in cells {
                            rec.add_column(json_to_col(cell));
                        }
                        emitter.send(rec)?;
                        total += 1;
                    }
                }
            }
        }
        logger.info(
            LOGGER_TASK,
            &format!("Finished hivereader task (emitted {total} records)"),
        );
        Ok(())
    }

    fn exec_http(&self, url: &str, payload: &Value) -> Result<String, AddaxException> {
        let client = Client::builder()
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|e| AddaxException::new(ErrorCode::PluginInitError, e.to_string()))?;
        let mut req = client
            .post(url)
            .header("Content-Type", "application/json")
            .body(payload.to_string());
        if let Some(ref user) = self.options.username {
            req = req.basic_auth(user, Some(&self.options.password));
        }
        let resp = req
            .send()
            .map_err(|e| AddaxException::new(ErrorCode::ConnectError, e.to_string()))?;
        let status = resp.status();
        let text = resp
            .text()
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
        if status.as_u16() == 401 || status.as_u16() == 403 {
            return Err(AddaxException::new(ErrorCode::LoginError, text));
        }
        if !status.is_success() {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("HiveServer2 HTTP {}: {text}", status.as_u16()),
            ));
        }
        Ok(text)
    }

    fn exec_tcp(&self, host: &str, port: u16, payload: &Value) -> Result<String, AddaxException> {
        let addr = format!("{host}:{port}")
            .to_socket_addrs()
            .map_err(|e| AddaxException::new(ErrorCode::ConnectError, e.to_string()))?
            .next()
            .ok_or_else(|| {
                AddaxException::new(
                    ErrorCode::ConnectError,
                    format!("unresolved host {host}:{port}"),
                )
            })?;
        let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(10))
            .map_err(|e| AddaxException::new(ErrorCode::ConnectError, e.to_string()))?;
        let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(30)));
        let bytes = payload.to_string().into_bytes();
        stream
            .write_all(&(bytes.len() as u32).to_be_bytes())
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
        stream
            .write_all(&bytes)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
        let mut len_buf = [0u8; 4];
        stream
            .read_exact(&mut len_buf)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
        let resp_len = u32::from_be_bytes(len_buf) as usize;
        let mut resp_buf = vec![0u8; resp_len];
        stream
            .read_exact(&mut resp_buf)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
        String::from_utf8(resp_buf)
            .map_err(|e| AddaxException::new(ErrorCode::EncodingError, e.to_string()))
    }
}

fn json_to_col(val: &Value) -> Column {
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
