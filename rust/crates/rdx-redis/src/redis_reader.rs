//! Addax-compatible `redisreader` plugin (`RedisReaderJob` + `RedisReaderTask`)
//! backed by pure-Rust RESP2 (`SCAN` + `TYPE` + type-specific read commands).

use std::collections::HashSet;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_storage::{RecordEmitter, StorageLogger};
use serde_json::{Map, Value, json};

use crate::resp::{RedisEndpoint, map_config_err, parse_endpoints, wildcard_match};

const LOGGER_JOB: &str = "RedisReader$Job";
const LOGGER_TASK: &str = "RedisReader$Task";
const DEFAULT_BATCH_SIZE: usize = 1000;
const DEFAULT_MODE: &str = "standalone";

/// Job coordinator for `redisreader`.
#[derive(Debug, Clone)]
pub struct RedisReaderJob {
    config: Configuration,
    endpoints: Vec<RedisEndpoint>,
    key_patterns: Vec<String>,
    include: Vec<String>,
    exclude: Vec<String>,
    batch_size: usize,
    mode: String,
}

impl RedisReaderJob {
    /// Creates a new `RedisReaderJob` from plugin parameter [`Configuration`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            endpoints: Vec::new(),
            key_patterns: Vec::new(),
            include: Vec::new(),
            exclude: Vec::new(),
            batch_size: DEFAULT_BATCH_SIZE,
            mode: DEFAULT_MODE.to_owned(),
        }
    }

    /// Validates connection parameters, scan patterns, filters, batch size, and mode.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        self.endpoints = parse_endpoints(&self.config)?;
        self.key_patterns = parse_key_patterns(&self.config)?;
        self.include = parse_string_or_list(&self.config, "include")?;
        self.exclude = parse_string_or_list(&self.config, "exclude")?;
        self.batch_size = parse_batch_size(&self.config)?;
        self.mode = parse_mode(&self.config)?;
        Ok(())
    }

    /// Logs resolved endpoints and scan settings before splitting.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.endpoints.is_empty() {
            self.init()?;
        }
        logger.info(
            LOGGER_JOB,
            &format!(
                "Prepared redisreader (mode={}, endpoints={}, patterns={:?}, batchSize={})",
                self.mode,
                self.endpoints.len(),
                self.key_patterns,
                self.batch_size
            ),
        );
        Ok(())
    }

    /// Splits the job into one task [`Configuration`] per resolved Redis endpoint.
    pub fn split(&self, _advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.endpoints.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "RedisReaderJob::init must be called before split",
            ));
        }

        let mut slices = Vec::with_capacity(self.endpoints.len());
        for ep in &self.endpoints {
            let mut slice = self.config.clone();
            let _ = slice
                .set("connection", Value::Null)
                .map_err(map_config_err)?;
            let _ = slice.set("uri", Value::Null).map_err(map_config_err)?;
            let _ = slice
                .set("host", Value::String(ep.host.clone()))
                .map_err(map_config_err)?;
            let _ = slice.set("port", json!(ep.port)).map_err(map_config_err)?;
            let _ = slice
                .set("dbIndex", json!(ep.db_index))
                .map_err(map_config_err)?;
            if let Some(pass) = &ep.password {
                if let Some(user) = &ep.username {
                    let _ = slice
                        .set("auth", Value::String(format!("{user}:{pass}")))
                        .map_err(map_config_err)?;
                    let _ = slice.set("password", Value::Null).map_err(map_config_err)?;
                } else {
                    let _ = slice
                        .set("password", Value::String(pass.clone()))
                        .map_err(map_config_err)?;
                }
            }
            slices.push(slice);
        }

        Ok(slices)
    }

    /// Finalization hook after all tasks finish.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Finished redisreader job");
        Ok(())
    }
}

/// Task executor for `redisreader`.
#[derive(Debug, Clone)]
pub struct RedisReaderTask {
    endpoint: RedisEndpoint,
    key_patterns: Vec<String>,
    include: Vec<String>,
    exclude: Vec<String>,
    batch_size: usize,
    mode: String,
}

impl RedisReaderTask {
    /// Builds a [`RedisReaderTask`] from a task-level [`Configuration`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let mut endpoints = parse_endpoints(&config)?;
        let endpoint = endpoints
            .drain(..)
            .next()
            .ok_or_else(|| AddaxException::missing_config("connection / uri / host"))?;
        let key_patterns = parse_key_patterns(&config)?;
        let include = parse_string_or_list(&config, "include")?;
        let exclude = parse_string_or_list(&config, "exclude")?;
        let batch_size = parse_batch_size(&config)?;
        let mode = parse_mode(&config)?;

        Ok(Self {
            endpoint,
            key_patterns,
            include,
            exclude,
            batch_size,
            mode,
        })
    }

    /// Connects to Redis, scans matching keys, reads each key according to its Redis type
    /// (`string`, `hash`, `list`, `set`, `zset`), and emits structured [`DefaultRecord`] rows
    /// with columns `[key, type, value]`.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        logger.info(
            LOGGER_TASK,
            &format!(
                "Starting redisreader task on {}:{} db={} (mode={})",
                self.endpoint.host, self.endpoint.port, self.endpoint.db_index, self.mode
            ),
        );

        let mut client = self.endpoint.connect_client()?;
        let mut seen_keys: HashSet<String> = HashSet::new();

        for pattern in &self.key_patterns {
            let mut cursor = 0u64;
            loop {
                let (next_cursor, keys) =
                    client.scan(cursor, Some(pattern.as_str()), Some(self.batch_size))?;

                for key in keys {
                    if !seen_keys.insert(key.clone()) {
                        continue;
                    }
                    if !self.matches_filters(&key) {
                        continue;
                    }

                    let key_type = client.key_type(&key)?;
                    match key_type.as_str() {
                        "none" => {}
                        "string" => {
                            if let Some(bytes) = client.get(&key)? {
                                let text = String::from_utf8_lossy(&bytes).into_owned();
                                emitter.send(build_record(&key, "string", text))?;
                            }
                        }
                        "hash" => {
                            let pairs = client.hgetall(&key)?;
                            let mut obj = Map::with_capacity(pairs.len());
                            for (field, val) in pairs {
                                obj.insert(
                                    field,
                                    Value::String(String::from_utf8_lossy(&val).into_owned()),
                                );
                            }
                            let encoded =
                                serde_json::to_string(&Value::Object(obj)).map_err(|e| {
                                    AddaxException::new(
                                        ErrorCode::RuntimeError,
                                        format!("failed to serialize Redis hash '{key}': {e}"),
                                    )
                                })?;
                            emitter.send(build_record(&key, "hash", encoded))?;
                        }
                        "list" => {
                            let items = client.lrange(&key, 0, -1)?;
                            let arr: Vec<Value> = items
                                .into_iter()
                                .map(|b| Value::String(String::from_utf8_lossy(&b).into_owned()))
                                .collect();
                            let encoded =
                                serde_json::to_string(&Value::Array(arr)).map_err(|e| {
                                    AddaxException::new(
                                        ErrorCode::RuntimeError,
                                        format!("failed to serialize Redis list '{key}': {e}"),
                                    )
                                })?;
                            emitter.send(build_record(&key, "list", encoded))?;
                        }
                        "set" => {
                            let members = client.smembers(&key)?;
                            let arr: Vec<Value> = members
                                .into_iter()
                                .map(|b| Value::String(String::from_utf8_lossy(&b).into_owned()))
                                .collect();
                            let encoded =
                                serde_json::to_string(&Value::Array(arr)).map_err(|e| {
                                    AddaxException::new(
                                        ErrorCode::RuntimeError,
                                        format!("failed to serialize Redis set '{key}': {e}"),
                                    )
                                })?;
                            emitter.send(build_record(&key, "set", encoded))?;
                        }
                        "zset" => {
                            let scored = client.zrange_withscores(&key, 0, -1)?;
                            let arr: Vec<Value> = scored
                                .into_iter()
                                .map(|(member, score)| {
                                    json!({
                                        "member": String::from_utf8_lossy(&member),
                                        "score": score
                                    })
                                })
                                .collect();
                            let encoded =
                                serde_json::to_string(&Value::Array(arr)).map_err(|e| {
                                    AddaxException::new(
                                        ErrorCode::RuntimeError,
                                        format!("failed to serialize Redis zset '{key}': {e}"),
                                    )
                                })?;
                            emitter.send(build_record(&key, "zset", encoded))?;
                        }
                        other => {
                            let msg =
                                format!("unsupported Redis key type '{other}' for key '{key}'");
                            logger.warn(LOGGER_TASK, &msg);
                            emitter.dirty(None, &msg);
                        }
                    }
                }

                cursor = next_cursor;
                if cursor == 0 {
                    break;
                }
            }
        }

        logger.info(
            LOGGER_TASK,
            &format!(
                "Finished redisreader task (scanned {} keys)",
                seen_keys.len()
            ),
        );
        Ok(())
    }

    fn matches_filters(&self, key: &str) -> bool {
        if self.exclude.iter().any(|pat| key_matches_pattern(pat, key)) {
            return false;
        }
        if !self.include.is_empty() {
            return self.include.iter().any(|pat| key_matches_pattern(pat, key));
        }
        true
    }
}

fn build_record(key: &str, key_type: &str, value: String) -> DefaultRecord {
    let mut record = DefaultRecord::new();
    record.add_column(Column::from_string(Some(key)));
    record.add_column(Column::from_string(Some(key_type)));
    record.add_column(Column::from_string(Some(value)));
    record
}

fn key_matches_pattern(pattern: &str, key: &str) -> bool {
    if pattern.contains('*') || pattern.contains('?') {
        wildcard_match(pattern, key)
    } else {
        key.contains(pattern)
    }
}

fn parse_key_patterns(cfg: &Configuration) -> Result<Vec<String>, AddaxException> {
    let patterns = parse_string_or_list(cfg, "keys")?;
    if patterns.is_empty() {
        Ok(vec!["*".to_owned()])
    } else {
        Ok(patterns)
    }
}

fn parse_string_or_list(cfg: &Configuration, key: &str) -> Result<Vec<String>, AddaxException> {
    let Some(val) = cfg.get(key).map_err(map_config_err)? else {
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
                let Some(s) = item.as_str() else {
                    return Err(AddaxException::new(
                        ErrorCode::ConfigError,
                        format!("'{key}' array elements must be strings"),
                    ));
                };
                if !s.trim().is_empty() {
                    out.push(s.to_owned());
                }
            }
            Ok(out)
        }
        _ => Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!("'{key}' must be a string or array of strings"),
        )),
    }
}

fn parse_batch_size(cfg: &Configuration) -> Result<usize, AddaxException> {
    let raw = cfg
        .get_int_or("batchSize", DEFAULT_BATCH_SIZE as i32)
        .map_err(map_config_err)?;
    if raw <= 0 {
        return Err(AddaxException::illegal_config_value("batchSize", raw));
    }
    usize::try_from(raw).map_err(|_| AddaxException::illegal_config_value("batchSize", raw))
}

fn parse_mode(cfg: &Configuration) -> Result<String, AddaxException> {
    let mode = cfg
        .get_string_or("mode", DEFAULT_MODE)
        .map_err(map_config_err)?;
    let lower = mode.trim().to_ascii_lowercase();
    match lower.as_str() {
        "standalone" | "cluster" | "sentinel" => Ok(lower),
        _ => Err(AddaxException::illegal_config_value("mode", mode)),
    }
}
