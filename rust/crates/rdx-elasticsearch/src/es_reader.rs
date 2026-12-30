//! Elasticsearch reader plugin ported from
//! `com.wgzhao.addax.plugin.reader.elasticsearchreader.EsReader`.

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_storage::{RecordEmitter, StorageLogger};
use serde_json::{Map, Value};

use crate::es_client::{EsClient, EsConfig, config_err_to_addax};

const JOB_LOGGER: &str = "EsReader$Job";
const TASK_LOGGER: &str = "EsReader$Task";
const DEFAULT_BATCH_SIZE: usize = 1000;

/// Job-level coordinator mirroring `EsReader.Job`.
#[derive(Debug, Clone)]
pub struct EsReaderJob {
    conf: Configuration,
    index: String,
    es_config: Option<EsConfig>,
}

impl EsReaderJob {
    /// Creates a new [`EsReaderJob`] wrapping the reader plugin parameter configuration.
    #[must_use]
    pub fn new(conf: Configuration) -> Self {
        Self {
            conf,
            index: String::new(),
            es_config: None,
        }
    }

    /// Validates `endpoint`, `index`, `column`, and authentication parameters.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing or invalid configuration values.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let es_config = EsConfig::from_configuration(&self.conf)?;
        let _ = EsClient::new(es_config.clone())?;

        let index = self
            .conf
            .get_necessary_value("index")
            .map_err(config_err_to_addax)?;
        if index.trim().is_empty() {
            return Err(AddaxException::new(
                ErrorCode::RequiredValue,
                "index must not be empty",
            ));
        }

        let columns = self
            .conf
            .get_string_list("column")
            .map_err(config_err_to_addax)?;
        if columns.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::RequiredValue,
                "column is required",
            ));
        }
        if columns.len() == 1 && columns[0] == "*" {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                "The '*' is not supported",
            ));
        }

        self.index = index;
        self.es_config = Some(es_config);
        Ok(())
    }

    /// Checks that the target index exists on the Elasticsearch cluster.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if the index does not exist (`ConfigError`) or on auth/network failure.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if let Some(doc_type) = self.conf.get_string("type").map_err(config_err_to_addax)?
            && !doc_type.trim().is_empty()
        {
            logger.warn(
                JOB_LOGGER,
                "parameter [type] is ignored because mapping types were removed in Elasticsearch 7+/OpenSearch",
            );
        }

        let es_config = match self.es_config.clone() {
            Some(cfg) => cfg,
            None => EsConfig::from_configuration(&self.conf)?,
        };
        let index = if self.index.is_empty() {
            self.conf
                .get_necessary_value("index")
                .map_err(config_err_to_addax)?
        } else {
            self.index.clone()
        };

        logger.info(JOB_LOGGER, &format!("index:[{index}]"));
        let client = EsClient::new(es_config)?;
        if !client.index_exists(&index)? {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!("index[{index}] not exist"),
            ));
        }
        Ok(())
    }

    /// Splits the job into task configurations.
    ///
    /// If `search` is configured as a JSON array of query bodies (Addax multi-query mode),
    /// produces one task configuration per query body. Otherwise produces a single task
    /// configuration carrying the configured `query` (or default match-all query).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `search` is an empty array or configuration mutation fails.
    pub fn split(&self, _advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if let Some(Value::Array(queries)) = self.conf.get("search").map_err(config_err_to_addax)? {
            if queries.is_empty() {
                return Err(AddaxException::new(
                    ErrorCode::RequiredValue,
                    "search must not be empty",
                ));
            }
            let mut slices = Vec::with_capacity(queries.len());
            for query in queries {
                let mut slice = self.conf.clone();
                slice
                    .set("search", query.clone())
                    .map_err(config_err_to_addax)?;
                slices.push(slice);
            }
            return Ok(slices);
        }
        Ok(vec![self.conf.clone()])
    }

    /// Post-job hook (no-op for `elasticsearchreader`).
    ///
    /// # Errors
    ///
    /// Always returns `Ok(())`.
    pub fn post(&mut self, _logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        Ok(())
    }
}

/// Task-level executor mirroring `EsReader.Task`.
#[derive(Debug, Clone)]
pub struct EsReaderTask {
    client: EsClient,
    index: String,
    columns: Vec<String>,
    query_body: Value,
    scroll: Option<String>,
    batch_size: usize,
}

impl EsReaderTask {
    /// Initializes an [`EsReaderTask`] from a split slice configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on invalid configuration, bad query JSON, or client init error.
    pub fn new(slice_config: Configuration) -> Result<Self, AddaxException> {
        let es_config = EsConfig::from_configuration(&slice_config)?;
        let client = EsClient::new(es_config)?;
        let index = slice_config
            .get_necessary_value("index")
            .map_err(config_err_to_addax)?;
        let columns = slice_config
            .get_string_list("column")
            .map_err(config_err_to_addax)?;
        if columns.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::RequiredValue,
                "column is required",
            ));
        }
        if columns.len() == 1 && columns[0] == "*" {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                "The '*' is not supported",
            ));
        }

        let scroll = slice_config
            .get_string("scroll")
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());

        let batch_size_i32 = slice_config
            .get_int_or("batchSize", DEFAULT_BATCH_SIZE as i32)
            .map_err(config_err_to_addax)?;
        if batch_size_i32 <= 0 {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!("batchSize must be positive, got {batch_size_i32}"),
            ));
        }
        let batch_size = usize::try_from(batch_size_i32).unwrap_or(DEFAULT_BATCH_SIZE);

        let query_body = build_search_body(&slice_config, batch_size)?;

        Ok(Self {
            client,
            index,
            columns,
            query_body,
            scroll,
            batch_size,
        })
    }

    /// Executes the search and (when `scroll` is configured) paginates through all scroll pages,
    /// emitting each hit as a [`DefaultRecord`] to `emitter` and clearing the scroll cursor on exit.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on HTTP/auth/network errors or fatal emitter failures.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut page = self.client.search_scroll_init(
            &self.index,
            &self.query_body,
            self.scroll.as_deref(),
        )?;

        let Some(ref scroll_keep_alive) = self.scroll else {
            let sent = self.transport_page(&page, emitter)?;
            logger.info(
                TASK_LOGGER,
                &format!(
                    "index[{}] read finished: {} records, no scroll was requested",
                    self.index, sent
                ),
            );
            return Ok(());
        };

        let mut scroll_id = extract_scroll_id(&page);
        let mut total_sent = 0usize;
        let mut pages = 0usize;

        let loop_result: Result<(), AddaxException> = (|| {
            loop {
                if let Some(latest_id) = extract_scroll_id(&page) {
                    scroll_id = Some(latest_id);
                }

                let hit_count = hits_slice(&page).map_or(0, Vec::len);
                if hit_count == 0 {
                    break;
                }

                pages += 1;
                total_sent += self.transport_page(&page, emitter)?;

                let Some(ref active_id) = scroll_id else {
                    break;
                };
                page = self
                    .client
                    .search_scroll_next(active_id, scroll_keep_alive)?;
            }
            Ok(())
        })();

        if let Some(ref active_id) = scroll_id
            && let Err(clear_err) = self.client.clear_scroll(active_id)
        {
            logger.warn(
                TASK_LOGGER,
                &format!("failed to clear scroll[{active_id}]: {clear_err}"),
            );
        }

        loop_result?;
        logger.info(
            TASK_LOGGER,
            &format!(
                "index[{}] read finished: {} records in {} scroll pages (batchSize={})",
                self.index, total_sent, pages, self.batch_size
            ),
        );
        Ok(())
    }

    fn transport_page(
        &self,
        page: &Value,
        emitter: &mut dyn RecordEmitter,
    ) -> Result<usize, AddaxException> {
        let Some(hits) = hits_slice(page) else {
            return Ok(0);
        };
        let mut sent = 0usize;
        for hit in hits {
            let Some(hit_obj) = hit.as_object() else {
                continue;
            };
            let source_obj = hit_obj.get("_source").and_then(Value::as_object);
            let mut record = DefaultRecord::new();
            for col_name in &self.columns {
                let col_val = extract_hit_column(hit_obj, source_obj, col_name);
                record.add_column(json_value_to_column(col_val));
            }
            emitter.send(record)?;
            sent += 1;
        }
        Ok(sent)
    }
}

fn build_search_body(conf: &Configuration, batch_size: usize) -> Result<Value, AddaxException> {
    let raw_query = match conf.get("query").map_err(config_err_to_addax)? {
        Some(v) => Some(v),
        None => conf.get("search").map_err(config_err_to_addax)?,
    };

    let mut body = match raw_query {
        None | Some(Value::Null) => Value::Object(Map::new()),
        Some(Value::String(s)) => {
            if s.trim().is_empty() {
                Value::Object(Map::new())
            } else {
                serde_json::from_str(s).map_err(|err| {
                    AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!("Invalid Elasticsearch query JSON string: {err}"),
                    )
                })?
            }
        }
        Some(other) => other.clone(),
    };

    if let Value::Object(ref mut obj) = body
        && !obj.contains_key("size")
    {
        obj.insert("size".to_owned(), Value::from(batch_size));
    }

    Ok(body)
}

fn extract_scroll_id(page: &Value) -> Option<String> {
    page.get("_scroll_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn hits_slice(page: &Value) -> Option<&Vec<Value>> {
    page.get("hits")?.get("hits")?.as_array()
}

fn extract_hit_column<'a>(
    hit_obj: &'a Map<String, Value>,
    source_obj: Option<&'a Map<String, Value>>,
    col_name: &str,
) -> Option<&'a Value> {
    match col_name {
        "_id" | "_index" | "_score" | "_type" => hit_obj.get(col_name),
        _ => {
            let source = source_obj?;
            if let Some(exact) = source.get(col_name) {
                return Some(exact);
            }
            if !col_name.contains('.') {
                return None;
            }
            let mut segments = col_name.split('.');
            let first = segments.next()?;
            let mut current = source.get(first)?;
            for seg in segments {
                current = current.as_object()?.get(seg)?;
            }
            Some(current)
        }
    }
}

fn json_value_to_column(value: Option<&Value>) -> Column {
    let Some(val) = value else {
        return Column::null_string();
    };
    match val {
        Value::Null => Column::null_string(),
        Value::Bool(b) => Column::from_bool(Some(*b)),
        Value::String(s) => Column::from_string(Some(s.clone())),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Column::from_i64(Some(i))
            } else if let Some(u) = n.as_u64() {
                match i64::try_from(u) {
                    Ok(i) => Column::from_i64(Some(i)),
                    Err(_) => Column::from_double_str(Some(u.to_string())),
                }
            } else {
                Column::from_double_str(Some(n.to_string()))
            }
        }
        Value::Array(_) | Value::Object(_) => Column::from_string(Some(val.to_string())),
    }
}
