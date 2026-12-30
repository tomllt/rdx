//! Blocking HTTP client for Google BigQuery REST API v2 over pure-Rust `rustls`.

use std::time::Duration;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use reqwest::blocking::{Client, Response};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;

use crate::{get_first_non_blank, parse_positive_u64};

/// Default Google BigQuery REST API v2 endpoint.
pub const DEFAULT_BIGQUERY_ENDPOINT: &str = "https://bigquery.googleapis.com";

/// Default HTTP request timeout in milliseconds (60 seconds).
pub const DEFAULT_TIMEOUT_MS: u64 = 60_000;

/// Connection and authentication configuration for [`BigQueryClient`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BigQueryConfig {
    /// Base BigQuery REST API endpoint (default: `"https://bigquery.googleapis.com"`).
    pub endpoint: String,
    /// Google Cloud project identifier.
    pub project: String,
    /// Optional OAuth 2.0 Bearer access token.
    pub access_token: Option<String>,
    /// HTTP request timeout in milliseconds.
    pub timeout_ms: u64,
}

impl BigQueryConfig {
    /// Creates a [`BigQueryConfig`] for `project` with default endpoint and timeout.
    #[must_use]
    pub fn new(project: impl Into<String>) -> Self {
        Self {
            endpoint: DEFAULT_BIGQUERY_ENDPOINT.to_owned(),
            project: project.into(),
            access_token: None,
            timeout_ms: DEFAULT_TIMEOUT_MS,
        }
    }

    /// Parses [`BigQueryConfig`] from an Addax plugin [`Configuration`].
    ///
    /// Supports both `project` and `projectId`, `accessToken` and `access_token`,
    /// `endpoint`, and `timeoutMs`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::RequiredValue`] when `project`/`projectId` is missing,
    /// or [`ErrorCode::ConfigError`]/[`ErrorCode::IllegalValue`] for invalid settings.
    pub fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let endpoint = get_first_non_blank(config, &["endpoint"])?
            .unwrap_or_else(|| DEFAULT_BIGQUERY_ENDPOINT.to_owned());
        let project = get_first_non_blank(config, &["project", "projectId"])?
            .ok_or_else(|| AddaxException::missing_config("project"))?;
        let access_token = get_first_non_blank(config, &["accessToken", "access_token"])?;
        let timeout_ms = parse_positive_u64(config, "timeoutMs", DEFAULT_TIMEOUT_MS)?;

        Ok(Self {
            endpoint,
            project,
            access_token,
            timeout_ms,
        })
    }
}

/// Dataset reference payload for BigQuery query requests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BigQueryDatasetReference {
    /// Project ID owning the dataset.
    #[serde(rename = "projectId")]
    pub project_id: String,
    /// Dataset ID.
    #[serde(rename = "datasetId")]
    pub dataset_id: String,
}

/// Request body for `POST /bigquery/v2/projects/{project}/queries`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BigQueryQueryRequest {
    /// SQL query string to execute.
    pub query: String,
    /// Whether to use Legacy SQL (`false` for GoogleSQL / Standard SQL).
    #[serde(rename = "useLegacySql")]
    pub use_legacy_sql: bool,
    /// Maximum number of rows to return per page.
    #[serde(rename = "maxResults", skip_serializing_if = "Option::is_none")]
    pub max_results: Option<u64>,
    /// Optional default dataset for unqualified table references.
    #[serde(rename = "defaultDataset", skip_serializing_if = "Option::is_none")]
    pub default_dataset: Option<BigQueryDatasetReference>,
    /// Optional server-side query timeout in milliseconds.
    #[serde(rename = "timeoutMs", skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

/// Job reference returned in BigQuery query responses.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct BigQueryJobReference {
    /// Project ID owning the job.
    #[serde(rename = "projectId", default)]
    pub project_id: Option<String>,
    /// Server-assigned job ID used for pagination via `get_query_results`.
    #[serde(rename = "jobId", default)]
    pub job_id: Option<String>,
    /// Geographic processing location, if specified.
    #[serde(default)]
    pub location: Option<String>,
}

/// Single field descriptor inside a BigQuery table/query schema.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct BigQueryFieldSchema {
    /// Field name.
    #[serde(default)]
    pub name: String,
    /// BigQuery type name (e.g. `"STRING"`, `"INTEGER"`, `"FLOAT64"`, `"TIMESTAMP"`).
    #[serde(rename = "type", default)]
    pub field_type: String,
    /// Field mode (`"NULLABLE"`, `"REQUIRED"`, or `"REPEATED"`).
    #[serde(default)]
    pub mode: Option<String>,
    /// Nested sub-fields for `RECORD`/`STRUCT` columns.
    #[serde(default)]
    pub fields: Vec<Self>,
}

/// Table or query result schema returned by BigQuery REST API v2.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct BigQueryTableSchema {
    /// Ordered list of column schema definitions.
    #[serde(default)]
    pub fields: Vec<BigQueryFieldSchema>,
}

/// Single cell `{ "v": ... }` in a BigQuery REST API v2 row.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct BigQueryCell {
    /// Raw JSON cell value (`null`, string, array, or object).
    #[serde(default)]
    pub v: Value,
}

/// Single row `{ "f": [ { "v": ... }, ... ] }` in a BigQuery REST API v2 response.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct BigQueryRow {
    /// Ordered list of cells matching the schema fields.
    #[serde(default)]
    pub f: Vec<BigQueryCell>,
}

/// Structured error entry returned by BigQuery REST API v2.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct BigQueryErrorProto {
    /// Short error reason code (e.g. `"invalid"`, `"stopped"`).
    #[serde(default)]
    pub reason: Option<String>,
    /// Column or field location associated with the error.
    #[serde(default)]
    pub location: Option<String>,
    /// Human-readable diagnostic message.
    #[serde(default)]
    pub message: Option<String>,
}

impl BigQueryErrorProto {
    /// Formats this error proto into a concise human-readable message.
    #[must_use]
    pub fn format_message(&self) -> String {
        let mut out = String::new();
        if let Some(reason) = self.reason.as_deref().map(str::trim)
            && !reason.is_empty()
        {
            out.push('[');
            out.push_str(reason);
            out.push_str("] ");
        }
        if let Some(location) = self.location.as_deref().map(str::trim)
            && !location.is_empty()
        {
            out.push('(');
            out.push_str(location);
            out.push_str(") ");
        }
        let msg = self
            .message
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("unknown BigQuery error");
        out.push_str(msg);
        out
    }
}

/// Response payload from `POST .../queries` and `GET .../queries/{jobId}`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct BigQueryQueryResponse {
    /// Reference to the executed query job.
    #[serde(rename = "jobReference", default)]
    pub job_reference: Option<BigQueryJobReference>,
    /// Result schema metadata.
    #[serde(default)]
    pub schema: Option<BigQueryTableSchema>,
    /// Rows returned in this page.
    #[serde(default)]
    pub rows: Vec<BigQueryRow>,
    /// Opaque pagination token for fetching the next page, if more rows remain.
    #[serde(rename = "pageToken", default)]
    pub page_token: Option<String>,
    /// Total row count as a decimal string.
    #[serde(rename = "totalRows", default)]
    pub total_rows: Option<String>,
    /// Whether the query job has finished executing.
    #[serde(rename = "jobComplete", default)]
    pub job_complete: Option<bool>,
    /// Top-level execution errors, if any.
    #[serde(default)]
    pub errors: Vec<BigQueryErrorProto>,
}

/// Single row entry in a BigQuery `tabledata.insertAll` request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BigQueryInsertRow {
    /// Optional deduplication identifier for streaming inserts.
    #[serde(rename = "insertId", skip_serializing_if = "Option::is_none")]
    pub insert_id: Option<String>,
    /// Column-name-to-JSON-value map for this row.
    pub json: serde_json::Map<String, Value>,
}

/// Request payload for `POST /bigquery/v2/projects/{project}/datasets/{dataset}/tables/{table}/insertAll`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BigQueryInsertAllRequest {
    /// Whether to insert valid rows even when other rows in the batch are invalid.
    #[serde(rename = "skipInvalidRows", skip_serializing_if = "Option::is_none")]
    pub skip_invalid_rows: Option<bool>,
    /// Whether to accept rows containing values that do not match the schema.
    #[serde(
        rename = "ignoreUnknownValues",
        skip_serializing_if = "Option::is_none"
    )]
    pub ignore_unknown_values: Option<bool>,
    /// Batch of rows to stream into BigQuery.
    pub rows: Vec<BigQueryInsertRow>,
}

/// Per-row error entry returned inside `insertErrors` of an `insertAll` response.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct BigQueryInsertError {
    /// Zero-based index of the failed row within the submitted batch.
    #[serde(default)]
    pub index: usize,
    /// List of errors explaining why the row was rejected.
    #[serde(default)]
    pub errors: Vec<BigQueryErrorProto>,
}

/// Response payload from `POST .../tables/{table}/insertAll`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct BigQueryInsertAllResponse {
    /// Per-row partial failure details; empty when all rows succeeded.
    #[serde(rename = "insertErrors", default)]
    pub insert_errors: Vec<BigQueryInsertError>,
}

/// Blocking BigQuery REST API v2 HTTP client using pure-Rust `rustls` TLS.
#[derive(Debug, Clone)]
pub struct BigQueryClient {
    config: BigQueryConfig,
    http: Client,
}

impl BigQueryClient {
    /// Creates a new [`BigQueryClient`] from [`BigQueryConfig`].
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConfigError`] if the endpoint or project is invalid,
    /// or [`ErrorCode::ConnectError`] if the underlying HTTP client cannot be built.
    pub fn new(mut config: BigQueryConfig) -> Result<Self, AddaxException> {
        config.endpoint = normalize_endpoint(&config.endpoint)?;
        config.project = config.project.trim().to_owned();
        if config.project.is_empty() {
            return Err(AddaxException::missing_config("project"));
        }
        if config.timeout_ms == 0 {
            return Err(AddaxException::illegal_config_value("timeoutMs", 0));
        }

        let http = Client::builder()
            .timeout(Duration::from_millis(config.timeout_ms))
            .build()
            .map_err(|err| {
                AddaxException::with_cause(
                    ErrorCode::ConnectError,
                    format!("Failed to initialize BigQuery HTTP client: {err}"),
                    err,
                )
            })?;

        Ok(Self { config, http })
    }

    /// Returns the normalized [`BigQueryConfig`] bound to this client.
    #[must_use]
    pub const fn config(&self) -> &BigQueryConfig {
        &self.config
    }

    /// Executes a synchronous SQL query via `POST /bigquery/v2/projects/{project}/queries`.
    ///
    /// # Errors
    ///
    /// - [`ErrorCode::PermissionError`] on HTTP `401` or `403`
    /// - [`ErrorCode::ConnectError`] on connection or timeout failures
    /// - [`ErrorCode::ExecuteFail`] on other non-2xx responses, invalid JSON, or API errors
    pub fn run_query(
        &self,
        request: &BigQueryQueryRequest,
    ) -> Result<BigQueryQueryResponse, AddaxException> {
        let url = self.build_url(&[
            "bigquery",
            "v2",
            "projects",
            &self.config.project,
            "queries",
        ])?;
        let headers = self.build_headers(true)?;
        let response = self
            .http
            .post(url)
            .headers(headers)
            .json(request)
            .send()
            .map_err(|err| {
                AddaxException::with_cause(
                    ErrorCode::ConnectError,
                    format!("BigQuery POST queries request failed: {err}"),
                    err,
                )
            })?;

        let parsed: BigQueryQueryResponse = parse_json_response(response, "run_query")?;
        check_query_errors(&parsed.errors)?;
        Ok(parsed)
    }

    /// Fetches paginated query results via
    /// `GET /bigquery/v2/projects/{project}/queries/{jobId}?pageToken=...`.
    ///
    /// # Errors
    ///
    /// - [`ErrorCode::PermissionError`] on HTTP `401` or `403`
    /// - [`ErrorCode::ConnectError`] on connection or timeout failures
    /// - [`ErrorCode::ExecuteFail`] on other non-2xx responses, invalid JSON, or API errors
    pub fn get_query_results(
        &self,
        job_id: &str,
        page_token: Option<&str>,
        max_results: Option<u64>,
    ) -> Result<BigQueryQueryResponse, AddaxException> {
        let mut url = self.build_url(&[
            "bigquery",
            "v2",
            "projects",
            &self.config.project,
            "queries",
            job_id,
        ])?;
        {
            let mut pairs = url.query_pairs_mut();
            if let Some(token) = page_token
                && !token.is_empty()
            {
                pairs.append_pair("pageToken", token);
            }
            if let Some(limit) = max_results {
                let limit_str = limit.to_string();
                pairs.append_pair("maxResults", &limit_str);
            }
        }

        let headers = self.build_headers(false)?;
        let response = self.http.get(url).headers(headers).send().map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::ConnectError,
                format!("BigQuery GET query results request failed: {err}"),
                err,
            )
        })?;

        let parsed: BigQueryQueryResponse = parse_json_response(response, "get_query_results")?;
        check_query_errors(&parsed.errors)?;
        Ok(parsed)
    }

    /// Streams a batch of rows via
    /// `POST /bigquery/v2/projects/{project}/datasets/{dataset}/tables/{table}/insertAll`.
    ///
    /// HTTP 200 responses carrying partial `insertErrors` are returned as `Ok` so the
    /// caller can route failed rows to a dirty-record collector without silent drops.
    ///
    /// # Errors
    ///
    /// - [`ErrorCode::PermissionError`] on HTTP `401` or `403`
    /// - [`ErrorCode::ConnectError`] on connection or timeout failures
    /// - [`ErrorCode::ExecuteFail`] on other non-2xx responses or invalid JSON
    pub fn insert_all(
        &self,
        dataset: &str,
        table: &str,
        request: &BigQueryInsertAllRequest,
    ) -> Result<BigQueryInsertAllResponse, AddaxException> {
        let url = self.build_url(&[
            "bigquery",
            "v2",
            "projects",
            &self.config.project,
            "datasets",
            dataset,
            "tables",
            table,
            "insertAll",
        ])?;
        let headers = self.build_headers(true)?;
        let response = self
            .http
            .post(url)
            .headers(headers)
            .json(request)
            .send()
            .map_err(|err| {
                AddaxException::with_cause(
                    ErrorCode::ConnectError,
                    format!("BigQuery POST insertAll request failed: {err}"),
                    err,
                )
            })?;

        parse_json_response(response, "insert_all")
    }

    fn build_url(&self, segments: &[&str]) -> Result<Url, AddaxException> {
        let mut url = Url::parse(&self.config.endpoint).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::ConfigError,
                format!(
                    "Invalid BigQuery endpoint '{}': {err}",
                    self.config.endpoint
                ),
                err,
            )
        })?;
        {
            let mut path = url.path_segments_mut().map_err(|()| {
                AddaxException::new(
                    ErrorCode::ConfigError,
                    format!(
                        "BigQuery endpoint '{}' cannot be a base URL",
                        self.config.endpoint
                    ),
                )
            })?;
            for seg in segments {
                path.push(seg);
            }
        }
        Ok(url)
    }

    fn build_headers(&self, include_json_content_type: bool) -> Result<HeaderMap, AddaxException> {
        let mut headers = HeaderMap::new();
        if include_json_content_type {
            headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        }
        if let Some(token) = self.config.access_token.as_deref().map(str::trim)
            && !token.is_empty()
        {
            let bearer = format!("Bearer {token}");
            let value = HeaderValue::from_str(&bearer).map_err(|err| {
                AddaxException::with_cause(
                    ErrorCode::ConfigError,
                    format!("Invalid BigQuery Bearer access token header: {err}"),
                    err,
                )
            })?;
            headers.insert(AUTHORIZATION, value);
        }
        Ok(headers)
    }
}

fn normalize_endpoint(raw: &str) -> Result<String, AddaxException> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "BigQuery endpoint must not be empty",
        ));
    }
    let parsed = Url::parse(trimmed).map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::ConfigError,
            format!("Invalid BigQuery endpoint URL '{raw}': {err}"),
            err,
        )
    })?;
    if parsed.scheme() != "http" && parsed.scheme() != "https" {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!(
                "BigQuery endpoint must use http or https scheme, got '{}'",
                parsed.scheme()
            ),
        ));
    }
    Ok(trimmed.to_owned())
}

fn parse_json_response<T: for<'de> Deserialize<'de>>(
    response: Response,
    operation: &str,
) -> Result<T, AddaxException> {
    let status = response.status();
    let body = response.text().map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::ConnectError,
            format!("Failed to read BigQuery {operation} response body: {err}"),
            err,
        )
    })?;

    if status.as_u16() == 401 || status.as_u16() == 403 {
        return Err(AddaxException::new(
            ErrorCode::PermissionError,
            format!("BigQuery {operation} permission denied (HTTP {status}): {body}"),
        ));
    }

    if !status.is_success() {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("BigQuery {operation} failed (HTTP {status}): {body}"),
        ));
    }

    serde_json::from_str(&body).map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::ExecuteFail,
            format!("Invalid BigQuery {operation} JSON response: {err}; raw body: {body}"),
            err,
        )
    })
}

fn check_query_errors(errors: &[BigQueryErrorProto]) -> Result<(), AddaxException> {
    if errors.is_empty() {
        return Ok(());
    }
    let combined = errors
        .iter()
        .map(BigQueryErrorProto::format_message)
        .collect::<Vec<_>>()
        .join("; ");
    Err(AddaxException::new(
        ErrorCode::ExecuteFail,
        format!("BigQuery query returned errors: {combined}"),
    ))
}

const B64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Encodes raw bytes using RFC 4648 standard Base64 with `=` padding.
#[must_use]
pub(crate) fn base64_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    let mut chunks = input.chunks_exact(3);
    for chunk in &mut chunks {
        let n = (u32::from(chunk[0]) << 16) | (u32::from(chunk[1]) << 8) | u32::from(chunk[2]);
        out.push(char::from(B64_ALPHABET[((n >> 18) & 0x3F) as usize]));
        out.push(char::from(B64_ALPHABET[((n >> 12) & 0x3F) as usize]));
        out.push(char::from(B64_ALPHABET[((n >> 6) & 0x3F) as usize]));
        out.push(char::from(B64_ALPHABET[(n & 0x3F) as usize]));
    }
    let rem = chunks.remainder();
    match rem {
        [b0] => {
            let n = u32::from(*b0) << 16;
            out.push(char::from(B64_ALPHABET[((n >> 18) & 0x3F) as usize]));
            out.push(char::from(B64_ALPHABET[((n >> 12) & 0x3F) as usize]));
            out.push('=');
            out.push('=');
        }
        [b0, b1] => {
            let n = (u32::from(*b0) << 16) | (u32::from(*b1) << 8);
            out.push(char::from(B64_ALPHABET[((n >> 18) & 0x3F) as usize]));
            out.push(char::from(B64_ALPHABET[((n >> 12) & 0x3F) as usize]));
            out.push(char::from(B64_ALPHABET[((n >> 6) & 0x3F) as usize]));
            out.push('=');
        }
        _ => {}
    }
    out
}

/// Decodes RFC 4648 Base64 (standard or URL-safe, with or without padding).
pub(crate) fn base64_decode(input: &str) -> Result<Vec<u8>, AddaxException> {
    let cleaned: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if cleaned.is_empty() {
        return Ok(Vec::new());
    }

    let mut vals: Vec<u8> = Vec::with_capacity(cleaned.len());
    let mut saw_padding = false;
    for b in cleaned {
        if b == b'=' {
            saw_padding = true;
            continue;
        }
        if saw_padding {
            return Err(AddaxException::new(
                ErrorCode::ConvertNotSupport,
                format!("Invalid Base64 padding in '{input}'"),
            ));
        }
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => {
                return Err(AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("Invalid Base64 character in '{input}'"),
                ));
            }
        };
        vals.push(val);
    }

    if vals.len() % 4 == 1 {
        return Err(AddaxException::new(
            ErrorCode::ConvertNotSupport,
            format!("Invalid Base64 length in '{input}'"),
        ));
    }

    let mut out = Vec::with_capacity((vals.len() * 3) / 4);
    let mut chunks = vals.chunks_exact(4);
    for c in &mut chunks {
        out.push((c[0] << 2) | (c[1] >> 4));
        out.push((c[1] << 4) | (c[2] >> 2));
        out.push((c[2] << 6) | c[3]);
    }
    match chunks.remainder() {
        [v0, v1] => {
            out.push((v0 << 2) | (v1 >> 4));
        }
        [v0, v1, v2] => {
            out.push((v0 << 2) | (v1 >> 4));
            out.push((v1 << 4) | (v2 >> 2));
        }
        _ => {}
    }
    Ok(out)
}
