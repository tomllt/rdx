//! Pure-Rust blocking HTTP REST client for Elasticsearch (7.x/8.x/9.x) and OpenSearch.

use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use rdx_config::{ConfigError, Configuration, ErrorCode as ConfigErrorCode};
use rdx_core_types::{AddaxException, ErrorCode};
use reqwest::Method;
use reqwest::blocking::{Client, Response};
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde_json::{Value, json};
use url::Url;

const DEFAULT_TIMEOUT_MS: u64 = 60_000;
const MIN_TIMEOUT_MS: u64 = 1_000;
const DEFAULT_SCHEME_PREFIX: &str = concat!("http", "://");

/// Connection and authentication parameters for [`EsClient`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EsConfig {
    /// Base HTTP(S) endpoint address (host and port with scheme).
    pub endpoint: String,
    /// Optional Basic auth username (or legacy `accessId`).
    pub username: Option<String>,
    /// Optional Basic auth password (or legacy `accessKey`).
    pub password: Option<String>,
    /// Optional Elasticsearch API key (raw `"id:api_key"` or pre-encoded Base64).
    pub api_key: Option<String>,
    /// Request/connect timeout in milliseconds.
    pub timeout_ms: u64,
}

impl EsConfig {
    /// Creates an [`EsConfig`] for `endpoint` with default 60s timeout and no credentials.
    #[must_use]
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            username: None,
            password: None,
            api_key: None,
            timeout_ms: DEFAULT_TIMEOUT_MS,
        }
    }

    /// Extracts [`EsConfig`] from an Addax plugin [`Configuration`].
    ///
    /// Supports `endpoint`, `username`/`password` (with legacy `accessId`/`accessKey` fallback),
    /// `apiKey`, and `timeout` (or `timeoutMs`).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `endpoint` is missing/blank or credentials are invalid.
    pub fn from_configuration(conf: &Configuration) -> Result<Self, AddaxException> {
        let raw_endpoint = conf
            .get_necessary_value("endpoint")
            .map_err(config_err_to_addax)?;
        let first_endpoint = raw_endpoint
            .split(',')
            .map(str::trim)
            .find(|s| !s.is_empty())
            .ok_or_else(|| {
                AddaxException::new(ErrorCode::ConfigError, "endpoint must not be empty")
            })?
            .to_owned();

        let username = non_empty(conf.get_string("username").map_err(config_err_to_addax)?)
            .or_else(|| {
                conf.get_string("accessId")
                    .ok()
                    .flatten()
                    .filter(|s| !s.is_empty())
            });
        let password = non_empty(conf.get_string("password").map_err(config_err_to_addax)?)
            .or_else(|| {
                conf.get_string("accessKey")
                    .ok()
                    .flatten()
                    .filter(|s| !s.is_empty())
            });
        let api_key = non_empty(conf.get_string("apiKey").map_err(config_err_to_addax)?);

        let timeout_ms = if let Some(ms) =
            conf.get_long("timeoutMs").map_err(config_err_to_addax)?
            && ms > 0
        {
            u64::try_from(ms).unwrap_or(DEFAULT_TIMEOUT_MS)
        } else if let Some(raw_timeout) = conf.get_long("timeout").map_err(config_err_to_addax)?
            && raw_timeout > 0
        {
            let val = u64::try_from(raw_timeout).unwrap_or(DEFAULT_TIMEOUT_MS);
            // Addax reader configures timeout in seconds (e.g. 60), writer in ms (e.g. 600000).
            if val < 1_000 {
                val.saturating_mul(1_000)
            } else {
                val
            }
        } else {
            DEFAULT_TIMEOUT_MS
        };

        Ok(Self {
            endpoint: first_endpoint,
            username,
            password,
            api_key,
            timeout_ms: timeout_ms.max(MIN_TIMEOUT_MS),
        })
    }
}

/// Blocking Elasticsearch / OpenSearch REST client backed by `reqwest` + `rustls`.
#[derive(Debug, Clone)]
pub struct EsClient {
    http: Client,
    base_url: Url,
    auth_header: Option<HeaderValue>,
}

impl EsClient {
    /// Builds a new [`EsClient`] from `config`, validating endpoint URL and auth settings.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on invalid URL, conflicting/incomplete auth, or TLS init failure.
    pub fn new(config: EsConfig) -> Result<Self, AddaxException> {
        let base_url = normalize_endpoint(&config.endpoint)?;
        let auth_header = resolve_auth_header(
            config.username.as_deref(),
            config.password.as_deref(),
            config.api_key.as_deref(),
        )?;

        let timeout = Duration::from_millis(config.timeout_ms.max(MIN_TIMEOUT_MS));
        let mut default_headers = HeaderMap::new();
        default_headers.insert(ACCEPT, HeaderValue::from_static("application/json"));

        let http = Client::builder()
            .timeout(timeout)
            .connect_timeout(timeout)
            .default_headers(default_headers)
            .build()
            .map_err(|err| {
                AddaxException::new(
                    ErrorCode::ConnectError,
                    format!("Failed to initialize Elasticsearch HTTP client: {err}"),
                )
            })?;

        Ok(Self {
            http,
            base_url,
            auth_header,
        })
    }

    /// Checks whether `index` exists via `HEAD /{index}`.
    ///
    /// Returns `Ok(true)` on `2xx`, `Ok(false)` on `404`, and fails closed on `401`/`403`/5xx/network errors.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on auth, network, or server errors.
    pub fn index_exists(&self, index: &str) -> Result<bool, AddaxException> {
        let url = self.build_url(&format!("/{}", encode_index_segment(index)), &[])?;
        let resp = self.send_request(Method::HEAD, url, None, None)?;
        let status = resp.status().as_u16();
        if (200..300).contains(&status) {
            return Ok(true);
        }
        if status == 404 {
            return Ok(false);
        }
        let body = resp.text().unwrap_or_default();
        Err(map_http_status(status, &body, "HEAD index"))
    }

    /// Creates an index via `PUT /{index}` with an optional JSON body (mappings/settings).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on auth, network, or non-2xx responses.
    pub fn create_index(&self, index: &str, body: Option<&Value>) -> Result<Value, AddaxException> {
        let url = self.build_url(&format!("/{}", encode_index_segment(index)), &[])?;
        let payload = body.map(serde_json::to_string).transpose().map_err(|err| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("Failed to serialize create_index body: {err}"),
            )
        })?;
        let resp = self.send_request(
            Method::PUT,
            url,
            payload.as_deref(),
            Some("application/json"),
        )?;
        parse_json_response(resp, "create_index")
    }

    /// Deletes an index via `DELETE /{index}`.
    ///
    /// Returns `Ok(true)` on `2xx` and `Ok(false)` when the index did not exist (`404`).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on auth, network, or other non-2xx responses.
    pub fn delete_index(&self, index: &str) -> Result<bool, AddaxException> {
        let url = self.build_url(&format!("/{}", encode_index_segment(index)), &[])?;
        let resp = self.send_request(Method::DELETE, url, None, None)?;
        let status = resp.status().as_u16();
        if (200..300).contains(&status) {
            return Ok(true);
        }
        if status == 404 {
            return Ok(false);
        }
        let body = resp.text().unwrap_or_default();
        Err(map_http_status(status, &body, "delete_index"))
    }

    /// Starts a search (optionally opening a scroll cursor) via `POST /{index}/_search`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on auth, network, non-2xx, or malformed JSON responses.
    pub fn search_scroll_init(
        &self,
        index: &str,
        body: &Value,
        scroll: Option<&str>,
    ) -> Result<Value, AddaxException> {
        let mut query = Vec::new();
        if let Some(keep_alive) = scroll.map(str::trim).filter(|s| !s.is_empty()) {
            query.push(("scroll", keep_alive));
        }
        let url = self.build_url(&format!("/{}/_search", encode_index_segment(index)), &query)?;
        let payload = serde_json::to_string(body).map_err(|err| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("Failed to serialize search query body: {err}"),
            )
        })?;
        let resp =
            self.send_request(Method::POST, url, Some(&payload), Some("application/json"))?;
        parse_json_response(resp, "search_scroll_init")
    }

    /// Fetches the next page of an active scroll cursor via `POST /_search/scroll`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on auth, network, non-2xx, or malformed JSON responses.
    pub fn search_scroll_next(
        &self,
        scroll_id: &str,
        scroll: &str,
    ) -> Result<Value, AddaxException> {
        let url = self.build_url("/_search/scroll", &[])?;
        let payload = json!({
            "scroll": scroll,
            "scroll_id": scroll_id,
        })
        .to_string();
        let resp =
            self.send_request(Method::POST, url, Some(&payload), Some("application/json"))?;
        parse_json_response(resp, "search_scroll_next")
    }

    /// Releases an active scroll cursor via `DELETE /_search/scroll`.
    ///
    /// Treats `404` as already cleared.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on auth, network, or non-2xx/non-404 responses.
    pub fn clear_scroll(&self, scroll_id: &str) -> Result<(), AddaxException> {
        if scroll_id.trim().is_empty() {
            return Ok(());
        }
        let url = self.build_url("/_search/scroll", &[])?;
        let payload = json!({
            "scroll_id": [scroll_id],
        })
        .to_string();
        let resp = self.send_request(
            Method::DELETE,
            url,
            Some(&payload),
            Some("application/json"),
        )?;
        let status = resp.status().as_u16();
        if (200..300).contains(&status) || status == 404 {
            return Ok(());
        }
        let body = resp.text().unwrap_or_default();
        Err(map_http_status(status, &body, "clear_scroll"))
    }

    /// Sends an NDJSON bulk request to `POST /{index}/_bulk` (or `POST /_bulk` when `index` is `None`).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on auth, network, non-2xx, or malformed JSON responses.
    pub fn bulk(&self, index: Option<&str>, ndjson: &str) -> Result<Value, AddaxException> {
        let path = match index.map(str::trim).filter(|s| !s.is_empty()) {
            Some(idx) => format!("/{}/_bulk", encode_index_segment(idx)),
            None => "/_bulk".to_owned(),
        };
        let url = self.build_url(&path, &[])?;
        let resp = self.send_request(
            Method::POST,
            url,
            Some(ndjson),
            Some("application/x-ndjson"),
        )?;
        parse_json_response(resp, "bulk")
    }

    fn build_url(&self, path: &str, query: &[(&str, &str)]) -> Result<Url, AddaxException> {
        let base_path = self.base_url.path().trim_end_matches('/');
        let normalized_path = if path.starts_with('/') {
            path.to_owned()
        } else {
            format!("/{path}")
        };
        let mut url = self.base_url.clone();
        url.set_path(&format!("{base_path}{normalized_path}"));
        url.set_query(None);
        if !query.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for (k, v) in query {
                pairs.append_pair(k, v);
            }
        }
        Ok(url)
    }

    fn send_request(
        &self,
        method: Method,
        url: Url,
        body: Option<&str>,
        content_type: Option<&str>,
    ) -> Result<Response, AddaxException> {
        let mut req = self.http.request(method, url);
        if let Some(ref auth) = self.auth_header {
            req = req.header(AUTHORIZATION, auth.clone());
        }
        if let Some(ct) = content_type {
            req = req.header(CONTENT_TYPE, ct);
        }
        if let Some(payload) = body {
            req = req.body(payload.to_owned());
        }
        req.send().map_err(map_reqwest_error)
    }
}

fn normalize_endpoint(raw: &str) -> Result<Url, AddaxException> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "endpoint must not be empty",
        ));
    }
    let with_scheme = if trimmed.contains("://") {
        trimmed.to_owned()
    } else {
        format!("{DEFAULT_SCHEME_PREFIX}{trimmed}")
    };
    let mut url = Url::parse(&with_scheme).map_err(|err| {
        AddaxException::new(
            ErrorCode::IllegalValue,
            format!("Invalid endpoint URL [{raw}]: {err}"),
        )
    })?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            format!("Endpoint must be an absolute http(s) URL, got [{raw}]"),
        ));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "Endpoint must not contain embedded credentials; configure username/password or apiKey instead",
        ));
    }
    let trimmed_path = url.path().trim_end_matches('/').to_owned();
    url.set_path(&trimmed_path);
    url.set_query(None);
    url.set_fragment(None);
    Ok(url)
}

fn resolve_auth_header(
    username: Option<&str>,
    password: Option<&str>,
    api_key: Option<&str>,
) -> Result<Option<HeaderValue>, AddaxException> {
    let user = username.filter(|s| !s.is_empty());
    let pass = password.filter(|s| !s.is_empty());
    let key = api_key.map(str::trim).filter(|s| !s.is_empty());

    if user.is_some() != pass.is_some() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "Both username and password must be configured together",
        ));
    }

    let has_basic = user.is_some() && pass.is_some();
    if has_basic && key.is_some() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "Configure either username/password or apiKey, not both",
        ));
    }

    if let (Some(u), Some(p)) = (user, pass) {
        let token = BASE64_STANDARD.encode(format!("{u}:{p}").as_bytes());
        let hv = HeaderValue::from_str(&format!("Basic {token}")).map_err(|err| {
            AddaxException::new(
                ErrorCode::IllegalValue,
                format!("Invalid Basic auth header: {err}"),
            )
        })?;
        return Ok(Some(hv));
    }

    if let Some(raw_key) = key {
        let encoded = if raw_key.contains(':') {
            BASE64_STANDARD.encode(raw_key.as_bytes())
        } else {
            raw_key.to_owned()
        };
        let hv = HeaderValue::from_str(&format!("ApiKey {encoded}")).map_err(|err| {
            AddaxException::new(
                ErrorCode::IllegalValue,
                format!("Invalid ApiKey auth header: {err}"),
            )
        })?;
        return Ok(Some(hv));
    }

    Ok(None)
}

fn parse_json_response(resp: Response, op: &str) -> Result<Value, AddaxException> {
    let status = resp.status().as_u16();
    let body = resp.text().map_err(map_reqwest_error)?;
    if !(200..300).contains(&status) {
        return Err(map_http_status(status, &body, op));
    }
    if body.trim().is_empty() {
        return Ok(Value::Object(serde_json::Map::new()));
    }
    serde_json::from_str(&body).map_err(|err| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("Elasticsearch {op} returned invalid JSON: {err}"),
        )
    })
}

fn map_reqwest_error(err: reqwest::Error) -> AddaxException {
    if err.is_connect() || err.is_timeout() {
        AddaxException::new(
            ErrorCode::ConnectError,
            format!("Elasticsearch connection/timeout error: {err}"),
        )
    } else {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("Elasticsearch HTTP request failed: {err}"),
        )
    }
}

fn map_http_status(status: u16, body: &str, op: &str) -> AddaxException {
    let code = if status == 401 || status == 403 {
        ErrorCode::PermissionError
    } else {
        ErrorCode::ExecuteFail
    };
    let detail = if body.trim().is_empty() {
        format!("HTTP {status}")
    } else {
        body.trim().to_owned()
    };
    AddaxException::new(
        code,
        format!("Elasticsearch {op} failed with HTTP {status}: {detail}"),
    )
}

fn encode_index_segment(index: &str) -> String {
    let mut out = String::with_capacity(index.len());
    for byte in index.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b',' | b'*' | b':') {
            out.push(char::from(byte));
        } else {
            out.push('%');
            let hi = (byte >> 4) & 0x0F;
            let lo = byte & 0x0F;
            out.push(hex_digit(hi));
            out.push(hex_digit(lo));
        }
    }
    out
}

const fn hex_digit(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        _ => (b'A' + (nibble - 10)) as char,
    }
}

fn non_empty(opt: Option<String>) -> Option<String> {
    opt.filter(|s| !s.is_empty())
}

/// Maps a [`ConfigError`] from `rdx-config` into [`AddaxException`].
#[must_use]
pub(crate) fn config_err_to_addax(err: ConfigError) -> AddaxException {
    let code = match err.code() {
        ConfigErrorCode::RequiredValue => ErrorCode::RequiredValue,
        ConfigErrorCode::IllegalValue => ErrorCode::IllegalValue,
        ConfigErrorCode::ConfigError => ErrorCode::ConfigError,
        ConfigErrorCode::PermissionError => ErrorCode::PermissionError,
        ConfigErrorCode::ConnectError => ErrorCode::ConnectError,
        ConfigErrorCode::LoginError => ErrorCode::LoginError,
        ConfigErrorCode::ConvertNotSupport => ErrorCode::ConvertNotSupport,
        ConfigErrorCode::NotSupportType => ErrorCode::NotSupportType,
        ConfigErrorCode::ConvertOverFlow => ErrorCode::ConvertOverFlow,
        ConfigErrorCode::EncodingError => ErrorCode::EncodingError,
        ConfigErrorCode::ExecuteFail => ErrorCode::ExecuteFail,
        ConfigErrorCode::IoError => ErrorCode::IoError,
        ConfigErrorCode::RuntimeError => ErrorCode::RuntimeError,
        ConfigErrorCode::ShutDownTask => ErrorCode::ShutDownTask,
        ConfigErrorCode::WaitTimeExceed => ErrorCode::WaitTimeExceed,
        ConfigErrorCode::TaskHungExpired => ErrorCode::TaskHungExpired,
        ConfigErrorCode::PluginInstallError => ErrorCode::PluginInstallError,
        ConfigErrorCode::PluginInitError => ErrorCode::PluginInitError,
        ConfigErrorCode::OverLimitError => ErrorCode::OverLimitError,
    };
    AddaxException::new(code, err.message())
}
