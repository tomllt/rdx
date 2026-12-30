//! Pure-Rust port of Addax `httpreader` (`HttpReader.java`, `HttpKey.java`).

use std::collections::HashSet;
use std::time::Duration;

use encoding_rs::Encoding;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::redirect::Policy;
use reqwest::{Method, Proxy};
use serde_json::{Map, Value};

use crate::traits::{RecordEmitter, base64_encode, map_config_err, resolve_encoding};

/// Configuration key constants matching `HttpKey.java`.
pub mod keys {
    /// JSONPath expression pointing to the data array/object in the response.
    pub const RESULT_KEY: &str = "resultKey";
    /// Connection container object.
    pub const CONNECTION: &str = "connection";
    /// Proxy container object under `connection`.
    pub const PROXY: &str = "proxy";
    /// Proxy host (`host:port` or `http://host:port`).
    pub const HOST: &str = "host";
    /// Proxy auth (`username:password`).
    pub const AUTH: &str = "auth";
    /// Endpoint URL.
    pub const URL: &str = "url";
    /// Basic auth username.
    pub const USERNAME: &str = "username";
    /// Basic auth password.
    pub const PASSWORD: &str = "password";
    /// Static bearer token.
    pub const TOKEN: &str = "token";
    /// Query (GET) or JSON body (POST) request parameters.
    pub const REQUEST_PARAMETERS: &str = "reqParams";
    /// Dynamic token login configuration.
    pub const AUTH_CONFIG: &str = "authConfig";
    /// Header name carrying the token (default `"Authorization"`).
    pub const TOKEN_HEADER: &str = "tokenHeader";
    /// Prefix prepended before the token value (default `"Bearer "`).
    pub const TOKEN_PREFIX: &str = "tokenPrefix";
    /// Custom HTTP request headers.
    pub const HEADERS: &str = "headers";
    /// Request/connect timeout in seconds (default `60`).
    pub const TIMEOUT_SEC: &str = "timeout";
    /// HTTP method (`"GET"` or `"POST"`, default `"GET"`).
    pub const METHOD: &str = "method";
    /// Response encoding (default `"UTF-8"`).
    pub const ENCODING: &str = "encoding";
    /// Output column list (`["*"]` or JSONPath expressions).
    pub const COLUMN: &str = "column";
    /// Enable pagination (default `false`).
    pub const IS_PAGE: &str = "isPage";
    /// Pagination parameter customization object.
    pub const PAGE_PARAMS: &str = "pageParams";
    /// Page size section key.
    pub const PAGE_SIZE: &str = "pageSize";
    /// Page index section key.
    pub const PAGE_INDEX: &str = "pageIndex";
    /// Maximum number of pages to request (`0` = unlimited).
    pub const MAX_PAGES: &str = "maxPages";
    /// Prefetch page count (`>= 1`, default `1`).
    pub const PREFETCH_PAGES: &str = "prefetchPages";
    /// Verify TLS certificates and hostnames (default `false`).
    pub const SSL_VERIFY: &str = "sslVerify";
}

const DEFAULT_PAGE_INDEX: i32 = 1;
const DEFAULT_PAGE_SIZE: i32 = 20;
const DEFAULT_TIMEOUT_SEC: i32 = 60;
const DEFAULT_TOKEN_HEADER: &str = "Authorization";
const DEFAULT_TOKEN_PREFIX: &str = "Bearer ";
const DEFAULT_METHOD: &str = "GET";
const DEFAULT_PREFETCH_PAGES: i32 = 1;
const RESTRICTED_HEADERS: [&str; 5] = ["connection", "content-length", "expect", "host", "upgrade"];

#[derive(Debug, Clone)]
struct PageConfig {
    size_key: String,
    index_key: String,
    initial_size: i32,
    initial_index: i32,
}

impl Default for PageConfig {
    fn default() -> Self {
        Self {
            size_key: keys::PAGE_SIZE.to_owned(),
            index_key: keys::PAGE_INDEX.to_owned(),
            initial_size: DEFAULT_PAGE_SIZE,
            initial_index: DEFAULT_PAGE_INDEX,
        }
    }
}

#[derive(Debug, Clone)]
struct AuthConfig {
    url: ParsedUrl,
    method: String,
    request_params: Map<String, Value>,
    headers: Vec<(String, String)>,
    result_key: String,
}

#[derive(Debug, Clone)]
struct ProxyConfig {
    url: String,
    username: Option<String>,
    password: Option<String>,
}

#[derive(Debug, Clone)]
enum ColumnExtractor {
    Literal(String),
    Path(CompiledPath),
}

impl ColumnExtractor {
    fn extract<'a>(&self, row: &'a Map<String, Value>) -> Option<&'a Value> {
        match self {
            Self::Literal(key) => row.get(key),
            Self::Path(path) => path.eval_object(row),
        }
    }
}

/// Job-level controller for `httpreader` (`HttpReader.Job`).
///
/// Matches upstream `HttpReader.java`: `init` stores the configuration without validating
/// (validation occurs in `HttpReaderTask::init`) and `split` always yields a single task.
#[derive(Debug, Clone)]
pub struct HttpReaderJob {
    config: Configuration,
}

impl HttpReaderJob {
    /// Creates a new [`HttpReaderJob`] from the plugin parameter configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self { config }
    }

    /// Initializes the job (no-op matching upstream `HttpReader.Job.init`).
    pub fn init(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Always returns a single-element slice list regardless of `advice_number`
    /// (`HttpReader.java:146-151`).
    #[must_use]
    pub fn split(&self, _advice_number: usize) -> Vec<Configuration> {
        vec![self.config.clone()]
    }

    /// Returns the job configuration.
    #[must_use]
    pub const fn config(&self) -> &Configuration {
        &self.config
    }
}

/// Task-level runner for `httpreader` (`HttpReader.Task`).
#[derive(Debug)]
pub struct HttpReaderTask {
    config: Configuration,
    base_url: Option<ParsedUrl>,
    method: String,
    result_key: String,
    result_key_path: Option<CompiledPath>,
    request_params: Map<String, Value>,
    headers: Vec<(String, String)>,
    encoding: &'static Encoding,
    timeout_sec: u64,
    basic_auth_header: Option<String>,
    token: Option<String>,
    token_header: String,
    token_prefix: String,
    proxy: Option<ProxyConfig>,
    ssl_verify: bool,
    is_page: bool,
    max_pages: i32,
    page_config: PageConfig,
    wildcard: bool,
    columns: Vec<ColumnExtractor>,
    resolved_wildcard_columns: Option<Vec<ColumnExtractor>>,
    auth_config: Option<AuthConfig>,
    client: Option<Client>,
}

impl HttpReaderTask {
    /// Creates a new [`HttpReaderTask`] from a task configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            base_url: None,
            method: DEFAULT_METHOD.to_owned(),
            result_key: String::new(),
            result_key_path: None,
            request_params: Map::new(),
            headers: Vec::new(),
            encoding: encoding_rs::UTF_8,
            timeout_sec: DEFAULT_TIMEOUT_SEC as u64,
            basic_auth_header: None,
            token: None,
            token_header: DEFAULT_TOKEN_HEADER.to_owned(),
            token_prefix: DEFAULT_TOKEN_PREFIX.to_owned(),
            proxy: None,
            ssl_verify: false,
            is_page: false,
            max_pages: 0,
            page_config: PageConfig::default(),
            wildcard: false,
            columns: Vec::new(),
            resolved_wildcard_columns: None,
            auth_config: None,
            client: None,
        }
    }

    /// Validates all parameters and builds the blocking HTTP client.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let method = self
            .config
            .get_string_or(keys::METHOD, DEFAULT_METHOD)
            .map_err(map_config_err)?
            .to_ascii_uppercase();
        if method != "GET" && method != "POST" {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!(
                    "The parameter [{}] only supports GET and POST, but got [{method}]",
                    keys::METHOD
                ),
            ));
        }
        self.method = method;

        let timeout = self
            .config
            .get_int_or(keys::TIMEOUT_SEC, DEFAULT_TIMEOUT_SEC)
            .map_err(map_config_err)?;
        if timeout <= 0 {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!(
                    "The parameter [{}] must be greater than 0",
                    keys::TIMEOUT_SEC
                ),
            ));
        }
        self.timeout_sec = timeout as u64;

        let enc_name = self
            .config
            .get_string_or(keys::ENCODING, "UTF-8")
            .map_err(map_config_err)?;
        self.encoding = resolve_encoding(&enc_name).ok_or_else(|| {
            AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!("Unsupported encoding [{enc_name}]"),
            )
        })?;

        self.result_key = self
            .config
            .get_string_or(keys::RESULT_KEY, "")
            .map_err(map_config_err)?;
        self.result_key_path = if self.result_key.is_empty() {
            None
        } else {
            Some(CompiledPath::parse(&self.result_key, keys::RESULT_KEY)?)
        };

        let url_key = format!("{}.{}", keys::CONNECTION, keys::URL);
        let raw_url = self
            .config
            .get_necessary_value_with_code(&url_key, rdx_config::ErrorCode::RequiredValue)
            .map_err(map_config_err)?;
        self.base_url = Some(ParsedUrl::parse(&raw_url, keys::URL)?);

        self.request_params = self
            .config
            .get_map(keys::REQUEST_PARAMETERS)
            .map_err(map_config_err)?
            .cloned()
            .unwrap_or_default();

        self.headers = extract_string_headers(&self.config, keys::HEADERS)?;
        validate_headers(&self.headers)?;

        self.ssl_verify = self
            .config
            .get_bool_or(keys::SSL_VERIFY, false)
            .map_err(map_config_err)?;
        self.is_page = self
            .config
            .get_bool_or(keys::IS_PAGE, false)
            .map_err(map_config_err)?;
        self.max_pages = self
            .config
            .get_int_or(keys::MAX_PAGES, 0)
            .map_err(map_config_err)?;
        let prefetch_pages = self
            .config
            .get_int_or(keys::PREFETCH_PAGES, DEFAULT_PREFETCH_PAGES)
            .map_err(map_config_err)?;
        if self.max_pages < 0 {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!("The parameter [{}] must not be negative", keys::MAX_PAGES),
            ));
        }
        if prefetch_pages < 1 {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!(
                    "The parameter [{}] must be greater than 0",
                    keys::PREFETCH_PAGES
                ),
            ));
        }

        self.page_config = resolve_page_config(&self.config, self.is_page)?;
        self.resolve_auth()?;
        self.proxy = resolve_proxy_conf(&self.config)?;
        self.resolve_columns()?;
        self.resolved_wildcard_columns = None;
        self.client = Some(self.build_http_client()?);
        Ok(())
    }

    /// Executes HTTP request(s), extracts JSON records, and emits them to `emitter`.
    pub fn start_read(&mut self, emitter: &mut impl RecordEmitter) -> Result<(), AddaxException> {
        if let Some(auth_cfg) = self.auth_config.clone() {
            self.token = Some(self.fetch_token(&auth_cfg)?);
        }

        if self.is_page {
            self.process_paged_request(emitter)
        } else {
            self.read_once(emitter)
        }
    }

    fn resolve_auth(&mut self) -> Result<(), AddaxException> {
        self.token_header = DEFAULT_TOKEN_HEADER.to_owned();
        self.token_prefix = DEFAULT_TOKEN_PREFIX.to_owned();
        self.basic_auth_header = None;
        self.token = None;
        self.auth_config = None;

        let auth_conf = self
            .config
            .get_configuration(keys::AUTH_CONFIG)
            .map_err(map_config_err)?;
        let Some(auth_conf) = auth_conf else {
            self.token = self
                .config
                .get_string(keys::TOKEN)
                .map_err(map_config_err)?;
            let username = self
                .config
                .get_string(keys::USERNAME)
                .map_err(map_config_err)?;
            let password = self
                .config
                .get_string(keys::PASSWORD)
                .map_err(map_config_err)?;
            if username.is_some() != password.is_some() {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::RequiredValue,
                    format!(
                        "The parameters [{}] and [{}] must be configured together",
                        keys::USERNAME,
                        keys::PASSWORD
                    ),
                ));
            }
            if let (Some(user), Some(pass)) = (username, password) {
                let encoded = base64_encode(format!("{user}:{pass}").as_bytes());
                self.basic_auth_header = Some(format!("Basic {encoded}"));
            }
            return Ok(());
        };

        let auth_url = auth_conf
            .get_string(keys::URL)
            .map_err(map_config_err)?
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                AddaxException::as_addax_exception(
                    ErrorCode::RequiredValue,
                    format!(
                        "The parameter [authConfig.{}] is required when authConfig is configured",
                        keys::URL
                    ),
                )
            })?;

        let auth_method = auth_conf
            .get_string_or(keys::METHOD, "POST")
            .map_err(map_config_err)?
            .to_ascii_uppercase();
        if auth_method != "GET" && auth_method != "POST" {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!(
                    "The parameter [authConfig.{}] only supports GET and POST, but got [{auth_method}]",
                    keys::METHOD
                ),
            ));
        }

        let auth_headers = extract_string_headers(&auth_conf, keys::HEADERS)?;
        validate_headers(&auth_headers)?;

        let configured_token_header = auth_conf
            .get_string_or(keys::TOKEN_HEADER, DEFAULT_TOKEN_HEADER)
            .map_err(map_config_err)?;
        if configured_token_header.trim().is_empty() {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!(
                    "The parameter [authConfig.{}] must not be blank",
                    keys::TOKEN_HEADER
                ),
            ));
        }
        if is_restricted_header(&configured_token_header) {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!(
                    "The header [{configured_token_header}] cannot be set by the http client, change [authConfig.{}]",
                    keys::TOKEN_HEADER
                ),
            ));
        }

        let token_prefix = match auth_conf.get(keys::TOKEN_PREFIX).map_err(map_config_err)? {
            None => DEFAULT_TOKEN_PREFIX.to_owned(),
            Some(Value::Null) => String::new(),
            Some(v) => value_to_header_string(v),
        };

        let auth_cfg = AuthConfig {
            url: ParsedUrl::parse(&auth_url, &format!("authConfig.{}", keys::URL))?,
            method: auth_method,
            request_params: auth_conf
                .get_map(keys::REQUEST_PARAMETERS)
                .map_err(map_config_err)?
                .cloned()
                .unwrap_or_default(),
            headers: auth_headers,
            result_key: auth_conf
                .get_string_or(keys::RESULT_KEY, "token")
                .map_err(map_config_err)?,
        };
        self.token_header = configured_token_header;
        self.token_prefix = token_prefix;
        self.auth_config = Some(auth_cfg);
        Ok(())
    }

    fn resolve_columns(&mut self) -> Result<(), AddaxException> {
        let raw_list = self
            .config
            .get_list(keys::COLUMN)
            .map_err(map_config_err)?
            .ok_or_else(|| {
                AddaxException::as_addax_exception(
                    ErrorCode::RequiredValue,
                    format!("The parameter [{}] is required", keys::COLUMN),
                )
            })?;
        if raw_list.is_empty() {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::RequiredValue,
                format!("The parameter [{}] is required", keys::COLUMN),
            ));
        }

        let mut configured = Vec::with_capacity(raw_list.len());
        for item in raw_list {
            let Some(s) = item.as_str() else {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::IllegalValue,
                    format!("The parameter [{}] must be a list of strings", keys::COLUMN),
                ));
            };
            configured.push(s.to_owned());
        }

        self.wildcard = configured.len() == 1 && configured[0] == "*";
        if self.wildcard {
            self.columns = Vec::new();
            return Ok(());
        }

        let mut resolved = Vec::with_capacity(configured.len());
        for expr in configured {
            if expr.trim().is_empty() {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::IllegalValue,
                    format!(
                        "The parameter [{}] must not contain an empty key",
                        keys::COLUMN
                    ),
                ));
            }
            let compiled = CompiledPath::parse(&expr, keys::COLUMN)?;
            resolved.push(ColumnExtractor::Path(compiled));
        }
        self.columns = resolved;
        Ok(())
    }

    fn build_http_client(&self) -> Result<Client, AddaxException> {
        let mut builder = Client::builder()
            .connect_timeout(Duration::from_secs(self.timeout_sec))
            .timeout(Duration::from_secs(self.timeout_sec))
            .redirect(Policy::none());

        if !self.ssl_verify {
            builder = builder.danger_accept_invalid_certs(true);
        }

        if let Some(proxy_cfg) = &self.proxy {
            let mut proxy = Proxy::all(&proxy_cfg.url).map_err(|e| {
                AddaxException::as_addax_exception(
                    ErrorCode::IllegalValue,
                    format!("Invalid proxy URL [{}]: {e}", proxy_cfg.url),
                )
            })?;
            if let Some(user) = &proxy_cfg.username {
                proxy = proxy.basic_auth(user, proxy_cfg.password.as_deref().unwrap_or(""));
            }
            builder = builder.proxy(proxy);
        } else {
            builder = builder.no_proxy();
        }

        builder.build().map_err(|e| {
            AddaxException::as_addax_exception(
                ErrorCode::RuntimeError,
                format!("Failed to initialize HTTP client: {e}"),
            )
        })
    }

    fn fetch_token(&self, auth_cfg: &AuthConfig) -> Result<String, AddaxException> {
        let body = self.execute_request(
            &auth_cfg.url,
            &auth_cfg.method,
            &auth_cfg.request_params,
            &auth_cfg.headers,
            false,
        )?;
        let payload = parse_json_body(
            &body,
            "The authConfig endpoint returned an empty response body",
        )?;
        let path = CompiledPath::parse(&auth_cfg.result_key, "authConfig.resultKey")?;
        let token_val = path.eval(&payload);
        match token_val.and_then(value_to_string_opt) {
            Some(s) if !s.trim().is_empty() => Ok(s),
            _ => Err(AddaxException::as_addax_exception(
                ErrorCode::RuntimeError,
                format!(
                    "Failed to fetch token from authConfig. Result key '{}' not found or empty",
                    auth_cfg.result_key
                ),
            )),
        }
    }

    fn read_once(&mut self, emitter: &mut impl RecordEmitter) -> Result<(), AddaxException> {
        let base_url = self.base_url.clone().ok_or_else(|| {
            AddaxException::as_addax_exception(
                ErrorCode::RuntimeError,
                "HttpReaderTask::init() must be called before start_read()",
            )
        })?;
        let body = self.execute_request(
            &base_url,
            &self.method,
            &self.request_params,
            &self.headers,
            true,
        )?;
        let _ = self.send_page(&body, emitter)?;
        Ok(())
    }

    fn process_paged_request(
        &mut self,
        emitter: &mut impl RecordEmitter,
    ) -> Result<(), AddaxException> {
        let base_url = self.base_url.clone().ok_or_else(|| {
            AddaxException::as_addax_exception(
                ErrorCode::RuntimeError,
                "HttpReaderTask::init() must be called before start_read()",
            )
        })?;

        let page_size = self.page_config.initial_size;
        let mut page_index = self.page_config.initial_index;
        let mut pages_fetched: i32 = 0;
        let mut previous_body: Option<String> = None;
        let mut previous_count: i32 = -1;

        loop {
            if self.max_pages > 0 && pages_fetched >= self.max_pages {
                break;
            }

            let mut params = self.request_params.clone();
            params.insert(self.page_config.size_key.clone(), Value::from(page_size));
            params.insert(self.page_config.index_key.clone(), Value::from(page_index));

            let body =
                self.execute_request(&base_url, &self.method, &params, &self.headers, true)?;
            pages_fetched += 1;

            // Duplicate-payload guard: stop if the server ignores paging params and repeats full pages.
            if previous_body.as_deref() == Some(body.as_str()) && previous_count >= page_size {
                break;
            }

            let count = self.send_page(&body, emitter)?;
            if count < page_size {
                break;
            }

            previous_body = Some(body);
            previous_count = count;
            page_index += 1;
        }

        Ok(())
    }

    fn execute_request(
        &self,
        target_url: &ParsedUrl,
        request_method: &str,
        request_params: &Map<String, Value>,
        request_headers: &[(String, String)],
        with_auth: bool,
    ) -> Result<String, AddaxException> {
        let client = self.client.as_ref().ok_or_else(|| {
            AddaxException::as_addax_exception(
                ErrorCode::RuntimeError,
                "HttpReaderTask::init() must be called before executing requests",
            )
        })?;

        let full_url = if request_method == "GET" {
            target_url.build_get_url(request_params)
        } else {
            target_url.raw().to_owned()
        };

        let mut header_map = HeaderMap::new();
        let mut has_content_type = false;
        for (name, val) in request_headers {
            if name.eq_ignore_ascii_case("content-type") {
                has_content_type = true;
            }
            let h_name = HeaderName::from_bytes(name.as_bytes()).map_err(|e| {
                AddaxException::as_addax_exception(
                    ErrorCode::IllegalValue,
                    format!("Invalid header name [{name}]: {e}"),
                )
            })?;
            let h_val = HeaderValue::from_str(val).map_err(|e| {
                AddaxException::as_addax_exception(
                    ErrorCode::IllegalValue,
                    format!("Invalid header value for [{name}]: {e}"),
                )
            })?;
            header_map.append(h_name, h_val);
        }

        if with_auth {
            if let Some(basic) = &self.basic_auth_header {
                let h_val = HeaderValue::from_str(basic).map_err(|e| {
                    AddaxException::as_addax_exception(
                        ErrorCode::IllegalValue,
                        format!("Invalid Basic auth header: {e}"),
                    )
                })?;
                header_map.insert(reqwest::header::AUTHORIZATION, h_val);
            }
            if let Some(tok) = &self.token {
                let h_name = HeaderName::from_bytes(self.token_header.as_bytes()).map_err(|e| {
                    AddaxException::as_addax_exception(
                        ErrorCode::IllegalValue,
                        format!("Invalid token header name [{}]: {e}", self.token_header),
                    )
                })?;
                let full_token = format!("{}{tok}", self.token_prefix);
                let h_val = HeaderValue::from_str(&full_token).map_err(|e| {
                    AddaxException::as_addax_exception(
                        ErrorCode::IllegalValue,
                        format!("Invalid token header value: {e}"),
                    )
                })?;
                header_map.insert(h_name, h_val);
            }
        }

        let http_method = match request_method {
            "GET" => Method::GET,
            "POST" => Method::POST,
            other => {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::IllegalValue,
                    format!("Unsupported HTTP method: {other}"),
                ));
            }
        };

        let mut req_builder = client.request(http_method, &full_url).headers(header_map);
        if request_method == "POST" {
            let body_str = if let Some(raw_body) = request_params.get("")
                && !raw_body.is_null()
            {
                value_to_header_string(raw_body).trim().to_owned()
            } else {
                serde_json::to_string(request_params).map_err(|e| {
                    AddaxException::as_addax_exception(
                        ErrorCode::RuntimeError,
                        format!("Failed to serialize POST request parameters: {e}"),
                    )
                })?
            };
            if !has_content_type {
                req_builder = req_builder.header("Content-Type", "application/json");
            }
            req_builder = req_builder.body(body_str);
        }

        let response = req_builder.send().map_err(|e| {
            AddaxException::as_addax_exception(
                ErrorCode::RuntimeError,
                format!("HTTP request to {full_url} failed: {e}"),
            )
        })?;

        let status = response.status().as_u16();
        if !(200..300).contains(&status) {
            let location = response
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .map(|loc| format!(", Location: {loc}"))
                .unwrap_or_default();
            return Err(AddaxException::as_addax_exception(
                ErrorCode::RuntimeError,
                format!("The request to {full_url} failed with status code {status}{location}"),
            ));
        }

        let bytes = response.bytes().map_err(|e| {
            AddaxException::as_addax_exception(
                ErrorCode::RuntimeError,
                format!("Failed to read HTTP response body from {full_url}: {e}"),
            )
        })?;
        let (decoded, _) = self.encoding.decode_without_bom_handling(&bytes);
        Ok(decoded.into_owned())
    }

    fn send_page(
        &mut self,
        body: &str,
        emitter: &mut impl RecordEmitter,
    ) -> Result<i32, AddaxException> {
        let parsed = parse_json_body(
            body,
            "The response body is empty, no record can be extracted",
        )?;
        let items = self.extract_array(&parsed)?;
        if items.is_empty() {
            return Ok(0);
        }

        let page_columns: Vec<ColumnExtractor> = if self.wildcard {
            self.resolve_wildcard_columns(&items)?
        } else {
            self.columns.clone()
        };

        for (idx, element) in items.iter().enumerate() {
            let Some(row) = element.as_object() else {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::RuntimeError,
                    format!(
                        "Element {idx} of the response array is [{}], but a JSON object is required",
                        describe_json_type(element)
                    ),
                ));
            };

            let mut record = DefaultRecord::new();
            for col in &page_columns {
                let val = col.extract(row);
                record.add_column(json_value_to_column(val));
            }
            emitter.send(record)?;
        }

        i32::try_from(items.len()).map_err(|_| {
            AddaxException::as_addax_exception(
                ErrorCode::RuntimeError,
                "Response array size exceeds i32::MAX",
            )
        })
    }

    fn extract_array<'a>(&self, parsed: &'a Value) -> Result<Vec<&'a Value>, AddaxException> {
        let target = match &self.result_key_path {
            None => Some(parsed),
            Some(path) => path.eval(parsed),
        };

        match target {
            Some(Value::Array(arr)) => Ok(arr.iter().collect()),
            Some(obj @ Value::Object(_)) => Ok(vec![obj]),
            None | Some(Value::Null) => Err(AddaxException::as_addax_exception(
                ErrorCode::RuntimeError,
                format!(
                    "The result key [{}] does not exist in the response",
                    self.result_key
                ),
            )),
            Some(other) => Err(AddaxException::as_addax_exception(
                ErrorCode::RuntimeError,
                format!(
                    "The result key [{}] points to [{}], but a JSON object or array is required",
                    self.result_key,
                    describe_json_type(other)
                ),
            )),
        }
    }

    fn resolve_wildcard_columns(
        &mut self,
        items: &[&Value],
    ) -> Result<Vec<ColumnExtractor>, AddaxException> {
        if let Some(existing) = &self.resolved_wildcard_columns {
            return Ok(existing.clone());
        }

        let mut ordered_keys: Vec<String> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();

        for (idx, element) in items.iter().enumerate() {
            let Some(row) = element.as_object() else {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::RuntimeError,
                    format!(
                        "The parameter [column] is [*], which requires every element of the response array to be a JSON object, but element {idx} is [{}]",
                        describe_json_type(element)
                    ),
                ));
            };
            for key in row.keys() {
                if seen.insert(key.clone()) {
                    ordered_keys.push(key.clone());
                }
            }
        }

        let resolved: Vec<ColumnExtractor> = ordered_keys
            .into_iter()
            .map(ColumnExtractor::Literal)
            .collect();
        self.resolved_wildcard_columns = Some(resolved.clone());
        Ok(resolved)
    }
}

fn parse_json_body(body: &str, empty_msg: &str) -> Result<Value, AddaxException> {
    if body.trim().is_empty() {
        return Err(AddaxException::as_addax_exception(
            ErrorCode::RuntimeError,
            empty_msg,
        ));
    }
    serde_json::from_str::<Value>(body).map_err(|e| {
        AddaxException::as_addax_exception(
            ErrorCode::RuntimeError,
            format!("Failed to parse JSON response body: {e}"),
        )
    })
}

fn json_value_to_column(value: Option<&Value>) -> Column {
    match value.and_then(value_to_string_opt) {
        Some(s) => Column::from_string(Some(s)),
        None => Column::null_string(),
    }
}

fn value_to_string_opt(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        Value::Bool(b) => Some(if *b { "true" } else { "false" }.to_owned()),
        Value::Number(n) => Some(n.to_string()),
        Value::Array(_) | Value::Object(_) => Some(value.to_string()),
    }
}

fn value_to_header_string(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        Value::Bool(b) => if *b { "true" } else { "false" }.to_owned(),
        Value::Number(n) => n.to_string(),
        Value::Array(_) | Value::Object(_) => value.to_string(),
    }
}

fn describe_json_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "Boolean",
        Value::Number(_) => "Number",
        Value::String(_) => "String",
        Value::Array(_) => "JSONArray",
        Value::Object(_) => "JSONObject",
    }
}

fn extract_string_headers(
    conf: &Configuration,
    key: &str,
) -> Result<Vec<(String, String)>, AddaxException> {
    let Some(map) = conf.get_map(key).map_err(map_config_err)? else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(map.len());
    for (k, v) in map {
        out.push((k.clone(), value_to_header_string(v)));
    }
    Ok(out)
}

fn is_restricted_header(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    RESTRICTED_HEADERS.iter().any(|&h| h == lower)
}

fn validate_headers(headers: &[(String, String)]) -> Result<(), AddaxException> {
    for (name, _) in headers {
        if is_restricted_header(name) {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!(
                    "The header [{name}] cannot be set by the http client, remove it from [{}]",
                    keys::HEADERS
                ),
            ));
        }
    }
    Ok(())
}

fn resolve_page_config(conf: &Configuration, is_page: bool) -> Result<PageConfig, AddaxException> {
    if !is_page {
        return Ok(PageConfig::default());
    }
    let Some(page_params) = conf
        .get_configuration(keys::PAGE_PARAMS)
        .map_err(map_config_err)?
    else {
        return Ok(PageConfig::default());
    };

    let page_size = page_value(&page_params, keys::PAGE_SIZE, DEFAULT_PAGE_SIZE)?;
    let page_index = page_value(&page_params, keys::PAGE_INDEX, DEFAULT_PAGE_INDEX)?;
    if page_size < 1 {
        return Err(AddaxException::as_addax_exception(
            ErrorCode::IllegalValue,
            format!(
                "The parameter [{}.{}.value] must be greater than 0",
                keys::PAGE_PARAMS,
                keys::PAGE_SIZE
            ),
        ));
    }
    if page_index < 0 {
        return Err(AddaxException::as_addax_exception(
            ErrorCode::IllegalValue,
            format!(
                "The parameter [{}.{}.value] must not be negative",
                keys::PAGE_PARAMS,
                keys::PAGE_INDEX
            ),
        ));
    }

    Ok(PageConfig {
        size_key: page_key(&page_params, keys::PAGE_SIZE, keys::PAGE_SIZE)?,
        index_key: page_key(&page_params, keys::PAGE_INDEX, keys::PAGE_INDEX)?,
        initial_size: page_size,
        initial_index: page_index,
    })
}

fn page_section(
    page_params: &Configuration,
    section: &str,
) -> Result<Option<Configuration>, AddaxException> {
    let Some(raw) = page_params.get(section).map_err(map_config_err)? else {
        return Ok(None);
    };
    if !raw.is_object() {
        return Err(AddaxException::as_addax_exception(
            ErrorCode::IllegalValue,
            format!(
                "The parameter [{}.{section}] must be an object holding [key] and [value], e.g. {{\"key\": \"{section}\", \"value\": 100}}, but got [{raw}]",
                keys::PAGE_PARAMS
            ),
        ));
    }
    Ok(Some(Configuration::from_value(raw.clone())))
}

fn page_key(
    page_params: &Configuration,
    section: &str,
    default_value: &str,
) -> Result<String, AddaxException> {
    let Some(sec) = page_section(page_params, section)? else {
        return Ok(default_value.to_owned());
    };
    let val = sec
        .get_string("key")
        .map_err(map_config_err)?
        .filter(|s| !s.trim().is_empty());
    Ok(val.unwrap_or_else(|| default_value.to_owned()))
}

fn page_value(
    page_params: &Configuration,
    section: &str,
    default_value: i32,
) -> Result<i32, AddaxException> {
    let Some(sec) = page_section(page_params, section)? else {
        return Ok(default_value);
    };
    let Some(raw) = sec.get("value").map_err(map_config_err)? else {
        return Ok(default_value);
    };
    let s = value_to_header_string(raw);
    s.trim().parse::<i32>().map_err(|_| {
        AddaxException::as_addax_exception(
            ErrorCode::IllegalValue,
            format!(
                "The parameter [{}.{section}.value] must be an integer, but got [{raw}]",
                keys::PAGE_PARAMS
            ),
        )
    })
}

fn resolve_proxy_conf(conf: &Configuration) -> Result<Option<ProxyConfig>, AddaxException> {
    let Some(conn) = conf
        .get_configuration(keys::CONNECTION)
        .map_err(map_config_err)?
    else {
        return Ok(None);
    };
    let Some(proxy_conf) = conn
        .get_configuration(keys::PROXY)
        .map_err(map_config_err)?
    else {
        return Ok(None);
    };

    let host = proxy_conf
        .get_string(keys::HOST)
        .map_err(map_config_err)?
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| {
            AddaxException::as_addax_exception(
                ErrorCode::RequiredValue,
                format!(
                    "The parameter [connection.proxy.{}] is required when proxy is configured",
                    keys::HOST
                ),
            )
        })?;

    if host.to_ascii_lowercase().starts_with("socks") {
        return Err(AddaxException::as_addax_exception(
            ErrorCode::IllegalValue,
            format!(
                "A SOCKS proxy is not supported by the http client, use an http proxy instead, but got [{host}]"
            ),
        ));
    }

    let normalized = if host.contains("://") {
        host.clone()
    } else {
        format!("http://{host}")
    };
    let parsed = ParsedUrl::parse(&normalized, &format!("connection.proxy.{}", keys::HOST))?;
    if parsed.port().is_none() {
        return Err(AddaxException::as_addax_exception(
            ErrorCode::IllegalValue,
            format!(
                "The parameter [connection.proxy.{}] must include the port, e.g. http://127.0.0.1:3128",
                keys::HOST
            ),
        ));
    }

    let (username, password) = if let Some(auth) =
        proxy_conf.get_string(keys::AUTH).map_err(map_config_err)?
    {
        let Some((user, pass)) = auth.split_once(':') else {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!(
                    "The parameter [connection.proxy.{}] must be in the form of username:password",
                    keys::AUTH
                ),
            ));
        };
        if user.is_empty() {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!(
                    "The parameter [connection.proxy.{}] must be in the form of username:password",
                    keys::AUTH
                ),
            ));
        }
        (Some(user.to_owned()), Some(pass.to_owned()))
    } else {
        (None, None)
    };

    Ok(Some(ProxyConfig {
        url: normalized,
        username,
        password,
    }))
}

// ---------------------------------------------------------------------------
// Minimal Fastjson2-compatible JSONPath evaluator
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum PathSegment {
    Key(String),
    Index(usize),
}

#[derive(Debug, Clone)]
struct CompiledPath {
    segments: Vec<PathSegment>,
}

impl CompiledPath {
    fn parse(raw: &str, key_name: &str) -> Result<Self, AddaxException> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!("Invalid JSONPath for [{key_name}]: {raw}"),
            ));
        }

        let rest = if let Some(after_dollar) = trimmed.strip_prefix('$') {
            if after_dollar.is_empty() {
                return Ok(Self {
                    segments: Vec::new(),
                });
            }
            if let Some(after_dot) = after_dollar.strip_prefix('.') {
                after_dot
            } else if after_dollar.starts_with('[') {
                after_dollar
            } else {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::IllegalValue,
                    format!("Invalid JSONPath for [{key_name}]: {raw}"),
                ));
            }
        } else {
            trimmed
        };

        let bytes = rest.as_bytes();
        let mut i = 0;
        let mut segments = Vec::new();

        while i < bytes.len() {
            if bytes[i] == b'.' {
                // Reject leading/consecutive/trailing dot.
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::IllegalValue,
                    format!("Invalid JSONPath for [{key_name}]: {raw}"),
                ));
            }

            if bytes[i] == b'[' {
                i += 1;
                if i >= bytes.len() {
                    return Err(AddaxException::as_addax_exception(
                        ErrorCode::IllegalValue,
                        format!("Invalid JSONPath for [{key_name}]: {raw}"),
                    ));
                }

                if bytes[i] == b'\'' || bytes[i] == b'"' {
                    let quote = bytes[i];
                    i += 1;
                    let start = i;
                    while i < bytes.len() && bytes[i] != quote {
                        i += 1;
                    }
                    if i >= bytes.len() || i + 1 >= bytes.len() || bytes[i + 1] != b']' {
                        return Err(AddaxException::as_addax_exception(
                            ErrorCode::IllegalValue,
                            format!("Invalid JSONPath for [{key_name}]: {raw}"),
                        ));
                    }
                    let key_str = &rest[start..i];
                    segments.push(PathSegment::Key(key_str.to_owned()));
                    i += 2; // skip quote and ']'
                } else {
                    let start = i;
                    while i < bytes.len() && bytes[i] != b']' {
                        i += 1;
                    }
                    if i >= bytes.len() {
                        return Err(AddaxException::as_addax_exception(
                            ErrorCode::IllegalValue,
                            format!("Invalid JSONPath for [{key_name}]: {raw}"),
                        ));
                    }
                    let idx_str = rest[start..i].trim();
                    let idx = idx_str.parse::<usize>().map_err(|_| {
                        AddaxException::as_addax_exception(
                            ErrorCode::IllegalValue,
                            format!("Invalid JSONPath for [{key_name}]: {raw}"),
                        )
                    })?;
                    segments.push(PathSegment::Index(idx));
                    i += 1; // skip ']'
                }

                if i < bytes.len() && bytes[i] == b'.' {
                    i += 1;
                    if i >= bytes.len() {
                        return Err(AddaxException::as_addax_exception(
                            ErrorCode::IllegalValue,
                            format!("Invalid JSONPath for [{key_name}]: {raw}"),
                        ));
                    }
                }
            } else {
                let start = i;
                while i < bytes.len() && bytes[i] != b'.' && bytes[i] != b'[' {
                    if bytes[i] == b']' {
                        return Err(AddaxException::as_addax_exception(
                            ErrorCode::IllegalValue,
                            format!("Invalid JSONPath for [{key_name}]: {raw}"),
                        ));
                    }
                    i += 1;
                }
                let key_str = &rest[start..i];
                if key_str.is_empty() {
                    return Err(AddaxException::as_addax_exception(
                        ErrorCode::IllegalValue,
                        format!("Invalid JSONPath for [{key_name}]: {raw}"),
                    ));
                }
                segments.push(PathSegment::Key(key_str.to_owned()));
                if i < bytes.len() && bytes[i] == b'.' {
                    i += 1;
                    if i >= bytes.len() {
                        return Err(AddaxException::as_addax_exception(
                            ErrorCode::IllegalValue,
                            format!("Invalid JSONPath for [{key_name}]: {raw}"),
                        ));
                    }
                }
            }
        }

        Ok(Self { segments })
    }

    fn eval<'a>(&self, root: &'a Value) -> Option<&'a Value> {
        let mut current = root;
        for seg in &self.segments {
            match seg {
                PathSegment::Key(k) => {
                    current = current.as_object()?.get(k)?;
                }
                PathSegment::Index(idx) => {
                    current = current.as_array()?.get(*idx)?;
                }
            }
        }
        Some(current)
    }

    fn eval_object<'a>(&self, obj: &'a Map<String, Value>) -> Option<&'a Value> {
        let (first, rest) = self.segments.split_first()?;
        let PathSegment::Key(first_key) = first else {
            return None;
        };
        let mut current = obj.get(first_key)?;
        for seg in rest {
            match seg {
                PathSegment::Key(k) => {
                    current = current.as_object()?.get(k)?;
                }
                PathSegment::Index(idx) => {
                    current = current.as_array()?.get(*idx)?;
                }
            }
        }
        Some(current)
    }
}

// ---------------------------------------------------------------------------
// Minimal absolute HTTP(S) URL parser & query merger
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct ParsedUrl {
    raw: String,
    scheme: String,
    authority: String,
    path: String,
    query: Option<String>,
    port: Option<u16>,
}

impl ParsedUrl {
    fn parse(value: &str, key: &str) -> Result<Self, AddaxException> {
        if value.chars().any(char::is_whitespace) {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!("The parameter [{key}] is not a valid URI: whitespace is not allowed"),
            ));
        }

        let Some((scheme, rest)) = value.split_once("://") else {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!("The parameter [{key}] must be an absolute http(s) URL, but got [{value}]"),
            ));
        };
        if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!("The parameter [{key}] must be an absolute http(s) URL, but got [{value}]"),
            ));
        }

        // Strip fragment if present.
        let without_frag = rest.split_once('#').map_or(rest, |(before, _)| before);
        let (before_query, query) = match without_frag.split_once('?') {
            Some((b, q)) => (b, Some(q.to_owned())),
            None => (without_frag, None),
        };
        let (authority, path) = match before_query.find('/') {
            Some(idx) => (&before_query[..idx], &before_query[idx..]),
            None => (before_query, ""),
        };

        let host_port = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
        let (host, port) = parse_host_port(host_port, key, value)?;
        if host.is_empty() {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!("The parameter [{key}] must be an absolute http(s) URL, but got [{value}]"),
            ));
        }

        Ok(Self {
            raw: value.to_owned(),
            scheme: scheme.to_ascii_lowercase(),
            authority: authority.to_owned(),
            path: path.to_owned(),
            query,
            port,
        })
    }

    fn raw(&self) -> &str {
        &self.raw
    }

    const fn port(&self) -> Option<u16> {
        self.port
    }

    fn build_get_url(&self, request_params: &Map<String, Value>) -> String {
        let mut pairs: Vec<String> = Vec::new();

        if let Some(existing_query) = &self.query {
            for pair in existing_query.split('&') {
                if pair.is_empty() {
                    continue;
                }
                let raw_name = pair.split_once('=').map_or(pair, |(k, _)| k);
                let decoded_name = percent_decode(raw_name);
                if decoded_name.is_empty() || request_params.contains_key(&decoded_name) {
                    continue;
                }
                pairs.push(pair.to_owned());
            }
        }

        for (k, v) in request_params {
            if k.is_empty() {
                continue;
            }
            let v_str = value_to_header_string(v);
            pairs.push(format!("{}={}", percent_encode(k), percent_encode(&v_str)));
        }

        let mut out = format!("{}://{}{}", self.scheme, self.authority, self.path);
        if !pairs.is_empty() {
            out.push('?');
            out.push_str(&pairs.join("&"));
        }
        out
    }
}

fn parse_host_port<'a>(
    host_port: &'a str,
    key: &str,
    full_url: &str,
) -> Result<(&'a str, Option<u16>), AddaxException> {
    if let Some(rest) = host_port.strip_prefix('[') {
        let Some((ipv6, after_bracket)) = rest.split_once(']') else {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!("The parameter [{key}] is not a valid URI: [{full_url}]"),
            ));
        };
        if after_bracket.is_empty() {
            return Ok((ipv6, None));
        }
        let Some(port_str) = after_bracket.strip_prefix(':') else {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!("The parameter [{key}] is not a valid URI: [{full_url}]"),
            ));
        };
        let port = port_str.parse::<u16>().map_err(|_| {
            AddaxException::as_addax_exception(
                ErrorCode::IllegalValue,
                format!("The parameter [{key}] has an invalid port in [{full_url}]"),
            )
        })?;
        return Ok((ipv6, Some(port)));
    }

    match host_port.rsplit_once(':') {
        Some((host, port_str)) => {
            let port = port_str.parse::<u16>().map_err(|_| {
                AddaxException::as_addax_exception(
                    ErrorCode::IllegalValue,
                    format!("The parameter [{key}] has an invalid port in [{full_url}]"),
                )
            })?;
            Ok((host, Some(port)))
        }
        None => Ok((host_port, None)),
    }
}

fn percent_encode(input: &str) -> String {
    use std::fmt::Write as _;

    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
        } else if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

const fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}
