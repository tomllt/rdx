//! Lightweight blocking S3/MinIO HTTP client built on `reqwest` + `sigv4`.

use chrono::Utc;
use rdx_config::{ConfigError, Configuration, ErrorCode as ConfigErrorCode};
use rdx_core_types::{AddaxException, ErrorCode};
use reqwest::StatusCode;
use reqwest::blocking::{Client, RequestBuilder};
use url::Url;

use crate::sigv4::{SignParams, build_canonical_query_string, sign_request, uri_encode};

const DEFAULT_SCHEME: &str = "https";
const DEFAULT_AWS_S3_SUFFIX: &str = "amazonaws.com";

/// Parameter key for S3 region (`S3Key.REGION`).
pub const KEY_REGION: &str = "region";
/// Parameter key for S3 custom endpoint (`S3Key.ENDPOINT`).
pub const KEY_ENDPOINT: &str = "endpoint";
/// Parameter key for S3 access key ID (`S3Key.ACCESS_ID`).
pub const KEY_ACCESS_ID: &str = "accessId";
/// Parameter key for S3 secret access key (`S3Key.ACCESS_KEY`).
pub const KEY_ACCESS_KEY: &str = "accessKey";
/// Parameter key for optional STS session token.
pub const KEY_SESSION_TOKEN: &str = "sessionToken";
/// Parameter key for S3 bucket name (`S3Key.BUCKET`).
pub const KEY_BUCKET: &str = "bucket";
/// Parameter key for S3 object key or prefix (`S3Key.OBJECT`).
pub const KEY_OBJECT: &str = "object";
/// Parameter key for path-style access toggle (`S3Key.PATH_STYLE_ACCESS_ENABLED`).
pub const KEY_PATH_STYLE: &str = "pathStyleAccessEnabled";

/// Connection and credential configuration for [`S3Client`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Config {
    /// Custom S3/MinIO endpoint URL; defaults to the regional AWS S3 endpoint when `None`.
    pub endpoint: Option<String>,
    /// AWS region (e.g. `us-east-1`).
    pub region: String,
    /// Target S3 bucket name.
    pub bucket: String,
    /// Access key ID (`accessId`).
    pub access_id: String,
    /// Secret access key (`accessKey`).
    pub access_key: String,
    /// Optional STS session token (`sessionToken`).
    pub session_token: Option<String>,
    /// Whether to use path-style URLs (`/<bucket>/<key>`) instead of virtual-hosted URLs.
    pub path_style: bool,
}

impl S3Config {
    /// Parses [`S3Config`] from an Addax plugin [`Configuration`].
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] with [`ErrorCode::RequiredValue`] when `region`,
    /// `accessId`, `accessKey`, or `bucket` is missing.
    pub fn from_configuration(conf: &Configuration) -> Result<Self, AddaxException> {
        let region = conf
            .get_necessary_value(KEY_REGION)
            .map_err(config_err_to_addax)?;
        let access_id = conf
            .get_necessary_value(KEY_ACCESS_ID)
            .map_err(config_err_to_addax)?;
        let access_key = conf
            .get_necessary_value(KEY_ACCESS_KEY)
            .map_err(config_err_to_addax)?;
        let bucket = conf
            .get_necessary_value(KEY_BUCKET)
            .map_err(config_err_to_addax)?;
        let endpoint = conf
            .get_string(KEY_ENDPOINT)
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let session_token = conf
            .get_string(KEY_SESSION_TOKEN)
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        // Default to path-style when a custom endpoint (e.g. MinIO/LocalStack) is configured.
        let default_path_style = endpoint.is_some();
        let path_style = conf
            .get_bool_or(KEY_PATH_STYLE, default_path_style)
            .map_err(config_err_to_addax)?;

        Ok(Self {
            endpoint,
            region: region.trim().to_owned(),
            bucket: bucket.trim().to_owned(),
            access_id: access_id.trim().to_owned(),
            access_key: access_key.trim().to_owned(),
            session_token,
            path_style,
        })
    }

    /// Resolves the base endpoint [`Url`].
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] with [`ErrorCode::ConfigError`] if the endpoint URL is invalid.
    pub fn resolved_endpoint(&self) -> Result<Url, AddaxException> {
        let raw = match &self.endpoint {
            Some(ep) => {
                if ep.contains("://") {
                    ep.clone()
                } else {
                    format!("{DEFAULT_SCHEME}://{ep}")
                }
            }
            None => format!(
                "{DEFAULT_SCHEME}://s3.{}.{DEFAULT_AWS_S3_SUFFIX}",
                self.region
            ),
        };
        Url::parse(&raw).map_err(|err| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("Invalid S3 endpoint URL '{raw}': {err}"),
            )
        })
    }
}

/// Parsed page returned by S3 `ListObjectsV2`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListObjectsPage {
    /// Object keys returned on this page (XML entities unescaped).
    pub keys: Vec<String>,
    /// Whether more pages remain (`<IsTruncated>true</IsTruncated>`).
    pub is_truncated: bool,
    /// Continuation token for fetching the next page (`<NextContinuationToken>`).
    pub next_continuation_token: Option<String>,
}

/// Lightweight pure-Rust XML parser for S3 `ListObjectsV2` responses.
#[must_use]
pub fn parse_list_objects_v2_xml(xml: &str) -> ListObjectsPage {
    let keys = extract_all_tag_values(xml, "Key")
        .into_iter()
        .map(|raw| unescape_xml_entities(&raw))
        .collect();

    let is_truncated = extract_first_tag_value(xml, "IsTruncated")
        .is_some_and(|val| val.trim().eq_ignore_ascii_case("true"));

    let next_continuation_token = extract_first_tag_value(xml, "NextContinuationToken")
        .map(|raw| unescape_xml_entities(raw.trim()))
        .filter(|s| !s.is_empty());

    ListObjectsPage {
        keys,
        is_truncated,
        next_continuation_token,
    }
}

/// Unescapes standard XML character entities (`&amp;`, `&lt;`, `&gt;`, `&quot;`, `&apos;`)
/// and numeric character references (`&#...;` / `&#x...;`).
#[must_use]
pub fn unescape_xml_entities(input: &str) -> String {
    if !input.contains('&') {
        return input.to_owned();
    }
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(amp_idx) = rest.find('&') {
        out.push_str(&rest[..amp_idx]);
        let after_amp = &rest[amp_idx + 1..];
        if let Some(semi_idx) = after_amp.find(';') {
            let entity = &after_amp[..semi_idx];
            match entity {
                "amp" => out.push('&'),
                "lt" => out.push('<'),
                "gt" => out.push('>'),
                "quot" => out.push('"'),
                "apos" => out.push('\''),
                _ if entity.starts_with("#x") || entity.starts_with("#X") => {
                    let decoded = u32::from_str_radix(&entity[2..], 16)
                        .ok()
                        .and_then(char::from_u32);
                    if let Some(ch) = decoded {
                        out.push(ch);
                    } else {
                        out.push('&');
                        out.push_str(entity);
                        out.push(';');
                    }
                }
                _ if entity.starts_with('#') => {
                    let decoded = entity[1..].parse::<u32>().ok().and_then(char::from_u32);
                    if let Some(ch) = decoded {
                        out.push(ch);
                    } else {
                        out.push('&');
                        out.push_str(entity);
                        out.push(';');
                    }
                }
                _ => {
                    out.push('&');
                    out.push_str(entity);
                    out.push(';');
                }
            }
            rest = &after_amp[semi_idx + 1..];
        } else {
            out.push_str(&rest[amp_idx..]);
            break;
        }
    }
    out.push_str(rest);
    out
}

fn extract_first_tag_value(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(xml[start..end].to_owned())
}

fn extract_all_tag_values(xml: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut results = Vec::new();
    let mut cursor = xml;
    while let Some(open_idx) = cursor.find(&open) {
        let after_open = &cursor[open_idx + open.len()..];
        let Some(close_idx) = after_open.find(&close) else {
            break;
        };
        results.push(after_open[..close_idx].to_owned());
        cursor = &after_open[close_idx + close.len()..];
    }
    results
}

/// Pure-Rust blocking S3/MinIO client signed with AWS Signature Version 4.
#[derive(Debug, Clone)]
pub struct S3Client {
    config: S3Config,
    http: Client,
    base_url: Url,
}

impl S3Client {
    /// Creates a new [`S3Client`] from [`S3Config`].
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if the endpoint URL or underlying HTTP client cannot be built.
    pub fn new(config: S3Config) -> Result<Self, AddaxException> {
        let base_url = config.resolved_endpoint()?;
        let http = Client::builder().no_proxy().build().map_err(|err| {
            AddaxException::new(
                ErrorCode::ConnectError,
                format!("Failed to build S3 HTTP client: {err}"),
            )
        })?;
        Ok(Self {
            config,
            http,
            base_url,
        })
    }

    /// Returns a reference to the client's [`S3Config`].
    #[must_use]
    pub const fn config(&self) -> &S3Config {
        &self.config
    }

    /// Lists all object keys in the configured bucket matching `prefix` using `ListObjectsV2`,
    /// automatically walking every continuation page.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on authentication, network, or S3 HTTP errors.
    pub fn list_objects_v2(&self, prefix: &str) -> Result<Vec<String>, AddaxException> {
        let mut all_keys = Vec::new();
        let mut continuation_token: Option<String> = None;

        loop {
            let mut query_owned: Vec<(&str, String)> = vec![("list-type", "2".to_owned())];
            if !prefix.is_empty() {
                query_owned.push(("prefix", prefix.to_owned()));
            }
            if let Some(ref token) = continuation_token {
                query_owned.push(("continuation-token", token.clone()));
            }
            let query_refs: Vec<(&str, &str)> =
                query_owned.iter().map(|(k, v)| (*k, v.as_str())).collect();

            let (host, canonical_uri, full_url) = self.build_request_target(None, &query_refs)?;
            let signed = sign_request(&SignParams {
                method: "GET",
                host: &host,
                canonical_uri: &canonical_uri,
                query_params: &query_refs,
                extra_headers: &[],
                payload: &[],
                access_id: &self.config.access_id,
                access_key: &self.config.access_key,
                session_token: self.config.session_token.as_deref(),
                region: &self.config.region,
                service: "s3",
                timestamp: Utc::now(),
            })?;

            let req = apply_signed_headers(self.http.get(&full_url), &host, &signed);
            let resp = req.send().map_err(map_reqwest_error)?;
            let status = resp.status();
            let body = resp.text().map_err(map_reqwest_error)?;
            if !status.is_success() {
                return Err(map_http_status_error(
                    status,
                    "ListObjectsV2",
                    &self.config.bucket,
                    prefix,
                    &body,
                ));
            }

            let page = parse_list_objects_v2_xml(&body);
            all_keys.extend(page.keys);

            match (page.is_truncated, page.next_continuation_token) {
                (true, Some(next_tok)) => continuation_token = Some(next_tok),
                _ => break,
            }
        }

        Ok(all_keys)
    }

    /// Downloads the object at `key` and returns its raw bytes.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on 401/403 (`PermissionError`), 404/5xx (`IoError`),
    /// or transport failures (`ConnectError` / `IoError`).
    pub fn get_object(&self, key: &str) -> Result<Vec<u8>, AddaxException> {
        let (host, canonical_uri, full_url) = self.build_request_target(Some(key), &[])?;
        let signed = sign_request(&SignParams {
            method: "GET",
            host: &host,
            canonical_uri: &canonical_uri,
            query_params: &[],
            extra_headers: &[],
            payload: &[],
            access_id: &self.config.access_id,
            access_key: &self.config.access_key,
            session_token: self.config.session_token.as_deref(),
            region: &self.config.region,
            service: "s3",
            timestamp: Utc::now(),
        })?;

        let req = apply_signed_headers(self.http.get(&full_url), &host, &signed);
        let resp = req.send().map_err(map_reqwest_error)?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().unwrap_or_default();
            return Err(map_http_status_error(
                status,
                "GetObject",
                &self.config.bucket,
                key,
                &body,
            ));
        }

        resp.bytes().map(|b| b.to_vec()).map_err(map_reqwest_error)
    }

    /// Attempts to download `key`, returning `Ok(None)` when the server replies `404 Not Found`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on authentication, 5xx, or transport errors.
    pub fn get_object_optional(&self, key: &str) -> Result<Option<Vec<u8>>, AddaxException> {
        let (host, canonical_uri, full_url) = self.build_request_target(Some(key), &[])?;
        let signed = sign_request(&SignParams {
            method: "GET",
            host: &host,
            canonical_uri: &canonical_uri,
            query_params: &[],
            extra_headers: &[],
            payload: &[],
            access_id: &self.config.access_id,
            access_key: &self.config.access_key,
            session_token: self.config.session_token.as_deref(),
            region: &self.config.region,
            service: "s3",
            timestamp: Utc::now(),
        })?;

        let req = apply_signed_headers(self.http.get(&full_url), &host, &signed);
        let resp = req.send().map_err(map_reqwest_error)?;
        let status = resp.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            let body = resp.text().unwrap_or_default();
            return Err(map_http_status_error(
                status,
                "GetObject",
                &self.config.bucket,
                key,
                &body,
            ));
        }

        resp.bytes()
            .map(|b| Some(b.to_vec()))
            .map_err(map_reqwest_error)
    }

    /// Uploads `body` to `key` with the given `content_type` via `PUT`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on 401/403 (`PermissionError`), 4xx/5xx (`IoError`),
    /// or transport failures.
    pub fn put_object(
        &self,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
    ) -> Result<(), AddaxException> {
        let (host, canonical_uri, full_url) = self.build_request_target(Some(key), &[])?;
        let extra = [("content-type", content_type)];
        let signed = sign_request(&SignParams {
            method: "PUT",
            host: &host,
            canonical_uri: &canonical_uri,
            query_params: &[],
            extra_headers: &extra,
            payload: &body,
            access_id: &self.config.access_id,
            access_key: &self.config.access_key,
            session_token: self.config.session_token.as_deref(),
            region: &self.config.region,
            service: "s3",
            timestamp: Utc::now(),
        })?;

        let req = apply_signed_headers(self.http.put(&full_url), &host, &signed)
            .header("content-type", content_type)
            .body(body);
        let resp = req.send().map_err(map_reqwest_error)?;
        let status = resp.status();
        if !status.is_success() {
            let err_body = resp.text().unwrap_or_default();
            return Err(map_http_status_error(
                status,
                "PutObject",
                &self.config.bucket,
                key,
                &err_body,
            ));
        }
        Ok(())
    }

    /// Deletes the object at `key` via `DELETE`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on 401/403 (`PermissionError`), 4xx/5xx (`IoError`),
    /// or transport failures.
    pub fn delete_object(&self, key: &str) -> Result<(), AddaxException> {
        let (host, canonical_uri, full_url) = self.build_request_target(Some(key), &[])?;
        let signed = sign_request(&SignParams {
            method: "DELETE",
            host: &host,
            canonical_uri: &canonical_uri,
            query_params: &[],
            extra_headers: &[],
            payload: &[],
            access_id: &self.config.access_id,
            access_key: &self.config.access_key,
            session_token: self.config.session_token.as_deref(),
            region: &self.config.region,
            service: "s3",
            timestamp: Utc::now(),
        })?;

        let req = apply_signed_headers(self.http.delete(&full_url), &host, &signed);
        let resp = req.send().map_err(map_reqwest_error)?;
        let status = resp.status();
        if !status.is_success() && status != StatusCode::NOT_FOUND {
            let err_body = resp.text().unwrap_or_default();
            return Err(map_http_status_error(
                status,
                "DeleteObject",
                &self.config.bucket,
                key,
                &err_body,
            ));
        }
        Ok(())
    }

    /// Builds `(host_header, canonical_uri, full_url)` for path-style or virtual-hosted-style requests.
    fn build_request_target(
        &self,
        key: Option<&str>,
        query_params: &[(&str, &str)],
    ) -> Result<(String, String, String), AddaxException> {
        let base_host = self.base_url.host_str().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("S3 endpoint URL missing host: {}", self.base_url),
            )
        })?;
        let scheme = self.base_url.scheme();
        let port_suffix = self
            .base_url
            .port()
            .map(|p| format!(":{p}"))
            .unwrap_or_default();

        let trimmed_key = key.map(|k| k.trim_start_matches('/'));
        let (host, canonical_uri) = if self.config.path_style {
            let host = format!("{base_host}{port_suffix}");
            let encoded_bucket = uri_encode(&self.config.bucket, true);
            let uri = match trimmed_key {
                Some(k) if !k.is_empty() => {
                    format!("/{encoded_bucket}/{}", uri_encode(k, false))
                }
                _ => format!("/{encoded_bucket}"),
            };
            (host, uri)
        } else {
            let host = format!("{}.{base_host}{port_suffix}", self.config.bucket);
            let uri = match trimmed_key {
                Some(k) if !k.is_empty() => format!("/{}", uri_encode(k, false)),
                _ => "/".to_owned(),
            };
            (host, uri)
        };

        let query = build_canonical_query_string(query_params);
        let full_url = if query.is_empty() {
            format!("{scheme}://{host}{canonical_uri}")
        } else {
            format!("{scheme}://{host}{canonical_uri}?{query}")
        };

        Ok((host, canonical_uri, full_url))
    }
}

fn apply_signed_headers(
    mut builder: RequestBuilder,
    host: &str,
    signed: &crate::sigv4::SignedHeaders,
) -> RequestBuilder {
    builder = builder
        .header("host", host)
        .header("x-amz-date", &signed.x_amz_date)
        .header("x-amz-content-sha256", &signed.x_amz_content_sha256)
        .header("authorization", &signed.authorization);
    if let Some(ref token) = signed.x_amz_security_token {
        builder = builder.header("x-amz-security-token", token);
    }
    builder
}

fn map_reqwest_error(err: reqwest::Error) -> AddaxException {
    if err.is_connect() || err.is_timeout() {
        AddaxException::new(
            ErrorCode::ConnectError,
            format!("S3 connection error: {err}"),
        )
    } else {
        AddaxException::new(ErrorCode::IoError, format!("S3 HTTP I/O error: {err}"))
    }
}

fn map_http_status_error(
    status: StatusCode,
    op: &str,
    bucket: &str,
    key: &str,
    body: &str,
) -> AddaxException {
    let snippet = body.trim();
    let detail = if snippet.is_empty() {
        format!(
            "S3 {op} failed for bucket '{bucket}' key '{key}' with HTTP {}",
            status.as_u16()
        )
    } else {
        format!(
            "S3 {op} failed for bucket '{bucket}' key '{key}' with HTTP {}: {snippet}",
            status.as_u16()
        )
    };

    match status {
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
            AddaxException::new(ErrorCode::PermissionError, detail)
        }
        _ => AddaxException::new(ErrorCode::IoError, detail),
    }
}

/// Maps [`ConfigError`] from `rdx-config` into [`AddaxException`].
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
