//! Pure-Rust HTTP/1.1 task server over `std::net::TcpListener`.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use rdx_core_types::ErrorCode;
use serde_json::{Value, json};

use crate::manager::{TaskExecutor, TaskManager};
use crate::model::{CancelRequest, SubmitRequest};

const DEFAULT_PORT: u16 = 10601;
const DEFAULT_MAX_CONCURRENCY: usize = 30;
const DEFAULT_MAX_BODY_BYTES: usize = 10 * 1024 * 1024;
const MAX_HEADER_BYTES: usize = 64 * 1024;
const STREAM_IO_TIMEOUT: Duration = Duration::from_secs(5);
const ACCEPT_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Configuration options for [`AddaxServer`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerConfig {
    /// Interface address to bind to (e.g. `"127.0.0.1"` or `"0.0.0.0"`).
    pub host: String,
    /// TCP port to listen on (`0` requests an OS-assigned ephemeral port).
    pub port: u16,
    /// Maximum number of concurrently executing tasks.
    pub max_concurrency: usize,
    /// Maximum permitted HTTP request body size in bytes (defaults to 10 MiB).
    pub max_body_bytes: usize,
    /// Optional bearer token required on `/api/*` endpoints (`/health` is always open).
    pub auth_token: Option<String>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_owned(),
            port: DEFAULT_PORT,
            max_concurrency: DEFAULT_MAX_CONCURRENCY,
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            auth_token: None,
        }
    }
}

/// Minimal pure-Rust HTTP/1.1 server exposing `/api/submit`, `/api/status`, `/api/cancel`, and `/health`.
pub struct AddaxServer {
    listener: TcpListener,
    config: Arc<ServerConfig>,
    manager: Arc<TaskManager>,
}

impl AddaxServer {
    /// Binds a TCP listener using `config` and initializes the backing [`TaskManager`].
    pub fn bind(config: ServerConfig, executor: Arc<dyn TaskExecutor>) -> io::Result<Self> {
        let addr = format!("{}:{}", config.host, config.port);
        let listener = TcpListener::bind(&addr)?;
        let manager = Arc::new(TaskManager::new(config.max_concurrency, executor));
        Ok(Self {
            listener,
            config: Arc::new(config),
            manager,
        })
    }

    /// Returns the local socket address the server is bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Returns a shared handle to the server's [`TaskManager`].
    #[must_use]
    pub fn task_manager(&self) -> Arc<TaskManager> {
        Arc::clone(&self.manager)
    }

    /// Accepts and handles HTTP/1.1 connections until `shutdown` becomes `true`.
    pub fn serve_until(&self, shutdown: Arc<AtomicBool>) -> io::Result<()> {
        self.listener.set_nonblocking(true)?;

        while !shutdown.load(Ordering::Acquire) {
            match self.listener.accept() {
                Ok((stream, _peer)) => {
                    let config = Arc::clone(&self.config);
                    let manager = Arc::clone(&self.manager);
                    thread::spawn(move || handle_connection(stream, &manager, &config));
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(ACCEPT_POLL_INTERVAL);
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err) => return Err(err),
            }
        }

        self.manager.shutdown();
        Ok(())
    }
}

struct HttpRequest {
    method: String,
    path: String,
    query: Option<String>,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

struct HttpResponse {
    status_code: u16,
    reason: &'static str,
    extra_headers: Vec<(&'static str, &'static str)>,
    body: String,
}

impl HttpResponse {
    fn json(status_code: u16, reason: &'static str, body: String) -> Self {
        Self {
            status_code,
            reason,
            extra_headers: Vec::new(),
            body,
        }
    }

    fn error(status_code: u16, reason: &'static str, message: impl AsRef<str>) -> Self {
        let payload = json!({ "error": message.as_ref() }).to_string();
        Self::json(status_code, reason, payload)
    }

    fn method_not_allowed(allowed: &'static str) -> Self {
        Self {
            status_code: 405,
            reason: "Method Not Allowed",
            extra_headers: vec![("Allow", allowed)],
            body: json!({ "error": format!("method not allowed; use {allowed}") }).to_string(),
        }
    }

    fn unauthorized() -> Self {
        Self {
            status_code: 401,
            reason: "Unauthorized",
            extra_headers: vec![("WWW-Authenticate", "Bearer")],
            body: json!({ "error": "unauthorized" }).to_string(),
        }
    }
}

enum RequestReadError {
    PayloadTooLarge,
    BadRequest(String),
    Io,
}

fn handle_connection(mut stream: TcpStream, manager: &TaskManager, config: &ServerConfig) {
    // On BSD/macOS, accepted sockets from a non-blocking listener may inherit non-blocking mode.
    if stream.set_nonblocking(false).is_err() {
        return;
    }
    let _ = stream.set_read_timeout(Some(STREAM_IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(STREAM_IO_TIMEOUT));

    let response = match read_http_request(&mut stream, config.max_body_bytes) {
        Ok(request) => route_request(&request, manager, config),
        Err(RequestReadError::PayloadTooLarge) => HttpResponse::error(
            413,
            "Payload Too Large",
            format!(
                "request body exceeds maximum allowed size of {} bytes",
                config.max_body_bytes
            ),
        ),
        Err(RequestReadError::BadRequest(msg)) => HttpResponse::error(400, "Bad Request", msg),
        Err(RequestReadError::Io) => return,
    };

    let _ = write_http_response(&mut stream, &response);
}

fn read_http_request(
    stream: &mut TcpStream,
    max_body_bytes: usize,
) -> Result<HttpRequest, RequestReadError> {
    let mut buffer = Vec::with_capacity(1024);
    let mut chunk = [0_u8; 4096];

    let header_end = loop {
        if let Some(pos) = find_header_end(&buffer) {
            break pos;
        }
        if buffer.len() > MAX_HEADER_BYTES {
            return Err(RequestReadError::BadRequest(
                "request headers too large".to_owned(),
            ));
        }
        let read_len = stream.read(&mut chunk).map_err(|_| RequestReadError::Io)?;
        if read_len == 0 {
            return Err(RequestReadError::Io);
        }
        buffer.extend_from_slice(&chunk[..read_len]);
    };

    let header_text = std::str::from_utf8(&buffer[..header_end])
        .map_err(|_| RequestReadError::BadRequest("invalid UTF-8 in request headers".to_owned()))?;
    let mut lines = header_text.split("\r\n");

    let request_line = lines
        .next()
        .ok_or_else(|| RequestReadError::BadRequest("missing request line".to_owned()))?;
    let mut parts = request_line.split_whitespace();
    let method = parts
        .next()
        .ok_or_else(|| RequestReadError::BadRequest("missing HTTP method".to_owned()))?
        .to_ascii_uppercase();
    let target = parts
        .next()
        .ok_or_else(|| RequestReadError::BadRequest("missing request target".to_owned()))?;
    let _version = parts
        .next()
        .ok_or_else(|| RequestReadError::BadRequest("missing HTTP version".to_owned()))?;

    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p.to_owned(), Some(q.to_owned())),
        None => (target.to_owned(), None),
    };

    let mut headers = HashMap::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }

    let leftover = &buffer[header_end + 4..];
    let is_chunked = headers
        .get("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"));

    let body = if is_chunked {
        read_chunked_body(stream, leftover, max_body_bytes)?
    } else if let Some(cl_raw) = headers.get("content-length") {
        let content_length: usize = cl_raw
            .parse()
            .map_err(|_| RequestReadError::BadRequest("invalid Content-Length".to_owned()))?;
        if content_length > max_body_bytes {
            return Err(RequestReadError::PayloadTooLarge);
        }
        let mut body = Vec::with_capacity(content_length);
        let take_now = leftover.len().min(content_length);
        body.extend_from_slice(&leftover[..take_now]);
        if body.len() < content_length {
            let remaining = content_length - body.len();
            let start = body.len();
            body.resize(start + remaining, 0);
            stream
                .read_exact(&mut body[start..])
                .map_err(|_| RequestReadError::Io)?;
        }
        body
    } else {
        Vec::new()
    };

    Ok(HttpRequest {
        method,
        path,
        query,
        headers,
        body,
    })
}

fn read_chunked_body(
    stream: &mut TcpStream,
    initial: &[u8],
    max_body_bytes: usize,
) -> Result<Vec<u8>, RequestReadError> {
    let mut pending = initial.to_vec();
    let mut cursor = 0_usize;
    let mut body = Vec::new();
    let mut tmp = [0_u8; 4096];

    loop {
        let line_end = loop {
            if let Some(rel) = find_crlf(&pending[cursor..]) {
                break cursor + rel;
            }
            let n = stream.read(&mut tmp).map_err(|_| RequestReadError::Io)?;
            if n == 0 {
                return Err(RequestReadError::BadRequest(
                    "unexpected EOF in chunked body".to_owned(),
                ));
            }
            pending.extend_from_slice(&tmp[..n]);
        };

        let size_line = std::str::from_utf8(&pending[cursor..line_end])
            .map_err(|_| RequestReadError::BadRequest("invalid chunk size line".to_owned()))?;
        let size_hex = size_line.split(';').next().unwrap_or("").trim();
        let chunk_size = usize::from_str_radix(size_hex, 16)
            .map_err(|_| RequestReadError::BadRequest("invalid hex chunk size".to_owned()))?;
        cursor = line_end + 2;

        if chunk_size == 0 {
            break;
        }
        if body.len().saturating_add(chunk_size) > max_body_bytes {
            return Err(RequestReadError::PayloadTooLarge);
        }

        let needed = cursor + chunk_size + 2;
        while pending.len() < needed {
            let n = stream.read(&mut tmp).map_err(|_| RequestReadError::Io)?;
            if n == 0 {
                return Err(RequestReadError::BadRequest(
                    "unexpected EOF while reading chunk data".to_owned(),
                ));
            }
            pending.extend_from_slice(&tmp[..n]);
        }

        body.extend_from_slice(&pending[cursor..cursor + chunk_size]);
        cursor += chunk_size + 2;
    }

    Ok(body)
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|window| window == b"\r\n\r\n")
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|window| window == b"\r\n")
}

fn write_http_response(stream: &mut TcpStream, response: &HttpResponse) -> io::Result<()> {
    let mut head = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: application/json; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n",
        response.status_code,
        response.reason,
        response.body.len()
    );
    for (name, value) in &response.extra_headers {
        head.push_str(name);
        head.push_str(": ");
        head.push_str(value);
        head.push_str("\r\n");
    }
    head.push_str("\r\n");

    stream.write_all(head.as_bytes())?;
    stream.write_all(response.body.as_bytes())?;
    stream.flush()
}

fn route_request(req: &HttpRequest, manager: &TaskManager, config: &ServerConfig) -> HttpResponse {
    if req.path == "/health" {
        if req.method != "GET" {
            return HttpResponse::method_not_allowed("GET");
        }
        return HttpResponse::json(200, "OK", r#"{"status":"UP"}"#.to_owned());
    }

    let is_known_api = matches!(
        req.path.as_str(),
        "/api/submit" | "/api/status" | "/api/cancel"
    );
    if !is_known_api {
        return HttpResponse::error(404, "Not Found", "not found");
    }

    if let Some(expected_token) = config.auth_token.as_deref()
        && !is_authorized(&req.headers, expected_token)
    {
        return HttpResponse::unauthorized();
    }

    match req.path.as_str() {
        "/api/submit" => {
            if req.method != "POST" {
                return HttpResponse::method_not_allowed("POST");
            }
            handle_submit(req, manager)
        }
        "/api/status" => {
            if req.method != "GET" {
                return HttpResponse::method_not_allowed("GET");
            }
            handle_status(req, manager)
        }
        "/api/cancel" => {
            if req.method != "POST" {
                return HttpResponse::method_not_allowed("POST");
            }
            handle_cancel(req, manager)
        }
        _ => HttpResponse::error(404, "Not Found", "not found"),
    }
}

fn is_authorized(headers: &HashMap<String, String>, expected_token: &str) -> bool {
    let Some(header_val) = headers.get("authorization") else {
        return false;
    };
    let Some((scheme, token)) = header_val.split_once(' ') else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("bearer") {
        return false;
    }
    constant_time_eq(token.trim().as_bytes(), expected_token.as_bytes())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0_u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn handle_submit(req: &HttpRequest, manager: &TaskManager) -> HttpResponse {
    if req.body.is_empty() {
        return HttpResponse::error(400, "Bad Request", "request body is empty");
    }
    let Ok(body_text) = std::str::from_utf8(&req.body) else {
        return HttpResponse::error(400, "Bad Request", "request body must be valid UTF-8");
    };
    if body_text.trim().is_empty() {
        return HttpResponse::error(400, "Bad Request", "request body is empty");
    }

    let content_type = req.headers.get("content-type").map(String::as_str);
    let mut params = parse_query_params(req.query.as_deref());

    let (job_content, is_yaml) = match extract_submit_payload(body_text, content_type, &mut params)
    {
        Ok(extracted) => extracted,
        Err(msg) => return HttpResponse::error(400, "Bad Request", msg),
    };

    match manager.submit(&job_content, is_yaml, params) {
        Ok(result) => match serde_json::to_string(&result) {
            Ok(encoded) => HttpResponse::json(202, "Accepted", encoded),
            Err(err) => HttpResponse::error(500, "Internal Server Error", err.to_string()),
        },
        Err(err) if err.error_code() == ErrorCode::ShutDownTask => {
            HttpResponse::error(503, "Service Unavailable", err.message())
        }
        Err(err) => HttpResponse::error(400, "Bad Request", err.message()),
    }
}

fn extract_submit_payload(
    body_text: &str,
    content_type: Option<&str>,
    params: &mut HashMap<String, String>,
) -> Result<(String, bool), String> {
    if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(body_text) {
        let is_wrapper = map.contains_key("job")
            && (map.get("job").is_some_and(Value::is_string)
                || map.contains_key("params")
                || map.contains_key("format"));

        if is_wrapper {
            let wrapper: SubmitRequest = serde_json::from_value(Value::Object(map))
                .map_err(|err| format!("invalid submit wrapper payload: {err}"))?;
            params.extend(wrapper.params);

            return match wrapper.job {
                Value::String(raw) => {
                    if raw.trim().is_empty() {
                        Err("job content is empty".to_owned())
                    } else {
                        let is_yaml =
                            resolve_is_yaml(wrapper.format.as_deref(), content_type, &raw);
                        Ok((raw, is_yaml))
                    }
                }
                other => {
                    let encoded = serde_json::to_string(&other)
                        .map_err(|err| format!("failed to serialize job payload: {err}"))?;
                    let is_yaml = wrapper.format.as_deref().is_some_and(|fmt| {
                        matches!(fmt.to_ascii_lowercase().as_str(), "yaml" | "yml")
                    });
                    Ok((encoded, is_yaml))
                }
            };
        }

        return Ok((body_text.to_owned(), false));
    }

    let is_yaml = resolve_is_yaml(None, content_type, body_text);
    Ok((body_text.to_owned(), is_yaml))
}

fn resolve_is_yaml(format_hint: Option<&str>, content_type: Option<&str>, body: &str) -> bool {
    if let Some(fmt) = format_hint {
        let lower = fmt.to_ascii_lowercase();
        if lower == "yaml" || lower == "yml" {
            return true;
        }
        if lower == "json" {
            return false;
        }
    }
    if let Some(ct) = content_type {
        let lower = ct.to_ascii_lowercase();
        if lower.contains("yaml") || lower.contains("yml") {
            return true;
        }
        if lower.contains("json") {
            return false;
        }
    }
    let trimmed = body.trim_start_matches('\u{feff}').trim_start();
    !(trimmed.starts_with('{') || trimmed.starts_with('['))
}

fn handle_status(req: &HttpRequest, manager: &TaskManager) -> HttpResponse {
    let query_params = parse_query_params(req.query.as_deref());
    if let Some(task_id) = query_params.get("taskId") {
        if task_id.is_empty() {
            return HttpResponse::error(400, "Bad Request", "missing taskId");
        }
        return match manager.status(task_id) {
            Some(info) => match serde_json::to_string(&info) {
                Ok(encoded) => HttpResponse::json(200, "OK", encoded),
                Err(err) => HttpResponse::error(500, "Internal Server Error", err.to_string()),
            },
            None => HttpResponse::error(404, "Not Found", "task not found"),
        };
    }

    let tasks = manager.list();
    match serde_json::to_string(&tasks) {
        Ok(encoded) => HttpResponse::json(200, "OK", encoded),
        Err(err) => HttpResponse::error(500, "Internal Server Error", err.to_string()),
    }
}

fn handle_cancel(req: &HttpRequest, manager: &TaskManager) -> HttpResponse {
    let query_params = parse_query_params(req.query.as_deref());
    let task_id = query_params
        .get("taskId")
        .filter(|id| !id.is_empty())
        .cloned()
        .or_else(|| {
            serde_json::from_slice::<CancelRequest>(&req.body)
                .ok()
                .map(|body| body.task_id)
                .filter(|id| !id.is_empty())
        });

    let Some(task_id) = task_id else {
        return HttpResponse::error(400, "Bad Request", "missing taskId");
    };

    match manager.cancel(&task_id) {
        Some(info) => match serde_json::to_string(&info) {
            Ok(encoded) => HttpResponse::json(200, "OK", encoded),
            Err(err) => HttpResponse::error(500, "Internal Server Error", err.to_string()),
        },
        None => HttpResponse::error(404, "Not Found", "task not found"),
    }
}

fn parse_query_params(raw_query: Option<&str>) -> HashMap<String, String> {
    let mut params = HashMap::new();
    let Some(query) = raw_query else {
        return params;
    };
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        if let Some((k, v)) = pair.split_once('=') {
            if !k.is_empty() {
                params.insert(percent_decode(k), percent_decode(v));
            }
        } else {
            params.insert(percent_decode(pair), String::new());
        }
    }
    params
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let (Some(hi), Some(lo)) = (from_hex(bytes[i + 1]), from_hex(bytes[i + 2])) {
                    out.push((hi << 4) | lo);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn from_hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_parsing_decodes_percent_and_plus() {
        let params = parse_query_params(Some("taskId=task%2D1&msg=hello+world&empty"));
        assert_eq!(params.get("taskId").map(String::as_str), Some("task-1"));
        assert_eq!(params.get("msg").map(String::as_str), Some("hello world"));
        assert_eq!(params.get("empty").map(String::as_str), Some(""));
    }

    #[test]
    fn extract_submit_payload_distinguishes_wrapper_and_raw_job() {
        let mut params = HashMap::new();
        let raw_job = r#"{"job":{"setting":{},"content":{"reader":{"name":"streamreader"}}}}"#;
        let (content, is_yaml) =
            extract_submit_payload(raw_job, Some("application/json"), &mut params)
                .expect("raw job");
        assert_eq!(content, raw_job);
        assert!(!is_yaml);

        let mut wrapper_params = HashMap::new();
        let wrapper = r#"{"job":"job:\n  setting: {}","params":{"env":"staging"},"format":"yaml"}"#;
        let (content, is_yaml) =
            extract_submit_payload(wrapper, Some("application/json"), &mut wrapper_params)
                .expect("wrapper job");
        assert_eq!(content, "job:\n  setting: {}");
        assert!(is_yaml);
        assert_eq!(
            wrapper_params.get("env").map(String::as_str),
            Some("staging")
        );
    }
}
