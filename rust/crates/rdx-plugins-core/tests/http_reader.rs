//! Integration tests for `httpreader` using an in-process `TcpListener` mock HTTP server.

use std::error::Error;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;

use rdx_config::Configuration;
use rdx_core_types::ErrorCode;
use rdx_plugins_core::{HttpReaderJob, HttpReaderTask, VecEmitter};
use serde_json::json;

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Debug, Clone)]
struct CapturedRequest {
    request_line: String,
    headers: Vec<(String, String)>,
    body: String,
}

impl CapturedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

#[derive(Debug, Clone)]
struct MockResponse {
    status: u16,
    reason: &'static str,
    headers: Vec<(String, String)>,
    body: String,
}

impl MockResponse {
    fn ok_json(body: impl Into<String>) -> Self {
        Self {
            status: 200,
            reason: "OK",
            headers: vec![("Content-Type".to_owned(), "application/json".to_owned())],
            body: body.into(),
        }
    }

    fn with_status(status: u16, reason: &'static str, body: impl Into<String>) -> Self {
        Self {
            status,
            reason,
            headers: Vec::new(),
            body: body.into(),
        }
    }
}

struct MockServer {
    addr: String,
    captured: Arc<Mutex<Vec<CapturedRequest>>>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockServer {
    fn start(responses: Vec<MockResponse>) -> Result<Self, Box<dyn Error>> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?.to_string();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let captured_bg = Arc::clone(&captured);

        let handle = thread::spawn(move || {
            for resp in responses {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                if let Ok(req) = read_http_request(&mut stream)
                    && let Ok(mut guard) = captured_bg.lock()
                {
                    guard.push(req);
                }
                let mut raw = format!(
                    "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
                    resp.status,
                    resp.reason,
                    resp.body.len()
                );
                for (k, v) in &resp.headers {
                    raw.push_str(&format!("{k}: {v}\r\n"));
                }
                raw.push_str("\r\n");
                raw.push_str(&resp.body);
                let _ = stream.write_all(raw.as_bytes());
                let _ = stream.flush();
            }
        });

        Ok(Self {
            addr,
            captured,
            handle: Some(handle),
        })
    }

    fn url(&self, path: &str) -> String {
        build_url("http", &self.addr, path)
    }

    fn finish(mut self) -> Vec<CapturedRequest> {
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        self.captured.lock().map(|g| g.clone()).unwrap_or_default()
    }
}

fn build_url(scheme: &str, host_port: &str, path: &str) -> String {
    let sep = "://";
    format!("{scheme}{sep}{host_port}{path}")
}

fn read_http_request(stream: &mut std::net::TcpStream) -> std::io::Result<CapturedRequest> {
    let mut reader = BufReader::new(stream);
    let mut request_line = String::new();
    reader.read_line(&mut request_line)?;
    let request_line = request_line.trim_end_matches(['\r', '\n']).to_owned();

    let mut headers = Vec::new();
    let mut content_length: usize = 0;
    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line)?;
        if n == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if let Some((k, v)) = trimmed.split_once(':') {
            let key = k.trim().to_owned();
            let val = v.trim().to_owned();
            if key.eq_ignore_ascii_case("content-length") {
                content_length = val.parse::<usize>().unwrap_or(0);
            }
            headers.push((key, val));
        }
    }

    let mut body_bytes = vec![0_u8; content_length];
    if content_length > 0 {
        reader.read_exact(&mut body_bytes)?;
    }
    let body = String::from_utf8_lossy(&body_bytes).into_owned();

    Ok(CapturedRequest {
        request_line,
        headers,
        body,
    })
}

fn col_strings(emitter: &VecEmitter) -> Vec<Vec<Option<String>>> {
    emitter
        .records
        .iter()
        .map(|rec| {
            rec.columns()
                .iter()
                .map(|c| c.as_ref().and_then(|col| col.as_string().ok().flatten()))
                .collect()
        })
        .collect()
}

#[test]
fn http_reader_get_headers_bearer_nested_result_key_and_query_merge() -> TestResult {
    let payload = json!({
        "data": {
            "items": [
                {"id": 1, "user": {"name": "alice"}, "tags": ["rust", "etl"]},
                {"id": 2, "user": {"name": "bob"}, "tags": ["addax"]}
            ]
        }
    });
    let server = MockServer::start(vec![MockResponse::ok_json(payload.to_string())])?;

    let conf = Configuration::from_value(json!({
        "connection": {
            "url": server.url("/api/items?keep=yes&override=old")
        },
        "method": "GET",
        "token": "secret-tok",
        "headers": {
            "X-Trace": "trace-42"
        },
        "reqParams": {
            "override": "new",
            "filter": "active"
        },
        "resultKey": "$.data.items",
        "column": ["id", "$.user.name", "tags[0]", "missing"]
    }));

    let mut job = HttpReaderJob::new(conf);
    job.init()?;
    let slices = job.split(4);
    assert_eq!(slices.len(), 1);

    let mut task = HttpReaderTask::new(slices[0].clone());
    task.init()?;
    let mut emitter = VecEmitter::new();
    task.start_read(&mut emitter)?;

    let reqs = server.finish();
    assert_eq!(reqs.len(), 1);
    let line = &reqs[0].request_line;
    assert!(line.starts_with("GET /api/items?"));
    assert!(line.contains("keep=yes"));
    assert!(line.contains("override=new"));
    assert!(!line.contains("override=old"));
    assert!(line.contains("filter=active"));
    assert_eq!(reqs[0].header("authorization"), Some("Bearer secret-tok"));
    assert_eq!(reqs[0].header("x-trace"), Some("trace-42"));

    assert_eq!(
        col_strings(&emitter),
        vec![
            vec![
                Some("1".to_owned()),
                Some("alice".to_owned()),
                Some("rust".to_owned()),
                None,
            ],
            vec![
                Some("2".to_owned()),
                Some("bob".to_owned()),
                Some("addax".to_owned()),
                None,
            ],
        ]
    );
    Ok(())
}

#[test]
fn http_reader_post_json_body_basic_auth_and_single_object_response() -> TestResult {
    let payload = json!({
        "data": {
            "record": {"code": "OK", "count": 9, "active": true}
        }
    });
    let server = MockServer::start(vec![MockResponse::ok_json(payload.to_string())])?;

    let conf = Configuration::from_value(json!({
        "connection": { "url": server.url("/query") },
        "method": "POST",
        "username": "admin",
        "password": "pw",
        "reqParams": { "env": "prod", "limit": 10 },
        "resultKey": "data.record",
        "column": ["code", "count", "active"]
    }));

    let mut task = HttpReaderTask::new(conf);
    task.init()?;
    let mut emitter = VecEmitter::new();
    task.start_read(&mut emitter)?;

    let reqs = server.finish();
    assert_eq!(reqs.len(), 1);
    assert!(reqs[0].request_line.starts_with("POST /query "));
    // base64("admin:pw") == "YWRtaW46cHc="
    assert_eq!(reqs[0].header("authorization"), Some("Basic YWRtaW46cHc="));
    assert_eq!(reqs[0].header("content-type"), Some("application/json"));
    let body_json: serde_json::Value = serde_json::from_str(&reqs[0].body)?;
    assert_eq!(body_json["env"], "prod");
    assert_eq!(body_json["limit"], 10);

    assert_eq!(
        col_strings(&emitter),
        vec![vec![
            Some("OK".to_owned()),
            Some("9".to_owned()),
            Some("true".to_owned()),
        ]]
    );
    Ok(())
}

#[test]
fn http_reader_dynamic_auth_config_fetches_token_and_uses_custom_header() -> TestResult {
    let login_resp = json!({ "auth": { "jwt": "tok-999" } });
    let data_resp = json!([
        { "k": "v1" },
        { "k": "v2" }
    ]);
    let server = MockServer::start(vec![
        MockResponse::ok_json(login_resp.to_string()),
        MockResponse::ok_json(data_resp.to_string()),
    ])?;

    let conf = Configuration::from_value(json!({
        "connection": { "url": server.url("/rows") },
        "authConfig": {
            "url": server.url("/login"),
            "method": "POST",
            "reqParams": { "user": "bot" },
            "resultKey": "auth.jwt",
            "tokenHeader": "X-Api-Token",
            "tokenPrefix": "Token "
        },
        "column": ["k"]
    }));

    let mut task = HttpReaderTask::new(conf);
    task.init()?;
    let mut emitter = VecEmitter::new();
    task.start_read(&mut emitter)?;

    let reqs = server.finish();
    assert_eq!(reqs.len(), 2);
    assert!(reqs[0].request_line.starts_with("POST /login "));
    assert_eq!(reqs[0].header("x-api-token"), None);
    assert!(reqs[1].request_line.starts_with("GET /rows "));
    assert_eq!(reqs[1].header("x-api-token"), Some("Token tok-999"));

    assert_eq!(
        col_strings(&emitter),
        vec![vec![Some("v1".to_owned())], vec![Some("v2".to_owned())]]
    );
    Ok(())
}

#[test]
fn http_reader_pagination_wildcard_pinning_and_duplicate_guard() -> TestResult {
    // 1. Multi-page pagination with wildcard column pinning from page 1.
    let page1 = json!({
        "rows": [
            { "id": 1, "name": "a" },
            { "id": 2, "extra": "x" }
        ]
    });
    let page2 = json!({
        "rows": [
            { "id": 3, "name": "c", "new_col": "ignored" }
        ]
    });
    let server = MockServer::start(vec![
        MockResponse::ok_json(page1.to_string()),
        MockResponse::ok_json(page2.to_string()),
    ])?;

    let conf = Configuration::from_value(json!({
        "connection": { "url": server.url("/paged") },
        "isPage": true,
        "pageParams": {
            "pageSize": { "key": "limit", "value": 2 },
            "pageIndex": { "key": "page", "value": 1 }
        },
        "resultKey": "rows",
        "column": ["*"]
    }));

    let mut task = HttpReaderTask::new(conf);
    task.init()?;
    let mut emitter = VecEmitter::new();
    task.start_read(&mut emitter)?;

    let reqs = server.finish();
    assert_eq!(reqs.len(), 2);
    assert!(reqs[0].request_line.contains("limit=2"));
    assert!(reqs[0].request_line.contains("page=1"));
    assert!(reqs[1].request_line.contains("page=2"));

    // serde_json::Map preserves alphabetical key order: id, name, extra (pinned from page 1).
    let rows = col_strings(&emitter);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].len(), 3);
    assert_eq!(rows[2].len(), 3);
    assert_eq!(rows[2][0].as_deref(), Some("3"));

    // 2. Duplicate-payload guard stops when server repeats identical full page.
    let repeated = json!([{ "id": 1 }, { "id": 2 }]).to_string();
    let dup_server = MockServer::start(vec![
        MockResponse::ok_json(repeated.clone()),
        MockResponse::ok_json(repeated),
    ])?;
    let dup_conf = Configuration::from_value(json!({
        "connection": { "url": dup_server.url("/dup") },
        "isPage": true,
        "pageParams": {
            "pageSize": { "key": "size", "value": 2 },
            "pageIndex": { "key": "idx", "value": 1 }
        },
        "column": ["id"]
    }));
    let mut dup_task = HttpReaderTask::new(dup_conf);
    dup_task.init()?;
    let mut dup_emitter = VecEmitter::new();
    dup_task.start_read(&mut dup_emitter)?;
    let dup_reqs = dup_server.finish();
    assert_eq!(dup_reqs.len(), 2);
    assert_eq!(dup_emitter.records.len(), 2);

    // 3. maxPages caps total requests.
    let full = json!([{ "id": 10 }, { "id": 11 }]).to_string();
    let cap_server = MockServer::start(vec![MockResponse::ok_json(full)])?;
    let cap_conf = Configuration::from_value(json!({
        "connection": { "url": cap_server.url("/cap") },
        "isPage": true,
        "maxPages": 1,
        "pageParams": {
            "pageSize": { "key": "size", "value": 2 }
        },
        "column": ["id"]
    }));
    let mut cap_task = HttpReaderTask::new(cap_conf);
    cap_task.init()?;
    let mut cap_emitter = VecEmitter::new();
    cap_task.start_read(&mut cap_emitter)?;
    let cap_reqs = cap_server.finish();
    assert_eq!(cap_reqs.len(), 1);
    assert_eq!(cap_emitter.records.len(), 2);
    Ok(())
}

#[test]
fn http_reader_propagates_http_500_302_malformed_json_and_missing_result_key() -> TestResult {
    // 500 Internal Server Error
    let s500 = MockServer::start(vec![MockResponse::with_status(
        500,
        "Internal Server Error",
        "boom",
    )])?;
    let mut t500 = HttpReaderTask::new(Configuration::from_value(json!({
        "connection": { "url": s500.url("/err") },
        "column": ["a"]
    })));
    t500.init()?;
    let err = t500
        .start_read(&mut VecEmitter::new())
        .err()
        .ok_or("expected 500 error")?;
    assert_eq!(err.error_code(), ErrorCode::RuntimeError);
    assert!(err.message().contains("500"));
    let _ = s500.finish();

    // 302 Redirect must NOT be followed
    let mut r302 = MockResponse::with_status(302, "Found", "");
    r302.headers
        .push(("Location".to_owned(), "/redirected".to_owned()));
    let s302 = MockServer::start(vec![r302])?;
    let mut t302 = HttpReaderTask::new(Configuration::from_value(json!({
        "connection": { "url": s302.url("/old") },
        "column": ["a"]
    })));
    t302.init()?;
    let err = t302
        .start_read(&mut VecEmitter::new())
        .err()
        .ok_or("expected 302 error")?;
    assert_eq!(err.error_code(), ErrorCode::RuntimeError);
    assert!(err.message().contains("302"));
    assert!(err.message().contains("/redirected"));
    let _ = s302.finish();

    // Malformed JSON
    let s_bad = MockServer::start(vec![MockResponse::ok_json("{not valid json")])?;
    let mut t_bad = HttpReaderTask::new(Configuration::from_value(json!({
        "connection": { "url": s_bad.url("/bad") },
        "column": ["a"]
    })));
    t_bad.init()?;
    let err = t_bad
        .start_read(&mut VecEmitter::new())
        .err()
        .ok_or("expected json parse error")?;
    assert_eq!(err.error_code(), ErrorCode::RuntimeError);
    let _ = s_bad.finish();

    // Missing resultKey
    let s_miss = MockServer::start(vec![MockResponse::ok_json(r#"{"other":[]}"#)])?;
    let mut t_miss = HttpReaderTask::new(Configuration::from_value(json!({
        "connection": { "url": s_miss.url("/miss") },
        "resultKey": "data.items",
        "column": ["a"]
    })));
    t_miss.init()?;
    let err = t_miss
        .start_read(&mut VecEmitter::new())
        .err()
        .ok_or("expected missing resultKey error")?;
    assert_eq!(err.error_code(), ErrorCode::RuntimeError);
    assert!(err.message().contains("data.items"));
    let _ = s_miss.finish();
    Ok(())
}

#[test]
fn http_reader_validation_errors() -> TestResult {
    let dummy_url = build_url("http", "127.0.0.1:8080", "/x");

    // Missing connection.url
    let mut t = HttpReaderTask::new(Configuration::from_value(json!({
        "column": ["a"]
    })));
    let err = t.init().err().ok_or("expected missing url error")?;
    assert_eq!(err.error_code(), ErrorCode::RequiredValue);

    // Unsupported method
    let mut t = HttpReaderTask::new(Configuration::from_value(json!({
        "connection": { "url": dummy_url },
        "method": "DELETE",
        "column": ["a"]
    })));
    let err = t.init().err().ok_or("expected bad method error")?;
    assert_eq!(err.error_code(), ErrorCode::IllegalValue);

    // Restricted header
    let mut t = HttpReaderTask::new(Configuration::from_value(json!({
        "connection": { "url": dummy_url },
        "headers": { "Host": "evil.local" },
        "column": ["a"]
    })));
    let err = t.init().err().ok_or("expected restricted header error")?;
    assert_eq!(err.error_code(), ErrorCode::IllegalValue);

    // SOCKS proxy rejected
    let socks = build_url("socks5", "127.0.0.1:1080", "");
    let mut t = HttpReaderTask::new(Configuration::from_value(json!({
        "connection": {
            "url": dummy_url,
            "proxy": { "host": socks }
        },
        "column": ["a"]
    })));
    let err = t.init().err().ok_or("expected socks proxy error")?;
    assert_eq!(err.error_code(), ErrorCode::IllegalValue);

    // Username without password
    let mut t = HttpReaderTask::new(Configuration::from_value(json!({
        "connection": { "url": dummy_url },
        "username": "only_user",
        "column": ["a"]
    })));
    let err = t.init().err().ok_or("expected username/password error")?;
    assert_eq!(err.error_code(), ErrorCode::RequiredValue);
    Ok(())
}
