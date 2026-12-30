//! End-to-end integration tests for `rdx-elasticsearch` against an in-process mock
//! Elasticsearch REST server built on `std::net::TcpListener`.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::error::Error;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_elasticsearch::{EsClient, EsConfig, EsReaderJob, EsReaderTask, EsWriterJob, EsWriterTask};
use rdx_element::{Column, DefaultRecord};
use rdx_storage::{NoopLogger, RecordEmitter, RecordStream};
use serde_json::{Value, json};

type TestResult = Result<(), Box<dyn Error>>;

type ScrollCursor = (String, VecDeque<(String, Value)>, usize);

#[derive(Debug, Default)]
struct MockState {
    /// Stored indices: index_name -> (doc_id -> source JSON).
    indices: HashMap<String, BTreeMap<String, Value>>,
    /// Active scroll cursors: scroll_id -> (index_name, remaining docs, page_size).
    scrolls: HashMap<String, ScrollCursor>,
    /// Next auto-generated doc id counter.
    next_id: usize,
    /// Recorded HTTP requests: (method, target, authorization header).
    requests: Vec<(String, String, Option<String>)>,
    /// Cleared scroll IDs received via `DELETE /_search/scroll`.
    cleared_scrolls: Vec<String>,
    /// Optional forced HTTP status code for all requests (e.g. 401 or 500).
    forced_status: Option<u16>,
    /// Optional doc IDs that should fail with 400 in `_bulk` partial error mode.
    fail_bulk_ids: Vec<String>,
    /// Expected Authorization header; if set and mismatched, returns 401.
    required_auth: Option<String>,
}

struct MockEsServer {
    addr: SocketAddr,
    state: Arc<Mutex<MockState>>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl MockEsServer {
    fn start(initial_state: MockState) -> Result<Self, Box<dyn Error>> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let state = Arc::new(Mutex::new(initial_state));
        let stop = Arc::new(AtomicBool::new(false));

        let thread_state = Arc::clone(&state);
        let thread_stop = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            for incoming in listener.incoming() {
                if thread_stop.load(Ordering::SeqCst) {
                    break;
                }
                if let Ok(stream) = incoming {
                    let _ = handle_connection(stream, &thread_state);
                }
            }
        });

        Ok(Self {
            addr,
            state,
            stop,
            handle: Some(handle),
        })
    }

    fn endpoint(&self) -> String {
        format!("{}://{}", "http", self.addr)
    }
}

impl Drop for MockEsServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn handle_connection(
    mut stream: TcpStream,
    state: &Arc<Mutex<MockState>>,
) -> Result<(), Box<dyn Error>> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut request_line = String::new();
    if reader.read_line(&mut request_line)? == 0 {
        return Ok(());
    }
    let parts: Vec<&str> = request_line.split_whitespace().collect();
    if parts.len() < 2 {
        return Ok(());
    }
    let method = parts[0].to_owned();
    let target = parts[1].to_owned();

    let mut content_length: usize = 0;
    let mut auth_header: Option<String> = None;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            let key_lower = k.trim().to_ascii_lowercase();
            let val = v.trim().to_owned();
            if key_lower == "content-length" {
                content_length = val.parse().unwrap_or(0);
            } else if key_lower == "authorization" {
                auth_header = Some(val);
            }
        }
    }

    let mut body_bytes = vec![0u8; content_length];
    if content_length > 0 {
        reader.read_exact(&mut body_bytes)?;
    }
    let body = String::from_utf8_lossy(&body_bytes).into_owned();

    let (status, resp_body) = dispatch_request(&method, &target, auth_header, &body, state);
    let reason = match status {
        200 => "OK",
        201 => "Created",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        _ => "Internal Server Error",
    };

    let response = if method == "HEAD" {
        format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
    } else {
        format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
            resp_body.len()
        )
    };
    stream.write_all(response.as_bytes())?;
    stream.flush()?;
    Ok(())
}

fn dispatch_request(
    method: &str,
    target: &str,
    auth_header: Option<String>,
    body: &str,
    state: &Arc<Mutex<MockState>>,
) -> (u16, String) {
    let Ok(mut guard) = state.lock() else {
        return (500, json!({"error": "lock poisoned"}).to_string());
    };
    guard
        .requests
        .push((method.to_owned(), target.to_owned(), auth_header.clone()));

    if let Some(forced) = guard.forced_status {
        return (
            forced,
            json!({"error": {"type": "forced_error", "reason": format!("forced status {forced}")}})
                .to_string(),
        );
    }

    if let Some(ref required) = guard.required_auth
        && auth_header.as_deref() != Some(required.as_str())
    {
        return (
            401,
            json!({"error": {"type": "security_exception", "reason": "unauthorized"}}).to_string(),
        );
    }

    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (target, ""),
    };

    // POST /_search/scroll
    if method == "POST" && path == "/_search/scroll" {
        let parsed: Value = serde_json::from_str(body).unwrap_or(Value::Null);
        let scroll_id = parsed
            .get("scroll_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        if let Some((index_name, remaining, page_size)) = guard.scrolls.get_mut(&scroll_id) {
            let mut hits = Vec::new();
            for _ in 0..*page_size {
                if let Some((doc_id, src)) = remaining.pop_front() {
                    hits.push(json!({
                        "_index": index_name.clone(),
                        "_id": doc_id,
                        "_score": 1.0,
                        "_source": src
                    }));
                } else {
                    break;
                }
            }
            return (
                200,
                json!({
                    "_scroll_id": scroll_id,
                    "hits": { "hits": hits }
                })
                .to_string(),
            );
        }
        return (404, json!({"error": "scroll not found"}).to_string());
    }

    // DELETE /_search/scroll
    if method == "DELETE" && path == "/_search/scroll" {
        let parsed: Value = serde_json::from_str(body).unwrap_or(Value::Null);
        if let Some(ids) = parsed.get("scroll_id").and_then(Value::as_array) {
            for id_val in ids {
                if let Some(s) = id_val.as_str() {
                    guard.scrolls.remove(s);
                    guard.cleared_scrolls.push(s.to_owned());
                }
            }
        }
        return (200, json!({"succeeded": true}).to_string());
    }

    let trimmed = path.trim_start_matches('/');
    let segments: Vec<&str> = trimmed.split('/').collect();

    // HEAD /{index}
    if method == "HEAD" && segments.len() == 1 {
        let idx = segments[0];
        if guard.indices.contains_key(idx) {
            return (200, String::new());
        }
        return (404, String::new());
    }

    // PUT /{index}
    if method == "PUT" && segments.len() == 1 {
        let idx = segments[0].to_owned();
        guard.indices.entry(idx).or_default();
        return (200, json!({"acknowledged": true}).to_string());
    }

    // DELETE /{index}
    if method == "DELETE" && segments.len() == 1 {
        let idx = segments[0];
        if guard.indices.remove(idx).is_some() {
            return (200, json!({"acknowledged": true}).to_string());
        }
        return (
            404,
            json!({"error": "index_not_found_exception"}).to_string(),
        );
    }

    // POST /{index}/_bulk
    if method == "POST" && segments.len() == 2 && segments[1] == "_bulk" {
        let idx = segments[0].to_owned();
        let fail_ids = guard.fail_bulk_ids.clone();
        let lines: Vec<&str> = body.lines().filter(|l| !l.trim().is_empty()).collect();
        let mut items = Vec::new();
        let mut has_errors = false;
        let mut i = 0;

        while i < lines.len() {
            let action_val: Value = serde_json::from_str(lines[i]).unwrap_or(Value::Null);
            i += 1;

            let Some(action_obj) = action_val.as_object() else {
                continue;
            };
            let Some((action_name, meta)) = action_obj.iter().next() else {
                continue;
            };
            let explicit_id = meta
                .get("_id")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
            let doc_id = match explicit_id {
                Some(id) => id,
                None => {
                    guard.next_id += 1;
                    format!("auto_{}", guard.next_id)
                }
            };

            let source_val = if action_name == "delete" {
                Value::Null
            } else if i < lines.len() {
                let parsed: Value = serde_json::from_str(lines[i]).unwrap_or(Value::Null);
                i += 1;
                parsed
            } else {
                Value::Null
            };

            if fail_ids.contains(&doc_id) {
                has_errors = true;
                items.push(json!({
                    action_name: {
                        "_index": idx,
                        "_id": doc_id,
                        "status": 400,
                        "error": {
                            "type": "mapper_parsing_exception",
                            "reason": format!("rejected doc {doc_id}")
                        }
                    }
                }));
                continue;
            }

            let store = guard.indices.entry(idx.clone()).or_default();
            if action_name == "delete" {
                store.remove(&doc_id);
            } else if action_name == "update" {
                let doc_body = source_val.get("doc").cloned().unwrap_or(source_val);
                store.insert(doc_id.clone(), doc_body);
            } else {
                store.insert(doc_id.clone(), source_val);
            }

            items.push(json!({
                action_name: {
                    "_index": idx,
                    "_id": doc_id,
                    "status": 201
                }
            }));
        }

        return (
            200,
            json!({
                "errors": has_errors,
                "items": items
            })
            .to_string(),
        );
    }

    // POST /{index}/_search
    if method == "POST" && segments.len() == 2 && segments[1] == "_search" {
        let idx = segments[0];
        let Some(store) = guard.indices.get(idx) else {
            return (
                404,
                json!({"error": "index_not_found_exception"}).to_string(),
            );
        };
        let req_json: Value = serde_json::from_str(body).unwrap_or(Value::Null);
        let page_size = req_json
            .get("size")
            .and_then(Value::as_u64)
            .and_then(|v| usize::try_from(v).ok())
            .unwrap_or(10);
        let wants_scroll = query.contains("scroll=");

        let mut all_docs: VecDeque<(String, Value)> =
            store.iter().map(|(k, v)| (k.clone(), v.clone())).collect();

        let mut first_hits = Vec::new();
        for _ in 0..page_size {
            if let Some((doc_id, src)) = all_docs.pop_front() {
                first_hits.push(json!({
                    "_index": idx,
                    "_id": doc_id,
                    "_score": 1.5,
                    "_source": src
                }));
            } else {
                break;
            }
        }

        if wants_scroll {
            let scroll_id = format!("scroll_{idx}_1");
            guard
                .scrolls
                .insert(scroll_id.clone(), (idx.to_owned(), all_docs, page_size));
            return (
                200,
                json!({
                    "_scroll_id": scroll_id,
                    "hits": { "hits": first_hits }
                })
                .to_string(),
            );
        }

        return (
            200,
            json!({
                "hits": { "hits": first_hits }
            })
            .to_string(),
        );
    }

    (
        404,
        json!({"error": format!("unhandled route {method} {target}")}).to_string(),
    )
}

#[derive(Default)]
struct VecEmitter {
    records: Vec<DefaultRecord>,
    dirty: Vec<(Option<DefaultRecord>, String)>,
}

impl RecordEmitter for VecEmitter {
    fn send(&mut self, record: DefaultRecord) -> Result<(), AddaxException> {
        self.records.push(record);
        Ok(())
    }

    fn dirty(&mut self, record: Option<DefaultRecord>, msg: &str) {
        self.dirty.push((record, msg.to_owned()));
    }
}

struct VecStream {
    queue: VecDeque<DefaultRecord>,
    dirty: Vec<(DefaultRecord, String)>,
}

impl VecStream {
    fn new(records: Vec<DefaultRecord>) -> Self {
        Self {
            queue: VecDeque::from(records),
            dirty: Vec::new(),
        }
    }
}

impl RecordStream for VecStream {
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException> {
        Ok(self.queue.pop_front())
    }

    fn dirty(&mut self, record: DefaultRecord, msg: &str) {
        self.dirty.push((record, msg.to_owned()));
    }
}

fn make_doc_record(id: &str, name: &str, count: i64, tags: &str, meta_json: &str) -> DefaultRecord {
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_string(Some(id)));
    rec.add_column(Column::from_string(Some(name)));
    rec.add_column(Column::from_i64(Some(count)));
    rec.add_column(Column::from_string(Some(tags)));
    rec.add_column(Column::from_string(Some(meta_json)));
    rec
}

#[test]
fn bulk_write_and_multipage_scroll_read_roundtrip() -> TestResult {
    let server = MockEsServer::start(MockState::default())?;

    let writer_cfg = Configuration::from_value(json!({
        "endpoint": server.endpoint(),
        "index": "orders",
        "cleanup": false,
        "actionType": "index",
        "idColumn": "doc_id",
        "batchSize": 2,
        "column": [
            {"name": "doc_id", "type": "keyword"},
            {"name": "title", "type": "text"},
            {"name": "qty", "type": "long"},
            {"name": "tags", "type": "keyword", "array": true, "splitter": ","},
            {"name": "meta", "type": "object"}
        ]
    }));

    let mut w_job = EsWriterJob::new(writer_cfg);
    w_job.init()?;
    w_job.prepare(&NoopLogger)?;
    let w_slices = w_job.split(1)?;
    let mut w_task = EsWriterTask::new(w_slices[0].clone())?;
    w_task.prepare()?;

    let records = vec![
        make_doc_record("d1", "first", 10, "a,b", r#"{"tag":"alpha"}"#),
        make_doc_record("d2", "second", 20, "c", r#"{"tag":"beta"}"#),
        make_doc_record("d3", "third", 30, "d,e", r#"{"tag":"gamma"}"#),
    ];
    let mut stream = VecStream::new(records);
    w_task.start_write(&mut stream, &NoopLogger)?;
    w_task.post()?;
    w_job.post(&NoopLogger)?;
    assert!(stream.dirty.is_empty());

    // Read back with batchSize=2 and scroll="1m" to force 2 scroll pages + clear_scroll
    let reader_cfg = Configuration::from_value(json!({
        "endpoint": server.endpoint(),
        "index": "orders",
        "scroll": "1m",
        "batchSize": 2,
        "query": {"query": {"match_all": {}}},
        "column": ["_id", "_index", "_score", "title", "qty", "meta.tag"]
    }));

    let mut r_job = EsReaderJob::new(reader_cfg);
    r_job.init()?;
    r_job.prepare(&NoopLogger)?;
    let r_slices = r_job.split(1)?;
    let r_task = EsReaderTask::new(r_slices[0].clone())?;
    let mut emitter = VecEmitter::default();
    r_task.start_read(&mut emitter, &NoopLogger)?;
    r_job.post(&NoopLogger)?;

    assert_eq!(emitter.records.len(), 3);
    assert_eq!(
        emitter.records[0]
            .get_column(0)
            .and_then(|c| c.as_string().ok().flatten()),
        Some("d1".to_owned())
    );
    assert_eq!(
        emitter.records[0]
            .get_column(1)
            .and_then(|c| c.as_string().ok().flatten()),
        Some("orders".to_owned())
    );
    assert_eq!(
        emitter.records[0]
            .get_column(2)
            .and_then(|c| c.as_double().ok().flatten()),
        Some(1.5)
    );
    assert_eq!(
        emitter.records[0]
            .get_column(3)
            .and_then(|c| c.as_string().ok().flatten()),
        Some("first".to_owned())
    );
    assert_eq!(
        emitter.records[0]
            .get_column(4)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(10)
    );
    assert_eq!(
        emitter.records[0]
            .get_column(5)
            .and_then(|c| c.as_string().ok().flatten()),
        Some("alpha".to_owned())
    );
    assert_eq!(
        emitter.records[2]
            .get_column(5)
            .and_then(|c| c.as_string().ok().flatten()),
        Some("gamma".to_owned())
    );

    let state = server
        .state
        .lock()
        .map_err(|_| "mock state lock poisoned")?;
    assert!(
        state
            .requests
            .iter()
            .any(|(m, t, _)| m == "POST" && t == "/_search/scroll"),
        "expected multi-page POST /_search/scroll"
    );
    assert_eq!(state.cleared_scrolls, vec!["scroll_orders_1".to_owned()]);
    Ok(())
}

#[test]
fn writer_cleanup_deletes_and_recreates_existing_index() -> TestResult {
    let mut initial = MockState::default();
    let mut existing_docs = BTreeMap::new();
    existing_docs.insert("stale".to_owned(), json!({"title": "old"}));
    initial.indices.insert("logs".to_owned(), existing_docs);

    let server = MockEsServer::start(initial)?;
    let cfg = Configuration::from_value(json!({
        "endpoint": server.endpoint(),
        "index": "logs",
        "cleanup": true,
        "column": [
            {"name": "title", "type": "keyword"}
        ]
    }));

    let mut job = EsWriterJob::new(cfg);
    job.init()?;
    job.prepare(&NoopLogger)?;

    let state = server
        .state
        .lock()
        .map_err(|_| "mock state lock poisoned")?;
    assert!(
        state
            .requests
            .iter()
            .any(|(m, t, _)| m == "DELETE" && t == "/logs")
    );
    assert!(
        state
            .requests
            .iter()
            .any(|(m, t, _)| m == "PUT" && t == "/logs")
    );
    let docs = state.indices.get("logs");
    assert!(docs.is_some_and(BTreeMap::is_empty));
    Ok(())
}

#[test]
fn basic_and_api_key_auth_headers_are_sent_correctly() -> TestResult {
    let expected_basic = format!("Basic {}", BASE64_STANDARD.encode(b"elastic:s3cr3t"));
    let mut initial = MockState {
        required_auth: Some(expected_basic.clone()),
        ..Default::default()
    };
    initial
        .indices
        .insert("secure_idx".to_owned(), BTreeMap::new());

    let server = MockEsServer::start(initial)?;
    let cfg = Configuration::from_value(json!({
        "endpoint": server.endpoint(),
        "index": "secure_idx",
        "username": "elastic",
        "password": "s3cr3t",
        "column": ["_id"]
    }));

    let mut job = EsReaderJob::new(cfg);
    job.init()?;
    job.prepare(&NoopLogger)?;

    {
        let state = server
            .state
            .lock()
            .map_err(|_| "mock state lock poisoned")?;
        assert!(
            state
                .requests
                .iter()
                .all(|(_, _, auth)| auth.as_deref() == Some(expected_basic.as_str()))
        );
    }

    // Verify ApiKey encoding for raw "id:secret"
    let expected_api = format!("ApiKey {}", BASE64_STANDARD.encode(b"key_id:key_secret"));
    {
        let mut state = server
            .state
            .lock()
            .map_err(|_| "mock state lock poisoned")?;
        state.required_auth = Some(expected_api);
    }
    let mut api_cfg = EsConfig::new(server.endpoint());
    api_cfg.api_key = Some("key_id:key_secret".to_owned());
    let client = EsClient::new(api_cfg)?;
    assert!(client.index_exists("secure_idx")?);
    Ok(())
}

#[test]
fn partial_bulk_item_error_routes_to_dirty_collector() -> TestResult {
    let initial = MockState {
        fail_bulk_ids: vec!["bad_doc".to_owned()],
        ..Default::default()
    };
    let server = MockEsServer::start(initial)?;

    let cfg = Configuration::from_value(json!({
        "endpoint": server.endpoint(),
        "index": "events",
        "idColumn": "id",
        "batchSize": 10,
        "column": [
            {"name": "id", "type": "keyword"},
            {"name": "msg", "type": "text"}
        ]
    }));

    let mut job = EsWriterJob::new(cfg);
    job.init()?;
    job.prepare(&NoopLogger)?;
    let slices = job.split(1)?;
    let mut task = EsWriterTask::new(slices[0].clone())?;
    task.prepare()?;

    let mut r_ok = DefaultRecord::new();
    r_ok.add_column(Column::from_string(Some("good_doc")));
    r_ok.add_column(Column::from_string(Some("ok")));

    let mut r_bad = DefaultRecord::new();
    r_bad.add_column(Column::from_string(Some("bad_doc")));
    r_bad.add_column(Column::from_string(Some("broken")));

    let mut stream = VecStream::new(vec![r_ok, r_bad]);
    task.start_write(&mut stream, &NoopLogger)?;

    assert_eq!(stream.dirty.len(), 1);
    assert!(stream.dirty[0].1.contains("400"));
    assert!(stream.dirty[0].1.contains("rejected doc bad_doc"));

    let state = server
        .state
        .lock()
        .map_err(|_| "mock state lock poisoned")?;
    let docs = state.indices.get("events");
    assert!(docs.is_some_and(|m| m.contains_key("good_doc") && !m.contains_key("bad_doc")));
    Ok(())
}

#[test]
fn http_401_and_500_fail_closed_with_exact_error_codes() -> TestResult {
    // 401 -> PermissionError
    let state_401 = MockState {
        forced_status: Some(401),
        ..Default::default()
    };
    let server_401 = MockEsServer::start(state_401)?;
    let client_401 = EsClient::new(EsConfig::new(server_401.endpoint()))?;
    let err_401 = client_401.index_exists("any_idx");
    assert!(err_401.is_err());
    if let Err(err) = err_401 {
        assert_eq!(err.error_code(), ErrorCode::PermissionError);
    }

    // 500 -> ExecuteFail
    let state_500 = MockState {
        forced_status: Some(500),
        ..Default::default()
    };
    let server_500 = MockEsServer::start(state_500)?;
    let client_500 = EsClient::new(EsConfig::new(server_500.endpoint()))?;
    let err_500 = client_500.search_scroll_init("any_idx", &json!({}), Some("1m"));
    assert!(err_500.is_err());
    if let Err(err) = err_500 {
        assert_eq!(err.error_code(), ErrorCode::ExecuteFail);
    }
    Ok(())
}
