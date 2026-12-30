use std::collections::{HashMap, VecDeque};
use std::error::Error;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_olap_http::{
    DatabendReaderJob, DatabendReaderTask, DatabendWriterJob, DatabendWriterTask, DorisWriterJob,
    DorisWriterTask, NoopLogger, RecordEmitter, RecordStream, StarRocksWriterJob,
    StarRocksWriterTask, parse_delimiter, serialize_csv_row, serialize_json_row,
};
use serde_json::{Value, json};

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Debug, Clone)]
struct CapturedRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: String,
}

#[derive(Default)]
struct VecEmitter {
    records: Vec<DefaultRecord>,
}

impl RecordEmitter for VecEmitter {
    fn send(&mut self, record: DefaultRecord) -> Result<(), AddaxException> {
        self.records.push(record);
        Ok(())
    }

    fn dirty(&mut self, _record: Option<DefaultRecord>, _msg: &str) {}
}

struct VecStream {
    queue: VecDeque<DefaultRecord>,
}

impl VecStream {
    fn new(records: Vec<DefaultRecord>) -> Self {
        Self {
            queue: VecDeque::from(records),
        }
    }
}

impl RecordStream for VecStream {
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException> {
        Ok(self.queue.pop_front())
    }

    fn dirty(&mut self, _record: DefaultRecord, _msg: &str) {}
}

type CapturedRequests = Arc<Mutex<Vec<CapturedRequest>>>;
type MockServerHandle = (String, CapturedRequests, JoinHandle<()>);

fn spawn_mock_server<F>(
    expected_requests: usize,
    handler: F,
) -> Result<MockServerHandle, Box<dyn Error>>
where
    F: Fn(&CapturedRequest) -> (u16, String) + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let captured = Arc::new(Mutex::new(Vec::new()));
    let captured_bg = Arc::clone(&captured);

    let handle = thread::spawn(move || {
        for _ in 0..expected_requests {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let req = read_http_request(&mut stream);
            let (status_code, resp_body) = handler(&req);
            if let Ok(mut guard) = captured_bg.lock() {
                guard.push(req);
            }
            let reason = match status_code {
                200 => "OK",
                401 => "Unauthorized",
                403 => "Forbidden",
                500 => "Internal Server Error",
                _ => "Status",
            };
            let resp_bytes = resp_body.as_bytes();
            let raw_resp = format!(
                "HTTP/1.1 {status_code} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                resp_bytes.len(),
                resp_body
            );
            let _ = stream.write_all(raw_resp.as_bytes());
            let _ = stream.flush();
        }
    });

    Ok((format!("{}:{}", addr.ip(), addr.port()), captured, handle))
}

fn read_http_request(stream: &mut std::net::TcpStream) -> CapturedRequest {
    let mut reader = BufReader::new(stream);
    let mut request_line = String::new();
    let _ = reader.read_line(&mut request_line);
    let parts: Vec<&str> = request_line.split_whitespace().collect();
    let method = parts.first().copied().unwrap_or("").to_owned();
    let path = parts.get(1).copied().unwrap_or("").to_owned();

    let mut headers = HashMap::new();
    let mut content_length: usize = 0;
    loop {
        let mut line = String::new();
        let bytes = reader.read_line(&mut line).unwrap_or(0);
        if bytes == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().to_owned();
            if key == "content-length" {
                content_length = val.parse().unwrap_or(0);
            }
            headers.insert(key, val);
        }
    }

    let mut body_bytes = vec![0u8; content_length];
    if content_length > 0 {
        let _ = reader.read_exact(&mut body_bytes);
    }
    let body = String::from_utf8_lossy(&body_bytes).into_owned();

    CapturedRequest {
        method,
        path,
        headers,
        body,
    }
}

fn basic_auth(user: &str, pass: &str) -> String {
    format!(
        "Basic {}",
        BASE64_STANDARD.encode(format!("{user}:{pass}").as_bytes())
    )
}

fn make_record(id: i64, name: Option<&str>, active: bool) -> DefaultRecord {
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(id)));
    match name {
        Some(n) => rec.add_column(Column::from_string(Some(n))),
        None => rec.add_column(Column::null_string()),
    }
    rec.add_column(Column::from_bool(Some(active)));
    rec
}

#[test]
fn parse_delimiter_handles_hex_escapes_and_plain_strings() {
    assert_eq!(parse_delimiter("\\x01"), "\u{0001}");
    assert_eq!(parse_delimiter("\\X01"), "\u{0001}");
    assert_eq!(parse_delimiter("\\x0102"), "\u{0001}\u{0002}");
    assert_eq!(parse_delimiter("\\t"), "\t");
    assert_eq!(parse_delimiter("\\n"), "\n");
    assert_eq!(parse_delimiter("\\r\\n"), "\r\n");
    assert_eq!(parse_delimiter(","), ",");
    assert_eq!(parse_delimiter("||"), "||");
    assert_eq!(parse_delimiter("\\x01,\\x02"), "\u{0001},\u{0002}");
    assert_eq!(parse_delimiter(""), "");
}

#[test]
fn row_serializers_cover_diverse_column_types() -> TestResult {
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(42)));
    rec.add_column(Column::from_f64(Some(3.5))?);
    rec.add_column(Column::from_bool(Some(true)));
    rec.add_column(Column::from_bytes(Some(b"hi".to_vec())));
    rec.add_column(Column::from_string(Some("hello")));
    rec.add_column(Column::null_string());

    let csv = serialize_csv_row(&rec, "\\x01")?;
    assert_eq!(
        csv,
        "42\u{0001}3.5\u{0001}1\u{0001}aGk=\u{0001}hello\u{0001}\\N"
    );

    let cols: Vec<String> = ["id", "score", "flag", "raw", "msg", "empty"]
        .into_iter()
        .map(ToOwned::to_owned)
        .collect();
    let json_row = serialize_json_row(&rec, &cols)?;
    let parsed: Value = serde_json::from_str(&json_row)?;
    assert_eq!(parsed["id"], json!(42));
    assert_eq!(parsed["score"], json!(3.5));
    assert_eq!(parsed["flag"], json!(true));
    assert_eq!(parsed["raw"], json!("aGk="));
    assert_eq!(parsed["msg"], json!("hello"));
    assert!(parsed["empty"].is_null());
    Ok(())
}

#[test]
fn doris_writer_csv_stream_load_success() -> TestResult {
    let (host, captured, handle) = spawn_mock_server(1, |_req| {
        (
            200,
            json!({
                "TxnId": 1001,
                "Label": "mock",
                "Status": "Success",
                "Message": "OK",
                "NumberTotalRows": 2,
                "NumberLoadedRows": 2
            })
            .to_string(),
        )
    })?;

    let cfg = Configuration::from_value(json!({
        "loadUrl": [host],
        "username": "root",
        "password": "secret",
        "connection": {
            "selectedDatabase": "analytics",
            "table": ["events"]
        },
        "column": ["id", "name", "active"],
        "loadProps": {
            "format": "csv",
            "column_separator": "\\x01"
        },
        "maxBatchRows": 10,
        "lineDelimiter": "\\n"
    }));

    let mut job = DorisWriterJob::new(cfg);
    job.init()?;
    job.prepare(&NoopLogger)?;
    let splits = job.split(1)?;
    assert_eq!(splits.len(), 1);

    let mut task = DorisWriterTask::new(splits[0].clone())?;
    task.prepare()?;
    let mut stream = VecStream::new(vec![
        make_record(1, Some("alice"), true),
        make_record(2, None, false),
    ]);
    task.start_write(&mut stream, &NoopLogger)?;
    task.post(&NoopLogger)?;
    job.post(&NoopLogger)?;

    handle.join().map_err(|_| "mock server thread panicked")?;

    let reqs = captured.lock().map_err(|_| "lock poisoned")?;
    assert_eq!(reqs.len(), 1);
    let req = &reqs[0];
    assert_eq!(req.method, "PUT");
    assert_eq!(req.path, "/api/analytics/events/_stream_load");
    assert_eq!(
        req.headers.get("authorization").map(String::as_str),
        Some(basic_auth("root", "secret").as_str())
    );
    assert_eq!(req.headers.get("format").map(String::as_str), Some("csv"));
    assert_eq!(
        req.headers.get("column_separator").map(String::as_str),
        Some("\\x01")
    );
    assert_eq!(
        req.headers.get("columns").map(String::as_str),
        Some("`id`,`name`,`active`")
    );
    assert!(!req.headers.contains_key("expect"));
    assert!(
        req.headers
            .get("label")
            .is_some_and(|l| l.starts_with("addax_doris_writer_"))
    );
    assert_eq!(req.body, "1\u{0001}alice\u{0001}1\n2\u{0001}\\N\u{0001}0\n");
    assert_eq!(task.written_rows(), 2);
    assert_eq!(task.flushed_batches(), 1);
    Ok(())
}

#[test]
fn doris_writer_json_stream_load_and_fail_closed() -> TestResult {
    // 1. JSON success
    let (host_ok, captured_ok, handle_ok) = spawn_mock_server(1, |_req| {
        (
            200,
            json!({
                "Status": "Success",
                "Message": "OK",
                "NumberLoadedRows": 2
            })
            .to_string(),
        )
    })?;

    let cfg_ok = Configuration::from_value(json!({
        "endpoint": format!("http://{host_ok}"),
        "username": "doris_u",
        "password": "pw",
        "connection": [{
            "selectedDatabase": "db1",
            "table": ["t1"]
        }],
        "column": ["id", "name", "active"],
        "loadProps": {
            "format": "json",
            "strip_outer_array": "true"
        },
        "batchSize": 100
    }));

    let mut task = DorisWriterTask::new(cfg_ok)?;
    task.prepare()?;
    let mut stream = VecStream::new(vec![
        make_record(10, Some("bob"), true),
        make_record(20, None, false),
    ]);
    task.start_write(&mut stream, &NoopLogger)?;
    task.post(&NoopLogger)?;
    handle_ok.join().map_err(|_| "mock server panicked")?;

    let reqs = captured_ok.lock().map_err(|_| "lock poisoned")?;
    assert_eq!(reqs.len(), 1);
    assert_eq!(
        reqs[0].headers.get("format").map(String::as_str),
        Some("json")
    );
    assert_eq!(
        reqs[0].headers.get("strip_outer_array").map(String::as_str),
        Some("true")
    );
    let body_json: Value = serde_json::from_str(&reqs[0].body)?;
    assert_eq!(
        body_json,
        json!([
            {"id": 10, "name": "bob", "active": true},
            {"id": 20, "name": null, "active": false}
        ])
    );

    // 2. Status == "Fail" must fail closed with ExecuteFail
    let (host_fail, _cap_fail, handle_fail) = spawn_mock_server(1, |_req| {
        (
            200,
            json!({
                "Status": "Fail",
                "Message": "too many filtered rows"
            })
            .to_string(),
        )
    })?;
    let cfg_fail = Configuration::from_value(json!({
        "loadUrl": [host_fail],
        "username": "root",
        "password": "",
        "connection": {"selectedDatabase": "db1", "table": ["t1"]},
        "column": ["id", "name", "active"],
        "loadProps": {"format": "json"}
    }));
    let mut fail_task = DorisWriterTask::new(cfg_fail)?;
    let mut fail_stream = VecStream::new(vec![make_record(1, Some("x"), true)]);
    let err = fail_task.start_write(&mut fail_stream, &NoopLogger);
    handle_fail.join().map_err(|_| "mock server panicked")?;
    assert!(err.is_err());
    if let Err(e) = err {
        assert_eq!(e.error_code(), ErrorCode::ExecuteFail);
    }

    // 3. HTTP 401 must fail closed with PermissionError
    let (host_auth, _cap_auth, handle_auth) = spawn_mock_server(1, |_req| {
        (401, json!({"error": "invalid credentials"}).to_string())
    })?;
    let cfg_auth = Configuration::from_value(json!({
        "loadUrl": [host_auth],
        "username": "bad",
        "password": "bad",
        "connection": {"selectedDatabase": "db1", "table": ["t1"]},
        "column": ["id", "name", "active"]
    }));
    let mut auth_task = DorisWriterTask::new(cfg_auth)?;
    let mut auth_stream = VecStream::new(vec![make_record(1, Some("x"), true)]);
    let auth_err = auth_task.start_write(&mut auth_stream, &NoopLogger);
    handle_auth.join().map_err(|_| "mock server panicked")?;
    assert!(auth_err.is_err());
    if let Err(e) = auth_err {
        assert_eq!(e.error_code(), ErrorCode::PermissionError);
    }
    Ok(())
}

#[test]
fn starrocks_writer_json_stream_load_batches_and_publish_timeout() -> TestResult {
    let call_counter = Arc::new(Mutex::new(0usize));
    let call_counter_bg = Arc::clone(&call_counter);
    let (host, captured, handle) = spawn_mock_server(2, move |_req| {
        let mut count = call_counter_bg.lock().unwrap_or_else(|e| e.into_inner());
        *count += 1;
        let status = if *count == 1 {
            "Success"
        } else {
            "Publish Timeout"
        };
        (
            200,
            json!({
                "Status": status,
                "Message": "OK"
            })
            .to_string(),
        )
    })?;

    let cfg = Configuration::from_value(json!({
        "loadUrl": [host],
        "username": "sr_user",
        "password": "sr_pass",
        "database": "sr_db",
        "table": "orders",
        "column": ["id", "name", "active"],
        "loadProps": {
            "format": "json",
            "strip_outer_array": "true"
        },
        "maxBatchRows": 2,
        "maxBatchByteSize": 1048576
    }));

    let mut job = StarRocksWriterJob::new(cfg);
    job.init()?;
    job.prepare(&NoopLogger)?;
    let splits = job.split(1)?;

    let mut task = StarRocksWriterTask::new(splits[0].clone())?;
    task.prepare()?;
    let mut stream = VecStream::new(vec![
        make_record(1, Some("order-1"), true),
        make_record(2, Some("order-2"), false),
        make_record(3, Some("order-3"), true),
    ]);
    task.start_write(&mut stream, &NoopLogger)?;
    task.post(&NoopLogger)?;
    job.post(&NoopLogger)?;

    handle.join().map_err(|_| "mock server panicked")?;

    let reqs = captured.lock().map_err(|_| "lock poisoned")?;
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[0].method, "PUT");
    assert_eq!(reqs[0].path, "/api/sr_db/orders/_stream_load");
    assert_eq!(
        reqs[0].headers.get("authorization").map(String::as_str),
        Some(basic_auth("sr_user", "sr_pass").as_str())
    );
    assert!(
        reqs[0]
            .headers
            .get("label")
            .is_some_and(|l| l.starts_with("addax_starrocks_writer_"))
    );

    let batch1: Value = serde_json::from_str(&reqs[0].body)?;
    let batch2: Value = serde_json::from_str(&reqs[1].body)?;
    assert_eq!(batch1.as_array().map(Vec::len), Some(2));
    assert_eq!(batch2.as_array().map(Vec::len), Some(1));
    assert_eq!(task.flushed_batches(), 2);
    assert_eq!(task.written_rows(), 3);
    Ok(())
}

#[test]
fn databend_writer_and_reader_multipage_roundtrip_and_fail_closed() -> TestResult {
    // 1. Writer (preSql + 1 batched INSERT + postSql = 3 requests) + Reader (POST + GET page 2 = 2 requests) = 5 requests
    let (host, captured, handle) = spawn_mock_server(5, |req| {
        if req.method == "POST" && req.path == "/v1/query" {
            let parsed: Value = serde_json::from_str(&req.body).unwrap_or(Value::Null);
            let sql = parsed["sql"].as_str().unwrap_or("");
            if sql.starts_with("SELECT") {
                return (
                    200,
                    json!({
                        "id": "q1",
                        "schema": [
                            {"name": "id", "type": "Int64"},
                            {"name": "name", "type": "String"},
                            {"name": "active", "type": "Boolean"}
                        ],
                        "data": [
                            ["1", "O'Reilly", "true"],
                            ["2", null, "false"]
                        ],
                        "next_uri": "/v1/query/q1/page/2",
                        "state": "Running"
                    })
                    .to_string(),
                );
            }
            return (
                200,
                json!({
                    "id": "exec1",
                    "schema": [],
                    "data": [],
                    "state": "Succeeded"
                })
                .to_string(),
            );
        }
        if req.method == "GET" && req.path == "/v1/query/q1/page/2" {
            return (
                200,
                json!({
                    "id": "q1",
                    "schema": [
                        {"name": "id", "type": "Int64"},
                        {"name": "name", "type": "String"},
                        {"name": "active", "type": "Boolean"}
                    ],
                    "data": [
                        ["3", "charlie", "true"]
                    ],
                    "next_uri": null,
                    "state": "Succeeded"
                })
                .to_string(),
            );
        }
        (500, json!({"error": "unexpected route"}).to_string())
    })?;

    let endpoint = format!("http://{host}");

    // DatabendWriterJob + Task
    let w_cfg = Configuration::from_value(json!({
        "endpoint": endpoint,
        "database": "default",
        "username": "db_user",
        "password": "db_pass",
        "table": "metrics",
        "column": ["id", "name", "active"],
        "batchSize": 10,
        "preSql": ["TRUNCATE TABLE @table"],
        "postSql": ["OPTIMIZE TABLE @table"]
    }));

    let mut w_job = DatabendWriterJob::new(w_cfg);
    w_job.init()?;
    w_job.prepare(&NoopLogger)?;
    let w_splits = w_job.split(1)?;

    let mut w_task = DatabendWriterTask::new(w_splits[0].clone())?;
    w_task.prepare()?;
    let mut stream = VecStream::new(vec![
        make_record(1, Some("O'Reilly"), true),
        make_record(2, None, false),
        make_record(3, Some("charlie"), true),
    ]);
    w_task.start_write(&mut stream, &NoopLogger)?;
    w_task.post(&NoopLogger)?;
    w_job.post(&NoopLogger)?;

    assert_eq!(w_task.written_rows(), 3);
    assert_eq!(w_task.flushed_batches(), 1);

    // DatabendReaderJob + Task
    let r_cfg = Configuration::from_value(json!({
        "endpoint": format!("http://{host}"),
        "database": "default",
        "username": "db_user",
        "password": "db_pass",
        "table": "metrics",
        "column": ["id", "name", "active"],
        "where": "id > 0"
    }));

    let mut r_job = DatabendReaderJob::new(r_cfg);
    r_job.init()?;
    r_job.prepare(&NoopLogger)?;
    let r_splits = r_job.split(1)?;

    let mut r_task = DatabendReaderTask::new(r_splits[0].clone())?;
    r_task.prepare()?;
    let mut emitter = VecEmitter::default();
    r_task.start_read(&mut emitter, &NoopLogger)?;
    r_task.post(&NoopLogger)?;
    r_job.post(&NoopLogger)?;

    handle.join().map_err(|_| "mock server panicked")?;

    assert_eq!(emitter.records.len(), 3);
    assert_eq!(
        emitter.records[0]
            .get_column(0)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(1)
    );
    assert_eq!(
        emitter.records[0]
            .get_column(1)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("O'Reilly")
    );
    assert_eq!(
        emitter.records[0]
            .get_column(2)
            .and_then(|c| c.as_boolean().ok().flatten()),
        Some(true)
    );
    assert!(
        emitter.records[1]
            .get_column(1)
            .is_some_and(Column::is_null)
    );
    assert_eq!(
        emitter.records[2]
            .get_column(0)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(3)
    );

    let reqs = captured.lock().map_err(|_| "lock poisoned")?;
    assert_eq!(reqs.len(), 5);
    assert_eq!(
        reqs[0].headers.get("authorization").map(String::as_str),
        Some(basic_auth("db_user", "db_pass").as_str())
    );
    let pre_sql: Value = serde_json::from_str(&reqs[0].body)?;
    assert_eq!(pre_sql["sql"], json!("TRUNCATE TABLE metrics"));

    let insert_sql: Value = serde_json::from_str(&reqs[1].body)?;
    assert_eq!(
        insert_sql["sql"],
        json!(
            "INSERT INTO metrics (id, name, active) VALUES (1, 'O''Reilly', true), (2, NULL, false), (3, 'charlie', true)"
        )
    );

    let post_sql: Value = serde_json::from_str(&reqs[2].body)?;
    assert_eq!(post_sql["sql"], json!("OPTIMIZE TABLE metrics"));

    let select_sql: Value = serde_json::from_str(&reqs[3].body)?;
    assert_eq!(
        select_sql["sql"],
        json!("SELECT id, name, active FROM metrics WHERE id > 0")
    );
    assert_eq!(reqs[4].method, "GET");
    assert_eq!(reqs[4].path, "/v1/query/q1/page/2");

    // 2. HTTP 401 fail-closed -> PermissionError
    let (host_401, _c1, handle_401) = spawn_mock_server(1, |_req| {
        (401, json!({"error": "unauthorized"}).to_string())
    })?;
    let r_401 = DatabendReaderTask::new(Configuration::from_value(json!({
        "endpoint": format!("http://{host_401}"),
        "username": "bad",
        "password": "bad",
        "querySql": "SELECT 1"
    })))?;
    let mut e1 = VecEmitter::default();
    let res_401 = r_401.start_read(&mut e1, &NoopLogger);
    handle_401.join().map_err(|_| "mock server panicked")?;
    assert!(res_401.is_err());
    if let Err(err) = res_401 {
        assert_eq!(err.error_code(), ErrorCode::PermissionError);
    }

    // 3. HTTP 500 fail-closed -> ExecuteFail
    let (host_500, _c2, handle_500) = spawn_mock_server(1, |_req| {
        (500, json!({"error": "internal server error"}).to_string())
    })?;
    let r_500 = DatabendReaderTask::new(Configuration::from_value(json!({
        "endpoint": format!("http://{host_500}"),
        "username": "root",
        "password": "",
        "querySql": "SELECT 1"
    })))?;
    let mut e2 = VecEmitter::default();
    let res_500 = r_500.start_read(&mut e2, &NoopLogger);
    handle_500.join().map_err(|_| "mock server panicked")?;
    assert!(res_500.is_err());
    if let Err(err) = res_500 {
        assert_eq!(err.error_code(), ErrorCode::ExecuteFail);
    }

    Ok(())
}
