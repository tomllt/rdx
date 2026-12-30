use std::collections::{HashMap, VecDeque};
use std::error::Error;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use rdx_bigquery::{
    BigQueryCell, BigQueryFieldSchema, BigQueryReaderJob, BigQueryReaderTask, BigQueryWriterJob,
    BigQueryWriterTask, NoopLogger, RecordEmitter, RecordStream, bq_cell_to_column,
    column_to_bq_json,
};
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord, TimestampValue};
use serde_json::{Map, Value, json};

type TestResult = Result<(), Box<dyn Error>>;
type CapturedRequests = Arc<Mutex<Vec<CapturedRequest>>>;
type MockServerHandle = (String, CapturedRequests, JoinHandle<()>);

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
    dirty_records: Vec<(DefaultRecord, String)>,
}

impl VecStream {
    fn new(records: Vec<DefaultRecord>) -> Self {
        Self {
            queue: VecDeque::from(records),
            dirty_records: Vec::new(),
        }
    }
}

impl RecordStream for VecStream {
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException> {
        Ok(self.queue.pop_front())
    }

    fn dirty(&mut self, record: DefaultRecord, msg: &str) {
        self.dirty_records.push((record, msg.to_owned()));
    }
}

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

    Ok((
        format!("http://{}:{}", addr.ip(), addr.port()),
        captured,
        handle,
    ))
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

fn bq_value_to_cell(val: Option<&Value>) -> Value {
    match val {
        None | Some(Value::Null) => json!({ "v": null }),
        Some(Value::String(s)) => json!({ "v": s }),
        Some(Value::Bool(b)) => json!({ "v": if *b { "true" } else { "false" } }),
        Some(Value::Number(n)) => json!({ "v": n.to_string() }),
        Some(other) => json!({ "v": other }),
    }
}

fn map_to_bq_row(row: &Map<String, Value>, cols: &[&str]) -> Value {
    let cells: Vec<Value> = cols
        .iter()
        .map(|col| bq_value_to_cell(row.get(*col)))
        .collect();
    json!({ "f": cells })
}

fn make_full_record(
    id: i64,
    name: Option<&str>,
    score: f64,
    active: bool,
    ts_secs: i64,
    payload: &[u8],
    amount: &str,
) -> Result<DefaultRecord, Box<dyn Error>> {
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(id)));
    match name {
        Some(s) => rec.add_column(Column::from_string(Some(s))),
        None => rec.add_column(Column::null_string()),
    }
    rec.add_column(Column::from_f64(Some(score))?);
    rec.add_column(Column::from_bool(Some(active)));
    rec.add_column(Column::from_timestamp(Some(
        TimestampValue::from_seconds_nanos(ts_secs, 123_000_000),
    )));
    rec.add_column(Column::from_bytes(Some(payload.to_vec())));
    rec.add_column(Column::from_double_str(Some(amount)));
    Ok(rec)
}

#[test]
fn bigquery_insert_all_to_multipage_query_roundtrip_and_bearer_auth() -> TestResult {
    let stored_rows: Arc<Mutex<Vec<Map<String, Value>>>> = Arc::new(Mutex::new(Vec::new()));
    let stored_bg = Arc::clone(&stored_rows);

    let cols = [
        "id",
        "name",
        "score",
        "active",
        "created_at",
        "payload",
        "amount",
    ];
    let schema_json = json!({
        "fields": [
            {"name": "id", "type": "INT64"},
            {"name": "name", "type": "STRING"},
            {"name": "score", "type": "FLOAT64"},
            {"name": "active", "type": "BOOL"},
            {"name": "created_at", "type": "TIMESTAMP"},
            {"name": "payload", "type": "BYTES"},
            {"name": "amount", "type": "NUMERIC"}
        ]
    });

    // 2 insertAll batches (batchSize=2 for 3 rows) + 1 POST queries (page 1) + 1 GET queries/{jobId} (page 2) = 4 requests
    let (endpoint, captured, handle) = spawn_mock_server(4, move |req| {
        if req.method == "POST"
            && req.path
                == "/bigquery/v2/projects/demo-proj/datasets/analytics/tables/events/insertAll"
        {
            let parsed: Value = serde_json::from_str(&req.body).unwrap_or(Value::Null);
            if let Some(arr) = parsed.get("rows").and_then(Value::as_array)
                && let Ok(mut guard) = stored_bg.lock()
            {
                for item in arr {
                    if let Some(obj) = item.get("json").and_then(Value::as_object) {
                        guard.push(obj.clone());
                    }
                }
            }
            return (200, json!({}).to_string());
        }

        if req.method == "POST" && req.path == "/bigquery/v2/projects/demo-proj/queries" {
            let rows_slice: Vec<Value> = stored_bg
                .lock()
                .map(|g| g.iter().take(2).map(|r| map_to_bq_row(r, &cols)).collect())
                .unwrap_or_default();
            return (
                200,
                json!({
                    "jobReference": {
                        "projectId": "demo-proj",
                        "jobId": "job-roundtrip-1"
                    },
                    "schema": schema_json,
                    "rows": rows_slice,
                    "pageToken": "page-token-2",
                    "totalRows": "3",
                    "jobComplete": true
                })
                .to_string(),
            );
        }

        if req.method == "GET"
            && req
                .path
                .starts_with("/bigquery/v2/projects/demo-proj/queries/job-roundtrip-1?")
            && req.path.contains("pageToken=page-token-2")
        {
            let rows_slice: Vec<Value> = stored_bg
                .lock()
                .map(|g| g.iter().skip(2).map(|r| map_to_bq_row(r, &cols)).collect())
                .unwrap_or_default();
            return (
                200,
                json!({
                    "jobReference": {
                        "projectId": "demo-proj",
                        "jobId": "job-roundtrip-1"
                    },
                    "rows": rows_slice,
                    "totalRows": "3",
                    "jobComplete": true
                })
                .to_string(),
            );
        }

        (500, json!({"error": "unexpected route"}).to_string())
    })?;

    let token = "ya29.test-bq-bearer-token";

    // 1. Write 3 records in 2 batches via BigQueryWriter
    let writer_cfg = Configuration::from_value(json!({
        "endpoint": endpoint,
        "project": "demo-proj",
        "dataset": "analytics",
        "table": "events",
        "column": ["id", "name", "score", "active", "created_at", "payload", "amount"],
        "accessToken": token,
        "batchSize": 2,
        "writeDisposition": "WRITE_APPEND"
    }));

    let mut w_job = BigQueryWriterJob::new(writer_cfg);
    w_job.init()?;
    w_job.prepare(&NoopLogger)?;
    let w_splits = w_job.split(1)?;
    assert_eq!(w_splits.len(), 1);

    let mut w_task = BigQueryWriterTask::new(w_splits[0].clone())?;
    w_task.prepare()?;
    let mut stream = VecStream::new(vec![
        make_full_record(1, Some("alice"), 9.5, true, 1_700_000_000, b"hi", "123.45")?,
        make_full_record(2, None, -2.25, false, 1_700_000_100, b"\x00\xff", "0.001")?,
        make_full_record(
            3,
            Some("charlie"),
            42.0,
            true,
            1_700_000_200,
            b"ok!",
            "99999.99",
        )?,
    ]);
    w_task.start_write(&mut stream, &NoopLogger)?;
    w_task.post(&NoopLogger)?;
    w_job.post(&NoopLogger)?;

    assert_eq!(w_task.written_rows(), 3);
    assert_eq!(w_task.dirty_rows(), 0);
    assert_eq!(w_task.flushed_batches(), 2);
    assert!(stream.dirty_records.is_empty());

    // 2. Read back across 2 pages via BigQueryReader
    let reader_cfg = Configuration::from_value(json!({
        "endpoint": endpoint,
        "project": "demo-proj",
        "dataset": "analytics",
        "table": "events",
        "column": ["id", "name", "score", "active", "created_at", "payload", "amount"],
        "where": "id > 0",
        "accessToken": token,
        "pageSize": 2
    }));

    let mut r_job = BigQueryReaderJob::new(reader_cfg);
    r_job.init()?;
    r_job.prepare(&NoopLogger)?;
    let r_splits = r_job.split(1)?;
    assert_eq!(r_splits.len(), 1);

    let mut r_task = BigQueryReaderTask::new(r_splits[0].clone())?;
    r_task.prepare()?;
    let mut emitter = VecEmitter::default();
    r_task.start_read(&mut emitter, &NoopLogger)?;
    r_task.post(&NoopLogger)?;
    r_job.post(&NoopLogger)?;

    handle.join().map_err(|_| "mock server thread panicked")?;

    // Verify all 4 requests carried the exact Bearer Authorization header
    let reqs = captured.lock().map_err(|_| "lock poisoned")?;
    assert_eq!(reqs.len(), 4);
    for req in reqs.iter() {
        assert_eq!(
            req.headers.get("authorization").map(String::as_str),
            Some("Bearer ya29.test-bq-bearer-token")
        );
    }
    let query_body: Value = serde_json::from_str(&reqs[2].body)?;
    assert_eq!(
        query_body["query"],
        json!(
            "SELECT `id`, `name`, `score`, `active`, `created_at`, `payload`, `amount` FROM `demo-proj.analytics.events` WHERE id > 0"
        )
    );
    assert_eq!(reqs[3].method, "GET");
    assert!(reqs[3].path.contains("pageToken=page-token-2"));

    // Verify all 3 round-tripped records & types
    assert_eq!(emitter.records.len(), 3);

    let r0 = &emitter.records[0];
    assert_eq!(
        r0.get_column(0).and_then(|c| c.as_long().ok().flatten()),
        Some(1)
    );
    assert_eq!(
        r0.get_column(1)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("alice")
    );
    assert_eq!(
        r0.get_column(2).and_then(|c| c.as_double().ok().flatten()),
        Some(9.5)
    );
    assert_eq!(
        r0.get_column(3).and_then(|c| c.as_boolean().ok().flatten()),
        Some(true)
    );
    let ts0 = r0
        .get_column(4)
        .and_then(|c| c.as_timestamp().ok().flatten())
        .ok_or("missing timestamp on row 0")?;
    assert_eq!(ts0.epoch_millis, 1_700_000_000_123);
    assert_eq!(
        r0.get_column(5)
            .and_then(|c| c.as_bytes().ok().flatten())
            .as_deref(),
        Some(b"hi".as_slice())
    );
    assert_eq!(
        r0.get_column(6)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("123.45")
    );

    let r1 = &emitter.records[1];
    assert_eq!(
        r1.get_column(0).and_then(|c| c.as_long().ok().flatten()),
        Some(2)
    );
    assert!(r1.get_column(1).is_some_and(Column::is_null));
    assert_eq!(
        r1.get_column(3).and_then(|c| c.as_boolean().ok().flatten()),
        Some(false)
    );
    assert_eq!(
        r1.get_column(5)
            .and_then(|c| c.as_bytes().ok().flatten())
            .as_deref(),
        Some(b"\x00\xff".as_slice())
    );

    let r2 = &emitter.records[2];
    assert_eq!(
        r2.get_column(0).and_then(|c| c.as_long().ok().flatten()),
        Some(3)
    );
    assert_eq!(
        r2.get_column(1)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("charlie")
    );
    assert_eq!(
        r2.get_column(6)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("99999.99")
    );
    Ok(())
}

#[test]
fn bigquery_writer_routes_partial_insert_errors_to_dirty_collector() -> TestResult {
    let (endpoint, captured, handle) = spawn_mock_server(1, |_req| {
        (
            200,
            json!({
                "insertErrors": [
                    {
                        "index": 1,
                        "errors": [
                            {
                                "reason": "invalid",
                                "location": "score",
                                "message": "Value cannot be converted to FLOAT64"
                            }
                        ]
                    }
                ]
            })
            .to_string(),
        )
    })?;

    let cfg = Configuration::from_value(json!({
        "endpoint": endpoint,
        "project": "demo-proj",
        "dataset": "ds",
        "table": "tbl",
        "column": ["id", "name"],
        "accessToken": "tok-dirty",
        "batchSize": 10
    }));

    let mut row0 = DefaultRecord::new();
    row0.add_column(Column::from_i64(Some(10)));
    row0.add_column(Column::from_string(Some("good-0")));

    let mut row1 = DefaultRecord::new();
    row1.add_column(Column::from_i64(Some(20)));
    row1.add_column(Column::from_string(Some("bad-1")));

    let mut row2 = DefaultRecord::new();
    row2.add_column(Column::from_i64(Some(30)));
    row2.add_column(Column::from_string(Some("good-2")));

    let mut task = BigQueryWriterTask::new(cfg)?;
    task.prepare()?;
    let mut stream = VecStream::new(vec![row0, row1, row2]);
    task.start_write(&mut stream, &NoopLogger)?;
    task.post(&NoopLogger)?;

    handle.join().map_err(|_| "mock server thread panicked")?;

    let reqs = captured.lock().map_err(|_| "lock poisoned")?;
    assert_eq!(reqs.len(), 1);
    assert_eq!(
        reqs[0].headers.get("authorization").map(String::as_str),
        Some("Bearer tok-dirty")
    );

    assert_eq!(task.written_rows(), 2);
    assert_eq!(task.dirty_rows(), 1);
    assert_eq!(stream.dirty_records.len(), 1);
    let (dirty_rec, dirty_msg) = &stream.dirty_records[0];
    assert_eq!(
        dirty_rec
            .get_column(0)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(20)
    );
    assert_eq!(
        dirty_rec
            .get_column(1)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("bad-1")
    );
    assert!(dirty_msg.contains("[invalid]"));
    assert!(dirty_msg.contains("(score)"));
    Ok(())
}

#[test]
fn bigquery_http_401_403_and_500_fail_closed() -> TestResult {
    // 1. Reader HTTP 401 -> PermissionError
    let (ep_401, _c1, h_401) = spawn_mock_server(1, |_req| {
        (
            401,
            json!({"error": {"code": 401, "message": "Invalid Credentials"}}).to_string(),
        )
    })?;
    let r_401 = BigQueryReaderTask::new(Configuration::from_value(json!({
        "endpoint": ep_401,
        "project": "p1",
        "querySql": "SELECT 1",
        "accessToken": "expired-token"
    })))?;
    let mut e1 = VecEmitter::default();
    let res_401 = r_401.start_read(&mut e1, &NoopLogger);
    h_401.join().map_err(|_| "mock server thread panicked")?;
    assert!(matches!(res_401, Err(ref e) if e.error_code() == ErrorCode::PermissionError));

    // 2. Writer HTTP 403 -> PermissionError
    let (ep_403, _c2, h_403) = spawn_mock_server(1, |_req| {
        (
            403,
            json!({"error": {"code": 403, "message": "Access Denied"}}).to_string(),
        )
    })?;
    let mut w_403 = BigQueryWriterTask::new(Configuration::from_value(json!({
        "endpoint": ep_403,
        "project": "p1",
        "dataset": "d1",
        "table": "t1",
        "column": ["id"],
        "accessToken": "no-write-scope"
    })))?;
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(1)));
    let mut s_403 = VecStream::new(vec![rec]);
    let res_403 = w_403.start_write(&mut s_403, &NoopLogger);
    h_403.join().map_err(|_| "mock server thread panicked")?;
    assert!(matches!(res_403, Err(ref e) if e.error_code() == ErrorCode::PermissionError));

    // 3. Reader HTTP 500 -> ExecuteFail
    let (ep_500_r, _c3, h_500_r) = spawn_mock_server(1, |_req| {
        (
            500,
            json!({"error": {"code": 500, "message": "Backend Error"}}).to_string(),
        )
    })?;
    let r_500 = BigQueryReaderTask::new(Configuration::from_value(json!({
        "endpoint": ep_500_r,
        "project": "p1",
        "querySql": "SELECT 1"
    })))?;
    let mut e2 = VecEmitter::default();
    let res_500_r = r_500.start_read(&mut e2, &NoopLogger);
    h_500_r.join().map_err(|_| "mock server thread panicked")?;
    assert!(matches!(res_500_r, Err(ref e) if e.error_code() == ErrorCode::ExecuteFail));

    // 4. Writer HTTP 500 -> ExecuteFail
    let (ep_500_w, _c4, h_500_w) = spawn_mock_server(1, |_req| {
        (
            500,
            json!({"error": {"code": 500, "message": "Internal Error"}}).to_string(),
        )
    })?;
    let mut w_500 = BigQueryWriterTask::new(Configuration::from_value(json!({
        "endpoint": ep_500_w,
        "project": "p1",
        "dataset": "d1",
        "table": "t1",
        "column": ["id"]
    })))?;
    let mut rec2 = DefaultRecord::new();
    rec2.add_column(Column::from_i64(Some(2)));
    let mut s_500 = VecStream::new(vec![rec2]);
    let res_500_w = w_500.start_write(&mut s_500, &NoopLogger);
    h_500_w.join().map_err(|_| "mock server thread panicked")?;
    assert!(matches!(res_500_w, Err(ref e) if e.error_code() == ErrorCode::ExecuteFail));

    Ok(())
}

#[test]
fn bigquery_cell_and_column_type_conversions() -> TestResult {
    // Scientific-notation epoch seconds TIMESTAMP from BigQuery REST v2
    let ts_field = BigQueryFieldSchema {
        name: "ts".to_owned(),
        field_type: "TIMESTAMP".to_owned(),
        mode: None,
        fields: Vec::new(),
    };
    let ts_col = bq_cell_to_column(
        &ts_field,
        &BigQueryCell {
            v: json!("1.7000000005E9"),
        },
    )?;
    let ts_val = ts_col
        .as_timestamp()?
        .ok_or("expected timestamp from scientific notation")?;
    assert_eq!(ts_val.epoch_millis, 1_700_000_000_500);

    // Exhaustive column_to_bq_json checks
    assert_eq!(column_to_bq_json(&Column::from_i64(Some(7)))?, json!(7));
    assert_eq!(
        column_to_bq_json(&Column::from_f64(Some(1.5))?)?,
        json!(1.5)
    );
    assert_eq!(
        column_to_bq_json(&Column::from_bool(Some(true)))?,
        json!(true)
    );
    assert_eq!(
        column_to_bq_json(&Column::from_bytes(Some(b"abc".to_vec())))?,
        json!("YWJj")
    );
    assert_eq!(
        column_to_bq_json(&Column::from_string(Some("hello")))?,
        json!("hello")
    );
    assert_eq!(column_to_bq_json(&Column::null_string())?, Value::Null);
    Ok(())
}
