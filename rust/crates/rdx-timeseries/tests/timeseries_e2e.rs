use std::collections::{BTreeMap, HashMap, VecDeque};
use std::error::Error;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_timeseries::{
    InfluxDb2ReaderJob, InfluxDb2ReaderTask, InfluxDb2WriterJob, InfluxDb2WriterTask,
    LineProtocolValue, NoopLogger, RecordEmitter, RecordStream, TdengineHttpClient,
    TdengineReaderJob, TdengineReaderTask, TdengineWriterJob, TdengineWriterTask,
    format_line_protocol, format_sql_literal, parse_annotated_csv, parse_tdengine_endpoint,
    parse_tdengine_response,
};
use serde_json::json;

type TestResult = Result<(), Box<dyn Error>>;

const HTTP_SCHEME: &str = "http";
const TAOS_RS_SCHEME: &str = "jdbc:TAOS-RS";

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

#[derive(Debug, Clone)]
struct CapturedHttpRequest {
    method: String,
    target: String,
    headers: HashMap<String, String>,
    body: String,
}

#[derive(Debug, Clone)]
struct MockHttpResponse {
    status_code: u16,
    reason: &'static str,
    content_type: &'static str,
    body: String,
}

impl MockHttpResponse {
    fn ok_text(body: impl Into<String>) -> Self {
        Self {
            status_code: 200,
            reason: "OK",
            content_type: "text/csv; charset=utf-8",
            body: body.into(),
        }
    }

    fn ok_json(body: impl Into<String>) -> Self {
        Self {
            status_code: 200,
            reason: "OK",
            content_type: "application/json",
            body: body.into(),
        }
    }

    fn no_content() -> Self {
        Self {
            status_code: 204,
            reason: "No Content",
            content_type: "text/plain",
            body: String::new(),
        }
    }

    fn status(code: u16, reason: &'static str, body: impl Into<String>) -> Self {
        Self {
            status_code: code,
            reason,
            content_type: "application/json",
            body: body.into(),
        }
    }
}

fn spawn_mock_http_server<F>(
    expected_requests: usize,
    handler: F,
) -> Result<(String, thread::JoinHandle<()>), Box<dyn Error>>
where
    F: Fn(CapturedHttpRequest) -> MockHttpResponse + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let handler = Arc::new(handler);

    let handle = thread::spawn(move || {
        for _ in 0..expected_requests {
            let Ok((stream, _)) = listener.accept() else {
                break;
            };
            let mut reader = BufReader::new(stream);
            let mut request_line = String::new();
            if reader.read_line(&mut request_line).is_err() {
                continue;
            }
            let mut parts = request_line.split_whitespace();
            let method = parts.next().unwrap_or_default().to_owned();
            let target = parts.next().unwrap_or_default().to_owned();

            let mut headers = HashMap::new();
            let mut content_length = 0usize;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).is_err() {
                    break;
                }
                let trimmed = line.trim_end_matches(['\r', '\n']);
                if trimmed.is_empty() {
                    break;
                }
                if let Some((name, value)) = trimmed.split_once(':') {
                    let lower = name.trim().to_ascii_lowercase();
                    let val = value.trim().to_owned();
                    if lower == "content-length" {
                        content_length = val.parse::<usize>().unwrap_or(0);
                    }
                    headers.insert(lower, val);
                }
            }

            let mut body_bytes = vec![0u8; content_length];
            if content_length > 0 && reader.read_exact(&mut body_bytes).is_err() {
                continue;
            }
            let body = String::from_utf8_lossy(&body_bytes).into_owned();

            let req = CapturedHttpRequest {
                method,
                target,
                headers,
                body,
            };
            let resp = handler(req);

            let mut raw_stream = reader.into_inner();
            let response_head = format!(
                "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                resp.status_code,
                resp.reason,
                resp.content_type,
                resp.body.len()
            );
            let _ = raw_stream.write_all(response_head.as_bytes());
            let _ = raw_stream.write_all(resp.body.as_bytes());
            let _ = raw_stream.flush();
        }
    });

    Ok((format!("{HTTP_SCHEME}://{addr}"), handle))
}

#[test]
fn line_protocol_formats_sorted_escaped_tags_fields_and_timestamp() -> TestResult {
    let mut tags = BTreeMap::new();
    tags.insert("region".to_owned(), "us east,1".to_owned());
    tags.insert("host=name".to_owned(), "srv 01".to_owned());

    let mut fields = BTreeMap::new();
    fields.insert("temp".to_owned(), LineProtocolValue::Float(23.5));
    fields.insert("count".to_owned(), LineProtocolValue::Integer(42));
    fields.insert("active".to_owned(), LineProtocolValue::Boolean(true));
    fields.insert(
        "note".to_owned(),
        LineProtocolValue::String("say \"hi\" \\ ok".to_owned()),
    );

    let line = format_line_protocol("cpu,load usage", &tags, &fields, Some(1_700_000_000_000))?;
    assert_eq!(
        line,
        r#"cpu\,load\ usage,host\=name=srv\ 01,region=us\ east\,1 active=true,count=42i,note="say \"hi\" \\ ok",temp=23.5 1700000000000"#
    );

    // Without timestamp
    let no_ts = format_line_protocol("metrics", &BTreeMap::new(), &fields, None)?;
    assert!(no_ts.starts_with("metrics "));
    assert!(!no_ts.ends_with("1700000000000"));

    // Rejects empty measurement, empty fields, and non-finite float
    let err_meas = format_line_protocol("   ", &tags, &fields, None);
    assert!(err_meas.is_err());
    if let Err(e) = err_meas {
        assert_eq!(e.error_code(), ErrorCode::IllegalValue);
    }

    let err_fields = format_line_protocol("cpu", &tags, &BTreeMap::new(), None);
    assert!(err_fields.is_err());
    if let Err(e) = err_fields {
        assert_eq!(e.error_code(), ErrorCode::IllegalValue);
    }

    let mut bad_fields = BTreeMap::new();
    bad_fields.insert("x".to_owned(), LineProtocolValue::Float(f64::NAN));
    let err_nan = format_line_protocol("cpu", &BTreeMap::new(), &bad_fields, None);
    assert!(err_nan.is_err());
    if let Err(e) = err_nan {
        assert_eq!(e.error_code(), ErrorCode::IllegalValue);
    }

    Ok(())
}

#[test]
fn annotated_csv_skips_annotations_handles_rfc4180_and_projects_columns() -> TestResult {
    let csv = concat!(
        "#group,false,false,true,true,false,false,false,false\r\n",
        "#datatype,string,long,dateTime:RFC3339,dateTime:RFC3339,dateTime:RFC3339,string,long,string\r\n",
        "#default,_result,,,,,,,\r\n",
        ",result,table,_start,_stop,_time,host,count,note\r\n",
        ",,0,2026-01-01T00:00:00Z,2026-01-02T00:00:00Z,2026-01-01T12:00:00Z,srv-1,10,\"hello, \"\"world\"\"\"\r\n",
        ",,0,2026-01-01T00:00:00Z,2026-01-02T00:00:00Z,2026-01-01T12:01:00Z,srv-2,,plain\r\n",
        "\r\n",
        "#group,false,false,true,true,false,false,false,false\r\n",
        "#datatype,string,long,dateTime:RFC3339,dateTime:RFC3339,dateTime:RFC3339,string,long,string\r\n",
        "#default,_result,,,,,,,\r\n",
        ",result,table,_start,_stop,_time,host,count,note\r\n",
        ",,1,2026-01-01T00:00:00Z,2026-01-02T00:00:00Z,2026-01-01T12:02:00Z,srv-3,30,ok\r\n"
    );

    // Default projection skips internal Flux columns (result, table, _start, _stop)
    let all_records = parse_annotated_csv(csv, &[])?;
    assert_eq!(all_records.len(), 3);
    assert_eq!(all_records[0].column_number(), 4);
    assert_eq!(
        all_records[0]
            .get_column(1)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("srv-1")
    );
    assert_eq!(
        all_records[0]
            .get_column(2)
            .and_then(|c| c.as_long().ok())
            .flatten(),
        Some(10)
    );
    assert_eq!(
        all_records[0]
            .get_column(3)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("hello, \"world\"")
    );
    // Second row has null count
    assert!(all_records[1].get_column(2).is_some_and(Column::is_null));

    // Explicit column projection
    let cols = vec!["host".to_owned(), "count".to_owned()];
    let projected = parse_annotated_csv(csv, &cols)?;
    assert_eq!(projected.len(), 3);
    assert_eq!(projected[2].column_number(), 2);
    assert_eq!(
        projected[2]
            .get_column(0)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("srv-3")
    );
    assert_eq!(
        projected[2]
            .get_column(1)
            .and_then(|c| c.as_long().ok())
            .flatten(),
        Some(30)
    );

    Ok(())
}

#[test]
fn influxdb2_write_and_query_e2e_roundtrip() -> TestResult {
    let written_batches: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let written_batches_srv = Arc::clone(&written_batches);
    let captured_queries: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_queries_srv = Arc::clone(&captured_queries);

    // 2 write batches (batchSize=2 for 3 records) + 1 query = 3 requests
    let (base_url, handle) = spawn_mock_http_server(3, move |req| {
        let auth = req.headers.get("authorization").map(String::as_str);
        if auth != Some("Token secret-token") {
            return MockHttpResponse::status(401, "Unauthorized", r#"{"message":"unauthorized"}"#);
        }

        if req.method == "POST" && req.target.starts_with("/api/v2/write") {
            assert!(req.target.contains("org=myorg"));
            assert!(req.target.contains("bucket=mybucket"));
            assert!(req.target.contains("precision=ms"));
            if let Ok(mut guard) = written_batches_srv.lock() {
                guard.push(req.body);
            }
            MockHttpResponse::no_content()
        } else if req.method == "POST" && req.target.starts_with("/api/v2/query") {
            assert!(req.target.contains("org=myorg"));
            if let Ok(mut guard) = captured_queries_srv.lock() {
                guard.push(req.body);
            }
            let csv = concat!(
                "#group,false,false,true,true,false,false,false,false\n",
                "#datatype,string,long,dateTime:RFC3339,dateTime:RFC3339,dateTime:RFC3339,string,double,boolean\n",
                "#default,_result,,,,,,,\n",
                ",result,table,_start,_stop,_time,host,temp,active\n",
                ",,0,2026-01-01T00:00:00Z,2026-01-02T00:00:00Z,2026-01-01T00:00:01Z,h1,21.5,true\n",
                ",,0,2026-01-01T00:00:00Z,2026-01-02T00:00:00Z,2026-01-01T00:00:02Z,h2,22.0,false\n",
                ",,0,2026-01-01T00:00:00Z,2026-01-02T00:00:00Z,2026-01-01T00:00:03Z,h3,23.5,true\n"
            );
            MockHttpResponse::ok_text(csv)
        } else {
            MockHttpResponse::status(404, "Not Found", "not found")
        }
    })?;

    let writer_cfg = Configuration::from_value(json!({
        "endpoint": base_url,
        "org": "myorg",
        "bucket": "mybucket",
        "token": "secret-token",
        "measurement": "weather",
        "tagColumns": ["host"],
        "column": ["ts", "host", "temp", "active"],
        "timeColumn": "ts",
        "tags": {"env": "prod"},
        "precision": "ms",
        "batchSize": 2
    }));

    let mut w_job = InfluxDb2WriterJob::new(writer_cfg);
    w_job.init()?;
    w_job.prepare(&NoopLogger)?;
    let w_splits = w_job.split(1)?;
    assert_eq!(w_splits.len(), 1);

    let mut w_task = InfluxDb2WriterTask::new(w_splits[0].clone())?;
    w_task.prepare(&NoopLogger)?;

    let make_row =
        |ts: i64, host: &str, temp: f64, active: bool| -> Result<DefaultRecord, Box<dyn Error>> {
            let mut r = DefaultRecord::new();
            r.add_column(Column::from_i64(Some(ts)));
            r.add_column(Column::from_string(Some(host)));
            r.add_column(Column::from_f64(Some(temp))?);
            r.add_column(Column::from_bool(Some(active)));
            Ok(r)
        };
    let rows = vec![
        make_row(1_700_000_001_000, "h1", 21.5, true)?,
        make_row(1_700_000_002_000, "h2", 22.0, false)?,
        make_row(1_700_000_003_000, "h3", 23.5, true)?,
    ];
    let mut stream = VecStream::new(rows);
    let written = w_task.start_write(&mut stream, &NoopLogger)?;
    assert_eq!(written, 3);
    assert!(stream.dirty.is_empty());
    w_task.post(&NoopLogger)?;
    w_job.post(&NoopLogger)?;

    let batches = written_batches
        .lock()
        .map_err(|_| "mutex poisoned")?
        .clone();
    assert_eq!(batches.len(), 2);
    assert!(batches[0].contains("weather,env=prod,host=h1 active=true,temp=21.5 1700000001000"));
    assert!(batches[1].contains("weather,env=prod,host=h3 active=true,temp=23.5 1700000003000"));

    // Now query back via InfluxDb2ReaderJob / Task
    let reader_cfg = Configuration::from_value(json!({
        "connection": {
            "endpoint": base_url,
            "org": "myorg",
            "bucket": "mybucket",
            "table": ["weather"]
        },
        "token": "secret-token",
        "range": ["-1h"],
        "column": ["host", "temp", "active"]
    }));

    let mut r_job = InfluxDb2ReaderJob::new(reader_cfg);
    r_job.init()?;
    r_job.prepare(&NoopLogger)?;
    let r_splits = r_job.split(1)?;
    let r_task = InfluxDb2ReaderTask::new(r_splits[0].clone())?;
    let mut emitter = VecEmitter::default();
    r_task.start_read(&mut emitter, &NoopLogger)?;
    r_job.post(&NoopLogger)?;

    assert!(emitter.dirty.is_empty());
    assert_eq!(emitter.records.len(), 3);
    assert_eq!(
        emitter.records[0]
            .get_column(0)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("h1")
    );
    assert_eq!(
        emitter.records[0]
            .get_column(1)
            .and_then(|c| c.as_double().ok())
            .flatten(),
        Some(21.5)
    );
    assert_eq!(
        emitter.records[0]
            .get_column(2)
            .and_then(|c| c.as_boolean().ok())
            .flatten(),
        Some(true)
    );

    let queries = captured_queries
        .lock()
        .map_err(|_| "mutex poisoned")?
        .clone();
    assert_eq!(queries.len(), 1);
    assert!(queries[0].contains("from(bucket: \"mybucket\")"));
    assert!(queries[0].contains("range(start: -1h)"));

    handle.join().map_err(|_| "mock server thread panicked")?;
    Ok(())
}

#[test]
fn influxdb2_fail_closed_on_401_and_500() -> TestResult {
    let (base_url, handle) = spawn_mock_http_server(2, |req| {
        if req.headers.get("authorization").map(String::as_str) == Some("Token bad-token") {
            MockHttpResponse::status(401, "Unauthorized", r#"{"message":"bad token"}"#)
        } else {
            MockHttpResponse::status(500, "Internal Server Error", r#"{"message":"boom"}"#)
        }
    })?;

    // 401 -> PermissionError
    let cfg_401 = Configuration::from_value(json!({
        "endpoint": base_url,
        "org": "myorg",
        "token": "bad-token",
        "query": "from(bucket: \"b\") |> range(start: -1h)"
    }));
    let task_401 = InfluxDb2ReaderTask::new(cfg_401)?;
    let mut emitter = VecEmitter::default();
    let err_401 = task_401.start_read(&mut emitter, &NoopLogger);
    assert!(err_401.is_err());
    if let Err(e) = err_401 {
        assert_eq!(e.error_code(), ErrorCode::PermissionError);
    }

    // 500 -> ExecuteFail
    let cfg_500 = Configuration::from_value(json!({
        "endpoint": base_url,
        "org": "myorg",
        "bucket": "b",
        "token": "ok-token",
        "measurement": "m",
        "column": ["v"]
    }));
    let mut task_500 = InfluxDb2WriterTask::new(cfg_500)?;
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(1)));
    let mut stream = VecStream::new(vec![rec]);
    let err_500 = task_500.start_write(&mut stream, &NoopLogger);
    assert!(err_500.is_err());
    if let Err(e) = err_500 {
        assert_eq!(e.error_code(), ErrorCode::ExecuteFail);
    }

    handle.join().map_err(|_| "mock server thread panicked")?;
    Ok(())
}

#[test]
fn tdengine_endpoint_response_and_sql_literal_helpers() -> TestResult {
    let jdbc_sample = format!("{TAOS_RS_SCHEME}://127.0.0.1:6041/power");
    let expected_http = format!("{HTTP_SCHEME}://127.0.0.1:6041");
    let (ep, db) = parse_tdengine_endpoint(&jdbc_sample)?;
    assert_eq!(ep, expected_http);
    assert_eq!(db.as_deref(), Some("power"));

    let local_sample = format!("{HTTP_SCHEME}://localhost:6041");
    let (ep2, db2) = parse_tdengine_endpoint(&local_sample)?;
    assert_eq!(ep2, local_sample);
    assert_eq!(db2, None);

    // 2.x status=succ shape
    let parsed_v2 = parse_tdengine_response(
        r#"{"status":"succ","head":["ts","val"],"data":[["2026-01-01 00:00:00.000",12.5]],"rows":1}"#,
    )?;
    assert_eq!(parsed_v2.column_meta.len(), 2);
    assert_eq!(parsed_v2.rows.len(), 1);

    // SQL literal escaping
    assert_eq!(format_sql_literal(&Column::null_string())?, "NULL");
    assert_eq!(format_sql_literal(&Column::from_i64(Some(99)))?, "99");
    assert_eq!(format_sql_literal(&Column::from_bool(Some(true)))?, "true");
    assert_eq!(
        format_sql_literal(&Column::from_string(Some("it's \\ ok")))?,
        "'it''s \\\\ ok'"
    );
    assert_eq!(
        format_sql_literal(&Column::from_bytes(Some(b"hi".to_vec())))?,
        format!("'{}'", BASE64_STANDARD.encode(b"hi"))
    );

    Ok(())
}

#[test]
fn tdengine_write_and_query_e2e_roundtrip() -> TestResult {
    let executed_sqls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let executed_sqls_srv = Arc::clone(&executed_sqls);
    let expected_auth = format!("Basic {}", BASE64_STANDARD.encode("root:taosdata"));

    // preSql (1) + 2 INSERT batches (2) + postSql (1) + SELECT (1) = 5 requests
    let (base_url, handle) = spawn_mock_http_server(5, move |req| {
        if req.headers.get("authorization").map(String::as_str) != Some(expected_auth.as_str()) {
            return MockHttpResponse::status(
                401,
                "Unauthorized",
                r#"{"code":101,"desc":"auth fail"}"#,
            );
        }
        assert_eq!(req.target, "/rest/sql/telemetry");
        if let Ok(mut guard) = executed_sqls_srv.lock() {
            guard.push(req.body.clone());
        }

        if req.body.starts_with("SELECT") {
            MockHttpResponse::ok_json(
                json!({
                    "code": 0,
                    "column_meta": [
                        ["ts", "TIMESTAMP", 8],
                        ["temp", "DOUBLE", 8],
                        ["active", "BOOL", 1],
                        ["note", "NCHAR", 32]
                    ],
                    "data": [
                        ["2026-01-01T00:00:01Z", 25.5, true, "ok's"],
                        ["2026-01-01T00:00:02Z", 26.0, false, null]
                    ],
                    "rows": 2
                })
                .to_string(),
            )
        } else {
            MockHttpResponse::ok_json(
                json!({
                    "code": 0,
                    "column_meta": [["affected_rows", "INT", 4]],
                    "data": [[1]],
                    "rows": 1
                })
                .to_string(),
            )
        }
    })?;

    let host_port = base_url
        .strip_prefix(&format!("{HTTP_SCHEME}://"))
        .unwrap_or(&base_url);
    let jdbc_url = format!("{TAOS_RS_SCHEME}://{host_port}/telemetry");

    let writer_cfg = Configuration::from_value(json!({
        "jdbcUrl": jdbc_url,
        "username": "root",
        "password": "taosdata",
        "table": "sensors",
        "column": ["ts", "temp", "active", "note"],
        "batchSize": 2,
        "preSql": ["CREATE TABLE IF NOT EXISTS sensors (ts TIMESTAMP, temp DOUBLE, active BOOL, note NCHAR(32))"],
        "postSql": ["FLUSH DATABASE telemetry"]
    }));

    let mut w_job = TdengineWriterJob::new(writer_cfg);
    w_job.init()?;
    w_job.prepare(&NoopLogger)?;
    let w_splits = w_job.split(1)?;
    let mut w_task = TdengineWriterTask::new(w_splits[0].clone())?;
    w_task.prepare(&NoopLogger)?;

    let mut r1 = DefaultRecord::new();
    r1.add_column(Column::from_string(Some("2026-01-01 00:00:01.000")));
    r1.add_column(Column::from_f64(Some(25.5))?);
    r1.add_column(Column::from_bool(Some(true)));
    r1.add_column(Column::from_string(Some("ok's")));

    let mut r2 = DefaultRecord::new();
    r2.add_column(Column::from_string(Some("2026-01-01 00:00:02.000")));
    r2.add_column(Column::from_f64(Some(26.0))?);
    r2.add_column(Column::from_bool(Some(false)));
    r2.add_column(Column::null_string());

    let mut r3 = DefaultRecord::new();
    r3.add_column(Column::from_string(Some("2026-01-01 00:00:03.000")));
    r3.add_column(Column::from_f64(Some(27.0))?);
    r3.add_column(Column::from_bool(Some(true)));
    r3.add_column(Column::from_string(Some("third")));

    let mut stream = VecStream::new(vec![r1, r2, r3]);
    let written = w_task.start_write(&mut stream, &NoopLogger)?;
    assert_eq!(written, 3);
    w_task.post(&NoopLogger)?;
    w_job.post(&NoopLogger)?;

    // Read back with TdengineReaderJob / Task
    let reader_cfg = Configuration::from_value(json!({
        "endpoint": base_url,
        "database": "telemetry",
        "username": "root",
        "password": "taosdata",
        "table": "sensors",
        "column": ["ts", "temp", "active", "note"],
        "where": "temp > 20"
    }));
    let mut r_job = TdengineReaderJob::new(reader_cfg);
    r_job.init()?;
    r_job.prepare(&NoopLogger)?;
    let r_splits = r_job.split(1)?;
    let r_task = TdengineReaderTask::new(r_splits[0].clone())?;
    let mut emitter = VecEmitter::default();
    r_task.start_read(&mut emitter, &NoopLogger)?;
    r_job.post(&NoopLogger)?;

    assert_eq!(emitter.records.len(), 2);
    assert_eq!(
        emitter.records[0]
            .get_column(1)
            .and_then(|c| c.as_double().ok())
            .flatten(),
        Some(25.5)
    );
    assert_eq!(
        emitter.records[0]
            .get_column(2)
            .and_then(|c| c.as_boolean().ok())
            .flatten(),
        Some(true)
    );
    assert_eq!(
        emitter.records[0]
            .get_column(3)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("ok's")
    );
    assert!(
        emitter.records[1]
            .get_column(3)
            .is_some_and(Column::is_null)
    );

    let sqls = executed_sqls.lock().map_err(|_| "mutex poisoned")?.clone();
    assert_eq!(sqls.len(), 5);
    assert!(sqls[0].starts_with("CREATE TABLE"));
    assert!(sqls[1].contains("INSERT INTO sensors (ts, temp, active, note) VALUES "));
    assert!(sqls[1].contains("'ok''s'"));
    assert!(sqls[1].contains("NULL"));
    assert!(sqls[3].starts_with("FLUSH DATABASE"));
    assert_eq!(
        sqls[4],
        "SELECT ts, temp, active, note FROM sensors WHERE temp > 20"
    );

    handle.join().map_err(|_| "mock server thread panicked")?;
    Ok(())
}

#[test]
fn tdengine_fail_closed_on_nonzero_code_and_401() -> TestResult {
    let (base_url, handle) = spawn_mock_http_server(2, |req| {
        if req.body.contains("BAD_TABLE") {
            MockHttpResponse::ok_json(
                json!({
                    "code": 896,
                    "desc": "Table does not exist"
                })
                .to_string(),
            )
        } else {
            MockHttpResponse::status(401, "Unauthorized", r#"{"code":101,"desc":"invalid user"}"#)
        }
    })?;

    // code != 0 -> ExecuteFail
    let client = TdengineHttpClient::new(&base_url, "root", "taosdata", Some("db1".to_owned()))?;
    let err_code = client.execute_sql("SELECT * FROM BAD_TABLE");
    assert!(err_code.is_err());
    if let Err(e) = err_code {
        assert_eq!(e.error_code(), ErrorCode::ExecuteFail);
        assert!(e.message().contains("896"));
    }

    // 401 -> PermissionError
    let err_auth = client.execute_sql("SELECT 1");
    assert!(err_auth.is_err());
    if let Err(e) = err_auth {
        assert_eq!(e.error_code(), ErrorCode::PermissionError);
    }

    handle.join().map_err(|_| "mock server thread panicked")?;
    Ok(())
}
