//! Unit and in-process TCP mock server E2E tests for `rdx-cassandra`.

use std::collections::VecDeque;
use std::error::Error;
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

use rdx_cassandra::{
    CQL_ERR_BAD_CREDENTIALS, CassandraReaderJob, CassandraReaderTask, CassandraWriterJob,
    CassandraWriterTask, ConsistencyLevel, CqlClient, CqlDataType, CqlFrame, CqlResult,
    FRAME_HEADER_LEN, OPCODE_AUTH_RESPONSE, OPCODE_AUTH_SUCCESS, OPCODE_AUTHENTICATE, OPCODE_ERROR,
    OPCODE_QUERY, OPCODE_READY, OPCODE_RESULT, OPCODE_STARTUP, QUERY_FLAG_PAGE_SIZE,
    QUERY_FLAG_PAGING_STATE, RESULT_KIND_ROWS, RESULT_KIND_VOID, ROWS_FLAG_GLOBAL_TABLES_SPEC,
    ROWS_FLAG_HAS_MORE_PAGES, VERSION_REQUEST_V4, VERSION_RESPONSE_V4, decode_cell_to_column,
    decode_error_body, decode_frame, decode_result_body, encode_auth_response_body, encode_frame,
    encode_query_body, encode_startup_body, escape_cql_string, format_cql_blob, format_cql_literal,
    format_uuid, read_frame, write_frame,
};
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_storage::{NoopLogger, RecordEmitter, RecordStream};
use serde_json::json;

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Default)]
struct VecEmitter {
    records: Vec<DefaultRecord>,
    dirty: Vec<String>,
}

impl RecordEmitter for VecEmitter {
    fn send(&mut self, record: DefaultRecord) -> Result<(), AddaxException> {
        self.records.push(record);
        Ok(())
    }

    fn dirty(&mut self, _record: Option<DefaultRecord>, msg: &str) {
        self.dirty.push(msg.to_owned());
    }
}

struct VecStream {
    queue: VecDeque<DefaultRecord>,
    dirty: Vec<String>,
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

    fn dirty(&mut self, _record: DefaultRecord, msg: &str) {
        self.dirty.push(msg.to_owned());
    }
}

// =============================================================================
// 1. CQL v4 Frame Codec & Cell Decoder Unit Tests
// =============================================================================

#[test]
fn cql_frame_codec_roundtrip_and_truncation() -> TestResult {
    let body = encode_startup_body();
    let frame = CqlFrame::request(7, OPCODE_STARTUP, body.clone());
    let wire = encode_frame(&frame)?;

    assert_eq!(wire.len(), FRAME_HEADER_LEN + body.len());
    assert_eq!(wire[0], VERSION_REQUEST_V4);
    assert_eq!(wire[1], 0);
    assert_eq!(i16::from_be_bytes([wire[2], wire[3]]), 7);
    assert_eq!(wire[4], OPCODE_STARTUP);
    assert_eq!(
        u32::from_be_bytes([wire[5], wire[6], wire[7], wire[8]]) as usize,
        body.len()
    );

    let (decoded, consumed) = decode_frame(&wire)?;
    assert_eq!(consumed, wire.len());
    assert_eq!(decoded, frame);

    let err = decode_frame(&wire[..5]);
    assert!(err.is_err());
    if let Err(e) = err {
        assert_eq!(e.error_code(), ErrorCode::IoError);
    }

    let auth_body = encode_auth_response_body("alice", "s3cr3t");
    let token_len = i32::from_be_bytes([auth_body[0], auth_body[1], auth_body[2], auth_body[3]]);
    assert_eq!(token_len, 13);
    assert_eq!(&auth_body[4..], b"\0alice\0s3cr3t");

    let query_body = encode_query_body(
        "SELECT id FROM ks.tbl",
        ConsistencyLevel::LocalQuorum,
        Some(100),
        Some(&[1, 2, 3]),
    )?;
    assert!(query_body.len() > 25);
    Ok(())
}

#[test]
fn cql_error_and_result_body_decoders() -> TestResult {
    let mut err_body = Vec::new();
    err_body.extend_from_slice(&CQL_ERR_BAD_CREDENTIALS.to_be_bytes());
    write_cql_string(&mut err_body, "bad username or password");
    let cql_err = decode_error_body(&err_body)?;
    assert_eq!(cql_err.code, CQL_ERR_BAD_CREDENTIALS);
    assert_eq!(cql_err.message, "bad username or password");
    assert_eq!(
        cql_err.into_addax_exception().error_code(),
        ErrorCode::LoginError
    );

    let mut syntax_err_body = Vec::new();
    syntax_err_body.extend_from_slice(&0x2000_i32.to_be_bytes());
    write_cql_string(&mut syntax_err_body, "syntax error");
    assert_eq!(
        decode_error_body(&syntax_err_body)?
            .into_addax_exception()
            .error_code(),
        ErrorCode::ExecuteFail
    );

    let void_res = decode_result_body(&RESULT_KIND_VOID.to_be_bytes())?;
    assert_eq!(void_res, CqlResult::Void);
    Ok(())
}

#[test]
fn cql_cell_decoders_all_ten_types_and_nulls() -> TestResult {
    assert_eq!(
        decode_cell_to_column(CqlDataType::Ascii, Some(b"hello"))?
            .as_string()?
            .as_deref(),
        Some("hello")
    );
    assert_eq!(
        decode_cell_to_column(CqlDataType::Varchar, Some("你好".as_bytes()))?
            .as_string()?
            .as_deref(),
        Some("你好")
    );
    assert_eq!(
        decode_cell_to_column(CqlDataType::Int, Some(&(-42_i32).to_be_bytes()))?.as_long()?,
        Some(-42)
    );
    assert_eq!(
        decode_cell_to_column(CqlDataType::Bigint, Some(&9_000_000_001_i64.to_be_bytes()))?
            .as_long()?,
        Some(9_000_000_001)
    );
    let f32_col = decode_cell_to_column(CqlDataType::Float, Some(&1.5_f32.to_be_bytes()))?;
    assert_eq!(f32_col.as_double()?, Some(1.5));
    let f64_col = decode_cell_to_column(CqlDataType::Double, Some(&3.25_f64.to_be_bytes()))?;
    assert_eq!(f64_col.as_double()?, Some(3.25));
    assert_eq!(
        decode_cell_to_column(CqlDataType::Boolean, Some(&[1]))?.as_boolean()?,
        Some(true)
    );
    assert_eq!(
        decode_cell_to_column(CqlDataType::Boolean, Some(&[0]))?.as_boolean()?,
        Some(false)
    );
    assert_eq!(
        decode_cell_to_column(CqlDataType::Blob, Some(&[0xDE, 0xAD, 0xBE, 0xEF]))?.as_bytes()?,
        Some(vec![0xDE, 0xAD, 0xBE, 0xEF])
    );
    let ts_ms: i64 = 1_735_534_800_123;
    let ts_col = decode_cell_to_column(CqlDataType::Timestamp, Some(&ts_ms.to_be_bytes()))?;
    assert_eq!(ts_col.as_long()?, Some(ts_ms));

    let uuid_bytes: [u8; 16] = [
        0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00,
        0x00,
    ];
    let uuid_expected = "550e8400-e29b-41d4-a716-446655440000";
    assert_eq!(format_uuid(&uuid_bytes), uuid_expected);
    assert_eq!(
        decode_cell_to_column(CqlDataType::Uuid, Some(&uuid_bytes))?
            .as_string()?
            .as_deref(),
        Some(uuid_expected)
    );

    // Null cell handling across all types
    for dt in [
        CqlDataType::Ascii,
        CqlDataType::Varchar,
        CqlDataType::Int,
        CqlDataType::Bigint,
        CqlDataType::Float,
        CqlDataType::Double,
        CqlDataType::Boolean,
        CqlDataType::Blob,
        CqlDataType::Timestamp,
        CqlDataType::Uuid,
    ] {
        assert!(decode_cell_to_column(dt, None)?.is_null());
    }
    Ok(())
}

#[test]
fn cql_literal_escaping_and_batch_formatting() -> TestResult {
    assert_eq!(escape_cql_string("O'Brien"), "'O''Brien'");
    assert_eq!(format_cql_blob(&[0x0A, 0xFF]), "0x0aff");
    assert_eq!(format_cql_literal(&Column::from_i64(Some(99)))?, "99");
    assert_eq!(format_cql_literal(&Column::from_bool(Some(true)))?, "true");
    assert_eq!(format_cql_literal(&Column::null_string())?, "null");
    assert_eq!(
        format_cql_literal(&Column::from_bytes(Some(vec![0xCA, 0xFE])))?,
        "0xcafe"
    );
    assert_eq!(
        format_cql_literal(&Column::from_timestamp_millis(0))?,
        "'1970-01-01T00:00:00.000Z'"
    );

    let cfg = Configuration::from_value(json!({
        "host": "127.0.0.1",
        "keyspace": "app",
        "table": "users",
        "column": ["id", "name", "active"],
        "ttl": 3600
    }));
    let task = CassandraWriterTask::new(cfg)?;
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(1)));
    rec.add_column(Column::from_string(Some("O'Connor")));
    rec.add_column(Column::from_bool(Some(true)));

    let insert = task.build_insert_cql(&rec)?;
    assert_eq!(
        insert,
        "INSERT INTO app.users (id, name, active) VALUES (1, 'O''Connor', true) USING TTL 3600"
    );

    let batch = CassandraWriterTask::build_batch_cql(&[insert.clone(), insert]);
    assert!(batch.starts_with("BEGIN UNLOGGED BATCH\n"));
    assert!(batch.ends_with("APPLY BATCH"));
    Ok(())
}

// =============================================================================
// 2. In-Process Mock CQL v4 Server E2E Tests
// =============================================================================

#[derive(Debug, Clone)]
struct StoredRow {
    id: i64,
    name: String,
    active: bool,
    payload: Vec<u8>,
    ts_millis: i64,
}

struct MockServerState {
    expected_auth: Option<(String, String)>,
    rows: Vec<StoredRow>,
    recorded_queries: Vec<String>,
    fail_query_error: Option<(i32, String)>,
}

fn spawn_mock_cql_server(
    state: Arc<Mutex<MockServerState>>,
    max_connections: usize,
) -> Result<(u16, thread::JoinHandle<()>), Box<dyn Error>> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();

    let handle = thread::spawn(move || {
        for _ in 0..max_connections {
            let Ok((stream, _)) = listener.accept() else {
                break;
            };
            handle_mock_connection(stream, &state);
        }
    });

    Ok((port, handle))
}

fn handle_mock_connection(mut stream: TcpStream, state: &Arc<Mutex<MockServerState>>) {
    let mut authenticated = false;

    loop {
        let Ok(frame) = read_frame(&mut stream) else {
            break;
        };

        match frame.opcode {
            OPCODE_STARTUP => {
                let needs_auth = state.lock().ok().is_some_and(|s| s.expected_auth.is_some());
                if needs_auth {
                    let mut body = Vec::new();
                    write_cql_string(&mut body, "org.apache.cassandra.auth.PasswordAuthenticator");
                    let resp = CqlFrame::response(frame.stream, OPCODE_AUTHENTICATE, body);
                    if write_frame(&mut stream, &resp).is_err() {
                        break;
                    }
                } else {
                    authenticated = true;
                    let resp = CqlFrame::response(frame.stream, OPCODE_READY, Vec::new());
                    if write_frame(&mut stream, &resp).is_err() {
                        break;
                    }
                }
            }
            OPCODE_AUTH_RESPONSE => {
                let token = parse_cql_bytes_prefix(&frame.body).unwrap_or_default();
                let auth_ok = state.lock().ok().is_some_and(|s| {
                    s.expected_auth.as_ref().is_some_and(|(u, p)| {
                        let mut expected = Vec::new();
                        expected.push(0);
                        expected.extend_from_slice(u.as_bytes());
                        expected.push(0);
                        expected.extend_from_slice(p.as_bytes());
                        token == expected
                    })
                });

                if auth_ok {
                    authenticated = true;
                    let mut body = Vec::new();
                    body.extend_from_slice(&(-1_i32).to_be_bytes());
                    let resp = CqlFrame::response(frame.stream, OPCODE_AUTH_SUCCESS, body);
                    if write_frame(&mut stream, &resp).is_err() {
                        break;
                    }
                } else {
                    let resp = build_error_frame(
                        frame.stream,
                        CQL_ERR_BAD_CREDENTIALS,
                        "Provided username/password are incorrect",
                    );
                    let _ = write_frame(&mut stream, &resp);
                    break;
                }
            }
            OPCODE_QUERY => {
                if !authenticated {
                    let resp = build_error_frame(
                        frame.stream,
                        CQL_ERR_BAD_CREDENTIALS,
                        "Not authenticated",
                    );
                    let _ = write_frame(&mut stream, &resp);
                    break;
                }

                let Some((cql, page_size, paging_state)) = parse_query_frame_body(&frame.body)
                else {
                    let resp = build_error_frame(frame.stream, 0x000A, "malformed QUERY frame");
                    let _ = write_frame(&mut stream, &resp);
                    break;
                };

                let resp = process_mock_query(
                    frame.stream,
                    &cql,
                    page_size,
                    paging_state.as_deref(),
                    state,
                );
                if write_frame(&mut stream, &resp).is_err() {
                    break;
                }
            }
            _ => {
                let resp = build_error_frame(frame.stream, 0x000A, "unsupported opcode");
                let _ = write_frame(&mut stream, &resp);
                break;
            }
        }
    }
}

fn process_mock_query(
    stream_id: i16,
    cql: &str,
    page_size: Option<i32>,
    paging_state: Option<&[u8]>,
    state: &Arc<Mutex<MockServerState>>,
) -> CqlFrame {
    let Ok(mut guard) = state.lock() else {
        return build_error_frame(stream_id, 0x0000, "lock poisoned");
    };
    guard.recorded_queries.push(cql.to_owned());

    if let Some((code, msg)) = guard.fail_query_error.clone() {
        return build_error_frame(stream_id, code, &msg);
    }

    let trimmed = cql.trim();
    if trimmed.starts_with("BEGIN UNLOGGED BATCH") || trimmed.starts_with("INSERT INTO") {
        for line in trimmed.lines() {
            let line = line.trim().trim_end_matches(';');
            if line.starts_with("INSERT INTO")
                && let Some(row) = parse_insert_values(line)
            {
                guard.rows.push(row);
            }
        }
        return CqlFrame::response(
            stream_id,
            OPCODE_RESULT,
            RESULT_KIND_VOID.to_be_bytes().to_vec(),
        );
    }

    if trimmed.starts_with("SELECT ") {
        let offset = paging_state
            .and_then(|b| b.try_into().ok())
            .map(|arr: [u8; 4]| u32::from_be_bytes(arr) as usize)
            .unwrap_or(0);
        let limit = page_size
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(guard.rows.len().max(1));

        let total = guard.rows.len();
        let start = offset.min(total);
        let end = (start + limit).min(total);
        let slice = &guard.rows[start..end];
        let next_state = if end < total {
            Some((end as u32).to_be_bytes().to_vec())
        } else {
            None
        };

        let body = encode_mock_rows_result("demo", "events", slice, next_state.as_deref());
        return CqlFrame::response(stream_id, OPCODE_RESULT, body);
    }

    build_error_frame(stream_id, 0x2000, &format!("unsupported CQL: {trimmed}"))
}

#[test]
fn e2e_auth_batch_write_and_paged_read_roundtrip() -> TestResult {
    let state = Arc::new(Mutex::new(MockServerState {
        expected_auth: Some(("cassandra".to_owned(), "secret123".to_owned())),
        rows: Vec::new(),
        recorded_queries: Vec::new(),
        fail_query_error: None,
    }));
    // 1 connection for writer task + 1 connection for reader task
    let (port, handle) = spawn_mock_cql_server(Arc::clone(&state), 2)?;

    let writer_cfg = Configuration::from_value(json!({
        "host": "127.0.0.1",
        "port": port,
        "username": "cassandra",
        "password": "secret123",
        "keyspace": "demo",
        "table": "events",
        "column": ["id", "name", "active", "payload", "ts"],
        "consistencyLevel": "LOCAL_QUORUM",
        "batchSize": 2,
        "ttl": 86400
    }));

    let mut w_job = CassandraWriterJob::new(writer_cfg);
    w_job.init()?;
    w_job.prepare(&NoopLogger)?;
    let w_splits = w_job.split(1)?;
    let mut w_task = CassandraWriterTask::new(w_splits[0].clone())?;
    w_task.prepare()?;

    let mut input_records = Vec::new();
    let sample_rows = [
        (
            1_i64,
            "alpha",
            true,
            vec![0x01, 0x02],
            1_700_000_001_000_i64,
        ),
        (
            2_i64,
            "O'Brien",
            false,
            vec![0xDE, 0xAD],
            1_700_000_002_000_i64,
        ),
        (
            3_i64,
            "gamma",
            true,
            vec![0xBE, 0xEF],
            1_700_000_003_000_i64,
        ),
        (
            4_i64,
            "delta",
            false,
            vec![0x00, 0xFF],
            1_700_000_004_000_i64,
        ),
        (5_i64, "epsilon", true, vec![0x42], 1_700_000_005_000_i64),
    ];
    for (id, name, active, payload, ts) in &sample_rows {
        let mut r = DefaultRecord::new();
        r.add_column(Column::from_i64(Some(*id)));
        r.add_column(Column::from_string(Some(*name)));
        r.add_column(Column::from_bool(Some(*active)));
        r.add_column(Column::from_bytes(Some(payload.clone())));
        r.add_column(Column::from_timestamp_millis(*ts));
        input_records.push(r);
    }

    let mut stream = VecStream::new(input_records);
    w_task.start_write(&mut stream, &NoopLogger)?;
    w_task.post()?;
    w_job.post(&NoopLogger)?;
    assert!(stream.dirty.is_empty());

    // Now read back across 3 pages (fetchSize = 2 for 5 rows => 2 + 2 + 1)
    let reader_cfg = Configuration::from_value(json!({
        "host": "127.0.0.1",
        "port": port,
        "username": "cassandra",
        "password": "secret123",
        "keyspace": "demo",
        "table": "events",
        "column": ["id", "name", "active", "payload", "ts"],
        "where": "id >= 1",
        "allowFiltering": true,
        "consistencyLevel": "ONE",
        "fetchSize": 2
    }));

    let mut r_job = CassandraReaderJob::new(reader_cfg);
    r_job.init()?;
    r_job.prepare(&NoopLogger)?;
    let r_splits = r_job.split(1)?;
    let r_task = CassandraReaderTask::new(r_splits[0].clone())?;
    assert_eq!(
        r_task.query_string(),
        "SELECT id, name, active, payload, ts FROM demo.events WHERE id >= 1 ALLOW FILTERING"
    );

    let mut emitter = VecEmitter::default();
    r_task.start_read(&mut emitter, &NoopLogger)?;
    r_job.post(&NoopLogger)?;

    handle.join().map_err(|_| "mock server thread panicked")?;

    assert!(emitter.dirty.is_empty());
    assert_eq!(emitter.records.len(), 5);

    for (idx, (id, name, active, payload, ts)) in sample_rows.iter().enumerate() {
        let rec = &emitter.records[idx];
        assert_eq!(rec.column_number(), 5);
        assert_eq!(
            rec.get_column(0).and_then(|c| c.as_long().ok()).flatten(),
            Some(*id)
        );
        assert_eq!(
            rec.get_column(1)
                .and_then(|c| c.as_string().ok())
                .flatten()
                .as_deref(),
            Some(*name)
        );
        assert_eq!(
            rec.get_column(2)
                .and_then(|c| c.as_boolean().ok())
                .flatten(),
            Some(*active)
        );
        assert_eq!(
            rec.get_column(3).and_then(|c| c.as_bytes().ok()).flatten(),
            Some(payload.clone())
        );
        assert_eq!(
            rec.get_column(4).and_then(|c| c.as_long().ok()).flatten(),
            Some(*ts)
        );
    }

    // Verify 2 batches + 1 trailing single insert + 3 paged SELECT queries = 6 queries total
    let queries = state
        .lock()
        .map_err(|_| "lock poisoned")?
        .recorded_queries
        .clone();
    assert_eq!(queries.len(), 6);
    assert!(queries[0].starts_with("BEGIN UNLOGGED BATCH"));
    assert!(queries[1].starts_with("BEGIN UNLOGGED BATCH"));
    assert!(queries[2].starts_with("INSERT INTO demo.events"));
    assert!(queries[2].contains("USING TTL 86400"));
    assert!(queries[3].starts_with("SELECT id, name, active, payload, ts FROM demo.events"));
    assert!(queries[4].starts_with("SELECT id, name, active, payload, ts FROM demo.events"));
    assert!(queries[5].starts_with("SELECT id, name, active, payload, ts FROM demo.events"));
    Ok(())
}

#[test]
fn e2e_bad_auth_returns_login_error() -> TestResult {
    let state = Arc::new(Mutex::new(MockServerState {
        expected_auth: Some(("cassandra".to_owned(), "correct_pass".to_owned())),
        rows: Vec::new(),
        recorded_queries: Vec::new(),
        fail_query_error: None,
    }));
    let (port, handle) = spawn_mock_cql_server(Arc::clone(&state), 1)?;

    let mut client = CqlClient::connect("127.0.0.1", port)?;
    let err = client.startup(Some("cassandra"), Some("wrong_pass"));
    handle.join().map_err(|_| "mock server thread panicked")?;

    assert!(err.is_err());
    if let Err(e) = err {
        assert_eq!(e.error_code(), ErrorCode::LoginError);
    }
    Ok(())
}

#[test]
fn e2e_cql_server_error_returns_execute_fail() -> TestResult {
    let state = Arc::new(Mutex::new(MockServerState {
        expected_auth: None,
        rows: Vec::new(),
        recorded_queries: Vec::new(),
        fail_query_error: Some((0x2200, "Keyspace 'missing' does not exist".to_owned())),
    }));
    let (port, handle) = spawn_mock_cql_server(Arc::clone(&state), 1)?;

    let reader_cfg = Configuration::from_value(json!({
        "host": "127.0.0.1",
        "port": port,
        "keyspace": "missing",
        "table": "tbl",
        "column": ["id"]
    }));
    let task = CassandraReaderTask::new(reader_cfg)?;
    let mut emitter = VecEmitter::default();
    let res = task.start_read(&mut emitter, &NoopLogger);
    handle.join().map_err(|_| "mock server thread panicked")?;

    assert!(res.is_err());
    if let Err(e) = res {
        assert_eq!(e.error_code(), ErrorCode::ExecuteFail);
        assert!(e.message().contains("Keyspace 'missing' does not exist"));
    }
    Ok(())
}

#[test]
fn e2e_unreachable_host_returns_connect_error() -> TestResult {
    // Bind an ephemeral port and drop it immediately so TCP connect fails closed.
    let closed_port = {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.local_addr()?.port()
    };

    let err = CqlClient::connect("127.0.0.1", closed_port);
    assert!(err.is_err());
    if let Err(e) = err {
        assert_eq!(e.error_code(), ErrorCode::ConnectError);
    }
    Ok(())
}

// =============================================================================
// Mock Server Wire Encoding / Parsing Helpers
// =============================================================================

fn write_cql_string(buf: &mut Vec<u8>, s: &str) {
    let len = u16::try_from(s.len()).unwrap_or(u16::MAX);
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(&s.as_bytes()[..usize::from(len)]);
}

fn write_cql_bytes(buf: &mut Vec<u8>, data: Option<&[u8]>) {
    match data {
        None => buf.extend_from_slice(&(-1_i32).to_be_bytes()),
        Some(bytes) => {
            let len = i32::try_from(bytes.len()).unwrap_or(i32::MAX);
            buf.extend_from_slice(&len.to_be_bytes());
            buf.extend_from_slice(bytes);
        }
    }
}

fn build_error_frame(stream: i16, code: i32, msg: &str) -> CqlFrame {
    let mut body = Vec::new();
    body.extend_from_slice(&code.to_be_bytes());
    write_cql_string(&mut body, msg);
    CqlFrame {
        version: VERSION_RESPONSE_V4,
        flags: 0,
        stream,
        opcode: OPCODE_ERROR,
        body,
    }
}

fn parse_cql_bytes_prefix(body: &[u8]) -> Option<Vec<u8>> {
    if body.len() < 4 {
        return None;
    }
    let len = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
    if len < 0 {
        return Some(Vec::new());
    }
    let ulen = usize::try_from(len).ok()?;
    if body.len() < 4 + ulen {
        return None;
    }
    Some(body[4..4 + ulen].to_vec())
}

fn parse_query_frame_body(body: &[u8]) -> Option<(String, Option<i32>, Option<Vec<u8>>)> {
    if body.len() < 4 {
        return None;
    }
    let qlen = usize::try_from(i32::from_be_bytes([body[0], body[1], body[2], body[3]])).ok()?;
    let mut pos = 4 + qlen;
    if body.len() < pos + 3 {
        return None;
    }
    let cql = String::from_utf8(body[4..pos].to_vec()).ok()?;
    // Skip consistency (2 bytes)
    pos += 2;
    let flags = body[pos];
    pos += 1;

    let page_size = if (flags & QUERY_FLAG_PAGE_SIZE) != 0 {
        if body.len() < pos + 4 {
            return None;
        }
        let sz = i32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
        pos += 4;
        Some(sz)
    } else {
        None
    };

    let paging_state = if (flags & QUERY_FLAG_PAGING_STATE) != 0 {
        if body.len() < pos + 4 {
            return None;
        }
        let slen = i32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
        pos += 4;
        if slen < 0 {
            None
        } else {
            let uslen = usize::try_from(slen).ok()?;
            if body.len() < pos + uslen {
                return None;
            }
            Some(body[pos..pos + uslen].to_vec())
        }
    } else {
        None
    };

    Some((cql, page_size, paging_state))
}

fn encode_mock_rows_result(
    keyspace: &str,
    table: &str,
    rows: &[StoredRow],
    paging_state: Option<&[u8]>,
) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&RESULT_KIND_ROWS.to_be_bytes());

    let mut flags = ROWS_FLAG_GLOBAL_TABLES_SPEC;
    if paging_state.is_some() {
        flags |= ROWS_FLAG_HAS_MORE_PAGES;
    }
    body.extend_from_slice(&flags.to_be_bytes());
    body.extend_from_slice(&5_i32.to_be_bytes());

    if let Some(ps) = paging_state {
        write_cql_bytes(&mut body, Some(ps));
    }

    write_cql_string(&mut body, keyspace);
    write_cql_string(&mut body, table);

    let cols = [
        ("id", CqlDataType::Bigint),
        ("name", CqlDataType::Varchar),
        ("active", CqlDataType::Boolean),
        ("payload", CqlDataType::Blob),
        ("ts", CqlDataType::Timestamp),
    ];
    for (name, dt) in cols {
        write_cql_string(&mut body, name);
        body.extend_from_slice(&dt.wire_id().to_be_bytes());
    }

    let row_count = i32::try_from(rows.len()).unwrap_or(0);
    body.extend_from_slice(&row_count.to_be_bytes());
    for row in rows {
        write_cql_bytes(&mut body, Some(&row.id.to_be_bytes()));
        write_cql_bytes(&mut body, Some(row.name.as_bytes()));
        write_cql_bytes(&mut body, Some(&[u8::from(row.active)]));
        write_cql_bytes(&mut body, Some(&row.payload));
        write_cql_bytes(&mut body, Some(&row.ts_millis.to_be_bytes()));
    }

    body
}

fn parse_insert_values(stmt: &str) -> Option<StoredRow> {
    let values_idx = stmt.find("VALUES (")?;
    let rest = &stmt[values_idx + "VALUES (".len()..];
    let end_idx = rest.rfind(')')?;
    let inner = &rest[..end_idx];

    let parts = split_cql_tuple(inner);
    if parts.len() != 5 {
        return None;
    }

    let id: i64 = parts[0].trim().parse().ok()?;
    let name = unescape_cql_string(parts[1].trim())?;
    let active = match parts[2].trim() {
        "true" => true,
        "false" => false,
        _ => return None,
    };
    let payload = decode_hex_blob(parts[3].trim())?;
    let ts_raw = unescape_cql_string(parts[4].trim())?;
    let ts_millis = chrono::DateTime::parse_from_rfc3339(&ts_raw)
        .ok()?
        .timestamp_millis();

    Some(StoredRow {
        id,
        name,
        active,
        payload,
        ts_millis,
    })
}

fn split_cql_tuple(input: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut in_quote = false;
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        if in_quote {
            current.push(ch);
            if ch == '\'' {
                if chars.peek() == Some(&'\'') {
                    if let Some(next_q) = chars.next() {
                        current.push(next_q);
                    }
                } else {
                    in_quote = false;
                }
            }
        } else if ch == '\'' {
            in_quote = true;
            current.push(ch);
        } else if ch == ',' {
            parts.push(current.trim().to_owned());
            current.clear();
        } else {
            current.push(ch);
        }
    }
    if !current.trim().is_empty() {
        parts.push(current.trim().to_owned());
    }
    parts
}

fn unescape_cql_string(raw: &str) -> Option<String> {
    let stripped = raw.strip_prefix('\'')?.strip_suffix('\'')?;
    Some(stripped.replace("''", "'"))
}

fn decode_hex_blob(raw: &str) -> Option<Vec<u8>> {
    let hex = raw.strip_prefix("0x")?;
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    let bytes = hex.as_bytes();
    for pair in bytes.chunks_exact(2) {
        let s = std::str::from_utf8(pair).ok()?;
        let val = u8::from_str_radix(s, 16).ok()?;
        out.push(val);
    }
    Some(out)
}
