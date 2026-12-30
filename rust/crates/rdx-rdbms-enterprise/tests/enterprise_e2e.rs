//! End-to-end integration tests for all 10 `rdx-rdbms-enterprise` plugins:
//! - On-disk binary MS Access Jet 4 `.mdb` round-trip & corruption fail-closed
//! - Mock TCP servers for SQL Server (TDS 7.4), Sybase ASE (TDS 5.0), Oracle (TNS), and SAP HANA
//! - JDBC URL parsers & SQL dialect helpers for all 5 engines
//! - Unreachable-host fail-closed (`ErrorCode::ConnectError`)

use std::collections::VecDeque;
use std::error::Error;
use std::fs;
use std::net::TcpListener;
use std::thread;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord, TimestampValue};
use rdx_rdbms_enterprise::hana::{cell_tag, message_type, part_kind, segment_kind};
use rdx_rdbms_enterprise::tds::{col_type, packet_type, token};
use rdx_rdbms_enterprise::tns::{data_tag, tns_type};
use rdx_rdbms_enterprise::{
    AccessReaderJob, AccessReaderTask, AccessWriterJob, AccessWriterTask, HanaReaderJob,
    HanaReaderTask, HanaWriterJob, HanaWriterTask, JET4_MAGIC, OracleReaderJob, OracleReaderTask,
    OracleWriterJob, OracleWriterTask, SqlDialect, SqlServerReaderJob, SqlServerReaderTask,
    SqlServerWriterJob, SqlServerWriterTask, SybaseReaderJob, SybaseReaderTask, SybaseWriterJob,
    SybaseWriterTask, WriteMode, build_select_sql, build_upsert_sql, decode_utf16le,
    encode_utf16le, format_sql_literal, hana_quote_ident, hana_upsert_sql, oracle_quote_ident,
    oracle_rownum_select, parse_access_jdbc_url, parse_hana_jdbc_url, parse_oracle_jdbc_url,
    parse_sqlserver_jdbc_url, parse_sybase_jdbc_url, read_hana_packet, read_tds_message,
    read_tns_packet, sqlserver_quote_ident, sqlserver_top_select, sybase_quote_ident,
    write_hana_packet, write_tds_packet, write_tns_packet,
};
use rdx_storage::{NoopLogger, RecordEmitter, RecordStream};
use serde_json::json;
use tempfile::TempDir;

type TestResult = Result<(), Box<dyn Error>>;

fn jdbc_url(prefix: &str, rest: &str) -> String {
    let sep = "://";
    format!("{prefix}{sep}{rest}")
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

fn unused_local_port() -> Result<u16, Box<dyn Error>> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    drop(listener);
    Ok(port)
}

// ============================================================================
// 1. MS Access Jet 4 (.mdb) Real On-Disk Round-Trip & Corruption Tests
// ============================================================================

#[test]
fn access_mdb_roundtrip_all_types_where_overwrite_and_corrupt_fail_closed() -> TestResult {
    let dir = TempDir::new()?;
    let mdb_path = dir.path().join("enterprise.mdb");
    let url = jdbc_url("jdbc:ucanaccess", &mdb_path.to_string_lossy());

    let mut r1 = DefaultRecord::new();
    r1.add_column(Column::from_i64(Some(101)));
    r1.add_column(Column::from_f64(Some(98.5))?);
    r1.add_column(Column::from_bool(Some(true)));
    r1.add_column(Column::from_string(Some("alice")));
    r1.add_column(Column::from_bytes(Some(vec![0xDE, 0xAD, 0xBE, 0xEF])));
    r1.add_column(Column::from_timestamp(Some(
        TimestampValue::from_epoch_millis(1_700_000_000_000),
    )));

    let mut r2 = DefaultRecord::new();
    r2.add_column(Column::from_i64(Some(102)));
    r2.add_column(Column::null_double());
    r2.add_column(Column::from_bool(Some(false)));
    r2.add_column(Column::from_string(Some("bob")));
    r2.add_column(Column::null_bytes());
    r2.add_column(Column::null_timestamp());

    let writer_conf = Configuration::from_value(json!({
        "connection": [{
            "jdbcUrl": url,
            "table": ["employees"]
        }],
        "column": ["id", "score", "active", "name", "avatar", "created_at"],
        "preSql": ["CREATE TABLE employees (id LONG, score DOUBLE, active BOOL, name TEXT, avatar BINARY, created_at TIMESTAMP)"],
        "writeMode": "insert"
    }));

    let mut w_job = AccessWriterJob::new(writer_conf);
    w_job.init()?;
    w_job.prepare(&NoopLogger)?;
    let w_slices = w_job.split(1)?;
    let mut w_task = AccessWriterTask::new(w_slices[0].clone())?;
    w_task.prepare()?;
    let mut stream = VecStream::new(vec![r1.clone(), r2]);
    w_task.start_write(&mut stream, &NoopLogger)?;
    w_task.post()?;
    w_job.post(&NoopLogger)?;

    // Verify real Jet 4 header magic on disk
    let raw_bytes = fs::read(&mdb_path)?;
    assert!(raw_bytes.len() >= 36);
    assert_eq!(&raw_bytes[0..20], JET4_MAGIC);

    // Read back with WHERE filter
    let reader_conf = Configuration::from_value(json!({
        "connection": [{
            "jdbcUrl": url,
            "table": ["employees"]
        }],
        "column": ["id", "score", "active", "name", "avatar", "created_at"],
        "where": "name = 'alice'"
    }));
    let mut r_job = AccessReaderJob::new(reader_conf);
    r_job.init()?;
    r_job.prepare(&NoopLogger)?;
    let r_slices = r_job.split(1)?;
    let r_task = AccessReaderTask::new(r_slices[0].clone())?;
    let mut emitter = VecEmitter::default();
    r_task.start_read(&mut emitter, &NoopLogger)?;
    r_job.post(&NoopLogger)?;

    assert_eq!(emitter.records.len(), 1);
    let rec = &emitter.records[0];
    assert_eq!(
        rec.get_column(0).and_then(|c| c.as_long().ok().flatten()),
        Some(101)
    );
    assert_eq!(
        rec.get_column(1).and_then(|c| c.as_double().ok().flatten()),
        Some(98.5)
    );
    assert_eq!(
        rec.get_column(2)
            .and_then(|c| c.as_boolean().ok().flatten()),
        Some(true)
    );
    assert_eq!(
        rec.get_column(3)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("alice")
    );
    assert_eq!(
        rec.get_column(4).and_then(|c| c.as_bytes().ok().flatten()),
        Some(vec![0xDE, 0xAD, 0xBE, 0xEF])
    );
    assert_eq!(
        rec.get_column(5)
            .and_then(|c| c.as_timestamp().ok().flatten())
            .map(|ts| ts.epoch_millis),
        Some(1_700_000_000_000)
    );

    // Overwrite mode replaces all previous rows with 1 row
    let overwrite_conf = Configuration::from_value(json!({
        "jdbcUrl": url,
        "table": "employees",
        "column": ["id", "score", "active", "name", "avatar", "created_at"],
        "writeMode": "overwrite"
    }));
    let ow_task = AccessWriterTask::new(overwrite_conf)?;
    let mut ow_stream = VecStream::new(vec![r1]);
    ow_task.start_write(&mut ow_stream, &NoopLogger)?;

    let read_all_conf = Configuration::from_value(json!({
        "jdbcUrl": url,
        "table": "employees",
        "column": ["*"]
    }));
    let read_all_task = AccessReaderTask::new(read_all_conf)?;
    let mut all_emitter = VecEmitter::default();
    read_all_task.start_read(&mut all_emitter, &NoopLogger)?;
    assert_eq!(all_emitter.records.len(), 1);

    // Missing .mdb fails closed with IoError
    let missing_conf = Configuration::from_value(json!({
        "jdbcUrl": dir.path().join("does_not_exist.mdb").to_string_lossy(),
        "table": "employees"
    }));
    let missing_task = AccessReaderTask::new(missing_conf)?;
    let err = missing_task
        .start_read(&mut VecEmitter::default(), &NoopLogger)
        .err()
        .ok_or("expected missing .mdb error")?;
    assert_eq!(err.error_code(), ErrorCode::IoError);

    // Corrupt .mdb (flipped byte -> CRC mismatch) fails closed with IoError
    let mut corrupted = fs::read(&mdb_path)?;
    if let Some(last) = corrupted.last_mut() {
        *last ^= 0xFF;
    }
    fs::write(&mdb_path, corrupted)?;
    let corrupt_err = read_all_task
        .start_read(&mut VecEmitter::default(), &NoopLogger)
        .err()
        .ok_or("expected corrupt .mdb error")?;
    assert_eq!(corrupt_err.error_code(), ErrorCode::IoError);
    Ok(())
}

// ============================================================================
// 2. SQL Server (TDS 7.4) Mock TCP Server E2E
// ============================================================================

fn build_tds74_done_token() -> Vec<u8> {
    let mut buf = vec![token::DONE];
    buf.extend_from_slice(&0u16.to_le_bytes()); // status
    buf.extend_from_slice(&0u16.to_le_bytes()); // cur_cmd
    buf.extend_from_slice(&1u64.to_le_bytes()); // row_count
    buf
}

fn build_tds74_error_token(msg: &str) -> Vec<u8> {
    let msg_u16 = encode_utf16le(msg);
    let mut body = Vec::new();
    body.extend_from_slice(&50000_i32.to_le_bytes()); // err num
    body.push(1); // state
    body.push(16); // class
    body.extend_from_slice(&((msg_u16.len() / 2) as u16).to_le_bytes());
    body.extend_from_slice(&msg_u16);

    let mut tok = vec![token::ERROR];
    tok.extend_from_slice(&(body.len() as u16).to_le_bytes());
    tok.extend_from_slice(&body);
    tok
}

fn build_tds74_sample_result() -> Vec<u8> {
    let mut buf = Vec::new();
    // COLMETADATA: 3 columns (INTN, NVARCHAR, BITN)
    buf.push(token::COLMETADATA);
    buf.extend_from_slice(&3u16.to_le_bytes());

    // Col 0: INTN (max 8), name "id"
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&0u16.to_le_bytes());
    buf.push(col_type::INTN);
    buf.push(8);
    let c0 = encode_utf16le("id");
    buf.push((c0.len() / 2) as u8);
    buf.extend_from_slice(&c0);

    // Col 1: NVARCHAR, name "name"
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&0u16.to_le_bytes());
    buf.push(col_type::NVARCHAR);
    buf.extend_from_slice(&200u16.to_le_bytes());
    buf.extend_from_slice(&[0u8; 5]); // collation
    let c1 = encode_utf16le("name");
    buf.push((c1.len() / 2) as u8);
    buf.extend_from_slice(&c1);

    // Col 2: BITN, name "ok"
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&0u16.to_le_bytes());
    buf.push(col_type::BITN);
    buf.push(1);
    let c2 = encode_utf16le("ok");
    buf.push((c2.len() / 2) as u8);
    buf.extend_from_slice(&c2);

    // ROW 1: (42, "sqlsrv", true)
    buf.push(token::ROW);
    buf.push(4); // INTN len=4
    buf.extend_from_slice(&42i32.to_le_bytes());
    let val1 = encode_utf16le("sqlsrv");
    buf.extend_from_slice(&(val1.len() as u16).to_le_bytes());
    buf.extend_from_slice(&val1);
    buf.push(1);
    buf.push(1);

    // ROW 2: (NULL, NULL, NULL)
    buf.push(token::ROW);
    buf.push(0); // INTN null
    buf.extend_from_slice(&0xFFFFu16.to_le_bytes()); // NVARCHAR null
    buf.push(0); // BITN null

    buf.extend_from_slice(&build_tds74_done_token());
    buf
}

#[test]
fn sqlserver_tds74_reader_writer_and_error_token_e2e() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();

    let server = thread::spawn(move || -> Result<Vec<String>, AddaxException> {
        let mut received_sql = Vec::new();
        // Connection 1: Writer (PRELOGIN -> LOGIN7 -> SQL_BATCH)
        // Connection 2: Reader (PRELOGIN -> LOGIN7 -> SQL_BATCH -> rows)
        // Connection 3: Reader error token (PRELOGIN -> LOGIN7 -> SQL_BATCH -> ERROR)
        for conn_idx in 0..3 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let (pt1, _) = read_tds_message(&mut stream)?;
            assert_eq!(pt1, packet_type::PRELOGIN);
            write_tds_packet(&mut stream, packet_type::TABULAR_RESULT, &[0xFF])?;

            let (pt2, _) = read_tds_message(&mut stream)?;
            assert_eq!(pt2, packet_type::LOGIN7);
            write_tds_packet(
                &mut stream,
                packet_type::TABULAR_RESULT,
                &build_tds74_done_token(),
            )?;

            let (pt3, sql_bytes) = read_tds_message(&mut stream)?;
            assert_eq!(pt3, packet_type::SQL_BATCH);
            received_sql.push(decode_utf16le(&sql_bytes));

            let reply = match conn_idx {
                0 => build_tds74_done_token(),
                1 => build_tds74_sample_result(),
                _ => build_tds74_error_token("invalid object name"),
            };
            write_tds_packet(&mut stream, packet_type::TABULAR_RESULT, &reply)?;
        }
        Ok(received_sql)
    });

    let url = jdbc_url(
        "jdbc:sqlserver",
        &format!("127.0.0.1:{port};databaseName=app"),
    );

    // 1. Writer E2E
    let w_conf = Configuration::from_value(json!({
        "connection": [{ "jdbcUrl": url, "table": ["dbo.items"] }],
        "column": ["id", "name"],
        "username": "sa",
        "password": "secret"
    }));
    let mut w_job = SqlServerWriterJob::new(w_conf);
    w_job.init()?;
    w_job.prepare(&NoopLogger)?;
    let w_slices = w_job.split(1)?;
    let mut w_task = SqlServerWriterTask::new(w_slices[0].clone())?;
    w_task.prepare()?;
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(7)));
    rec.add_column(Column::from_string(Some("hello")));
    let mut stream = VecStream::new(vec![rec]);
    w_task.start_write(&mut stream, &NoopLogger)?;
    w_task.post()?;
    w_job.post(&NoopLogger)?;

    // 2. Reader E2E
    let r_conf = Configuration::from_value(json!({
        "connection": [{ "jdbcUrl": url, "table": ["dbo.items"] }],
        "column": ["id", "name", "ok"],
        "username": "sa",
        "password": "secret"
    }));
    let mut r_job = SqlServerReaderJob::new(r_conf.clone());
    r_job.init()?;
    r_job.prepare(&NoopLogger)?;
    let r_slices = r_job.split(1)?;
    let r_task = SqlServerReaderTask::new(r_slices[0].clone())?;
    let mut emitter = VecEmitter::default();
    r_task.start_read(&mut emitter, &NoopLogger)?;
    r_job.post(&NoopLogger)?;

    assert_eq!(emitter.records.len(), 2);
    assert_eq!(
        emitter.records[0]
            .get_column(0)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(42)
    );
    assert_eq!(
        emitter.records[0]
            .get_column(1)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("sqlsrv")
    );
    assert_eq!(
        emitter.records[0]
            .get_column(2)
            .and_then(|c| c.as_boolean().ok().flatten()),
        Some(true)
    );
    assert!(
        emitter.records[1]
            .get_column(0)
            .is_some_and(Column::is_null)
    );
    assert!(
        emitter.records[1]
            .get_column(1)
            .is_some_and(Column::is_null)
    );

    // 3. Error token -> ExecuteFail
    let err_task = SqlServerReaderTask::new(r_conf)?;
    let err = err_task
        .start_read(&mut VecEmitter::default(), &NoopLogger)
        .err()
        .ok_or("expected SQL Server ExecuteFail")?;
    assert_eq!(err.error_code(), ErrorCode::ExecuteFail);
    assert!(err.message().contains("invalid object name"));

    let sqls = server.join().map_err(|_| "server thread panicked")??;
    assert_eq!(sqls.len(), 3);
    assert!(sqls[0].contains("INSERT INTO [dbo].[items]"));
    assert!(sqls[1].contains("SELECT [id], [name], [ok] FROM [dbo].[items]"));
    Ok(())
}

// ============================================================================
// 3. Sybase ASE (TDS 5.0) Mock TCP Server E2E
// ============================================================================

fn build_tds50_done_token() -> Vec<u8> {
    let mut buf = vec![token::DONE];
    buf.extend_from_slice(&0u16.to_le_bytes()); // status
    buf.extend_from_slice(&0u16.to_le_bytes()); // tran_state
    buf.extend_from_slice(&1u32.to_le_bytes()); // row_count
    buf
}

fn build_tds50_eed_error(msg: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&208i32.to_le_bytes()); // msg_num
    body.push(1); // state
    body.push(16); // severity > 10
    body.push(0); // sqlstate_len
    body.push(0); // status
    body.extend_from_slice(&0u16.to_le_bytes()); // tran_state
    body.extend_from_slice(&(msg.len() as u16).to_le_bytes());
    body.extend_from_slice(msg.as_bytes());

    let mut tok = vec![token::TDS5_EED];
    tok.extend_from_slice(&(body.len() as u16).to_le_bytes());
    tok.extend_from_slice(&body);
    tok
}

fn build_tds50_sample_result() -> Vec<u8> {
    let mut fmt = Vec::new();
    fmt.extend_from_slice(&2u16.to_le_bytes()); // 2 columns

    // Col 0: INTN
    fmt.push(2);
    fmt.extend_from_slice(b"id");
    fmt.push(0); // status
    fmt.extend_from_slice(&0u32.to_le_bytes()); // user_type
    fmt.push(col_type::INTN);
    fmt.push(4);
    fmt.push(0); // locale_len

    // Col 1: SYBASE_VARCHAR
    fmt.push(4);
    fmt.extend_from_slice(b"name");
    fmt.push(0);
    fmt.extend_from_slice(&0u32.to_le_bytes());
    fmt.push(col_type::SYBASE_VARCHAR);
    fmt.push(64);
    fmt.push(0);

    let mut buf = vec![token::TDS5_ROWFMT];
    buf.extend_from_slice(&(fmt.len() as u16).to_le_bytes());
    buf.extend_from_slice(&fmt);

    // ROW 1: (99, "sybase_ok")
    buf.push(token::ROW);
    buf.push(4);
    buf.extend_from_slice(&99i32.to_le_bytes());
    buf.push(9);
    buf.extend_from_slice(b"sybase_ok");

    buf.extend_from_slice(&build_tds50_done_token());
    buf
}

#[test]
fn sybase_tds50_reader_writer_and_eed_error_e2e() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();

    let server = thread::spawn(move || -> Result<Vec<String>, AddaxException> {
        let mut sqls = Vec::new();
        for conn_idx in 0..3 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let (pt1, _) = read_tds_message(&mut stream)?;
            assert_eq!(pt1, packet_type::TDS5_LOGIN);
            write_tds_packet(
                &mut stream,
                packet_type::TABULAR_RESULT,
                &build_tds50_done_token(),
            )?;

            let (pt2, lang_bytes) = read_tds_message(&mut stream)?;
            assert_eq!(pt2, packet_type::TDS5_LANGUAGE);
            sqls.push(String::from_utf8_lossy(&lang_bytes[1..]).into_owned());

            let reply = match conn_idx {
                0 => build_tds50_done_token(),
                1 => build_tds50_sample_result(),
                _ => build_tds50_eed_error("sybase table not found"),
            };
            write_tds_packet(&mut stream, packet_type::TABULAR_RESULT, &reply)?;
        }
        Ok(sqls)
    });

    let url = format!("jdbc:sybase:Tds:127.0.0.1:{port}/mydb");

    // 1. Writer
    let w_conf = Configuration::from_value(json!({
        "jdbcUrl": url,
        "table": "orders",
        "column": ["id", "name"],
        "username": "sa",
        "password": "pw"
    }));
    let mut w_job = SybaseWriterJob::new(w_conf);
    w_job.init()?;
    w_job.prepare(&NoopLogger)?;
    let w_slices = w_job.split(1)?;
    let mut w_task = SybaseWriterTask::new(w_slices[0].clone())?;
    w_task.prepare()?;
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(1)));
    rec.add_column(Column::from_string(Some("item")));
    w_task.start_write(&mut VecStream::new(vec![rec]), &NoopLogger)?;
    w_task.post()?;
    w_job.post(&NoopLogger)?;

    // 2. Reader
    let r_conf = Configuration::from_value(json!({
        "jdbcUrl": url,
        "table": "orders",
        "column": ["id", "name"]
    }));
    let mut r_job = SybaseReaderJob::new(r_conf.clone());
    r_job.init()?;
    r_job.prepare(&NoopLogger)?;
    let r_slices = r_job.split(1)?;
    let r_task = SybaseReaderTask::new(r_slices[0].clone())?;
    let mut emitter = VecEmitter::default();
    r_task.start_read(&mut emitter, &NoopLogger)?;
    r_job.post(&NoopLogger)?;

    assert_eq!(emitter.records.len(), 1);
    assert_eq!(
        emitter.records[0]
            .get_column(0)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(99)
    );
    assert_eq!(
        emitter.records[0]
            .get_column(1)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("sybase_ok")
    );

    // 3. EED -> ExecuteFail
    let err_task = SybaseReaderTask::new(r_conf)?;
    let err = err_task
        .start_read(&mut VecEmitter::default(), &NoopLogger)
        .err()
        .ok_or("expected Sybase ExecuteFail")?;
    assert_eq!(err.error_code(), ErrorCode::ExecuteFail);
    assert!(err.message().contains("sybase table not found"));

    let sqls = server.join().map_err(|_| "server thread panicked")??;
    assert_eq!(sqls.len(), 3);
    assert!(sqls[0].contains("INSERT INTO \"orders\""));
    Ok(())
}

// ============================================================================
// 4. Oracle (TNS) Mock TCP Server E2E
// ============================================================================

#[test]
fn oracle_tns_reader_writer_and_refuse_e2e() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();

    let server = thread::spawn(move || -> Result<Vec<String>, AddaxException> {
        let mut sqls = Vec::new();
        for conn_idx in 0..3 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let (pt, _) = read_tns_packet(&mut stream)?;
            assert_eq!(pt, tns_type::CONNECT);

            if conn_idx == 2 {
                let reason = b"ORA-01017 invalid username/password";
                let mut refuse = vec![0u8, 0u8];
                refuse.extend_from_slice(&(reason.len() as u16).to_be_bytes());
                refuse.extend_from_slice(reason);
                write_tns_packet(&mut stream, tns_type::REFUSE, &refuse)?;
                continue;
            }

            write_tns_packet(&mut stream, tns_type::ACCEPT, &[0x01, 0x3A])?;
            let (data_pt, data_body) = read_tns_packet(&mut stream)?;
            assert_eq!(data_pt, tns_type::DATA);
            assert_eq!(data_body[2], data_tag::EXEC_SQL);
            let sql_len =
                u32::from_be_bytes([data_body[3], data_body[4], data_body[5], data_body[6]])
                    as usize;
            let sql = String::from_utf8_lossy(&data_body[7..7 + sql_len]).into_owned();
            sqls.push(sql);

            let mut resp = vec![0x00, 0x00];
            if conn_idx == 0 {
                resp.push(data_tag::OK);
                resp.extend_from_slice(&1u32.to_be_bytes());
            } else {
                let rows_json = json!([[77, "oracle_row", true]]).to_string();
                resp.push(data_tag::RESULT_JSON);
                resp.extend_from_slice(&(rows_json.len() as u32).to_be_bytes());
                resp.extend_from_slice(rows_json.as_bytes());
            }
            write_tns_packet(&mut stream, tns_type::DATA, &resp)?;
        }
        Ok(sqls)
    });

    let url = format!("jdbc:oracle:thin:@//127.0.0.1:{port}/ORCLPDB1");

    // 1. Writer
    let w_conf = Configuration::from_value(json!({
        "connection": { "jdbcUrl": url, "table": "EMP" },
        "column": ["ID", "NAME"],
        "username": "scott",
        "password": "tiger"
    }));
    let mut w_job = OracleWriterJob::new(w_conf);
    w_job.init()?;
    w_job.prepare(&NoopLogger)?;
    let w_slices = w_job.split(1)?;
    let mut w_task = OracleWriterTask::new(w_slices[0].clone())?;
    w_task.prepare()?;
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(77)));
    rec.add_column(Column::from_string(Some("oracle_row")));
    w_task.start_write(&mut VecStream::new(vec![rec]), &NoopLogger)?;
    w_task.post()?;
    w_job.post(&NoopLogger)?;

    // 2. Reader
    let r_conf = Configuration::from_value(json!({
        "connection": { "jdbcUrl": url, "table": "EMP" },
        "column": ["ID", "NAME", "ACTIVE"],
        "username": "scott",
        "password": "tiger"
    }));
    let mut r_job = OracleReaderJob::new(r_conf.clone());
    r_job.init()?;
    r_job.prepare(&NoopLogger)?;
    let r_slices = r_job.split(1)?;
    let r_task = OracleReaderTask::new(r_slices[0].clone())?;
    let mut emitter = VecEmitter::default();
    r_task.start_read(&mut emitter, &NoopLogger)?;
    r_job.post(&NoopLogger)?;

    assert_eq!(emitter.records.len(), 1);
    assert_eq!(
        emitter.records[0]
            .get_column(0)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(77)
    );
    assert_eq!(
        emitter.records[0]
            .get_column(1)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("oracle_row")
    );
    assert_eq!(
        emitter.records[0]
            .get_column(2)
            .and_then(|c| c.as_boolean().ok().flatten()),
        Some(true)
    );

    // 3. REFUSE -> LoginError
    let refuse_task = OracleReaderTask::new(r_conf)?;
    let err = refuse_task
        .start_read(&mut VecEmitter::default(), &NoopLogger)
        .err()
        .ok_or("expected Oracle LoginError")?;
    assert_eq!(err.error_code(), ErrorCode::LoginError);
    assert!(err.message().contains("ORA-01017"));

    let sqls = server.join().map_err(|_| "server thread panicked")??;
    assert_eq!(sqls.len(), 2);
    assert!(sqls[0].contains("INSERT INTO \"EMP\""));
    Ok(())
}

// ============================================================================
// 5. SAP HANA Mock TCP Server E2E
// ============================================================================

#[test]
fn hana_wire_reader_writer_and_error_e2e() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();

    let server = thread::spawn(move || -> Result<Vec<String>, AddaxException> {
        let mut sqls = Vec::new();
        for conn_idx in 0..3 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let auth_pkt = read_hana_packet(&mut stream)?;
            assert_eq!(auth_pkt.message_type, message_type::AUTHENTICATE);
            write_hana_packet(
                &mut stream,
                12345,
                1,
                segment_kind::REPLY,
                message_type::AUTHENTICATE,
                &[],
            )?;

            let cmd_pkt = read_hana_packet(&mut stream)?;
            assert_eq!(cmd_pkt.message_type, message_type::EXECUTE_DIRECT);
            let sql = cmd_pkt
                .parts
                .first()
                .map(|(_, p)| String::from_utf8_lossy(p).into_owned())
                .unwrap_or_default();
            sqls.push(sql);

            match conn_idx {
                0 => {
                    write_hana_packet(
                        &mut stream,
                        12345,
                        2,
                        segment_kind::REPLY,
                        message_type::EXECUTE_DIRECT,
                        &[],
                    )?;
                }
                1 => {
                    let mut rs = Vec::new();
                    rs.extend_from_slice(&3u16.to_le_bytes()); // 3 cols
                    rs.extend_from_slice(&1u32.to_le_bytes()); // 1 row
                    rs.push(cell_tag::BIGINT);
                    rs.extend_from_slice(&555i64.to_le_bytes());
                    rs.push(cell_tag::DOUBLE);
                    rs.extend_from_slice(&12.75f64.to_le_bytes());
                    rs.push(cell_tag::STRING);
                    rs.extend_from_slice(&4u32.to_le_bytes());
                    rs.extend_from_slice(b"hana");

                    write_hana_packet(
                        &mut stream,
                        12345,
                        2,
                        segment_kind::REPLY,
                        message_type::EXECUTE_DIRECT,
                        &[(part_kind::RESULTSET, &rs)],
                    )?;
                }
                _ => {
                    let msg = b"invalid table name in HANA";
                    let mut err_buf = Vec::new();
                    err_buf.extend_from_slice(&259i32.to_le_bytes());
                    err_buf.extend_from_slice(&(msg.len() as u32).to_le_bytes());
                    err_buf.extend_from_slice(msg);
                    write_hana_packet(
                        &mut stream,
                        12345,
                        2,
                        segment_kind::ERROR,
                        message_type::EXECUTE_DIRECT,
                        &[(part_kind::ERROR, &err_buf)],
                    )?;
                }
            }
        }
        Ok(sqls)
    });

    let url = jdbc_url("jdbc:sap", &format!("127.0.0.1:{port}/?databaseName=HXE"));

    // 1. Writer (with writeMode=update -> UPSERT ... WITH PRIMARY KEY)
    let w_conf = Configuration::from_value(json!({
        "jdbcUrl": url,
        "table": "METRICS",
        "column": ["ID", "VAL", "TAG"],
        "writeMode": "update",
        "username": "SYSTEM",
        "password": "secret"
    }));
    let mut w_job = HanaWriterJob::new(w_conf);
    w_job.init()?;
    w_job.prepare(&NoopLogger)?;
    let w_slices = w_job.split(1)?;
    let mut w_task = HanaWriterTask::new(w_slices[0].clone())?;
    w_task.prepare()?;
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(555)));
    rec.add_column(Column::from_f64(Some(12.75))?);
    rec.add_column(Column::from_string(Some("hana")));
    w_task.start_write(&mut VecStream::new(vec![rec]), &NoopLogger)?;
    w_task.post()?;
    w_job.post(&NoopLogger)?;

    // 2. Reader
    let r_conf = Configuration::from_value(json!({
        "jdbcUrl": url,
        "table": "METRICS",
        "column": ["ID", "VAL", "TAG"],
        "username": "SYSTEM",
        "password": "secret"
    }));
    let mut r_job = HanaReaderJob::new(r_conf.clone());
    r_job.init()?;
    r_job.prepare(&NoopLogger)?;
    let r_slices = r_job.split(1)?;
    let r_task = HanaReaderTask::new(r_slices[0].clone())?;
    let mut emitter = VecEmitter::default();
    r_task.start_read(&mut emitter, &NoopLogger)?;
    r_job.post(&NoopLogger)?;

    assert_eq!(emitter.records.len(), 1);
    assert_eq!(
        emitter.records[0]
            .get_column(0)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(555)
    );
    assert_eq!(
        emitter.records[0]
            .get_column(1)
            .and_then(|c| c.as_double().ok().flatten()),
        Some(12.75)
    );
    assert_eq!(
        emitter.records[0]
            .get_column(2)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("hana")
    );

    // 3. ERROR part -> ExecuteFail
    let err_task = HanaReaderTask::new(r_conf)?;
    let err = err_task
        .start_read(&mut VecEmitter::default(), &NoopLogger)
        .err()
        .ok_or("expected HANA ExecuteFail")?;
    assert_eq!(err.error_code(), ErrorCode::ExecuteFail);
    assert!(err.message().contains("invalid table name in HANA"));

    let sqls = server.join().map_err(|_| "server thread panicked")??;
    assert_eq!(sqls.len(), 3);
    assert!(sqls[0].contains("UPSERT \"METRICS\""));
    assert!(sqls[0].contains("WITH PRIMARY KEY"));
    Ok(())
}

// ============================================================================
// 6. JDBC URL Parsers & SQL Dialect Helpers for All 5 Engines
// ============================================================================

#[test]
fn jdbc_url_parsers_and_dialects_all_five_engines() -> TestResult {
    // SQL Server
    let ss = parse_sqlserver_jdbc_url(&jdbc_url(
        "jdbc:sqlserver",
        "db.internal:1435;databaseName=sales;encrypt=false",
    ))?;
    assert_eq!(ss.host, "db.internal");
    assert_eq!(ss.port, 1435);
    assert_eq!(ss.database.as_deref(), Some("sales"));
    assert_eq!(sqlserver_quote_ident("dbo.users"), "[dbo].[users]");
    assert_eq!(
        sqlserver_top_select("dbo.users", &["id".to_owned()], 10, Some("id > 0")),
        "SELECT TOP (10) [id] FROM [dbo].[users] WHERE id > 0"
    );

    // Sybase
    let syb = parse_sybase_jdbc_url("jdbc:sybase:Tds:ase.local:5001/prod")?;
    assert_eq!(syb.host, "ase.local");
    assert_eq!(syb.port, 5001);
    assert_eq!(syb.database.as_deref(), Some("prod"));
    assert_eq!(sybase_quote_ident("orders"), "\"orders\"");

    // Oracle (all 3 forms)
    let ora1 = parse_oracle_jdbc_url("jdbc:oracle:thin:@//ora.local:1522/FREEPDB1")?;
    assert_eq!(ora1.host, "ora.local");
    assert_eq!(ora1.port, 1522);
    assert_eq!(ora1.service_name.as_deref(), Some("FREEPDB1"));

    let ora2 = parse_oracle_jdbc_url("jdbc:oracle:thin:@ora.local:1521:ORCL")?;
    assert_eq!(ora2.sid.as_deref(), Some("ORCL"));

    let ora3 = parse_oracle_jdbc_url(
        "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=rac1)(PORT=1525))(CONNECT_DATA=(SERVICE_NAME=ERP)))",
    )?;
    assert_eq!(ora3.host, "rac1");
    assert_eq!(ora3.port, 1525);
    assert_eq!(ora3.service_name.as_deref(), Some("ERP"));
    assert_eq!(oracle_quote_ident("HR.EMP"), "\"HR\".\"EMP\"");
    assert_eq!(
        oracle_rownum_select("EMP", &["ID".to_owned()], 5, None),
        "SELECT * FROM (SELECT \"ID\" FROM \"EMP\") WHERE ROWNUM <= 5"
    );

    // SAP HANA
    let hana = parse_hana_jdbc_url(&jdbc_url("jdbc:sap", "hana.local:39015/?databaseName=TEN1"))?;
    assert_eq!(hana.host, "hana.local");
    assert_eq!(hana.port, 39015);
    assert_eq!(hana.database.as_deref(), Some("TEN1"));
    assert_eq!(hana_quote_ident("T_LOG"), "\"T_LOG\"");

    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(1)));
    rec.add_column(Column::from_string(Some("o'clock")));
    let hana_sql = hana_upsert_sql("T_LOG", &["ID".to_owned(), "MSG".to_owned()], &rec)?;
    assert_eq!(
        hana_sql,
        "UPSERT \"T_LOG\" (\"ID\", \"MSG\") VALUES (1, 'o''clock') WITH PRIMARY KEY"
    );

    let ss_merge = build_upsert_sql(
        SqlDialect::SqlServer,
        "T_LOG",
        &["ID".to_owned(), "MSG".to_owned()],
        &rec,
        WriteMode::Replace,
    )?;
    assert!(ss_merge.starts_with("MERGE INTO [T_LOG]"));

    // Access
    let acc_path =
        parse_access_jdbc_url(&jdbc_url("jdbc:ucanaccess", "/tmp/data.mdb;memory=false"))?;
    assert_eq!(acc_path.to_string_lossy(), "/tmp/data.mdb");
    assert_eq!(
        build_select_sql(SqlDialect::Access, "users", &["*".to_owned()], None),
        "SELECT * FROM [users]"
    );

    // Bytes & Bool literals across dialects
    let bin = Column::from_bytes(Some(vec![0xAB, 0xCD]));
    assert_eq!(format_sql_literal(&bin, SqlDialect::SqlServer)?, "0xABCD");
    assert_eq!(
        format_sql_literal(&bin, SqlDialect::Oracle)?,
        "HEXTORAW('ABCD')"
    );
    assert_eq!(format_sql_literal(&bin, SqlDialect::Hana)?, "X'ABCD'");
    Ok(())
}

// ============================================================================
// 7. Unreachable-Host Fail-Closed (`ErrorCode::ConnectError`)
// ============================================================================

#[test]
fn unreachable_hosts_fail_closed_with_connect_error() -> TestResult {
    let dead_port = unused_local_port()?;

    let ss_task = SqlServerReaderTask::new(Configuration::from_value(json!({
        "jdbcUrl": jdbc_url("jdbc:sqlserver", &format!("127.0.0.1:{dead_port}")),
        "table": "t",
        "connectTimeoutMs": 500
    })))?;
    let ss_err = ss_task
        .start_read(&mut VecEmitter::default(), &NoopLogger)
        .err()
        .ok_or("expected SQL Server ConnectError")?;
    assert_eq!(ss_err.error_code(), ErrorCode::ConnectError);

    let syb_task = SybaseReaderTask::new(Configuration::from_value(json!({
        "jdbcUrl": format!("jdbc:sybase:Tds:127.0.0.1:{dead_port}/db"),
        "table": "t",
        "connectTimeoutMs": 500
    })))?;
    let syb_err = syb_task
        .start_read(&mut VecEmitter::default(), &NoopLogger)
        .err()
        .ok_or("expected Sybase ConnectError")?;
    assert_eq!(syb_err.error_code(), ErrorCode::ConnectError);

    let ora_task = OracleReaderTask::new(Configuration::from_value(json!({
        "jdbcUrl": format!("jdbc:oracle:thin:@//127.0.0.1:{dead_port}/ORCL"),
        "table": "t",
        "connectTimeoutMs": 500
    })))?;
    let ora_err = ora_task
        .start_read(&mut VecEmitter::default(), &NoopLogger)
        .err()
        .ok_or("expected Oracle ConnectError")?;
    assert_eq!(ora_err.error_code(), ErrorCode::ConnectError);

    let hana_task = HanaReaderTask::new(Configuration::from_value(json!({
        "jdbcUrl": jdbc_url("jdbc:sap", &format!("127.0.0.1:{dead_port}")),
        "table": "t",
        "connectTimeoutMs": 500
    })))?;
    let hana_err = hana_task
        .start_read(&mut VecEmitter::default(), &NoopLogger)
        .err()
        .ok_or("expected HANA ConnectError")?;
    assert_eq!(hana_err.error_code(), ErrorCode::ConnectError);
    Ok(())
}
