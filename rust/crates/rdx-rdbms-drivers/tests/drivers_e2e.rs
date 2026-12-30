#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_rdbms_drivers::{
    ClickHouseReaderJob, ClickHouseReaderTask, ClickHouseWriterJob, ClickHouseWriterTask,
    DriverLogger, MysqlReaderJob, MysqlReaderTask, MysqlWriterJob, MysqlWriterTask, NoopLogger,
    PostgresqlReaderJob, PostgresqlReaderTask, PostgresqlWriterJob, PostgresqlWriterTask,
    RecordEmitter, RecordStream, SqlDialect, parse_jdbc_url,
};
use serde_json::json;

#[derive(Default)]
struct CapturingLogger {
    warnings: Mutex<Vec<(String, String)>>,
}

impl CapturingLogger {
    fn warning_messages(&self) -> Vec<(String, String)> {
        self.warnings
            .lock()
            .expect("capturing logger mutex poisoned")
            .clone()
    }
}

impl DriverLogger for CapturingLogger {
    fn info(&self, _logger: &str, _msg: &str) {}

    fn warn(&self, logger: &str, msg: &str) {
        self.warnings
            .lock()
            .expect("capturing logger mutex poisoned")
            .push((logger.to_string(), msg.to_string()));
    }

    fn error(&self, _logger: &str, _msg: &str) {}
}

#[derive(Default)]
struct VecEmitter {
    records: Vec<DefaultRecord>,
    dirty_messages: Vec<String>,
}

impl RecordEmitter for VecEmitter {
    fn send(&mut self, record: DefaultRecord) -> Result<(), AddaxException> {
        self.records.push(record);
        Ok(())
    }

    fn dirty(&mut self, _record: Option<DefaultRecord>, msg: &str) {
        self.dirty_messages.push(msg.to_string());
    }
}

struct VecStream {
    records: VecDeque<DefaultRecord>,
    dirty_messages: Vec<String>,
}

impl VecStream {
    fn new(records: Vec<DefaultRecord>) -> Self {
        Self {
            records: VecDeque::from(records),
            dirty_messages: Vec::new(),
        }
    }
}

impl RecordStream for VecStream {
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException> {
        Ok(self.records.pop_front())
    }

    fn dirty(&mut self, _record: DefaultRecord, msg: &str) {
        self.dirty_messages.push(msg.to_string());
    }
}

fn closed_local_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().expect("read local addr").port();
    drop(listener);
    port
}

#[derive(Debug, Clone)]
struct RecordedRequest {
    target: String,
    user_header: Option<String>,
    key_header: Option<String>,
    auth_header: Option<String>,
    body: String,
}

fn read_http_request(stream: &mut std::net::TcpStream) -> Option<RecordedRequest> {
    let mut reader = BufReader::new(stream);
    let mut request_line = String::new();
    let bytes = reader.read_line(&mut request_line).ok()?;
    if bytes == 0 {
        return None;
    }
    let target = request_line
        .split_whitespace()
        .nth(1)
        .unwrap_or("/")
        .to_string();

    let mut content_length: usize = 0;
    let mut user_header = None;
    let mut key_header = None;
    let mut auth_header = None;

    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line).ok()?;
        if n == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        let Some((name, val)) = line.split_once(':') else {
            continue;
        };
        let key = name.trim();
        let value = val.trim();
        if key.eq_ignore_ascii_case("content-length") {
            content_length = value.parse().unwrap_or(0);
        } else if key.eq_ignore_ascii_case("x-clickhouse-user") {
            user_header = Some(value.to_string());
        } else if key.eq_ignore_ascii_case("x-clickhouse-key") {
            key_header = Some(value.to_string());
        } else if key.eq_ignore_ascii_case("authorization") {
            auth_header = Some(value.to_string());
        }
    }

    let mut body_bytes = vec![0_u8; content_length];
    if content_length > 0 {
        reader.read_exact(&mut body_bytes).ok()?;
    }
    let body = String::from_utf8_lossy(&body_bytes).into_owned();

    Some(RecordedRequest {
        target,
        user_header,
        key_header,
        auth_header,
        body,
    })
}

fn write_http_response(stream: &mut std::net::TcpStream, status_line: &str, body: &str) {
    let resp = format!(
        "HTTP/1.1 {status_line}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes());
    let _ = stream.flush();
}

#[test]
fn test_jdbc_url_parsing_all_dialects() {
    let mysql = parse_jdbc_url("jdbc:mysql://db.internal:3307/orders?useSSL=false&charSet=utf8mb4")
        .expect("parse mysql url");
    assert_eq!(mysql.dialect, SqlDialect::MySql);
    assert_eq!(mysql.host, "db.internal");
    assert_eq!(mysql.port, 3307);
    assert_eq!(mysql.database, "orders");
    assert_eq!(
        mysql.params.get("useSSL").map(String::as_str),
        Some("false")
    );
    assert_eq!(
        mysql.params.get("charSet").map(String::as_str),
        Some("utf8mb4")
    );

    let pg_default = parse_jdbc_url("jdbc:postgresql://127.0.0.1/warehouse").expect("parse pg url");
    assert_eq!(pg_default.dialect, SqlDialect::PostgreSql);
    assert_eq!(pg_default.host, "127.0.0.1");
    assert_eq!(pg_default.port, 5432);
    assert_eq!(pg_default.database, "warehouse");

    let ch_default = parse_jdbc_url("jdbc:clickhouse://127.0.0.1/analytics").expect("parse ch url");
    assert_eq!(ch_default.dialect, SqlDialect::ClickHouse);
    assert_eq!(ch_default.scheme, "http");
    assert_eq!(ch_default.port, 8123);
    assert_eq!(ch_default.database, "analytics");

    let ch_http_url = concat!(
        "jdbc:clickhouse:",
        "http",
        "://127.0.0.1:18123/metrics?compress=0"
    );
    let ch_http = parse_jdbc_url(ch_http_url).expect("parse ch http url");
    assert_eq!(ch_http.dialect, SqlDialect::ClickHouse);
    assert_eq!(ch_http.scheme, "http");
    assert_eq!(ch_http.port, 18123);
    assert_eq!(ch_http.database, "metrics");
    assert_eq!(
        ch_http.params.get("compress").map(String::as_str),
        Some("0")
    );

    let ch_https_url = concat!("jdbc:clickhouse:", "https", "://127.0.0.1:8443/secure");
    let ch_https = parse_jdbc_url(ch_https_url).expect("parse ch https url");
    assert_eq!(ch_https.dialect, SqlDialect::ClickHouse);
    assert_eq!(ch_https.scheme, "https");
    assert_eq!(ch_https.port, 8443);
    assert!(
        ch_https
            .clickhouse_http_base_url()
            .starts_with(concat!("https", "://"))
    );

    let err_empty = parse_jdbc_url("   ").expect_err("empty url must fail");
    assert_eq!(err_empty.error_code(), ErrorCode::ConfigError);

    let err_unknown = parse_jdbc_url("jdbc:oracle:thin:@localhost:1521:xe")
        .expect_err("unsupported scheme must fail");
    assert_eq!(err_unknown.error_code(), ErrorCode::ConfigError);
}

#[test]
fn test_sql_dialect_quoting_and_builders() {
    assert_eq!(
        SqlDialect::MySql.quote_ident("my_db.users"),
        "`my_db`.`users`"
    );
    assert_eq!(
        SqlDialect::PostgreSql.quote_ident("public.user\"events"),
        "\"public\".\"user\"\"events\""
    );
    assert_eq!(SqlDialect::ClickHouse.quote_ident("*"), "*");
    assert_eq!(SqlDialect::escape_string_literal("O'Reilly"), "'O''Reilly'");

    let cols = vec!["id".to_string(), "name".to_string(), "score".to_string()];

    let mysql_sel = SqlDialect::MySql
        .build_select_sql("users", &cols, Some("score > 10"))
        .expect("mysql select");
    assert_eq!(
        mysql_sel,
        "SELECT `id`, `name`, `score` FROM `users` WHERE score > 10"
    );

    let mysql_insert = SqlDialect::MySql
        .build_write_sql("users", &cols, "insert")
        .expect("mysql insert");
    assert_eq!(
        mysql_insert,
        "INSERT INTO `users` (`id`, `name`, `score`) VALUES (?, ?, ?)"
    );

    let mysql_replace = SqlDialect::MySql
        .build_write_sql("users", &cols, "replace")
        .expect("mysql replace");
    assert_eq!(
        mysql_replace,
        "REPLACE INTO `users` (`id`, `name`, `score`) VALUES (?, ?, ?)"
    );

    let mysql_update = SqlDialect::MySql
        .build_write_sql("users", &cols, "update")
        .expect("mysql update");
    assert_eq!(
        mysql_update,
        "INSERT INTO `users` (`id`, `name`, `score`) VALUES (?, ?, ?) ON DUPLICATE KEY UPDATE `id`=VALUES(`id`), `name`=VALUES(`name`), `score`=VALUES(`score`)"
    );

    let pg_insert = SqlDialect::PostgreSql
        .build_write_sql("public.users", &cols, "insert")
        .expect("pg insert");
    assert_eq!(
        pg_insert,
        "INSERT INTO \"public\".\"users\" (\"id\", \"name\", \"score\") VALUES ($1, $2, $3)"
    );

    let pg_upsert = SqlDialect::PostgreSql
        .build_write_sql("public.users", &cols, "update(id)")
        .expect("pg upsert");
    assert_eq!(
        pg_upsert,
        "INSERT INTO \"public\".\"users\" (\"id\", \"name\", \"score\") VALUES ($1, $2, $3) ON CONFLICT (\"id\") DO UPDATE SET \"name\"=EXCLUDED.\"name\", \"score\"=EXCLUDED.\"score\""
    );

    let ch_insert = SqlDialect::ClickHouse
        .build_write_sql("events", &cols, "insert")
        .expect("ch insert");
    assert_eq!(
        ch_insert,
        "INSERT INTO `events` (`id`, `name`, `score`) FORMAT JSONEachRow"
    );
}

#[test]
fn test_clickhouse_http_roundtrip_e2e() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock clickhouse");
    let port = listener.local_addr().expect("mock clickhouse addr").port();

    let stored_rows: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let recorded_reqs: Arc<Mutex<Vec<RecordedRequest>>> = Arc::new(Mutex::new(Vec::new()));
    let rows_srv = Arc::clone(&stored_rows);
    let reqs_srv = Arc::clone(&recorded_reqs);

    let server_handle = thread::spawn(move || {
        // Expect 5 sequential HTTP requests:
        // 1. writer preSql
        // 2. writer batch 1 (2 rows)
        // 3. writer batch 2 (1 row)
        // 4. writer postSql
        // 5. reader SELECT ... FORMAT JSONEachRow
        for _ in 0..5 {
            let (mut stream, _) = listener.accept().expect("accept clickhouse request");
            let req = read_http_request(&mut stream).expect("parse http request");
            let body_clone = req.body.clone();
            reqs_srv.lock().expect("reqs mutex").push(req);

            if body_clone.starts_with("INSERT INTO ") {
                let mut guard = rows_srv.lock().expect("rows mutex");
                for line in body_clone.lines().skip(1) {
                    let trimmed = line.trim();
                    if !trimmed.is_empty() {
                        guard.push(trimmed.to_string());
                    }
                }
                write_http_response(&mut stream, "200 OK", "");
            } else if body_clone.starts_with("SELECT ") {
                let payload = rows_srv.lock().expect("rows mutex").join("\n") + "\n";
                write_http_response(&mut stream, "200 OK", &payload);
            } else {
                write_http_response(&mut stream, "200 OK", "");
            }
        }
    });

    let scheme = "http";
    let jdbc_url = format!("jdbc:clickhouse:{scheme}://127.0.0.1:{port}/analytics");
    let logger = NoopLogger;

    let writer_cfg = Configuration::from_value(json!({
        "username": "ch_user",
        "password": "ch_secret",
        "column": ["id", "title", "score", "active", "note"],
        "batchSize": 2,
        "preSql": ["TRUNCATE TABLE events"],
        "postSql": ["OPTIMIZE TABLE events"],
        "connection": [{
            "jdbcUrl": jdbc_url,
            "table": ["events"]
        }]
    }));

    let mut w_job = ClickHouseWriterJob::new(writer_cfg);
    w_job.init(&logger).expect("writer job init");
    assert_eq!(
        w_job.build_write_sql().expect("writer sql"),
        "INSERT INTO `events` (`id`, `title`, `score`, `active`, `note`) FORMAT JSONEachRow"
    );
    w_job.prepare(&logger).expect("writer prepare");
    let slices = w_job.split(1);
    assert_eq!(slices.len(), 1);

    let mut r1 = DefaultRecord::new();
    r1.add_column(Column::from_i64(Some(101)));
    r1.add_column(Column::from_string(Some("你好 ClickHouse".to_string())));
    r1.add_column(Column::from_f64(Some(98.5)).expect("f64 col"));
    r1.add_column(Column::from_bool(Some(true)));
    r1.add_column(Column::null_string());

    let mut r2 = DefaultRecord::new();
    r2.add_column(Column::from_i64(Some(-42)));
    r2.add_column(Column::from_string(Some("edge \"quote\"".to_string())));
    r2.add_column(Column::from_f64(Some(0.25)).expect("f64 col"));
    r2.add_column(Column::from_bool(Some(false)));
    r2.add_column(Column::from_string(Some("ok".to_string())));

    let mut r3 = DefaultRecord::new();
    r3.add_column(Column::from_i64(Some(7)));
    r3.add_column(Column::from_string(Some("third".to_string())));
    r3.add_column(Column::from_f64(Some(3.5)).expect("f64 col"));
    r3.add_column(Column::from_bool(Some(true)));
    r3.add_column(Column::from_string(Some("final".to_string())));

    let mut w_task = ClickHouseWriterTask::new(slices[0].clone());
    w_task.init(&logger).expect("writer task init");
    let mut stream = VecStream::new(vec![r1, r2, r3]);
    w_task
        .start_write(&mut stream, &logger)
        .expect("clickhouse write");
    assert!(stream.dirty_messages.is_empty());
    w_task.post(&logger).expect("writer task post");
    w_task.destroy();

    w_job.post(&logger).expect("writer job post");
    w_job.destroy();

    let reader_cfg = Configuration::from_value(json!({
        "username": "ch_user",
        "password": "ch_secret",
        "column": ["id", "title", "score", "active", "note"],
        "where": "id != 0",
        "fetchSize": 100,
        "connection": [{
            "jdbcUrl": [jdbc_url],
            "table": ["events"]
        }]
    }));

    let mut r_job = ClickHouseReaderJob::new(reader_cfg);
    r_job.init(&logger).expect("reader job init");
    assert_eq!(
        r_job.build_query_sql().expect("reader sql"),
        "SELECT `id`, `title`, `score`, `active`, `note` FROM `events` WHERE id != 0 FORMAT JSONEachRow"
    );
    let r_slices = r_job.split(1);

    let mut r_task = ClickHouseReaderTask::new(r_slices[0].clone());
    r_task.init(&logger).expect("reader task init");
    let mut emitter = VecEmitter::default();
    r_task
        .start_read(&mut emitter, &logger)
        .expect("clickhouse read");
    r_task.post(&logger).expect("reader task post");
    r_task.destroy();
    r_job.post(&logger).expect("reader job post");
    r_job.destroy();

    server_handle.join().expect("mock server thread panicked");

    // Verify wire protocol headers and database query param
    let reqs = recorded_reqs.lock().expect("reqs mutex");
    assert_eq!(reqs.len(), 5);
    for req in reqs.iter() {
        assert_eq!(req.target, "/?database=analytics");
        assert_eq!(req.user_header.as_deref(), Some("ch_user"));
        assert_eq!(req.key_header.as_deref(), Some("ch_secret"));
        // ClickHouse 24.8 rejects simultaneous X-ClickHouse-* and Authorization headers (code 516).
        assert!(req.auth_header.is_none());
    }

    // Verify exact DefaultRecord round-trip
    assert_eq!(emitter.records.len(), 3);
    assert!(emitter.dirty_messages.is_empty());

    let out0 = &emitter.records[0];
    assert_eq!(
        out0.get_column(0).and_then(|c| c.as_long().ok()).flatten(),
        Some(101)
    );
    assert_eq!(
        out0.get_column(1)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("你好 ClickHouse")
    );
    assert_eq!(
        out0.get_column(2)
            .and_then(|c| c.as_double().ok())
            .flatten(),
        Some(98.5)
    );
    assert_eq!(
        out0.get_column(3)
            .and_then(|c| c.as_boolean().ok())
            .flatten(),
        Some(true)
    );
    assert_eq!(
        out0.get_column(4)
            .and_then(|c| c.as_string().ok())
            .flatten(),
        None
    );

    let out1 = &emitter.records[1];
    assert_eq!(
        out1.get_column(0).and_then(|c| c.as_long().ok()).flatten(),
        Some(-42)
    );
    assert_eq!(
        out1.get_column(1)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("edge \"quote\"")
    );
    assert_eq!(
        out1.get_column(2)
            .and_then(|c| c.as_double().ok())
            .flatten(),
        Some(0.25)
    );
    assert_eq!(
        out1.get_column(3)
            .and_then(|c| c.as_boolean().ok())
            .flatten(),
        Some(false)
    );
    assert_eq!(
        out1.get_column(4)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("ok")
    );
}

#[test]
fn test_clickhouse_http_500_fails_closed() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock 500 server");
    let port = listener.local_addr().expect("mock 500 addr").port();

    let server_handle = thread::spawn(move || {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().expect("accept 500 request");
            let _ = read_http_request(&mut stream);
            write_http_response(
                &mut stream,
                "500 Internal Server Error",
                "Code: 60. DB::Exception: Table analytics.missing does not exist",
            );
        }
    });

    let scheme = "http";
    let jdbc_url = format!("jdbc:clickhouse:{scheme}://127.0.0.1:{port}/analytics");
    let logger = NoopLogger;

    let reader_cfg = Configuration::from_value(json!({
        "username": "default",
        "column": ["id"],
        "connection": [{
            "jdbcUrl": [jdbc_url],
            "table": ["missing"]
        }]
    }));
    let mut r_task = ClickHouseReaderTask::new(reader_cfg);
    r_task.init(&logger).expect("init reader");
    let mut emitter = VecEmitter::default();
    let r_err = r_task
        .start_read(&mut emitter, &logger)
        .expect_err("500 read must fail closed");
    assert_eq!(r_err.error_code(), ErrorCode::ExecuteFail);

    let writer_cfg = Configuration::from_value(json!({
        "username": "default",
        "column": ["id"],
        "connection": [{
            "jdbcUrl": jdbc_url,
            "table": ["missing"]
        }]
    }));
    let mut w_task = ClickHouseWriterTask::new(writer_cfg);
    w_task.init(&logger).expect("init writer");
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(1)));
    let mut stream = VecStream::new(vec![rec]);
    let w_err = w_task
        .start_write(&mut stream, &logger)
        .expect_err("500 write must fail closed");
    assert_eq!(w_err.error_code(), ErrorCode::ExecuteFail);

    server_handle.join().expect("mock 500 thread panicked");
}

#[test]
fn test_mysql_and_postgresql_validation_and_parity() {
    // 1. MySQL reader warns on fetchSize and forces it to -1
    let mysql_reader_cfg = Configuration::from_value(json!({
        "username": "root",
        "password": "pwd",
        "fetchSize": 500,
        "column": ["id", "name"],
        "connection": [{
            "jdbcUrl": ["jdbc:mysql://127.0.0.1:3306/app"],
            "table": ["users"]
        }]
    }));
    let cap_logger = CapturingLogger::default();
    let mut m_rjob = MysqlReaderJob::new(mysql_reader_cfg);
    m_rjob.init(&cap_logger).expect("mysql reader init");
    let warnings = cap_logger.warning_messages();
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0].0, "MysqlReader");
    assert!(warnings[0].1.contains("fetchSize will be forced to -1"));
    let slices = m_rjob.split(2);
    assert_eq!(slices.len(), 2);
    assert_eq!(slices[0].get_int("fetchSize").expect("fetchSize"), Some(-1));

    // 2. MySQL writer support_fail_over parity
    let mysql_replace_cfg = Configuration::from_value(json!({
        "username": "root",
        "column": ["id", "name"],
        "writeMode": "replace",
        "connection": [{
            "jdbcUrl": "jdbc:mysql://127.0.0.1:3306/app",
            "table": ["users"]
        }]
    }));
    let mut m_wtask_replace = MysqlWriterTask::new(mysql_replace_cfg);
    m_wtask_replace
        .init(&NoopLogger)
        .expect("init replace task");
    assert!(m_wtask_replace.support_fail_over());

    let mysql_insert_cfg = Configuration::from_value(json!({
        "username": "root",
        "column": ["id", "name"],
        "writeMode": "insert",
        "connection": [{
            "jdbcUrl": "jdbc:mysql://127.0.0.1:3306/app",
            "table": ["users"]
        }]
    }));
    let mut m_wtask_insert = MysqlWriterTask::new(mysql_insert_cfg);
    m_wtask_insert.init(&NoopLogger).expect("init insert task");
    assert!(!m_wtask_insert.support_fail_over());

    // 3. PostgreSQL reader fetchSize < 1 fails with IllegalValue
    let pg_bad_fetch = Configuration::from_value(json!({
        "username": "postgres",
        "fetchSize": 0,
        "column": ["id"],
        "connection": [{
            "jdbcUrl": ["jdbc:postgresql://127.0.0.1:5432/app"],
            "table": ["users"]
        }]
    }));
    let mut pg_rjob = PostgresqlReaderJob::new(pg_bad_fetch);
    let pg_rerr = pg_rjob
        .init(&NoopLogger)
        .expect_err("pg fetchSize < 1 must fail");
    assert_eq!(pg_rerr.error_code(), ErrorCode::IllegalValue);

    // 4. PostgreSQL writer invalid writeMode fails with IllegalValue
    let pg_bad_mode = Configuration::from_value(json!({
        "username": "postgres",
        "column": ["id", "name"],
        "writeMode": "replace",
        "connection": [{
            "jdbcUrl": "jdbc:postgresql://127.0.0.1:5432/app",
            "table": ["users"]
        }]
    }));
    let mut pg_wjob = PostgresqlWriterJob::new(pg_bad_mode);
    let pg_werr = pg_wjob
        .init(&NoopLogger)
        .expect_err("pg replace mode must fail");
    assert_eq!(pg_werr.error_code(), ErrorCode::IllegalValue);

    // 5. ClickHouse reader fetchSize < 1 fails with IllegalValue
    let ch_bad_fetch = Configuration::from_value(json!({
        "username": "default",
        "fetchSize": 0,
        "column": ["id"],
        "connection": [{
            "jdbcUrl": ["jdbc:clickhouse://127.0.0.1:8123/default"],
            "table": ["events"]
        }]
    }));
    let mut ch_rjob = ClickHouseReaderJob::new(ch_bad_fetch);
    let ch_rerr = ch_rjob
        .init(&NoopLogger)
        .expect_err("ch fetchSize < 1 must fail");
    assert_eq!(ch_rerr.error_code(), ErrorCode::IllegalValue);
}

#[test]
fn test_unreachable_hosts_fail_closed_with_connect_error() {
    let port = closed_local_port();
    let logger = NoopLogger;

    // MySQL Reader & Writer unreachable
    let mysql_r_cfg = Configuration::from_value(json!({
        "username": "root",
        "column": ["id"],
        "connection": [{
            "jdbcUrl": [format!("jdbc:mysql://127.0.0.1:{port}/test")],
            "table": ["t"]
        }]
    }));
    let mut m_rtask = MysqlReaderTask::new(mysql_r_cfg);
    m_rtask.init(&logger).expect("init mysql reader");
    let mut emitter = VecEmitter::default();
    let err = m_rtask
        .start_read(&mut emitter, &logger)
        .expect_err("unreachable mysql reader must fail");
    assert_eq!(err.error_code(), ErrorCode::ConnectError);

    let mysql_w_cfg = Configuration::from_value(json!({
        "username": "root",
        "column": ["id"],
        "connection": [{
            "jdbcUrl": format!("jdbc:mysql://127.0.0.1:{port}/test"),
            "table": ["t"]
        }]
    }));
    let mut m_wjob = MysqlWriterJob::new(mysql_w_cfg.clone());
    m_wjob.init(&logger).expect("init mysql writer job");
    assert_eq!(
        m_wjob.build_write_sql().expect("mysql write sql"),
        "INSERT INTO `t` (`id`) VALUES (?)"
    );
    let mut m_wtask = MysqlWriterTask::new(mysql_w_cfg);
    m_wtask.init(&logger).expect("init mysql writer task");
    let mut stream = VecStream::new(Vec::new());
    let err = m_wtask
        .start_write(&mut stream, &logger)
        .expect_err("unreachable mysql writer must fail");
    assert_eq!(err.error_code(), ErrorCode::ConnectError);

    // PostgreSQL Reader & Writer unreachable
    let pg_r_cfg = Configuration::from_value(json!({
        "username": "postgres",
        "column": ["id"],
        "connection": [{
            "jdbcUrl": [format!("jdbc:postgresql://127.0.0.1:{port}/test")],
            "table": ["t"]
        }]
    }));
    let mut pg_rtask = PostgresqlReaderTask::new(pg_r_cfg);
    pg_rtask.init(&logger).expect("init pg reader");
    let err = pg_rtask
        .start_read(&mut emitter, &logger)
        .expect_err("unreachable pg reader must fail");
    assert_eq!(err.error_code(), ErrorCode::ConnectError);

    let pg_w_cfg = Configuration::from_value(json!({
        "username": "postgres",
        "column": ["id"],
        "connection": [{
            "jdbcUrl": format!("jdbc:postgresql://127.0.0.1:{port}/test"),
            "table": ["t"]
        }]
    }));
    let mut pg_wtask = PostgresqlWriterTask::new(pg_w_cfg);
    pg_wtask.init(&logger).expect("init pg writer");
    let mut pg_stream = VecStream::new(Vec::new());
    let err = pg_wtask
        .start_write(&mut pg_stream, &logger)
        .expect_err("unreachable pg writer must fail");
    assert_eq!(err.error_code(), ErrorCode::ConnectError);

    // ClickHouse Reader unreachable
    let ch_r_cfg = Configuration::from_value(json!({
        "username": "default",
        "column": ["id"],
        "connection": [{
            "jdbcUrl": [format!("jdbc:clickhouse://127.0.0.1:{port}/test")],
            "table": ["t"]
        }]
    }));
    let mut ch_rtask = ClickHouseReaderTask::new(ch_r_cfg);
    ch_rtask.init(&logger).expect("init ch reader");
    let err = ch_rtask
        .start_read(&mut emitter, &logger)
        .expect_err("unreachable ch reader must fail");
    assert_eq!(err.error_code(), ErrorCode::ConnectError);
}
