use std::collections::VecDeque;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_duckdb::{
    DuckDbReaderJob, DuckDbReaderTask, DuckDbTarget, DuckDbWriterJob, DuckDbWriterTask, NoopLogger,
    RecordEmitter, RecordStream, format_duckdb_literal, parse_duckdb_target, quote_duckdb_ident,
};
use rdx_element::{Column, DefaultRecord, TimestampValue};
use serde_json::json;
use tempfile::TempDir;

struct VecEmitter {
    rows: Vec<DefaultRecord>,
}

impl RecordEmitter for VecEmitter {
    fn send(&mut self, record: DefaultRecord) -> Result<(), AddaxException> {
        self.rows.push(record);
        Ok(())
    }

    fn dirty(&mut self, _record: Option<DefaultRecord>, _msg: &str) {}
}

struct VecStream {
    rows: VecDeque<DefaultRecord>,
}

impl RecordStream for VecStream {
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException> {
        Ok(self.rows.pop_front())
    }

    fn dirty(&mut self, _record: DefaultRecord, _msg: &str) {}
}

type CapturedHttp = Arc<Mutex<Vec<(String, String)>>>;

fn spawn_mock_duckdb_http(
    count: usize,
    status: &'static str,
    body: String,
) -> (String, CapturedHttp, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let captured = Arc::new(Mutex::new(Vec::new()));
    let cap_bg = Arc::clone(&captured);
    let handle = thread::spawn(move || {
        for _ in 0..count {
            let Ok((stream, _)) = listener.accept() else {
                break;
            };
            let mut reader = BufReader::new(stream.try_clone().expect("clone"));
            let mut writer = stream;
            let mut req_line = String::new();
            let _ = reader.read_line(&mut req_line);
            let mut clen = 0usize;
            let mut auth = String::new();
            loop {
                let mut h = String::new();
                if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                    break;
                }
                if let Some((k, v)) = h.split_once(':') {
                    let lk = k.trim().to_ascii_lowercase();
                    if lk == "content-length" {
                        clen = v.trim().parse().unwrap_or(0);
                    } else if lk == "authorization" {
                        auth = v.trim().to_owned();
                    }
                }
            }
            let mut req_body = vec![0u8; clen];
            if clen > 0 {
                let _ = reader.read_exact(&mut req_body);
            }
            cap_bg
                .lock()
                .expect("lock")
                .push((auth, String::from_utf8_lossy(&req_body).into_owned()));
            let resp = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = writer.write_all(resp.as_bytes());
        }
    });
    (format!("http://{addr}"), captured, handle)
}

#[test]
fn parses_targets_quotes_and_literals() {
    let mem = Configuration::from_value(json!({ "jdbcUrl": "jdbc:duckdb::memory:" }));
    assert_eq!(
        parse_duckdb_target(&mem).expect("mem"),
        DuckDbTarget::LocalFile {
            path: ":memory:".to_owned()
        }
    );
    let file = Configuration::from_value(json!({ "jdbcUrl": "jdbc:duckdb:/tmp/a.duckdb" }));
    assert_eq!(
        parse_duckdb_target(&file).expect("file"),
        DuckDbTarget::LocalFile {
            path: "/tmp/a.duckdb".to_owned()
        }
    );
    let http = Configuration::from_value(json!({
        "connection": [{ "jdbcUrl": "jdbc:duckdb:http://127.0.0.1:8123/" }]
    }));
    assert_eq!(
        parse_duckdb_target(&http).expect("http"),
        DuckDbTarget::Http {
            endpoint: "http://127.0.0.1:8123/".to_owned()
        }
    );
    assert_eq!(quote_duckdb_ident("db.tbl"), "\"db\".\"tbl\"");
    assert_eq!(quote_duckdb_ident("*"), "*");
    assert_eq!(
        format_duckdb_literal(&Column::from_i64(Some(9))).expect("i64"),
        "9"
    );
    assert_eq!(
        format_duckdb_literal(&Column::from_bool(Some(true))).expect("bool"),
        "TRUE"
    );
    assert_eq!(
        format_duckdb_literal(&Column::from_string(Some("a'b".to_owned()))).expect("str"),
        "'a''b'"
    );
    assert_eq!(
        format_duckdb_literal(&Column::from_bytes(Some(vec![0xAB, 0xCD]))).expect("bytes"),
        "'\\xAB\\xCD'::BLOB"
    );
    assert!(
        format_duckdb_literal(&Column::from_timestamp(Some(
            TimestampValue::from_epoch_millis(0)
        )))
        .expect("ts")
        .starts_with("TIMESTAMP '")
    );
    assert_eq!(
        format_duckdb_literal(&Column::from_string(None::<String>)).expect("null"),
        "NULL"
    );
}

#[test]
fn http_sql_write_read_and_fail_closed() {
    let logger = NoopLogger;
    let (ep_w, cap_w, hw) = spawn_mock_duckdb_http(1, "200 OK", "{}".to_owned());
    let wcfg = Configuration::from_value(json!({
        "endpoint": ep_w,
        "token": "duck-tok",
        "table": "events",
        "column": ["id", "name"],
        "writeMode": "replace"
    }));
    let mut wjob = DuckDbWriterJob::new(wcfg);
    wjob.init().expect("init");
    let slice = wjob.split(1).expect("split").remove(0);
    let mut wtask = DuckDbWriterTask::new(slice).expect("task");
    wtask.prepare().expect("prep");
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(10)));
    rec.add_column(Column::from_string(Some("alpha".to_owned())));
    let mut stream = VecStream {
        rows: VecDeque::from(vec![rec]),
    };
    wtask.start_write(&mut stream, &logger).expect("write");
    let _ = hw.join();
    let reqs = cap_w.lock().expect("lock");
    assert_eq!(reqs[0].0, "Bearer duck-tok");
    assert!(reqs[0].1.contains("INSERT OR REPLACE INTO \"events\""));

    let (ep_r, _, hr) = spawn_mock_duckdb_http(
        1,
        "200 OK",
        json!([{"id": 10, "name": "alpha"}]).to_string(),
    );
    let rcfg = Configuration::from_value(json!({
        "endpoint": ep_r,
        "table": "events",
        "column": ["id", "name"]
    }));
    let mut rjob = DuckDbReaderJob::new(rcfg);
    rjob.init().expect("init");
    let slice = rjob.split(1).expect("split").remove(0);
    let rtask = DuckDbReaderTask::new(slice).expect("task");
    let mut em = VecEmitter { rows: Vec::new() };
    rtask.start_read(&mut em, &logger).expect("read");
    let _ = hr.join();
    assert_eq!(em.rows.len(), 1);
    assert_eq!(
        em.rows[0]
            .get_column(0)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(10)
    );

    // 401 -> LoginError
    let (ep401, _, h401) = spawn_mock_duckdb_http(1, "401 Unauthorized", "no".to_owned());
    let task401 = DuckDbReaderTask::new(Configuration::from_value(json!({
        "endpoint": ep401,
        "table": "events"
    })))
    .expect("task");
    let err = task401.start_read(&mut em, &logger).expect_err("401");
    let _ = h401.join();
    assert_eq!(err.error_code(), ErrorCode::LoginError);

    // Missing binary fails closed with PluginInitError
    let bad_bin = Configuration::from_value(json!({
        "jdbcUrl": "jdbc:duckdb::memory:",
        "duckdbBin": "/nonexistent/path/to/duckdb",
        "table": "events"
    }));
    let err = DuckDbReaderTask::new(bad_bin).expect_err("missing bin");
    assert_eq!(err.error_code(), ErrorCode::PluginInitError);
}

#[cfg(unix)]
#[test]
fn cli_bridge_invokes_executable_script_for_write_and_read() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDir::new().expect("tempdir");
    let log_path = dir.path().join("calls.log");
    let script_path = dir.path().join("fake-duckdb");
    let script = format!(
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\ncase \"$*\" in\n  *-json*) printf '[{{\"id\": 5, \"label\": \"cli\"}}]' ;;\nesac\n",
        log_path.display()
    );
    fs::write(&script_path, script).expect("write script");
    let mut perms = fs::metadata(&script_path).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&script_path, perms).expect("chmod");

    let logger = NoopLogger;
    let db_path = dir.path().join("test.duckdb");
    let wcfg = Configuration::from_value(json!({
        "jdbcUrl": format!("jdbc:duckdb:{}", db_path.display()),
        "duckdbBin": script_path.to_string_lossy(),
        "table": "items",
        "column": ["id", "label"],
        "preSql": ["CREATE TABLE items (id INT, label TEXT)"],
        "postSql": ["CHECKPOINT"]
    }));
    let mut wjob = DuckDbWriterJob::new(wcfg);
    wjob.init().expect("init");
    wjob.prepare(&logger).expect("prep");
    let slice = wjob.split(1).expect("split").remove(0);
    let wtask = DuckDbWriterTask::new(slice).expect("task");
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(5)));
    rec.add_column(Column::from_string(Some("cli".to_owned())));
    let mut stream = VecStream {
        rows: VecDeque::from(vec![rec]),
    };
    wtask.start_write(&mut stream, &logger).expect("write");
    wjob.post(&logger).expect("post");

    let rcfg = Configuration::from_value(json!({
        "jdbcUrl": format!("jdbc:duckdb:{}", db_path.display()),
        "duckdbBin": script_path.to_string_lossy(),
        "table": "items",
        "column": ["id", "label"]
    }));
    let rtask = DuckDbReaderTask::new(rcfg).expect("rtask");
    let mut em = VecEmitter { rows: Vec::new() };
    rtask.start_read(&mut em, &logger).expect("read");
    assert_eq!(em.rows.len(), 1);
    assert_eq!(
        em.rows[0]
            .get_column(1)
            .and_then(|c| c.as_string().ok().flatten()),
        Some("cli".to_owned())
    );
    let calls = fs::read_to_string(&log_path).expect("calls");
    assert!(calls.contains("CREATE TABLE items"));
    assert!(calls.contains("INSERT INTO \"items\""));
    assert!(calls.contains("CHECKPOINT"));
    assert!(calls.contains("-json"));
}
