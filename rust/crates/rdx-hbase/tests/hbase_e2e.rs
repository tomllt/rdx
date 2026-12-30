use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_hbase::{
    Hbase20xReaderJob, Hbase20xReaderTask, Hbase20xSqlReaderJob, Hbase20xSqlReaderTask,
    Hbase20xSqlWriterJob, Hbase20xSqlWriterTask, NoopLogger, RecordEmitter, RecordStream,
};
use serde_json::{Value, json};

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

fn read_req(stream: &mut std::net::TcpStream) -> (String, String) {
    let mut r = BufReader::new(stream.try_clone().expect("clone"));
    let mut line = String::new();
    let _ = r.read_line(&mut line);
    let mut clen = 0usize;
    loop {
        let mut h = String::new();
        if r.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
            break;
        }
        if let Some((k, v)) = h.split_once(':')
            && k.trim().eq_ignore_ascii_case("content-length")
        {
            clen = v.trim().parse().unwrap_or(0);
        }
    }
    let mut buf = vec![0u8; clen];
    if clen > 0 {
        let _ = r.read_exact(&mut buf);
    }
    (
        line.trim().to_owned(),
        String::from_utf8_lossy(&buf).into_owned(),
    )
}

#[test]
fn stargate_reader_normal_and_multiversion_modes() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let row_json = json!({
        "Row": [{
            "key": BASE64_STD.encode("rk1"),
            "Cell": [
                {
                    "column": BASE64_STD.encode("cf:name"),
                    "timestamp": 1000,
                    "$": BASE64_STD.encode("alice")
                },
                {
                    "column": BASE64_STD.encode("cf:name"),
                    "timestamp": 900,
                    "$": BASE64_STD.encode("alice-old")
                }
            ]
        }]
    })
    .to_string();
    let handle = thread::spawn(move || {
        // Scanner session 1 (normal) & session 2 (multiVersionDynamicColumn)
        for _ in 0..2 {
            // PUT /tbl/scanner
            if let Ok((mut s, _)) = listener.accept() {
                let _ = read_req(&mut s);
                let resp = format!(
                    "HTTP/1.1 201 Created\r\nLocation: http://{addr}/tbl/scanner/s1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = s.write_all(resp.as_bytes());
            }
            // GET batch 1
            if let Ok((mut s, _)) = listener.accept() {
                let _ = read_req(&mut s);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{row_json}",
                    row_json.len()
                );
                let _ = s.write_all(resp.as_bytes());
            }
            // GET batch 2 -> 204
            if let Ok((mut s, _)) = listener.accept() {
                let _ = read_req(&mut s);
                let _ = s.write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n");
            }
            // DELETE scanner
            if let Ok((mut s, _)) = listener.accept() {
                let _ = read_req(&mut s);
                let _ = s.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                );
            }
        }
    });

    let logger = NoopLogger;
    // Normal mode
    let cfg1 = Configuration::from_value(json!({
        "endpoint": format!("http://{addr}"),
        "table": "tbl",
        "mode": "normal",
        "column": [
            { "name": "rowkey", "type": "string" },
            { "name": "cf:name", "type": "string" },
            { "value": "const-v", "type": "string" }
        ]
    }));
    let mut job1 = Hbase20xReaderJob::new(cfg1);
    job1.init().expect("init");
    job1.prepare(&logger).expect("prep");
    let slice1 = job1.split(1).expect("split").remove(0);
    let task1 = Hbase20xReaderTask::new(slice1).expect("task");
    let mut em1 = VecEmitter { rows: Vec::new() };
    task1.start_read(&mut em1, &logger).expect("read normal");
    assert_eq!(em1.rows.len(), 1);
    assert_eq!(
        em1.rows[0]
            .get_column(1)
            .and_then(|c| c.as_string().ok().flatten()),
        Some("alice".to_owned())
    );
    assert_eq!(
        em1.rows[0]
            .get_column(2)
            .and_then(|c| c.as_string().ok().flatten()),
        Some("const-v".to_owned())
    );

    // Multi-version dynamic mode
    let cfg2 = Configuration::from_value(json!({
        "endpoint": format!("http://{addr}"),
        "table": "tbl",
        "mode": "multiVersionDynamicColumn"
    }));
    let task2 = Hbase20xReaderTask::new(cfg2).expect("task2");
    let mut em2 = VecEmitter { rows: Vec::new() };
    task2.start_read(&mut em2, &logger).expect("read mv");
    let _ = handle.join();
    assert_eq!(em2.rows.len(), 2);
}

#[test]
fn phoenix_avatica_writer_and_paged_reader_roundtrip() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let sqls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let sqls_bg = Arc::clone(&sqls);
    let handle = thread::spawn(move || {
        // 1) writer: open, create, prepareAndExecute, closeStmt, closeConn
        // 2) reader: open, create, prepareAndExecute (done=false), fetch (done=true), closeStmt, closeConn
        for _ in 0..11 {
            let Ok((mut s, _)) = listener.accept() else {
                break;
            };
            let (_, body) = read_req(&mut s);
            let parsed: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
            let req = parsed.get("request").and_then(Value::as_str).unwrap_or("");
            let sql = parsed.get("sql").and_then(Value::as_str).unwrap_or("");
            if !sql.is_empty() {
                sqls_bg.lock().expect("lock").push(sql.to_owned());
            }
            let reply = match req {
                "openConnection" => json!({"response": "openConnection"}),
                "createStatement" => json!({"response": "createStatement", "statementId": 7}),
                "prepareAndExecute" if sql.starts_with("UPSERT") => {
                    json!({"response": "executeResults", "results": [{"updateCount": 1}]})
                }
                "prepareAndExecute" => json!({
                    "response": "executeResults",
                    "results": [{"firstFrame": {"offset": 0, "done": false, "rows": [[1, "a"]]}}]
                }),
                "fetch" => json!({
                    "response": "fetch",
                    "frame": {"offset": 1, "done": true, "rows": [[2, "b"]]}
                }),
                _ => json!({"response": "close"}),
            }
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                reply.len()
            );
            let _ = s.write_all(resp.as_bytes());
        }
    });

    let logger = NoopLogger;
    let wcfg = Configuration::from_value(json!({
        "queryServerAddress": format!("http://{addr}"),
        "schema": "APP",
        "table": "USERS",
        "column": ["ID", "NAME", "NOTE"],
        "nullMode": "skip"
    }));
    let mut wjob = Hbase20xSqlWriterJob::new(wcfg);
    wjob.init().expect("init");
    let slice = wjob.split(1).expect("split").remove(0);
    let wtask = Hbase20xSqlWriterTask::new(slice).expect("task");
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(1)));
    rec.add_column(Column::from_string(Some("a".to_owned())));
    rec.add_column(Column::from_string(None::<String>));
    let mut stream = VecStream {
        rows: VecDeque::from(vec![rec]),
    };
    wtask.start_write(&mut stream, &logger).expect("write");

    let rcfg = Configuration::from_value(json!({
        "queryServerAddress": format!("http://{addr}"),
        "schema": "APP",
        "table": "USERS",
        "column": ["ID", "NAME"],
        "fetchSize": 1
    }));
    let mut rjob = Hbase20xSqlReaderJob::new(rcfg);
    rjob.init().expect("init");
    let rslice = rjob.split(1).expect("split").remove(0);
    let rtask = Hbase20xSqlReaderTask::new(rslice).expect("rtask");
    let mut em = VecEmitter { rows: Vec::new() };
    rtask.start_read(&mut em, &logger).expect("read");
    let _ = handle.join();
    assert_eq!(em.rows.len(), 2);
    let seen = sqls.lock().expect("lock");
    assert!(seen[0].contains("UPSERT INTO APP.USERS (ID, NAME) VALUES (1, 'a')"));

    // Unreachable -> ConnectError
    let bad = Hbase20xSqlReaderTask::new(Configuration::from_value(json!({
        "queryServerAddress": "http://127.0.0.1:1",
        "table": "USERS"
    })))
    .expect("task");
    let err = bad.start_read(&mut em, &logger).expect_err("conn");
    assert_eq!(err.error_code(), ErrorCode::ConnectError);
}
