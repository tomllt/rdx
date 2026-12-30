//! End-to-end CLI integration tests for Wave 6 (`dbf*`, `influxdb2*`, `tdengine*`).

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::thread;

use serde_json::json;
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_run-original-addax");

#[test]
fn cli_streamreader_to_dbfwriter_to_dbfreader_to_txtfilewriter() {
    let dir = TempDir::new().expect("tempdir");
    let dbf_dir = dir.path().join("dbf");
    let csv_dir = dir.path().join("csv");

    // Job 1: streamreader -> dbfwriter (writes real binary .dbf file)
    let write_job = dir.path().join("dbf_write.json");
    fs::write(
        &write_job,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "streamreader",
                        "parameter": {
                            "column": [
                                { "value": 101, "type": "long" },
                                { "value": "addax", "type": "string" },
                                { "value": true, "type": "bool" }
                            ],
                            "sliceRecordCount": 2
                        }
                    },
                    "writer": {
                        "name": "dbfwriter",
                        "parameter": {
                            "path": dbf_dir.to_string_lossy(),
                            "fileName": "records",
                            "encoding": "UTF-8",
                            "writeMode": "truncate",
                            "column": [
                                { "name": "ID", "type": "long", "length": 10 },
                                { "name": "NAME", "type": "string", "length": 20 },
                                { "name": "ACTIVE", "type": "boolean" }
                            ]
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("write dbf job");

    let out1 = Command::new(BIN).arg(&write_job).output().expect("run 1");
    assert!(
        out1.status.success(),
        "dbf write failed:\n{}",
        String::from_utf8_lossy(&out1.stdout)
    );
    let dbf_path = dbf_dir.join("records.dbf");
    assert!(dbf_path.is_file(), "expected records.dbf to exist");

    // Job 2: dbfreader -> txtfilewriter
    let read_job = dir.path().join("dbf_read.json");
    fs::write(
        &read_job,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "dbfreader",
                        "parameter": {
                            "path": [dbf_path.to_string_lossy()],
                            "encoding": "UTF-8",
                            "column": ["*"]
                        }
                    },
                    "writer": {
                        "name": "txtfilewriter",
                        "parameter": {
                            "path": csv_dir.to_string_lossy(),
                            "fileName": "out",
                            "writeMode": "truncate",
                            "fieldDelimiter": ","
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("read dbf job");

    let out2 = Command::new(BIN).arg(&read_job).output().expect("run 2");
    assert!(
        out2.status.success(),
        "dbf read failed:\n{}",
        String::from_utf8_lossy(&out2.stdout)
    );
    let csv = fs::read_to_string(csv_dir.join("out.txt")).expect("read out.txt");
    assert_eq!(csv, "101,addax,true\n101,addax,true\n");
}

type CapturedPost = Arc<Mutex<Option<(String, String, String)>>>;

fn capture_one_http_post(
    resp_status: &str,
    resp_body: &str,
) -> (String, CapturedPost, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let captured = Arc::new(Mutex::new(None));
    let cap_srv = Arc::clone(&captured);
    let status = resp_status.to_owned();
    let rbody = resp_body.to_owned();

    let handle = thread::spawn(move || {
        if let Ok((stream, _)) = listener.accept() {
            let mut reader = BufReader::new(stream.try_clone().expect("clone"));
            let mut writer = stream;
            let mut req_line = String::new();
            let _ = reader.read_line(&mut req_line);
            let mut content_len = 0usize;
            let mut auth_hdr = String::new();
            loop {
                let mut h = String::new();
                if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                    break;
                }
                let low = h.to_ascii_lowercase();
                if let Some(v) = low.strip_prefix("content-length:") {
                    content_len = v.trim().parse().unwrap_or(0);
                } else if let Some(v) = h
                    .strip_prefix("authorization:")
                    .or_else(|| h.strip_prefix("Authorization:"))
                {
                    auth_hdr = v.trim().to_owned();
                }
            }
            let mut body = vec![0u8; content_len];
            if content_len > 0 {
                let _ = reader.read_exact(&mut body);
            }
            *cap_srv.lock().expect("lock") = Some((
                req_line.trim().to_owned(),
                auth_hdr,
                String::from_utf8_lossy(&body).into_owned(),
            ));
            let resp = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{rbody}",
                rbody.len()
            );
            let _ = writer.write_all(resp.as_bytes());
        }
    });

    (format!("http://{addr}"), captured, handle)
}

#[test]
fn cli_influxdb2writer_sends_token_auth_and_line_protocol() {
    let dir = TempDir::new().expect("tempdir");
    let (endpoint, captured, handle) = capture_one_http_post("204 No Content", "");

    let job_path = dir.path().join("influx.json");
    fs::write(
        &job_path,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "streamreader",
                        "parameter": {
                            "column": [
                                { "value": "web-1", "type": "string" },
                                { "value": 42, "type": "long" }
                            ],
                            "sliceRecordCount": 1
                        }
                    },
                    "writer": {
                        "name": "influxdb2writer",
                        "parameter": {
                            "endpoint": endpoint,
                            "token": "tok-secret",
                            "org": "acme",
                            "bucket": "metrics",
                            "measurement": "cpu",
                            "column": ["host", "usage"],
                            "tagColumns": ["host"]
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("write influx job");

    let out = Command::new(BIN)
        .arg(&job_path)
        .output()
        .expect("run influx");
    assert!(
        out.status.success(),
        "influxdb2 write failed:\n{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let _ = handle.join();
    let (line, auth, body) = captured.lock().expect("lock").clone().expect("captured");
    assert!(line.starts_with("POST /api/v2/write"), "line: {line}");
    assert_eq!(auth, "Token tok-secret");
    assert!(body.contains("cpu,host=web-1 usage=42i"), "body: {body}");
}

#[test]
fn cli_tdenginewriter_sends_insert_sql_to_mock_rest() {
    let dir = TempDir::new().expect("tempdir");
    let (endpoint, captured, handle) = capture_one_http_post(
        "200 OK",
        &json!({"code": 0, "column_meta": [["affected_rows", "INT", 4]], "data": [[1]], "rows": 1})
            .to_string(),
    );

    let job_path = dir.path().join("tdengine.json");
    fs::write(
        &job_path,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "streamreader",
                        "parameter": {
                            "column": [
                                { "value": 1700000000000i64, "type": "long" },
                                { "value": 23.5, "type": "double" }
                            ],
                            "sliceRecordCount": 1
                        }
                    },
                    "writer": {
                        "name": "tdenginewriter",
                        "parameter": {
                            "endpoint": endpoint,
                            "username": "root",
                            "password": "taosdata",
                            "database": "iot",
                            "table": "meters",
                            "column": ["ts", "temp"]
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("write tdengine job");

    let out = Command::new(BIN)
        .arg(&job_path)
        .output()
        .expect("run tdengine");
    let _ = handle.join();
    assert!(
        out.status.success(),
        "tdengine write failed:\n{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let (line, auth, body) = captured.lock().expect("lock").clone().expect("captured");
    assert!(line.starts_with("POST /rest/sql"), "line: {line}");
    assert!(auth.starts_with("Basic "), "auth: {auth}");
    assert!(
        body.contains("INSERT INTO") && body.contains("23.5"),
        "body: {body}"
    );
}
