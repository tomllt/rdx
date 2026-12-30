//! End-to-end CLI integration tests for Wave 7
//! (`rdbmsreader`/`rdbmswriter` JDBC scheme dispatch, `bigquerywriter`, `mongodbreader`).

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::thread;

use serde_json::{Value, json};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_run-original-addax");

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
                if let Some((k, v)) = h.split_once(':') {
                    let key = k.trim().to_ascii_lowercase();
                    let val = v.trim();
                    if key == "content-length" {
                        content_len = val.parse().unwrap_or(0);
                    } else if key == "authorization" {
                        auth_hdr = val.to_owned();
                    }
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
fn cli_rdbms_dispatches_sqlite_roundtrip_and_rejects_unknown_jdbc_scheme() {
    let dir = TempDir::new().expect("tempdir");
    let db_path = dir.path().join("wave7_rdbms.db");
    let out_dir = dir.path().join("out");
    let jdbc_url = format!("jdbc:sqlite:{}", db_path.display());

    // Job 1: streamreader -> rdbmswriter (delegates to sqlitewriter via jdbc:sqlite:)
    let write_job = dir.path().join("rdbms_write.json");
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
                                { "value": 7, "type": "long" },
                                { "value": "dispatch-ok", "type": "string" }
                            ],
                            "sliceRecordCount": 2
                        }
                    },
                    "writer": {
                        "name": "rdbmswriter",
                        "parameter": {
                            "column": ["id", "label"],
                            "writeMode": "insert",
                            "preSql": [
                                "CREATE TABLE IF NOT EXISTS items (id INTEGER, label TEXT);"
                            ],
                            "connection": [{
                                "jdbcUrl": jdbc_url,
                                "table": ["items"]
                            }]
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("write rdbms job");

    let out1 = Command::new(BIN)
        .arg(&write_job)
        .output()
        .expect("run rdbms write");
    assert!(
        out1.status.success(),
        "rdbmswriter failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out1.stdout),
        String::from_utf8_lossy(&out1.stderr)
    );
    assert!(db_path.is_file(), "expected SQLite database file to exist");

    // Job 2: rdbmsreader -> txtfilewriter (delegates to sqlitereader via jdbc:sqlite:)
    let read_job = dir.path().join("rdbms_read.json");
    fs::write(
        &read_job,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "rdbmsreader",
                        "parameter": {
                            "column": ["id", "label"],
                            "connection": [{
                                "jdbcUrl": jdbc_url,
                                "table": ["items"]
                            }]
                        }
                    },
                    "writer": {
                        "name": "txtfilewriter",
                        "parameter": {
                            "path": out_dir.to_string_lossy(),
                            "fileName": "rdbms_out",
                            "writeMode": "truncate",
                            "fieldDelimiter": ","
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("read rdbms job");

    let out2 = Command::new(BIN)
        .arg(&read_job)
        .output()
        .expect("run rdbms read");
    assert!(
        out2.status.success(),
        "rdbmsreader failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out2.stdout),
        String::from_utf8_lossy(&out2.stderr)
    );
    let csv = fs::read_to_string(out_dir.join("rdbms_out.txt")).expect("read out");
    assert_eq!(csv, "7,dispatch-ok\n7,dispatch-ok\n");

    // Job 3: unsupported JDBC scheme fails closed with exit code 2 and AddaxException
    let bad_job = dir.path().join("rdbms_bad.json");
    fs::write(
        &bad_job,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "rdbmsreader",
                        "parameter": {
                            "column": ["id"],
                            "connection": [{
                                "jdbcUrl": "jdbc:unknown://127.0.0.1:9999/db",
                                "table": ["items"]
                            }]
                        }
                    },
                    "writer": {
                        "name": "streamwriter",
                        "parameter": { "print": true }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("write bad job");

    let out3 = Command::new(BIN)
        .arg(&bad_job)
        .output()
        .expect("run bad rdbms");
    assert_eq!(out3.status.code(), Some(2));
    let combined = format!(
        "{}\n{}",
        String::from_utf8_lossy(&out3.stdout),
        String::from_utf8_lossy(&out3.stderr)
    );
    assert!(
        combined.contains("AddaxException") && combined.contains("jdbc:unknown:"),
        "unexpected output:\n{combined}"
    );
}

#[test]
fn cli_bigquerywriter_sends_bearer_auth_and_insert_all_payload() {
    let dir = TempDir::new().expect("tempdir");
    let (endpoint, captured, handle) = capture_one_http_post(
        "200 OK",
        &json!({"kind": "bigquery#tableDataInsertAllResponse"}).to_string(),
    );

    let job_path = dir.path().join("bq_write.json");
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
                                { "value": 99, "type": "long" },
                                { "value": "bq-row", "type": "string" }
                            ],
                            "sliceRecordCount": 1
                        }
                    },
                    "writer": {
                        "name": "bigquerywriter",
                        "parameter": {
                            "endpoint": endpoint,
                            "project": "demo-proj",
                            "dataset": "analytics",
                            "table": "events",
                            "accessToken": "tok-bq-123",
                            "column": ["id", "name"]
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("write bq job");

    let out = Command::new(BIN).arg(&job_path).output().expect("run bq");
    assert!(
        out.status.success(),
        "bigquerywriter failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let _ = handle.join();
    let (line, auth, body) = captured.lock().expect("lock").clone().expect("captured");
    assert!(
        line.starts_with(
            "POST /bigquery/v2/projects/demo-proj/datasets/analytics/tables/events/insertAll"
        ),
        "unexpected request line: {line}"
    );
    assert_eq!(auth, "Bearer tok-bq-123");
    let parsed: Value = serde_json::from_str(&body).expect("parse insertAll json");
    let row = &parsed["rows"][0]["json"];
    assert_eq!(row["id"], 99);
    assert_eq!(row["name"], "bq-row");
}

#[test]
fn cli_mongodbreader_unreachable_host_fails_closed() {
    let dir = TempDir::new().expect("tempdir");
    let job_path = dir.path().join("mongo_fail.json");
    fs::write(
        &job_path,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "mongodbreader",
                        "parameter": {
                            "address": ["127.0.0.1:1"],
                            "dbName": "analytics",
                            "collectionName": "users",
                            "column": [{ "name": "id", "type": "long" }]
                        }
                    },
                    "writer": {
                        "name": "streamwriter",
                        "parameter": { "print": true }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("write mongo job");

    let out = Command::new(BIN)
        .arg(&job_path)
        .output()
        .expect("run mongo");
    assert_eq!(out.status.code(), Some(2));
    let combined = format!(
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        combined.contains("AddaxException"),
        "expected AddaxException in output:\n{combined}"
    );
}
