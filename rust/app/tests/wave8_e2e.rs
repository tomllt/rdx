//! End-to-end CLI integration tests for Wave 8
//! (real `.mdb` Access round-trip, mock IoTDB REST v2, DuckDB missing-binary fail-closed,
//! SQL Server unreachable-host fail-closed).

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
fn cli_access_mdb_roundtrip_via_ucanaccess() {
    let dir = TempDir::new().expect("tempdir");
    let mdb_path = dir.path().join("wave8.mdb");
    let out_dir = dir.path().join("out");
    let jdbc = format!("jdbc:ucanaccess://{}", mdb_path.display());

    let write_job = dir.path().join("access_write.json");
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
                                { "value": 42, "type": "long" },
                                { "value": "mdb-ok", "type": "string" }
                            ],
                            "sliceRecordCount": 2
                        }
                    },
                    "writer": {
                        "name": "accesswriter",
                        "parameter": {
                            "column": ["id", "label"],
                            "writeMode": "overwrite",
                            "connection": [{ "jdbcUrl": jdbc, "table": ["items"] }]
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("write job");

    let out1 = Command::new(BIN).arg(&write_job).output().expect("run 1");
    assert!(
        out1.status.success(),
        "accesswriter failed:\n{}",
        String::from_utf8_lossy(&out1.stdout)
    );
    let raw = fs::read(&mdb_path).expect("read mdb");
    assert!(raw.starts_with(b"\x00\x01\x00\x00Standard Jet DB\x00"));

    let read_job = dir.path().join("access_read.json");
    fs::write(
        &read_job,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "accessreader",
                        "parameter": {
                            "column": ["id", "label"],
                            "connection": [{ "jdbcUrl": jdbc, "table": ["items"] }]
                        }
                    },
                    "writer": {
                        "name": "txtfilewriter",
                        "parameter": {
                            "path": out_dir.to_string_lossy(),
                            "fileName": "access_out",
                            "writeMode": "truncate",
                            "fieldDelimiter": ","
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("read job");

    let out2 = Command::new(BIN).arg(&read_job).output().expect("run 2");
    assert!(
        out2.status.success(),
        "accessreader failed:\n{}",
        String::from_utf8_lossy(&out2.stdout)
    );
    let csv = fs::read_to_string(out_dir.join("access_out.txt")).expect("read csv");
    assert_eq!(csv, "42,mdb-ok\n42,mdb-ok\n");
}

#[test]
fn cli_iotdbwriter_posts_insert_tablet_to_mock_rest() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let captured = Arc::new(Mutex::new(String::new()));
    let cap_bg = Arc::clone(&captured);
    let handle = thread::spawn(move || {
        if let Ok((stream, _)) = listener.accept() {
            let mut r = BufReader::new(stream.try_clone().expect("clone"));
            let mut w = stream;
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
            let mut body = vec![0u8; clen];
            if clen > 0 {
                let _ = r.read_exact(&mut body);
            }
            *cap_bg.lock().expect("lock") = format!("{line}{}", String::from_utf8_lossy(&body));
            let resp_body = json!({"code": 200}).to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                resp_body.len()
            );
            let _ = w.write_all(resp.as_bytes());
        }
    });

    let dir = TempDir::new().expect("tempdir");
    let job = dir.path().join("iotdb.json");
    fs::write(
        &job,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "streamreader",
                        "parameter": {
                            "column": [
                                { "value": 1700000000000i64, "type": "long" },
                                { "value": 24.5, "type": "double" }
                            ],
                            "sliceRecordCount": 1
                        }
                    },
                    "writer": {
                        "name": "iotdbwriter",
                        "parameter": {
                            "endpoint": format!("http://{addr}"),
                            "device": "root.demo.d1",
                            "measurements": ["temp"],
                            "columnType": ["DOUBLE"],
                            "timeColumnPosition": 0
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("write job");

    let out = Command::new(BIN).arg(&job).output().expect("run");
    assert!(
        out.status.success(),
        "iotdbwriter failed:\n{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let _ = handle.join();
    let seen = captured.lock().expect("lock");
    assert!(seen.contains("/rest/v2/insertTablet"));
    assert!(seen.contains("root.demo.d1"));
}

#[test]
fn cli_duckdb_missing_bin_and_sqlserver_unreachable_fail_closed() {
    let dir = TempDir::new().expect("tempdir");

    let duck_job = dir.path().join("duck.json");
    fs::write(
        &duck_job,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "duckdbreader",
                        "parameter": {
                            "jdbcUrl": "jdbc:duckdb::memory:",
                            "duckdbBin": "/nonexistent/duckdb",
                            "table": "t"
                        }
                    },
                    "writer": { "name": "streamwriter", "parameter": { "print": true } }
                }
            }
        })
        .to_string(),
    )
    .expect("duck");
    let out1 = Command::new(BIN).arg(&duck_job).output().expect("run duck");
    assert_eq!(out1.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out1.stdout).contains("AddaxException"));

    let mssql_job = dir.path().join("mssql.json");
    fs::write(
        &mssql_job,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "sqlserverreader",
                        "parameter": {
                            "column": ["id"],
                            "connectTimeoutMs": 500,
                            "connection": [{
                                "jdbcUrl": "jdbc:sqlserver://127.0.0.1:1;databaseName=db",
                                "table": ["t"]
                            }]
                        }
                    },
                    "writer": { "name": "streamwriter", "parameter": { "print": true } }
                }
            }
        })
        .to_string(),
    )
    .expect("mssql");
    let out2 = Command::new(BIN)
        .arg(&mssql_job)
        .output()
        .expect("run mssql");
    assert_eq!(out2.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out2.stdout).contains("AddaxException"));
}
