//! End-to-end CLI integration tests for Wave 9
//! (real local HDFS Parquet & ORC round-trips, Phoenix Avatica mock HTTP, Kudu unreachable fail-closed).

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Command;
use std::thread;

use serde_json::{Value, json};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_run-original-addax");

#[test]
fn cli_hdfs_parquet_and_orc_roundtrip() {
    let dir = TempDir::new().expect("tempdir");
    for file_type in ["PARQUET", "ORC"] {
        let data_dir = dir.path().join(file_type.to_lowercase());
        let out_dir = dir.path().join(format!("{}_out", file_type.to_lowercase()));

        let write_job = dir.path().join(format!("{file_type}_w.json"));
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
                                    { "value": 9, "type": "long" },
                                    { "value": "hdfs-ok", "type": "string" }
                                ],
                                "sliceRecordCount": 2
                            }
                        },
                        "writer": {
                            "name": "hdfswriter",
                            "parameter": {
                                "defaultFS": "file:///",
                                "path": data_dir.to_string_lossy(),
                                "fileName": "part0",
                                "fileType": file_type,
                                "writeMode": "overwrite",
                                "column": [
                                    { "name": "id", "type": "long" },
                                    { "name": "label", "type": "string" }
                                ]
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
            "hdfswriter ({file_type}) failed:\n{}",
            String::from_utf8_lossy(&out1.stdout)
        );

        let read_job = dir.path().join(format!("{file_type}_r.json"));
        fs::write(
            &read_job,
            json!({
                "job": {
                    "setting": { "speed": { "channel": 1 } },
                    "content": {
                        "reader": {
                            "name": "hdfsreader",
                            "parameter": {
                                "defaultFS": "file:///",
                                "path": [data_dir.to_string_lossy()],
                                "fileType": file_type
                            }
                        },
                        "writer": {
                            "name": "txtfilewriter",
                            "parameter": {
                                "path": out_dir.to_string_lossy(),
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
        .expect("read job");

        let out2 = Command::new(BIN).arg(&read_job).output().expect("run 2");
        assert!(
            out2.status.success(),
            "hdfsreader ({file_type}) failed:\n{}",
            String::from_utf8_lossy(&out2.stdout)
        );
        let csv = fs::read_to_string(out_dir.join("out.txt")).expect("read csv");
        assert_eq!(csv, "9,hdfs-ok\n9,hdfs-ok\n");
    }
}

#[test]
fn cli_hbase20xsqlwriter_and_kudu_unreachable_fail_closed() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let handle = thread::spawn(move || {
        for _ in 0..5 {
            let Ok((stream, _)) = listener.accept() else {
                break;
            };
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
            let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let reply = match parsed.get("request").and_then(Value::as_str).unwrap_or("") {
                "openConnection" => json!({"response": "openConnection"}),
                "createStatement" => json!({"response": "createStatement", "statementId": 1}),
                "prepareAndExecute" => {
                    json!({"response": "executeResults", "results": [{"updateCount": 1}]})
                }
                _ => json!({"response": "close"}),
            }
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                reply.len()
            );
            let _ = w.write_all(resp.as_bytes());
        }
    });

    let dir = TempDir::new().expect("tempdir");
    let phoenix_job = dir.path().join("phoenix.json");
    fs::write(
        &phoenix_job,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "streamreader",
                        "parameter": {
                            "column": [{ "value": 1, "type": "long" }, { "value": "phx", "type": "string" }],
                            "sliceRecordCount": 1
                        }
                    },
                    "writer": {
                        "name": "hbase20xsqlwriter",
                        "parameter": {
                            "queryServerAddress": format!("http://{addr}"),
                            "table": "USERS",
                            "column": ["ID", "NAME"]
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("phoenix");
    let out = Command::new(BIN)
        .arg(&phoenix_job)
        .output()
        .expect("run phx");
    assert!(
        out.status.success(),
        "hbase20xsqlwriter failed:\n{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let _ = handle.join();

    let kudu_job = dir.path().join("kudu.json");
    fs::write(
        &kudu_job,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "kudureader",
                        "parameter": {
                            "masterAddress": "127.0.0.1:1",
                            "table": "t",
                            "column": ["id"],
                            "scanTimeout": 500
                        }
                    },
                    "writer": { "name": "streamwriter", "parameter": { "print": true } }
                }
            }
        })
        .to_string(),
    )
    .expect("kudu");
    let out2 = Command::new(BIN).arg(&kudu_job).output().expect("run kudu");
    assert_eq!(out2.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out2.stdout).contains("AddaxException"));
}
