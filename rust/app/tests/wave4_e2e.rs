//! End-to-end CLI integration tests for Wave 4 plugins (`redis*`, `elasticsearch*`, `ftp*`)
//! and pure-Rust remote `http://` job URL fetching.

use std::collections::HashMap;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::thread;

use serde_json::{Value, json};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_run-original-addax");

// =========================================================================
// 1. Remote HTTP job URL fetching
// =========================================================================

#[test]
fn cli_fetches_and_runs_remote_http_job_json() {
    let dir = TempDir::new().expect("tempdir");
    let out_dir = dir.path().join("http_out");
    let job_json = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column": [
                            { "value": "from_http", "type": "string" },
                            { "value": 99, "type": "long" }
                        ],
                        "sliceRecordCount": 2
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": out_dir.to_string_lossy(),
                        "fileName": "remote",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    })
    .to_string();

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let body = job_json.clone();
    let handle = thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    });

    let url = format!("http://{addr}/job.json");
    let out = Command::new(BIN).arg(&url).output().expect("run cli");
    let _ = handle.join();
    assert!(
        out.status.success(),
        "remote http job failed (code={:?}):\nstdout:\n{}\nstderr:\n{}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let csv = fs::read_to_string(out_dir.join("remote.txt")).expect("read remote.txt");
    assert_eq!(csv, "from_http,99\nfrom_http,99\n");
}

#[test]
fn cli_remote_http_job_404_fails_closed() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let handle = thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            let resp =
                "HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\nConnection: close\r\n\r\nnot found";
            let _ = stream.write_all(resp.as_bytes());
        }
    });

    let url = format!("http://{addr}/missing.json");
    let out = Command::new(BIN).arg(&url).output().expect("run cli");
    let _ = handle.join();
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stdout).contains("AddaxException:"));
}

// =========================================================================
// 2. Redis CLI E2E (minimal mock RESP2 server)
// =========================================================================

fn read_resp_cmd(reader: &mut BufReader<std::net::TcpStream>) -> Option<Vec<String>> {
    let mut line = String::new();
    if reader.read_line(&mut line).ok()? == 0 {
        return None;
    }
    let count: usize = line.trim().strip_prefix('*')?.parse().ok()?;
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        line.clear();
        if reader.read_line(&mut line).ok()? == 0 {
            return None;
        }
        let len: usize = line.trim().strip_prefix('$')?.parse().ok()?;
        let mut buf = vec![0u8; len + 2];
        reader.read_exact(&mut buf).ok()?;
        args.push(String::from_utf8_lossy(&buf[..len]).into_owned());
    }
    Some(args)
}

#[test]
fn cli_redis_plugin_write_and_read_roundtrip() {
    let dir = TempDir::new().expect("tempdir");
    let out_dir = dir.path().join("redis_out");
    let store: Arc<Mutex<HashMap<String, String>>> = Arc::new(Mutex::new(HashMap::new()));
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");

    let srv_store = Arc::clone(&store);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let s = Arc::clone(&srv_store);
            thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().expect("clone"));
                let mut writer = stream;
                while let Some(cmd) = read_resp_cmd(&mut reader) {
                    let op = cmd[0].to_ascii_uppercase();
                    let reply = match op.as_str() {
                        "PING" => "+PONG\r\n".to_owned(),
                        "SELECT" | "AUTH" => "+OK\r\n".to_owned(),
                        "SET" => {
                            if cmd.len() >= 3 {
                                s.lock()
                                    .expect("lock")
                                    .insert(cmd[1].clone(), cmd[2].clone());
                            }
                            "+OK\r\n".to_owned()
                        }
                        "SCAN" => {
                            let keys: Vec<String> =
                                s.lock().expect("lock").keys().cloned().collect();
                            let mut out = format!("*2\r\n$1\r\n0\r\n*{}\r\n", keys.len());
                            for k in keys {
                                out.push_str(&format!("${}\r\n{}\r\n", k.len(), k));
                            }
                            out
                        }
                        "TYPE" => {
                            if s.lock().expect("lock").contains_key(&cmd[1]) {
                                "+string\r\n".to_owned()
                            } else {
                                "+none\r\n".to_owned()
                            }
                        }
                        "GET" => match s.lock().expect("lock").get(&cmd[1]) {
                            Some(v) => format!("${}\r\n{}\r\n", v.len(), v),
                            None => "$-1\r\n".to_owned(),
                        },
                        _ => "+OK\r\n".to_owned(),
                    };
                    if writer.write_all(reply.as_bytes()).is_err() {
                        break;
                    }
                }
            });
        }
    });

    // Job 1: streamreader -> rediswriter
    let write_job = dir.path().join("redis_write.json");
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
                                { "value": "u1", "type": "string" },
                                { "value": "alice", "type": "string" }
                            ],
                            "sliceRecordCount": 1
                        }
                    },
                    "writer": {
                        "name": "rediswriter",
                        "parameter": {
                            "connection": [{
                                "uri": format!("redis://{addr}/0")
                            }],
                            "dataType": "string",
                            "keyIndexes": [0],
                            "keyPrefix": "user:"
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
        "redis write failed:\n{}",
        String::from_utf8_lossy(&out1.stdout)
    );

    // Job 2: redisreader -> txtfilewriter
    let read_job = dir.path().join("redis_read.json");
    fs::write(
        &read_job,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "redisreader",
                        "parameter": {
                            "connection": [{
                                "uri": format!("redis://{addr}/0"),
                                "keys": ["user:*"]
                            }]
                        }
                    },
                    "writer": {
                        "name": "txtfilewriter",
                        "parameter": {
                            "path": out_dir.to_string_lossy(),
                            "fileName": "redis_dump",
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
        "redis read failed:\n{}",
        String::from_utf8_lossy(&out2.stdout)
    );
    let dumped = fs::read_to_string(out_dir.join("redis_dump.txt")).expect("read dump");
    assert!(
        dumped.contains("user:u1") && dumped.contains("alice"),
        "got: {dumped}"
    );
}

// =========================================================================
// 3. Elasticsearch CLI E2E (minimal mock REST server)
// =========================================================================

#[test]
fn cli_elasticsearch_plugin_write_and_read_roundtrip() {
    let dir = TempDir::new().expect("tempdir");
    let out_dir = dir.path().join("es_out");
    let docs: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");

    let srv_docs = Arc::clone(&docs);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let d = Arc::clone(&srv_docs);
            thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().expect("clone"));
                let mut writer = stream;
                let mut req_line = String::new();
                if reader.read_line(&mut req_line).unwrap_or(0) == 0 {
                    return;
                }
                let mut content_len = 0usize;
                loop {
                    let mut h = String::new();
                    if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                        break;
                    }
                    if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                        content_len = v.trim().parse().unwrap_or(0);
                    }
                }
                let mut body = vec![0u8; content_len];
                if content_len > 0 {
                    let _ = reader.read_exact(&mut body);
                }
                let parts: Vec<&str> = req_line.split_whitespace().collect();
                let (method, path) = (
                    parts.first().copied().unwrap_or(""),
                    parts.get(1).copied().unwrap_or(""),
                );

                let resp_body = if method == "POST" && path.contains("_bulk") {
                    let text = String::from_utf8_lossy(&body);
                    let mut lines = text.lines();
                    let mut items = Vec::new();
                    while let Some(meta_line) = lines.next() {
                        if meta_line.trim().is_empty() {
                            continue;
                        }
                        if let Some(doc_line) = lines.next() {
                            let meta: Value =
                                serde_json::from_str(meta_line).unwrap_or(Value::Null);
                            let doc: Value = serde_json::from_str(doc_line).unwrap_or(Value::Null);
                            let id = meta["index"]["_id"].as_str().unwrap_or("1").to_owned();
                            d.lock().expect("lock").push((id.clone(), doc));
                            items.push(json!({"index": {"_id": id, "status": 201}}));
                        }
                    }
                    json!({"errors": false, "items": items}).to_string()
                } else if path.contains("_search/scroll") && method == "POST" {
                    json!({"_scroll_id": "s1", "hits": {"total": {"value": 0}, "hits": []}})
                        .to_string()
                } else if path.contains("_search/scroll") && method == "DELETE" {
                    json!({"succeeded": true}).to_string()
                } else if path.contains("_search") {
                    let hits: Vec<Value> = d
                        .lock()
                        .expect("lock")
                        .iter()
                        .map(|(id, src)| json!({"_id": id, "_index": "idx", "_source": src}))
                        .collect();
                    json!({
                        "_scroll_id": "s1",
                        "hits": {"total": {"value": hits.len()}, "hits": hits}
                    })
                    .to_string()
                } else {
                    json!({"acknowledged": true}).to_string()
                };

                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    resp_body.len(),
                    resp_body
                );
                let _ = writer.write_all(resp.as_bytes());
            });
        }
    });

    // Job 1: streamreader -> elasticsearchwriter
    let write_job = dir.path().join("es_write.json");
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
                                { "value": "doc-1", "type": "string" },
                                { "value": "rust", "type": "string" }
                            ],
                            "sliceRecordCount": 1
                        }
                    },
                    "writer": {
                        "name": "elasticsearchwriter",
                        "parameter": {
                            "endpoint": format!("http://{addr}"),
                            "index": "idx",
                            "idColumn": "id",
                            "column": [
                                { "name": "id", "type": "keyword" },
                                { "name": "lang", "type": "text" }
                            ]
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("es write job");
    let out1 = Command::new(BIN)
        .arg(&write_job)
        .output()
        .expect("es run 1");
    assert!(
        out1.status.success(),
        "es write failed:\n{}",
        String::from_utf8_lossy(&out1.stdout)
    );

    // Job 2: elasticsearchreader -> txtfilewriter
    let read_job = dir.path().join("es_read.json");
    fs::write(
        &read_job,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "elasticsearchreader",
                        "parameter": {
                            "endpoint": format!("http://{addr}"),
                            "index": "idx",
                            "column": ["_id", "lang"]
                        }
                    },
                    "writer": {
                        "name": "txtfilewriter",
                        "parameter": {
                            "path": out_dir.to_string_lossy(),
                            "fileName": "es_dump",
                            "writeMode": "truncate",
                            "fieldDelimiter": ","
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("es read job");
    let out2 = Command::new(BIN).arg(&read_job).output().expect("es run 2");
    assert!(
        out2.status.success(),
        "es read failed:\n{}",
        String::from_utf8_lossy(&out2.stdout)
    );
    let dumped = fs::read_to_string(out_dir.join("es_dump.txt")).expect("read es_dump");
    assert_eq!(dumped, "doc-1,rust\n");
}

// =========================================================================
// 4. FTP CLI E2E (SFTP explicit ConfigError guardrail)
// =========================================================================

#[test]
fn cli_ftpreader_sftp_fails_closed_with_exit_2() {
    let dir = TempDir::new().expect("tempdir");
    let job_path = dir.path().join("sftp_job.json");
    fs::write(
        &job_path,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "ftpreader",
                        "parameter": {
                            "protocol": "sftp",
                            "host": "127.0.0.1",
                            "port": 22,
                            "username": "u",
                            "password": "p",
                            "path": ["/data"],
                            "column": [{ "index": 0, "type": "string" }]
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
    .expect("write sftp job");

    let out = Command::new(BIN).arg(&job_path).output().expect("run cli");
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stdout).contains("AddaxException:"));
}
