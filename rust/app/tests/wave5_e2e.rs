//! End-to-end CLI and HTTP server integration tests for Wave 5 (`excel*`, `doris*`, `server`).

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_run-original-addax");

#[test]
fn cli_streamreader_to_excelwriter_to_excelreader_to_txtfilewriter() {
    let dir = TempDir::new().expect("tempdir");
    let excel_dir = dir.path().join("xlsx");
    let csv_dir = dir.path().join("csv");

    // Job 1: streamreader -> excelwriter (writes real .xlsx file)
    let write_job = dir.path().join("excel_write.json");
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
                                { "value": "excel 你好", "type": "string" },
                                { "value": 2.5, "type": "double" },
                                { "value": true, "type": "bool" }
                            ],
                            "sliceRecordCount": 2
                        }
                    },
                    "writer": {
                        "name": "excelwriter",
                        "parameter": {
                            "path": excel_dir.to_string_lossy(),
                            "fileName": "report",
                            "sheetName": "Data",
                            "writeMode": "truncate",
                            "header": ["id", "name", "score", "ok"]
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("write excel job");

    let out1 = Command::new(BIN).arg(&write_job).output().expect("run 1");
    assert!(
        out1.status.success(),
        "excel write failed:\n{}",
        String::from_utf8_lossy(&out1.stdout)
    );
    let xlsx_path = excel_dir.join("report.xlsx");
    assert!(xlsx_path.is_file(), "expected report.xlsx to exist");

    // Job 2: excelreader -> txtfilewriter
    let read_job = dir.path().join("excel_read.json");
    fs::write(
        &read_job,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "excelreader",
                        "parameter": {
                            "path": [xlsx_path.to_string_lossy()],
                            "sheet": "Data",
                            "skipHeader": true,
                            "column": [
                                { "index": 0, "type": "long" },
                                { "index": 1, "type": "string" },
                                { "index": 2, "type": "double" },
                                { "index": 3, "type": "boolean" }
                            ]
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
    .expect("read excel job");

    let out2 = Command::new(BIN).arg(&read_job).output().expect("run 2");
    assert!(
        out2.status.success(),
        "excel read failed:\n{}",
        String::from_utf8_lossy(&out2.stdout)
    );
    let csv = fs::read_to_string(csv_dir.join("out.txt")).expect("read out.txt");
    assert_eq!(csv, "7,excel 你好,2.5,true\n7,excel 你好,2.5,true\n");
}

#[test]
fn cli_doriswriter_stream_load_sends_put_to_mock_fe() {
    let dir = TempDir::new().expect("tempdir");
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let captured: Arc<Mutex<Option<(String, String)>>> = Arc::new(Mutex::new(None));
    let cap_srv = Arc::clone(&captured);

    let handle = thread::spawn(move || {
        if let Ok((stream, _)) = listener.accept() {
            let mut reader = BufReader::new(stream.try_clone().expect("clone"));
            let mut writer = stream;
            let mut req_line = String::new();
            let _ = reader.read_line(&mut req_line);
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
            *cap_srv.lock().expect("lock") = Some((
                req_line.trim().to_owned(),
                String::from_utf8_lossy(&body).into_owned(),
            ));
            let resp_body =
                json!({"Status": "Success", "Message": "OK", "NumberLoadedRows": 1}).to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                resp_body.len(),
                resp_body
            );
            let _ = writer.write_all(resp.as_bytes());
        }
    });

    let job_path = dir.path().join("doris.json");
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
                                { "value": 1, "type": "long" },
                                { "value": "doris_ok", "type": "string" }
                            ],
                            "sliceRecordCount": 1
                        }
                    },
                    "writer": {
                        "name": "doriswriter",
                        "parameter": {
                            "endpoint": format!("http://{addr}"),
                            "username": "root",
                            "password": "",
                            "loadProps": { "format": "json" },
                            "column": ["id", "msg"],
                            "connection": [{
                                "selectedDatabase": "demo",
                                "table": ["events"]
                            }]
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("write doris job");

    let out = Command::new(BIN)
        .arg(&job_path)
        .output()
        .expect("run doris");
    let _ = handle.join();
    assert!(
        out.status.success(),
        "doris write failed:\n{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let (line, body) = captured.lock().expect("lock").clone().expect("captured");
    assert!(
        line.starts_with("PUT /api/demo/events/_stream_load"),
        "unexpected request line: {line}"
    );
    assert!(body.contains("doris_ok"), "unexpected body: {body}");
}

fn http_request(addr: &str, method: &str, path: &str, body: Option<&str>) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect server");
    let payload = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    stream.write_all(req.as_bytes()).expect("write request");
    let mut resp = String::new();
    stream.read_to_string(&mut resp).expect("read response");
    let (head, resp_body) = resp.split_once("\r\n\r\n").unwrap_or((&resp, ""));
    let status: u16 = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    (status, resp_body.to_owned())
}

#[test]
fn cli_server_subcommand_executes_submitted_etl_job() {
    let dir = TempDir::new().expect("tempdir");
    let out_dir = dir.path().join("srv_out");

    let mut child = Command::new(BIN)
        .args(["server", "--host", "127.0.0.1", "--port", "0"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn rdx server");

    let stdout = child.stdout.take().expect("stdout pipe");
    let mut reader = BufReader::new(stdout);
    let mut first_line = String::new();
    reader.read_line(&mut first_line).expect("read bind line");
    let addr = first_line
        .trim()
        .strip_prefix("Addax server listening on http://")
        .expect("listen banner")
        .to_owned();

    // 1. Health check
    let (h_status, h_body) = http_request(&addr, "GET", "/health", None);
    assert_eq!(h_status, 200);
    assert!(h_body.contains("UP"), "health body: {h_body}");

    // 2. Submit real streamreader -> txtfilewriter job
    let job_json = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column": [
                            { "value": "via_server", "type": "string" },
                            { "value": 123, "type": "long" }
                        ],
                        "sliceRecordCount": 2
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": out_dir.to_string_lossy(),
                        "fileName": "srv_job",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    })
    .to_string();

    let (s_status, s_body) = http_request(&addr, "POST", "/api/submit", Some(&job_json));
    assert!(
        s_status == 200 || s_status == 202,
        "submit status={s_status} body={s_body}"
    );
    let submit_val: Value = serde_json::from_str(&s_body).expect("submit json");
    let task_id = submit_val["taskId"].as_str().expect("taskId").to_owned();

    // 3. Poll status until terminal
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut final_status = String::new();
    while Instant::now() < deadline {
        let (st_code, st_body) =
            http_request(&addr, "GET", &format!("/api/status?taskId={task_id}"), None);
        assert_eq!(st_code, 200, "status body={st_body}");
        let v: Value = serde_json::from_str(&st_body).expect("status json");
        let st = v["status"].as_str().unwrap_or("").to_owned();
        if st.eq_ignore_ascii_case("succeeded") || st.eq_ignore_ascii_case("failed") {
            final_status = st;
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }

    let _ = child.kill();
    let _ = child.wait();

    assert!(
        final_status.eq_ignore_ascii_case("succeeded"),
        "expected Succeeded, got '{final_status}'"
    );
    let csv = fs::read_to_string(out_dir.join("srv_job.txt")).expect("read srv_job.txt");
    assert_eq!(csv, "via_server,123\nvia_server,123\n");
}
