//! End-to-end integration tests for the pure-Rust HTTP/1.1 `AddaxServer`.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use rdx_server::{AddaxServer, ServerConfig, SubmitResult, TaskExecutor, TaskInfo, TaskStatus};
use serde_json::{Value, json};

#[derive(Debug, Clone)]
struct RecordedJob {
    job_content: String,
    is_yaml: bool,
    params: HashMap<String, String>,
}

struct TestExecutor {
    recorded: Arc<Mutex<Vec<RecordedJob>>>,
    fail_with: Option<String>,
    block_until_cancelled: bool,
}

impl TestExecutor {
    fn succeeding() -> (Self, Arc<Mutex<Vec<RecordedJob>>>) {
        let recorded = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                recorded: Arc::clone(&recorded),
                fail_with: None,
                block_until_cancelled: false,
            },
            recorded,
        )
    }

    fn failing(message: &str) -> Self {
        Self {
            recorded: Arc::new(Mutex::new(Vec::new())),
            fail_with: Some(message.to_owned()),
            block_until_cancelled: false,
        }
    }

    fn blocking() -> Self {
        Self {
            recorded: Arc::new(Mutex::new(Vec::new())),
            fail_with: None,
            block_until_cancelled: true,
        }
    }
}

impl TaskExecutor for TestExecutor {
    fn execute(
        &self,
        job_content: &str,
        is_yaml: bool,
        params: &HashMap<String, String>,
        cancelled: &AtomicBool,
    ) -> Result<(), String> {
        if let Ok(mut guard) = self.recorded.lock() {
            guard.push(RecordedJob {
                job_content: job_content.to_owned(),
                is_yaml,
                params: params.clone(),
            });
        }

        if self.block_until_cancelled {
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if cancelled.load(Ordering::Acquire) {
                    return Err("cancelled".to_owned());
                }
                thread::sleep(Duration::from_millis(10));
            }
            return Ok(());
        }

        match &self.fail_with {
            Some(msg) => Err(msg.clone()),
            None => Ok(()),
        }
    }
}

struct TestServer {
    addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl TestServer {
    fn start(config: ServerConfig, executor: Arc<dyn TaskExecutor>) -> Self {
        let server = AddaxServer::bind(config, executor).expect("bind AddaxServer");
        let addr = server.local_addr().expect("read local_addr");
        let shutdown = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&shutdown);
        let handle = thread::spawn(move || {
            server.serve_until(flag).expect("serve_until");
        });
        Self {
            addr,
            shutdown,
            handle: Some(handle),
        }
    }

    fn addr(&self) -> SocketAddr {
        self.addr
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

struct RawHttpResponse {
    status: u16,
    body: String,
}

fn send_request(
    addr: SocketAddr,
    method: &str,
    target: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> RawHttpResponse {
    let mut stream = TcpStream::connect(addr).expect("connect to test server");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set_read_timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .expect("set_write_timeout");

    let mut req = format!("{method} {target} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    for (k, v) in headers {
        req.push_str(k);
        req.push_str(": ");
        req.push_str(v);
        req.push_str("\r\n");
    }
    if !body.is_empty() {
        req.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    req.push_str("\r\n");
    req.push_str(body);

    stream.write_all(req.as_bytes()).expect("write request");
    stream.flush().expect("flush request");

    let mut raw = Vec::new();
    match stream.read_to_end(&mut raw) {
        Ok(_) => {}
        Err(err) if !raw.is_empty() && err.kind() == std::io::ErrorKind::ConnectionReset => {}
        Err(err) => panic!("read response: {err}"),
    }
    let text = String::from_utf8(raw).expect("valid UTF-8 response");
    let (head, resp_body) = text
        .split_once("\r\n\r\n")
        .expect("response contains header/body separator");
    let status_line = head.lines().next().expect("status line");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .expect("status code token")
        .parse()
        .expect("numeric status code");

    RawHttpResponse {
        status,
        body: resp_body.to_owned(),
    }
}

fn poll_until_terminal(addr: SocketAddr, task_id: &str, auth: Option<&str>) -> TaskInfo {
    let deadline = Instant::now() + Duration::from_secs(5);
    let headers: Vec<(&str, &str)> = match auth {
        Some(token) => vec![("Authorization", token)],
        None => Vec::new(),
    };
    while Instant::now() < deadline {
        let resp = send_request(
            addr,
            "GET",
            &format!("/api/status?taskId={task_id}"),
            &headers,
            "",
        );
        assert_eq!(resp.status, 200);
        let info: TaskInfo = serde_json::from_str(&resp.body).expect("parse TaskInfo");
        if info.status.is_terminal() {
            return info;
        }
        thread::sleep(Duration::from_millis(15));
    }
    panic!("timed out polling task {task_id}");
}

#[test]
fn health_endpoint_returns_up() {
    let (executor, _recorded) = TestExecutor::succeeding();
    let config = ServerConfig {
        port: 0,
        ..ServerConfig::default()
    };
    let server = TestServer::start(config, Arc::new(executor));

    let resp = send_request(server.addr(), "GET", "/health", &[], "");
    assert_eq!(resp.status, 200);
    let parsed: Value = serde_json::from_str(&resp.body).expect("parse health JSON");
    assert_eq!(parsed, json!({ "status": "UP" }));
}

#[test]
fn submit_wrapper_and_raw_job_then_poll_status_and_list() {
    let (executor, recorded) = TestExecutor::succeeding();
    let config = ServerConfig {
        port: 0,
        max_concurrency: 4,
        ..ServerConfig::default()
    };
    let server = TestServer::start(config, Arc::new(executor));

    // 1. Wrapper JSON payload with YAML job content and params.
    let wrapper_body = json!({
        "job": "job:\n  setting:\n    speed:\n      channel: 1\n",
        "params": { "env": "ci" },
        "format": "yaml"
    })
    .to_string();
    let resp1 = send_request(
        server.addr(),
        "POST",
        "/api/submit",
        &[("Content-Type", "application/json")],
        &wrapper_body,
    );
    assert!(resp1.status == 200 || resp1.status == 202);
    let submitted1: SubmitResult = serde_json::from_str(&resp1.body).expect("parse SubmitResult");
    let info1 = poll_until_terminal(server.addr(), &submitted1.task_id, None);
    assert_eq!(info1.status, TaskStatus::Succeeded);
    assert_eq!(info1.params.get("env").map(String::as_str), Some("ci"));
    assert!(info1.error.is_none());

    // 2. Raw Addax job JSON payload.
    let raw_job = r#"{"job":{"setting":{"speed":{"channel":1}},"content":{"reader":{"name":"streamreader","parameter":{}},"writer":{"name":"streamwriter","parameter":{}}}}}"#;
    let resp2 = send_request(
        server.addr(),
        "POST",
        "/api/submit?source=raw",
        &[("Content-Type", "application/json")],
        raw_job,
    );
    assert!(resp2.status == 200 || resp2.status == 202);
    let submitted2: SubmitResult = serde_json::from_str(&resp2.body).expect("parse SubmitResult");
    let info2 = poll_until_terminal(server.addr(), &submitted2.task_id, None);
    assert_eq!(info2.status, TaskStatus::Succeeded);
    assert_eq!(info2.params.get("source").map(String::as_str), Some("raw"));

    // 3. GET /api/status without taskId returns list of all tasks.
    let list_resp = send_request(server.addr(), "GET", "/api/status", &[], "");
    assert_eq!(list_resp.status, 200);
    let tasks: Vec<TaskInfo> = serde_json::from_str(&list_resp.body).expect("parse task list");
    assert_eq!(tasks.len(), 2);

    // Verify executor observed YAML flag and raw JSON correctly.
    let captured = recorded.lock().expect("lock recorded").clone();
    assert_eq!(captured.len(), 2);
    assert!(
        captured
            .iter()
            .any(|item| item.is_yaml && item.params.get("env").map(String::as_str) == Some("ci"))
    );
    assert!(
        captured
            .iter()
            .any(|item| !item.is_yaml && item.job_content == raw_job)
    );
}

#[test]
fn failing_executor_reports_failed_status_and_error_message() {
    let config = ServerConfig {
        port: 0,
        ..ServerConfig::default()
    };
    let server = TestServer::start(
        config,
        Arc::new(TestExecutor::failing("database connection refused")),
    );

    let resp = send_request(
        server.addr(),
        "POST",
        "/api/submit",
        &[("Content-Type", "application/json")],
        r#"{"job":{"content":{}}}"#,
    );
    assert!(resp.status == 200 || resp.status == 202);
    let submitted: SubmitResult = serde_json::from_str(&resp.body).expect("parse SubmitResult");

    let info = poll_until_terminal(server.addr(), &submitted.task_id, None);
    assert_eq!(info.status, TaskStatus::Failed);
    assert_eq!(info.error.as_deref(), Some("database connection refused"));
}

#[test]
fn cancel_endpoint_cancels_running_task_via_query_and_json_body() {
    let config = ServerConfig {
        port: 0,
        max_concurrency: 2,
        ..ServerConfig::default()
    };
    let server = TestServer::start(config, Arc::new(TestExecutor::blocking()));

    // Cancel via query string.
    let submit1 = send_request(
        server.addr(),
        "POST",
        "/api/submit",
        &[("Content-Type", "application/json")],
        r#"{"job":{"id":1}}"#,
    );
    let res1: SubmitResult = serde_json::from_str(&submit1.body).expect("parse SubmitResult");
    let cancel1 = send_request(
        server.addr(),
        "POST",
        &format!("/api/cancel?taskId={}", res1.task_id),
        &[],
        "",
    );
    assert_eq!(cancel1.status, 200);
    let cancelled1: TaskInfo =
        serde_json::from_str(&cancel1.body).expect("parse cancelled TaskInfo");
    assert_eq!(cancelled1.status, TaskStatus::Cancelled);

    // Cancel via JSON body.
    let submit2 = send_request(
        server.addr(),
        "POST",
        "/api/submit",
        &[("Content-Type", "application/json")],
        r#"{"job":{"id":2}}"#,
    );
    let res2: SubmitResult = serde_json::from_str(&submit2.body).expect("parse SubmitResult");
    let cancel_body = json!({ "taskId": res2.task_id }).to_string();
    let cancel2 = send_request(
        server.addr(),
        "POST",
        "/api/cancel",
        &[("Content-Type", "application/json")],
        &cancel_body,
    );
    assert_eq!(cancel2.status, 200);
    let cancelled2: TaskInfo =
        serde_json::from_str(&cancel2.body).expect("parse cancelled TaskInfo");
    assert_eq!(cancelled2.status, TaskStatus::Cancelled);
}

#[test]
fn http_errors_400_404_405_413_and_401_bearer_auth() {
    let (executor, _recorded) = TestExecutor::succeeding();
    let config = ServerConfig {
        port: 0,
        max_body_bytes: 64,
        auth_token: Some("secret-token".to_owned()),
        ..ServerConfig::default()
    };
    let server = TestServer::start(config, Arc::new(executor));
    let auth_header = [("Authorization", "Bearer secret-token")];

    // /health bypasses auth.
    let health = send_request(server.addr(), "GET", "/health", &[], "");
    assert_eq!(health.status, 200);

    // Missing or wrong bearer token -> 401.
    let unauth_missing = send_request(server.addr(), "GET", "/api/status", &[], "");
    assert_eq!(unauth_missing.status, 401);
    let unauth_wrong = send_request(
        server.addr(),
        "GET",
        "/api/status",
        &[("Authorization", "Bearer wrong-token")],
        "",
    );
    assert_eq!(unauth_wrong.status, 401);

    // Wrong HTTP methods -> 405.
    let bad_method_submit = send_request(server.addr(), "GET", "/api/submit", &auth_header, "");
    assert_eq!(bad_method_submit.status, 405);
    let bad_method_status = send_request(server.addr(), "POST", "/api/status", &auth_header, "");
    assert_eq!(bad_method_status.status, 405);
    let bad_method_health = send_request(server.addr(), "POST", "/health", &[], "");
    assert_eq!(bad_method_health.status, 405);

    // Unknown path and unknown taskId -> 404.
    let unknown_path = send_request(
        server.addr(),
        "GET",
        "/api/does-not-exist",
        &auth_header,
        "",
    );
    assert_eq!(unknown_path.status, 404);
    let unknown_task = send_request(
        server.addr(),
        "GET",
        "/api/status?taskId=no-such-task",
        &auth_header,
        "",
    );
    assert_eq!(unknown_task.status, 404);
    let unknown_cancel = send_request(
        server.addr(),
        "POST",
        "/api/cancel?taskId=no-such-task",
        &auth_header,
        "",
    );
    assert_eq!(unknown_cancel.status, 404);

    // Empty body -> 400.
    let empty_submit = send_request(server.addr(), "POST", "/api/submit", &auth_header, "");
    assert_eq!(empty_submit.status, 400);

    // Oversized body -> 413.
    let huge_body = "x".repeat(128);
    let too_large = send_request(
        server.addr(),
        "POST",
        "/api/submit",
        &auth_header,
        &huge_body,
    );
    assert_eq!(too_large.status, 413);
}
