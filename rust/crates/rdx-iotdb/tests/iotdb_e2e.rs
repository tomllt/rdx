use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_iotdb::{
    IotdbReaderJob, IotdbReaderTask, IotdbWriterJob, IotdbWriterTask, NoopLogger, RecordEmitter,
    RecordStream, parse_datetime_ms, parse_split_interval_ms, resolve_endpoint,
};
use serde_json::{Value, json};

type CapturedReq = (String, String, String);
type CapturedList = Arc<Mutex<Vec<CapturedReq>>>;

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

fn spawn_mock_iotdb(
    count: usize,
    status: &'static str,
    body: String,
) -> (String, CapturedList, thread::JoinHandle<()>) {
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
            cap_bg.lock().expect("lock").push((
                req_line.trim().to_owned(),
                auth,
                String::from_utf8_lossy(&req_body).into_owned(),
            ));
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
fn parses_intervals_datetimes_and_jdbc_urls() {
    assert_eq!(parse_split_interval_ms("1d").expect("1d"), 86_400_000);
    assert_eq!(parse_split_interval_ms("6h").expect("6h"), 21_600_000);
    assert_eq!(parse_split_interval_ms("30m").expect("30m"), 1_800_000);
    assert_eq!(parse_split_interval_ms("10s").expect("10s"), 10_000);
    assert_eq!(parse_split_interval_ms("500ms").expect("500ms"), 500);
    assert!(parse_split_interval_ms("0s").is_err());

    assert_eq!(
        parse_datetime_ms("1700000000000").expect("ms"),
        1_700_000_000_000
    );
    assert_eq!(
        parse_datetime_ms("2024-01-01 00:00:00").expect("dt"),
        1_704_067_200_000
    );

    let cfg = Configuration::from_value(json!({
        "connection": [{ "jdbcUrl": "jdbc:iotdb://10.0.0.5:6667/root.db" }]
    }));
    assert_eq!(resolve_endpoint(&cfg).expect("ep"), "http://10.0.0.5:18080");
}

#[test]
fn tree_mode_write_tablet_and_split_read() {
    let (ep_w, cap_w, hw) = spawn_mock_iotdb(1, "200 OK", json!({"code": 200}).to_string());
    let logger = NoopLogger;
    let wcfg = Configuration::from_value(json!({
        "endpoint": ep_w,
        "username": "root",
        "password": "secret",
        "device": "root.factory.d1",
        "measurements": ["temp", "active"],
        "columnType": ["DOUBLE", "BOOLEAN"],
        "timeColumnPosition": 0,
        "batchSize": 10
    }));
    let mut wjob = IotdbWriterJob::new(wcfg);
    wjob.init().expect("wjob init");
    let slice = wjob.split(1).expect("split").remove(0);
    let mut wtask = IotdbWriterTask::new(slice).expect("wtask");
    wtask.prepare().expect("prep");
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(1_700_000_000_000)));
    rec.add_column(Column::from_f64(Some(22.5)).expect("f64"));
    rec.add_column(Column::from_bool(Some(true)));
    let mut stream = VecStream {
        rows: VecDeque::from(vec![rec]),
    };
    wtask.start_write(&mut stream, &logger).expect("write");
    let _ = hw.join();
    let reqs = cap_w.lock().expect("lock");
    assert!(reqs[0].0.starts_with("POST /rest/v2/insertTablet"));
    assert!(reqs[0].1.starts_with("Basic "));
    let body: Value = serde_json::from_str(&reqs[0].2).expect("json");
    assert_eq!(body["device"], "root.factory.d1");
    assert_eq!(body["timestamps"], json!([1_700_000_000_000i64]));
    assert_eq!(body["data_types"], json!(["DOUBLE", "BOOLEAN"]));
    assert_eq!(body["is_aligned"], json!(false));
    assert_eq!(body["values"], json!([[22.5], [true]]));

    // Tree read with time-window split (2 slices: [0, 1000) and [1000, 2000))
    let q_body = json!({
        "expressions": ["root.factory.d1.temp"],
        "column_names": null,
        "timestamps": [100],
        "values": [[36.5]]
    })
    .to_string();
    let (ep_r, cap_r, hr) = spawn_mock_iotdb(2, "200 OK", q_body);
    let rcfg = Configuration::from_value(json!({
        "endpoint": ep_r,
        "device": "root.factory.d1",
        "measurements": ["temp"],
        "beginDateTime": "0",
        "endDateTime": "2000",
        "splitInterval": "1s",
        "timeColumnPosition": 1
    }));
    let mut rjob = IotdbReaderJob::new(rcfg);
    rjob.init().expect("rjob init");
    let slices = rjob.split(2).expect("split");
    assert_eq!(slices.len(), 2);
    let mut emitter = VecEmitter { rows: Vec::new() };
    for s in slices {
        let task = IotdbReaderTask::new(s).expect("rtask");
        task.start_read(&mut emitter, &logger).expect("read");
    }
    let _ = hr.join();
    assert_eq!(emitter.rows.len(), 2);
    assert_eq!(
        emitter.rows[0]
            .get_column(0)
            .and_then(|c| c.as_double().ok().flatten()),
        Some(36.5)
    );
    assert_eq!(
        emitter.rows[0]
            .get_column(1)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(100)
    );
    let rreqs = cap_r.lock().expect("lock");
    assert!(rreqs[0].2.contains("time >= 0 AND time < 1000"));
    assert!(rreqs[1].2.contains("time >= 1000 AND time < 2000"));
}

#[test]
fn table_mode_and_fail_closed_errors() {
    let (ep, cap, h) = spawn_mock_iotdb(1, "200 OK", json!({"code": 200}).to_string());
    let logger = NoopLogger;
    let wcfg = Configuration::from_value(json!({
        "endpoint": ep,
        "sqlDialect": "table",
        "database": "iot",
        "table": "sensors",
        "column": ["ts", "name"]
    }));
    let mut wjob = IotdbWriterJob::new(wcfg);
    wjob.init().expect("init");
    let slice = wjob.split(1).expect("split").remove(0);
    let wtask = IotdbWriterTask::new(slice).expect("task");
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(42)));
    rec.add_column(Column::from_string(Some("o'clock".to_owned())));
    let mut stream = VecStream {
        rows: VecDeque::from(vec![rec]),
    };
    wtask.start_write(&mut stream, &logger).expect("write");
    let _ = h.join();
    let reqs = cap.lock().expect("lock");
    assert!(reqs[0].0.starts_with("POST /rest/v2/nonQuery"));
    assert!(
        reqs[0]
            .2
            .contains("INSERT INTO iot.sensors (ts, name) VALUES (42, 'o''clock')")
    );

    // 401 -> LoginError
    let (ep401, _, h401) = spawn_mock_iotdb(1, "401 Unauthorized", "bad creds".to_owned());
    let rcfg401 = Configuration::from_value(json!({
        "endpoint": ep401,
        "device": "root.d1",
        "measurements": ["m1"]
    }));
    let task401 = IotdbReaderTask::new(rcfg401).expect("task");
    let mut em = VecEmitter { rows: Vec::new() };
    let err = task401.start_read(&mut em, &logger).expect_err("401");
    let _ = h401.join();
    assert_eq!(err.error_code(), ErrorCode::LoginError);

    // 500 -> ExecuteFail
    let (ep500, _, h500) = spawn_mock_iotdb(1, "500 Internal Server Error", "boom".to_owned());
    let rcfg500 = Configuration::from_value(json!({
        "endpoint": ep500,
        "device": "root.d1",
        "measurements": ["m1"]
    }));
    let task500 = IotdbReaderTask::new(rcfg500).expect("task");
    let err = task500.start_read(&mut em, &logger).expect_err("500");
    let _ = h500.join();
    assert_eq!(err.error_code(), ErrorCode::ExecuteFail);

    // Unreachable host -> ConnectError
    let rcfg_conn = Configuration::from_value(json!({
        "endpoint": "http://127.0.0.1:1",
        "device": "root.d1",
        "measurements": ["m1"],
        "timeoutMs": 500
    }));
    let task_conn = IotdbReaderTask::new(rcfg_conn).expect("task");
    let err = task_conn.start_read(&mut em, &logger).expect_err("conn");
    assert_eq!(err.error_code(), ErrorCode::ConnectError);
}
