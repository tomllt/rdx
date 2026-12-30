use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_kudu::{
    HRPC_PREAMBLE, KuduReaderJob, KuduReaderTask, KuduWriterJob, KuduWriterTask, NoopLogger,
    RecordEmitter, RecordStream, parse_kudu_where,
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
    dirty: Vec<String>,
}

impl RecordStream for VecStream {
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException> {
        Ok(self.rows.pop_front())
    }

    fn dirty(&mut self, _record: DefaultRecord, msg: &str) {
        self.dirty.push(msg.to_owned());
    }
}

#[test]
fn parses_kudu_where_predicates() {
    let preds = parse_kudu_where(Some(&json!([
        "id >= 10",
        "status = 'ok'",
        "deleted IS NULL"
    ])));
    assert_eq!(preds.len(), 3);
    assert_eq!(preds[0].op, ">=");
    assert_eq!(preds[1].value.as_deref(), Some("ok"));
    assert_eq!(preds[2].op, "IS NULL");
}

#[test]
fn hrpc_write_skip_fail_and_scan_roundtrip() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let handle = thread::spawn(move || {
        for _ in 0..2 {
            let Ok((mut s, _)) = listener.accept() else {
                break;
            };
            let mut pre = [0u8; 7];
            s.read_exact(&mut pre).expect("preamble");
            assert_eq!(&pre, HRPC_PREAMBLE);
            loop {
                let mut lbuf = [0u8; 4];
                if s.read_exact(&mut lbuf).is_err() {
                    break;
                }
                let rlen = u32::from_be_bytes(lbuf) as usize;
                let mut payload = vec![0u8; rlen];
                s.read_exact(&mut payload).expect("payload");
                let req: Value = serde_json::from_slice(&payload).expect("json");
                let method = req.get("method").and_then(Value::as_str).unwrap_or("");
                let resp = match method {
                    "OpenTable" => json!({"ok": true}),
                    "Write" => json!({"rowErrors": [{"index": 1, "message": "dup key"}]}),
                    "Scan" => json!({"rows": [[1, "alice"]]}),
                    _ => json!({"error": "unknown"}),
                }
                .to_string()
                .into_bytes();
                let _ = s.write_all(&(resp.len() as u32).to_be_bytes());
                let _ = s.write_all(&resp);
            }
        }
    });

    let logger = NoopLogger;
    let wcfg = Configuration::from_value(json!({
        "masterAddress": addr.to_string(),
        "table": "impala::default.users",
        "column": ["id", "name"],
        "writeMode": "upsert",
        "skipFail": true
    }));
    let mut wjob = KuduWriterJob::new(wcfg);
    wjob.init().expect("init");
    let slice = wjob.split(1).expect("split").remove(0);
    let wtask = KuduWriterTask::new(slice).expect("task");
    let mut r1 = DefaultRecord::new();
    r1.add_column(Column::from_i64(Some(1)));
    r1.add_column(Column::from_string(Some("alice".to_owned())));
    let mut r2 = DefaultRecord::new();
    r2.add_column(Column::from_i64(Some(1)));
    r2.add_column(Column::from_string(Some("dup".to_owned())));
    let mut stream = VecStream {
        rows: VecDeque::from(vec![r1, r2]),
        dirty: Vec::new(),
    };
    wtask.start_write(&mut stream, &logger).expect("write");
    assert_eq!(stream.dirty, vec!["dup key".to_owned()]);

    let rcfg = Configuration::from_value(json!({
        "masterAddress": addr.to_string(),
        "table": "impala::default.users",
        "column": ["id", "name"],
        "where": ["id >= 1"]
    }));
    let mut rjob = KuduReaderJob::new(rcfg);
    rjob.init().expect("init");
    let rslice = rjob.split(1).expect("split").remove(0);
    let rtask = KuduReaderTask::new(rslice).expect("rtask");
    let mut em = VecEmitter { rows: Vec::new() };
    rtask.start_read(&mut em, &logger).expect("read");
    let _ = handle.join();
    assert_eq!(em.rows.len(), 1);

    // Unreachable master -> ConnectError
    let bad = KuduReaderTask::new(Configuration::from_value(json!({
        "masterAddress": "127.0.0.1:1",
        "table": "t",
        "column": ["id"],
        "scanTimeout": 500
    })))
    .expect("bad");
    let err = bad.start_read(&mut em, &logger).expect_err("conn");
    assert_eq!(err.error_code(), ErrorCode::ConnectError);
}
