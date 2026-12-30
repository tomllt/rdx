use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::thread;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_iceberg::{
    IcebergReaderJob, IcebergReaderTask, IcebergWriterJob, IcebergWriterTask, NoopLogger,
    RecordEmitter, RecordStream,
};
use serde_json::json;
use tempfile::TempDir;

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

fn make_row(id: i64, name: &str) -> DefaultRecord {
    let mut r = DefaultRecord::new();
    r.add_column(Column::from_i64(Some(id)));
    r.add_column(Column::from_string(Some(name.to_owned())));
    r
}

#[test]
fn iceberg_snapshots_incremental_overwrite_and_rest_catalog() {
    let dir = TempDir::new().expect("tempdir");
    let logger = NoopLogger;

    let write_batch = |mode: &str, rows: Vec<DefaultRecord>| {
        let cfg = Configuration::from_value(json!({
            "catalogType": "hadoop",
            "warehouse": dir.path().to_string_lossy(),
            "tableName": "db.events",
            "writeMode": mode,
            "column": [
                { "name": "id", "type": "long" },
                { "name": "name", "type": "string" }
            ]
        }));
        let mut job = IcebergWriterJob::new(cfg);
        job.init().expect("w init");
        let slice = job.split(1).expect("w split").remove(0);
        let task = IcebergWriterTask::new(slice).expect("w task");
        let mut s = VecStream {
            rows: VecDeque::from(rows),
        };
        task.start_write(&mut s, &logger).expect("write");
    };

    let read_cfg = |extra: serde_json::Value| {
        let mut obj = json!({
            "catalogType": "hadoop",
            "warehouse": dir.path().to_string_lossy(),
            "tableName": "db.events",
            "column": ["id", "name"]
        });
        if let (Some(dst), Some(src)) = (obj.as_object_mut(), extra.as_object()) {
            for (k, v) in src {
                dst.insert(k.clone(), v.clone());
            }
        }
        let mut job = IcebergReaderJob::new(Configuration::from_value(obj));
        job.init().expect("r init");
        let mut em = VecEmitter { rows: Vec::new() };
        for s in job.split(2).expect("r split") {
            let task = IcebergReaderTask::new(s).expect("r task");
            task.start_read(&mut em, &logger).expect("read");
        }
        em.rows
    };

    // snap 1 & snap 2
    write_batch("append", vec![make_row(1, "s1")]);
    write_batch("append", vec![make_row(2, "s2")]);
    assert_eq!(read_cfg(json!({"snapshotId": 1})).len(), 1);
    assert_eq!(
        read_cfg(json!({"startSnapshotId": 1, "endSnapshotId": 2})).len(),
        1
    );
    assert_eq!(read_cfg(json!({})).len(), 2);

    // snap 3 overwrite
    write_batch("overwrite", vec![make_row(77, "s3")]);
    let latest = read_cfg(json!({}));
    assert_eq!(latest.len(), 1);
    assert_eq!(
        latest[0]
            .get_column(0)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(77)
    );

    // Mock REST catalog resolving to the local table directory
    let table_loc = dir.path().join("db").join("events");
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let handle = thread::spawn(move || {
        if let Ok((mut s, _)) = listener.accept() {
            let mut r = BufReader::new(s.try_clone().expect("clone"));
            let mut line = String::new();
            let _ = r.read_line(&mut line);
            let body = json!({
                "metadata": { "location": table_loc.to_string_lossy() }
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = s.write_all(resp.as_bytes());
        }
    });
    let rest_cfg = Configuration::from_value(json!({
        "catalogType": "rest",
        "uri": format!("http://{addr}"),
        "tableName": "db.events",
        "column": ["id", "name"]
    }));
    let mut rjob = IcebergReaderJob::new(rest_cfg);
    rjob.init().expect("rest init");
    let _ = handle.join();

    // Missing table fails closed
    let bad = Configuration::from_value(json!({
        "warehouse": dir.path().to_string_lossy(),
        "tableName": "db.missing"
    }));
    let err = IcebergReaderJob::new(bad).init().expect_err("missing");
    assert_eq!(err.error_code(), ErrorCode::IoError);
}
