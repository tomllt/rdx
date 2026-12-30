use std::collections::VecDeque;
use std::fs;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_paimon::{
    NoopLogger, PaimonReaderJob, PaimonReaderTask, PaimonWriterJob, PaimonWriterTask,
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
fn paimon_append_snapshot_tag_overwrite_and_fail_closed() {
    let dir = TempDir::new().expect("tempdir");
    let logger = NoopLogger;

    let write_batch = |mode: &str, rows: Vec<DefaultRecord>| {
        let cfg = Configuration::from_value(json!({
            "paimonConfig": { "warehouse": dir.path().to_string_lossy() },
            "dbName": "analytics",
            "tableName": "orders",
            "writeMode": mode,
            "column": [
                { "name": "id", "type": "long" },
                { "name": "name", "type": "string" }
            ]
        }));
        let mut job = PaimonWriterJob::new(cfg);
        job.init().expect("w init");
        let slice = job.split(1).expect("w split").remove(0);
        let task = PaimonWriterTask::new(slice).expect("w task");
        let mut s = VecStream {
            rows: VecDeque::from(rows),
        };
        task.start_write(&mut s, &logger).expect("write");
    };

    let read_cfg = |extra: serde_json::Value| {
        let mut obj = json!({
            "paimonConfig": { "warehouse": dir.path().to_string_lossy() },
            "dbName": "analytics",
            "tableName": "orders",
            "column": ["id", "name"]
        });
        if let (Some(dst), Some(src)) = (obj.as_object_mut(), extra.as_object()) {
            for (k, v) in src {
                dst.insert(k.clone(), v.clone());
            }
        }
        let mut job = PaimonReaderJob::new(Configuration::from_value(obj));
        job.init().expect("r init");
        let mut em = VecEmitter { rows: Vec::new() };
        for s in job.split(2).expect("r split") {
            let task = PaimonReaderTask::new(s).expect("r task");
            task.start_read(&mut em, &logger).expect("read");
        }
        em.rows
    };

    write_batch("append", vec![make_row(1, "p1")]);
    write_batch("append", vec![make_row(2, "p2")]);

    // Create tag-v1 pointing to snapshot-1
    let tbl_root = dir.path().join("analytics.db").join("orders");
    fs::create_dir_all(tbl_root.join("tag")).expect("tag dir");
    fs::copy(
        tbl_root.join("snapshot").join("snapshot-1"),
        tbl_root.join("tag").join("tag-v1"),
    )
    .expect("copy tag");

    assert_eq!(read_cfg(json!({"snapshotId": 1})).len(), 1);
    assert_eq!(read_cfg(json!({"tagName": "v1"})).len(), 1);
    assert_eq!(read_cfg(json!({})).len(), 2);

    write_batch("overwrite", vec![make_row(55, "p3")]);
    let latest = read_cfg(json!({}));
    assert_eq!(latest.len(), 1);
    assert_eq!(
        latest[0]
            .get_column(0)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(55)
    );

    // Missing table fails closed
    let bad = Configuration::from_value(json!({
        "paimonConfig": { "warehouse": dir.path().to_string_lossy() },
        "dbName": "analytics",
        "tableName": "missing"
    }));
    let err = PaimonReaderJob::new(bad).init().expect_err("missing");
    assert_eq!(err.error_code(), ErrorCode::IoError);
}
