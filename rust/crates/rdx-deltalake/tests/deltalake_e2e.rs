use std::collections::VecDeque;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_deltalake::{
    DeltaLakeReaderJob, DeltaLakeReaderTask, DeltaLakeWriterJob, DeltaLakeWriterTask, NoopLogger,
    RecordEmitter, RecordStream,
};
use rdx_element::{Column, DefaultRecord};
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
fn deltalake_append_timetravel_overwrite_and_fail_closed() {
    let dir = TempDir::new().expect("tempdir");
    let tbl = dir.path().join("delta_tbl");
    let logger = NoopLogger;

    let write_batch = |mode: &str, rows: Vec<DefaultRecord>| {
        let cfg = Configuration::from_value(json!({
            "path": tbl.to_string_lossy(),
            "writeMode": mode,
            "column": [
                { "name": "id", "type": "long" },
                { "name": "name", "type": "string" }
            ]
        }));
        let mut job = DeltaLakeWriterJob::new(cfg);
        job.init().expect("w init");
        let slice = job.split(1).expect("w split").remove(0);
        let task = DeltaLakeWriterTask::new(slice).expect("w task");
        let mut s = VecStream {
            rows: VecDeque::from(rows),
        };
        task.start_write(&mut s, &logger).expect("write");
    };

    let read_ver = |ver: Option<u64>| {
        let mut obj = json!({
            "path": tbl.to_string_lossy(),
            "column": ["id", "name"]
        });
        if let Some(v) = ver {
            obj.as_object_mut()
                .expect("obj")
                .insert("version".to_owned(), json!(v));
        }
        let cfg = Configuration::from_value(obj);
        let mut job = DeltaLakeReaderJob::new(cfg);
        job.init().expect("r init");
        let mut em = VecEmitter { rows: Vec::new() };
        for s in job.split(2).expect("r split") {
            let task = DeltaLakeReaderTask::new(s).expect("r task");
            task.start_read(&mut em, &logger).expect("read");
        }
        em.rows
    };

    // v0: append 1 row
    write_batch("append", vec![make_row(1, "v0")]);
    // v1: append 1 row
    write_batch("append", vec![make_row(2, "v1")]);
    assert_eq!(read_ver(Some(0)).len(), 1);
    assert_eq!(read_ver(None).len(), 2);

    // v2: overwrite with 1 row
    write_batch("overwrite", vec![make_row(99, "v2")]);
    let latest = read_ver(None);
    assert_eq!(latest.len(), 1);
    assert_eq!(
        latest[0]
            .get_column(0)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(99)
    );

    // Missing table fails closed
    let missing = Configuration::from_value(json!({
        "path": dir.path().join("missing").to_string_lossy()
    }));
    let err = DeltaLakeReaderJob::new(missing)
        .init()
        .expect_err("missing");
    assert_eq!(err.error_code(), ErrorCode::IoError);
}
