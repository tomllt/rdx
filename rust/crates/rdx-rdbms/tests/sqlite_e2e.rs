//! End-to-end integration tests for `rdx-rdbms` covering SQLite Writer -> SQLite Reader
//! round-trips, `writeMode`, `preSql`/`postSql`, `where`, `querySql`, `splitPk`,
//! `column: ["*"]`, `TableExpandUtil`, and error paths.

use std::collections::VecDeque;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_rdbms::{
    NoopLogger, RecordEmitter, RecordStream, SqliteReaderJob, SqliteReaderTask, SqliteWriterJob,
    SqliteWriterTask, TableExpandUtil,
};
use rusqlite::Connection;
use serde_json::json;
use tempfile::NamedTempFile;

#[derive(Default)]
struct VecEmitter {
    records: Vec<DefaultRecord>,
    dirty_msgs: Vec<String>,
}

impl RecordEmitter for VecEmitter {
    fn send(&mut self, record: DefaultRecord) -> Result<(), AddaxException> {
        self.records.push(record);
        Ok(())
    }

    fn dirty(&mut self, _record: Option<DefaultRecord>, msg: &str) {
        self.dirty_msgs.push(msg.to_owned());
    }
}

struct VecStream {
    queue: VecDeque<DefaultRecord>,
    dirty: Vec<(DefaultRecord, String)>,
}

impl VecStream {
    fn new(records: Vec<DefaultRecord>) -> Self {
        Self {
            queue: VecDeque::from(records),
            dirty: Vec::new(),
        }
    }
}

impl RecordStream for VecStream {
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException> {
        Ok(self.queue.pop_front())
    }

    fn dirty(&mut self, record: DefaultRecord, msg: &str) {
        self.dirty.push((record, msg.to_owned()));
    }
}

fn make_record(columns: Vec<Column>) -> DefaultRecord {
    let mut rec = DefaultRecord::new();
    for col in columns {
        rec.add_column(col);
    }
    rec
}

fn jdbc_for(file: &NamedTempFile) -> String {
    format!("jdbc:sqlite:{}", file.path().display())
}

fn run_writer(config: Configuration, records: Vec<DefaultRecord>) -> Vec<(DefaultRecord, String)> {
    let logger = NoopLogger;
    let mut job = SqliteWriterJob::new(config);
    job.init(&logger).expect("writer init");
    job.prepare(&logger).expect("writer prepare");
    let slices = job.split(1, &logger).expect("writer split");
    assert_eq!(slices.len(), 1);

    let mut stream = VecStream::new(records);
    let task = SqliteWriterTask::new(slices[0].clone()).expect("writer task new");
    task.prepare(&logger).expect("writer task prepare");
    task.start_write(&mut stream, &logger)
        .expect("writer task start_write");
    task.post(&logger).expect("writer task post");
    job.post(&logger).expect("writer job post");
    stream.dirty
}

fn run_reader(config: Configuration, advice_splits: usize) -> Vec<DefaultRecord> {
    let logger = NoopLogger;
    let mut job = SqliteReaderJob::new(config);
    job.init(&logger).expect("reader init");
    job.prepare(&logger).expect("reader prepare");
    let slices = job.split(advice_splits, &logger).expect("reader split");

    let mut emitter = VecEmitter::default();
    for slice in slices {
        let task = SqliteReaderTask::new(slice).expect("reader task new");
        task.start_read(&mut emitter, &logger)
            .expect("reader task start_read");
    }
    job.post(&logger).expect("reader job post");
    assert!(emitter.dirty_msgs.is_empty());
    emitter.records
}

#[test]
fn round_trip_all_types_with_wildcard_column() {
    let db_file = NamedTempFile::new().expect("create temp sqlite file");
    let conn = Connection::open(db_file.path()).expect("open temp sqlite");
    conn.execute_batch(
        "CREATE TABLE items (
            id INTEGER PRIMARY KEY,
            score REAL,
            name TEXT,
            active BOOLEAN,
            payload BLOB,
            note TEXT
        );",
    )
    .expect("create table");
    drop(conn);

    let input_records = vec![
        make_record(vec![
            Column::from_i64(Some(1)),
            Column::from_f64(Some(98.5)).expect("f64"),
            Column::from_string(Some("你好, Rust 🚀")),
            Column::from_bool(Some(true)),
            Column::from_bytes(Some(vec![0x00, 0xDE, 0xAD, 0xBE, 0xEF])),
            Column::from_string(Some("first row")),
        ]),
        make_record(vec![
            Column::from_i64(Some(2)),
            Column::null_double(),
            Column::from_string(Some("café naïve")),
            Column::from_bool(Some(false)),
            Column::null_bytes(),
            Column::null_string(),
        ]),
    ];

    let writer_conf = Configuration::from_json(
        &json!({
            "connection": [{
                "jdbcUrl": jdbc_for(&db_file),
                "table": ["items"]
            }],
            "column": ["*"],
            "batchSize": 1
        })
        .to_string(),
    )
    .expect("writer conf");
    let dirty = run_writer(writer_conf, input_records);
    assert!(dirty.is_empty(), "expected no dirty rows");

    let reader_conf = Configuration::from_json(
        &json!({
            "connection": [{
                "jdbcUrl": [jdbc_for(&db_file)],
                "table": ["items"]
            }],
            "column": ["*"],
            "fetchSize": 100
        })
        .to_string(),
    )
    .expect("reader conf");
    let rows = run_reader(reader_conf, 1);
    assert_eq!(rows.len(), 2);

    // Row 1 assertions
    assert_eq!(rows[0].column_number(), 6);
    assert_eq!(
        rows[0]
            .get_column(0)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(1)
    );
    let score = rows[0]
        .get_column(1)
        .and_then(|c| c.as_double().ok().flatten())
        .expect("score");
    assert!((score - 98.5).abs() < 1e-9);
    assert_eq!(
        rows[0]
            .get_column(2)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("你好, Rust 🚀")
    );
    assert_eq!(
        rows[0]
            .get_column(3)
            .and_then(|c| c.as_boolean().ok().flatten()),
        Some(true)
    );
    assert_eq!(
        rows[0]
            .get_column(4)
            .and_then(|c| c.as_bytes().ok().flatten())
            .as_deref(),
        Some(&[0x00, 0xDE, 0xAD, 0xBE, 0xEF][..])
    );
    assert_eq!(
        rows[0]
            .get_column(5)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("first row")
    );

    // Row 2 assertions (NULLs + false boolean + UTF-8)
    assert_eq!(
        rows[1]
            .get_column(0)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(2)
    );
    assert!(rows[1].get_column(1).is_some_and(Column::is_null));
    assert_eq!(
        rows[1]
            .get_column(2)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("café naïve")
    );
    assert_eq!(
        rows[1]
            .get_column(3)
            .and_then(|c| c.as_boolean().ok().flatten()),
        Some(false)
    );
    assert!(rows[1].get_column(4).is_some_and(Column::is_null));
    assert!(rows[1].get_column(5).is_some_and(Column::is_null));
}

#[test]
fn write_modes_insert_replace_update_and_dirty_fallback() {
    let db_file = NamedTempFile::new().expect("temp sqlite");
    let conn = Connection::open(db_file.path()).expect("open sqlite");
    conn.execute_batch(
        "CREATE TABLE kv (
            id INTEGER PRIMARY KEY,
            val TEXT NOT NULL
        );",
    )
    .expect("create kv");
    drop(conn);

    // 1) Initial insert
    let insert_conf = Configuration::from_json(
        &json!({
            "connection": [{
                "jdbcUrl": jdbc_for(&db_file),
                "table": ["kv"]
            }],
            "column": ["id", "val"],
            "writeMode": "insert",
            "batchSize": 10
        })
        .to_string(),
    )
    .expect("insert conf");
    let dirty = run_writer(
        insert_conf.clone(),
        vec![
            make_record(vec![
                Column::from_i64(Some(1)),
                Column::from_string(Some("v1")),
            ]),
            make_record(vec![
                Column::from_i64(Some(2)),
                Column::from_string(Some("v2")),
            ]),
        ],
    );
    assert!(dirty.is_empty());

    // 2) Duplicate PK in insert mode triggers row-by-row fallback & dirty collection
    let dirty_dup = run_writer(
        insert_conf,
        vec![
            make_record(vec![
                Column::from_i64(Some(1)),
                Column::from_string(Some("dup_should_fail")),
            ]),
            make_record(vec![
                Column::from_i64(Some(3)),
                Column::from_string(Some("v3_should_succeed")),
            ]),
        ],
    );
    assert_eq!(dirty_dup.len(), 1);
    assert_eq!(
        dirty_dup[0]
            .0
            .get_column(0)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(1)
    );

    // 3) Replace mode overwrites existing row
    let replace_conf = Configuration::from_json(
        &json!({
            "connection": [{
                "jdbcUrl": jdbc_for(&db_file),
                "table": ["kv"]
            }],
            "column": ["id", "val"],
            "writeMode": "replace"
        })
        .to_string(),
    )
    .expect("replace conf");
    let dirty_rep = run_writer(
        replace_conf,
        vec![make_record(vec![
            Column::from_i64(Some(1)),
            Column::from_string(Some("v1_replaced")),
        ])],
    );
    assert!(dirty_rep.is_empty());

    // 4) Update mode (auto-resolved PK -> ON CONFLICT(id) DO UPDATE)
    let update_conf = Configuration::from_json(
        &json!({
            "connection": [{
                "jdbcUrl": jdbc_for(&db_file),
                "table": ["kv"]
            }],
            "column": ["id", "val"],
            "writeMode": "update"
        })
        .to_string(),
    )
    .expect("update conf");
    let dirty_upd = run_writer(
        update_conf,
        vec![
            make_record(vec![
                Column::from_i64(Some(2)),
                Column::from_string(Some("v2_updated")),
            ]),
            make_record(vec![
                Column::from_i64(Some(4)),
                Column::from_string(Some("v4_inserted")),
            ]),
        ],
    );
    assert!(dirty_upd.is_empty());

    // Verify final table state via querySql
    let reader_conf = Configuration::from_json(
        &json!({
            "connection": [{
                "jdbcUrl": jdbc_for(&db_file),
                "querySql": ["SELECT id, val FROM kv ORDER BY id ASC"]
            }]
        })
        .to_string(),
    )
    .expect("reader conf");
    let rows = run_reader(reader_conf, 1);
    let pairs: Vec<(i64, String)> = rows
        .iter()
        .map(|r| {
            (
                r.get_column(0)
                    .and_then(|c| c.as_long().ok().flatten())
                    .expect("id"),
                r.get_column(1)
                    .and_then(|c| c.as_string().ok().flatten())
                    .expect("val"),
            )
        })
        .collect();
    assert_eq!(
        pairs,
        vec![
            (1, "v1_replaced".to_owned()),
            (2, "v2_updated".to_owned()),
            (3, "v3_should_succeed".to_owned()),
            (4, "v4_inserted".to_owned()),
        ]
    );
}

#[test]
fn pre_sql_post_sql_and_where_filter() {
    let db_file = NamedTempFile::new().expect("temp sqlite");
    let conn = Connection::open(db_file.path()).expect("open sqlite");
    conn.execute_batch(
        "CREATE TABLE events (id INTEGER PRIMARY KEY, tag TEXT, synced INTEGER);
         INSERT INTO events VALUES (99, 'stale', 0);
         CREATE TABLE audit_log (msg TEXT);",
    )
    .expect("setup tables");
    drop(conn);

    let writer_conf = Configuration::from_json(
        &json!({
            "connection": [{
                "jdbcUrl": jdbc_for(&db_file),
                "table": ["events"]
            }],
            "column": ["id", "tag", "synced"],
            "preSql": ["DELETE FROM @table"],
            "postSql": ["INSERT INTO audit_log(msg) VALUES ('done:@table')"]
        })
        .to_string(),
    )
    .expect("writer conf");
    let dirty = run_writer(
        writer_conf,
        vec![
            make_record(vec![
                Column::from_i64(Some(1)),
                Column::from_string(Some("keep")),
                Column::from_i64(Some(1)),
            ]),
            make_record(vec![
                Column::from_i64(Some(2)),
                Column::from_string(Some("skip")),
                Column::from_i64(Some(0)),
            ]),
        ],
    );
    assert!(dirty.is_empty());

    // Read only filtered rows using `where`
    let reader_conf = Configuration::from_json(
        &json!({
            "connection": [{
                "jdbcUrl": jdbc_for(&db_file),
                "table": ["events"]
            }],
            "column": ["id", "tag"],
            "where": "synced = 1"
        })
        .to_string(),
    )
    .expect("reader conf");
    let rows = run_reader(reader_conf, 1);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0]
            .get_column(0)
            .and_then(|c| c.as_long().ok().flatten()),
        Some(1)
    );
    assert_eq!(
        rows[0]
            .get_column(1)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("keep")
    );

    // Confirm postSql ran with @table rendered
    let conn = Connection::open(db_file.path()).expect("reopen");
    let msg: String = conn
        .query_row("SELECT msg FROM audit_log", [], |r| r.get(0))
        .expect("audit row");
    assert_eq!(msg, "done:events");
}

#[test]
fn split_pk_multi_split_reads_all_rows_including_nulls_and_or_where() {
    let db_file = NamedTempFile::new().expect("temp sqlite");
    let conn = Connection::open(db_file.path()).expect("open sqlite");
    conn.execute_batch(
        "CREATE TABLE numbers (pk INTEGER, grp TEXT);
         INSERT INTO numbers VALUES
           (1, 'a'), (2, 'b'), (3, 'a'), (4, 'c'), (5, 'b'),
           (6, 'a'), (7, 'b'), (8, 'a'), (9, 'c'), (10, 'b'),
           (NULL, 'a');",
    )
    .expect("populate numbers");
    drop(conn);

    // where contains OR; parentheses must prevent range predicates from leaking across OR
    let reader_conf = Configuration::from_json(
        &json!({
            "connection": [{
                "jdbcUrl": jdbc_for(&db_file),
                "table": ["numbers"]
            }],
            "column": ["pk", "grp"],
            "where": "grp = 'a' OR grp = 'b'",
            "splitPk": "pk"
        })
        .to_string(),
    )
    .expect("reader conf");

    let logger = NoopLogger;
    let mut job = SqliteReaderJob::new(reader_conf);
    job.init(&logger).expect("init");
    job.prepare(&logger).expect("prepare");
    let slices = job.split(4, &logger).expect("split");
    // 4 range slices + 1 IS NULL slice = 5 slices
    assert_eq!(slices.len(), 5);

    let mut emitter = VecEmitter::default();
    for slice in slices {
        let task = SqliteReaderTask::new(slice).expect("task");
        task.start_read(&mut emitter, &logger).expect("read");
    }

    // Total matching rows: 8 non-null (1,2,3,5,6,7,8,10) + 1 NULL = 9 rows, zero duplicates
    assert_eq!(emitter.records.len(), 9);
    let mut pks: Vec<Option<i64>> = emitter
        .records
        .iter()
        .map(|r| r.get_column(0).and_then(|c| c.as_long().ok().flatten()))
        .collect();
    pks.sort_unstable();
    assert_eq!(
        pks,
        vec![
            None,
            Some(1),
            Some(2),
            Some(3),
            Some(5),
            Some(6),
            Some(7),
            Some(8),
            Some(10),
        ]
    );
}

#[test]
fn table_expand_util_and_multi_table_read() {
    assert_eq!(
        TableExpandUtil::expand_table_name("t_[0-3]"),
        vec!["t_0", "t_1", "t_2", "t_3"]
    );
    assert_eq!(
        TableExpandUtil::expand_table_name("t_[00-02]"),
        vec!["t_00", "t_01", "t_02"]
    );

    let db_file = NamedTempFile::new().expect("temp sqlite");
    let conn = Connection::open(db_file.path()).expect("open sqlite");
    conn.execute_batch(
        "CREATE TABLE shard_00 (v INTEGER); INSERT INTO shard_00 VALUES (10);
         CREATE TABLE shard_01 (v INTEGER); INSERT INTO shard_01 VALUES (20);
         CREATE TABLE shard_02 (v INTEGER); INSERT INTO shard_02 VALUES (30);",
    )
    .expect("create shards");
    drop(conn);

    let reader_conf = Configuration::from_json(
        &json!({
            "connection": [{
                "jdbcUrl": jdbc_for(&db_file),
                "table": ["shard_[00-02]"]
            }],
            "column": ["v"]
        })
        .to_string(),
    )
    .expect("reader conf");
    let rows = run_reader(reader_conf, 3);
    let mut vals: Vec<i64> = rows
        .iter()
        .map(|r| {
            r.get_column(0)
                .and_then(|c| c.as_long().ok().flatten())
                .expect("v")
        })
        .collect();
    vals.sort_unstable();
    assert_eq!(vals, vec![10, 20, 30]);
}

#[test]
fn error_paths_cover_config_missing_table_and_invalid_path() {
    let logger = NoopLogger;

    // 1) Missing jdbcUrl
    let missing_url = Configuration::from_json(
        &json!({
            "connection": [{ "table": ["t"] }],
            "column": ["*"]
        })
        .to_string(),
    )
    .expect("conf");
    let mut job = SqliteReaderJob::new(missing_url);
    let err = job.init(&logger).expect_err("expected missing jdbcUrl");
    assert_eq!(err.error_code(), ErrorCode::RequiredValue);

    // 2) Mutually exclusive querySql + table
    let both_conf = Configuration::from_json(
        &json!({
            "connection": [{
                "jdbcUrl": "jdbc:sqlite::memory:",
                "table": ["t"],
                "querySql": ["SELECT 1"]
            }],
            "column": ["*"]
        })
        .to_string(),
    )
    .expect("conf");
    let mut job = SqliteReaderJob::new(both_conf);
    let err = job
        .init(&logger)
        .expect_err("expected mutually exclusive error");
    assert_eq!(err.error_code(), ErrorCode::ConfigError);

    // 3) Non-SQLite JDBC URL
    let bad_scheme = Configuration::from_json(
        &json!({
            "connection": [{
                "jdbcUrl": "jdbc:mysql://localhost:3306/db",
                "table": ["t"]
            }],
            "column": ["*"]
        })
        .to_string(),
    )
    .expect("conf");
    let mut job = SqliteReaderJob::new(bad_scheme);
    let err = job.init(&logger).expect_err("expected bad jdbc url");
    assert_eq!(err.error_code(), ErrorCode::IllegalValue);

    // 4) Non-existent SQLite file fails in prepare()
    let missing_db = Configuration::from_json(
        &json!({
            "connection": [{
                "jdbcUrl": "jdbc:sqlite:/nonexistent_dir_rdx_rdbms_test/does_not_exist.db",
                "table": ["t"]
            }],
            "column": ["*"]
        })
        .to_string(),
    )
    .expect("conf");
    let mut job = SqliteReaderJob::new(missing_db);
    job.init(&logger).expect("init passes");
    let err = job
        .prepare(&logger)
        .expect_err("expected ConnectError for missing file");
    assert_eq!(err.error_code(), ErrorCode::ConnectError);

    // 5) Missing table fails in reader task and writer task
    let db_file = NamedTempFile::new().expect("temp sqlite");
    let _conn = Connection::open(db_file.path()).expect("init empty sqlite file");

    let reader_missing_tbl = Configuration::from_json(
        &json!({
            "connection": [{
                "jdbcUrl": jdbc_for(&db_file),
                "table": ["no_such_table"]
            }],
            "column": ["*"]
        })
        .to_string(),
    )
    .expect("conf");
    let mut rjob = SqliteReaderJob::new(reader_missing_tbl);
    rjob.init(&logger).expect("rjob init");
    rjob.prepare(&logger).expect("rjob prepare");
    let slices = rjob.split(1, &logger).expect("rjob split");
    let rtask = SqliteReaderTask::new(slices[0].clone()).expect("rtask");
    let mut emitter = VecEmitter::default();
    let err = rtask
        .start_read(&mut emitter, &logger)
        .expect_err("expected ExecuteFail for missing source table");
    assert_eq!(err.error_code(), ErrorCode::ExecuteFail);

    let writer_missing_tbl = Configuration::from_json(
        &json!({
            "connection": [{
                "jdbcUrl": jdbc_for(&db_file),
                "table": ["no_such_table"]
            }],
            "column": ["*"]
        })
        .to_string(),
    )
    .expect("conf");
    let mut wjob = SqliteWriterJob::new(writer_missing_tbl);
    wjob.init(&logger).expect("wjob init");
    let wslices = wjob.split(1, &logger).expect("wjob split");
    let wtask = SqliteWriterTask::new(wslices[0].clone()).expect("wtask");
    let mut stream = VecStream::new(Vec::new());
    let err = wtask
        .start_write(&mut stream, &logger)
        .expect_err("expected ExecuteFail for missing target table");
    assert_eq!(err.error_code(), ErrorCode::ExecuteFail);
}
