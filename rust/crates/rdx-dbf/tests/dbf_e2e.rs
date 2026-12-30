use std::collections::VecDeque;
use std::error::Error;
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};

use chrono::NaiveDate;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_dbf::{
    DbfFieldSpec, DbfFieldType, DbfReader, DbfReaderJob, DbfReaderTask, DbfValue, DbfWriter,
    DbfWriterJob, DbfWriterTask,
};
use rdx_element::{Column, DefaultRecord};
use rdx_storage::{NoopLogger, RecordEmitter, RecordStream};
use serde_json::json;
use tempfile::TempDir;

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Default)]
struct VecEmitter {
    records: Vec<DefaultRecord>,
    dirty: Vec<(Option<DefaultRecord>, String)>,
}

impl RecordEmitter for VecEmitter {
    fn send(&mut self, record: DefaultRecord) -> Result<(), AddaxException> {
        self.records.push(record);
        Ok(())
    }

    fn dirty(&mut self, record: Option<DefaultRecord>, msg: &str) {
        self.dirty.push((record, msg.to_owned()));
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

fn write_dbf_with_job(
    cfg: Configuration,
    records: Vec<DefaultRecord>,
) -> Result<std::path::PathBuf, AddaxException> {
    let mut w_job = DbfWriterJob::new(cfg);
    w_job.init(&NoopLogger)?;
    w_job.prepare(&NoopLogger)?;
    let splits = w_job.split(1, &NoopLogger)?;
    let mut w_task = DbfWriterTask::new(splits[0].clone())?;
    w_task.prepare()?;
    let mut stream = VecStream::new(records);
    w_task.start_write(&mut stream, &NoopLogger)?;
    w_task.post(&NoopLogger)?;
    w_job.post(&NoopLogger)?;
    Ok(w_task.output_path().to_path_buf())
}

fn read_dbf_with_job(cfg: Configuration) -> Result<VecEmitter, AddaxException> {
    let mut r_job = DbfReaderJob::new(cfg);
    r_job.init()?;
    r_job.prepare(&NoopLogger)?;
    let splits = r_job.split(1)?;
    let r_task = DbfReaderTask::new(splits[0].clone())?;
    let mut emitter = VecEmitter::default();
    r_task.start_read(&mut emitter, &NoopLogger)?;
    r_job.post(&NoopLogger)?;
    Ok(emitter)
}

#[test]
fn dbf_full_roundtrip_all_types_nulls_wildcard_and_named_columns() -> TestResult {
    let dir = TempDir::new()?;

    let mut r1 = DefaultRecord::new();
    r1.add_column(Column::from_string(Some("Alice 你好")));
    r1.add_column(Column::from_i64(Some(101)));
    r1.add_column(Column::from_i64(Some(-42)));
    r1.add_column(Column::from_f64(Some(123.45))?);
    r1.add_column(Column::from_f64(Some(3.25))?);
    r1.add_column(Column::from_f64(Some(9876.54321))?);
    r1.add_column(Column::from_bool(Some(true)));
    r1.add_column(Column::date_from_naive_date(NaiveDate::from_ymd_opt(
        2026, 12, 30,
    )));

    let mut r2 = DefaultRecord::new();
    r2.add_column(Column::null_string());
    r2.add_column(Column::null_long());
    r2.add_column(Column::from_i64(Some(0)));
    r2.add_column(Column::null_double());
    r2.add_column(Column::null_double());
    r2.add_column(Column::null_double());
    r2.add_column(Column::null_bool());
    r2.add_column(Column::null_date());

    let mut r3 = DefaultRecord::new();
    r3.add_column(Column::from_string(Some("Bob")));
    r3.add_column(Column::from_i64(Some(202)));
    r3.add_column(Column::from_i64(Some(999)));
    r3.add_column(Column::from_f64(Some(-0.50))?);
    r3.add_column(Column::from_f64(Some(0.125))?);
    r3.add_column(Column::from_f64(Some(-12.75))?);
    r3.add_column(Column::from_bool(Some(false)));
    r3.add_column(Column::date_from_naive_date(NaiveDate::from_ymd_opt(
        1999, 1, 15,
    )));

    let writer_cfg = Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "people",
        "encoding": "UTF-8",
        "writeMode": "truncate",
        "column": [
            {"name": "NAME", "type": "char", "length": 32},
            {"name": "ID", "type": "numeric", "length": 10, "scale": 0},
            {"name": "DELTA", "type": "integer"},
            {"name": "AMOUNT", "type": "numeric", "length": 12, "scale": 2},
            {"name": "RATIO", "type": "float", "length": 12, "scale": 3},
            {"name": "PRECISE", "type": "double"},
            {"name": "ACTIVE", "type": "logical"},
            {"name": "BIRTH", "type": "date"}
        ]
    }));

    let dbf_path = write_dbf_with_job(writer_cfg, vec![r1, r2, r3])?;
    assert!(dbf_path.ends_with("people.dbf"));
    assert!(dbf_path.exists());

    // 1. Read back with wildcard ["*"]
    let wild_cfg = Configuration::from_value(json!({
        "path": [dbf_path.to_string_lossy()],
        "encoding": "UTF-8",
        "column": ["*"]
    }));
    let wild_out = read_dbf_with_job(wild_cfg)?;
    assert!(wild_out.dirty.is_empty());
    assert_eq!(wild_out.records.len(), 3);

    // Verify Row 0 (non-nulls across all 7 DBF types)
    let row0 = &wild_out.records[0];
    assert_eq!(
        row0.get_column(0)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("Alice 你好")
    );
    assert_eq!(
        row0.get_column(1).and_then(|c| c.as_long().ok()).flatten(),
        Some(101)
    );
    assert_eq!(
        row0.get_column(2).and_then(|c| c.as_long().ok()).flatten(),
        Some(-42)
    );
    let amt = row0
        .get_column(3)
        .and_then(|c| c.as_double().ok())
        .flatten()
        .unwrap_or(0.0);
    assert!((amt - 123.45).abs() < 1e-6);
    let ratio = row0
        .get_column(4)
        .and_then(|c| c.as_double().ok())
        .flatten()
        .unwrap_or(0.0);
    assert!((ratio - 3.25).abs() < 1e-6);
    let precise = row0
        .get_column(5)
        .and_then(|c| c.as_double().ok())
        .flatten()
        .unwrap_or(0.0);
    assert!((precise - 9876.54321).abs() < 1e-9);
    assert_eq!(
        row0.get_column(6)
            .and_then(|c| c.as_boolean().ok())
            .flatten(),
        Some(true)
    );
    assert_eq!(
        row0.get_column(7).and_then(Column::as_local_date),
        NaiveDate::from_ymd_opt(2026, 12, 30)
    );

    // Verify Row 1 (NULLs)
    let row1 = &wild_out.records[1];
    assert!(row1.get_column(0).is_some_and(Column::is_null));
    assert!(row1.get_column(1).is_some_and(Column::is_null));
    assert!(row1.get_column(3).is_some_and(Column::is_null));
    assert!(row1.get_column(4).is_some_and(Column::is_null));
    assert!(row1.get_column(5).is_some_and(Column::is_null));
    assert!(row1.get_column(6).is_some_and(Column::is_null));
    assert!(row1.get_column(7).is_some_and(Column::is_null));

    // 2. Read back with explicit index + case-insensitive name + constant value
    let proj_cfg = Configuration::from_value(json!({
        "path": dbf_path.to_string_lossy(),
        "encoding": "UTF-8",
        "column": [
            {"name": "name", "type": "string"},
            {"index": 1, "type": "long"},
            {"name": "ACTIVE", "type": "boolean"},
            {"value": "fixed_tag", "type": "string"}
        ]
    }));
    let proj_out = read_dbf_with_job(proj_cfg)?;
    assert_eq!(proj_out.records.len(), 3);
    assert_eq!(
        proj_out.records[2]
            .get_column(0)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("Bob")
    );
    assert_eq!(
        proj_out.records[2]
            .get_column(1)
            .and_then(|c| c.as_long().ok())
            .flatten(),
        Some(202)
    );
    assert_eq!(
        proj_out.records[2]
            .get_column(2)
            .and_then(|c| c.as_boolean().ok())
            .flatten(),
        Some(false)
    );
    assert_eq!(
        proj_out.records[2]
            .get_column(3)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("fixed_tag")
    );

    Ok(())
}

#[test]
fn dbf_gbk_encoding_roundtrip() -> TestResult {
    let dir = TempDir::new()?;

    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_string(Some("广州运通数据")));
    rec.add_column(Column::from_i64(Some(2026)));

    let writer_cfg = Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "gbk_table.dbf",
        "encoding": "GBK",
        "writeMode": "truncate",
        "column": [
            {"name": "CITY", "type": "char", "length": 24},
            {"name": "YEAR", "type": "numeric", "length": 6, "scale": 0}
        ]
    }));

    let dbf_path = write_dbf_with_job(writer_cfg, vec![rec])?;

    let reader_cfg = Configuration::from_value(json!({
        "path": [dbf_path.to_string_lossy()],
        "encoding": "GBK",
        "column": ["*"]
    }));
    let out = read_dbf_with_job(reader_cfg)?;
    assert_eq!(out.records.len(), 1);
    assert_eq!(
        out.records[0]
            .get_column(0)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("广州运通数据")
    );
    assert_eq!(
        out.records[0]
            .get_column(1)
            .and_then(|c| c.as_long().ok())
            .flatten(),
        Some(2026)
    );
    Ok(())
}

#[test]
fn dbf_skips_deleted_records_0x2a_and_routes_dirty_conversions() -> TestResult {
    let dir = TempDir::new()?;
    let dbf_path = dir.path().join("deleted.dbf");

    // Write 3 records using low-level DbfWriter
    let fields = vec![
        DbfFieldSpec::new("TAG", DbfFieldType::Character, 16, 0)?,
        DbfFieldSpec::new("CODE", DbfFieldType::Character, 12, 0)?,
    ];
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&dbf_path)?;
    let mut writer = DbfWriter::new(file, fields, encoding_rs::UTF_8)?;
    writer.write_record(&[
        DbfValue::Character("keep_first".to_owned()),
        DbfValue::Character("100".to_owned()),
    ])?;
    writer.write_record(&[
        DbfValue::Character("delete_me".to_owned()),
        DbfValue::Character("200".to_owned()),
    ])?;
    writer.write_record(&[
        DbfValue::Character("bad_num".to_owned()),
        DbfValue::Character("not_int".to_owned()),
    ])?;
    writer.write_record(&[
        DbfValue::Character("keep_last".to_owned()),
        DbfValue::Character("400".to_owned()),
    ])?;
    assert_eq!(writer.finish()?, 4);

    // Inspect header to locate record #1 (index 1) and mark its deletion flag as 0x2A ('*')
    let (header_len, record_len) = {
        let f = fs::File::open(&dbf_path)?;
        let r = DbfReader::new(f, encoding_rs::UTF_8)?;
        (
            u64::from(r.header().header_len),
            u64::from(r.header().record_len),
        )
    };
    {
        let mut f = OpenOptions::new().read(true).write(true).open(&dbf_path)?;
        f.seek(SeekFrom::Start(header_len + record_len))?;
        f.write_all(&[0x2A])?;
        f.flush()?;
    }

    // Read with CODE cast to long: record #1 is skipped (0x2A), record #2 is dirty ("not_int"),
    // records #0 and #3 succeed.
    let reader_cfg = Configuration::from_value(json!({
        "path": [dbf_path.to_string_lossy()],
        "encoding": "UTF-8",
        "column": [
            {"index": 0, "type": "string"},
            {"index": 1, "type": "long"}
        ]
    }));
    let out = read_dbf_with_job(reader_cfg)?;
    assert_eq!(out.records.len(), 2);
    assert_eq!(out.dirty.len(), 1);
    assert_eq!(
        out.records[0]
            .get_column(0)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("keep_first")
    );
    assert_eq!(
        out.records[1]
            .get_column(0)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("keep_last")
    );
    assert_eq!(
        out.records[1]
            .get_column(1)
            .and_then(|c| c.as_long().ok())
            .flatten(),
        Some(400)
    );
    Ok(())
}

#[test]
fn dbf_writer_write_modes_nonconflict_truncate_and_overwrite() -> TestResult {
    let dir = TempDir::new()?;

    let make_rec = |label: &str| {
        let mut r = DefaultRecord::new();
        r.add_column(Column::from_string(Some(label)));
        r
    };

    let base_col = json!([{"name": "LABEL", "type": "char", "length": 16}]);

    // 1. Initial write with nonConflict succeeds when file does not exist
    let cfg_nc_initial = Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "modes",
        "writeMode": "nonConflict",
        "column": base_col
    }));
    let dbf_path = write_dbf_with_job(cfg_nc_initial, vec![make_rec("v1")])?;
    assert!(dbf_path.exists());

    // 2. Second write with nonConflict must reject with ErrorCode::IllegalValue
    let cfg_nc_again = Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "modes",
        "writeMode": "nonConflict",
        "column": base_col
    }));
    let mut nc_job = DbfWriterJob::new(cfg_nc_again);
    nc_job.init(&NoopLogger)?;
    let nc_err = nc_job.prepare(&NoopLogger);
    assert!(nc_err.is_err());
    if let Err(err) = nc_err {
        assert_eq!(err.error_code(), ErrorCode::IllegalValue);
    }

    // 3. truncate replaces existing file
    let cfg_trunc = Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "modes",
        "writeMode": "truncate",
        "column": base_col
    }));
    let _ = write_dbf_with_job(cfg_trunc, vec![make_rec("v2_trunc")])?;
    let after_trunc = read_dbf_with_job(Configuration::from_value(json!({
        "path": [dbf_path.to_string_lossy()],
        "column": ["*"]
    })))?;
    assert_eq!(after_trunc.records.len(), 1);
    assert_eq!(
        after_trunc.records[0]
            .get_column(0)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("v2_trunc")
    );

    // 4. overwrite replaces existing file
    let cfg_over = Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "modes.dbf",
        "writeMode": "overwrite",
        "column": base_col
    }));
    let _ = write_dbf_with_job(cfg_over, vec![make_rec("v3_over")])?;
    let after_over = read_dbf_with_job(Configuration::from_value(json!({
        "path": [dbf_path.to_string_lossy()],
        "column": ["*"]
    })))?;
    assert_eq!(after_over.records.len(), 1);
    assert_eq!(
        after_over.records[0]
            .get_column(0)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("v3_over")
    );

    Ok(())
}

#[test]
fn dbf_error_paths_corrupt_header_missing_file_and_invalid_write_mode() -> TestResult {
    let dir = TempDir::new()?;

    // 1. Corrupt header (garbage bytes) fails closed with AddaxException (IoError)
    let corrupt_path = dir.path().join("corrupt.dbf");
    fs::write(
        &corrupt_path,
        b"NOT_A_VALID_DBF_HEADER_BYTES_AT_ALL_0123456789",
    )?;
    let corrupt_res = read_dbf_with_job(Configuration::from_value(json!({
        "path": [corrupt_path.to_string_lossy()],
        "column": ["*"]
    })));
    assert!(corrupt_res.is_err());
    if let Err(err) = corrupt_res {
        assert_eq!(err.error_code(), ErrorCode::IoError);
    }

    // 2. Truncated header (< 32 bytes) fails closed with IoError
    let short_path = dir.path().join("short.dbf");
    fs::write(&short_path, [0x03u8; 12])?;
    let short_res = read_dbf_with_job(Configuration::from_value(json!({
        "path": [short_path.to_string_lossy()],
        "column": ["*"]
    })));
    assert!(short_res.is_err());
    if let Err(err) = short_res {
        assert_eq!(err.error_code(), ErrorCode::IoError);
    }

    // 3. Missing file fails closed with AddaxException
    let missing_path = dir.path().join("does_not_exist.dbf");
    let mut missing_job = DbfReaderJob::new(Configuration::from_value(json!({
        "path": [missing_path.to_string_lossy()],
        "column": ["*"]
    })));
    missing_job.init()?;
    let missing_prep = missing_job.prepare(&NoopLogger);
    assert!(missing_prep.is_err());
    if let Err(err) = missing_prep {
        assert_eq!(err.error_code(), ErrorCode::ConfigError);
    }

    // Direct DbfReaderTask on missing file also fails closed
    let missing_task = DbfReaderTask::new(Configuration::from_value(json!({
        "sourceFiles": [missing_path.to_string_lossy()],
        "column": ["*"]
    })))?;
    let mut emitter = VecEmitter::default();
    let missing_read = missing_task.start_read(&mut emitter, &NoopLogger);
    assert!(missing_read.is_err());
    if let Err(err) = missing_read {
        assert_eq!(err.error_code(), ErrorCode::ConfigError);
    }

    // 4. Invalid writeMode fails closed with IllegalValue
    let mut bad_mode_job = DbfWriterJob::new(Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "bad.dbf",
        "writeMode": "append",
        "column": [{"name": "A", "type": "char", "length": 8}]
    })));
    let bad_mode_res = bad_mode_job.init(&NoopLogger);
    assert!(bad_mode_res.is_err());
    if let Err(err) = bad_mode_res {
        assert_eq!(err.error_code(), ErrorCode::IllegalValue);
    }

    Ok(())
}
