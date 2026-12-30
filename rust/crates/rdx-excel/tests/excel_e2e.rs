use std::collections::VecDeque;
use std::error::Error;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_excel::{ExcelReaderJob, ExcelReaderTask, ExcelWriterJob, ExcelWriterTask};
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
}

impl VecStream {
    fn new(records: Vec<DefaultRecord>) -> Self {
        Self {
            queue: VecDeque::from(records),
        }
    }
}

impl RecordStream for VecStream {
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException> {
        Ok(self.queue.pop_front())
    }

    fn dirty(&mut self, _record: DefaultRecord, _msg: &str) {}
}

fn write_workbook(
    cfg: Configuration,
    records: Vec<DefaultRecord>,
) -> Result<String, AddaxException> {
    let mut job = ExcelWriterJob::new(cfg);
    job.init(&NoopLogger)?;
    job.prepare(&NoopLogger)?;
    let splits = job.split(1, &NoopLogger)?;
    let mut task = ExcelWriterTask::new(splits[0].clone())?;
    task.prepare()?;
    let output_path = task.output_path().to_string_lossy().into_owned();
    let mut stream = VecStream::new(records);
    task.start_write(&mut stream, &NoopLogger)?;
    task.post(&NoopLogger)?;
    job.post(&NoopLogger)?;
    Ok(output_path)
}

fn read_workbook(
    cfg: Configuration,
    advice_number: usize,
) -> Result<(Vec<String>, VecEmitter), AddaxException> {
    let mut job = ExcelReaderJob::new(cfg);
    job.init()?;
    job.prepare(&NoopLogger)?;
    let source_files = job.source_files().to_vec();
    let splits = job.split(advice_number)?;
    let mut emitter = VecEmitter::default();
    for slice in splits {
        let task = ExcelReaderTask::new(slice)?;
        task.start_read(&mut emitter, &NoopLogger)?;
    }
    job.post(&NoopLogger)?;
    Ok((source_files, emitter))
}

#[test]
fn roundtrip_typed_columns_header_null_utf8_and_sheets() -> TestResult {
    let dir = TempDir::new()?;

    let mut r1 = DefaultRecord::new();
    r1.add_column(Column::from_i64(Some(101)));
    r1.add_column(Column::from_f64(Some(98.5))?);
    r1.add_column(Column::from_string(Some("你好 🚀 Excel")));
    r1.add_column(Column::from_bool(Some(true)));
    r1.add_column(Column::from_string(Some("ok")));

    let mut r2 = DefaultRecord::new();
    r2.add_column(Column::from_i64(Some(-42)));
    r2.add_column(Column::from_f64(Some(3.125))?);
    r2.add_column(Column::null_string());
    r2.add_column(Column::from_bool(Some(false)));
    r2.add_column(Column::null_string());

    let writer_cfg = Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "report",
        "sheetName": "SalesData",
        "writeMode": "truncate",
        "header": ["id", "score", "name", "active", "note"],
        "nullFormat": "\\N"
    }));

    let output_path = write_workbook(writer_cfg, vec![r1, r2])?;
    assert!(output_path.ends_with("report.xlsx"));

    // Read by sheet name with typed columns and a constant column
    let reader_by_name = Configuration::from_value(json!({
        "path": output_path,
        "sheet": "SalesData",
        "skipHeader": true,
        "nullFormat": "\\N",
        "column": [
            {"index": 0, "type": "long"},
            {"index": 1, "type": "double"},
            {"index": 2, "type": "string"},
            {"index": 3, "type": "boolean"},
            {"index": 4, "type": "string"},
            {"value": "src_excel", "type": "string"}
        ]
    }));

    let (files, emitter) = read_workbook(reader_by_name, 1)?;
    assert_eq!(files.len(), 1);
    assert!(emitter.dirty.is_empty());
    assert_eq!(emitter.records.len(), 2);

    let first = &emitter.records[0];
    assert_eq!(
        first.get_column(0).and_then(|c| c.as_long().ok()).flatten(),
        Some(101)
    );
    assert_eq!(
        first
            .get_column(1)
            .and_then(|c| c.as_double().ok())
            .flatten(),
        Some(98.5)
    );
    assert_eq!(
        first
            .get_column(2)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("你好 🚀 Excel")
    );
    assert_eq!(
        first
            .get_column(3)
            .and_then(|c| c.as_boolean().ok())
            .flatten(),
        Some(true)
    );
    assert_eq!(
        first
            .get_column(4)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("ok")
    );
    assert_eq!(
        first
            .get_column(5)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("src_excel")
    );

    let second = &emitter.records[1];
    assert_eq!(
        second
            .get_column(0)
            .and_then(|c| c.as_long().ok())
            .flatten(),
        Some(-42)
    );
    assert_eq!(
        second
            .get_column(1)
            .and_then(|c| c.as_double().ok())
            .flatten(),
        Some(3.125)
    );
    assert!(second.get_column(2).is_some_and(Column::is_null));
    assert_eq!(
        second
            .get_column(3)
            .and_then(|c| c.as_boolean().ok())
            .flatten(),
        Some(false)
    );
    assert!(second.get_column(4).is_some_and(Column::is_null));
    assert_eq!(
        second
            .get_column(5)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("src_excel")
    );

    // Read the same workbook by 0-based numeric sheet index
    let reader_by_idx = Configuration::from_value(json!({
        "path": [output_path],
        "sheet": 0,
        "skipHeader": true,
        "nullFormat": "\\N",
        "column": [
            {"index": 0, "type": "long"},
            {"index": 2, "type": "string"}
        ]
    }));

    let (_, idx_emitter) = read_workbook(reader_by_idx, 1)?;
    assert_eq!(idx_emitter.records.len(), 2);
    assert_eq!(
        idx_emitter.records[0]
            .get_column(1)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("你好 🚀 Excel")
    );
    Ok(())
}

#[test]
fn roundtrip_wildcard_columns_and_glob_discovery() -> TestResult {
    let dir = TempDir::new()?;

    let mut row_a = DefaultRecord::new();
    row_a.add_column(Column::from_i64(Some(1)));
    row_a.add_column(Column::from_string(Some("alpha")));
    row_a.add_column(Column::null_string());

    let mut row_b = DefaultRecord::new();
    row_b.add_column(Column::from_i64(Some(2)));
    row_b.add_column(Column::from_string(Some("beta")));
    row_b.add_column(Column::from_bool(Some(true)));

    let cfg1 = Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "part_1.xlsx",
        "writeMode": "truncate",
        "header": ["id", "label", "extra"]
    }));
    let cfg2 = Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "part_2.xlsx",
        "writeMode": "truncate",
        "header": ["id", "label", "extra"]
    }));

    let _ = write_workbook(cfg1, vec![row_a])?;
    let _ = write_workbook(cfg2, vec![row_b])?;

    let glob_pattern = format!("{}/part_*.xlsx", dir.path().display());
    let reader_cfg = Configuration::from_value(json!({
        "path": [glob_pattern],
        "skipHeader": true,
        "column": ["*"]
    }));

    let (files, emitter) = read_workbook(reader_cfg, 2)?;
    assert_eq!(files.len(), 2);
    assert!(emitter.dirty.is_empty());
    assert_eq!(emitter.records.len(), 2);

    assert_eq!(
        emitter.records[0]
            .get_column(1)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("alpha")
    );
    assert!(
        emitter.records[0]
            .get_column(2)
            .is_some_and(Column::is_null)
    );
    assert_eq!(
        emitter.records[1]
            .get_column(1)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("beta")
    );
    assert_eq!(
        emitter.records[1]
            .get_column(2)
            .and_then(|c| c.as_boolean().ok())
            .flatten(),
        Some(true)
    );
    Ok(())
}

#[test]
fn dirty_row_conversion_error_routed_without_aborting() -> TestResult {
    let dir = TempDir::new()?;

    let mut good1 = DefaultRecord::new();
    good1.add_column(Column::from_i64(Some(10)));
    good1.add_column(Column::from_string(Some("ok1")));

    let mut bad = DefaultRecord::new();
    bad.add_column(Column::from_string(Some("not_an_int")));
    bad.add_column(Column::from_string(Some("bad_row")));

    let mut good2 = DefaultRecord::new();
    good2.add_column(Column::from_i64(Some(20)));
    good2.add_column(Column::from_string(Some("ok2")));

    let writer_cfg = Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "dirty_test.xlsx",
        "writeMode": "truncate"
    }));
    let output_path = write_workbook(writer_cfg, vec![good1, bad, good2])?;

    let reader_cfg = Configuration::from_value(json!({
        "path": [output_path],
        "column": [
            {"index": 0, "type": "long"},
            {"index": 1, "type": "string"}
        ]
    }));

    let (_, emitter) = read_workbook(reader_cfg, 1)?;
    assert_eq!(emitter.records.len(), 2);
    assert_eq!(emitter.dirty.len(), 1);
    assert_eq!(
        emitter.records[0]
            .get_column(0)
            .and_then(|c| c.as_long().ok())
            .flatten(),
        Some(10)
    );
    assert_eq!(
        emitter.records[1]
            .get_column(0)
            .and_then(|c| c.as_long().ok())
            .flatten(),
        Some(20)
    );
    Ok(())
}

#[test]
fn write_modes_non_conflict_truncate_and_overwrite() -> TestResult {
    let dir = TempDir::new()?;

    let mut r_initial = DefaultRecord::new();
    r_initial.add_column(Column::from_string(Some("v1")));

    let init_cfg = Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "modes.xlsx",
        "writeMode": "nonConflict"
    }));
    let path = write_workbook(init_cfg, vec![r_initial])?;

    // nonConflict must reject existing file with IllegalValue
    let nc_cfg = Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "modes.xlsx",
        "writeMode": "nonConflict"
    }));
    let mut nc_job = ExcelWriterJob::new(nc_cfg);
    nc_job.init(&NoopLogger)?;
    let nc_err = nc_job.prepare(&NoopLogger);
    assert!(nc_err.is_err());
    if let Err(err) = nc_err {
        assert_eq!(err.error_code(), ErrorCode::IllegalValue);
    }

    // truncate replaces existing file
    let mut r_trunc = DefaultRecord::new();
    r_trunc.add_column(Column::from_string(Some("v2_truncated")));
    let trunc_cfg = Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "modes.xlsx",
        "writeMode": "truncate"
    }));
    let _ = write_workbook(trunc_cfg, vec![r_trunc])?;

    let read_after_trunc = Configuration::from_value(json!({
        "path": [path.clone()],
        "column": [{"index": 0, "type": "string"}]
    }));
    let (_, emitter_trunc) = read_workbook(read_after_trunc, 1)?;
    assert_eq!(emitter_trunc.records.len(), 1);
    assert_eq!(
        emitter_trunc.records[0]
            .get_column(0)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("v2_truncated")
    );

    // overwrite replaces existing file
    let mut r_over = DefaultRecord::new();
    r_over.add_column(Column::from_string(Some("v3_overwritten")));
    let over_cfg = Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "modes.xlsx",
        "writeMode": "overwrite"
    }));
    let _ = write_workbook(over_cfg, vec![r_over])?;

    let read_after_over = Configuration::from_value(json!({
        "path": [path],
        "column": [{"index": 0, "type": "string"}]
    }));
    let (_, emitter_over) = read_workbook(read_after_over, 1)?;
    assert_eq!(emitter_over.records.len(), 1);
    assert_eq!(
        emitter_over.records[0]
            .get_column(0)
            .and_then(|c| c.as_string().ok())
            .flatten()
            .as_deref(),
        Some("v3_overwritten")
    );
    Ok(())
}

#[test]
fn error_paths_missing_file_missing_sheet_and_invalid_write_mode() -> TestResult {
    let dir = TempDir::new()?;

    // 1. Missing file in reader job prepare()
    let missing_path = dir.path().join("does_not_exist.xlsx");
    let missing_job_cfg = Configuration::from_value(json!({
        "path": [missing_path.to_string_lossy()],
        "column": ["*"]
    }));
    let mut missing_job = ExcelReaderJob::new(missing_job_cfg);
    missing_job.init()?;
    let prep_err = missing_job.prepare(&NoopLogger);
    assert!(prep_err.is_err());
    if let Err(err) = prep_err {
        assert_eq!(err.error_code(), ErrorCode::ConfigError);
    }

    // 2. Missing file passed directly to reader task
    let missing_task_cfg = Configuration::from_value(json!({
        "sourceFiles": [missing_path.to_string_lossy()],
        "column": ["*"]
    }));
    let missing_task = ExcelReaderTask::new(missing_task_cfg)?;
    let mut emitter = VecEmitter::default();
    let task_err = missing_task.start_read(&mut emitter, &NoopLogger);
    assert!(task_err.is_err());
    if let Err(err) = task_err {
        assert_eq!(err.error_code(), ErrorCode::ConfigError);
    }

    // 3. Missing sheet name and out-of-range sheet index
    let mut sample = DefaultRecord::new();
    sample.add_column(Column::from_i64(Some(1)));
    let valid_path = write_workbook(
        Configuration::from_value(json!({
            "path": dir.path().to_string_lossy(),
            "fileName": "sheets.xlsx",
            "sheetName": "ActualSheet",
            "writeMode": "truncate"
        })),
        vec![sample],
    )?;

    let bad_sheet_name_cfg = Configuration::from_value(json!({
        "path": [valid_path.clone()],
        "sheet": "MissingSheet",
        "column": ["*"]
    }));
    let bad_name_err = read_workbook(bad_sheet_name_cfg, 1);
    assert!(bad_name_err.is_err());
    if let Err(err) = bad_name_err {
        assert_eq!(err.error_code(), ErrorCode::ConfigError);
    }

    let bad_sheet_idx_cfg = Configuration::from_value(json!({
        "path": [valid_path],
        "sheet": 9,
        "column": ["*"]
    }));
    let bad_idx_err = read_workbook(bad_sheet_idx_cfg, 1);
    assert!(bad_idx_err.is_err());
    if let Err(err) = bad_idx_err {
        assert_eq!(err.error_code(), ErrorCode::ConfigError);
    }

    // 4. Invalid writeMode rejected with IllegalValue
    let bad_mode_cfg = Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "bad_mode.xlsx",
        "writeMode": "append_not_supported"
    }));
    let mut bad_mode_job = ExcelWriterJob::new(bad_mode_cfg);
    let mode_err = bad_mode_job.init(&NoopLogger);
    assert!(mode_err.is_err());
    if let Err(err) = mode_err {
        assert_eq!(err.error_code(), ErrorCode::IllegalValue);
    }

    // 5. Legacy .xls extension rejected with NotSupportType
    let xls_cfg = Configuration::from_value(json!({
        "path": dir.path().to_string_lossy(),
        "fileName": "legacy.xls",
        "writeMode": "truncate"
    }));
    let mut xls_job = ExcelWriterJob::new(xls_cfg);
    let xls_err = xls_job.init(&NoopLogger);
    assert!(xls_err.is_err());
    if let Err(err) = xls_err {
        assert_eq!(err.error_code(), ErrorCode::NotSupportType);
    }

    Ok(())
}
