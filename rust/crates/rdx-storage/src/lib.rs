#![forbid(unsafe_code)]
//! Pure-Rust port of Addax's `addax-storage` shared layer and local file plugins:
//! `txtfilereader`, `txtfilewriter`, and `jsonfilereader`.

pub mod file_helper;
pub mod jsonfile_reader;
pub mod reader_util;
pub mod traits;
pub mod txtfile_reader;
pub mod txtfile_writer;
pub mod writer_util;

pub use file_helper::FileHelper;
pub use jsonfile_reader::{JsonFileReaderJob, JsonFileReaderTask, JsonPathExpr};
pub use reader_util::StorageReaderUtil;
pub use traits::{NoopLogger, RecordEmitter, RecordStream, StorageLogger, split_configs};
pub use txtfile_reader::{TxtFileReaderJob, TxtFileReaderTask};
pub use txtfile_writer::{TxtFileWriterJob, TxtFileWriterTask};
pub use writer_util::StorageWriterUtil;

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::VecDeque;
    use std::error::Error;
    use std::fs;
    use std::path::Path;

    use rdx_config::Configuration;
    use rdx_core_types::{AddaxException, ErrorCode};
    use rdx_element::{Column, DefaultRecord};
    use serde_json::json;
    use tempfile::TempDir;

    use crate::{
        FileHelper, JsonFileReaderJob, JsonFileReaderTask, JsonPathExpr, NoopLogger, RecordEmitter,
        RecordStream, StorageLogger, StorageWriterUtil, TxtFileReaderJob, TxtFileReaderTask,
        TxtFileWriterJob, TxtFileWriterTask, split_configs,
    };

    type TestResult = Result<(), Box<dyn Error>>;

    #[derive(Default)]
    struct RecordingLogger {
        entries: RefCell<Vec<(&'static str, String, String)>>,
    }

    impl RecordingLogger {
        fn has(&self, level: &str, logger: &str, msg: &str) -> bool {
            self.entries
                .borrow()
                .iter()
                .any(|(lv, lg, m)| *lv == level && lg == logger && m == msg)
        }

        fn has_contains(&self, level: &str, logger: &str, needle: &str) -> bool {
            self.entries
                .borrow()
                .iter()
                .any(|(lv, lg, m)| *lv == level && lg == logger && m.contains(needle))
        }
    }

    impl StorageLogger for RecordingLogger {
        fn info(&self, logger: &str, msg: &str) {
            self.entries
                .borrow_mut()
                .push(("INFO", logger.to_owned(), msg.to_owned()));
        }

        fn warn(&self, logger: &str, msg: &str) {
            self.entries
                .borrow_mut()
                .push(("WARN", logger.to_owned(), msg.to_owned()));
        }

        fn error(&self, logger: &str, msg: &str) {
            self.entries
                .borrow_mut()
                .push(("ERROR", logger.to_owned(), msg.to_owned()));
        }
    }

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

    fn record_to_strings(record: &DefaultRecord) -> Result<Vec<Option<String>>, Box<dyn Error>> {
        let mut out = Vec::with_capacity(record.column_number());
        for i in 0..record.column_number() {
            match record.get_column(i) {
                Some(col) => out.push(col.as_string()?),
                None => out.push(None),
            }
        }
        Ok(out)
    }

    fn make_sample_records() -> Vec<DefaultRecord> {
        let mut r1 = DefaultRecord::new();
        r1.add_column(Column::from_i64(Some(1)));
        r1.add_column(Column::from_string(Some("alpha,beta")));
        r1.add_column(Column::from_bool(Some(true)));

        let mut r2 = DefaultRecord::new();
        r2.add_column(Column::from_i64(Some(2)));
        r2.add_column(Column::null_string());
        r2.add_column(Column::from_bool(Some(false)));

        vec![r1, r2]
    }

    #[test]
    fn split_configs_clones_independently() -> TestResult {
        let base = Configuration::from_json(r#"{"a": 1}"#)?;
        let slices = split_configs(&base, 3);
        assert_eq!(slices.len(), 3);
        assert_eq!(slices[0].get_int("a")?, Some(1));
        assert_eq!(slices[2].get_int("a")?, Some(1));
        Ok(())
    }

    #[test]
    fn file_helper_discovers_exact_dir_glob_and_exclude_with_exact_log() -> TestResult {
        let dir = TempDir::new()?;
        let sub = dir.path().join("nested");
        fs::create_dir_all(&sub)?;

        let f1 = dir.path().join("a.csv");
        let f2 = dir.path().join("skip.tmp");
        let f3 = sub.join("b.csv");
        fs::write(&f1, "1\n")?;
        fs::write(&f2, "2\n")?;
        fs::write(&f3, "3\n")?;

        let logger = RecordingLogger::default();
        let glob_pat = format!("{}/**/*.csv", dir.path().display());
        let found = FileHelper::build_source_targets(
            &[dir.path().to_string_lossy().into_owned(), glob_pat],
            Some("*.tmp"),
            &logger,
        );
        assert_eq!(found.len(), 2);
        assert!(found[0].ends_with("a.csv"));
        assert!(found[1].ends_with("b.csv"));
        assert!(logger.has("INFO", "FileHelper", "Total source files to process: 2"));
        Ok(())
    }

    #[test]
    fn txtfile_reader_csv_quoting_unicode_null_skip_header_and_trailing_empty() -> TestResult {
        let dir = TempDir::new()?;
        let csv_path = dir.path().join("sample.csv");
        let content = concat!(
            "# comment line\n",
            "id,flag,score,note\n",
            "1,true,12.5,\"hello, \"\"世界\"\"\"\n",
            "2,false,3.14,\\N\n",
            "3,true,0.0,\n"
        );
        fs::write(&csv_path, content)?;

        let cfg = Configuration::from_json(
            &json!({
                "path": [csv_path.to_string_lossy()],
                "fieldDelimiter": ",",
                "skipHeader": true,
                "nullFormat": "\\N",
                "commentPrefix": "#",
                "column": [
                    {"index": 0, "type": "long"},
                    {"index": 1, "type": "boolean"},
                    {"index": 2, "type": "double"},
                    {"index": 3, "type": "string"}
                ]
            })
            .to_string(),
        )?;

        let logger = RecordingLogger::default();
        let mut job = TxtFileReaderJob::new(cfg);
        job.init()?;
        job.prepare(&logger)?;
        assert!(logger.has(
            "INFO",
            "TxtFileReader$Job",
            "The number of files to read is: [1]"
        ));

        let splits = job.split(1)?;
        assert_eq!(splits.len(), 1);

        let task = TxtFileReaderTask::new(splits[0].clone())?;
        let mut emitter = VecEmitter::default();
        task.start_read(&mut emitter, &logger)?;

        assert!(emitter.dirty.is_empty());
        assert_eq!(emitter.records.len(), 3);
        assert_eq!(
            record_to_strings(&emitter.records[0])?,
            vec![
                Some("1".to_owned()),
                Some("true".to_owned()),
                Some("12.5".to_owned()),
                Some("hello, \"世界\"".to_owned()),
            ]
        );
        assert_eq!(
            record_to_strings(&emitter.records[1])?,
            vec![
                Some("2".to_owned()),
                Some("false".to_owned()),
                Some("3.14".to_owned()),
                None,
            ]
        );
        // Ground-truth txtfile-to-stream-csv.stdout: `3,true,0.0,` -> `3\ttrue\t0.0\t`
        assert_eq!(
            record_to_strings(&emitter.records[2])?,
            vec![
                Some("3".to_owned()),
                Some("true".to_owned()),
                Some("0.0".to_owned()),
                Some(String::new()),
            ]
        );
        assert!(logger.has_contains("INFO", "TxtFileReader$Task", "Reading file "));
        Ok(())
    }

    #[test]
    fn txtfile_reader_wildcard_and_named_header_columns() -> TestResult {
        let dir = TempDir::new()?;
        let csv_path = dir.path().join("named.csv");
        fs::write(&csv_path, "id,name\n10,Alice\n20,Bob\n")?;

        // Wildcard ["*"] mode
        let wild_cfg = Configuration::from_json(
            &json!({
                "path": csv_path.to_string_lossy(),
                "skipHeader": true,
                "column": ["*"]
            })
            .to_string(),
        )?;
        let mut wild_job = TxtFileReaderJob::new(wild_cfg);
        wild_job.init()?;
        wild_job.prepare(&NoopLogger)?;
        let wild_splits = wild_job.split(1)?;
        let wild_task = TxtFileReaderTask::new(wild_splits[0].clone())?;
        let mut wild_emitter = VecEmitter::default();
        wild_task.start_read(&mut wild_emitter, &NoopLogger)?;
        assert_eq!(wild_emitter.records.len(), 2);
        assert_eq!(
            record_to_strings(&wild_emitter.records[0])?,
            vec![Some("10".to_owned()), Some("Alice".to_owned())]
        );

        // Header-named + constant column mode
        let named_cfg = Configuration::from_json(
            &json!({
                "path": [csv_path.to_string_lossy()],
                "skipHeader": true,
                "column": [
                    {"name": "NAME", "type": "string"},
                    {"name": "id", "type": "long"},
                    {"value": "fixed", "type": "string"}
                ]
            })
            .to_string(),
        )?;
        let mut named_job = TxtFileReaderJob::new(named_cfg);
        named_job.init()?;
        named_job.prepare(&NoopLogger)?;
        let named_splits = named_job.split(1)?;
        let named_task = TxtFileReaderTask::new(named_splits[0].clone())?;
        let mut named_emitter = VecEmitter::default();
        named_task.start_read(&mut named_emitter, &NoopLogger)?;
        assert_eq!(named_emitter.records.len(), 2);
        assert_eq!(
            record_to_strings(&named_emitter.records[1])?,
            vec![
                Some("Bob".to_owned()),
                Some("20".to_owned()),
                Some("fixed".to_owned()),
            ]
        );
        Ok(())
    }

    #[test]
    fn txtfile_reader_dirty_row_emits_dirty_without_aborting() -> TestResult {
        let dir = TempDir::new()?;
        let csv_path = dir.path().join("dirty.csv");
        fs::write(&csv_path, "1,1.5\nnot_a_long,2.5\n3,not_a_double\n4,4.5\n")?;

        let cfg = Configuration::from_json(
            &json!({
                "path": [csv_path.to_string_lossy()],
                "column": [
                    {"index": 0, "type": "long"},
                    {"index": 1, "type": "double"}
                ]
            })
            .to_string(),
        )?;

        let logger = RecordingLogger::default();
        let mut job = TxtFileReaderJob::new(cfg);
        job.init()?;
        job.prepare(&logger)?;
        let splits = job.split(1)?;
        let task = TxtFileReaderTask::new(splits[0].clone())?;
        let mut emitter = VecEmitter::default();
        task.start_read(&mut emitter, &logger)?;

        assert_eq!(emitter.records.len(), 2);
        assert_eq!(emitter.dirty.len(), 2);
        assert!(logger.has(
            "ERROR",
            "StorageReaderUtil",
            "Cast value [not_a_long] to type [LONG] failure"
        ));
        assert!(logger.has(
            "ERROR",
            "StorageReaderUtil",
            "Cast value [not_a_double] to type [DOUBLE] failure"
        ));
        Ok(())
    }

    #[test]
    fn txtfile_writer_single_slice_wave0_txt_and_logs() -> TestResult {
        let dir = TempDir::new()?;
        let out_dir = dir.path().join("out");

        let cfg = Configuration::from_json(
            &json!({
                "path": out_dir.to_string_lossy(),
                "fileName": "wave0",
                "writeMode": "truncate",
                "fieldDelimiter": ",",
                "nullFormat": "\\N",
                "header": ["id", "name", "active"]
            })
            .to_string(),
        )?;

        let logger = RecordingLogger::default();
        let mut job = TxtFileWriterJob::new(cfg);
        job.init(&logger)?;
        job.prepare(&logger)?;
        let splits = job.split(1, &logger)?;
        assert_eq!(splits.len(), 1);

        let mut task = TxtFileWriterTask::new(splits[0].clone())?;
        task.prepare()?;
        let output_path = task.output_path()?;
        assert!(output_path.ends_with("wave0.txt"));

        let mut stream = VecStream::new(make_sample_records());
        task.start_write(&mut stream, &logger)?;

        let written = fs::read_to_string(&output_path)?;
        assert_eq!(
            written,
            "id,name,active\n1,\"alpha,beta\",true\n2,\\N,false\n"
        );

        assert!(logger.has(
            "INFO",
            "StorageWriterUtil",
            "Begin to split writer configuration for 1 instances"
        ));
        assert!(logger.has(
            "INFO",
            "TxtFileWriter$Job",
            &format!(
                "You specify [truncate] as writeMode, begin to clean history files starts with [wave0] under this path [{}].",
                out_dir.display()
            )
        ));
        assert!(logger.has("INFO", "TxtFileWriter$Task", "begin do write..."));
        assert!(logger.has(
            "INFO",
            "TxtFileWriter$Task",
            &format!("write to file : [{output_path}]")
        ));
        assert!(logger.has("INFO", "TxtFileWriter$Task", "end do write"));
        Ok(())
    }

    #[test]
    fn txtfile_writer_all_four_write_modes() -> TestResult {
        let dir = TempDir::new()?;
        let out_dir = dir.path().join("modes");
        fs::create_dir_all(&out_dir)?;

        let existing = out_dir.join("data.txt");
        let unrelated = out_dir.join("keep.txt");
        fs::write(&existing, "old\n")?;
        fs::write(&unrelated, "keep\n")?;

        // 1. nonConflict must reject when prefix exists
        let nc_cfg = Configuration::from_json(
            &json!({
                "path": out_dir.to_string_lossy(),
                "fileName": "data",
                "writeMode": "nonConflict"
            })
            .to_string(),
        )?;
        let mut nc_job = TxtFileWriterJob::new(nc_cfg);
        nc_job.init(&NoopLogger)?;
        let nc_err = nc_job.prepare(&NoopLogger);
        assert!(nc_err.is_err());
        if let Err(err) = nc_err {
            assert_eq!(err.error_code(), ErrorCode::IllegalValue);
        }

        // 2. append preserves existing content and appends new rows
        let app_cfg = Configuration::from_json(
            &json!({
                "path": out_dir.to_string_lossy(),
                "fileName": "data",
                "writeMode": "append",
                "fieldDelimiter": ","
            })
            .to_string(),
        )?;
        let mut app_job = TxtFileWriterJob::new(app_cfg);
        app_job.init(&NoopLogger)?;
        app_job.prepare(&NoopLogger)?;
        let app_splits = app_job.split(1, &NoopLogger)?;
        let mut app_task = TxtFileWriterTask::new(app_splits[0].clone())?;
        app_task.prepare()?;
        let mut rec = DefaultRecord::new();
        rec.add_column(Column::from_string(Some("new_row")));
        let mut stream = VecStream::new(vec![rec]);
        app_task.start_write(&mut stream, &NoopLogger)?;
        assert_eq!(fs::read_to_string(&existing)?, "old\nnew_row\n");

        // 3. overwrite cleans prefix files and writes fresh
        let ov_cfg = Configuration::from_json(
            &json!({
                "path": out_dir.to_string_lossy(),
                "fileName": "data",
                "writeMode": "overwrite"
            })
            .to_string(),
        )?;
        let mut ov_job = TxtFileWriterJob::new(ov_cfg);
        ov_job.init(&NoopLogger)?;
        ov_job.prepare(&NoopLogger)?;
        assert!(!existing.exists());
        assert!(unrelated.exists());

        // 4. truncate cleans prefix files and writes fresh
        fs::write(&existing, "stale\n")?;
        let tr_cfg = Configuration::from_json(
            &json!({
                "path": out_dir.to_string_lossy(),
                "fileName": "data",
                "writeMode": "truncate"
            })
            .to_string(),
        )?;
        let mut tr_job = TxtFileWriterJob::new(tr_cfg);
        tr_job.init(&NoopLogger)?;
        tr_job.prepare(&NoopLogger)?;
        assert!(!existing.exists());
        assert!(unrelated.exists());
        Ok(())
    }

    #[test]
    fn txtfile_writer_compression_roundtrip_and_errors() -> TestResult {
        let dir = TempDir::new()?;

        for codec in ["gz", "bzip2", "xz", "zstd", "snappy-framed", "zip"] {
            let sub = dir.path().join(codec);
            let cfg = Configuration::from_json(
                &json!({
                    "path": sub.to_string_lossy(),
                    "fileName": "part",
                    "writeMode": "truncate",
                    "fileFormat": "csv",
                    "compress": codec,
                    "fieldDelimiter": ","
                })
                .to_string(),
            )?;

            let mut w_job = TxtFileWriterJob::new(cfg);
            w_job.init(&NoopLogger)?;
            w_job.prepare(&NoopLogger)?;
            let w_splits = w_job.split(1, &NoopLogger)?;
            let mut w_task = TxtFileWriterTask::new(w_splits[0].clone())?;
            w_task.prepare()?;
            let out_file = w_task.output_path()?;
            let mut stream = VecStream::new(make_sample_records());
            w_task.start_write(&mut stream, &NoopLogger)?;
            assert!(Path::new(&out_file).exists());

            // Read back with auto-detected compression
            let r_cfg = Configuration::from_json(
                &json!({
                    "path": [out_file],
                    "fieldDelimiter": ",",
                    "column": [
                        {"index": 0, "type": "long"},
                        {"index": 1, "type": "string"},
                        {"index": 2, "type": "boolean"}
                    ]
                })
                .to_string(),
            )?;
            let mut r_job = TxtFileReaderJob::new(r_cfg);
            r_job.init()?;
            r_job.prepare(&NoopLogger)?;
            let r_splits = r_job.split(1)?;
            let r_task = TxtFileReaderTask::new(r_splits[0].clone())?;
            let mut emitter = VecEmitter::default();
            r_task.start_read(&mut emitter, &NoopLogger)?;
            assert_eq!(emitter.records.len(), 2);
            assert_eq!(
                record_to_strings(&emitter.records[0])?,
                vec![
                    Some("1".to_owned()),
                    Some("alpha,beta".to_owned()),
                    Some("true".to_owned()),
                ]
            );
        }

        // Appending to existing compressed file must fail with ConfigError
        let gz_dir = dir.path().join("gz");
        let app_gz_cfg = Configuration::from_json(
            &json!({
                "path": gz_dir.to_string_lossy(),
                "fileName": "part",
                "writeMode": "append",
                "fileFormat": "csv",
                "compress": "gz"
            })
            .to_string(),
        )?;
        let mut app_gz_job = TxtFileWriterJob::new(app_gz_cfg);
        app_gz_job.init(&NoopLogger)?;
        app_gz_job.prepare(&NoopLogger)?;
        let app_gz_splits = app_gz_job.split(1, &NoopLogger)?;
        let mut app_gz_task = TxtFileWriterTask::new(app_gz_splits[0].clone())?;
        app_gz_task.prepare()?;
        let mut stream = VecStream::new(make_sample_records());
        let app_err = app_gz_task.start_write(&mut stream, &NoopLogger);
        assert!(app_err.is_err());
        if let Err(err) = app_err {
            assert_eq!(err.error_code(), ErrorCode::ConfigError);
        }

        // lzo / lzop must return ConfigError
        for gpl_codec in ["lzo", "lzop"] {
            let mut lzo_cfg = Configuration::from_json(
                &json!({
                    "compress": gpl_codec
                })
                .to_string(),
            )?;
            let err = StorageWriterUtil::validate_compression(&mut lzo_cfg);
            assert!(err.is_err());
            if let Err(e) = err {
                assert_eq!(e.error_code(), ErrorCode::ConfigError);
            }
        }
        Ok(())
    }

    #[test]
    fn txtfile_writer_multi_slice_and_sql_format() -> TestResult {
        let dir = TempDir::new()?;
        let cfg = Configuration::from_json(
            &json!({
                "path": dir.path().to_string_lossy(),
                "fileName": "dump.sql",
                "writeMode": "truncate",
                "fileFormat": "sql",
                "table": "users",
                "column": ["id", "name", "active"],
                "extendedInsert": true,
                "batchSize": 10
            })
            .to_string(),
        )?;

        let mut job = TxtFileWriterJob::new(cfg);
        job.init(&NoopLogger)?;
        job.prepare(&NoopLogger)?;
        let splits = job.split(3, &NoopLogger)?;
        assert_eq!(splits.len(), 3);
        let names: Vec<Option<String>> = splits
            .iter()
            .map(|c| c.get_string("fileName"))
            .collect::<Result<_, _>>()?;
        assert_ne!(names[0], names[1]);
        assert_ne!(names[1], names[2]);

        let mut task = TxtFileWriterTask::new(splits[0].clone())?;
        task.prepare()?;
        let out_file = task.output_path()?;
        let mut stream = VecStream::new(make_sample_records());
        task.start_write(&mut stream, &NoopLogger)?;
        let sql = fs::read_to_string(&out_file)?;
        assert_eq!(
            sql,
            "INSERT INTO users(id,name,active) VALUES (1,'alpha,beta',true), (2,NULL,false);\n"
        );
        Ok(())
    }

    #[test]
    fn jsonfile_reader_ndjson_nested_paths_constant_and_logs() -> TestResult {
        let dir = TempDir::new()?;
        let ndjson_path = dir.path().join("events.ndjson");
        let content = concat!(
            "{\"id\":1,\"score\":{\"math\":95.5},\"items\":[{\"name\":\"book\"}],\"a.b\":\"dot\"}\n",
            "not valid json\n",
            "{\"id\":\"bad_id\",\"score\":{\"math\":80.0},\"items\":[{\"name\":\"pen\"}]}\n",
            "{\"id\":2,\"score\":{\"math\":88.0},\"items\":[{\"name\":\"bag\"}],\"a.b\":\"ok\"}\n"
        );
        fs::write(&ndjson_path, content)?;

        let cfg = Configuration::from_json(
            &json!({
                "path": [ndjson_path.to_string_lossy()],
                "singleLine": true,
                "column": [
                    {"index": "$.id", "type": "long"},
                    {"index": "$.score.math", "type": "double"},
                    {"index": "$.items[0].name", "type": "string"},
                    {"index": "$['a.b']", "type": "string"},
                    {"value": "ndjson_src", "type": "string"}
                ]
            })
            .to_string(),
        )?;

        let logger = RecordingLogger::default();
        let mut job = JsonFileReaderJob::new(cfg);
        job.init()?;
        job.prepare(&logger)?;
        assert!(logger.has(
            "INFO",
            "JsonReader$Job",
            "The number of files you will read: [1]"
        ));

        let splits = job.split(1)?;
        let task = JsonFileReaderTask::new(splits[0].clone())?;
        let mut emitter = VecEmitter::default();
        task.start_read(&mut emitter, &logger)?;

        assert_eq!(emitter.records.len(), 2);
        assert_eq!(emitter.dirty.len(), 2);
        assert_eq!(
            record_to_strings(&emitter.records[0])?,
            vec![
                Some("1".to_owned()),
                Some("95.5".to_owned()),
                Some("book".to_owned()),
                Some("dot".to_owned()),
                Some("ndjson_src".to_owned()),
            ]
        );
        assert_eq!(
            record_to_strings(&emitter.records[1])?,
            vec![
                Some("2".to_owned()),
                Some("88.0".to_owned()),
                Some("bag".to_owned()),
                Some("ok".to_owned()),
                Some("ndjson_src".to_owned()),
            ]
        );
        assert!(logger.has_contains("INFO", "JsonReader$Task", "reading file : ["));
        Ok(())
    }

    #[test]
    fn jsonfile_reader_single_line_false_array_object_jayway_and_glob() -> TestResult {
        let dir = TempDir::new()?;

        // 1. Jayway array-aligned multi-file glob
        let f1 = dir.path().join("part_1.json");
        let f2 = dir.path().join("part_2.json");
        fs::write(&f1, r#"{"data":[{"id":1,"name":"Alice"},{"id":2}]}"#)?;
        fs::write(&f2, r#"{"data":[{"id":3,"name":"Cara"}]}"#)?;

        let glob_pat = format!("{}/part_*.json", dir.path().display());
        let jayway_cfg = Configuration::from_json(
            &json!({
                "path": [glob_pat],
                "singleLine": false,
                "column": [
                    {"index": "$.data[*].id", "type": "long"},
                    {"index": "$.data[*].name", "type": "string"},
                    {"value": "batch", "type": "string"}
                ]
            })
            .to_string(),
        )?;

        let mut job = JsonFileReaderJob::new(jayway_cfg);
        job.init()?;
        job.prepare(&NoopLogger)?;
        assert_eq!(job.source_files().len(), 2);
        let splits = job.split(1)?;
        let task = JsonFileReaderTask::new(splits[0].clone())?;
        let mut emitter = VecEmitter::default();
        task.start_read(&mut emitter, &NoopLogger)?;

        assert_eq!(emitter.records.len(), 3);
        assert_eq!(
            record_to_strings(&emitter.records[1])?,
            vec![Some("2".to_owned()), None, Some("batch".to_owned()),]
        );

        // 2. Root JSON array with per-element definite paths
        let arr_file = dir.path().join("root_array.json");
        fs::write(&arr_file, r#"[{"id":10},{"id":20}]"#)?;
        let arr_cfg = Configuration::from_json(
            &json!({
                "path": arr_file.to_string_lossy(),
                "singleLine": false,
                "column": [{"index": "$.id", "type": "long"}]
            })
            .to_string(),
        )?;
        let mut arr_job = JsonFileReaderJob::new(arr_cfg);
        arr_job.init()?;
        arr_job.prepare(&NoopLogger)?;
        let arr_splits = arr_job.split(1)?;
        let arr_task = JsonFileReaderTask::new(arr_splits[0].clone())?;
        let mut arr_emitter = VecEmitter::default();
        arr_task.start_read(&mut arr_emitter, &NoopLogger)?;
        assert_eq!(arr_emitter.records.len(), 2);

        // 3. Invalid JSONPath rejected at init()
        assert!(JsonPathExpr::parse("id").is_err());
        let bad_cfg = Configuration::from_json(
            &json!({
                "path": [arr_file.to_string_lossy()],
                "column": [{"index": "no_dollar", "type": "string"}]
            })
            .to_string(),
        )?;
        let mut bad_job = JsonFileReaderJob::new(bad_cfg);
        let bad_err = bad_job.init();
        assert!(bad_err.is_err());
        if let Err(err) = bad_err {
            assert_eq!(err.error_code(), ErrorCode::ConfigError);
        }
        Ok(())
    }
}
