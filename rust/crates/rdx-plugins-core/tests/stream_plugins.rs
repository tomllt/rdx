#![forbid(unsafe_code)]

use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::fs;
use std::sync::atomic::{AtomicU64, Ordering};

use rdx_config::Configuration;
use rdx_core_types::ErrorCode;
use rdx_element::{Column, DefaultRecord, PipelineOutcome, TransformerConfig, TransformerRegistry};
use rdx_plugins_core::{
    StreamReaderJob, StreamReaderTask, StreamWriterJob, StreamWriterStats, StreamWriterTask,
    VecEmitter, VecStream,
};
use serde_json::json;

fn run_stream_pipeline(
    reader_param: Configuration,
    writer_param: Configuration,
    seed: u64,
) -> Result<(String, StreamWriterStats), Box<dyn Error>> {
    let mut reader_job = StreamReaderJob::new(reader_param);
    reader_job.init()?;
    let reader_slices = reader_job.split(1)?;

    let mut emitter = VecEmitter::new();
    for slice in reader_slices {
        let mut reader_task = StreamReaderTask::with_seed(slice, seed);
        reader_task.init()?;
        reader_task.start_read(&mut emitter)?;
    }

    let mut writer_job = StreamWriterJob::new(writer_param);
    writer_job.init()?;
    let writer_slices = writer_job.split(1);

    let mut stream = VecStream::from_records(emitter.records);
    let mut buf = Vec::new();
    let mut writer_task = StreamWriterTask::new(writer_slices[0].clone());
    writer_task.init()?;
    let stats = writer_task.start_write_to(&mut stream, &mut buf)?;
    let output = String::from_utf8(buf)?;
    Ok((output, stats))
}

#[test]
fn parity_stream_to_stream_json_stdout() -> Result<(), Box<dyn Error>> {
    // Matches rust/app-cases/stream-to-stream-json.stdout verbatim (including 0x6164646178 & 165 bytes).
    let reader_cfg = Configuration::from_json(
        r#"{
            "column": [
                {"value": "hello 你好 🚀", "type": "string"},
                {"value": -42, "type": "long"},
                {"value": 3.125, "type": "double"},
                {"value": true, "type": "bool"},
                {"value": "1989-06-04 00:00:00", "type": "date"},
                {"value": "addax", "type": "bytes"}
            ],
            "sliceRecordCount": 5
        }"#,
    )?;
    let writer_cfg = Configuration::from_json(r#"{"print": true, "encoding": "UTF-8"}"#)?;

    let (output, stats) = run_stream_pipeline(reader_cfg, writer_cfg, 1)?;
    let expected_line = "hello 你好 🚀\t-42\t3.125\ttrue\t1989-06-04 00:00:00\t0x6164646178\n";
    let expected = expected_line.repeat(5);

    assert_eq!(output, expected);
    assert_eq!(stats.record_count, 5);
    assert_eq!(stats.byte_count, 165);
    Ok(())
}

#[test]
fn parity_stream_to_stream_yaml_stdout() -> Result<(), Box<dyn Error>> {
    // Matches rust/app-cases/stream-to-stream-yaml.stdout verbatim (3 rows, 36 bytes).
    let yaml = r#"
job:
  content:
    reader:
      name: streamreader
      parameter:
        column:
          - value: yaml-row
            type: string
          - value: 123
            type: long
          - value: false
            type: bool
        sliceRecordCount: 3
    writer:
      name: streamwriter
      parameter:
        print: true
        encoding: UTF-8
"#;
    let job_cfg = Configuration::from_yaml(yaml)?;
    let reader_cfg = job_cfg
        .get_configuration("job.content.reader.parameter")?
        .ok_or("missing reader parameter")?;
    let writer_cfg = job_cfg
        .get_configuration("job.content.writer.parameter")?
        .ok_or("missing writer parameter")?;

    let (output, stats) = run_stream_pipeline(reader_cfg, writer_cfg, 2)?;
    assert_eq!(output, "yaml-row\t123\tfalse\n".repeat(3));
    assert_eq!(stats.record_count, 3);
    assert_eq!(stats.byte_count, 36);
    Ok(())
}

#[test]
fn parity_params_substitution_stdout() -> Result<(), Box<dyn Error>> {
    // Matches rust/app-cases/params-substitution.stdout verbatim (3 rows, 18 bytes).
    let mut props = HashMap::new();
    props.insert("tag".to_owned(), "wave0".to_owned());
    props.insert("num".to_owned(), "7".to_owned());
    props.insert("rowCount".to_owned(), "3".to_owned());

    let reader_cfg = Configuration::from_json_with_props(
        r#"{
            "column": [
                {"value": "${tag}", "type": "string"},
                {"value": ${num}, "type": "long"}
            ],
            "sliceRecordCount": ${rowCount}
        }"#,
        &props,
    )?;
    let writer_cfg = Configuration::from_json(r#"{"print": true, "encoding": "UTF-8"}"#)?;

    let (output, stats) = run_stream_pipeline(reader_cfg, writer_cfg, 3)?;
    assert_eq!(output, "wave0\t7\n".repeat(3));
    assert_eq!(stats.record_count, 3);
    assert_eq!(stats.byte_count, 18);
    Ok(())
}

#[test]
fn parity_transformer_happy_and_fresh_record_per_row() -> Result<(), Box<dyn Error>> {
    // Uses sliceRecordCount = 3 with fixed constant columns + mutating transformers to verify
    // both exact rust/app-cases/transformer-happy.stdout parity AND no cross-row mutation.
    let reader_cfg = Configuration::from_json(
        r#"{
            "column": [
                {"value": "addax", "type": "string"},
                {"value": "abcdef", "type": "string"},
                {"value": "0123456789", "type": "string"},
                {"value": 12.5, "type": "double"},
                {"value": 3, "type": "long"}
            ],
            "sliceRecordCount": 3
        }"#,
    )?;
    let mut reader_job = StreamReaderJob::new(reader_cfg);
    reader_job.init()?;
    let slices = reader_job.split(1)?;
    let mut reader_task = StreamReaderTask::with_seed(slices[0].clone(), 4);
    reader_task.init()?;
    let mut emitter = VecEmitter::new();
    reader_task.start_read(&mut emitter)?;

    let registry = TransformerRegistry::with_builtins();
    let mut pipeline = registry.build_pipeline(&[
        TransformerConfig {
            name: "dx_pad".to_owned(),
            parameter: json!({"idx": 0, "flag": "l", "length": 8, "chr": "*"}),
        },
        TransformerConfig {
            name: "dx_replace".to_owned(),
            parameter: json!({"idx": 1, "pos": 1, "length": 2, "str": "XY"}),
        },
        TransformerConfig {
            name: "dx_substr".to_owned(),
            parameter: json!({"idx": 2, "pos": 2, "length": 4}),
        },
        TransformerConfig {
            name: "dx_map".to_owned(),
            parameter: json!({"idx": 3, "operator": "*", "value": 2}),
        },
        TransformerConfig {
            name: "dx_filter".to_owned(),
            parameter: json!({"idx": 4, "operator": ">", "expr": 5}),
        },
    ])?;

    let mut transformed = Vec::new();
    for rec in emitter.records {
        if let PipelineOutcome::Passed(out) = pipeline.process(rec) {
            transformed.push(out);
        }
    }
    assert_eq!(transformed.len(), 3);

    let mut writer_task = StreamWriterTask::new(Configuration::from_json(r#"{"print": true}"#)?);
    writer_task.init()?;
    let mut stream = VecStream::from_records(transformed);
    let mut buf = Vec::new();
    let stats = writer_task.start_write_to(&mut stream, &mut buf)?;

    assert_eq!(
        String::from_utf8(buf)?,
        "***addax\taXYdef\t2345\t25.0\t3\n".repeat(3)
    );
    assert_eq!(stats.record_count, 3);
    assert_eq!(stats.byte_count, 69); // 23 bytes per row * 3 rows
    Ok(())
}

#[test]
fn stream_reader_multi_slice_split_and_increments() -> Result<(), Box<dyn Error>> {
    let reader_cfg = Configuration::from_json(
        r#"{
            "column": [
                {"type": "long", "incr": "10, 2"},
                {"type": "date", "incr": "2026-01-01 00:00:00, 1, d"},
                {"type": "date", "dateFormat": "yyyy-MM-dd", "incr": "2026-01-15, 1, M"}
            ],
            "sliceRecordCount": 3
        }"#,
    )?;

    let mut job = StreamReaderJob::new(reader_cfg);
    job.init()?;
    let slices = job.split(3)?;
    assert_eq!(slices.len(), 3);

    let mut all_ids = Vec::new();
    let mut all_days = HashSet::new();
    for (idx, slice) in slices.into_iter().enumerate() {
        let mut task = StreamReaderTask::with_seed(slice, idx as u64);
        task.init()?;
        let mut emitter = VecEmitter::new();
        task.start_read(&mut emitter)?;
        assert_eq!(emitter.records.len(), 3);

        for rec in emitter.records {
            let id = rec
                .get_column(0)
                .ok_or("col 0")?
                .as_long()?
                .ok_or("long val")?;
            let day = rec
                .get_column(1)
                .ok_or("col 1")?
                .as_string()?
                .ok_or("day val")?;
            all_ids.push(id);
            all_days.insert(day);
        }
    }

    all_ids.sort_unstable();
    // 9 disjoint ordinals 0..9 -> 10, 12, 14, 16, 18, 20, 22, 24, 26
    assert_eq!(all_ids, vec![10, 12, 14, 16, 18, 20, 22, 24, 26]);
    assert_eq!(all_days.len(), 9);
    assert!(all_days.contains("2026-01-01 00:00:00"));
    assert!(all_days.contains("2026-01-09 00:00:00"));
    Ok(())
}

#[test]
fn stream_reader_synthetic_generators_and_random_and_mixup() -> Result<(), Box<dyn Error>> {
    let reader_cfg = Configuration::from_json(
        r#"{
            "column": [
                {"rule": "id_card"},
                {"rule": "bank"},
                {"rule": "credit_card"},
                {"rule": "debit_card"},
                {"rule": "email"},
                {"rule": "phone"},
                {"rule": "name"},
                {"rule": "address"},
                {"rule": "company"},
                {"rule": "job"},
                {"rule": "stock_code"},
                {"rule": "stock_account"},
                {"rule": "lat"},
                {"rule": "lng"},
                {"rule": "latlng"},
                {"rule": "uuid"},
                {"rule": "zip_code"},
                {"rule": "country"},
                {"type": "long", "random": "10, 20"},
                {"type": "double", "random": "1, 5, 2"},
                {"type": "bool", "random": "0, 10"},
                {"type": "boolean", "random": "10, 0"},
                {"type": "string", "random": "4, 8"},
                {"type": "bytes", "random": "3, 5"},
                {"type": "timestamp", "random": "0, 1"},
                {"type": "string", "value": "abcdefgh", "mixup": true},
                {"type": "string", "value": "null"}
            ],
            "sliceRecordCount": 4
        }"#,
    )?;

    let mut job = StreamReaderJob::new(reader_cfg);
    job.init()?;
    let slices = job.split(1)?;
    let mut task = StreamReaderTask::with_seed(slices[0].clone(), 2026);
    task.init()?;
    let mut emitter = VecEmitter::new();
    task.start_read(&mut emitter)?;

    assert_eq!(emitter.records.len(), 4);
    for rec in &emitter.records {
        assert_eq!(rec.column_number(), 27);
        let id_card = rec.get_column(0).ok_or("c0")?.as_string()?.ok_or("s0")?;
        assert_eq!(id_card.len(), 18);

        let email = rec.get_column(4).ok_or("c4")?.as_string()?.ok_or("s4")?;
        assert!(email.contains('@'));

        let phone = rec.get_column(5).ok_or("c5")?.as_string()?.ok_or("s5")?;
        assert_eq!(phone.len(), 11);

        let lat = rec.get_column(12).ok_or("c12")?.as_double()?.ok_or("d12")?;
        assert!((-90.0..=90.0).contains(&lat));

        let lng = rec.get_column(13).ok_or("c13")?.as_double()?.ok_or("d13")?;
        assert!((-180.0..=180.0).contains(&lng));

        let latlng = rec.get_column(14).ok_or("c14")?.as_string()?.ok_or("s14")?;
        assert!(latlng.contains(','));

        let uuid = rec.get_column(15).ok_or("c15")?.as_string()?.ok_or("s15")?;
        assert_eq!(uuid.len(), 36);

        let zip = rec.get_column(16).ok_or("c16")?.as_long()?.ok_or("l16")?;
        assert!((100_000..699_000).contains(&zip));

        let r_long = rec.get_column(18).ok_or("c18")?.as_long()?.ok_or("l18")?;
        assert!((10..=20).contains(&r_long));

        let always_true = rec
            .get_column(20)
            .ok_or("c20")?
            .as_boolean()?
            .ok_or("b20")?;
        assert!(always_true);

        let always_false = rec
            .get_column(21)
            .ok_or("c21")?
            .as_boolean()?
            .ok_or("b21")?;
        assert!(!always_false);

        let mix = rec.get_column(25).ok_or("c25")?.as_string()?.ok_or("s25")?;
        let mut chars: Vec<char> = mix.chars().collect();
        chars.sort_unstable();
        assert_eq!(chars.into_iter().collect::<String>(), "abcdefgh");

        // Constant literal "null" produces SQL NULL column.
        assert!(rec.get_column(26).ok_or("c26")?.is_null());
    }
    Ok(())
}

#[test]
fn stream_writer_formatting_nulls_bytes_encoding_and_print_false() -> Result<(), Box<dyn Error>> {
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::null_string());
    rec.add_column(Column::from_bytes(Some(Vec::new())));
    rec.add_column(Column::from_bytes(Some(vec![0xAB; 70])));
    rec.add_column(Column::from_string(Some("你好")));

    // 1. Default nullFormat = "NULL", custom multi-char delimiter, bytes > 64 truncation.
    let mut w1 = StreamWriterTask::new(Configuration::from_json(
        r#"{"fieldDelimiter": " | ", "print": true}"#,
    )?);
    w1.init()?;
    let mut buf1 = Vec::new();
    let mut s1 = VecStream::from_records([rec.clone()]);
    let stats1 = w1.start_write_to(&mut s1, &mut buf1)?;
    let out1 = String::from_utf8(buf1)?;
    let expected_hex = format!("0x{}...(70 bytes)", "AB".repeat(64));
    assert_eq!(out1, format!("NULL | 0x | {expected_hex} | 你好\n"));
    assert_eq!(stats1.record_count, 1);
    assert_eq!(stats1.byte_count, 72); // 0 + 0 + 70 + 2

    // 2. Custom nullFormat = "" and GBK encoding.
    let mut w2 = StreamWriterTask::new(Configuration::from_json(
        r#"{"nullFormat": "", "encoding": "GBK", "print": true}"#,
    )?);
    w2.init()?;
    let mut rec_gbk = DefaultRecord::new();
    rec_gbk.add_column(Column::null_string());
    rec_gbk.add_column(Column::from_string(Some("你好")));
    let mut buf2 = Vec::new();
    let mut s2 = VecStream::from_records([rec_gbk]);
    let _ = w2.start_write_to(&mut s2, &mut buf2)?;
    // "" + "\t" + GBK("你好") [C4 E3 BA C3] + "\n"
    assert_eq!(buf2, vec![b'\t', 0xC4, 0xE3, 0xBA, 0xC3, b'\n']);

    // 3. Non-print mode (print: false) discards output while counting records & bytes.
    let mut w3 = StreamWriterTask::new(Configuration::from_json(r#"{"print": false}"#)?);
    w3.init()?;
    let mut buf3 = Vec::new();
    let mut s3 = VecStream::from_records([rec.clone(), rec]);
    let stats3 = w3.start_write_to(&mut s3, &mut buf3)?;
    assert!(buf3.is_empty());
    assert_eq!(stats3.record_count, 2);
    assert_eq!(stats3.byte_count, 144);
    assert_eq!(w3.stats(), stats3);
    Ok(())
}

#[test]
fn stream_writer_file_mode() -> Result<(), Box<dyn Error>> {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "rdx_stream_writer_test_{}_{}",
        std::process::id(),
        seq
    ));
    let dir_str = dir.to_string_lossy().into_owned();

    let cfg = Configuration::from_json(&format!(
        r#"{{"path": {}, "fileName": "out.tsv", "print": false}}"#,
        serde_json::to_string(&dir_str)?
    ))?;
    let mut job = StreamWriterJob::new(cfg);
    job.init()?;
    let slices = job.split(1);

    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_string(Some("alpha")));
    rec.add_column(Column::from_i64(Some(99)));

    let mut task = StreamWriterTask::new(slices[0].clone());
    task.init()?;
    let mut stream = VecStream::from_records([rec]);
    let stats = task.start_write(&mut stream)?;

    let written = fs::read_to_string(dir.join("out.tsv"))?;
    let _ = fs::remove_dir_all(&dir);

    assert_eq!(written, "alpha\t99\n");
    assert_eq!(stats.record_count, 1);
    assert_eq!(stats.byte_count, 13);
    Ok(())
}

#[test]
fn stream_reader_validation_errors() -> Result<(), Box<dyn Error>> {
    // Missing sliceRecordCount
    let mut job1 = StreamReaderJob::new(Configuration::from_json(
        r#"{"column": [{"value": "x", "type": "string"}]}"#,
    )?);
    let err1 = job1.init().err().ok_or("expected error")?;
    assert_eq!(err1.error_code(), ErrorCode::RequiredValue);

    // Invalid sliceRecordCount = 0
    let mut job2 = StreamReaderJob::new(Configuration::from_json(
        r#"{"column": [{"value": "x", "type": "string"}], "sliceRecordCount": 0}"#,
    )?);
    let err2 = job2.init().err().ok_or("expected error")?;
    assert_eq!(err2.error_code(), ErrorCode::IllegalValue);

    // Unsupported generator rule
    let mut job3 = StreamReaderJob::new(Configuration::from_json(
        r#"{"column": [{"rule": "no_such_rule"}], "sliceRecordCount": 1}"#,
    )?);
    let err3 = job3.init().err().ok_or("expected error")?;
    assert_eq!(err3.error_code(), ErrorCode::NotSupportType);

    // Generator type mismatch
    let mut job4 = StreamReaderJob::new(Configuration::from_json(
        r#"{"column": [{"rule": "email", "type": "long"}], "sliceRecordCount": 1}"#,
    )?);
    let err4 = job4.init().err().ok_or("expected error")?;
    assert_eq!(err4.error_code(), ErrorCode::IllegalValue);
    Ok(())
}
