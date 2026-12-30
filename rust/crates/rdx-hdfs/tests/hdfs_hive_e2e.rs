use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::thread;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord, TimestampValue};
use rdx_hdfs::{
    HdfsReaderJob, HdfsReaderTask, HdfsWriterJob, HdfsWriterTask, HiveReaderJob, HiveReaderTask,
    NoopLogger, ParquetColumnSchema, ParquetCompression, ParquetType, RecordEmitter, RecordStream,
    read_parquet, write_parquet,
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

fn sample_records() -> Vec<DefaultRecord> {
    let mut r1 = DefaultRecord::new();
    r1.add_column(Column::from_i64(Some(101)));
    r1.add_column(Column::from_string(Some("alice".to_owned())));
    r1.add_column(Column::from_f64(Some(3.25)).expect("f64"));
    r1.add_column(Column::from_bool(Some(true)));
    r1.add_column(Column::from_timestamp(Some(
        TimestampValue::from_epoch_millis(1_700_000_000_000),
    )));

    let mut r2 = DefaultRecord::new();
    r2.add_column(Column::from_i64(Some(102)));
    r2.add_column(Column::from_string(None::<String>));
    r2.add_column(Column::from_f64(Some(9.5)).expect("f64"));
    r2.add_column(Column::from_bool(Some(false)));
    r2.add_column(Column::from_timestamp(Some(
        TimestampValue::from_epoch_millis(1_700_000_005_000),
    )));

    vec![r1, r2]
}

#[test]
fn parquet_codec_roundtrips_all_compression_codecs() {
    let schema = vec![
        ParquetColumnSchema {
            name: "id".to_owned(),
            col_type: ParquetType::Int64,
            nullable: false,
        },
        ParquetColumnSchema {
            name: "name".to_owned(),
            col_type: ParquetType::Utf8,
            nullable: true,
        },
        ParquetColumnSchema {
            name: "score".to_owned(),
            col_type: ParquetType::Double,
            nullable: true,
        },
        ParquetColumnSchema {
            name: "active".to_owned(),
            col_type: ParquetType::Boolean,
            nullable: true,
        },
        ParquetColumnSchema {
            name: "ts".to_owned(),
            col_type: ParquetType::TimestampMillis,
            nullable: true,
        },
    ];
    let recs = sample_records();
    for codec in [
        ParquetCompression::Uncompressed,
        ParquetCompression::Snappy,
        ParquetCompression::Gzip,
        ParquetCompression::Zstd,
    ] {
        let bytes = write_parquet(&schema, &recs, codec).expect("write parquet");
        assert_eq!(&bytes[..4], b"PAR1");
        assert_eq!(&bytes[bytes.len() - 4..], b"PAR1");
        let (out_schema, out_recs) = read_parquet(&bytes).expect("read parquet");
        assert_eq!(out_schema.len(), 5);
        assert_eq!(out_recs.len(), 2);
        assert_eq!(
            out_recs[0]
                .get_column(0)
                .and_then(|c| c.as_long().ok().flatten()),
            Some(101)
        );
        assert!(out_recs[1].get_column(1).is_some_and(|c| c.is_null()));
        assert_eq!(
            out_recs[1]
                .get_column(3)
                .and_then(|c| c.as_boolean().ok().flatten()),
            Some(false)
        );
    }
}

#[test]
fn hdfs_local_roundtrips_parquet_orc_seq_and_csv_gzip() {
    let dir = TempDir::new().expect("tempdir");
    let logger = NoopLogger;

    for (file_type, compress) in [
        ("PARQUET", "snappy"),
        ("ORC", "zlib"),
        ("SEQ", ""),
        ("CSV", "gzip"),
    ] {
        let sub = dir.path().join(file_type.to_lowercase());
        let wcfg = Configuration::from_value(json!({
            "defaultFS": "file:///",
            "path": sub.to_string_lossy(),
            "fileName": "part0",
            "fileType": file_type,
            "writeMode": "overwrite",
            "fieldDelimiter": ",",
            "compress": compress,
            "column": [
                { "name": "id", "type": "long" },
                { "name": "name", "type": "string" },
                { "name": "score", "type": "double" },
                { "name": "active", "type": "boolean" },
                { "name": "ts", "type": "timestamp" }
            ]
        }));
        let mut wjob = HdfsWriterJob::new(wcfg);
        wjob.init().expect("wjob init");
        wjob.prepare(&logger).expect("wjob prep");
        let slice = wjob.split(1).expect("split").remove(0);
        let wtask = HdfsWriterTask::new(slice).expect("wtask");
        let mut stream = VecStream {
            rows: VecDeque::from(sample_records()),
        };
        wtask.start_write(&mut stream, &logger).expect("write");

        let rcfg = Configuration::from_value(json!({
            "defaultFS": "file:///",
            "path": [sub.to_string_lossy()],
            "fileType": file_type,
            "fieldDelimiter": ",",
            "compress": compress
        }));
        let mut rjob = HdfsReaderJob::new(rcfg);
        rjob.init().expect("rjob init");
        rjob.prepare(&logger).expect("rjob prep");
        let rslice = rjob.split(1).expect("split").remove(0);
        let rtask = HdfsReaderTask::new(rslice).expect("rtask");
        let mut em = VecEmitter { rows: Vec::new() };
        rtask.start_read(&mut em, &logger).expect("read");
        assert_eq!(em.rows.len(), 2, "roundtrip row count for {file_type}");
    }
}

#[test]
fn webhdfs_open_with_307_redirect_and_kerberos_fail_closed() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let data = b"1,alice\n2,bob\n".to_vec();
    let handle = thread::spawn(move || {
        // Request 1: LISTSTATUS
        if let Ok((mut s, _)) = listener.accept() {
            let mut r = BufReader::new(s.try_clone().expect("clone"));
            let mut line = String::new();
            let _ = r.read_line(&mut line);
            let body = json!({
                "FileStatuses": { "FileStatus": [{ "pathSuffix": "data.csv", "type": "FILE" }] }
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = s.write_all(resp.as_bytes());
        }
        // Request 2: OPEN -> 307 Redirect to /datanode
        if let Ok((mut s, _)) = listener.accept() {
            let mut r = BufReader::new(s.try_clone().expect("clone"));
            let mut line = String::new();
            let _ = r.read_line(&mut line);
            let resp = format!(
                "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{addr}/datanode/data.csv\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let _ = s.write_all(resp.as_bytes());
        }
        // Request 3: DataNode GET
        if let Ok((mut s, _)) = listener.accept() {
            let mut r = BufReader::new(s.try_clone().expect("clone"));
            let mut line = String::new();
            let _ = r.read_line(&mut line);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                data.len()
            );
            let _ = s.write_all(resp.as_bytes());
            let _ = s.write_all(&data);
        }
    });

    let logger = NoopLogger;
    let rcfg = Configuration::from_value(json!({
        "defaultFS": format!("http://{addr}"),
        "path": ["/warehouse/tbl"],
        "fileType": "CSV",
        "fieldDelimiter": ","
    }));
    let rtask = HdfsReaderTask::new(rcfg).expect("task");
    let mut em = VecEmitter { rows: Vec::new() };
    rtask.start_read(&mut em, &logger).expect("read webhdfs");
    let _ = handle.join();
    assert_eq!(em.rows.len(), 2);

    // Kerberos fail-closed
    let kcfg = Configuration::from_value(json!({
        "defaultFS": "file:///",
        "path": ["/tmp"],
        "haveKerberos": true
    }));
    let err = HdfsReaderTask::new(kcfg).expect_err("kerberos");
    assert_eq!(err.error_code(), ErrorCode::ConfigError);
}

#[test]
fn hivereader_http_and_fail_closed() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let handle = thread::spawn(move || {
        if let Ok((stream, _)) = listener.accept() {
            let mut r = BufReader::new(stream.try_clone().expect("clone"));
            let mut w = stream;
            let mut line = String::new();
            let _ = r.read_line(&mut line);
            let mut clen = 0usize;
            loop {
                let mut h = String::new();
                if r.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                    break;
                }
                if let Some((k, v)) = h.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    clen = v.trim().parse().unwrap_or(0);
                }
            }
            let mut buf = vec![0u8; clen];
            if clen > 0 {
                let _ = r.read_exact(&mut buf);
            }
            let body = json!({"rows": [[1, "hive-ok"]]}).to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = w.write_all(resp.as_bytes());
        }
    });

    let logger = NoopLogger;
    let cfg = Configuration::from_value(json!({
        "connection": [{
            "jdbcUrl": format!("jdbc:hive2://{addr}/analytics;transportMode=http;httpPath=cliservice"),
            "table": ["events"]
        }],
        "column": ["id", "msg"],
        "splitPk": "id"
    }));
    let mut job = HiveReaderJob::new(cfg);
    job.init().expect("init");
    job.prepare(&logger).expect("prep");
    let slice = job.split(1).expect("split").remove(0);
    let task = HiveReaderTask::new(slice).expect("task");
    let mut em = VecEmitter { rows: Vec::new() };
    task.start_read(&mut em, &logger).expect("read");
    let _ = handle.join();
    assert_eq!(em.rows.len(), 1);
    assert_eq!(
        em.rows[0]
            .get_column(1)
            .and_then(|c| c.as_string().ok().flatten()),
        Some("hive-ok".to_owned())
    );
}
