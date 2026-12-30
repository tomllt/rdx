//! End-to-end CLI integration tests for Wave 10 Lakehouse formats
//! (real on-disk Delta Lake, Apache Iceberg v2, and Apache Paimon round-trips).

use std::fs;
use std::process::Command;

use serde_json::{Value, json};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_run-original-addax");

fn run_lakehouse_roundtrip(
    label: &str,
    writer_name: &str,
    writer_param: Value,
    reader_name: &str,
    reader_param: Value,
) {
    let dir = TempDir::new().expect("tempdir");
    let out_dir = dir.path().join("out");

    let write_job = dir.path().join(format!("{label}_w.json"));
    fs::write(
        &write_job,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": "streamreader",
                        "parameter": {
                            "column": [
                                { "value": 100, "type": "long" },
                                { "value": label, "type": "string" }
                            ],
                            "sliceRecordCount": 2
                        }
                    },
                    "writer": {
                        "name": writer_name,
                        "parameter": writer_param
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("write job");
    let out1 = Command::new(BIN).arg(&write_job).output().expect("run 1");
    assert!(
        out1.status.success(),
        "{writer_name} failed:\n{}",
        String::from_utf8_lossy(&out1.stdout)
    );

    let read_job = dir.path().join(format!("{label}_r.json"));
    fs::write(
        &read_job,
        json!({
            "job": {
                "setting": { "speed": { "channel": 1 } },
                "content": {
                    "reader": {
                        "name": reader_name,
                        "parameter": reader_param
                    },
                    "writer": {
                        "name": "txtfilewriter",
                        "parameter": {
                            "path": out_dir.to_string_lossy(),
                            "fileName": "out",
                            "writeMode": "truncate",
                            "fieldDelimiter": ","
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .expect("read job");
    let out2 = Command::new(BIN).arg(&read_job).output().expect("run 2");
    assert!(
        out2.status.success(),
        "{reader_name} failed:\n{}",
        String::from_utf8_lossy(&out2.stdout)
    );
    let csv = fs::read_to_string(out_dir.join("out.txt")).expect("read csv");
    assert_eq!(csv, format!("100,{label}\n100,{label}\n"));
}

#[test]
fn cli_deltalake_iceberg_and_paimon_roundtrips() {
    let dir = TempDir::new().expect("tempdir");

    let delta_path = dir.path().join("delta_tbl");
    run_lakehouse_roundtrip(
        "delta",
        "deltalakewriter",
        json!({
            "path": delta_path.to_string_lossy(),
            "writeMode": "overwrite",
            "column": [
                { "name": "id", "type": "long" },
                { "name": "label", "type": "string" }
            ]
        }),
        "deltalakereader",
        json!({
            "path": delta_path.to_string_lossy(),
            "column": ["id", "label"]
        }),
    );

    let ice_wh = dir.path().join("iceberg_wh");
    run_lakehouse_roundtrip(
        "iceberg",
        "icebergwriter",
        json!({
            "catalogType": "hadoop",
            "warehouse": ice_wh.to_string_lossy(),
            "tableName": "db.events",
            "writeMode": "overwrite",
            "column": [
                { "name": "id", "type": "long" },
                { "name": "label", "type": "string" }
            ]
        }),
        "icebergreader",
        json!({
            "catalogType": "hadoop",
            "warehouse": ice_wh.to_string_lossy(),
            "tableName": "db.events",
            "column": ["id", "label"]
        }),
    );

    let paimon_wh = dir.path().join("paimon_wh");
    run_lakehouse_roundtrip(
        "paimon",
        "paimonwriter",
        json!({
            "paimonConfig": { "warehouse": paimon_wh.to_string_lossy() },
            "dbName": "analytics",
            "tableName": "orders",
            "writeMode": "overwrite",
            "column": [
                { "name": "id", "type": "long" },
                { "name": "label", "type": "string" }
            ]
        }),
        "paimonreader",
        json!({
            "paimonConfig": { "warehouse": paimon_wh.to_string_lossy() },
            "dbName": "analytics",
            "tableName": "orders",
            "column": ["id", "label"]
        }),
    );
}
