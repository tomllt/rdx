//! End-to-end CLI integration tests for Wave 3 plugins wired into `rust/app`.

use std::fs;
use std::process::Command;

use serde_json::json;
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_run-original-addax");

#[test]
fn cli_streamreader_to_sqlitewriter_to_sqlitereader_to_txtfilewriter() {
    let dir = TempDir::new().expect("tempdir");
    let db_path = dir.path().join("wave3.db");
    let out_dir = dir.path().join("out");
    let jdbc_url = format!("jdbc:sqlite:{}", db_path.display());

    // Job 1: streamreader -> sqlitewriter (creates table via preSql, writes typed rows)
    let job1_path = dir.path().join("write_sqlite.json");
    let job1 = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column": [
                            { "value": 42, "type": "long" },
                            { "value": "hello 你好", "type": "string" },
                            { "value": 3.5, "type": "double" },
                            { "value": true, "type": "bool" }
                        ],
                        "sliceRecordCount": 2
                    }
                },
                "writer": {
                    "name": "sqlitewriter",
                    "parameter": {
                        "column": ["id", "name", "score", "active"],
                        "writeMode": "insert",
                        "preSql": [
                            "CREATE TABLE IF NOT EXISTS items (id INTEGER, name TEXT, score REAL, active INTEGER);"
                        ],
                        "connection": [{
                            "jdbcUrl": jdbc_url,
                            "table": ["items"]
                        }]
                    }
                }
            }
        }
    });
    fs::write(&job1_path, job1.to_string()).expect("write job1");

    let out1 = Command::new(BIN)
        .arg(&job1_path)
        .output()
        .expect("run job1");
    assert!(
        out1.status.success(),
        "job1 failed (code={:?}):\nstdout:\n{}\nstderr:\n{}",
        out1.status.code(),
        String::from_utf8_lossy(&out1.stdout),
        String::from_utf8_lossy(&out1.stderr)
    );
    assert!(db_path.is_file(), "expected SQLite database file to exist");

    // Job 2: sqlitereader -> txtfilewriter (reads back with where clause to CSV)
    let job2_path = dir.path().join("read_sqlite.json");
    let job2 = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "sqlitereader",
                    "parameter": {
                        "column": ["id", "name", "score", "active"],
                        "where": "id = 42",
                        "connection": [{
                            "jdbcUrl": jdbc_url,
                            "table": ["items"]
                        }]
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": out_dir.to_string_lossy(),
                        "fileName": "export",
                        "writeMode": "truncate",
                        "fieldDelimiter": ",",
                        "header": ["id", "name", "score", "active"]
                    }
                }
            }
        }
    });
    fs::write(&job2_path, job2.to_string()).expect("write job2");

    let out2 = Command::new(BIN)
        .arg(&job2_path)
        .output()
        .expect("run job2");
    assert!(
        out2.status.success(),
        "job2 failed (code={:?}):\nstdout:\n{}\nstderr:\n{}",
        out2.status.code(),
        String::from_utf8_lossy(&out2.stdout),
        String::from_utf8_lossy(&out2.stderr)
    );

    let csv_path = out_dir.join("export.txt");
    let csv = fs::read_to_string(&csv_path).expect("read exported csv");
    assert_eq!(
        csv,
        "id,name,score,active\n42,hello 你好,3.5,1\n42,hello 你好,3.5,1\n"
    );
}

#[test]
fn cli_sqlitereader_missing_table_fails_closed() {
    let dir = TempDir::new().expect("tempdir");
    let db_path = dir.path().join("empty.db");
    let jdbc_url = format!("jdbc:sqlite:{}", db_path.display());

    // Create empty DB via sqlitewriter preSql
    let init_path = dir.path().join("init.json");
    let init_job = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column": [{ "value": 1, "type": "long" }],
                        "sliceRecordCount": 1
                    }
                },
                "writer": {
                    "name": "sqlitewriter",
                    "parameter": {
                        "column": ["id"],
                        "preSql": ["CREATE TABLE existing (id INTEGER);"],
                        "connection": [{ "jdbcUrl": jdbc_url, "table": ["existing"] }]
                    }
                }
            }
        }
    });
    fs::write(&init_path, init_job.to_string()).expect("write init");
    let init_out = Command::new(BIN)
        .arg(&init_path)
        .output()
        .expect("run init");
    assert!(
        init_out.status.success(),
        "init_job failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&init_out.stdout),
        String::from_utf8_lossy(&init_out.stderr)
    );

    // Query nonexistent table -> exit 2 with AddaxException
    let err_path = dir.path().join("missing_table.json");
    let err_job = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "sqlitereader",
                    "parameter": {
                        "column": ["id"],
                        "connection": [{ "jdbcUrl": jdbc_url, "table": ["no_such_table"] }]
                    }
                },
                "writer": {
                    "name": "streamwriter",
                    "parameter": { "print": true }
                }
            }
        }
    });
    fs::write(&err_path, err_job.to_string()).expect("write err job");
    let err_out = Command::new(BIN)
        .arg(&err_path)
        .output()
        .expect("run err job");
    assert_eq!(err_out.status.code(), Some(2));
    let stdout = String::from_utf8_lossy(&err_out.stdout);
    assert!(
        stdout.contains("AddaxException:"),
        "expected AddaxException in stdout, got:\n{stdout}"
    );
}
