//! Live local Docker E2E tests (Batch 5):
//! - `datafuselabs/databend:latest` (`127.0.0.1:28000`, `rdx`/`rdxpass`)
//! - `apache/iotdb:1.3.3-standalone` (`127.0.0.1:28081`, REST API v2, `root`/`root`)
//! - `duckdb/duckdb:latest` (real DuckDB CLI invoked via `docker run --rm`)
//!
//! Run via `./docker/run-live-e2e-batch5.sh`. Marked `#[ignore]` so offline `cargo test`
//! stays fast and never requires Docker.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::Command;

use serde_json::{Value, json};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_run-original-addax");

fn run_job(dir: &TempDir, name: &str, job: &Value) -> std::process::Output {
    let path = dir.path().join(name);
    fs::write(&path, job.to_string()).expect("write job json");
    Command::new(BIN).arg(&path).output().expect("run rdx cli")
}

fn assert_ok(label: &str, out: &std::process::Output) {
    assert!(
        out.status.success(),
        "{label} failed (code={:?}):\nstdout:\n{}\nstderr:\n{}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

fn assert_fail_closed(label: &str, out: &std::process::Output) {
    assert_eq!(
        out.status.code(),
        Some(2),
        "{label} expected exit code 2, got {:?}:\nstdout:\n{}\nstderr:\n{}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let combined = format!(
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        combined.contains("AddaxException"),
        "{label} expected AddaxException:\n{combined}"
    );
}

#[test]
#[ignore = "requires local Docker E2E Batch 5 stack (run ./docker/run-live-e2e-batch5.sh)"]
fn live_docker_databend_http_sql_roundtrip_and_auth_fail_closed() {
    let dir = TempDir::new().expect("tempdir");

    let seed_csv = dir.path().join("db_seed.csv");
    fs::write(
        &seed_csv,
        "1,alpha,1.5,true\n2,beta,2.5,false\n3,gamma,3.25,true\n",
    )
    .expect("write databend seed csv");

    // 1. databendwriter with preSql DDL + batchSize=2
    let db_write = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "txtfilereader",
                    "parameter": {
                        "path": [seed_csv.to_string_lossy()],
                        "fieldDelimiter": ",",
                        "encoding": "UTF-8",
                        "column": [
                            { "index": 0, "type": "long" },
                            { "index": 1, "type": "string" },
                            { "index": 2, "type": "double" },
                            { "index": 3, "type": "bool" }
                        ]
                    }
                },
                "writer": {
                    "name": "databendwriter",
                    "parameter": {
                        "endpoint": "http://127.0.0.1:28000",
                        "username": "rdx",
                        "password": "rdxpass",
                        "database": "default",
                        "table": "live_db_items",
                        "column": ["id", "name", "score", "active"],
                        "batchSize": 2,
                        "preSql": [
                            "DROP TABLE IF EXISTS live_db_items",
                            "CREATE TABLE live_db_items (id BIGINT, name VARCHAR, score DOUBLE, active BOOLEAN)"
                        ]
                    }
                }
            }
        }
    });
    assert_ok(
        "live databend write",
        &run_job(&dir, "db_write.json", &db_write),
    );

    // 2. databendreader with WHERE -> txtfilewriter
    let db_out = dir.path().join("db_out");
    let db_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "databendreader",
                    "parameter": {
                        "endpoint": "http://127.0.0.1:28000",
                        "username": "rdx",
                        "password": "rdxpass",
                        "database": "default",
                        "table": "live_db_items",
                        "column": ["id", "name", "score", "active"],
                        "where": "active = true"
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": db_out.to_string_lossy(),
                        "fileName": "items",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live databend read",
        &run_job(&dir, "db_read.json", &db_read),
    );
    let dumped = fs::read_to_string(db_out.join("items.txt")).expect("read items.txt");
    let mut lines: Vec<&str> = dumped.lines().collect();
    lines.sort_unstable();
    assert_eq!(
        lines,
        vec!["1,alpha,1.5,true", "3,gamma,3.25,true"],
        "unexpected databend output:\n{dumped}"
    );

    // 3. Wrong password must fail closed
    let bad_auth = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "databendreader",
                    "parameter": {
                        "endpoint": "http://127.0.0.1:28000",
                        "username": "rdx",
                        "password": "wrongpass",
                        "database": "default",
                        "table": "live_db_items",
                        "column": ["id"]
                    }
                },
                "writer": { "name": "streamwriter", "parameter": { "print": true } }
            }
        }
    });
    assert_fail_closed(
        "live databend bad password",
        &run_job(&dir, "db_bad_auth.json", &bad_auth),
    );
}

#[test]
#[ignore = "requires local Docker E2E Batch 5 stack (run ./docker/run-live-e2e-batch5.sh)"]
fn live_docker_iotdb_rest_v2_tree_roundtrip_and_auth_fail_closed() {
    let dir = TempDir::new().expect("tempdir");

    let seed_csv = dir.path().join("iotdb_seed.csv");
    fs::write(
        &seed_csv,
        "1767225601000,21.5,10,true,sensor-a\n1767225602000,22.25,20,false,sensor-b\n",
    )
    .expect("write iotdb seed csv");

    // 1. iotdbwriter tree model via REST API v2 insertTablet
    let iot_write = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "txtfilereader",
                    "parameter": {
                        "path": [seed_csv.to_string_lossy()],
                        "fieldDelimiter": ",",
                        "encoding": "UTF-8",
                        "column": [
                            { "index": 0, "type": "long" },
                            { "index": 1, "type": "double" },
                            { "index": 2, "type": "long" },
                            { "index": 3, "type": "bool" },
                            { "index": 4, "type": "string" }
                        ]
                    }
                },
                "writer": {
                    "name": "iotdbwriter",
                    "parameter": {
                        "endpoint": "http://127.0.0.1:28081",
                        "username": "root",
                        "password": "root",
                        "sqlDialect": "tree",
                        "device": "root.rdx.d1",
                        "measurements": ["temp", "cnt", "ok", "label"],
                        "columnType": ["DOUBLE", "INT64", "BOOLEAN", "TEXT"],
                        "timeColumnPosition": 0,
                        "preSql": ["CREATE DATABASE root.rdx"]
                    }
                }
            }
        }
    });
    assert_ok(
        "live iotdb write",
        &run_job(&dir, "iot_write.json", &iot_write),
    );

    // 2. iotdbreader tree model via REST API v2 query
    let iot_out = dir.path().join("iot_out");
    let iot_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "iotdbreader",
                    "parameter": {
                        "endpoint": "http://127.0.0.1:28081",
                        "username": "root",
                        "password": "root",
                        "sqlDialect": "tree",
                        "device": "root.rdx.d1",
                        "measurements": ["temp", "cnt", "ok", "label"],
                        "where": "cnt >= 10",
                        "timeColumnPosition": 0
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": iot_out.to_string_lossy(),
                        "fileName": "series",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live iotdb read",
        &run_job(&dir, "iot_read.json", &iot_read),
    );
    let dumped = fs::read_to_string(iot_out.join("series.txt")).expect("read series.txt");
    let mut lines: Vec<&str> = dumped.lines().collect();
    lines.sort_unstable();
    assert_eq!(
        lines,
        vec![
            "1767225601000,21.5,10,true,sensor-a",
            "1767225602000,22.25,20,false,sensor-b",
        ],
        "unexpected iotdb output:\n{dumped}"
    );

    // 3. Wrong password must fail closed
    let bad_auth = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "iotdbreader",
                    "parameter": {
                        "endpoint": "http://127.0.0.1:28081",
                        "username": "root",
                        "password": "wrongpass",
                        "sqlDialect": "tree",
                        "device": "root.rdx.d1",
                        "measurements": ["temp"]
                    }
                },
                "writer": { "name": "streamwriter", "parameter": { "print": true } }
            }
        }
    });
    assert_fail_closed(
        "live iotdb bad password",
        &run_job(&dir, "iot_bad_auth.json", &bad_auth),
    );
}

#[test]
#[ignore = "requires local Docker E2E Batch 5 stack (run ./docker/run-live-e2e-batch5.sh)"]
fn live_docker_duckdb_cli_roundtrip_and_rdbms_dispatch() {
    let dir = TempDir::new().expect("tempdir");

    let data_dir = std::env::var("DUCKDB_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../docker/.duckdb-data")
        });
    fs::create_dir_all(&data_dir).expect("ensure DUCKDB_DATA_DIR");
    let data_dir = fs::canonicalize(&data_dir).expect("canonicalize DUCKDB_DATA_DIR");

    let wrapper = data_dir.join("duckdb_wrapper.sh");
    let wrapper_body = format!(
        "#!/bin/sh\nexec docker run --rm --memory=128m -v \"{}:{}\" docker.1ms.run/duckdb/duckdb:latest /duckdb \"$@\"\n",
        data_dir.display(),
        data_dir.display()
    );
    fs::write(&wrapper, wrapper_body).expect("write duckdb wrapper");
    let mut perms = fs::metadata(&wrapper).expect("stat wrapper").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&wrapper, perms).expect("chmod wrapper");

    let db_path = data_dir.join("live.duckdb");
    let jdbc = format!("jdbc:duckdb:{}", db_path.display());

    let seed_csv = dir.path().join("duck_seed.csv");
    fs::write(&seed_csv, "1,alpha,1.5,true\n2,beta,2.25,false\n").expect("write duck seed csv");

    // 1. duckdbwriter with preSql DDL
    let duck_write = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "txtfilereader",
                    "parameter": {
                        "path": [seed_csv.to_string_lossy()],
                        "fieldDelimiter": ",",
                        "encoding": "UTF-8",
                        "column": [
                            { "index": 0, "type": "long" },
                            { "index": 1, "type": "string" },
                            { "index": 2, "type": "double" },
                            { "index": 3, "type": "bool" }
                        ]
                    }
                },
                "writer": {
                    "name": "duckdbwriter",
                    "parameter": {
                        "duckdbBin": wrapper.to_string_lossy(),
                        "column": ["id", "name", "score", "active"],
                        "preSql": [
                            "DROP TABLE IF EXISTS live_duck",
                            "CREATE TABLE live_duck (id BIGINT, name VARCHAR, score DOUBLE, active BOOLEAN)"
                        ],
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_duck"] }]
                    }
                }
            }
        }
    });
    assert_ok(
        "live duckdb write",
        &run_job(&dir, "duck_write.json", &duck_write),
    );

    // 2. duckdbreader with WHERE -> txtfilewriter
    let duck_out = dir.path().join("duck_out");
    let duck_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "duckdbreader",
                    "parameter": {
                        "duckdbBin": wrapper.to_string_lossy(),
                        "column": ["id", "name", "score", "active"],
                        "where": "id = 1",
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_duck"] }]
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": duck_out.to_string_lossy(),
                        "fileName": "duck",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live duckdb read",
        &run_job(&dir, "duck_read.json", &duck_read),
    );
    let csv = fs::read_to_string(duck_out.join("duck.txt")).expect("read duck.txt");
    assert_eq!(csv, "1,alpha,1.5,true\n");

    // 3. Generic rdbmswriter -> rdbmsreader dispatch on jdbc:duckdb:
    let rdbms_write = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column": [
                            { "value": 3, "type": "long" },
                            { "value": "rdbms-duck", "type": "string" },
                            { "value": 3.75, "type": "double" },
                            { "value": true, "type": "bool" }
                        ],
                        "sliceRecordCount": 1
                    }
                },
                "writer": {
                    "name": "rdbmswriter",
                    "parameter": {
                        "duckdbBin": wrapper.to_string_lossy(),
                        "column": ["id", "name", "score", "active"],
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_duck"] }]
                    }
                }
            }
        }
    });
    assert_ok(
        "live rdbms duckdb write",
        &run_job(&dir, "rdbms_duck_write.json", &rdbms_write),
    );

    let rdbms_out = dir.path().join("rdbms_duck_out");
    let rdbms_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "rdbmsreader",
                    "parameter": {
                        "duckdbBin": wrapper.to_string_lossy(),
                        "column": ["id", "name"],
                        "connection": [{
                            "jdbcUrl": jdbc,
                            "querySql": ["SELECT id, name FROM live_duck ORDER BY id"]
                        }]
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": rdbms_out.to_string_lossy(),
                        "fileName": "all",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live rdbms duckdb read",
        &run_job(&dir, "rdbms_duck_read.json", &rdbms_read),
    );
    let all_csv = fs::read_to_string(rdbms_out.join("all.txt")).expect("read all.txt");
    assert_eq!(all_csv, "1,alpha\n2,beta\n3,rdbms-duck\n");

    // 4. Missing table must fail closed
    let missing = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "duckdbreader",
                    "parameter": {
                        "duckdbBin": wrapper.to_string_lossy(),
                        "column": ["id"],
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_no_such_table"] }]
                    }
                },
                "writer": { "name": "streamwriter", "parameter": { "print": true } }
            }
        }
    });
    assert_fail_closed(
        "live duckdb missing table",
        &run_job(&dir, "duck_missing.json", &missing),
    );
}
