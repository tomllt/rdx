//! Live local Docker E2E tests (Batch 2) against low-resource containers:
//! - `mariadb:11.4` (`127.0.0.1:23306`, `rdx`/`rdxpass`/`rdxdb`)
//! - `mongo:7` (`127.0.0.1:27017`, standalone unauthenticated `OP_MSG`)
//! - `influxdb:2.7-alpine` (`127.0.0.1:28086`, org `rdxorg`, bucket `rdxbucket`, token `rdx-live-e2e-token`)
//! - `rustfs/rustfs:latest` (`127.0.0.1:29000`, `rdxaccess`/`rdxsecret123`, S3-compatible path-style)
//!
//! Run via `./docker/run-live-e2e-batch2.sh`. Marked `#[ignore]` so offline `cargo test`
//! stays fast and never requires Docker.

use std::fs;
use std::process::Command;

use rdx_s3::{S3Client, S3Config};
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
#[ignore = "requires local Docker E2E Batch 2 stack (run ./docker/run-live-e2e-batch2.sh)"]
fn live_docker_mariadb_mysql_doris_and_rdbms_roundtrip() {
    let dir = TempDir::new().expect("tempdir");
    let jdbc = "jdbc:mysql://127.0.0.1:23306/rdxdb";

    // 1. mysqlwriter insert with preSql DDL
    let mysql_insert = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column": [
                            { "value": 1, "type": "long" },
                            { "value": "alice", "type": "string" },
                            { "value": 3.5, "type": "double" },
                            { "value": true, "type": "bool" }
                        ],
                        "sliceRecordCount": 1
                    }
                },
                "writer": {
                    "name": "mysqlwriter",
                    "parameter": {
                        "username": "rdx",
                        "password": "rdxpass",
                        "column": ["id", "name", "score", "active"],
                        "writeMode": "insert",
                        "preSql": [
                            "DROP TABLE IF EXISTS live_mysql_items;",
                            "CREATE TABLE live_mysql_items (id BIGINT PRIMARY KEY, name VARCHAR(64), score DOUBLE, active BOOLEAN);"
                        ],
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_mysql_items"] }]
                    }
                }
            }
        }
    });
    assert_ok(
        "live mysql insert",
        &run_job(&dir, "mysql_insert.json", &mysql_insert),
    );

    // 2. mysqlwriter replace existing row
    let mysql_replace = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column": [
                            { "value": 1, "type": "long" },
                            { "value": "alice-replaced", "type": "string" },
                            { "value": 8.75, "type": "double" },
                            { "value": false, "type": "bool" }
                        ],
                        "sliceRecordCount": 1
                    }
                },
                "writer": {
                    "name": "mysqlwriter",
                    "parameter": {
                        "username": "rdx",
                        "password": "rdxpass",
                        "column": ["id", "name", "score", "active"],
                        "writeMode": "replace",
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_mysql_items"] }]
                    }
                }
            }
        }
    });
    assert_ok(
        "live mysql replace",
        &run_job(&dir, "mysql_replace.json", &mysql_replace),
    );

    // 3. mysqlreader with WHERE -> txtfilewriter
    let mysql_out = dir.path().join("mysql_out");
    let mysql_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "mysqlreader",
                    "parameter": {
                        "username": "rdx",
                        "password": "rdxpass",
                        "column": ["id", "name", "score", "active"],
                        "where": "id = 1",
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_mysql_items"] }]
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": mysql_out.to_string_lossy(),
                        "fileName": "items",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live mysql read",
        &run_job(&dir, "mysql_read.json", &mysql_read),
    );
    let mysql_csv = fs::read_to_string(mysql_out.join("items.txt")).expect("read items.txt");
    assert!(
        mysql_csv == "1,alice-replaced,8.75,0\n" || mysql_csv == "1,alice-replaced,8.75,false\n",
        "unexpected mysql row:\n{mysql_csv}"
    );

    // 4. dorisreader (MySQL wire protocol) reading live_mysql_items
    let doris_out = dir.path().join("doris_out");
    let doris_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "dorisreader",
                    "parameter": {
                        "username": "rdx",
                        "password": "rdxpass",
                        "column": ["id", "name", "score", "active"],
                        "where": "id = 1",
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_mysql_items"] }]
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": doris_out.to_string_lossy(),
                        "fileName": "doris",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live dorisreader read",
        &run_job(&dir, "doris_read.json", &doris_read),
    );
    let doris_csv = fs::read_to_string(doris_out.join("doris.txt")).expect("read doris.txt");
    assert_eq!(doris_csv, mysql_csv);

    // 5. Generic rdbmswriter -> rdbmsreader dispatch on jdbc:mysql:
    let rdbms_write = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column": [
                            { "value": 2, "type": "long" },
                            { "value": "rdbms-mysql", "type": "string" },
                            { "value": 4.25, "type": "double" },
                            { "value": true, "type": "bool" }
                        ],
                        "sliceRecordCount": 1
                    }
                },
                "writer": {
                    "name": "rdbmswriter",
                    "parameter": {
                        "username": "rdx",
                        "password": "rdxpass",
                        "column": ["id", "name", "score", "active"],
                        "writeMode": "insert",
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_mysql_items"] }]
                    }
                }
            }
        }
    });
    assert_ok(
        "live rdbms mysql write",
        &run_job(&dir, "rdbms_mysql_write.json", &rdbms_write),
    );

    let rdbms_out = dir.path().join("rdbms_mysql_out");
    let rdbms_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "rdbmsreader",
                    "parameter": {
                        "username": "rdx",
                        "password": "rdxpass",
                        "column": ["id", "name"],
                        "connection": [{
                            "jdbcUrl": jdbc,
                            "querySql": ["SELECT id, name FROM live_mysql_items ORDER BY id"]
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
        "live rdbms mysql read",
        &run_job(&dir, "rdbms_mysql_read.json", &rdbms_read),
    );
    let rdbms_csv = fs::read_to_string(rdbms_out.join("all.txt")).expect("read all.txt");
    assert_eq!(rdbms_csv, "1,alice-replaced\n2,rdbms-mysql\n");

    // 6. Wrong password must fail closed
    let bad_auth = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "mysqlreader",
                    "parameter": {
                        "username": "rdx",
                        "password": "wrongpass",
                        "column": ["id", "name"],
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_mysql_items"] }]
                    }
                },
                "writer": { "name": "streamwriter", "parameter": { "print": true } }
            }
        }
    });
    assert_fail_closed(
        "live mysql bad password",
        &run_job(&dir, "mysql_bad_auth.json", &bad_auth),
    );
}

#[test]
#[ignore = "requires local Docker E2E Batch 2 stack (run ./docker/run-live-e2e-batch2.sh)"]
fn live_docker_mongodb_insert_upsert_isdrop_and_cursor_read() {
    let dir = TempDir::new().expect("tempdir");

    // Prepare 5 distinct rows via CSV -> txtfilereader -> mongodbwriter
    let seed_csv = dir.path().join("mongo_seed.csv");
    fs::write(
        &seed_csv,
        "1,alpha,1.5,true\n2,beta,2.5,true\n3,gamma,3.5,false\n4,delta,4.5,true\n5,epsilon,5.5,true\n",
    )
    .expect("write mongo seed csv");

    // 1. Insert 5 docs with isDrop: true (tests NamespaceNotFound handling on fresh collection)
    let mongo_insert = json!({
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
                    "name": "mongodbwriter",
                    "parameter": {
                        "address": ["127.0.0.1:27017"],
                        "dbName": "rdxdb",
                        "collectionName": "live_items",
                        "isDrop": true,
                        "writeMode": "insert",
                        "column": [
                            { "name": "item_id", "type": "long" },
                            { "name": "meta.tag", "type": "string" },
                            { "name": "score", "type": "double" },
                            { "name": "active", "type": "bool" }
                        ]
                    }
                }
            }
        }
    });
    assert_ok(
        "live mongodb insert (with isDrop)",
        &run_job(&dir, "mongo_insert.json", &mongo_insert),
    );

    // 2. Update item_id=2 and upsert new item_id=6
    let upsert_csv = dir.path().join("mongo_upsert.csv");
    fs::write(&upsert_csv, "2,updated,9.25,true\n6,upserted,6.75,true\n")
        .expect("write mongo upsert csv");

    let mongo_upsert = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "txtfilereader",
                    "parameter": {
                        "path": [upsert_csv.to_string_lossy()],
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
                    "name": "mongodbwriter",
                    "parameter": {
                        "address": ["127.0.0.1:27017"],
                        "dbName": "rdxdb",
                        "collectionName": "live_items",
                        "writeMode": "update",
                        "upsertInfo": {
                            "isUpsert": true,
                            "upsertKey": "item_id"
                        },
                        "column": [
                            { "name": "item_id", "type": "long" },
                            { "name": "meta.tag", "type": "string" },
                            { "name": "score", "type": "double" },
                            { "name": "active", "type": "bool" }
                        ]
                    }
                }
            }
        }
    });
    assert_ok(
        "live mongodb upsert",
        &run_job(&dir, "mongo_upsert.json", &mongo_upsert),
    );

    // 3. Read back with batchSize: 2 (forces find + getMore cursor pagination) and query filter
    let mongo_out = dir.path().join("mongo_out");
    let mongo_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "mongodbreader",
                    "parameter": {
                        "address": ["127.0.0.1:27017"],
                        "dbName": "rdxdb",
                        "collectionName": "live_items",
                        "batchSize": 2,
                        "query": "{\"active\": true}",
                        "column": [
                            { "name": "item_id", "type": "long" },
                            { "name": "meta.tag", "type": "string" },
                            { "name": "score", "type": "double" },
                            { "name": "active", "type": "bool" }
                        ]
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": mongo_out.to_string_lossy(),
                        "fileName": "docs",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live mongodb cursor read",
        &run_job(&dir, "mongo_read.json", &mongo_read),
    );
    let dumped = fs::read_to_string(mongo_out.join("docs.txt")).expect("read docs.txt");
    let mut lines: Vec<&str> = dumped.lines().collect();
    lines.sort_unstable();
    assert_eq!(
        lines,
        vec![
            "1,alpha,1.5,true",
            "2,updated,9.25,true",
            "4,delta,4.5,true",
            "5,epsilon,5.5,true",
            "6,upserted,6.75,true",
        ],
        "unexpected mongodb docs:\n{dumped}"
    );
}

#[test]
#[ignore = "requires local Docker E2E Batch 2 stack (run ./docker/run-live-e2e-batch2.sh)"]
fn live_docker_influxdb2_line_protocol_flux_and_auth_fail_closed() {
    let dir = TempDir::new().expect("tempdir");

    let seed_csv = dir.path().join("influx_seed.csv");
    fs::write(
        &seed_csv,
        "2026-01-01T00:00:01Z,node-a,42.5,true\n2026-01-01T00:00:02Z,node-b,36.25,false\n",
    )
    .expect("write influx seed csv");

    // 1. Write 2 timestamped points via influxdb2writer (Line Protocol + static tag)
    let write_job = json!({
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
                            { "index": 0, "type": "string" },
                            { "index": 1, "type": "string" },
                            { "index": 2, "type": "double" },
                            { "index": 3, "type": "bool" }
                        ]
                    }
                },
                "writer": {
                    "name": "influxdb2writer",
                    "parameter": {
                        "endpoint": "http://127.0.0.1:28086",
                        "org": "rdxorg",
                        "bucket": "rdxbucket",
                        "token": "rdx-live-e2e-token",
                        "measurement": "live_metrics",
                        "column": ["ts", "host", "temp", "ok"],
                        "tagColumns": ["host"],
                        "tags": { "env": "e2e" },
                        "timeColumn": "ts",
                        "precision": "ms"
                    }
                }
            }
        }
    });
    assert_ok(
        "live influxdb2 write",
        &run_job(&dir, "influx_write.json", &write_job),
    );

    // 2. Query back via Flux + Annotated CSV parser
    let out_dir = dir.path().join("influx_out");
    let read_job = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "influxdb2reader",
                    "parameter": {
                        "endpoint": "http://127.0.0.1:28086",
                        "org": "rdxorg",
                        "bucket": "rdxbucket",
                        "token": "rdx-live-e2e-token",
                        "measurement": ["live_metrics"],
                        "range": ["2025-12-31T00:00:00Z", "2026-01-02T00:00:00Z"],
                        "column": ["host", "env", "temp", "ok"]
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": out_dir.to_string_lossy(),
                        "fileName": "metrics",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live influxdb2 read",
        &run_job(&dir, "influx_read.json", &read_job),
    );
    let dumped = fs::read_to_string(out_dir.join("metrics.txt")).expect("read metrics.txt");
    let mut lines: Vec<&str> = dumped.lines().collect();
    lines.sort_unstable();
    assert_eq!(
        lines,
        vec!["node-a,e2e,42.5,true", "node-b,e2e,36.25,false"],
        "unexpected influxdb2 output:\n{dumped}"
    );

    // 3. Invalid token must fail closed
    let bad_token = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "influxdb2reader",
                    "parameter": {
                        "endpoint": "http://127.0.0.1:28086",
                        "org": "rdxorg",
                        "bucket": "rdxbucket",
                        "token": "bad-token",
                        "measurement": ["live_metrics"],
                        "range": ["2025-12-31T00:00:00Z", "2026-01-02T00:00:00Z"],
                        "column": ["host", "temp"]
                    }
                },
                "writer": { "name": "streamwriter", "parameter": { "print": true } }
            }
        }
    });
    assert_fail_closed(
        "live influxdb2 bad token",
        &run_job(&dir, "influx_bad_token.json", &bad_token),
    );
}

#[test]
#[ignore = "requires local Docker E2E Batch 2 stack (run ./docker/run-live-e2e-batch2.sh)"]
fn live_docker_s3_rustfs_gzip_wildcard_and_auth_fail_closed() {
    let dir = TempDir::new().expect("tempdir");

    // 0. Create bucket rdx-e2e-bucket on RustFS via SigV4 PUT /rdx-e2e-bucket
    let s3_client = S3Client::new(S3Config {
        endpoint: Some("http://127.0.0.1:29000".to_owned()),
        region: "us-east-1".to_owned(),
        bucket: "rdx-e2e-bucket".to_owned(),
        access_id: "rdxaccess".to_owned(),
        access_key: "rdxsecret123".to_owned(),
        session_token: None,
        path_style: true,
    })
    .expect("build S3Client");
    s3_client
        .put_object("", Vec::new(), "application/octet-stream")
        .expect("create bucket rdx-e2e-bucket on RustFS");

    // Prepare 2 CSV rows
    let seed_csv = dir.path().join("orders_seed.csv");
    fs::write(&seed_csv, "101,book,19.5\n102,pen,2.25\n").expect("write orders seed csv");

    // 1. Write gzip-compressed CSV via s3writer (truncate)
    let s3_write = json!({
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
                            { "index": 2, "type": "double" }
                        ]
                    }
                },
                "writer": {
                    "name": "s3writer",
                    "parameter": {
                        "endpoint": "http://127.0.0.1:29000",
                        "region": "us-east-1",
                        "accessId": "rdxaccess",
                        "accessKey": "rdxsecret123",
                        "bucket": "rdx-e2e-bucket",
                        "object": "live/orders.csv",
                        "pathStyleAccessEnabled": true,
                        "fileFormat": "csv",
                        "compress": "gzip",
                        "writeMode": "truncate",
                        "fieldDelimiter": ",",
                        "encoding": "UTF-8"
                    }
                }
            }
        }
    });
    assert_ok(
        "live s3 rustfs write gzip",
        &run_job(&dir, "s3_write.json", &s3_write),
    );

    // 2. nonConflict on existing object must fail closed
    let s3_conflict = json!({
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
                            { "index": 2, "type": "double" }
                        ]
                    }
                },
                "writer": {
                    "name": "s3writer",
                    "parameter": {
                        "endpoint": "http://127.0.0.1:29000",
                        "region": "us-east-1",
                        "accessId": "rdxaccess",
                        "accessKey": "rdxsecret123",
                        "bucket": "rdx-e2e-bucket",
                        "object": "live/orders.csv",
                        "pathStyleAccessEnabled": true,
                        "fileFormat": "csv",
                        "compress": "gzip",
                        "writeMode": "nonConflict",
                        "fieldDelimiter": ",",
                        "encoding": "UTF-8"
                    }
                }
            }
        }
    });
    assert_fail_closed(
        "live s3 nonConflict",
        &run_job(&dir, "s3_conflict.json", &s3_conflict),
    );

    // 3. s3reader wildcard ListObjectsV2 + gzip decompression
    let s3_out = dir.path().join("s3_out");
    let s3_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "s3reader",
                    "parameter": {
                        "endpoint": "http://127.0.0.1:29000",
                        "region": "us-east-1",
                        "accessId": "rdxaccess",
                        "accessKey": "rdxsecret123",
                        "bucket": "rdx-e2e-bucket",
                        "object": ["live/*.gz"],
                        "pathStyleAccessEnabled": true,
                        "fileFormat": "csv",
                        "compress": "gzip",
                        "fieldDelimiter": ",",
                        "encoding": "UTF-8",
                        "column": [
                            { "index": 0, "type": "long" },
                            { "index": 1, "type": "string" },
                            { "index": 2, "type": "double" }
                        ]
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": s3_out.to_string_lossy(),
                        "fileName": "orders",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live s3 rustfs wildcard read",
        &run_job(&dir, "s3_read.json", &s3_read),
    );
    let dumped = fs::read_to_string(s3_out.join("orders.txt")).expect("read orders.txt");
    assert_eq!(dumped, "101,book,19.5\n102,pen,2.25\n");

    // 4. Bad secret key must fail closed
    let bad_auth = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "s3reader",
                    "parameter": {
                        "endpoint": "http://127.0.0.1:29000",
                        "region": "us-east-1",
                        "accessId": "rdxaccess",
                        "accessKey": "wrongsecret",
                        "bucket": "rdx-e2e-bucket",
                        "object": ["live/*.gz"],
                        "pathStyleAccessEnabled": true,
                        "compress": "gzip",
                        "fieldDelimiter": ",",
                        "column": [
                            { "index": 0, "type": "long" },
                            { "index": 1, "type": "string" },
                            { "index": 2, "type": "double" }
                        ]
                    }
                },
                "writer": { "name": "streamwriter", "parameter": { "print": true } }
            }
        }
    });
    assert_fail_closed(
        "live s3 bad secret key",
        &run_job(&dir, "s3_bad_auth.json", &bad_auth),
    );
}
