//! Live local Docker E2E tests (Batch 4):
//! - `tdengine/tdengine:latest` (`127.0.0.1:26041`, `root`/`taosdata`)
//! - `cassandra:4.1` (`127.0.0.1:29042`, single-node CQL Native Protocol v4)
//! - `tabulario/iceberg-rest:1.6.0` (`127.0.0.1:28181`, Iceberg v2 REST Catalog + shared file warehouse)
//!
//! Run via `./docker/run-live-e2e-batch4.sh`. Marked `#[ignore]` so offline `cargo test`
//! stays fast and never requires Docker.

use std::fs;
use std::process::Command;

use rdx_cassandra::{ConsistencyLevel, CqlClient};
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
#[ignore = "requires local Docker E2E Batch 4 stack (run ./docker/run-live-e2e-batch4.sh)"]
fn live_docker_tdengine_rest_sql_roundtrip_and_auth_fail_closed() {
    let dir = TempDir::new().expect("tempdir");

    let seed_csv = dir.path().join("td_seed.csv");
    fs::write(
        &seed_csv,
        "2026-01-01 00:00:01.000,12.5,10,true,sensor-a\n2026-01-01 00:00:02.000,24.25,20,false,sensor-b\n",
    )
    .expect("write tdengine seed csv");

    // 1. tdenginewriter with preSql DDL + batched INSERT
    let td_write = json!({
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
                            { "index": 1, "type": "double" },
                            { "index": 2, "type": "long" },
                            { "index": 3, "type": "bool" },
                            { "index": 4, "type": "string" }
                        ]
                    }
                },
                "writer": {
                    "name": "tdenginewriter",
                    "parameter": {
                        "endpoint": "http://127.0.0.1:26041",
                        "username": "root",
                        "password": "taosdata",
                        "database": "rdx_live",
                        "table": "live_sensors",
                        "column": ["ts", "val", "cnt", "ok", "label"],
                        "batchSize": 10,
                        "preSql": [
                            "CREATE DATABASE IF NOT EXISTS rdx_live",
                            "CREATE TABLE IF NOT EXISTS rdx_live.live_sensors (ts TIMESTAMP, val DOUBLE, cnt BIGINT, ok BOOL, label NCHAR(32))"
                        ]
                    }
                }
            }
        }
    });
    assert_ok(
        "live tdengine write",
        &run_job(&dir, "td_write.json", &td_write),
    );

    // 2. tdenginereader with WHERE -> txtfilewriter
    let td_out = dir.path().join("td_out");
    let td_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "tdenginereader",
                    "parameter": {
                        "endpoint": "http://127.0.0.1:26041",
                        "username": "root",
                        "password": "taosdata",
                        "database": "rdx_live",
                        "table": ["live_sensors"],
                        "column": ["cnt", "val", "ok", "label"],
                        "where": "cnt >= 10"
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": td_out.to_string_lossy(),
                        "fileName": "sensors",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live tdengine read",
        &run_job(&dir, "td_read.json", &td_read),
    );
    let dumped = fs::read_to_string(td_out.join("sensors.txt")).expect("read sensors.txt");
    let mut lines: Vec<&str> = dumped.lines().collect();
    lines.sort_unstable();
    assert_eq!(
        lines,
        vec!["10,12.5,true,sensor-a", "20,24.25,false,sensor-b"],
        "unexpected tdengine output:\n{dumped}"
    );

    // 3. Wrong password must fail closed
    let bad_auth = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "tdenginereader",
                    "parameter": {
                        "endpoint": "http://127.0.0.1:26041",
                        "username": "root",
                        "password": "wrongpass",
                        "database": "rdx_live",
                        "table": ["live_sensors"],
                        "column": ["cnt"]
                    }
                },
                "writer": { "name": "streamwriter", "parameter": { "print": true } }
            }
        }
    });
    assert_fail_closed(
        "live tdengine bad password",
        &run_job(&dir, "td_bad_auth.json", &bad_auth),
    );
}

#[test]
#[ignore = "requires local Docker E2E Batch 4 stack (run ./docker/run-live-e2e-batch4.sh)"]
fn live_docker_cassandra_cql_v4_batch_write_and_paged_read() {
    let dir = TempDir::new().expect("tempdir");

    // 0. Create keyspace and table via pure-Rust CQL v4 client
    let mut client = CqlClient::connect("127.0.0.1", 29042).expect("connect cassandra");
    client.startup(None, None).expect("cassandra STARTUP");
    client
        .query(
            "CREATE KEYSPACE IF NOT EXISTS rdx_live WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
            ConsistencyLevel::One,
        )
        .expect("create keyspace");
    client
        .query(
            "DROP TABLE IF EXISTS rdx_live.live_items",
            ConsistencyLevel::One,
        )
        .expect("drop old table");
    client
        .query(
            "CREATE TABLE rdx_live.live_items (id bigint PRIMARY KEY, name text, score double, active boolean)",
            ConsistencyLevel::One,
        )
        .expect("create table");

    let seed_csv = dir.path().join("cql_seed.csv");
    fs::write(
        &seed_csv,
        "1,alpha,1.5,true\n2,beta,2.5,true\n3,gamma,3.5,false\n4,delta,4.5,true\n5,epsilon,5.5,true\n",
    )
    .expect("write cassandra seed csv");

    // 1. cassandrawriter with batchSize=2 (exercises UNLOGGED BATCH + single-row tail insert)
    let cql_write = json!({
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
                    "name": "cassandrawriter",
                    "parameter": {
                        "host": "127.0.0.1",
                        "port": 29042,
                        "keyspace": "rdx_live",
                        "table": "live_items",
                        "column": ["id", "name", "score", "active"],
                        "consistencyLevel": "ONE",
                        "batchSize": 2,
                        "ttl": 3600
                    }
                }
            }
        }
    });
    assert_ok(
        "live cassandra batch write",
        &run_job(&dir, "cql_write.json", &cql_write),
    );

    // 2. cassandrareader with fetchSize=2 (forces real CQL v4 PAGING_STATE pagination)
    let cql_out = dir.path().join("cql_out");
    let cql_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "cassandrareader",
                    "parameter": {
                        "host": "127.0.0.1",
                        "port": 29042,
                        "keyspace": "rdx_live",
                        "table": "live_items",
                        "column": ["id", "name", "score", "active"],
                        "where": "active = true",
                        "allowFiltering": true,
                        "consistencyLevel": "ONE",
                        "fetchSize": 2
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": cql_out.to_string_lossy(),
                        "fileName": "items",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live cassandra paged read",
        &run_job(&dir, "cql_read.json", &cql_read),
    );
    let dumped = fs::read_to_string(cql_out.join("items.txt")).expect("read items.txt");
    let mut lines: Vec<&str> = dumped.lines().collect();
    lines.sort_unstable();
    assert_eq!(
        lines,
        vec![
            "1,alpha,1.5,true",
            "2,beta,2.5,true",
            "4,delta,4.5,true",
            "5,epsilon,5.5,true",
        ],
        "unexpected cassandra rows:\n{dumped}"
    );

    // 3. Invalid keyspace must fail closed
    let bad_ks = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "cassandrareader",
                    "parameter": {
                        "host": "127.0.0.1",
                        "port": 29042,
                        "keyspace": "rdx_no_such_ks",
                        "table": "live_items",
                        "column": ["id", "name"],
                        "consistencyLevel": "ONE"
                    }
                },
                "writer": { "name": "streamwriter", "parameter": { "print": true } }
            }
        }
    });
    assert_fail_closed(
        "live cassandra missing keyspace",
        &run_job(&dir, "cql_bad_ks.json", &bad_ks),
    );
}

#[test]
#[ignore = "requires local Docker E2E Batch 4 stack (run ./docker/run-live-e2e-batch4.sh)"]
fn live_docker_iceberg_rest_catalog_parquet_roundtrip_and_404_fail_closed() {
    let dir = TempDir::new().expect("tempdir");
    let rest_uri = "http://127.0.0.1:28181";

    // 0. Create namespace & Iceberg v2 table via live REST Catalog
    let http = reqwest::blocking::Client::builder()
        .no_proxy()
        .build()
        .expect("build reqwest client");
    let ns_resp = http
        .post(format!("{rest_uri}/v1/namespaces"))
        .header("content-type", "application/json")
        .body(json!({ "namespace": ["rdxns"] }).to_string())
        .send()
        .expect("create iceberg namespace");
    assert!(
        ns_resp.status().is_success() || ns_resp.status().as_u16() == 409,
        "create namespace failed: {} {}",
        ns_resp.status(),
        ns_resp.text().unwrap_or_default()
    );

    let tbl_payload = json!({
        "name": "items",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                { "id": 1, "name": "id", "required": false, "type": "long" },
                { "id": 2, "name": "name", "required": false, "type": "string" },
                { "id": 3, "name": "score", "required": false, "type": "double" }
            ]
        },
        "properties": { "format-version": "2" }
    });
    let tbl_resp = http
        .post(format!("{rest_uri}/v1/namespaces/rdxns/tables"))
        .header("content-type", "application/json")
        .body(tbl_payload.to_string())
        .send()
        .expect("create iceberg table");
    assert!(
        tbl_resp.status().is_success() || tbl_resp.status().as_u16() == 409,
        "create table failed: {} {}",
        tbl_resp.status(),
        tbl_resp.text().unwrap_or_default()
    );

    let seed_csv = dir.path().join("iceberg_seed.csv");
    fs::write(&seed_csv, "101,ice-alpha,9.5\n102,ice-beta,8.25\n").expect("write iceberg seed csv");

    // 1. icebergwriter using live REST catalog
    let ice_write = json!({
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
                    "name": "icebergwriter",
                    "parameter": {
                        "catalogType": "rest",
                        "uri": rest_uri,
                        "tableName": "rdxns.items",
                        "writeMode": "overwrite",
                        "column": [
                            { "name": "id", "type": "long" },
                            { "name": "name", "type": "string" },
                            { "name": "score", "type": "double" }
                        ]
                    }
                }
            }
        }
    });
    assert_ok(
        "live iceberg rest write",
        &run_job(&dir, "ice_write.json", &ice_write),
    );

    // 2. icebergreader using live REST catalog
    let ice_out = dir.path().join("ice_out");
    let ice_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "icebergreader",
                    "parameter": {
                        "catalogType": "rest",
                        "uri": rest_uri,
                        "tableName": "rdxns.items",
                        "column": ["id", "name", "score"]
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": ice_out.to_string_lossy(),
                        "fileName": "items",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live iceberg rest read",
        &run_job(&dir, "ice_read.json", &ice_read),
    );
    let dumped = fs::read_to_string(ice_out.join("items.txt")).expect("read items.txt");
    assert_eq!(dumped, "101,ice-alpha,9.5\n102,ice-beta,8.25\n");

    // 3. Nonexistent table must fail closed (HTTP 404 from live REST Catalog)
    let missing = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "icebergreader",
                    "parameter": {
                        "catalogType": "rest",
                        "uri": rest_uri,
                        "tableName": "rdxns.no_such_table",
                        "column": ["id", "name"]
                    }
                },
                "writer": { "name": "streamwriter", "parameter": { "print": true } }
            }
        }
    });
    assert_fail_closed(
        "live iceberg rest 404",
        &run_job(&dir, "ice_404.json", &missing),
    );
}
