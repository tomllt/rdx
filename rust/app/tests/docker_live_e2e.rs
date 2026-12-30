//! Live local Docker E2E tests against low-resource cached containers:
//! - `redis:7.4-alpine` (`127.0.0.1:26379`, password `rdxpass`)
//! - `postgres:16.8-alpine` (`127.0.0.1:25432`, `rdx`/`rdxpass`/`rdxdb`)
//! - `nginx:1.27-alpine` (`127.0.0.1:28080`, read-only fixtures)
//! - `apache/kafka-native:3.9.0` (`127.0.0.1:29092`, topic `rdx-live-e2e`)
//!
//! Run via `./docker/run-live-e2e.sh`. Marked `#[ignore]` so offline `cargo test`
//! stays fast and never requires Docker.

use std::fs;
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

#[test]
#[ignore = "requires local Docker E2E stack (run ./docker/run-live-e2e.sh)"]
fn live_docker_redis_roundtrip_and_auth_fail_closed() {
    let dir = TempDir::new().expect("tempdir");
    let out_dir = dir.path().join("redis_out");

    // 1. Write string key via rediswriter to live Redis 7.4 with requirepass
    let write_job = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column": [
                            { "value": "u100", "type": "string" },
                            { "value": "live-redis-ok", "type": "string" }
                        ],
                        "sliceRecordCount": 1
                    }
                },
                "writer": {
                    "name": "rediswriter",
                    "parameter": {
                        "connection": [{
                            "uri": "redis://:rdxpass@127.0.0.1:26379/0"
                        }],
                        "dataType": "string",
                        "writeMode": "overwrite",
                        "keyIndexes": [0],
                        "keyPrefix": "rdx_live:"
                    }
                }
            }
        }
    });
    let out1 = run_job(&dir, "redis_write.json", &write_job);
    assert_ok("live redis write", &out1);

    // 2. Read back via redisreader -> txtfilewriter
    let read_job = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "redisreader",
                    "parameter": {
                        "connection": [{
                            "uri": "redis://:rdxpass@127.0.0.1:26379/0",
                            "keys": ["rdx_live:*"]
                        }]
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": out_dir.to_string_lossy(),
                        "fileName": "dump",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    let out2 = run_job(&dir, "redis_read.json", &read_job);
    assert_ok("live redis read", &out2);
    let dumped = fs::read_to_string(out_dir.join("dump.txt")).expect("read dump.txt");
    assert!(
        dumped.contains("rdx_live:u100") && dumped.contains("live-redis-ok"),
        "unexpected redis dump:\n{dumped}"
    );

    // 3. Wrong password must fail closed (exit 2 + AddaxException)
    let bad_auth = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "redisreader",
                    "parameter": {
                        "connection": [{
                            "uri": "redis://:wrongpass@127.0.0.1:26379/0",
                            "keys": ["rdx_live:*"]
                        }]
                    }
                },
                "writer": { "name": "streamwriter", "parameter": { "print": true } }
            }
        }
    });
    let out3 = run_job(&dir, "redis_bad_auth.json", &bad_auth);
    assert_eq!(out3.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&out3.stdout).contains("AddaxException"),
        "expected AddaxException on wrong Redis password:\n{}",
        String::from_utf8_lossy(&out3.stdout)
    );
}

#[test]
#[ignore = "requires local Docker E2E stack (run ./docker/run-live-e2e.sh)"]
fn live_docker_postgres_typed_upsert_greenplum_and_rdbms_dispatch() {
    let dir = TempDir::new().expect("tempdir");
    let jdbc = "jdbc:postgresql://127.0.0.1:25432/rdxdb";

    // 1. Insert typed rows with preSql CREATE TABLE
    let pg_insert = json!({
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
                    "name": "postgresqlwriter",
                    "parameter": {
                        "username": "rdx",
                        "password": "rdxpass",
                        "column": ["id", "name", "score", "active"],
                        "writeMode": "insert",
                        "preSql": [
                            "DROP TABLE IF EXISTS live_items;",
                            "CREATE TABLE live_items (id BIGINT PRIMARY KEY, name TEXT, score DOUBLE PRECISION, active BOOLEAN);"
                        ],
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_items"] }]
                    }
                }
            }
        }
    });
    assert_ok(
        "live pg insert",
        &run_job(&dir, "pg_insert.json", &pg_insert),
    );

    // 2. Upsert existing primary key via writeMode: update(id)
    let pg_upsert = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column": [
                            { "value": 1, "type": "long" },
                            { "value": "alice-updated", "type": "string" },
                            { "value": 9.25, "type": "double" },
                            { "value": false, "type": "bool" }
                        ],
                        "sliceRecordCount": 1
                    }
                },
                "writer": {
                    "name": "postgresqlwriter",
                    "parameter": {
                        "username": "rdx",
                        "password": "rdxpass",
                        "column": ["id", "name", "score", "active"],
                        "writeMode": "update(id)",
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_items"] }]
                    }
                }
            }
        }
    });
    assert_ok(
        "live pg upsert",
        &run_job(&dir, "pg_upsert.json", &pg_upsert),
    );

    // 3. Read back via postgresqlreader with WHERE -> txtfilewriter
    let pg_out = dir.path().join("pg_out");
    let pg_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "postgresqlreader",
                    "parameter": {
                        "username": "rdx",
                        "password": "rdxpass",
                        "column": ["id", "name", "score", "active"],
                        "where": "id = 1",
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_items"] }]
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": pg_out.to_string_lossy(),
                        "fileName": "items",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok("live pg read", &run_job(&dir, "pg_read.json", &pg_read));
    let csv = fs::read_to_string(pg_out.join("items.txt")).expect("read items.txt");
    assert_eq!(csv, "1,alice-updated,9.25,false\n");

    // 4. greenplumwriter -> rdbmsreader dispatch against live Postgres
    let gp_write = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column": [
                            { "value": 7, "type": "long" },
                            { "value": "gp-via-pg", "type": "string" }
                        ],
                        "sliceRecordCount": 1
                    }
                },
                "writer": {
                    "name": "greenplumwriter",
                    "parameter": {
                        "username": "rdx",
                        "password": "rdxpass",
                        "column": ["id", "label"],
                        "preSql": [
                            "DROP TABLE IF EXISTS live_gp;",
                            "CREATE TABLE live_gp (id BIGINT PRIMARY KEY, label TEXT);"
                        ],
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_gp"] }]
                    }
                }
            }
        }
    });
    assert_ok(
        "live greenplum write",
        &run_job(&dir, "gp_write.json", &gp_write),
    );

    // 5. Generic rdbmswriter -> rdbmsreader dispatch
    let rdbms_write = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column": [
                            { "value": 8, "type": "long" },
                            { "value": "rdbms-dispatch", "type": "string" }
                        ],
                        "sliceRecordCount": 1
                    }
                },
                "writer": {
                    "name": "rdbmswriter",
                    "parameter": {
                        "username": "rdx",
                        "password": "rdxpass",
                        "column": ["id", "label"],
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_gp"] }]
                    }
                }
            }
        }
    });
    assert_ok(
        "live rdbms write",
        &run_job(&dir, "rdbms_write.json", &rdbms_write),
    );

    let rdbms_out = dir.path().join("rdbms_out");
    let rdbms_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "rdbmsreader",
                    "parameter": {
                        "username": "rdx",
                        "password": "rdxpass",
                        "column": ["id", "label"],
                        "connection": [{
                            "jdbcUrl": jdbc,
                            "querySql": ["SELECT id, label FROM live_gp ORDER BY id"]
                        }]
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": rdbms_out.to_string_lossy(),
                        "fileName": "gp",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live rdbms read",
        &run_job(&dir, "rdbms_read.json", &rdbms_read),
    );
    let gp_csv = fs::read_to_string(rdbms_out.join("gp.txt")).expect("read gp.txt");
    assert_eq!(gp_csv, "7,gp-via-pg\n8,rdbms-dispatch\n");
}

#[test]
#[ignore = "requires local Docker E2E stack (run ./docker/run-live-e2e.sh)"]
fn live_docker_nginx_httpreader_and_remote_http_job_fetch() {
    let dir = TempDir::new().expect("tempdir");
    let out_dir = dir.path().join("http_out");

    // 1. httpreader against live nginx:1.27-alpine
    let http_job = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "httpreader",
                    "parameter": {
                        "connection": [{
                            "url": "http://127.0.0.1:28080/api/items.json"
                        }],
                        "method": "GET",
                        "resultKey": "data",
                        "column": ["id", "name", "score"]
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": out_dir.to_string_lossy(),
                        "fileName": "items",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live nginx httpreader",
        &run_job(&dir, "http_read.json", &http_job),
    );
    let csv = fs::read_to_string(out_dir.join("items.txt")).expect("read items.txt");
    assert_eq!(csv, "1,alpha,9.5\n2,beta,8.25\n");

    // 2. Native remote HTTP job fetch from live nginx
    let out_remote = Command::new(BIN)
        .arg("http://127.0.0.1:28080/jobs/remote.json")
        .output()
        .expect("run remote job");
    assert_ok("live nginx remote job", &out_remote);
    let stdout = String::from_utf8_lossy(&out_remote.stdout);
    assert!(
        stdout.contains("from-nginx") && stdout.contains("42"),
        "unexpected remote job stdout:\n{stdout}"
    );
}

#[test]
#[ignore = "requires local Docker E2E stack (run ./docker/run-live-e2e.sh)"]
fn live_docker_kafka_json_produce_consume_roundtrip() {
    let dir = TempDir::new().expect("tempdir");
    let out_dir = dir.path().join("kafka_out");

    let write_job = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column": [
                            { "value": 101, "type": "long" },
                            { "value": "kafka-live-ok", "type": "string" }
                        ],
                        "sliceRecordCount": 2
                    }
                },
                "writer": {
                    "name": "kafkawriter",
                    "parameter": {
                        "bootstrapServers": "127.0.0.1:29092",
                        "topic": "rdx-live-e2e",
                        "format": "json",
                        "column": ["id", "msg"],
                        "batchSize": 10,
                        "acks": 1
                    }
                }
            }
        }
    });
    assert_ok(
        "live kafka write",
        &run_job(&dir, "kafka_write.json", &write_job),
    );

    let read_job = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "kafkareader",
                    "parameter": {
                        "bootstrapServers": "127.0.0.1:29092",
                        "topic": "rdx-live-e2e",
                        "partition": 0,
                        "offset": "earliest",
                        "maxMessages": 2,
                        "format": "json",
                        "column": ["id", "msg"],
                        "timeoutMs": 5000
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": out_dir.to_string_lossy(),
                        "fileName": "kafka",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live kafka read",
        &run_job(&dir, "kafka_read.json", &read_job),
    );
    let csv = fs::read_to_string(out_dir.join("kafka.txt")).expect("read kafka.txt");
    assert_eq!(csv, "101,kafka-live-ok\n101,kafka-live-ok\n");
}
