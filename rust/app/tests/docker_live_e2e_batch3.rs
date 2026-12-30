//! Live local Docker E2E tests (Batch 3) against low-resource containers:
//! - `alpine:3.20` + `py3-pyftpdlib` (`127.0.0.1:22121`, PASV `21100-21110`, `rdx`/`rdxpass`)
//! - `clickhouse/clickhouse-server:24.8-alpine` (`127.0.0.1:28123`, `rdx`/`rdxpass`/`rdxdb`)
//! - `elasticsearch:8.15.3` (`127.0.0.1:29200`, single-node, security disabled)
//!
//! Run via `./docker/run-live-e2e-batch3.sh`. Marked `#[ignore]` so offline `cargo test`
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
#[ignore = "requires local Docker E2E Batch 3 stack (run ./docker/run-live-e2e-batch3.sh)"]
fn live_docker_ftp_truncate_append_nonconflict_and_auth_fail_closed() {
    let dir = TempDir::new().expect("tempdir");

    let seed_csv = dir.path().join("ftp_seed.csv");
    fs::write(&seed_csv, "1,alpha,10.5\n2,beta,20.25\n").expect("write ftp seed csv");
    let append_csv = dir.path().join("ftp_append.csv");
    fs::write(&append_csv, "3,gamma,30.75\n").expect("write ftp append csv");

    // 1. ftpwriter truncate (MKD + PASV + STOR)
    let ftp_write = json!({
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
                    "name": "ftpwriter",
                    "parameter": {
                        "protocol": "ftp",
                        "host": "127.0.0.1",
                        "port": 22121,
                        "username": "rdx",
                        "password": "rdxpass",
                        "connectPattern": "PASV",
                        "path": "/upload",
                        "fileName": "orders",
                        "fileFormat": "csv",
                        "writeMode": "truncate",
                        "fieldDelimiter": ",",
                        "encoding": "UTF-8"
                    }
                }
            }
        }
    });
    assert_ok(
        "live ftp truncate write",
        &run_job(&dir, "ftp_write.json", &ftp_write),
    );

    // 2. nonConflict against existing /upload/orders.csv must fail closed
    let ftp_conflict = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "txtfilereader",
                    "parameter": {
                        "path": [append_csv.to_string_lossy()],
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
                    "name": "ftpwriter",
                    "parameter": {
                        "protocol": "ftp",
                        "host": "127.0.0.1",
                        "port": 22121,
                        "username": "rdx",
                        "password": "rdxpass",
                        "connectPattern": "PASV",
                        "path": "/upload",
                        "fileName": "orders",
                        "fileFormat": "csv",
                        "writeMode": "nonConflict",
                        "fieldDelimiter": ",",
                        "encoding": "UTF-8"
                    }
                }
            }
        }
    });
    assert_fail_closed(
        "live ftp nonConflict",
        &run_job(&dir, "ftp_conflict.json", &ftp_conflict),
    );

    // 3. ftpwriter append (APPE)
    let ftp_append = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "txtfilereader",
                    "parameter": {
                        "path": [append_csv.to_string_lossy()],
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
                    "name": "ftpwriter",
                    "parameter": {
                        "protocol": "ftp",
                        "host": "127.0.0.1",
                        "port": 22121,
                        "username": "rdx",
                        "password": "rdxpass",
                        "connectPattern": "PASV",
                        "path": "/upload",
                        "fileName": "orders",
                        "fileFormat": "csv",
                        "writeMode": "append",
                        "fieldDelimiter": ",",
                        "encoding": "UTF-8"
                    }
                }
            }
        }
    });
    assert_ok(
        "live ftp append write",
        &run_job(&dir, "ftp_append.json", &ftp_append),
    );

    // 4. ftpreader wildcard NLST + RETR over PASV
    let out_dir = dir.path().join("ftp_out");
    let ftp_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "ftpreader",
                    "parameter": {
                        "protocol": "ftp",
                        "host": "127.0.0.1",
                        "port": 22121,
                        "username": "rdx",
                        "password": "rdxpass",
                        "connectPattern": "PASV",
                        "path": ["/upload/*.csv"],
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
                        "path": out_dir.to_string_lossy(),
                        "fileName": "orders",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live ftp wildcard read",
        &run_job(&dir, "ftp_read.json", &ftp_read),
    );
    let dumped = fs::read_to_string(out_dir.join("orders.txt")).expect("read orders.txt");
    assert_eq!(dumped, "1,alpha,10.5\n2,beta,20.25\n3,gamma,30.75\n");

    // 5. Wrong password must fail closed
    let bad_auth = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "ftpreader",
                    "parameter": {
                        "protocol": "ftp",
                        "host": "127.0.0.1",
                        "port": 22121,
                        "username": "rdx",
                        "password": "wrongpass",
                        "path": ["/upload/*.csv"],
                        "column": [{ "index": 0, "type": "string" }]
                    }
                },
                "writer": { "name": "streamwriter", "parameter": { "print": true } }
            }
        }
    });
    assert_fail_closed(
        "live ftp bad password",
        &run_job(&dir, "ftp_bad_auth.json", &bad_auth),
    );
}

#[test]
#[ignore = "requires local Docker E2E Batch 3 stack (run ./docker/run-live-e2e-batch3.sh)"]
fn live_docker_clickhouse_http_jsoneachrow_and_rdbms_dispatch() {
    let dir = TempDir::new().expect("tempdir");
    let jdbc = "jdbc:clickhouse://127.0.0.1:28123/rdxdb";

    let seed_csv = dir.path().join("ch_seed.csv");
    fs::write(&seed_csv, "1,alpha,1.5,true\n2,beta,2.25,false\n").expect("write ch seed csv");

    // 1. clickhousewriter with preSql DDL + JSONEachRow batch insert
    let ch_write = json!({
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
                    "name": "clickhousewriter",
                    "parameter": {
                        "username": "rdx",
                        "password": "rdxpass",
                        "column": ["id", "name", "score", "active"],
                        "batchSize": 100,
                        "preSql": [
                            "DROP TABLE IF EXISTS live_ch_items",
                            "CREATE TABLE live_ch_items (id Int64, name String, score Float64, active Bool) ENGINE = MergeTree() ORDER BY id"
                        ],
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_ch_items"] }]
                    }
                }
            }
        }
    });
    assert_ok(
        "live clickhouse write",
        &run_job(&dir, "ch_write.json", &ch_write),
    );

    // 2. clickhousereader with WHERE -> txtfilewriter
    let ch_out = dir.path().join("ch_out");
    let ch_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "clickhousereader",
                    "parameter": {
                        "username": "rdx",
                        "password": "rdxpass",
                        "column": ["id", "name", "score", "active"],
                        "where": "id = 1",
                        "fetchSize": 100,
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_ch_items"] }]
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": ch_out.to_string_lossy(),
                        "fileName": "items",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live clickhouse read",
        &run_job(&dir, "ch_read.json", &ch_read),
    );
    let ch_csv = fs::read_to_string(ch_out.join("items.txt")).expect("read items.txt");
    assert_eq!(ch_csv, "1,alpha,1.5,true\n");

    // 3. Generic rdbmswriter -> rdbmsreader dispatch on jdbc:clickhouse:
    let rdbms_write = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column": [
                            { "value": 3, "type": "long" },
                            { "value": "rdbms-ch", "type": "string" },
                            { "value": 3.75, "type": "double" },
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
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_ch_items"] }]
                    }
                }
            }
        }
    });
    assert_ok(
        "live rdbms clickhouse write",
        &run_job(&dir, "rdbms_ch_write.json", &rdbms_write),
    );

    let rdbms_out = dir.path().join("rdbms_ch_out");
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
                            "querySql": ["SELECT id, name FROM live_ch_items ORDER BY id"]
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
        "live rdbms clickhouse read",
        &run_job(&dir, "rdbms_ch_read.json", &rdbms_read),
    );
    let all_csv = fs::read_to_string(rdbms_out.join("all.txt")).expect("read all.txt");
    assert_eq!(all_csv, "1,alpha\n2,beta\n3,rdbms-ch\n");

    // 4. Wrong password must fail closed
    let bad_auth = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "clickhousereader",
                    "parameter": {
                        "username": "rdx",
                        "password": "wrongpass",
                        "column": ["id", "name"],
                        "connection": [{ "jdbcUrl": jdbc, "table": ["live_ch_items"] }]
                    }
                },
                "writer": { "name": "streamwriter", "parameter": { "print": true } }
            }
        }
    });
    assert_fail_closed(
        "live clickhouse bad password",
        &run_job(&dir, "ch_bad_auth.json", &bad_auth),
    );
}

#[test]
#[ignore = "requires local Docker E2E Batch 3 stack (run ./docker/run-live-e2e-batch3.sh)"]
fn live_docker_elasticsearch_bulk_refresh_and_scroll_read() {
    let dir = TempDir::new().expect("tempdir");
    let endpoint = "http://127.0.0.1:29200";

    let seed_csv = dir.path().join("es_seed.csv");
    fs::write(
        &seed_csv,
        "doc-1,alpha,10,1.5,true\ndoc-2,beta,20,2.5,true\ndoc-3,gamma,30,3.5,false\ndoc-4,delta,40,4.5,true\ndoc-5,epsilon,50,5.5,true\n",
    )
    .expect("write es seed csv");

    // 1. elasticsearchwriter index (cleanup + mapping creation + bulk index)
    let es_write = json!({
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
                            { "index": 2, "type": "long" },
                            { "index": 3, "type": "double" },
                            { "index": 4, "type": "bool" }
                        ]
                    }
                },
                "writer": {
                    "name": "elasticsearchwriter",
                    "parameter": {
                        "endpoint": endpoint,
                        "index": "rdx_live_items",
                        "cleanup": true,
                        "actionType": "index",
                        "batchSize": 100,
                        "settings": { "number_of_shards": 1, "number_of_replicas": 0 },
                        "column": [
                            { "name": "pk", "type": "id" },
                            { "name": "title", "type": "keyword" },
                            { "name": "count", "type": "long" },
                            { "name": "score", "type": "double" },
                            { "name": "active", "type": "boolean" }
                        ]
                    }
                }
            }
        }
    });
    assert_ok(
        "live es bulk index",
        &run_job(&dir, "es_write.json", &es_write),
    );

    // 2. Partial update via actionType: update + doc_as_upsert
    let update_csv = dir.path().join("es_update.csv");
    fs::write(&update_csv, "doc-2,updated\n").expect("write es update csv");
    let es_update = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "txtfilereader",
                    "parameter": {
                        "path": [update_csv.to_string_lossy()],
                        "fieldDelimiter": ",",
                        "encoding": "UTF-8",
                        "column": [
                            { "index": 0, "type": "string" },
                            { "index": 1, "type": "string" }
                        ]
                    }
                },
                "writer": {
                    "name": "elasticsearchwriter",
                    "parameter": {
                        "endpoint": endpoint,
                        "index": "rdx_live_items",
                        "cleanup": false,
                        "actionType": "update",
                        "idColumn": "pk",
                        "column": [
                            { "name": "pk", "type": "id" },
                            { "name": "title", "type": "keyword" }
                        ]
                    }
                }
            }
        }
    });
    assert_ok(
        "live es bulk update",
        &run_job(&dir, "es_update.json", &es_update),
    );

    // Force immediate index refresh before scrolling
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .build()
        .expect("build reqwest client");
    let resp = client
        .post(format!("{endpoint}/rdx_live_items/_refresh"))
        .send()
        .expect("refresh es index");
    assert!(
        resp.status().is_success(),
        "es refresh failed: {}",
        resp.status()
    );

    // 3. elasticsearchreader with batchSize=2, scroll=1m, and term filter
    let out_dir = dir.path().join("es_out");
    let es_read = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "elasticsearchreader",
                    "parameter": {
                        "endpoint": endpoint,
                        "index": "rdx_live_items",
                        "batchSize": 2,
                        "scroll": "1m",
                        "query": { "query": { "term": { "active": true } } },
                        "column": ["_id", "title", "count", "score", "active"]
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": out_dir.to_string_lossy(),
                        "fileName": "docs",
                        "writeMode": "truncate",
                        "fieldDelimiter": ","
                    }
                }
            }
        }
    });
    assert_ok(
        "live es scroll read",
        &run_job(&dir, "es_read.json", &es_read),
    );
    let dumped = fs::read_to_string(out_dir.join("docs.txt")).expect("read docs.txt");
    let mut lines: Vec<&str> = dumped.lines().collect();
    lines.sort_unstable();
    assert_eq!(
        lines,
        vec![
            "doc-1,alpha,10,1.5,true",
            "doc-2,updated,20,2.5,true",
            "doc-4,delta,40,4.5,true",
            "doc-5,epsilon,50,5.5,true",
        ],
        "unexpected es docs:\n{dumped}"
    );

    // 4. Missing index must fail closed
    let missing_idx = json!({
        "job": {
            "setting": { "speed": { "channel": 1 } },
            "content": {
                "reader": {
                    "name": "elasticsearchreader",
                    "parameter": {
                        "endpoint": endpoint,
                        "index": "rdx_nonexistent_index_xyz",
                        "column": ["_id", "title"]
                    }
                },
                "writer": { "name": "streamwriter", "parameter": { "print": true } }
            }
        }
    });
    assert_fail_closed(
        "live es missing index",
        &run_job(&dir, "es_missing.json", &missing_idx),
    );
}
