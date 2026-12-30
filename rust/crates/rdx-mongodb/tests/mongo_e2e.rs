use std::collections::{HashMap, VecDeque};
use std::error::Error;
use std::io::Write;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_mongodb::{
    BsonDocument, BsonValue, MongoClient, MongoReaderJob, MongoReaderTask, MongoWriterJob,
    MongoWriterTask, bson_to_json, column_to_bson, decode_document, doc_get, encode_document,
    encode_op_msg, format_object_id_hex, get_dot_path, json_to_bson, parse_object_id_hex,
    read_op_msg, set_dot_path,
};
use rdx_storage::{NoopLogger, RecordEmitter, RecordStream};
use serde_json::json;

type TestResult = Result<(), Box<dyn Error>>;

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

#[derive(Default)]
struct MockState {
    collections: HashMap<(String, String), Vec<BsonDocument>>,
    cursors: HashMap<i64, VecDeque<BsonDocument>>,
    next_cursor_id: i64,
    get_more_calls: usize,
    drop_calls: usize,
}

struct MockMongoServer {
    addr: SocketAddr,
    state: Arc<Mutex<MockState>>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl MockMongoServer {
    fn start() -> Result<Self, Box<dyn Error>> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let state = Arc::new(Mutex::new(MockState::default()));
        let shutdown = Arc::new(AtomicBool::new(false));

        let state_bg = Arc::clone(&state);
        let shutdown_bg = Arc::clone(&shutdown);
        let handle = thread::spawn(move || {
            for incoming in listener.incoming() {
                if shutdown_bg.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(stream) = incoming else {
                    break;
                };
                if shutdown_bg.load(Ordering::SeqCst) {
                    break;
                }
                let conn_state = Arc::clone(&state_bg);
                thread::spawn(move || handle_connection(stream, &conn_state));
            }
        });

        Ok(Self {
            addr,
            state,
            shutdown,
            handle: Some(handle),
        })
    }

    fn address_string(&self) -> String {
        format!("{}:{}", self.addr.ip(), self.addr.port())
    }

    fn get_more_calls(&self) -> usize {
        self.state.lock().map_or(0, |s| s.get_more_calls)
    }

    fn drop_calls(&self) -> usize {
        self.state.lock().map_or(0, |s| s.drop_calls)
    }
}

impl Drop for MockMongoServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn handle_connection(mut stream: TcpStream, state: &Arc<Mutex<MockState>>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));

    let mut reply_id = 1000i32;
    while let Ok(frame) = read_op_msg(&mut stream) {
        let reply_doc = dispatch_command(&frame.body, state);
        reply_id = reply_id.wrapping_add(1);
        let Ok(bytes) = encode_op_msg(reply_id, frame.request_id, &reply_doc) else {
            break;
        };
        if stream.write_all(&bytes).is_err() || stream.flush().is_err() {
            break;
        }
    }
}

fn dispatch_command(cmd: &[(String, BsonValue)], state: &Arc<Mutex<MockState>>) -> BsonDocument {
    let db = doc_get(cmd, "$db")
        .and_then(BsonValue::as_str)
        .unwrap_or("test")
        .to_owned();

    if let Some(col) = doc_get(cmd, "insert").and_then(BsonValue::as_str) {
        if col == "force_error" {
            return error_reply(13, "not authorized on force_error");
        }
        let docs = doc_get(cmd, "documents")
            .and_then(BsonValue::as_array)
            .unwrap_or(&[]);
        let mut guard = match state.lock() {
            Ok(g) => g,
            Err(_) => return error_reply(1, "lock poisoned"),
        };
        let entry = guard.collections.entry((db, col.to_owned())).or_default();
        let mut inserted = 0i64;
        for item in docs {
            if let Some(doc) = item.as_document() {
                entry.push(doc.to_vec());
                inserted += 1;
            }
        }
        return vec![
            ("ok".to_owned(), BsonValue::Double(1.0)),
            ("n".to_owned(), BsonValue::Int64(inserted)),
        ];
    }

    if let Some(col) = doc_get(cmd, "find").and_then(BsonValue::as_str) {
        if col == "force_error" {
            return error_reply(13, "not authorized on force_error");
        }
        let filter = doc_get(cmd, "filter")
            .and_then(BsonValue::as_document)
            .unwrap_or(&[]);
        let batch_size = doc_get(cmd, "batchSize")
            .and_then(BsonValue::as_i64)
            .and_then(|v| usize::try_from(v).ok())
            .filter(|&v| v > 0)
            .unwrap_or(1000);

        let mut guard = match state.lock() {
            Ok(g) => g,
            Err(_) => return error_reply(1, "lock poisoned"),
        };
        let matched: Vec<BsonDocument> = guard
            .collections
            .get(&(db.clone(), col.to_owned()))
            .map(|docs| {
                docs.iter()
                    .filter(|doc| matches_filter(doc, filter))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();

        let mut remaining = VecDeque::from(matched);
        let mut first_batch = Vec::with_capacity(batch_size.min(remaining.len()));
        for _ in 0..batch_size {
            if let Some(doc) = remaining.pop_front() {
                first_batch.push(BsonValue::Document(doc));
            } else {
                break;
            }
        }

        let cursor_id = if remaining.is_empty() {
            0
        } else {
            guard.next_cursor_id += 1;
            let cid = guard.next_cursor_id;
            guard.cursors.insert(cid, remaining);
            cid
        };

        return vec![
            ("ok".to_owned(), BsonValue::Double(1.0)),
            (
                "cursor".to_owned(),
                BsonValue::Document(vec![
                    ("id".to_owned(), BsonValue::Int64(cursor_id)),
                    ("ns".to_owned(), BsonValue::String(format!("{db}.{col}"))),
                    ("firstBatch".to_owned(), BsonValue::Array(first_batch)),
                ]),
            ),
        ];
    }

    if let Some(cursor_id) = doc_get(cmd, "getMore").and_then(BsonValue::as_i64) {
        let col = doc_get(cmd, "collection")
            .and_then(BsonValue::as_str)
            .unwrap_or("");
        let batch_size = doc_get(cmd, "batchSize")
            .and_then(BsonValue::as_i64)
            .and_then(|v| usize::try_from(v).ok())
            .filter(|&v| v > 0)
            .unwrap_or(1000);

        let mut guard = match state.lock() {
            Ok(g) => g,
            Err(_) => return error_reply(1, "lock poisoned"),
        };
        guard.get_more_calls += 1;
        let Some(mut remaining) = guard.cursors.remove(&cursor_id) else {
            return error_reply(43, "cursor not found");
        };

        let mut next_batch = Vec::with_capacity(batch_size.min(remaining.len()));
        for _ in 0..batch_size {
            if let Some(doc) = remaining.pop_front() {
                next_batch.push(BsonValue::Document(doc));
            } else {
                break;
            }
        }

        let next_cursor_id = if remaining.is_empty() {
            0
        } else {
            guard.cursors.insert(cursor_id, remaining);
            cursor_id
        };

        return vec![
            ("ok".to_owned(), BsonValue::Double(1.0)),
            (
                "cursor".to_owned(),
                BsonValue::Document(vec![
                    ("id".to_owned(), BsonValue::Int64(next_cursor_id)),
                    ("ns".to_owned(), BsonValue::String(format!("{db}.{col}"))),
                    ("nextBatch".to_owned(), BsonValue::Array(next_batch)),
                ]),
            ),
        ];
    }

    if let Some(col) = doc_get(cmd, "update").and_then(BsonValue::as_str) {
        if col == "force_error" {
            return error_reply(13, "not authorized on force_error");
        }
        let updates = doc_get(cmd, "updates")
            .and_then(BsonValue::as_array)
            .unwrap_or(&[]);
        let mut guard = match state.lock() {
            Ok(g) => g,
            Err(_) => return error_reply(1, "lock poisoned"),
        };
        let entry = guard.collections.entry((db, col.to_owned())).or_default();

        let mut matched = 0i64;
        let mut modified = 0i64;
        for item in updates {
            let Some(spec) = item.as_document() else {
                continue;
            };
            let filter = doc_get(spec, "q")
                .and_then(BsonValue::as_document)
                .unwrap_or(&[]);
            let update_doc = doc_get(spec, "u")
                .and_then(BsonValue::as_document)
                .unwrap_or(&[]);
            let upsert = matches!(doc_get(spec, "upsert"), Some(BsonValue::Boolean(true)));

            if let Some(existing) = entry.iter_mut().find(|doc| matches_filter(doc, filter)) {
                matched += 1;
                if let Some(set_doc) = doc_get(update_doc, "$set").and_then(BsonValue::as_document)
                {
                    for (k, v) in set_doc {
                        set_dot_path(existing, k, v.clone());
                    }
                } else {
                    *existing = update_doc.to_vec();
                }
                modified += 1;
            } else if upsert {
                matched += 1;
                if let Some(set_doc) = doc_get(update_doc, "$set").and_then(BsonValue::as_document)
                {
                    entry.push(set_doc.to_vec());
                } else {
                    entry.push(update_doc.to_vec());
                }
            }
        }

        return vec![
            ("ok".to_owned(), BsonValue::Double(1.0)),
            ("n".to_owned(), BsonValue::Int64(matched)),
            ("nModified".to_owned(), BsonValue::Int64(modified)),
        ];
    }

    if let Some(col) = doc_get(cmd, "drop").and_then(BsonValue::as_str) {
        if col == "force_error" {
            return error_reply(26, "ns not found");
        }
        let mut guard = match state.lock() {
            Ok(g) => g,
            Err(_) => return error_reply(1, "lock poisoned"),
        };
        guard.drop_calls += 1;
        guard.collections.remove(&(db, col.to_owned()));
        return vec![("ok".to_owned(), BsonValue::Double(1.0))];
    }

    error_reply(59, "unsupported command")
}

fn error_reply(code: i32, msg: &str) -> BsonDocument {
    vec![
        ("ok".to_owned(), BsonValue::Double(0.0)),
        ("errmsg".to_owned(), BsonValue::String(msg.to_owned())),
        ("code".to_owned(), BsonValue::Int32(code)),
    ]
}

fn matches_filter(doc: &[(String, BsonValue)], filter: &[(String, BsonValue)]) -> bool {
    for (key, expected) in filter {
        if get_dot_path(doc, key) != Some(expected) {
            return false;
        }
    }
    true
}

#[test]
fn bson_all_types_roundtrip_object_id_json_and_dot_path() -> TestResult {
    let oid_hex = "507f1f77bcf86cd799439011";
    let oid = parse_object_id_hex(oid_hex)?;
    assert_eq!(format_object_id_hex(&oid), oid_hex);
    assert!(parse_object_id_hex("not-valid-hex").is_err());
    assert!(parse_object_id_hex("507f1f77bcf86cd79943901z").is_err());

    let doc: BsonDocument = vec![
        ("_id".to_owned(), BsonValue::ObjectId(oid)),
        ("double".to_owned(), BsonValue::Double(3.25)),
        (
            "string".to_owned(),
            BsonValue::String("hello 世界".to_owned()),
        ),
        ("bool_t".to_owned(), BsonValue::Boolean(true)),
        ("bool_f".to_owned(), BsonValue::Boolean(false)),
        ("dt".to_owned(), BsonValue::DateTime(1_700_000_000_123)),
        ("null_field".to_owned(), BsonValue::Null),
        ("i32".to_owned(), BsonValue::Int32(-42)),
        ("i64".to_owned(), BsonValue::Int64(9_876_543_210)),
        (
            "bin".to_owned(),
            BsonValue::Binary(0x00, vec![0xDE, 0xAD, 0xBE, 0xEF]),
        ),
        (
            "arr".to_owned(),
            BsonValue::Array(vec![
                BsonValue::String("a".to_owned()),
                BsonValue::Int32(7),
                BsonValue::Document(vec![("nested_key".to_owned(), BsonValue::Boolean(true))]),
            ]),
        ),
        (
            "profile".to_owned(),
            BsonValue::Document(vec![
                ("city".to_owned(), BsonValue::String("Shanghai".to_owned())),
                (
                    "metrics".to_owned(),
                    BsonValue::Document(vec![("score".to_owned(), BsonValue::Double(98.5))]),
                ),
            ]),
        ),
    ];

    let encoded = encode_document(&doc)?;
    let decoded = decode_document(&encoded)?;
    assert_eq!(decoded, doc);

    // Nested dot-path lookup (including array index)
    assert_eq!(
        get_dot_path(&decoded, "profile.city"),
        Some(&BsonValue::String("Shanghai".to_owned()))
    );
    assert_eq!(
        get_dot_path(&decoded, "profile.metrics.score"),
        Some(&BsonValue::Double(98.5))
    );
    assert_eq!(
        get_dot_path(&decoded, "arr.2.nested_key"),
        Some(&BsonValue::Boolean(true))
    );
    assert_eq!(get_dot_path(&decoded, "profile.missing"), None);

    // JSON <-> BSON Extended JSON round-trip
    let sample_json = json!({
        "_id": {"$oid": oid_hex},
        "ts": {"$date": 1_700_000_000_000_i64},
        "name": "alice",
        "count": 12,
        "tags": ["rust", "mongo"]
    });
    let bson_val = json_to_bson(&sample_json)?;
    let back_json = bson_to_json(&bson_val);
    assert_eq!(back_json, sample_json);

    // Exhaustive column_to_bson spot check
    assert_eq!(
        column_to_bson(&Column::from_i64(Some(99)), None, None)?,
        BsonValue::Int64(99)
    );
    assert_eq!(
        column_to_bson(&Column::from_bool(Some(true)), None, None)?,
        BsonValue::Boolean(true)
    );
    assert_eq!(
        column_to_bson(&Column::null_string(), None, None)?,
        BsonValue::Null
    );
    Ok(())
}

#[test]
fn e2e_insert_and_multi_batch_find_get_more_roundtrip() -> TestResult {
    let server = MockMongoServer::start()?;
    let addr = server.address_string();

    let writer_cfg = Configuration::from_value(json!({
        "address": [addr.clone()],
        "dbName": "analytics",
        "collectionName": "users",
        "writeMode": "insert",
        "batchSize": 2,
        "column": [
            {"name": "_id", "type": "objectid"},
            {"name": "uid", "type": "long"},
            {"name": "name", "type": "string"},
            {"name": "score", "type": "double"},
            {"name": "active", "type": "bool"},
            {"name": "created_at", "type": "date"},
            {"name": "profile.city", "type": "string"}
        ]
    }));

    let mut w_job = MongoWriterJob::new(writer_cfg);
    w_job.init()?;
    w_job.prepare(&NoopLogger)?;
    let w_splits = w_job.split(1)?;
    assert_eq!(w_splits.len(), 1);

    let mut records = Vec::new();
    for i in 1..=5_i64 {
        let mut r = DefaultRecord::new();
        r.add_column(Column::from_string(Some(format!(
            "507f1f77bcf86cd7994390{i:02x}"
        ))));
        r.add_column(Column::from_i64(Some(i)));
        r.add_column(Column::from_string(Some(format!("user_{i}"))));
        r.add_column(Column::from_f64(Some(i as f64 * 10.5))?);
        r.add_column(Column::from_bool(Some(i % 2 == 1)));
        r.add_column(Column::date_from_epoch_millis(Some(
            1_700_000_000_000 + i * 1000,
        )));
        r.add_column(Column::from_string(Some(format!("city_{i}"))));
        records.push(r);
    }

    let mut w_task = MongoWriterTask::new(w_splits[0].clone())?;
    w_task.prepare()?;
    let mut stream = VecStream::new(records);
    w_task.start_write(&mut stream, &NoopLogger)?;
    w_task.post()?;
    w_job.post(&NoopLogger)?;
    assert!(stream.dirty.is_empty());

    // Read all 5 docs with batchSize=2 to exercise find (2) + getMore (2) + getMore (1)
    let reader_cfg = Configuration::from_value(json!({
        "address": [addr.clone()],
        "dbName": "analytics",
        "collectionName": "users",
        "batchSize": 2,
        "column": [
            {"name": "_id", "type": "string"},
            {"name": "uid", "type": "long"},
            {"name": "name", "type": "string"},
            {"name": "score", "type": "double"},
            {"name": "active", "type": "bool"},
            {"name": "created_at", "type": "date"},
            {"name": "profile.city", "type": "string"}
        ]
    }));

    let mut r_job = MongoReaderJob::new(reader_cfg);
    r_job.init()?;
    r_job.prepare(&NoopLogger)?;
    let r_splits = r_job.split(1)?;
    let r_task = MongoReaderTask::new(r_splits[0].clone())?;
    let mut emitter = VecEmitter::default();
    r_task.start_read(&mut emitter, &NoopLogger)?;
    r_job.post(&NoopLogger)?;

    assert!(emitter.dirty.is_empty());
    assert_eq!(emitter.records.len(), 5);
    assert_eq!(server.get_more_calls(), 2);

    let first = &emitter.records[0];
    assert_eq!(
        first
            .get_column(0)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("507f1f77bcf86cd799439001")
    );
    assert_eq!(
        first.get_column(1).and_then(|c| c.as_long().ok().flatten()),
        Some(1)
    );
    assert_eq!(
        first
            .get_column(2)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("user_1")
    );
    assert_eq!(
        first
            .get_column(3)
            .and_then(|c| c.as_double().ok().flatten()),
        Some(10.5)
    );
    assert_eq!(
        first
            .get_column(4)
            .and_then(|c| c.as_boolean().ok().flatten()),
        Some(true)
    );
    assert_eq!(
        first.get_column(5).and_then(|c| c.as_date().ok().flatten()),
        Some(1_700_000_001_000)
    );
    assert_eq!(
        first
            .get_column(6)
            .and_then(|c| c.as_string().ok().flatten())
            .as_deref(),
        Some("city_1")
    );

    // Filtered query should return only the 3 active records (uid 1, 3, 5)
    let filtered_cfg = Configuration::from_value(json!({
        "address": [addr],
        "dbName": "analytics",
        "collectionName": "users",
        "query": "{\"active\": true}",
        "batchSize": 10,
        "column": ["uid", "name"]
    }));
    let filtered_task = MongoReaderTask::new(filtered_cfg)?;
    let mut filtered_emitter = VecEmitter::default();
    filtered_task.start_read(&mut filtered_emitter, &NoopLogger)?;
    assert_eq!(filtered_emitter.records.len(), 3);
    Ok(())
}

#[test]
fn e2e_update_upsert_and_is_drop() -> TestResult {
    let server = MockMongoServer::start()?;
    let addr = server.address_string();

    let upsert_cfg = Configuration::from_value(json!({
        "address": [addr.clone()],
        "dbName": "shop",
        "collectionName": "items",
        "writeMode": "update",
        "upsertInfo": {
            "isUpsert": true,
            "upsertKey": "sku"
        },
        "batchSize": 10,
        "column": [
            {"name": "sku", "type": "string"},
            {"name": "price", "type": "long"}
        ]
    }));

    // Initial upsert: insert SKU-1 (100) and SKU-2 (200)
    let mut r1 = DefaultRecord::new();
    r1.add_column(Column::from_string(Some("SKU-1")));
    r1.add_column(Column::from_i64(Some(100)));
    let mut r2 = DefaultRecord::new();
    r2.add_column(Column::from_string(Some("SKU-2")));
    r2.add_column(Column::from_i64(Some(200)));

    let task = MongoWriterTask::new(upsert_cfg.clone())?;
    let mut stream1 = VecStream::new(vec![r1, r2]);
    task.start_write(&mut stream1, &NoopLogger)?;

    // Second upsert: update SKU-1 -> 150 and insert SKU-3 -> 300
    let mut r1_upd = DefaultRecord::new();
    r1_upd.add_column(Column::from_string(Some("SKU-1")));
    r1_upd.add_column(Column::from_i64(Some(150)));
    let mut r3 = DefaultRecord::new();
    r3.add_column(Column::from_string(Some("SKU-3")));
    r3.add_column(Column::from_i64(Some(300)));

    let mut stream2 = VecStream::new(vec![r1_upd, r3]);
    task.start_write(&mut stream2, &NoopLogger)?;

    // Verify 3 distinct items with updated SKU-1 price
    let read_cfg = Configuration::from_value(json!({
        "address": [addr.clone()],
        "dbName": "shop",
        "collectionName": "items",
        "column": ["sku", "price"]
    }));
    let reader = MongoReaderTask::new(read_cfg.clone())?;
    let mut emitter = VecEmitter::default();
    reader.start_read(&mut emitter, &NoopLogger)?;
    assert_eq!(emitter.records.len(), 3);

    let mut by_sku: HashMap<String, i64> = HashMap::new();
    for rec in &emitter.records {
        let sku = rec
            .get_column(0)
            .and_then(|c| c.as_string().ok().flatten())
            .unwrap_or_default();
        let price = rec
            .get_column(1)
            .and_then(|c| c.as_long().ok().flatten())
            .unwrap_or_default();
        by_sku.insert(sku, price);
    }
    assert_eq!(by_sku.get("SKU-1"), Some(&150));
    assert_eq!(by_sku.get("SKU-2"), Some(&200));
    assert_eq!(by_sku.get("SKU-3"), Some(&300));

    // Verify isDrop clears the collection in prepare()
    let drop_cfg = Configuration::from_value(json!({
        "address": [addr],
        "dbName": "shop",
        "collectionName": "items",
        "isDrop": true,
        "column": ["sku", "price"]
    }));
    let mut drop_job = MongoWriterJob::new(drop_cfg);
    drop_job.init()?;
    drop_job.prepare(&NoopLogger)?;
    assert_eq!(server.drop_calls(), 1);

    let mut empty_emitter = VecEmitter::default();
    reader.start_read(&mut empty_emitter, &NoopLogger)?;
    assert!(empty_emitter.records.is_empty());
    Ok(())
}

#[test]
fn e2e_server_ok_zero_returns_execute_fail() -> TestResult {
    let server = MockMongoServer::start()?;
    let addr = server.address_string();

    let cfg = Configuration::from_value(json!({
        "address": [addr],
        "dbName": "restricted",
        "collectionName": "force_error",
        "column": ["name"]
    }));
    let reader = MongoReaderTask::new(cfg)?;
    let mut emitter = VecEmitter::default();
    let err = reader.start_read(&mut emitter, &NoopLogger);
    assert!(err.is_err());
    if let Err(e) = err {
        assert_eq!(e.error_code(), ErrorCode::ExecuteFail);
    }
    Ok(())
}

#[test]
fn e2e_unreachable_host_returns_connect_error() -> TestResult {
    // Bind and immediately drop a loopback listener to obtain an unused local port.
    let probe = TcpListener::bind("127.0.0.1:0")?;
    let closed_port = probe.local_addr()?.port();
    drop(probe);

    let direct_err = MongoClient::connect("127.0.0.1", closed_port);
    assert!(direct_err.is_err());
    if let Err(e) = direct_err {
        assert_eq!(e.error_code(), ErrorCode::ConnectError);
    }

    let cfg = Configuration::from_value(json!({
        "address": [format!("127.0.0.1:{closed_port}")],
        "dbName": "test",
        "collectionName": "items",
        "connectTimeoutMs": 500,
        "column": ["name"]
    }));
    let reader = MongoReaderTask::new(cfg)?;
    let mut emitter = VecEmitter::default();
    let reader_err = reader.start_read(&mut emitter, &NoopLogger);
    assert!(reader_err.is_err());
    if let Err(e) = reader_err {
        assert_eq!(e.error_code(), ErrorCode::ConnectError);
    }
    Ok(())
}
