use std::collections::{BTreeSet, HashMap};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_kafka::{
    API_KEY_FETCH, API_KEY_LIST_OFFSETS, API_KEY_METADATA, API_KEY_PRODUCE, API_VERSION_PRODUCE,
    KafkaClient, KafkaReaderJob, KafkaReaderTask, KafkaWriterJob, KafkaWriterTask, OFFSET_EARLIEST,
    OFFSET_LATEST, ProduceMessage, RequestHeader, decode_message_set, encode_message_set,
    encode_request_frame,
};
use rdx_storage::{NoopLogger, RecordEmitter, RecordStream};
use serde_json::json;

// ---------------------------------------------------------------------------
// Test Harness Helpers (RecordEmitter / RecordStream)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct VecEmitter {
    records: Vec<DefaultRecord>,
    dirty: Vec<String>,
}

impl RecordEmitter for VecEmitter {
    fn send(&mut self, record: DefaultRecord) -> Result<(), AddaxException> {
        self.records.push(record);
        Ok(())
    }

    fn dirty(&mut self, _record: Option<DefaultRecord>, msg: &str) {
        self.dirty.push(msg.to_owned());
    }
}

struct VecStream {
    records: std::vec::IntoIter<DefaultRecord>,
    dirty: Vec<String>,
}

impl VecStream {
    fn new(records: Vec<DefaultRecord>) -> Self {
        Self {
            records: records.into_iter(),
            dirty: Vec::new(),
        }
    }
}

impl RecordStream for VecStream {
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException> {
        Ok(self.records.next())
    }

    fn dirty(&mut self, _record: DefaultRecord, msg: &str) {
        self.dirty.push(msg.to_owned());
    }
}

// ---------------------------------------------------------------------------
// In-Process Mock Kafka Binary Broker
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct StoredRecord {
    offset: i64,
    timestamp_ms: i64,
    key: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
}

type BrokerLog = HashMap<(String, i32), Vec<StoredRecord>>;

struct BrokerState {
    logs: BrokerLog,
    forced_error_code: i16,
}

struct MockKafkaBroker {
    addr: SocketAddr,
    state: Arc<Mutex<BrokerState>>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl MockKafkaBroker {
    fn start(forced_error_code: i16) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock Kafka listener");
        let addr = listener.local_addr().expect("mock Kafka local_addr");
        let state = Arc::new(Mutex::new(BrokerState {
            logs: HashMap::new(),
            forced_error_code,
        }));
        let stop = Arc::new(AtomicBool::new(false));

        let state_bg = Arc::clone(&state);
        let stop_bg = Arc::clone(&stop);
        let port = i32::from(addr.port());

        let handle = thread::spawn(move || {
            for incoming in listener.incoming() {
                if stop_bg.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(mut stream) = incoming else {
                    break;
                };
                if stop_bg.load(Ordering::SeqCst) {
                    break;
                }
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
                handle_client_connection(&mut stream, &state_bg, port);
            }
        });

        Self {
            addr,
            state,
            stop,
            handle: Some(handle),
        }
    }

    fn bootstrap_servers(&self) -> String {
        self.addr.to_string()
    }

    fn stored_records(&self, topic: &str, partition: i32) -> Vec<StoredRecord> {
        let guard = self.state.lock().expect("lock mock broker state");
        guard
            .logs
            .get(&(topic.to_owned(), partition))
            .cloned()
            .unwrap_or_default()
    }
}

impl Drop for MockKafkaBroker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn handle_client_connection(stream: &mut TcpStream, state: &Arc<Mutex<BrokerState>>, port: i32) {
    loop {
        let mut len_buf = [0u8; 4];
        if stream.read_exact(&mut len_buf).is_err() {
            break;
        }
        let frame_len = i32::from_be_bytes(len_buf);
        let Ok(ulen) = usize::try_from(frame_len) else {
            break;
        };
        let mut frame = vec![0u8; ulen];
        if stream.read_exact(&mut frame).is_err() {
            break;
        }

        let mut cursor = MockReader::new(&frame);
        let api_key = cursor.read_i16();
        let _api_version = cursor.read_i16();
        let correlation_id = cursor.read_i32();
        let _client_id = cursor.read_nullable_string();

        let body = match api_key {
            API_KEY_METADATA => handle_metadata(&mut cursor, state, port),
            API_KEY_LIST_OFFSETS => handle_list_offsets(&mut cursor, state),
            API_KEY_PRODUCE => handle_produce(&mut cursor, state),
            API_KEY_FETCH => handle_fetch(&mut cursor, state),
            other => panic!("unexpected Kafka API key in mock broker: {other}"),
        };

        let mut resp = Vec::with_capacity(8 + body.len());
        let total_len = i32::try_from(4 + body.len()).expect("response fits in i32");
        resp.extend_from_slice(&total_len.to_be_bytes());
        resp.extend_from_slice(&correlation_id.to_be_bytes());
        resp.extend_from_slice(&body);

        if stream.write_all(&resp).is_err() {
            break;
        }
        if stream.flush().is_err() {
            break;
        }
    }
}

fn handle_metadata(
    reader: &mut MockReader<'_>,
    state: &Arc<Mutex<BrokerState>>,
    port: i32,
) -> Vec<u8> {
    let topic_count = reader.read_i32().max(0) as usize;
    let mut requested = Vec::with_capacity(topic_count);
    for _ in 0..topic_count {
        requested.push(reader.read_string());
    }

    let guard = state.lock().expect("lock state for metadata");
    let err_code = guard.forced_error_code;

    let mut out = MockWriter::new();
    // 1 broker
    out.write_i32(1);
    out.write_i32(0); // node_id
    out.write_string("127.0.0.1");
    out.write_i32(port);

    // topics
    out.write_i32(i32::try_from(requested.len()).expect("topic count fits i32"));
    for topic in requested {
        out.write_i16(err_code);
        out.write_string(&topic);
        if err_code != 0 {
            out.write_i32(0);
            continue;
        }

        let mut part_ids: BTreeSet<i32> = guard
            .logs
            .keys()
            .filter(|(t, _)| t == &topic)
            .map(|(_, p)| *p)
            .collect();
        if part_ids.is_empty() {
            part_ids.insert(0);
        }

        out.write_i32(i32::try_from(part_ids.len()).expect("part count fits i32"));
        for pid in part_ids {
            out.write_i16(0); // partition error_code
            out.write_i32(pid);
            out.write_i32(0); // leader
            out.write_i32(1);
            out.write_i32(0); // replicas = [0]
            out.write_i32(1);
            out.write_i32(0); // isr = [0]
        }
    }

    out.into_vec()
}

fn handle_list_offsets(reader: &mut MockReader<'_>, state: &Arc<Mutex<BrokerState>>) -> Vec<u8> {
    let _replica_id = reader.read_i32();
    let topic_count = reader.read_i32().max(0) as usize;
    let guard = state.lock().expect("lock state for list_offsets");
    let err_code = guard.forced_error_code;

    let mut out = MockWriter::new();
    out.write_i32(i32::try_from(topic_count).expect("topic count fits i32"));
    for _ in 0..topic_count {
        let topic = reader.read_string();
        let part_count = reader.read_i32().max(0) as usize;
        out.write_string(&topic);
        out.write_i32(i32::try_from(part_count).expect("part count fits i32"));
        for _ in 0..part_count {
            let partition = reader.read_i32();
            let timestamp = reader.read_i64();
            let _max_num_offsets = reader.read_i32();

            out.write_i32(partition);
            out.write_i16(err_code);
            if err_code != 0 {
                out.write_i32(0);
                continue;
            }

            let log_len = guard
                .logs
                .get(&(topic.clone(), partition))
                .map_or(0i64, |v| i64::try_from(v.len()).expect("len fits i64"));
            let resolved = match timestamp {
                OFFSET_EARLIEST => 0,
                OFFSET_LATEST => log_len,
                _ => 0,
            };
            out.write_i32(1);
            out.write_i64(resolved);
        }
    }

    out.into_vec()
}

fn handle_produce(reader: &mut MockReader<'_>, state: &Arc<Mutex<BrokerState>>) -> Vec<u8> {
    let _acks = reader.read_i16();
    let _timeout_ms = reader.read_i32();
    let topic_count = reader.read_i32().max(0) as usize;

    let mut guard = state.lock().expect("lock state for produce");
    let err_code = guard.forced_error_code;

    let mut out = MockWriter::new();
    out.write_i32(i32::try_from(topic_count).expect("topic count fits i32"));
    for _ in 0..topic_count {
        let topic = reader.read_string();
        let part_count = reader.read_i32().max(0) as usize;
        out.write_string(&topic);
        out.write_i32(i32::try_from(part_count).expect("part count fits i32"));
        for _ in 0..part_count {
            let partition = reader.read_i32();
            let raw_set = reader.read_bytes().unwrap_or_default();

            if err_code != 0 {
                out.write_i32(partition);
                out.write_i16(err_code);
                out.write_i64(-1);
                out.write_i64(-1);
                continue;
            }

            let decoded =
                decode_message_set(&raw_set).expect("mock broker validates client MessageSet v1");
            let entry = guard.logs.entry((topic.clone(), partition)).or_default();
            let base_offset = i64::try_from(entry.len()).expect("len fits i64");
            for msg in decoded {
                let assigned_offset = i64::try_from(entry.len()).expect("len fits i64");
                entry.push(StoredRecord {
                    offset: assigned_offset,
                    timestamp_ms: msg.timestamp_ms,
                    key: msg.key,
                    value: msg.value,
                });
            }

            out.write_i32(partition);
            out.write_i16(0);
            out.write_i64(base_offset);
            out.write_i64(-1); // log_append_time_ms
        }
    }
    out.write_i32(0); // throttle_time_ms
    out.into_vec()
}

fn handle_fetch(reader: &mut MockReader<'_>, state: &Arc<Mutex<BrokerState>>) -> Vec<u8> {
    let _replica_id = reader.read_i32();
    let _max_wait_ms = reader.read_i32();
    let _min_bytes = reader.read_i32();
    let topic_count = reader.read_i32().max(0) as usize;

    let guard = state.lock().expect("lock state for fetch");
    let err_code = guard.forced_error_code;

    let mut out = MockWriter::new();
    out.write_i32(0); // throttle_time_ms
    out.write_i32(i32::try_from(topic_count).expect("topic count fits i32"));
    for _ in 0..topic_count {
        let topic = reader.read_string();
        let part_count = reader.read_i32().max(0) as usize;
        out.write_string(&topic);
        out.write_i32(i32::try_from(part_count).expect("part count fits i32"));
        for _ in 0..part_count {
            let partition = reader.read_i32();
            let fetch_offset = reader.read_i64();
            let _max_bytes = reader.read_i32();

            out.write_i32(partition);
            out.write_i16(err_code);
            if err_code != 0 {
                out.write_i64(0);
                out.write_bytes(Some(&[]));
                continue;
            }

            let records = guard
                .logs
                .get(&(topic.clone(), partition))
                .map_or(&[][..], Vec::as_slice);
            let high_watermark = i64::try_from(records.len()).expect("len fits i64");
            let selected: Vec<&StoredRecord> = records
                .iter()
                .filter(|r| r.offset >= fetch_offset)
                .collect();

            let encoded_set = encode_stored_records(&selected);
            out.write_i64(high_watermark);
            out.write_bytes(Some(&encoded_set));
        }
    }
    out.into_vec()
}

fn encode_stored_records(records: &[&StoredRecord]) -> Vec<u8> {
    let mut out = MockWriter::new();
    for rec in records {
        let mut inner = MockWriter::new();
        inner.write_i8(1); // magic = 1
        inner.write_i8(0); // attributes = 0
        inner.write_i64(rec.timestamp_ms);
        inner.write_bytes(rec.key.as_deref());
        inner.write_bytes(rec.value.as_deref());
        let inner_bytes = inner.into_vec();
        let crc = crc32fast::hash(&inner_bytes);

        out.write_i64(rec.offset);
        out.write_i32(i32::try_from(4 + inner_bytes.len()).expect("msg size fits i32"));
        out.write_u32(crc);
        out.write_raw(&inner_bytes);
    }
    out.into_vec()
}

struct MockWriter {
    buf: Vec<u8>,
}

impl MockWriter {
    fn new() -> Self {
        Self { buf: Vec::new() }
    }

    fn write_i8(&mut self, v: i8) {
        self.buf.push(v as u8);
    }

    fn write_i16(&mut self, v: i16) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    fn write_i32(&mut self, v: i32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    fn write_u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    fn write_i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    fn write_string(&mut self, s: &str) {
        let len = i16::try_from(s.len()).expect("string fits i16");
        self.write_i16(len);
        self.buf.extend_from_slice(s.as_bytes());
    }

    fn write_bytes(&mut self, data: Option<&[u8]>) {
        match data {
            None => self.write_i32(-1),
            Some(bytes) => {
                self.write_i32(i32::try_from(bytes.len()).expect("bytes fit i32"));
                self.buf.extend_from_slice(bytes);
            }
        }
    }

    fn write_raw(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    fn into_vec(self) -> Vec<u8> {
        self.buf
    }
}

struct MockReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> MockReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn take(&mut self, n: usize) -> &'a [u8] {
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        s
    }

    fn read_i16(&mut self) -> i16 {
        let s = self.take(2);
        i16::from_be_bytes([s[0], s[1]])
    }

    fn read_i32(&mut self) -> i32 {
        let s = self.take(4);
        i32::from_be_bytes([s[0], s[1], s[2], s[3]])
    }

    fn read_i64(&mut self) -> i64 {
        let s = self.take(8);
        i64::from_be_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]])
    }

    fn read_string(&mut self) -> String {
        let len = usize::try_from(self.read_i16()).expect("non-negative string length");
        String::from_utf8(self.take(len).to_vec()).expect("valid utf8 string")
    }

    fn read_nullable_string(&mut self) -> Option<String> {
        let len = self.read_i16();
        if len < 0 {
            return None;
        }
        let ulen = usize::try_from(len).expect("non-negative nullable string length");
        Some(String::from_utf8(self.take(ulen).to_vec()).expect("valid utf8 nullable string"))
    }

    fn read_bytes(&mut self) -> Option<Vec<u8>> {
        let len = self.read_i32();
        if len < 0 {
            return None;
        }
        let ulen = usize::try_from(len).expect("non-negative bytes length");
        Some(self.take(ulen).to_vec())
    }
}

// ---------------------------------------------------------------------------
// Unit Tests: Wire Framing & CRC32 Verification
// ---------------------------------------------------------------------------

#[test]
fn request_frame_big_endian_length_prefix_and_header() {
    let header = RequestHeader {
        api_key: API_KEY_PRODUCE,
        api_version: API_VERSION_PRODUCE,
        correlation_id: 42,
        client_id: Some("rdx-test".to_owned()),
    };
    let body = [0xAA, 0xBB, 0xCC];
    let frame = encode_request_frame(&header, &body).expect("encode request frame");

    let expected_payload_len = 2 + 2 + 4 + 2 + "rdx-test".len() + body.len();
    assert_eq!(frame.len(), 4 + expected_payload_len);
    assert_eq!(
        i32::from_be_bytes([frame[0], frame[1], frame[2], frame[3]]),
        i32::try_from(expected_payload_len).expect("len fits i32")
    );
    assert_eq!(i16::from_be_bytes([frame[4], frame[5]]), API_KEY_PRODUCE);
    assert_eq!(
        i16::from_be_bytes([frame[6], frame[7]]),
        API_VERSION_PRODUCE
    );
    assert_eq!(
        i32::from_be_bytes([frame[8], frame[9], frame[10], frame[11]]),
        42
    );
    assert_eq!(i16::from_be_bytes([frame[12], frame[13]]), 8);
    assert_eq!(&frame[14..22], b"rdx-test");
    assert_eq!(&frame[22..], &body);
}

#[test]
fn message_set_v1_round_trip_and_corrupted_crc_rejection() {
    let msgs = vec![
        ProduceMessage {
            key: Some(b"k1".to_vec()),
            value: Some(b"{\"id\":1,\"name\":\"alpha\"}".to_vec()),
            timestamp_ms: 1_700_000_000_123,
        },
        ProduceMessage {
            key: None,
            value: Some(b"{\"id\":2,\"name\":\"beta\"}".to_vec()),
            timestamp_ms: 1_700_000_000_456,
        },
    ];

    let encoded = encode_message_set(&msgs).expect("encode MessageSet v1");
    let decoded = decode_message_set(&encoded).expect("decode valid MessageSet v1");
    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].offset, 0);
    assert_eq!(decoded[0].timestamp_ms, 1_700_000_000_123);
    assert_eq!(decoded[0].key.as_deref(), Some(b"k1".as_slice()));
    assert_eq!(
        decoded[0].value.as_deref(),
        Some(b"{\"id\":1,\"name\":\"alpha\"}".as_slice())
    );
    assert_eq!(decoded[1].offset, 1);
    assert_eq!(decoded[1].key, None);

    // Flip a bit inside the first message payload to break CRC32.
    let mut corrupted = encoded.clone();
    corrupted[20] ^= 0xFF;
    let err = decode_message_set(&corrupted).expect_err("corrupted CRC must fail");
    assert_eq!(err.error_code(), ErrorCode::ExecuteFail);
    assert!(err.message().contains("CRC32 mismatch"));
}

// ---------------------------------------------------------------------------
// E2E Tests: Full Mock Kafka Broker Round-Trips & Error Handling
// ---------------------------------------------------------------------------

#[test]
fn e2e_json_writer_to_reader_round_trip_with_keys_and_batching() {
    let broker = MockKafkaBroker::start(0);
    let logger = NoopLogger;

    let writer_cfg = Configuration::from_value(json!({
        "bootstrapServers": broker.bootstrap_servers(),
        "topic": "orders-json",
        "partition": 0,
        "batchSize": 2,
        "keyIndex": 0,
        "format": "json",
        "column": ["id", "name", "amount", "active", "note"]
    }));

    let mut writer_job = KafkaWriterJob::new(writer_cfg);
    writer_job.init().expect("writer init");
    writer_job.prepare(&logger).expect("writer prepare");
    let writer_slices = writer_job.split(1).expect("writer split");
    assert_eq!(writer_slices.len(), 1);

    let mut r1 = DefaultRecord::new();
    r1.add_column(Column::from_i64(Some(101)));
    r1.add_column(Column::from_string(Some("alice")));
    r1.add_column(Column::from_f64(Some(19.5)).expect("f64"));
    r1.add_column(Column::from_bool(Some(true)));
    r1.add_column(Column::null_string());

    let mut r2 = DefaultRecord::new();
    r2.add_column(Column::from_i64(Some(102)));
    r2.add_column(Column::from_string(Some("bob")));
    r2.add_column(Column::from_f64(Some(42.25)).expect("f64"));
    r2.add_column(Column::from_bool(Some(false)));
    r2.add_column(Column::from_string(Some("vip")));

    let mut r3 = DefaultRecord::new();
    r3.add_column(Column::from_i64(Some(103)));
    r3.add_column(Column::from_string(Some("charlie")));
    r3.add_column(Column::from_f64(Some(7.0)).expect("f64"));
    r3.add_column(Column::from_bool(Some(true)));
    r3.add_column(Column::from_string(Some("ok")));

    let mut stream = VecStream::new(vec![r1, r2, r3]);
    let mut writer_task = KafkaWriterTask::new(writer_slices[0].clone()).expect("writer task");
    writer_task.prepare().expect("writer task prepare");
    writer_task
        .start_write(&mut stream, &logger)
        .expect("writer start_write");
    writer_task.post().expect("writer task post");
    writer_job.post(&logger).expect("writer job post");
    assert!(stream.dirty.is_empty());

    let stored = broker.stored_records("orders-json", 0);
    assert_eq!(stored.len(), 3);
    assert_eq!(stored[0].key.as_deref(), Some(b"101".as_slice()));
    assert_eq!(stored[1].key.as_deref(), Some(b"102".as_slice()));
    assert_eq!(stored[2].key.as_deref(), Some(b"103".as_slice()));

    let reader_cfg = Configuration::from_value(json!({
        "server": broker.bootstrap_servers(),
        "topic": "orders-json",
        "offset": "earliest",
        "timeoutMs": 5000,
        "format": "json",
        "column": ["id", "name", "amount", "active", "note"]
    }));

    let mut reader_job = KafkaReaderJob::new(reader_cfg);
    reader_job.init().expect("reader init");
    reader_job.prepare(&logger).expect("reader prepare");
    let reader_slices = reader_job.split(1).expect("reader split");
    assert_eq!(reader_slices.len(), 1);

    let reader_task = KafkaReaderTask::new(reader_slices[0].clone()).expect("reader task");
    let mut emitter = VecEmitter::default();
    reader_task
        .start_read(&mut emitter, &logger)
        .expect("reader start_read");
    reader_job.post(&logger).expect("reader post");

    assert!(emitter.dirty.is_empty());
    assert_eq!(emitter.records.len(), 3);
    assert_eq!(
        emitter.records[0]
            .get_column(0)
            .expect("col 0")
            .as_long()
            .expect("long"),
        Some(101)
    );
    assert_eq!(
        emitter.records[0]
            .get_column(1)
            .expect("col 1")
            .as_string()
            .expect("string")
            .as_deref(),
        Some("alice")
    );
    assert_eq!(
        emitter.records[0]
            .get_column(3)
            .expect("col 3")
            .as_boolean()
            .expect("bool"),
        Some(true)
    );
    assert!(emitter.records[0].get_column(4).expect("col 4").is_null());
    assert_eq!(
        emitter.records[2]
            .get_column(1)
            .expect("col 1")
            .as_string()
            .expect("string")
            .as_deref(),
        Some("charlie")
    );

    // Also verify numeric start offset + maxMessages cap.
    let bounded_cfg = Configuration::from_value(json!({
        "bootstrapServers": broker.bootstrap_servers(),
        "topic": "orders-json",
        "partition": 0,
        "offset": 1,
        "maxMessages": 1,
        "format": "json",
        "column": ["id", "name"]
    }));
    let bounded_task = KafkaReaderTask::new(bounded_cfg).expect("bounded reader task");
    let mut bounded_emitter = VecEmitter::default();
    bounded_task
        .start_read(&mut bounded_emitter, &logger)
        .expect("bounded start_read");
    assert_eq!(bounded_emitter.records.len(), 1);
    assert_eq!(
        bounded_emitter.records[0]
            .get_column(0)
            .expect("id")
            .as_long()
            .expect("long"),
        Some(102)
    );
}

#[test]
fn e2e_csv_writer_to_reader_round_trip() {
    let broker = MockKafkaBroker::start(0);
    let logger = NoopLogger;

    let writer_cfg = Configuration::from_value(json!({
        "bootstrapServers": broker.bootstrap_servers(),
        "topic": "events-csv",
        "partition": 0,
        "batchSize": 10,
        "format": "csv",
        "fieldDelimiter": ","
    }));

    let mut writer_job = KafkaWriterJob::new(writer_cfg);
    writer_job.init().expect("csv writer init");
    let writer_slices = writer_job.split(1).expect("csv writer split");

    let mut r1 = DefaultRecord::new();
    r1.add_column(Column::from_i64(Some(1)));
    r1.add_column(Column::from_string(Some("hello, world")));
    r1.add_column(Column::from_string(Some("quoted \"text\"")));

    let mut r2 = DefaultRecord::new();
    r2.add_column(Column::from_i64(Some(2)));
    r2.add_column(Column::from_string(Some("plain")));
    r2.add_column(Column::from_bool(Some(false)));

    let mut stream = VecStream::new(vec![r1, r2]);
    let writer_task = KafkaWriterTask::new(writer_slices[0].clone()).expect("csv writer task");
    writer_task
        .start_write(&mut stream, &logger)
        .expect("csv start_write");

    let reader_cfg = Configuration::from_value(json!({
        "bootstrapServers": broker.bootstrap_servers(),
        "topic": "events-csv",
        "partition": 0,
        "offset": "earliest",
        "format": "csv",
        "fieldDelimiter": ","
    }));

    let mut reader_job = KafkaReaderJob::new(reader_cfg);
    reader_job.init().expect("csv reader init");
    let reader_slices = reader_job.split(1).expect("csv reader split");

    let reader_task = KafkaReaderTask::new(reader_slices[0].clone()).expect("csv reader task");
    let mut emitter = VecEmitter::default();
    reader_task
        .start_read(&mut emitter, &logger)
        .expect("csv start_read");

    assert_eq!(emitter.records.len(), 2);
    assert_eq!(
        emitter.records[0]
            .get_column(0)
            .expect("col 0")
            .as_string()
            .expect("s")
            .as_deref(),
        Some("1")
    );
    assert_eq!(
        emitter.records[0]
            .get_column(1)
            .expect("col 1")
            .as_string()
            .expect("s")
            .as_deref(),
        Some("hello, world")
    );
    assert_eq!(
        emitter.records[0]
            .get_column(2)
            .expect("col 2")
            .as_string()
            .expect("s")
            .as_deref(),
        Some("quoted \"text\"")
    );
    assert_eq!(
        emitter.records[1]
            .get_column(2)
            .expect("col 2")
            .as_string()
            .expect("s")
            .as_deref(),
        Some("false")
    );
}

#[test]
fn broker_nonzero_error_code_maps_to_execute_fail() {
    // Error code 3 = UNKNOWN_TOPIC_OR_PARTITION
    let broker = MockKafkaBroker::start(3);
    let logger = NoopLogger;

    let writer_cfg = Configuration::from_value(json!({
        "bootstrapServers": broker.bootstrap_servers(),
        "topic": "missing-topic",
        "format": "json",
        "column": ["id"]
    }));
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(1)));
    let mut stream = VecStream::new(vec![rec]);

    let writer_task = KafkaWriterTask::new(writer_cfg).expect("writer task");
    let write_err = writer_task
        .start_write(&mut stream, &logger)
        .expect_err("broker error_code != 0 must fail write");
    assert_eq!(write_err.error_code(), ErrorCode::ExecuteFail);

    let reader_cfg = Configuration::from_value(json!({
        "bootstrapServers": broker.bootstrap_servers(),
        "topic": "missing-topic",
        "format": "json"
    }));
    let reader_task = KafkaReaderTask::new(reader_cfg).expect("reader task");
    let mut emitter = VecEmitter::default();
    let read_err = reader_task
        .start_read(&mut emitter, &logger)
        .expect_err("broker error_code != 0 must fail read");
    assert_eq!(read_err.error_code(), ErrorCode::ExecuteFail);
}

#[test]
fn unreachable_broker_maps_to_connect_error() {
    // Bind and immediately drop a listener so the port refuses connections immediately.
    let closed_port = {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        listener.local_addr().expect("local_addr").port()
    };
    let addr = format!("127.0.0.1:{closed_port}");

    let err = KafkaClient::connect(&addr, "rdx-test", Duration::from_millis(500))
        .expect_err("unreachable host must fail with ConnectError");
    assert_eq!(err.error_code(), ErrorCode::ConnectError);
}
