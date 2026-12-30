use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::error::Error;
use std::io::{BufReader, Cursor, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_redis::{
    RedisClient, RedisReaderJob, RedisReaderTask, RedisWriterJob, RedisWriterTask, RespValue,
    decode_value, encode_command,
};
use rdx_storage::{NoopLogger, RecordEmitter, RecordStream};
use serde_json::{Value, json};

type TestResult = Result<(), Box<dyn Error>>;

// -----------------------------------------------------------------------------
// In-process mock RESP2 Redis server for E2E tests
// -----------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum MockValue {
    String(Vec<u8>),
    Hash(BTreeMap<String, Vec<u8>>),
    List(Vec<Vec<u8>>),
    Set(BTreeSet<Vec<u8>>),
    ZSet(BTreeMap<Vec<u8>, f64>),
}

impl MockValue {
    fn type_name(&self) -> &'static str {
        match self {
            Self::String(_) => "string",
            Self::Hash(_) => "hash",
            Self::List(_) => "list",
            Self::Set(_) => "set",
            Self::ZSet(_) => "zset",
        }
    }
}

#[derive(Default)]
struct MockState {
    dbs: HashMap<u32, BTreeMap<String, MockValue>>,
    ttls: HashMap<(u32, String), i64>,
    required_password: Option<String>,
}

struct MockRedisServer {
    addr: SocketAddr,
    state: Arc<Mutex<MockState>>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl MockRedisServer {
    fn start(required_password: Option<&str>) -> Result<Self, Box<dyn Error>> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let addr = listener.local_addr()?;

        let state = Arc::new(Mutex::new(MockState {
            dbs: HashMap::new(),
            ttls: HashMap::new(),
            required_password: required_password.map(ToOwned::to_owned),
        }));
        let shutdown = Arc::new(AtomicBool::new(false));

        let state_bg = Arc::clone(&state);
        let shutdown_bg = Arc::clone(&shutdown);

        let handle = thread::spawn(move || {
            while !shutdown_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
                        let conn_state = Arc::clone(&state_bg);
                        thread::spawn(move || handle_connection(stream, conn_state));
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        Ok(Self {
            addr,
            state,
            shutdown,
            handle: Some(handle),
        })
    }

    fn host(&self) -> String {
        self.addr.ip().to_string()
    }

    fn port(&self) -> u16 {
        self.addr.port()
    }

    fn get_ttl(&self, db: u32, key: &str) -> Option<i64> {
        let guard = self.state.lock().ok()?;
        guard.ttls.get(&(db, key.to_owned())).copied()
    }

    fn db_len(&self, db: u32) -> usize {
        self.state
            .lock()
            .ok()
            .and_then(|g| g.dbs.get(&db).map(BTreeMap::len))
            .unwrap_or(0)
    }
}

impl Drop for MockRedisServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(self.addr);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn handle_connection(stream: TcpStream, state: Arc<Mutex<MockState>>) {
    let mut reader = BufReader::new(stream);
    let mut current_db: u32 = 0;
    let mut authenticated = {
        state
            .lock()
            .map(|g| g.required_password.is_none())
            .unwrap_or(false)
    };

    loop {
        let req = match decode_value(&mut reader) {
            Ok(v) => v,
            Err(_) => break,
        };
        let RespValue::Array(items) = req else {
            let _ = write_resp(
                reader.get_mut(),
                &RespValue::Error("ERR expected array".to_owned()),
            );
            break;
        };
        if items.is_empty() {
            let _ = write_resp(
                reader.get_mut(),
                &RespValue::Error("ERR empty command".to_owned()),
            );
            continue;
        }

        let mut args: Vec<Vec<u8>> = Vec::with_capacity(items.len());
        for item in items {
            match item.into_bytes() {
                Ok(b) => args.push(b),
                Err(_) => {
                    let _ = write_resp(
                        reader.get_mut(),
                        &RespValue::Error("ERR invalid bulk arg".to_owned()),
                    );
                    return;
                }
            }
        }

        let cmd = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
        let reply = if cmd == "AUTH" {
            let provided_pass = if args.len() == 2 {
                String::from_utf8_lossy(&args[1]).into_owned()
            } else if args.len() == 3 {
                String::from_utf8_lossy(&args[2]).into_owned()
            } else {
                String::new()
            };
            let ok = state
                .lock()
                .ok()
                .is_some_and(|g| match &g.required_password {
                    Some(expected) => expected == &provided_pass,
                    None => true,
                });
            if ok {
                authenticated = true;
                RespValue::SimpleString("OK".to_owned())
            } else {
                RespValue::Error("WRONGPASS invalid username-password pair".to_owned())
            }
        } else if !authenticated {
            RespValue::Error("NOAUTH Authentication required.".to_owned())
        } else {
            dispatch_command(&cmd, &args[1..], &state, &mut current_db)
        };

        if write_resp(reader.get_mut(), &reply).is_err() {
            break;
        }
    }
}

fn dispatch_command(
    cmd: &str,
    args: &[Vec<u8>],
    state: &Arc<Mutex<MockState>>,
    current_db: &mut u32,
) -> RespValue {
    let Ok(mut guard) = state.lock() else {
        return RespValue::Error("ERR state lock poisoned".to_owned());
    };

    match cmd {
        "PING" => RespValue::SimpleString("PONG".to_owned()),
        "SELECT" => {
            if args.len() != 1 {
                return RespValue::Error("ERR wrong number of arguments for 'select'".to_owned());
            }
            let raw = String::from_utf8_lossy(&args[0]);
            match raw.parse::<u32>() {
                Ok(db) => {
                    *current_db = db;
                    RespValue::SimpleString("OK".to_owned())
                }
                Err(_) => RespValue::Error("ERR invalid DB index".to_owned()),
            }
        }
        "FLUSHDB" => {
            guard.dbs.remove(current_db);
            guard.ttls.retain(|(db, _), _| db != current_db);
            RespValue::SimpleString("OK".to_owned())
        }
        "SET" => {
            if args.len() < 2 {
                return RespValue::Error("ERR wrong number of arguments for 'set'".to_owned());
            }
            let key = String::from_utf8_lossy(&args[0]).into_owned();
            let val = args[1].clone();
            guard
                .dbs
                .entry(*current_db)
                .or_default()
                .insert(key, MockValue::String(val));
            RespValue::SimpleString("OK".to_owned())
        }
        "GET" => {
            if args.len() != 1 {
                return RespValue::Error("ERR wrong number of arguments for 'get'".to_owned());
            }
            let key = String::from_utf8_lossy(&args[0]);
            match guard.dbs.get(current_db).and_then(|m| m.get(key.as_ref())) {
                Some(MockValue::String(bytes)) => RespValue::BulkString(bytes.clone()),
                None => RespValue::Null,
                Some(_) => RespValue::Error(
                    "WRONGTYPE Operation against a key holding the wrong kind of value".to_owned(),
                ),
            }
        }
        "HSET" => {
            if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
                return RespValue::Error("ERR wrong number of arguments for 'hset'".to_owned());
            }
            let key = String::from_utf8_lossy(&args[0]).into_owned();
            let entry = guard
                .dbs
                .entry(*current_db)
                .or_default()
                .entry(key)
                .or_insert_with(|| MockValue::Hash(BTreeMap::new()));
            let MockValue::Hash(map) = entry else {
                return RespValue::Error("WRONGTYPE".to_owned());
            };
            let mut added = 0i64;
            for pair in args[1..].chunks_exact(2) {
                let field = String::from_utf8_lossy(&pair[0]).into_owned();
                if map.insert(field, pair[1].clone()).is_none() {
                    added += 1;
                }
            }
            RespValue::Integer(added)
        }
        "HGETALL" => {
            let key = String::from_utf8_lossy(&args[0]);
            match guard.dbs.get(current_db).and_then(|m| m.get(key.as_ref())) {
                Some(MockValue::Hash(map)) => {
                    let mut out = Vec::with_capacity(map.len() * 2);
                    for (k, v) in map {
                        out.push(RespValue::BulkString(k.as_bytes().to_vec()));
                        out.push(RespValue::BulkString(v.clone()));
                    }
                    RespValue::Array(out)
                }
                None => RespValue::Array(Vec::new()),
                Some(_) => RespValue::Error("WRONGTYPE".to_owned()),
            }
        }
        "RPUSH" | "LPUSH" => {
            if args.len() < 2 {
                return RespValue::Error("ERR wrong number of arguments".to_owned());
            }
            let key = String::from_utf8_lossy(&args[0]).into_owned();
            let entry = guard
                .dbs
                .entry(*current_db)
                .or_default()
                .entry(key)
                .or_insert_with(|| MockValue::List(Vec::new()));
            let MockValue::List(list) = entry else {
                return RespValue::Error("WRONGTYPE".to_owned());
            };
            for val in &args[1..] {
                if cmd == "RPUSH" {
                    list.push(val.clone());
                } else {
                    list.insert(0, val.clone());
                }
            }
            RespValue::Integer(list.len() as i64)
        }
        "LRANGE" => {
            let key = String::from_utf8_lossy(&args[0]);
            match guard.dbs.get(current_db).and_then(|m| m.get(key.as_ref())) {
                Some(MockValue::List(list)) => RespValue::Array(
                    list.iter()
                        .map(|v| RespValue::BulkString(v.clone()))
                        .collect(),
                ),
                None => RespValue::Array(Vec::new()),
                Some(_) => RespValue::Error("WRONGTYPE".to_owned()),
            }
        }
        "SADD" => {
            if args.len() < 2 {
                return RespValue::Error("ERR wrong number of arguments for 'sadd'".to_owned());
            }
            let key = String::from_utf8_lossy(&args[0]).into_owned();
            let entry = guard
                .dbs
                .entry(*current_db)
                .or_default()
                .entry(key)
                .or_insert_with(|| MockValue::Set(BTreeSet::new()));
            let MockValue::Set(set) = entry else {
                return RespValue::Error("WRONGTYPE".to_owned());
            };
            let mut added = 0i64;
            for val in &args[1..] {
                if set.insert(val.clone()) {
                    added += 1;
                }
            }
            RespValue::Integer(added)
        }
        "SMEMBERS" => {
            let key = String::from_utf8_lossy(&args[0]);
            match guard.dbs.get(current_db).and_then(|m| m.get(key.as_ref())) {
                Some(MockValue::Set(set)) => RespValue::Array(
                    set.iter()
                        .map(|v| RespValue::BulkString(v.clone()))
                        .collect(),
                ),
                None => RespValue::Array(Vec::new()),
                Some(_) => RespValue::Error("WRONGTYPE".to_owned()),
            }
        }
        "ZADD" => {
            if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
                return RespValue::Error("ERR wrong number of arguments for 'zadd'".to_owned());
            }
            let key = String::from_utf8_lossy(&args[0]).into_owned();
            let entry = guard
                .dbs
                .entry(*current_db)
                .or_default()
                .entry(key)
                .or_insert_with(|| MockValue::ZSet(BTreeMap::new()));
            let MockValue::ZSet(zset) = entry else {
                return RespValue::Error("WRONGTYPE".to_owned());
            };
            let mut added = 0i64;
            for pair in args[1..].chunks_exact(2) {
                let score_str = String::from_utf8_lossy(&pair[0]);
                let Ok(score) = score_str.parse::<f64>() else {
                    return RespValue::Error("ERR value is not a valid float".to_owned());
                };
                if zset.insert(pair[1].clone(), score).is_none() {
                    added += 1;
                }
            }
            RespValue::Integer(added)
        }
        "ZRANGE" => {
            let key = String::from_utf8_lossy(&args[0]);
            let with_scores = args
                .iter()
                .any(|a| String::from_utf8_lossy(a).eq_ignore_ascii_case("WITHSCORES"));
            match guard.dbs.get(current_db).and_then(|m| m.get(key.as_ref())) {
                Some(MockValue::ZSet(zset)) => {
                    let mut entries: Vec<(&Vec<u8>, f64)> =
                        zset.iter().map(|(m, &s)| (m, s)).collect();
                    entries.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(b.0)));
                    let mut out = Vec::new();
                    for (member, score) in entries {
                        out.push(RespValue::BulkString(member.clone()));
                        if with_scores {
                            out.push(RespValue::BulkString(score.to_string().into_bytes()));
                        }
                    }
                    RespValue::Array(out)
                }
                None => RespValue::Array(Vec::new()),
                Some(_) => RespValue::Error("WRONGTYPE".to_owned()),
            }
        }
        "TYPE" => {
            let key = String::from_utf8_lossy(&args[0]);
            let name = guard
                .dbs
                .get(current_db)
                .and_then(|m| m.get(key.as_ref()))
                .map_or("none", MockValue::type_name);
            RespValue::SimpleString(name.to_owned())
        }
        "EXPIRE" => {
            if args.len() != 2 {
                return RespValue::Error("ERR wrong number of arguments for 'expire'".to_owned());
            }
            let key = String::from_utf8_lossy(&args[0]).into_owned();
            let secs = String::from_utf8_lossy(&args[1])
                .parse::<i64>()
                .unwrap_or(0);
            let exists = guard
                .dbs
                .get(current_db)
                .is_some_and(|m| m.contains_key(&key));
            if exists {
                guard.ttls.insert((*current_db, key), secs);
                RespValue::Integer(1)
            } else {
                RespValue::Integer(0)
            }
        }
        "DEL" => {
            let mut removed = 0i64;
            for raw_key in args {
                let key = String::from_utf8_lossy(raw_key).into_owned();
                if let Some(db) = guard.dbs.get_mut(current_db)
                    && db.remove(&key).is_some()
                {
                    guard.ttls.remove(&(*current_db, key));
                    removed += 1;
                }
            }
            RespValue::Integer(removed)
        }
        "SCAN" => {
            let cursor = args
                .first()
                .and_then(|b| String::from_utf8_lossy(b).parse::<usize>().ok())
                .unwrap_or(0);
            let mut pattern = "*".to_owned();
            let mut count = 10usize;
            let mut i = 1;
            while i + 1 < args.len() {
                let opt = String::from_utf8_lossy(&args[i]).to_ascii_uppercase();
                let val = String::from_utf8_lossy(&args[i + 1]);
                if opt == "MATCH" {
                    pattern = val.into_owned();
                } else if opt == "COUNT"
                    && let Ok(c) = val.parse::<usize>()
                    && c > 0
                {
                    count = c;
                }
                i += 2;
            }

            let all_keys: Vec<String> = guard
                .dbs
                .get(current_db)
                .map(|m| {
                    m.keys()
                        .filter(|k| mock_glob_match(&pattern, k))
                        .cloned()
                        .collect()
                })
                .unwrap_or_default();

            let start = cursor.min(all_keys.len());
            let end = (start + count).min(all_keys.len());
            let next_cursor = if end >= all_keys.len() { 0 } else { end };
            let page: Vec<RespValue> = all_keys[start..end]
                .iter()
                .map(|k| RespValue::BulkString(k.as_bytes().to_vec()))
                .collect();

            RespValue::Array(vec![
                RespValue::BulkString(next_cursor.to_string().into_bytes()),
                RespValue::Array(page),
            ])
        }
        other => RespValue::Error(format!("ERR unknown command '{other}'")),
    }
}

fn mock_glob_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi = None;
    let mut star_ti = 0usize;
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            pi += 1;
            star_ti = ti;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

fn write_resp(writer: &mut impl Write, value: &RespValue) -> std::io::Result<()> {
    let mut buf = Vec::new();
    encode_resp_value(value, &mut buf);
    writer.write_all(&buf)?;
    writer.flush()
}

fn encode_resp_value(value: &RespValue, out: &mut Vec<u8>) {
    match value {
        RespValue::SimpleString(s) => {
            out.push(b'+');
            out.extend_from_slice(s.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        RespValue::Error(e) => {
            out.push(b'-');
            out.extend_from_slice(e.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        RespValue::Integer(n) => {
            out.extend_from_slice(format!(":{n}\r\n").as_bytes());
        }
        RespValue::BulkString(b) => {
            out.extend_from_slice(format!("${}\r\n", b.len()).as_bytes());
            out.extend_from_slice(b);
            out.extend_from_slice(b"\r\n");
        }
        RespValue::Null => {
            out.extend_from_slice(b"$-1\r\n");
        }
        RespValue::Array(items) => {
            out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
            for item in items {
                encode_resp_value(item, out);
            }
        }
    }
}

// -----------------------------------------------------------------------------
// In-memory RecordEmitter & RecordStream test harnesses
// -----------------------------------------------------------------------------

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

fn run_writer(cfg: Configuration, records: Vec<DefaultRecord>) -> Result<(), AddaxException> {
    let mut job = RedisWriterJob::new(cfg);
    job.init()?;
    job.prepare(&NoopLogger)?;
    let slices = job.split(1)?;
    let mut task = RedisWriterTask::new(slices[0].clone())?;
    task.prepare()?;
    let mut stream = VecStream::new(records);
    task.start_write(&mut stream, &NoopLogger)?;
    task.post()?;
    job.post(&NoopLogger)?;
    assert!(
        stream.dirty.is_empty(),
        "unexpected dirty records: {:?}",
        stream.dirty
    );
    Ok(())
}

fn run_reader(cfg: Configuration) -> Result<Vec<DefaultRecord>, AddaxException> {
    let mut job = RedisReaderJob::new(cfg);
    job.init()?;
    job.prepare(&NoopLogger)?;
    let slices = job.split(1)?;
    let task = RedisReaderTask::new(slices[0].clone())?;
    let mut emitter = VecEmitter::default();
    task.start_read(&mut emitter, &NoopLogger)?;
    job.post(&NoopLogger)?;
    assert!(
        emitter.dirty.is_empty(),
        "unexpected dirty records: {:?}",
        emitter.dirty
    );
    Ok(emitter.records)
}

// -----------------------------------------------------------------------------
// Unit Tests: RESP2 Encoder & Decoder
// -----------------------------------------------------------------------------

#[test]
fn resp2_codec_all_six_variants_binary_and_nested_arrays() -> TestResult {
    // 1. encode_command + decode_value roundtrip with binary bulk string
    let binary_payload = b"bin\x00\r\n\xffdata";
    let encoded = encode_command(&[b"SET", b"k:bin", binary_payload]);
    let mut cursor = Cursor::new(encoded);
    let decoded = decode_value(&mut cursor)?;
    assert_eq!(
        decoded,
        RespValue::Array(vec![
            RespValue::BulkString(b"SET".to_vec()),
            RespValue::BulkString(b"k:bin".to_vec()),
            RespValue::BulkString(binary_payload.to_vec()),
        ])
    );

    // 2. All 6 variants decoded sequentially from a single stream
    let stream_bytes = concat!(
        "+OK\r\n",
        "-ERR bad command\r\n",
        ":-42\r\n",
        "$5\r\nhello\r\n",
        "$-1\r\n",
        "*-1\r\n",
        "*3\r\n+inner\r\n:7\r\n*2\r\n$3\r\nfoo\r\n$-1\r\n"
    )
    .as_bytes();
    let mut r = Cursor::new(stream_bytes);

    assert_eq!(
        decode_value(&mut r)?,
        RespValue::SimpleString("OK".to_owned())
    );
    assert_eq!(
        decode_value(&mut r)?,
        RespValue::Error("ERR bad command".to_owned())
    );
    assert_eq!(decode_value(&mut r)?, RespValue::Integer(-42));
    assert_eq!(
        decode_value(&mut r)?,
        RespValue::BulkString(b"hello".to_vec())
    );
    assert_eq!(decode_value(&mut r)?, RespValue::Null);
    assert_eq!(decode_value(&mut r)?, RespValue::Null);
    assert_eq!(
        decode_value(&mut r)?,
        RespValue::Array(vec![
            RespValue::SimpleString("inner".to_owned()),
            RespValue::Integer(7),
            RespValue::Array(vec![
                RespValue::BulkString(b"foo".to_vec()),
                RespValue::Null,
            ]),
        ])
    );

    // 3. Malformed framing fails with ExecuteFail
    let mut bad_prefix = Cursor::new(b"!invalid\r\n");
    let err = decode_value(&mut bad_prefix).expect_err("expected unknown prefix error");
    assert_eq!(err.error_code(), ErrorCode::ExecuteFail);

    let mut missing_crlf = Cursor::new(b"+OK\n");
    let err2 = decode_value(&mut missing_crlf).expect_err("expected CRLF error");
    assert_eq!(err2.error_code(), ErrorCode::ExecuteFail);
    Ok(())
}

// -----------------------------------------------------------------------------
// E2E Tests: Full Mock RESP2 Server
// -----------------------------------------------------------------------------

#[test]
fn e2e_auth_select_all_types_roundtrip_and_expire() -> TestResult {
    let server = MockRedisServer::start(Some("s3cr3t"))?;

    // 1. Write string keys (testing prefix, delimiter, expire, and diverse ColumnTypes)
    let str_cfg = Configuration::from_json(
        &json!({
            "host": server.host(),
            "port": server.port(),
            "password": "s3cr3t",
            "dbIndex": 2,
            "dataType": "string",
            "keyPrefix": "app:",
            "keyIndexes": [0, 1],
            "keyDelimiter": ":",
            "expire": 120,
            "nullFormat": "NULL",
            "dateFormat": "yyyy-MM-dd",
            "batchSize": 2
        })
        .to_string(),
    )?;
    let mut r_str1 = DefaultRecord::new();
    r_str1.add_column(Column::from_string(Some("user")));
    r_str1.add_column(Column::from_i64(Some(101)));
    r_str1.add_column(Column::from_string(Some("alice")));

    let mut r_str2 = DefaultRecord::new();
    r_str2.add_column(Column::from_string(Some("meta")));
    r_str2.add_column(Column::from_bool(Some(true)));
    r_str2.add_column(Column::date_from_epoch_millis(Some(1_704_067_200_000))); // 2024-01-01 UTC

    let mut r_str3 = DefaultRecord::new();
    r_str3.add_column(Column::from_string(Some("empty")));
    r_str3.add_column(Column::from_f64(Some(3.5))?);
    r_str3.add_column(Column::null_string());

    run_writer(str_cfg, vec![r_str1, r_str2, r_str3])?;
    assert_eq!(server.get_ttl(2, "app:user:101"), Some(120));
    assert_eq!(server.get_ttl(2, "app:meta:true"), Some(120));
    assert_eq!(server.get_ttl(2, "app:empty:3.5"), Some(120));

    // 2. Write hash key
    let hash_cfg = Configuration::from_json(
        &json!({
            "connection": [{
                "uri": format!("redis://{}:{}", server.host(), server.port()),
                "auth": "s3cr3t",
                "dbIndex": 2
            }],
            "dataType": "hash",
            "keyPrefix": "app:"
        })
        .to_string(),
    )?;
    let mut r_hash = DefaultRecord::new();
    r_hash.add_column(Column::from_string(Some("profile:1")));
    r_hash.add_column(Column::from_string(Some("name")));
    r_hash.add_column(Column::from_string(Some("Bob")));
    r_hash.add_column(Column::from_string(Some("age")));
    r_hash.add_column(Column::from_i64(Some(30)));
    run_writer(hash_cfg, vec![r_hash])?;

    // 3. Write list key
    let list_cfg = Configuration::from_json(
        &json!({
            "host": server.host(),
            "port": server.port(),
            "password": "s3cr3t",
            "dbIndex": 2,
            "type": "list"
        })
        .to_string(),
    )?;
    let mut r_list = DefaultRecord::new();
    r_list.add_column(Column::from_string(Some("app:queue:1")));
    r_list.add_column(Column::from_string(Some("job-a")));
    r_list.add_column(Column::from_string(Some("job-b")));
    run_writer(list_cfg, vec![r_list])?;

    // 4. Write set key
    let set_cfg = Configuration::from_json(
        &json!({
            "host": server.host(),
            "port": server.port(),
            "password": "s3cr3t",
            "dbIndex": 2,
            "dataType": "set"
        })
        .to_string(),
    )?;
    let mut r_set = DefaultRecord::new();
    r_set.add_column(Column::from_string(Some("app:tags:1")));
    r_set.add_column(Column::from_string(Some("rust")));
    r_set.add_column(Column::from_string(Some("redis")));
    run_writer(set_cfg, vec![r_set])?;

    // 5. Write zset key
    let zset_cfg = Configuration::from_json(
        &json!({
            "host": server.host(),
            "port": server.port(),
            "password": "s3cr3t",
            "dbIndex": 2,
            "dataType": "zset"
        })
        .to_string(),
    )?;
    let mut r_zset = DefaultRecord::new();
    r_zset.add_column(Column::from_string(Some("app:scores:1")));
    r_zset.add_column(Column::from_f64(Some(10.5))?);
    r_zset.add_column(Column::from_string(Some("alice")));
    r_zset.add_column(Column::from_f64(Some(25.0))?);
    r_zset.add_column(Column::from_string(Some("bob")));
    run_writer(zset_cfg, vec![r_zset])?;

    // 6. Read back with SCAN (batchSize=2 for multi-page scan) + exclude filter
    let read_cfg = Configuration::from_json(
        &json!({
            "connection": [{
                "host": server.host(),
                "port": server.port(),
                "password": "s3cr3t",
                "dbIndex": 2
            }],
            "keys": "app:*",
            "exclude": ["app:empty:*"],
            "batchSize": 2,
            "mode": "standalone"
        })
        .to_string(),
    )?;
    let records = run_reader(read_cfg)?;

    let mut by_key: HashMap<String, (String, String)> = HashMap::new();
    for rec in records {
        let k = rec
            .get_column(0)
            .and_then(|c| c.as_string().ok().flatten())
            .unwrap_or_default();
        let t = rec
            .get_column(1)
            .and_then(|c| c.as_string().ok().flatten())
            .unwrap_or_default();
        let v = rec
            .get_column(2)
            .and_then(|c| c.as_string().ok().flatten())
            .unwrap_or_default();
        by_key.insert(k, (t, v));
    }

    assert!(
        !by_key.contains_key("app:empty:3.5"),
        "excluded key should not be emitted"
    );
    assert_eq!(
        by_key.get("app:user:101"),
        Some(&("string".to_owned(), "alice".to_owned()))
    );
    assert_eq!(
        by_key.get("app:meta:true"),
        Some(&("string".to_owned(), "2024-01-01".to_owned()))
    );

    let (htype, hval) = by_key.get("app:profile:1").expect("hash key missing");
    assert_eq!(htype, "hash");
    let hjson: Value = serde_json::from_str(hval)?;
    assert_eq!(hjson, json!({"age": "30", "name": "Bob"}));

    let (ltype, lval) = by_key.get("app:queue:1").expect("list key missing");
    assert_eq!(ltype, "list");
    let ljson: Value = serde_json::from_str(lval)?;
    assert_eq!(ljson, json!(["job-a", "job-b"]));

    let (stype, sval) = by_key.get("app:tags:1").expect("set key missing");
    assert_eq!(stype, "set");
    let sjson: Value = serde_json::from_str(sval)?;
    assert_eq!(sjson, json!(["redis", "rust"]));

    let (ztype, zval) = by_key.get("app:scores:1").expect("zset key missing");
    assert_eq!(ztype, "zset");
    let zjson: Value = serde_json::from_str(zval)?;
    assert_eq!(
        zjson,
        json!([
            {"member": "alice", "score": 10.5},
            {"member": "bob", "score": 25.0}
        ])
    );

    Ok(())
}

#[test]
fn e2e_overwrite_delete_and_flushdb() -> TestResult {
    let server = MockRedisServer::start(None)?;

    // Seed initial list
    let insert_cfg = Configuration::from_json(
        &json!({
            "host": server.host(),
            "port": server.port(),
            "dataType": "list",
            "writeMode": "insert"
        })
        .to_string(),
    )?;
    let mut r1 = DefaultRecord::new();
    r1.add_column(Column::from_string(Some("mylist")));
    r1.add_column(Column::from_string(Some("old1")));
    r1.add_column(Column::from_string(Some("old2")));
    run_writer(insert_cfg, vec![r1])?;

    // Overwrite list with fresh elements
    let overwrite_cfg = Configuration::from_json(
        &json!({
            "host": server.host(),
            "port": server.port(),
            "dataType": "list",
            "writeMode": "overwrite"
        })
        .to_string(),
    )?;
    let mut r2 = DefaultRecord::new();
    r2.add_column(Column::from_string(Some("mylist")));
    r2.add_column(Column::from_string(Some("new1")));
    run_writer(overwrite_cfg, vec![r2])?;

    let mut client = RedisClient::connect(&server.host(), server.port())?;
    assert_eq!(client.lrange("mylist", 0, -1)?, vec![b"new1".to_vec()]);

    // Add a second key, then delete only "mylist"
    client.set("keepme", b"still-here")?;
    let delete_cfg = Configuration::from_json(
        &json!({
            "host": server.host(),
            "port": server.port(),
            "writeMode": "delete"
        })
        .to_string(),
    )?;
    let mut r_del = DefaultRecord::new();
    r_del.add_column(Column::from_string(Some("mylist")));
    run_writer(delete_cfg, vec![r_del])?;

    assert_eq!(client.key_type("mylist")?, "none");
    assert_eq!(client.get("keepme")?, Some(b"still-here".to_vec()));
    assert_eq!(server.db_len(0), 1);

    // Flush DB via writer prepare
    let flush_cfg = Configuration::from_json(
        &json!({
            "host": server.host(),
            "port": server.port(),
            "flushDB": true
        })
        .to_string(),
    )?;
    run_writer(flush_cfg, Vec::new())?;
    assert_eq!(server.db_len(0), 0);
    Ok(())
}

#[test]
fn e2e_bad_auth_returns_login_error() -> TestResult {
    let server = MockRedisServer::start(Some("correct-pass"))?;

    let mut client = RedisClient::connect(&server.host(), server.port())?;
    let auth_err = client
        .auth("wrong-pass")
        .expect_err("expected LoginError on bad AUTH");
    assert_eq!(auth_err.error_code(), ErrorCode::LoginError);

    let read_cfg = Configuration::from_json(
        &json!({
            "host": server.host(),
            "port": server.port(),
            "password": "wrong-pass"
        })
        .to_string(),
    )?;
    let reader_err = run_reader(read_cfg).expect_err("expected LoginError in reader");
    assert_eq!(reader_err.error_code(), ErrorCode::LoginError);

    let write_cfg = Configuration::from_json(
        &json!({
            "host": server.host(),
            "port": server.port(),
            "password": "wrong-pass"
        })
        .to_string(),
    )?;
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_string(Some("k")));
    rec.add_column(Column::from_string(Some("v")));
    let writer_err = run_writer(write_cfg, vec![rec]).expect_err("expected LoginError in writer");
    assert_eq!(writer_err.error_code(), ErrorCode::LoginError);

    Ok(())
}

#[test]
fn e2e_unreachable_host_returns_connect_error() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let closed_port = listener.local_addr()?.port();
    drop(listener);

    let client_err = RedisClient::connect_with_timeouts(
        "127.0.0.1",
        closed_port,
        Some(Duration::from_millis(500)),
        Some(Duration::from_millis(500)),
        Some(Duration::from_millis(500)),
    )
    .expect_err("expected ConnectError on closed port");
    assert_eq!(client_err.error_code(), ErrorCode::ConnectError);

    let read_cfg = Configuration::from_json(
        &json!({
            "host": "127.0.0.1",
            "port": closed_port,
            "connectTimeoutMs": 500
        })
        .to_string(),
    )?;
    let reader_err = run_reader(read_cfg).expect_err("expected ConnectError in reader");
    assert_eq!(reader_err.error_code(), ErrorCode::ConnectError);

    Ok(())
}
