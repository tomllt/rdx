//! End-to-end and unit tests for `rdx-s3`:
//! - Deterministic AWS SigV4 signing (including official AWS S3 GET test vector)
//! - Pure-Rust `ListObjectsV2` XML parsing & entity unescaping
//! - In-process `TcpListener` mock S3/MinIO server E2E round-trips (CSV, wildcards,
//!   pagination, gzip compression, `truncate` / `nonConflict` / `append`, HTTP 403, and
//!   explicit `ConfigError` for unsupported `orc`/`parquet`/`lzo`).

use std::collections::{BTreeMap, VecDeque};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use chrono::{TimeZone, Utc};
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_s3::{
    NoopLogger, RecordEmitter, RecordStream, S3Client, S3Config, S3ReaderJob, S3ReaderTask,
    S3WriterJob, S3WriterTask, SignParams, parse_list_objects_v2_xml, sha256_hex, sign_request,
    unescape_xml_entities, uri_encode, wildcard_matches,
};
use serde_json::json;

const LOCAL_SCHEME: &str = "http";

// -----------------------------------------------------------------------------
// In-memory RecordEmitter & RecordStream helpers
// -----------------------------------------------------------------------------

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

    fn dirty(&mut self, _record: Option<DefaultRecord>, reason: &str) {
        self.dirty.push(reason.to_owned());
    }
}

struct VecStream {
    queue: VecDeque<DefaultRecord>,
    dirty: Vec<String>,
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

    fn dirty(&mut self, _record: DefaultRecord, reason: &str) {
        self.dirty.push(reason.to_owned());
    }
}

fn make_record(cols: Vec<Column>) -> DefaultRecord {
    let mut rec = DefaultRecord::new();
    for c in cols {
        rec.add_column(c);
    }
    rec
}

fn record_as_strings(rec: &DefaultRecord) -> Vec<Option<String>> {
    (0..rec.column_number())
        .map(|idx| {
            rec.get_column(idx)
                .and_then(|c| c.as_string().expect("as_string"))
        })
        .collect()
}

// -----------------------------------------------------------------------------
// In-process mock S3/MinIO HTTP/1.1 server
// -----------------------------------------------------------------------------

struct MockState {
    objects: BTreeMap<(String, String), Vec<u8>>,
    forbidden_buckets: Vec<String>,
    forbidden_keys: Vec<String>,
    page_size: usize,
    recorded_auth_headers: Vec<String>,
}

impl Default for MockState {
    fn default() -> Self {
        Self {
            objects: BTreeMap::new(),
            forbidden_buckets: Vec::new(),
            forbidden_keys: Vec::new(),
            page_size: 1000,
            recorded_auth_headers: Vec::new(),
        }
    }
}

struct MockS3Server {
    addr: SocketAddr,
    state: Arc<Mutex<MockState>>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl MockS3Server {
    fn start(page_size: usize) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock S3 listener");
        let addr = listener.local_addr().expect("local addr");
        let state = Arc::new(Mutex::new(MockState {
            page_size,
            ..MockState::default()
        }));
        let shutdown = Arc::new(AtomicBool::new(false));

        let state_bg = Arc::clone(&state);
        let shutdown_bg = Arc::clone(&shutdown);
        let handle = thread::spawn(move || {
            for incoming in listener.incoming() {
                if shutdown_bg.load(Ordering::SeqCst) {
                    break;
                }
                if let Ok(stream) = incoming {
                    handle_http_connection(stream, &state_bg);
                }
            }
        });

        Self {
            addr,
            state,
            shutdown,
            handle: Some(handle),
        }
    }

    fn endpoint(&self) -> String {
        format!("{LOCAL_SCHEME}://{}", self.addr)
    }

    fn put_raw(&self, bucket: &str, key: &str, body: Vec<u8>) {
        let mut guard = self.state.lock().expect("lock mock state");
        guard
            .objects
            .insert((bucket.to_owned(), key.to_owned()), body);
    }

    fn get_raw(&self, bucket: &str, key: &str) -> Option<Vec<u8>> {
        let guard = self.state.lock().expect("lock mock state");
        guard
            .objects
            .get(&(bucket.to_owned(), key.to_owned()))
            .cloned()
    }

    fn keys_in_bucket(&self, bucket: &str) -> Vec<String> {
        let guard = self.state.lock().expect("lock mock state");
        guard
            .objects
            .keys()
            .filter(|(b, _)| b == bucket)
            .map(|(_, k)| k.clone())
            .collect()
    }

    fn forbid_bucket(&self, bucket: &str) {
        let mut guard = self.state.lock().expect("lock mock state");
        guard.forbidden_buckets.push(bucket.to_owned());
    }

    fn recorded_auth_headers(&self) -> Vec<String> {
        let guard = self.state.lock().expect("lock mock state");
        guard.recorded_auth_headers.clone()
    }
}

impl Drop for MockS3Server {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn handle_http_connection(stream: TcpStream, state: &Arc<Mutex<MockState>>) {
    let mut reader = BufReader::new(stream);
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
        return;
    }

    let parts: Vec<&str> = request_line.split_whitespace().collect();
    if parts.len() < 2 {
        return;
    }
    let method = parts[0].to_owned();
    let target = parts[1].to_owned();

    let mut content_length: usize = 0;
    let mut auth_header: Option<String> = None;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            break;
        }
        if let Some((name, val)) = trimmed.split_once(':') {
            let lower = name.trim().to_ascii_lowercase();
            let v = val.trim();
            if lower == "content-length" {
                content_length = v.parse::<usize>().unwrap_or(0);
            } else if lower == "authorization" {
                auth_header = Some(v.to_owned());
            }
        }
    }

    let mut body = vec![0u8; content_length];
    if content_length > 0 && reader.read_exact(&mut body).is_err() {
        return;
    }

    let (raw_path, raw_query) = match target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (target.as_str(), ""),
    };

    let stripped = raw_path.trim_start_matches('/');
    let (bucket, key_opt) = match stripped.split_once('/') {
        Some((b, k)) if !k.is_empty() => (percent_decode(b), Some(percent_decode(k))),
        Some((b, _)) => (percent_decode(b), None),
        None => (percent_decode(stripped), None),
    };

    let query = parse_query(raw_query);

    let (status_line, content_type, resp_body) = {
        let mut guard = state.lock().expect("lock mock state");
        if let Some(auth) = auth_header {
            guard.recorded_auth_headers.push(auth);
        }

        let is_forbidden = guard.forbidden_buckets.contains(&bucket)
            || key_opt
                .as_ref()
                .is_some_and(|k| guard.forbidden_keys.contains(k));

        if is_forbidden {
            (
                "403 Forbidden",
                "application/xml",
                b"<Error><Code>AccessDenied</Code></Error>".to_vec(),
            )
        } else if method == "PUT" {
            if let Some(key) = key_opt {
                guard.objects.insert((bucket, key), body);
                ("200 OK", "text/plain", Vec::new())
            } else {
                ("400 Bad Request", "text/plain", b"missing key".to_vec())
            }
        } else if method == "GET" && query.get("list-type").is_some_and(|v| v == "2") {
            let prefix = query.get("prefix").map(String::as_str).unwrap_or("");
            let offset = query
                .get("continuation-token")
                .and_then(|t| t.parse::<usize>().ok())
                .unwrap_or(0);
            let matching: Vec<String> = guard
                .objects
                .keys()
                .filter(|(b, k)| b == &bucket && k.starts_with(prefix))
                .map(|(_, k)| k.clone())
                .collect();
            let end = (offset + guard.page_size).min(matching.len());
            let page_keys = if offset < matching.len() {
                &matching[offset..end]
            } else {
                &[]
            };
            let truncated = end < matching.len();
            let mut xml =
                String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>");
            xml.push_str(&format!("<IsTruncated>{truncated}</IsTruncated>"));
            if truncated {
                xml.push_str(&format!(
                    "<NextContinuationToken>{end}</NextContinuationToken>"
                ));
            }
            for k in page_keys {
                xml.push_str("<Contents><Key>");
                xml.push_str(&escape_xml(k));
                xml.push_str("</Key></Contents>");
            }
            xml.push_str("</ListBucketResult>");
            ("200 OK", "application/xml", xml.into_bytes())
        } else if method == "GET" {
            match key_opt.and_then(|k| guard.objects.get(&(bucket, k)).cloned()) {
                Some(data) => ("200 OK", "application/octet-stream", data),
                None => (
                    "404 Not Found",
                    "application/xml",
                    b"<Error><Code>NoSuchKey</Code></Error>".to_vec(),
                ),
            }
        } else if method == "DELETE" {
            if let Some(key) = key_opt {
                guard.objects.remove(&(bucket, key));
                ("204 No Content", "text/plain", Vec::new())
            } else {
                ("400 Bad Request", "text/plain", b"missing key".to_vec())
            }
        } else {
            ("405 Method Not Allowed", "text/plain", Vec::new())
        }
    };

    let mut stream = reader.into_inner();
    let header = format!(
        "HTTP/1.1 {status_line}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        resp_body.len()
    );
    let _ = stream.write_all(header.as_bytes());
    let _ = stream.write_all(&resp_body);
    let _ = stream.flush();
}

fn parse_query(raw: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    if raw.is_empty() {
        return map;
    }
    for pair in raw.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            map.insert(percent_decode(k), percent_decode(v));
        } else if !pair.is_empty() {
            map.insert(percent_decode(pair), String::new());
        }
    }
    map
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let decoded = if bytes[i] == b'%' && i + 2 < bytes.len() {
            hex_val(bytes[i + 1]).zip(hex_val(bytes[i + 2]))
        } else {
            None
        };
        if let Some((hi, lo)) = decoded {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

const fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn escape_xml(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

// -----------------------------------------------------------------------------
// 1. SigV4 & XML unit tests
// -----------------------------------------------------------------------------

#[test]
fn sigv4_deterministic_signing_and_official_aws_s3_get_vector() {
    // Empty payload SHA-256 vector
    assert_eq!(
        sha256_hex(b""),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );

    // URI encoding preserves '/' when encode_slash == false and encodes it when true
    assert_eq!(
        uri_encode("dir/file name+1.csv", false),
        "dir/file%20name%2B1.csv"
    );
    assert_eq!(uri_encode("a/b", true), "a%2Fb");

    // Official AWS Signature Version 4 S3 GET Object test vector
    let ts = Utc
        .with_ymd_and_hms(2013, 5, 24, 0, 0, 0)
        .single()
        .expect("valid timestamp");
    let signed = sign_request(&SignParams {
        method: "GET",
        host: "examplebucket.s3.amazonaws.com",
        canonical_uri: "/test.txt",
        query_params: &[],
        extra_headers: &[("Range", "bytes=0-9")],
        payload: &[],
        access_id: "AKIAIOSFODNN7EXAMPLE",
        access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        session_token: None,
        region: "us-east-1",
        service: "s3",
        timestamp: ts,
    })
    .expect("sign_request");

    assert_eq!(
        signed.signature,
        "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
    );
    assert_eq!(signed.signature.len(), 64);
    assert!(
        signed
            .signature
            .chars()
            .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c))
    );
    assert!(signed.authorization.starts_with("AWS4-HMAC-SHA256 "));
    assert!(
        signed
            .authorization
            .contains("Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request")
    );
    assert!(
        signed
            .authorization
            .contains("SignedHeaders=host;range;x-amz-content-sha256;x-amz-date")
    );
    assert!(
        signed
            .authorization
            .contains(&format!("Signature={}", signed.signature))
    );

    // Session token inclusion produces x-amz-security-token in SignedHeaders
    let with_token = sign_request(&SignParams {
        method: "GET",
        host: "examplebucket.s3.amazonaws.com",
        canonical_uri: "/test.txt",
        query_params: &[],
        extra_headers: &[],
        payload: &[],
        access_id: "AKIAIOSFODNN7EXAMPLE",
        access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        session_token: Some("AQoDYXdzEJr///token"),
        region: "us-east-1",
        service: "s3",
        timestamp: ts,
    })
    .expect("sign with session token");
    assert_eq!(
        with_token.x_amz_security_token.as_deref(),
        Some("AQoDYXdzEJr///token")
    );
    assert!(with_token.signed_headers.contains("x-amz-security-token"));
}

#[test]
fn list_objects_v2_xml_parsing_and_wildcards() {
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>demo</Name>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>page&amp;2</NextContinuationToken>
  <Contents><Key>data/a&amp;b.csv</Key></Contents>
  <Contents><Key>data/c&lt;d&gt;&quot;e&apos;.csv</Key></Contents>
</ListBucketResult>"#;

    let page = parse_list_objects_v2_xml(xml);
    assert!(page.is_truncated);
    assert_eq!(page.next_continuation_token.as_deref(), Some("page&2"));
    assert_eq!(
        page.keys,
        vec!["data/a&b.csv".to_owned(), "data/c<d>\"e'.csv".to_owned(),]
    );
    assert_eq!(unescape_xml_entities("x&#x20;y&#33;"), "x y!");

    assert!(wildcard_matches(
        "exports/users_*.csv",
        "exports/users_0001.csv"
    ));
    assert!(!wildcard_matches(
        "exports/users_*.csv",
        "exports/orders_0001.csv"
    ));
    assert!(wildcard_matches(
        "logs/2026-??-01.txt",
        "logs/2026-12-01.txt"
    ));
    assert!(!wildcard_matches(
        "logs/2026-??-01.txt",
        "logs/2026-1-01.txt"
    ));
}

// -----------------------------------------------------------------------------
// 2. E2E Mock S3/MinIO Tests
// -----------------------------------------------------------------------------

#[test]
fn e2e_csv_write_list_read_roundtrip_with_wildcards_and_pagination() {
    // page_size = 1 forces ListObjectsV2 continuation token pagination across multiple keys
    let server = MockS3Server::start(1);
    let logger = NoopLogger;

    let writer_conf = Configuration::from_json(
        &json!({
            "endpoint": server.endpoint(),
            "region": "us-east-1",
            "accessId": "minioadmin",
            "accessKey": "minioadmin123",
            "bucket": "warehouse",
            "object": "exports/users.csv",
            "pathStyleAccessEnabled": true,
            "fileFormat": "csv",
            "writeMode": "truncate",
            "fieldDelimiter": ",",
            "nullFormat": "\\N",
            "header": ["id", "name", "note", "active"]
        })
        .to_string(),
    )
    .expect("writer conf");

    let mut writer_job = S3WriterJob::new(writer_conf);
    writer_job.init(&logger).expect("writer init");
    writer_job.prepare(&logger).expect("writer prepare");
    let writer_splits = writer_job.split(2, &logger).expect("writer split");
    assert_eq!(writer_splits.len(), 2);

    let batch1 = vec![make_record(vec![
        Column::from_i64(Some(1)),
        Column::from_string(Some("Alice, \"A\"")),
        Column::null_string(),
        Column::from_bool(Some(true)),
    ])];
    let batch2 = vec![make_record(vec![
        Column::from_i64(Some(2)),
        Column::from_string(Some("你好,世界")),
        Column::from_string(Some("ok")),
        Column::from_bool(Some(false)),
    ])];

    for (slice_conf, batch) in writer_splits.into_iter().zip([batch1, batch2]) {
        let mut task = S3WriterTask::new(slice_conf).expect("writer task");
        task.prepare().expect("writer task prepare");
        let mut stream = VecStream::new(batch);
        task.start_write(&mut stream, &logger)
            .expect("writer task start_write");
    }
    writer_job.post().expect("writer post");

    let stored_keys = server.keys_in_bucket("warehouse");
    assert_eq!(
        stored_keys,
        vec![
            "exports/users_0001.csv".to_owned(),
            "exports/users_0002.csv".to_owned(),
        ]
    );

    // Now read back via wildcard pattern across paginated ListObjectsV2
    let reader_conf = Configuration::from_json(
        &json!({
            "endpoint": server.endpoint(),
            "region": "us-east-1",
            "accessId": "minioadmin",
            "accessKey": "minioadmin123",
            "bucket": "warehouse",
            "object": ["exports/users_*.csv"],
            "pathStyleAccessEnabled": true,
            "fileFormat": "csv",
            "fieldDelimiter": ",",
            "nullFormat": "\\N",
            "skipHeader": true,
            "column": [
                {"index": 0, "type": "long"},
                {"index": 1, "type": "string"},
                {"index": 2, "type": "string"},
                {"index": 3, "type": "boolean"}
            ]
        })
        .to_string(),
    )
    .expect("reader conf");

    let mut reader_job = S3ReaderJob::new(reader_conf);
    reader_job.init().expect("reader init");
    reader_job.prepare(&logger).expect("reader prepare");
    assert_eq!(reader_job.resolved_objects().len(), 2);

    let reader_splits = reader_job.split(2).expect("reader split");
    let mut emitter = VecEmitter::default();
    for slice_conf in reader_splits {
        let task = S3ReaderTask::new(slice_conf).expect("reader task");
        task.start_read(&mut emitter, &logger)
            .expect("reader start_read");
    }
    reader_job.post().expect("reader post");

    assert!(emitter.dirty.is_empty());
    assert_eq!(emitter.records.len(), 2);
    let rows: Vec<Vec<Option<String>>> = emitter.records.iter().map(record_as_strings).collect();
    assert_eq!(
        rows,
        vec![
            vec![
                Some("1".to_owned()),
                Some("Alice, \"A\"".to_owned()),
                None,
                Some("true".to_owned()),
            ],
            vec![
                Some("2".to_owned()),
                Some("你好,世界".to_owned()),
                Some("ok".to_owned()),
                Some("false".to_owned()),
            ],
        ]
    );

    // Every request carried a valid SigV4 Authorization header
    let auths = server.recorded_auth_headers();
    assert!(!auths.is_empty());
    assert!(
        auths
            .iter()
            .all(|h| h.starts_with("AWS4-HMAC-SHA256 Credential=minioadmin/"))
    );
}

#[test]
fn e2e_gzip_compressed_roundtrip() {
    let server = MockS3Server::start(100);
    let logger = NoopLogger;

    let writer_conf = Configuration::from_json(
        &json!({
            "endpoint": server.endpoint(),
            "region": "us-west-2",
            "accessId": "ak",
            "accessKey": "sk",
            "bucket": "compressed-bucket",
            "object": "daily/metrics.csv",
            "pathStyleAccessEnabled": true,
            "fileFormat": "csv",
            "writeMode": "truncate",
            "compress": "gz",
            "fieldDelimiter": ","
        })
        .to_string(),
    )
    .expect("writer conf");

    let mut writer_job = S3WriterJob::new(writer_conf);
    writer_job.init(&logger).expect("init");
    writer_job.prepare(&logger).expect("prepare");
    let splits = writer_job.split(1, &logger).expect("split");

    let mut task = S3WriterTask::new(splits[0].clone()).expect("task");
    task.prepare().expect("task prepare");
    assert_eq!(task.target_object(), "daily/metrics.csv.gz");

    let mut stream = VecStream::new(vec![
        make_record(vec![
            Column::from_i64(Some(100)),
            Column::from_string(Some("gzip-ok")),
        ]),
        make_record(vec![
            Column::from_i64(Some(200)),
            Column::from_string(Some("second-row")),
        ]),
    ]);
    task.start_write(&mut stream, &logger).expect("write");

    let raw_gz = server
        .get_raw("compressed-bucket", "daily/metrics.csv.gz")
        .expect("stored gz object");
    assert!(raw_gz.len() >= 2 && raw_gz[0] == 0x1f && raw_gz[1] == 0x8b);

    let reader_conf = Configuration::from_json(
        &json!({
            "endpoint": server.endpoint(),
            "region": "us-west-2",
            "accessId": "ak",
            "accessKey": "sk",
            "bucket": "compressed-bucket",
            "object": "daily/metrics.csv.gz",
            "pathStyleAccessEnabled": true,
            "fileFormat": "csv",
            "compress": "gz",
            "fieldDelimiter": ",",
            "column": [
                {"index": 0, "type": "long"},
                {"index": 1, "type": "string"}
            ]
        })
        .to_string(),
    )
    .expect("reader conf");

    let mut reader_job = S3ReaderJob::new(reader_conf);
    reader_job.init().expect("reader init");
    reader_job.prepare(&logger).expect("reader prepare");
    let r_splits = reader_job.split(1).expect("reader split");

    let mut emitter = VecEmitter::default();
    let r_task = S3ReaderTask::new(r_splits[0].clone()).expect("r_task");
    r_task.start_read(&mut emitter, &logger).expect("read gz");

    assert_eq!(emitter.records.len(), 2);
    assert_eq!(
        record_as_strings(&emitter.records[0]),
        vec![Some("100".to_owned()), Some("gzip-ok".to_owned())]
    );
    assert_eq!(
        record_as_strings(&emitter.records[1]),
        vec![Some("200".to_owned()), Some("second-row".to_owned())]
    );
}

#[test]
fn e2e_write_modes_nonconflict_truncate_and_append() {
    let server = MockS3Server::start(100);
    let logger = NoopLogger;
    server.put_raw("bkt", "out/data.csv", b"id,val\n1,old\n".to_vec());

    // 1. nonConflict rejects existing matching object with IllegalValue
    let nc_conf = Configuration::from_json(
        &json!({
            "endpoint": server.endpoint(),
            "region": "us-east-1",
            "accessId": "ak",
            "accessKey": "sk",
            "bucket": "bkt",
            "object": "out/data.csv",
            "writeMode": "nonConflict",
            "fileFormat": "csv"
        })
        .to_string(),
    )
    .expect("nc conf");
    let mut nc_job = S3WriterJob::new(nc_conf);
    nc_job.init(&logger).expect("nc init");
    let nc_err = nc_job
        .prepare(&logger)
        .expect_err("nonConflict must fail on existing object");
    assert_eq!(nc_err.error_code(), ErrorCode::IllegalValue);

    // 2. append preserves existing content and omits duplicate header
    let append_conf = Configuration::from_json(
        &json!({
            "endpoint": server.endpoint(),
            "region": "us-east-1",
            "accessId": "ak",
            "accessKey": "sk",
            "bucket": "bkt",
            "object": "out/data.csv",
            "writeMode": "append",
            "fileFormat": "csv",
            "header": ["id", "val"]
        })
        .to_string(),
    )
    .expect("append conf");
    let mut append_job = S3WriterJob::new(append_conf);
    append_job.init(&logger).expect("append init");
    append_job.prepare(&logger).expect("append prepare");
    let append_splits = append_job.split(1, &logger).expect("append split");
    let mut append_task = S3WriterTask::new(append_splits[0].clone()).expect("append task");
    append_task.prepare().expect("append task prepare");
    let mut stream = VecStream::new(vec![make_record(vec![
        Column::from_i64(Some(2)),
        Column::from_string(Some("new")),
    ])]);
    append_task
        .start_write(&mut stream, &logger)
        .expect("append write");
    let appended =
        String::from_utf8(server.get_raw("bkt", "out/data.csv").expect("raw")).expect("utf8");
    assert_eq!(appended, "id,val\n1,old\n2,new\n");

    // 3. truncate deletes existing matching object before writing
    let trunc_conf = Configuration::from_json(
        &json!({
            "endpoint": server.endpoint(),
            "region": "us-east-1",
            "accessId": "ak",
            "accessKey": "sk",
            "bucket": "bkt",
            "object": "out/data.csv",
            "writeMode": "truncate",
            "fileFormat": "csv"
        })
        .to_string(),
    )
    .expect("trunc conf");
    let mut trunc_job = S3WriterJob::new(trunc_conf);
    trunc_job.init(&logger).expect("trunc init");
    trunc_job.prepare(&logger).expect("trunc prepare");
    assert!(server.get_raw("bkt", "out/data.csv").is_none());
}

#[test]
fn e2e_permission_error_403_and_explicit_unsupported_formats() {
    let server = MockS3Server::start(100);
    server.forbid_bucket("locked-bucket");
    let logger = NoopLogger;

    let client = S3Client::new(S3Config {
        endpoint: Some(server.endpoint()),
        region: "us-east-1".to_owned(),
        bucket: "locked-bucket".to_owned(),
        access_id: "ak".to_owned(),
        access_key: "sk".to_owned(),
        session_token: None,
        path_style: true,
    })
    .expect("client");

    let list_err = client
        .list_objects_v2("")
        .expect_err("403 must map to PermissionError");
    assert_eq!(list_err.error_code(), ErrorCode::PermissionError);

    let get_err = client
        .get_object("secret.csv")
        .expect_err("403 must map to PermissionError");
    assert_eq!(get_err.error_code(), ErrorCode::PermissionError);

    // Unsupported parquet / orc explicitly rejected with ConfigError
    for (param_key, bad_val) in [("fileFormat", "parquet"), ("fileType", "orc")] {
        let mut obj = serde_json::Map::new();
        obj.insert("endpoint".to_owned(), json!(server.endpoint()));
        obj.insert("region".to_owned(), json!("us-east-1"));
        obj.insert("accessId".to_owned(), json!("ak"));
        obj.insert("accessKey".to_owned(), json!("sk"));
        obj.insert("bucket".to_owned(), json!("bkt"));
        obj.insert("object".to_owned(), json!("out/file"));
        obj.insert(param_key.to_owned(), json!(bad_val));
        let conf =
            Configuration::from_json(&serde_json::Value::Object(obj).to_string()).expect("conf");
        let mut job = S3WriterJob::new(conf);
        let err = job
            .init(&logger)
            .expect_err("orc/parquet must be rejected with ConfigError");
        assert_eq!(err.error_code(), ErrorCode::ConfigError);
    }

    // Unsupported LZO compression rejected with ConfigError
    let lzo_conf = Configuration::from_json(
        &json!({
            "endpoint": server.endpoint(),
            "region": "us-east-1",
            "accessId": "ak",
            "accessKey": "sk",
            "bucket": "bkt",
            "object": "in/file.csv.lzo",
            "compress": "lzo",
            "column": ["*"]
        })
        .to_string(),
    )
    .expect("lzo conf");
    let mut r_job = S3ReaderJob::new(lzo_conf);
    let lzo_err = r_job
        .init()
        .expect_err("lzo must be rejected with ConfigError");
    assert_eq!(lzo_err.error_code(), ErrorCode::ConfigError);
}
