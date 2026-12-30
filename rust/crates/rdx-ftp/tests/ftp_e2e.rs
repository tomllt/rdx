#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_ftp::{
    FtpClient, FtpReaderJob, FtpReaderTask, FtpWriterJob, FtpWriterTask, parse_epsv_port,
    parse_pasv_addr,
};
use rdx_storage::{NoopLogger, RecordEmitter, RecordStream};
use serde_json::json;

type TestResult = Result<(), Box<dyn std::error::Error>>;

struct MockFs {
    username: String,
    password: String,
    disable_pasv: bool,
    dirs: BTreeSet<String>,
    files: BTreeMap<String, Vec<u8>>,
    commands: Vec<String>,
}

impl MockFs {
    fn new(username: &str, password: &str, disable_pasv: bool) -> Self {
        let mut dirs = BTreeSet::new();
        dirs.insert("/".to_owned());
        Self {
            username: username.to_owned(),
            password: password.to_owned(),
            disable_pasv,
            dirs,
            files: BTreeMap::new(),
            commands: Vec::new(),
        }
    }

    fn ensure_parent_dirs(&mut self, file_path: &str) {
        let mut current = String::new();
        let parts: Vec<&str> = file_path.split('/').filter(|s| !s.is_empty()).collect();
        if parts.len() <= 1 {
            return;
        }
        for seg in &parts[..parts.len() - 1] {
            current.push('/');
            current.push_str(seg);
            self.dirs.insert(current.clone());
        }
    }

    fn direct_children(&self, dir: &str) -> Vec<String> {
        let normalized = normalize_path(dir);
        let mut out = BTreeSet::new();
        for d in &self.dirs {
            if d != &normalized && parent_of(d) == normalized {
                out.insert(d.clone());
            }
        }
        for f in self.files.keys() {
            if parent_of(f) == normalized {
                out.insert(f.clone());
            }
        }
        out.into_iter().collect()
    }
}

struct MockFtpServer {
    addr: SocketAddr,
    state: Arc<Mutex<MockFs>>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl MockFtpServer {
    fn start(username: &str, password: &str, disable_pasv: bool) -> Result<Self, std::io::Error> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let addr = listener.local_addr()?;
        let state = Arc::new(Mutex::new(MockFs::new(username, password, disable_pasv)));
        let stop = Arc::new(AtomicBool::new(false));

        let thread_state = Arc::clone(&state);
        let thread_stop = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            for incoming in listener.incoming() {
                if thread_stop.load(Ordering::SeqCst) {
                    break;
                }
                if let Ok(stream) = incoming {
                    let conn_state = Arc::clone(&thread_state);
                    let _ = thread::spawn(move || handle_client(stream, conn_state));
                }
            }
        });

        Ok(Self {
            addr,
            state,
            stop,
            handle: Some(handle),
        })
    }

    fn port(&self) -> u16 {
        self.addr.port()
    }

    fn host(&self) -> &'static str {
        "127.0.0.1"
    }

    fn commands(&self) -> Vec<String> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .commands
            .clone()
    }

    fn files(&self) -> BTreeMap<String, Vec<u8>> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .files
            .clone()
    }
}

impl Drop for MockFtpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn handle_client(mut stream: TcpStream, state: Arc<Mutex<MockFs>>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));

    let Ok(read_clone) = stream.try_clone() else {
        return;
    };
    let mut reader = BufReader::new(read_clone);

    // RFC 959 multi-line greeting.
    if write_line(&mut stream, "220-Welcome to rdx-ftp mock server").is_err()
        || write_line(&mut stream, "220 Ready for commands").is_err()
    {
        return;
    }

    let mut cwd = "/".to_owned();
    let mut pending_user: Option<String> = None;
    let mut authed = false;
    let mut data_listener: Option<TcpListener> = None;

    loop {
        let mut line = String::new();
        let Ok(n) = reader.read_line(&mut line) else {
            break;
        };
        if n == 0 {
            break;
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            continue;
        }

        let (verb_raw, arg) = match trimmed.split_once(' ') {
            Some((v, a)) => (v, a.trim()),
            None => (trimmed, ""),
        };
        let verb = verb_raw.to_ascii_uppercase();
        {
            let mut fs = state.lock().unwrap_or_else(PoisonError::into_inner);
            fs.commands.push(verb.clone());
        }

        match verb.as_str() {
            "USER" => {
                pending_user = Some(arg.to_owned());
                if write_line(&mut stream, "331 Password required").is_err() {
                    break;
                }
            }
            "PASS" => {
                let ok = {
                    let fs = state.lock().unwrap_or_else(PoisonError::into_inner);
                    pending_user.as_deref() == Some(fs.username.as_str()) && arg == fs.password
                };
                if ok {
                    authed = true;
                    if write_line(&mut stream, "230 User logged in").is_err() {
                        break;
                    }
                } else if write_line(&mut stream, "530 Login incorrect").is_err() {
                    break;
                }
            }
            "QUIT" => {
                let _ = write_line(&mut stream, "221 Goodbye");
                break;
            }
            _ if !authed => {
                if write_line(&mut stream, "530 Not logged in").is_err() {
                    break;
                }
            }
            "TYPE" => {
                if write_line(&mut stream, "200 Type set to I").is_err() {
                    break;
                }
            }
            "PWD" => {
                if write_line(&mut stream, &format!("257 \"{cwd}\" is current directory")).is_err()
                {
                    break;
                }
            }
            "CWD" => {
                let target = resolve_path(&cwd, arg);
                let exists = {
                    let fs = state.lock().unwrap_or_else(PoisonError::into_inner);
                    fs.dirs.contains(&target)
                };
                if exists {
                    cwd = target;
                    if write_line(&mut stream, "250 Directory changed").is_err() {
                        break;
                    }
                } else if write_line(&mut stream, "550 No such directory").is_err() {
                    break;
                }
            }
            "MKD" => {
                let target = resolve_path(&cwd, arg);
                {
                    let mut fs = state.lock().unwrap_or_else(PoisonError::into_inner);
                    fs.dirs.insert(target.clone());
                }
                if write_line(&mut stream, &format!("257 \"{target}\" created")).is_err() {
                    break;
                }
            }
            "PASV" => {
                let disable_pasv = state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .disable_pasv;
                if disable_pasv {
                    if write_line(&mut stream, "502 PASV not implemented").is_err() {
                        break;
                    }
                    continue;
                }
                let Ok(dl) = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)) else {
                    let _ = write_line(&mut stream, "425 Cannot open passive socket");
                    continue;
                };
                let Ok(local_addr) = dl.local_addr() else {
                    let _ = write_line(&mut stream, "425 Cannot inspect passive socket");
                    continue;
                };
                let port = local_addr.port();
                let p1 = port >> 8;
                let p2 = port & 0xFF;
                data_listener = Some(dl);
                if write_line(
                    &mut stream,
                    &format!("227 Entering Passive Mode (127,0,0,1,{p1},{p2})"),
                )
                .is_err()
                {
                    break;
                }
            }
            "EPSV" => {
                let Ok(dl) = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)) else {
                    let _ = write_line(&mut stream, "425 Cannot open extended passive socket");
                    continue;
                };
                let Ok(local_addr) = dl.local_addr() else {
                    let _ = write_line(&mut stream, "425 Cannot inspect extended passive socket");
                    continue;
                };
                let port = local_addr.port();
                data_listener = Some(dl);
                if write_line(
                    &mut stream,
                    &format!("229 Entering Extended Passive Mode (|||{port}|)"),
                )
                .is_err()
                {
                    break;
                }
            }
            "NLST" => {
                let Some(dl) = data_listener.take() else {
                    let _ = write_line(&mut stream, "425 Use PASV or EPSV first");
                    continue;
                };
                let target = if arg.is_empty() {
                    cwd.clone()
                } else {
                    resolve_path(&cwd, arg)
                };
                let listing = {
                    let fs = state.lock().unwrap_or_else(PoisonError::into_inner);
                    if fs.dirs.contains(&target) {
                        Some(fs.direct_children(&target))
                    } else if fs.files.contains_key(&target) {
                        Some(vec![target])
                    } else {
                        None
                    }
                };
                let Some(entries) = listing else {
                    if write_line(&mut stream, "550 No such file or directory").is_err() {
                        break;
                    }
                    continue;
                };
                if write_line(&mut stream, "150 Opening data connection for NLST").is_err() {
                    break;
                }
                if let Ok((mut data_sock, _)) = dl.accept() {
                    for entry in entries {
                        let _ = write!(data_sock, "{entry}\r\n");
                    }
                    let _ = data_sock.flush();
                }
                if write_line(&mut stream, "226 Transfer complete").is_err() {
                    break;
                }
            }
            "RETR" => {
                let Some(dl) = data_listener.take() else {
                    let _ = write_line(&mut stream, "425 Use PASV or EPSV first");
                    continue;
                };
                let target = resolve_path(&cwd, arg);
                let payload = {
                    let fs = state.lock().unwrap_or_else(PoisonError::into_inner);
                    fs.files.get(&target).cloned()
                };
                let Some(bytes) = payload else {
                    if write_line(&mut stream, "550 File not found").is_err() {
                        break;
                    }
                    continue;
                };
                if write_line(&mut stream, "150 Opening binary data connection").is_err() {
                    break;
                }
                if let Ok((mut data_sock, _)) = dl.accept() {
                    let _ = data_sock.write_all(&bytes);
                    let _ = data_sock.flush();
                }
                if write_line(&mut stream, "226 Transfer complete").is_err() {
                    break;
                }
            }
            "STOR" | "APPE" => {
                let Some(dl) = data_listener.take() else {
                    let _ = write_line(&mut stream, "425 Use PASV or EPSV first");
                    continue;
                };
                let target = resolve_path(&cwd, arg);
                if write_line(&mut stream, "150 Ok to send data").is_err() {
                    break;
                }
                let mut buf = Vec::new();
                if let Ok((mut data_sock, _)) = dl.accept() {
                    let _ = data_sock.read_to_end(&mut buf);
                }
                {
                    let mut fs = state.lock().unwrap_or_else(PoisonError::into_inner);
                    fs.ensure_parent_dirs(&target);
                    if verb == "APPE" {
                        fs.files.entry(target).or_default().extend_from_slice(&buf);
                    } else {
                        fs.files.insert(target, buf);
                    }
                }
                if write_line(&mut stream, "226 Transfer complete").is_err() {
                    break;
                }
            }
            "DELE" => {
                let target = resolve_path(&cwd, arg);
                let removed = {
                    let mut fs = state.lock().unwrap_or_else(PoisonError::into_inner);
                    fs.files.remove(&target).is_some()
                };
                if removed {
                    if write_line(&mut stream, "250 File deleted").is_err() {
                        break;
                    }
                } else if write_line(&mut stream, "550 File not found").is_err() {
                    break;
                }
            }
            _ => {
                if write_line(&mut stream, "502 Command not implemented").is_err() {
                    break;
                }
            }
        }
    }
}

fn write_line(stream: &mut TcpStream, line: &str) -> std::io::Result<()> {
    write!(stream, "{line}\r\n")?;
    stream.flush()
}

fn resolve_path(cwd: &str, arg: &str) -> String {
    if arg.starts_with('/') {
        normalize_path(arg)
    } else if cwd == "/" {
        normalize_path(&format!("/{arg}"))
    } else {
        normalize_path(&format!("{cwd}/{arg}"))
    }
}

fn normalize_path(raw: &str) -> String {
    let mut parts = Vec::new();
    for seg in raw.trim().split('/') {
        if !seg.is_empty() && seg != "." {
            parts.push(seg);
        }
    }
    if parts.is_empty() {
        "/".to_owned()
    } else {
        format!("/{}", parts.join("/"))
    }
}

fn parent_of(path: &str) -> String {
    let trimmed = path.trim_end_matches('/');
    match trimmed.rfind('/') {
        Some(0) | None => "/".to_owned(),
        Some(idx) => trimmed[..idx].to_owned(),
    }
}

struct VecRecordStream {
    records: VecDeque<DefaultRecord>,
    dirty: Vec<String>,
}

impl VecRecordStream {
    fn new(records: Vec<DefaultRecord>) -> Self {
        Self {
            records: records.into(),
            dirty: Vec::new(),
        }
    }
}

impl RecordStream for VecRecordStream {
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException> {
        Ok(self.records.pop_front())
    }

    fn dirty(&mut self, _record: DefaultRecord, msg: &str) {
        self.dirty.push(msg.to_owned());
    }
}

struct CollectingEmitter {
    records: Vec<DefaultRecord>,
    dirty: Vec<String>,
}

impl CollectingEmitter {
    fn new() -> Self {
        Self {
            records: Vec::new(),
            dirty: Vec::new(),
        }
    }
}

impl RecordEmitter for CollectingEmitter {
    fn send(&mut self, record: DefaultRecord) -> Result<(), AddaxException> {
        self.records.push(record);
        Ok(())
    }

    fn dirty(&mut self, _record: Option<DefaultRecord>, msg: &str) {
        self.dirty.push(msg.to_owned());
    }
}

fn make_record(id: i64, name: &str, note: Option<&str>) -> DefaultRecord {
    let mut rec = DefaultRecord::new();
    rec.add_column(Column::from_i64(Some(id)));
    rec.add_column(Column::from_string(Some(name)));
    match note {
        Some(text) => rec.add_column(Column::from_string(Some(text))),
        None => rec.add_column(Column::null_string()),
    }
    rec
}

fn col_str(
    record: &DefaultRecord,
    idx: usize,
) -> Result<Option<String>, Box<dyn std::error::Error>> {
    let Some(col) = record.get_column(idx) else {
        return Ok(None);
    };
    Ok(col.as_string()?)
}

#[test]
fn pasv_and_epsv_parsers_handle_valid_and_malformed_replies() -> TestResult {
    let addr = parse_pasv_addr("Entering Passive Mode (127,0,0,1,19,136)")?;
    assert_eq!(
        addr,
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), (19 << 8) | 136)
    );

    let bare = parse_pasv_addr("192,168,1,10,0,21")?;
    assert_eq!(
        bare,
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10)), 21)
    );

    let port_zero = parse_pasv_addr("Entering Passive Mode (127,0,0,1,0,0)");
    assert!(port_zero.is_err());
    if let Err(err) = port_zero {
        assert_eq!(err.error_code(), ErrorCode::IoError);
    }

    let bad_pasv = parse_pasv_addr("Entering Passive Mode (not,valid)");
    assert!(bad_pasv.is_err());
    if let Err(err) = bad_pasv {
        assert_eq!(err.error_code(), ErrorCode::IoError);
    }

    assert_eq!(
        parse_epsv_port("Entering Extended Passive Mode (|||21210|)")?,
        21210
    );
    assert_eq!(
        parse_epsv_port("Entering Extended Passive Mode (###12345#)")?,
        12345
    );

    let epsv_zero = parse_epsv_port("Entering Extended Passive Mode (|||0|)");
    assert!(epsv_zero.is_err());
    if let Err(err) = epsv_zero {
        assert_eq!(err.error_code(), ErrorCode::IoError);
    }

    let bad_epsv = parse_epsv_port("malformed response");
    assert!(bad_epsv.is_err());
    if let Err(err) = bad_epsv {
        assert_eq!(err.error_code(), ErrorCode::IoError);
    }

    Ok(())
}

#[test]
fn ftp_client_epsv_fallback_and_multiline_greeting() -> TestResult {
    let server = MockFtpServer::start("alice", "secret", true)?;
    let mut client = FtpClient::connect(server.host(), server.port(), Duration::from_secs(5))?;
    client.login("alice", "secret")?;
    client.set_binary()?;
    client.mkdir_all("/nested/dir")?;
    client.stor("/nested/dir/hello.txt", b"hello epsv\n")?;

    let downloaded = client.retr("/nested/dir/hello.txt")?;
    assert_eq!(downloaded, b"hello epsv\n");

    let listed = client.nlst("/nested/dir")?;
    assert_eq!(listed, vec!["/nested/dir/hello.txt".to_owned()]);

    client.delete("/nested/dir/hello.txt")?;
    client.quit()?;

    let cmds = server.commands();
    assert!(cmds.iter().any(|c| c == "PASV"));
    assert!(cmds.iter().any(|c| c == "EPSV"));
    assert!(cmds.iter().any(|c| c == "DELE"));
    Ok(())
}

#[test]
fn ftp_auth_failure_530_returns_login_error() -> TestResult {
    let server = MockFtpServer::start("alice", "secret", false)?;

    let mut client = FtpClient::connect(server.host(), server.port(), Duration::from_secs(5))?;
    let login_err = client.login("alice", "wrong-pass");
    assert!(login_err.is_err());
    if let Err(err) = login_err {
        assert_eq!(err.error_code(), ErrorCode::LoginError);
    }
    let _ = client.quit();

    let reader_conf = Configuration::from_value(json!({
        "protocol": "ftp",
        "host": server.host(),
        "port": server.port(),
        "username": "alice",
        "password": "wrong-pass",
        "path": ["/data"],
        "column": ["*"]
    }));
    let mut reader_job = FtpReaderJob::new(reader_conf);
    let r_err = reader_job.init();
    assert!(r_err.is_err());
    if let Err(err) = r_err {
        assert_eq!(err.error_code(), ErrorCode::LoginError);
    }

    let writer_conf = Configuration::from_value(json!({
        "protocol": "ftp",
        "host": server.host(),
        "port": server.port(),
        "username": "alice",
        "password": "wrong-pass",
        "path": "/out",
        "fileName": "orders.csv",
        "writeMode": "truncate"
    }));
    let mut writer_job = FtpWriterJob::new(writer_conf);
    let w_err = writer_job.init(&NoopLogger);
    assert!(w_err.is_err());
    if let Err(err) = w_err {
        assert_eq!(err.error_code(), ErrorCode::LoginError);
    }

    Ok(())
}

#[test]
fn sftp_protocol_fails_closed_with_config_error() -> TestResult {
    let reader_conf = Configuration::from_value(json!({
        "protocol": "sftp",
        "host": "127.0.0.1",
        "port": 22,
        "username": "alice",
        "password": "secret",
        "path": ["/data"],
        "column": ["*"]
    }));
    let mut reader_job = FtpReaderJob::new(reader_conf);
    let r_err = reader_job.init();
    assert!(r_err.is_err());
    if let Err(err) = r_err {
        assert_eq!(err.error_code(), ErrorCode::ConfigError);
    }

    let writer_conf = Configuration::from_value(json!({
        "protocol": "sftp",
        "host": "127.0.0.1",
        "port": 22,
        "username": "alice",
        "password": "secret",
        "path": "/out",
        "fileName": "orders.csv",
        "writeMode": "truncate"
    }));
    let mut writer_job = FtpWriterJob::new(writer_conf);
    let w_err = writer_job.init(&NoopLogger);
    assert!(w_err.is_err());
    if let Err(err) = w_err {
        assert_eq!(err.error_code(), ErrorCode::ConfigError);
    }

    Ok(())
}

#[test]
fn writer_to_reader_roundtrip_with_wildcards_header_and_nulls() -> TestResult {
    let server = MockFtpServer::start("ftpuser", "ftppass", false)?;
    let logger = NoopLogger;

    let writer_conf = Configuration::from_value(json!({
        "protocol": "ftp",
        "host": server.host(),
        "port": server.port(),
        "username": "ftpuser",
        "password": "ftppass",
        "path": "/export",
        "fileName": "orders.csv",
        "writeMode": "truncate",
        "fieldDelimiter": ",",
        "nullFormat": "\\N",
        "header": ["id", "name", "note"]
    }));

    let mut writer_job = FtpWriterJob::new(writer_conf);
    writer_job.init(&logger)?;
    writer_job.prepare(&logger)?;
    let writer_slices = writer_job.split(1, &logger)?;
    assert_eq!(writer_slices.len(), 1);

    let mut writer_task = FtpWriterTask::new(writer_slices[0].clone())?;
    writer_task.prepare()?;
    assert_eq!(writer_task.remote_path()?, "/export/orders.csv");

    let mut stream = VecRecordStream::new(vec![
        make_record(1, "Alice", Some("first")),
        make_record(2, "中文,逗号", None),
        make_record(3, "Bob \"B\"", Some("done")),
    ]);
    writer_task.start_write(&mut stream, &logger)?;
    writer_task.post()?;
    writer_job.post()?;
    assert!(stream.dirty.is_empty());

    let reader_conf = Configuration::from_value(json!({
        "protocol": "ftp",
        "host": server.host(),
        "port": server.port(),
        "username": "ftpuser",
        "password": "ftppass",
        "path": ["/export/*.csv"],
        "fieldDelimiter": ",",
        "skipHeader": true,
        "nullFormat": "\\N",
        "column": [
            {"index": 0, "type": "long"},
            {"index": 1, "type": "string"},
            {"index": 2, "type": "string"}
        ]
    }));

    let mut reader_job = FtpReaderJob::new(reader_conf);
    reader_job.init()?;
    reader_job.prepare(&logger)?;
    assert_eq!(
        reader_job.source_files(),
        &["/export/orders.csv".to_owned()]
    );

    let reader_slices = reader_job.split(1)?;
    assert_eq!(reader_slices.len(), 1);
    let reader_task = FtpReaderTask::new(reader_slices[0].clone())?;
    let mut emitter = CollectingEmitter::new();
    reader_task.start_read(&mut emitter, &logger)?;
    reader_job.post()?;

    assert!(emitter.dirty.is_empty());
    assert_eq!(emitter.records.len(), 3);
    assert_eq!(col_str(&emitter.records[0], 0)?, Some("1".to_owned()));
    assert_eq!(col_str(&emitter.records[0], 1)?, Some("Alice".to_owned()));
    assert_eq!(col_str(&emitter.records[0], 2)?, Some("first".to_owned()));

    assert_eq!(col_str(&emitter.records[1], 0)?, Some("2".to_owned()));
    assert_eq!(
        col_str(&emitter.records[1], 1)?,
        Some("中文,逗号".to_owned())
    );
    assert_eq!(col_str(&emitter.records[1], 2)?, None);

    assert_eq!(col_str(&emitter.records[2], 0)?, Some("3".to_owned()));
    assert_eq!(
        col_str(&emitter.records[2], 1)?,
        Some("Bob \"B\"".to_owned())
    );
    assert_eq!(col_str(&emitter.records[2], 2)?, Some("done".to_owned()));

    Ok(())
}

#[test]
fn writer_write_modes_truncate_nonconflict_and_append() -> TestResult {
    let server = MockFtpServer::start("ftpuser", "ftppass", false)?;
    let logger = NoopLogger;

    let base_writer = |mode: &str| {
        Configuration::from_value(json!({
            "protocol": "ftp",
            "host": server.host(),
            "port": server.port(),
            "username": "ftpuser",
            "password": "ftppass",
            "path": "/modes",
            "fileName": "batch.csv",
            "writeMode": mode,
            "fieldDelimiter": ","
        }))
    };

    // 1. Initial write with truncate.
    let mut job1 = FtpWriterJob::new(base_writer("truncate"));
    job1.init(&logger)?;
    job1.prepare(&logger)?;
    let slices1 = job1.split(1, &logger)?;
    let mut task1 = FtpWriterTask::new(slices1[0].clone())?;
    let mut stream1 = VecRecordStream::new(vec![
        make_record(1, "row1", Some("a")),
        make_record(2, "row2", Some("b")),
    ]);
    task1.start_write(&mut stream1, &logger)?;
    job1.post()?;

    // 2. nonConflict must reject because batch.csv already exists.
    let mut conflict_job = FtpWriterJob::new(base_writer("nonConflict"));
    conflict_job.init(&logger)?;
    let conflict_err = conflict_job.prepare(&logger);
    assert!(conflict_err.is_err());
    if let Err(err) = conflict_err {
        assert_eq!(err.error_code(), ErrorCode::IllegalValue);
    }
    conflict_job.post()?;

    // 3. append must use APPE and add 2 more rows.
    let mut append_job = FtpWriterJob::new(base_writer("append"));
    append_job.init(&logger)?;
    append_job.prepare(&logger)?;
    let append_slices = append_job.split(1, &logger)?;
    let mut append_task = FtpWriterTask::new(append_slices[0].clone())?;
    let mut stream2 = VecRecordStream::new(vec![
        make_record(3, "row3", Some("c")),
        make_record(4, "row4", Some("d")),
    ]);
    append_task.start_write(&mut stream2, &logger)?;
    append_job.post()?;

    assert!(server.commands().iter().any(|c| c == "APPE"));

    // Verify all 4 rows are present via FtpReader.
    let reader_conf = Configuration::from_value(json!({
        "protocol": "ftp",
        "host": server.host(),
        "port": server.port(),
        "username": "ftpuser",
        "password": "ftppass",
        "path": ["/modes"],
        "fieldDelimiter": ",",
        "column": ["*"]
    }));
    let mut reader_job = FtpReaderJob::new(reader_conf);
    reader_job.init()?;
    reader_job.prepare(&logger)?;
    let r_slices = reader_job.split(1)?;
    let r_task = FtpReaderTask::new(r_slices[0].clone())?;
    let mut emitter = CollectingEmitter::new();
    r_task.start_read(&mut emitter, &logger)?;
    reader_job.post()?;
    assert_eq!(emitter.records.len(), 4);

    // 4. truncate again cleans up old file via DELE and leaves only 1 row.
    let mut job3 = FtpWriterJob::new(base_writer("truncate"));
    job3.init(&logger)?;
    job3.prepare(&logger)?;
    let slices3 = job3.split(1, &logger)?;
    let mut task3 = FtpWriterTask::new(slices3[0].clone())?;
    let mut stream3 = VecRecordStream::new(vec![make_record(99, "only", Some("z"))]);
    task3.start_write(&mut stream3, &logger)?;
    job3.post()?;

    assert!(server.commands().iter().any(|c| c == "DELE"));
    let files = server.files();
    let content = String::from_utf8(files.get("/modes/batch.csv").cloned().unwrap_or_default())?;
    assert_eq!(content.lines().count(), 1);
    assert!(content.contains("99,only,z"));

    Ok(())
}

#[test]
fn gzip_roundtrip_and_compression_guardrails() -> TestResult {
    let server = MockFtpServer::start("ftpuser", "ftppass", false)?;
    let logger = NoopLogger;

    // 1. Gzip write -> read roundtrip.
    let writer_conf = Configuration::from_value(json!({
        "protocol": "ftp",
        "host": server.host(),
        "port": server.port(),
        "username": "ftpuser",
        "password": "ftppass",
        "path": "/gz",
        "fileName": "events.csv",
        "writeMode": "truncate",
        "compress": "gz",
        "fieldDelimiter": ","
    }));
    let mut writer_job = FtpWriterJob::new(writer_conf);
    writer_job.init(&logger)?;
    writer_job.prepare(&logger)?;
    let w_slices = writer_job.split(1, &logger)?;
    let mut w_task = FtpWriterTask::new(w_slices[0].clone())?;
    w_task.prepare()?;
    assert_eq!(w_task.remote_path()?, "/gz/events.csv.gz");

    let mut stream = VecRecordStream::new(vec![
        make_record(10, "alpha", Some("ok")),
        make_record(20, "beta", Some("ok")),
    ]);
    w_task.start_write(&mut stream, &logger)?;
    writer_job.post()?;

    let reader_conf = Configuration::from_value(json!({
        "protocol": "ftp",
        "host": server.host(),
        "port": server.port(),
        "username": "ftpuser",
        "password": "ftppass",
        "path": ["/gz/events.csv.gz"],
        "compress": "gz",
        "fieldDelimiter": ",",
        "column": ["*"]
    }));
    let mut reader_job = FtpReaderJob::new(reader_conf);
    reader_job.init()?;
    reader_job.prepare(&logger)?;
    let r_slices = reader_job.split(1)?;
    let r_task = FtpReaderTask::new(r_slices[0].clone())?;
    let mut emitter = CollectingEmitter::new();
    r_task.start_read(&mut emitter, &logger)?;
    reader_job.post()?;

    assert_eq!(emitter.records.len(), 2);
    assert_eq!(col_str(&emitter.records[0], 1)?, Some("alpha".to_owned()));
    assert_eq!(col_str(&emitter.records[1], 1)?, Some("beta".to_owned()));

    // 2. Compressed append must fail closed with ConfigError.
    let bad_append = Configuration::from_value(json!({
        "protocol": "ftp",
        "host": server.host(),
        "port": server.port(),
        "username": "ftpuser",
        "password": "ftppass",
        "path": "/gz",
        "fileName": "events.csv",
        "writeMode": "append",
        "compress": "gz"
    }));
    let mut bad_append_job = FtpWriterJob::new(bad_append);
    let append_err = bad_append_job.init(&logger);
    assert!(append_err.is_err());
    if let Err(err) = append_err {
        assert_eq!(err.error_code(), ErrorCode::ConfigError);
    }

    // 3. LZO compression must fail closed with ConfigError in both reader and writer.
    let lzo_reader = Configuration::from_value(json!({
        "protocol": "ftp",
        "host": server.host(),
        "port": server.port(),
        "username": "ftpuser",
        "password": "ftppass",
        "path": ["/gz"],
        "compress": "lzo",
        "column": ["*"]
    }));
    let mut lzo_r_job = FtpReaderJob::new(lzo_reader);
    let lzo_r_err = lzo_r_job.init();
    assert!(lzo_r_err.is_err());
    if let Err(err) = lzo_r_err {
        assert_eq!(err.error_code(), ErrorCode::ConfigError);
    }

    let lzo_writer = Configuration::from_value(json!({
        "protocol": "ftp",
        "host": server.host(),
        "port": server.port(),
        "username": "ftpuser",
        "password": "ftppass",
        "path": "/gz",
        "fileName": "events.csv",
        "writeMode": "truncate",
        "compress": "lzo"
    }));
    let mut lzo_w_job = FtpWriterJob::new(lzo_writer);
    let lzo_w_err = lzo_w_job.init(&logger);
    assert!(lzo_w_err.is_err());
    if let Err(err) = lzo_w_err {
        assert_eq!(err.error_code(), ErrorCode::ConfigError);
    }

    Ok(())
}
