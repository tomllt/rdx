//! Addax `ftpreader` plugin (`FtpReaderJob` and `FtpReaderTask`) built on pure-Rust
//! [`FtpClient`] and `rdx-storage` [`StorageReaderUtil`].

use std::collections::BTreeSet;
use std::io::Cursor;
use std::time::Duration;

use rdx_compress_gen::CompressionCodec;
use rdx_config::{ConfigError, Configuration, ErrorCode as ConfigErrorCode};
use rdx_core_types::base::key;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_storage::{FileHelper, RecordEmitter, StorageLogger, StorageReaderUtil};
use serde_json::Value;

use crate::ftp_client::{DEFAULT_FTP_PORT, DEFAULT_TIMEOUT_MS, FtpClient};

const JOB_LOGGER: &str = "FtpReader$Job";
const TASK_LOGGER: &str = "FtpReader$Task";
const DEFAULT_MAX_TRAVERSAL_LEVEL: usize = 100;

/// Configuration keys specific to `ftpreader` / `ftpwriter` mirroring `FtpKey.java`.
pub(crate) mod ftp_key {
    pub const PROTOCOL: &str = "protocol";
    pub const HOST: &str = "host";
    pub const PORT: &str = "port";
    pub const TIMEOUT: &str = "timeout";
    pub const CONNECT_PATTERN: &str = "connectPattern";
    pub const MAX_TRAVERSAL_LEVEL: &str = "maxTraversalLevel";
}

/// Validated FTP connection parameters shared between job and task phases.
#[derive(Debug, Clone)]
pub(crate) struct FtpConnParams {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub timeout: Duration,
}

impl FtpConnParams {
    pub fn parse(conf: &Configuration, require_protocol: bool) -> Result<Self, AddaxException> {
        let raw_protocol = if require_protocol {
            conf.get_necessary_value(ftp_key::PROTOCOL)
                .map_err(config_err_to_addax)?
        } else {
            conf.get_string_or(ftp_key::PROTOCOL, "ftp")
                .map_err(config_err_to_addax)?
        };

        let proto_lower = raw_protocol.trim().to_ascii_lowercase();
        match proto_lower.as_str() {
            "ftp" => {}
            "sftp" => {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    "Protocol [sftp] is unsupported in pure-Rust rdx-ftp (only RFC 959 'ftp' is supported without libssh2/OpenSSL)",
                ));
            }
            other => {
                return Err(AddaxException::illegal_config_value_with_message(
                    ftp_key::PROTOCOL,
                    other,
                    "only 'ftp' is supported",
                ));
            }
        }

        let connect_pattern = conf
            .get_string_or(ftp_key::CONNECT_PATTERN, "PASV")
            .map_err(config_err_to_addax)?;
        if !connect_pattern.eq_ignore_ascii_case("PASV")
            && !connect_pattern.eq_ignore_ascii_case("PORT")
        {
            return Err(AddaxException::new(
                ErrorCode::NotSupportType,
                format!("Only PORT and PASV are accepted, the {connect_pattern} is not supported."),
            ));
        }

        let host = conf
            .get_necessary_value(ftp_key::HOST)
            .map_err(config_err_to_addax)?;
        let raw_port = conf
            .get_int_or(ftp_key::PORT, i32::from(DEFAULT_FTP_PORT))
            .map_err(config_err_to_addax)?;
        let port = u16::try_from(raw_port)
            .ok()
            .filter(|&p| p > 0)
            .ok_or_else(|| AddaxException::illegal_config_value(ftp_key::PORT, raw_port))?;

        let username = conf
            .get_necessary_value(key::USERNAME)
            .map_err(config_err_to_addax)?;
        let password = conf
            .get_string_or(key::PASSWORD, "")
            .map_err(config_err_to_addax)?;

        let raw_timeout = conf
            .get_long_or(
                ftp_key::TIMEOUT,
                i64::try_from(DEFAULT_TIMEOUT_MS).unwrap_or(60_000),
            )
            .map_err(config_err_to_addax)?;
        if raw_timeout <= 0 {
            return Err(AddaxException::illegal_config_value(
                ftp_key::TIMEOUT,
                raw_timeout,
            ));
        }
        let timeout_ms = u64::try_from(raw_timeout).unwrap_or(DEFAULT_TIMEOUT_MS);

        Ok(Self {
            host,
            port,
            username,
            password,
            timeout: Duration::from_millis(timeout_ms),
        })
    }

    pub fn connect_and_login(&self) -> Result<FtpClient, AddaxException> {
        let mut client = FtpClient::connect(&self.host, self.port, self.timeout)?;
        client.login(&self.username, &self.password)?;
        client.set_binary()?;
        Ok(client)
    }
}

/// Job-level controller for Addax `ftpreader`.
pub struct FtpReaderJob {
    config: Configuration,
    conn: Option<FtpConnParams>,
    client: Option<FtpClient>,
    paths: Vec<String>,
    max_traversal_level: usize,
    source_files: Vec<String>,
}

impl FtpReaderJob {
    /// Creates a new [`FtpReaderJob`] with the given reader parameter [`Configuration`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            conn: None,
            client: None,
            paths: Vec::new(),
            max_traversal_level: DEFAULT_MAX_TRAVERSAL_LEVEL,
            source_files: Vec::new(),
        }
    }

    /// Returns the discovered remote source files after [`Self::prepare`].
    #[must_use]
    pub fn source_files(&self) -> &[String] {
        &self.source_files
    }

    /// Validates `ftpreader` parameters, rejects `sftp` and `lzo`/`lzop` compression,
    /// and establishes an authenticated FTP control connection.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on config validation, connection, or login failure.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let conn = FtpConnParams::parse(&self.config, true)?;

        let raw_level = self
            .config
            .get_int_or(
                ftp_key::MAX_TRAVERSAL_LEVEL,
                i32::try_from(DEFAULT_MAX_TRAVERSAL_LEVEL).unwrap_or(100),
            )
            .map_err(config_err_to_addax)?;
        self.max_traversal_level = usize::try_from(raw_level.max(0)).unwrap_or(0);

        self.paths = parse_required_paths(&self.config)?;
        validate_reader_compression(&self.config)?;
        StorageReaderUtil::validate_parameter(&mut self.config)?;

        let client = conn.connect_and_login()?;
        self.conn = Some(conn);
        self.client = Some(client);
        Ok(())
    }

    /// Recursively discovers remote files matching configured paths and `*`/`?` wildcards.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConfigError`] if no files match, or [`ErrorCode::IoError`] on FTP failure.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.client.is_none() {
            let conn = match &self.conn {
                Some(c) => c.clone(),
                None => FtpConnParams::parse(&self.config, true)?,
            };
            self.client = Some(conn.connect_and_login()?);
            self.conn = Some(conn);
        }

        let mut discovered = BTreeSet::new();
        if let Some(client) = self.client.as_mut() {
            for each_path in &self.paths {
                discover_remote_path(
                    client,
                    each_path,
                    0,
                    self.max_traversal_level,
                    &mut discovered,
                )?;
            }
        }

        if discovered.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!(
                    "Cannot find any file in path: {:?}, check that the path(s) exist and are readable",
                    self.paths
                ),
            ));
        }

        self.source_files = discovered.into_iter().collect();
        logger.info(
            JOB_LOGGER,
            &format!("{} file(s) to be read", self.source_files.len()),
        );
        Ok(())
    }

    /// Splits discovered remote files into at most `advice_number` balanced slice configurations.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if setting `sourceFiles` fails.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        let grouped = FileHelper::split_source_files(&self.source_files, advice_number);
        let mut splits = Vec::with_capacity(grouped.len());
        for files in grouped {
            let mut slice_conf = self.config.clone();
            let json_files = Value::Array(files.into_iter().map(Value::String).collect());
            slice_conf
                .set(key::SOURCE_FILES, json_files)
                .map_err(config_err_to_addax)?;
            splits.push(slice_conf);
        }
        Ok(splits)
    }

    /// Closes the job-level FTP control connection via `QUIT`.
    ///
    /// # Errors
    ///
    /// Returns `Ok(())` even if the server already closed the idle connection.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        if let Some(mut client) = self.client.take() {
            let _ = client.quit();
        }
        Ok(())
    }
}

/// Task-level worker for Addax `ftpreader` that downloads assigned files via `RETR` and
/// delegates decompression and delimited parsing to [`StorageReaderUtil::read_from_stream`].
pub struct FtpReaderTask {
    config: Configuration,
    conn: FtpConnParams,
    source_files: Vec<String>,
}

impl FtpReaderTask {
    /// Creates a new [`FtpReaderTask`] from a split slice [`Configuration`].
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if connection settings or `sourceFiles` are invalid.
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let conn = FtpConnParams::parse(&config, true)?;
        validate_reader_compression(&config)?;
        let source_files = config
            .get_string_list(key::SOURCE_FILES)
            .map_err(config_err_to_addax)?;
        Ok(Self {
            config,
            conn,
            source_files,
        })
    }

    /// Connects to the FTP server, downloads each assigned file via `RETR`, and streams parsed
    /// records into `emitter`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on connection, login, `RETR`, decompression, or emitter error.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut client = self.conn.connect_and_login()?;
        let read_result = (|| -> Result<(), AddaxException> {
            for file_name in &self.source_files {
                logger.info(TASK_LOGGER, &format!("reading file : {file_name}"));
                let payload = client.retr(file_name)?;
                StorageReaderUtil::read_from_stream(
                    Cursor::new(payload),
                    file_name,
                    &self.config,
                    emitter,
                    logger,
                )?;
            }
            Ok(())
        })();
        let _ = client.quit();
        read_result
    }
}

fn parse_required_paths(conf: &Configuration) -> Result<Vec<String>, AddaxException> {
    let raw = conf.get(key::PATH).map_err(config_err_to_addax)?;
    let paths: Vec<String> = match raw {
        None | Some(Value::Null) => {
            return Err(AddaxException::new(
                ErrorCode::RequiredValue,
                "the path is required",
            ));
        }
        Some(Value::Array(_)) => {
            let list = conf
                .get_string_list(key::PATH)
                .map_err(config_err_to_addax)?;
            if list.is_empty() {
                return Err(AddaxException::new(
                    ErrorCode::RequiredValue,
                    "the path is required",
                ));
            }
            list
        }
        Some(Value::String(s)) => {
            if s.trim().is_empty() {
                return Err(AddaxException::new(
                    ErrorCode::RequiredValue,
                    "the path is required",
                ));
            }
            vec![s.clone()]
        }
        Some(other) => {
            return Err(AddaxException::illegal_config_value(
                key::PATH,
                other.to_string(),
            ));
        }
    };

    for each_path in &paths {
        if !each_path.starts_with('/') {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!(
                    "The path must be an absolute path, but the configured path is {each_path}"
                ),
            ));
        }
    }
    Ok(paths)
}

fn validate_reader_compression(conf: &Configuration) -> Result<(), AddaxException> {
    let Some(compress) = conf
        .get_string(key::COMPRESS)
        .map_err(config_err_to_addax)?
        .filter(|s| !s.trim().is_empty())
    else {
        return Ok(());
    };

    let codec = CompressionCodec::parse(&compress).map_err(|_| {
        AddaxException::new(
            ErrorCode::NotSupportType,
            format!("The compress algorithm [{compress}] is unsupported yet"),
        )
    })?;
    if matches!(codec, CompressionCodec::Lzo | CompressionCodec::Lzop) {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!(
                "The compress mode [{compress}] is unsupported in pure-Rust Apache-2.0 build (GPL-licensed LZO/LZOP)"
            ),
        ));
    }
    Ok(())
}

fn discover_remote_path(
    client: &mut FtpClient,
    raw_path: &str,
    level: usize,
    max_level: usize,
    discovered: &mut BTreeSet<String>,
) -> Result<(), AddaxException> {
    let path = normalize_remote_path(raw_path);
    if path.contains('*') || path.contains('?') {
        let (parent_dir, rest_segments) = split_wildcard_prefix(&path);
        return discover_wildcard_segments(
            client,
            &parent_dir,
            &rest_segments,
            level,
            max_level,
            discovered,
        );
    }

    if client.try_cwd(&path)? {
        if level >= max_level {
            return Ok(());
        }
        let entries = client.nlst(&path)?;
        for entry in entries {
            let Some(child) = resolve_nlst_entry(&path, &entry) else {
                continue;
            };
            if child == path {
                continue;
            }
            if client.try_cwd(&child)? {
                discover_remote_path(client, &child, level + 1, max_level, discovered)?;
            } else {
                discovered.insert(child);
            }
        }
        return Ok(());
    }

    // Not a directory: verify file exists via NLST on the path or its parent directory.
    let direct = client.nlst(&path)?;
    if !direct.is_empty() {
        discovered.insert(path);
        return Ok(());
    }

    let (parent, file_name) = split_parent_and_name(&path);
    if !file_name.is_empty() {
        let parent_entries = client.nlst(&parent)?;
        for entry in parent_entries {
            if let Some(full) = resolve_nlst_entry(&parent, &entry)
                && full == path
            {
                discovered.insert(path);
                break;
            }
        }
    }
    Ok(())
}

fn discover_wildcard_segments(
    client: &mut FtpClient,
    base_dir: &str,
    segments: &[String],
    level: usize,
    max_level: usize,
    discovered: &mut BTreeSet<String>,
) -> Result<(), AddaxException> {
    let Some((first, tail)) = segments.split_first() else {
        return discover_remote_path(client, base_dir, level, max_level, discovered);
    };

    let entries = client.nlst(base_dir)?;
    for entry in entries {
        let Some(full_child) = resolve_nlst_entry(base_dir, &entry) else {
            continue;
        };
        let (_, name) = split_parent_and_name(&full_child);
        if !wildcard_match(first, &name) {
            continue;
        }
        if tail.is_empty() {
            if client.try_cwd(&full_child)? {
                discover_remote_path(client, &full_child, level + 1, max_level, discovered)?;
            } else {
                discovered.insert(full_child);
            }
        } else if client.try_cwd(&full_child)? {
            discover_wildcard_segments(
                client,
                &full_child,
                tail,
                level + 1,
                max_level,
                discovered,
            )?;
        }
    }
    Ok(())
}

fn normalize_remote_path(raw: &str) -> String {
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

fn split_wildcard_prefix(path: &str) -> (String, Vec<String>) {
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    let first_wild = segments
        .iter()
        .position(|s| s.contains('*') || s.contains('?'))
        .unwrap_or(segments.len());

    let parent = if first_wild == 0 {
        "/".to_owned()
    } else {
        format!("/{}", segments[..first_wild].join("/"))
    };
    let rest = segments[first_wild..]
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
    (parent, rest)
}

fn split_parent_and_name(path: &str) -> (String, String) {
    let trimmed = path.trim_end_matches('/');
    match trimmed.rfind('/') {
        Some(0) => ("/".to_owned(), trimmed[1..].to_owned()),
        Some(idx) => (trimmed[..idx].to_owned(), trimmed[idx + 1..].to_owned()),
        None => ("/".to_owned(), trimmed.to_owned()),
    }
}

fn resolve_nlst_entry(parent_dir: &str, raw_entry: &str) -> Option<String> {
    let trimmed = raw_entry.trim();
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        return None;
    }
    if trimmed.ends_with("/.") || trimmed.ends_with("/..") {
        return None;
    }
    if trimmed.starts_with('/') {
        Some(normalize_remote_path(trimmed))
    } else if parent_dir == "/" {
        Some(normalize_remote_path(&format!("/{trimmed}")))
    } else {
        Some(normalize_remote_path(&format!("{parent_dir}/{trimmed}")))
    }
}

/// Wildcard glob matcher supporting `*` (0+ chars) and `?` (single char) over Unicode scalars.
pub(crate) fn wildcard_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_idx: Option<usize> = None;
    let mut match_idx = 0usize;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_idx = Some(pi);
            match_idx = ti;
            pi += 1;
        } else if let Some(si) = star_idx {
            pi = si + 1;
            match_idx += 1;
            ti = match_idx;
        } else {
            return false;
        }
    }

    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

pub(crate) fn config_err_to_addax(err: ConfigError) -> AddaxException {
    let code = match err.code() {
        ConfigErrorCode::RequiredValue => ErrorCode::RequiredValue,
        ConfigErrorCode::IllegalValue => ErrorCode::IllegalValue,
        ConfigErrorCode::ConfigError => ErrorCode::ConfigError,
        ConfigErrorCode::PermissionError => ErrorCode::PermissionError,
        ConfigErrorCode::ConnectError => ErrorCode::ConnectError,
        ConfigErrorCode::LoginError => ErrorCode::LoginError,
        ConfigErrorCode::ConvertNotSupport => ErrorCode::ConvertNotSupport,
        ConfigErrorCode::NotSupportType => ErrorCode::NotSupportType,
        ConfigErrorCode::ConvertOverFlow => ErrorCode::ConvertOverFlow,
        ConfigErrorCode::EncodingError => ErrorCode::EncodingError,
        ConfigErrorCode::ExecuteFail => ErrorCode::ExecuteFail,
        ConfigErrorCode::IoError => ErrorCode::IoError,
        ConfigErrorCode::RuntimeError => ErrorCode::RuntimeError,
        ConfigErrorCode::ShutDownTask => ErrorCode::ShutDownTask,
        ConfigErrorCode::WaitTimeExceed => ErrorCode::WaitTimeExceed,
        ConfigErrorCode::TaskHungExpired => ErrorCode::TaskHungExpired,
        ConfigErrorCode::PluginInstallError => ErrorCode::PluginInstallError,
        ConfigErrorCode::PluginInitError => ErrorCode::PluginInitError,
        ConfigErrorCode::OverLimitError => ErrorCode::OverLimitError,
    };
    AddaxException::new(code, err.message())
}
