//! Addax `ftpwriter` plugin (`FtpWriterJob` and `FtpWriterTask`) built on pure-Rust
//! [`FtpClient`] and `rdx-storage` [`StorageWriterUtil`].

use std::collections::HashSet;

use rdx_config::Configuration;
use rdx_core_types::base::{constant, key};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_storage::{FileHelper, RecordStream, StorageLogger, StorageWriterUtil};

use crate::ftp_client::FtpClient;
use crate::ftp_reader::{FtpConnParams, config_err_to_addax};

const JOB_LOGGER: &str = "FtpWriter$Job";
const TASK_LOGGER: &str = "FtpWriter$Task";
const SUPPORTED_FTP_WRITE_MODES: [&str; 3] = ["truncate", "nonConflict", "append"];

/// Job-level controller for Addax `ftpwriter`.
pub struct FtpWriterJob {
    config: Configuration,
    conn: Option<FtpConnParams>,
    client: Option<FtpClient>,
    path: String,
    file_name: String,
    write_mode: String,
    existing_files: HashSet<String>,
}

impl FtpWriterJob {
    /// Creates a new [`FtpWriterJob`] with the given writer parameter [`Configuration`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            conn: None,
            client: None,
            path: String::new(),
            file_name: String::new(),
            write_mode: String::new(),
            existing_files: HashSet::new(),
        }
    }

    /// Validates `ftpwriter` parameters, rejects `sftp`, `lzo`/`lzop`, and compressed `append`,
    /// and connects to the FTP server.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on configuration, connection, or authentication failure.
    pub fn init(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let conn = FtpConnParams::parse(&self.config, false)?;

        let file_name = self
            .config
            .get_necessary_value(key::FILE_NAME)
            .map_err(config_err_to_addax)?;
        let path = self
            .config
            .get_necessary_value(key::PATH)
            .map_err(config_err_to_addax)?;
        if !path.starts_with('/') {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!("The item path [{path}] should be configured as absolute path."),
            ));
        }

        StorageWriterUtil::validate_parameter(&mut self.config, logger)?;
        StorageWriterUtil::validate_compression(&mut self.config)?;

        let write_mode = self
            .config
            .get_necessary_value(key::WRITE_MODE)
            .map_err(config_err_to_addax)?;
        if !SUPPORTED_FTP_WRITE_MODES.contains(&write_mode.as_str()) {
            return Err(AddaxException::new(
                ErrorCode::NotSupportType,
                format!(
                    "Only truncate, append and nonConflict are supported as writeMode, but [{write_mode}] is configured"
                ),
            ));
        }

        validate_no_compressed_append(&self.config, &write_mode)?;

        let client = conn.connect_and_login()?;
        self.path = path;
        self.file_name = file_name;
        self.write_mode = write_mode;
        self.conn = Some(conn);
        self.client = Some(client);
        Ok(())
    }

    /// Ensures the remote directory exists and enforces `writeMode` (`truncate`, `nonConflict`,
    /// or `append`).
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::IllegalValue`] on `nonConflict` collision, or [`ErrorCode::IoError`]
    /// on FTP directory/delete failures.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.client.is_none() {
            let conn = match &self.conn {
                Some(c) => c.clone(),
                None => FtpConnParams::parse(&self.config, false)?,
            };
            self.client = Some(conn.connect_and_login()?);
            self.conn = Some(conn);
        }

        let Some(client) = self.client.as_mut() else {
            return Err(AddaxException::new(
                ErrorCode::RuntimeError,
                "FTP client not initialized",
            ));
        };

        client.mkdir_all(&self.path)?;

        let raw_entries = client.nlst(&self.path)?;
        let mut matching = HashSet::new();
        for entry in raw_entries {
            let base = basename(&entry);
            if !base.is_empty() && base != "." && base != ".." && base.starts_with(&self.file_name)
            {
                matching.insert(base.to_owned());
            }
        }
        self.existing_files = matching.clone();

        match self.write_mode.as_str() {
            "truncate" => {
                logger.info(
                    JOB_LOGGER,
                    &format!(
                        "The current writeMode is truncate, begin to cleanup all files with prefix [{}] under [{}].",
                        self.file_name, self.path
                    ),
                );
                let mut sorted: Vec<String> = matching.into_iter().collect();
                sorted.sort();
                for name in sorted {
                    let full_path = build_remote_path(&self.path, &name, "");
                    client.delete(&full_path)?;
                }
            }
            "append" => {
                logger.info(
                    JOB_LOGGER,
                    &format!(
                        "The current writeMode is append, no cleanup is performed. It will write file(s) with prefix [{}] under [{}].",
                        self.file_name, self.path
                    ),
                );
            }
            "nonConflict" => {
                logger.info(
                    JOB_LOGGER,
                    &format!(
                        "The current writeMode is nonConflict, begin to check directory [{}] is empty or not",
                        self.path
                    ),
                );
                if !matching.is_empty() {
                    let mut sorted: Vec<String> = matching.into_iter().collect();
                    sorted.sort();
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!(
                            "The directory [{}] is not empty with writeMode nonConflict, it contains the file(s) with prefix [{}]: [{}]",
                            self.path,
                            self.file_name,
                            sorted.join(", ")
                        ),
                    ));
                }
            }
            other => {
                return Err(AddaxException::new(
                    ErrorCode::NotSupportType,
                    format!(
                        "Only truncate, append and nonConflict are supported as writeMode, but [{other}] is configured"
                    ),
                ));
            }
        }

        Ok(())
    }

    /// Splits writer configuration for `mandatory_number` parallel task slices.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `fileName` is missing.
    pub fn split(
        &self,
        mandatory_number: usize,
        logger: &dyn StorageLogger,
    ) -> Result<Vec<Configuration>, AddaxException> {
        StorageWriterUtil::split(&self.config, &self.existing_files, mandatory_number, logger)
    }

    /// Closes the job-level FTP control connection via `QUIT`.
    ///
    /// # Errors
    ///
    /// Returns `Ok(())`.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        if let Some(mut client) = self.client.take() {
            let _ = client.quit();
        }
        Ok(())
    }
}

/// Task-level worker for Addax `ftpwriter` that formats and compresses records via
/// [`StorageWriterUtil::write_to_stream`] and uploads the payload via `STOR` or `APPE`.
pub struct FtpWriterTask {
    config: Configuration,
    conn: FtpConnParams,
    path: String,
    file_name: String,
    write_mode: String,
    remote_path: Option<String>,
}

impl FtpWriterTask {
    /// Creates a new [`FtpWriterTask`] from a split slice [`Configuration`].
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if connection settings or required keys are invalid.
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let conn = FtpConnParams::parse(&config, false)?;
        let path = config
            .get_necessary_value(key::PATH)
            .map_err(config_err_to_addax)?;
        let write_mode = config
            .get_string_or(key::WRITE_MODE, "truncate")
            .map_err(config_err_to_addax)?;
        validate_no_compressed_append(&config, &write_mode)?;
        let file_name = build_task_file_name(&config)?;

        Ok(Self {
            config,
            conn,
            path,
            file_name,
            write_mode,
            remote_path: None,
        })
    }

    /// Computes and validates the final remote output path including any compression suffix.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if compression settings are invalid.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        let compress = self
            .config
            .get_string(key::COMPRESS)
            .map_err(config_err_to_addax)?;
        let compress_suffix = FileHelper::get_compress_file_suffix(compress.as_deref());
        let full = build_remote_path(&self.path, &self.file_name, compress_suffix);
        self.remote_path = Some(full);
        Ok(())
    }

    /// Returns the resolved remote target path after [`Self::prepare`].
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::RuntimeError`] if called before [`Self::prepare`].
    pub fn remote_path(&self) -> Result<&str, AddaxException> {
        self.remote_path.as_deref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "FtpWriterTask::prepare must be called before remote_path",
            )
        })
    }

    /// Serializes records from `stream` via [`StorageWriterUtil::write_to_stream`] and uploads
    /// the resulting payload to the FTP server using `APPE` (for `append`) or `STOR`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on serialization, compression, connection, or FTP upload failure.
    pub fn start_write(
        &mut self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        if self.remote_path.is_none() {
            self.prepare()?;
        }
        let target_path = self.remote_path()?.to_owned();
        logger.info(TASK_LOGGER, &format!("begin do write [{target_path}] ..."));

        let mut payload = Vec::new();
        StorageWriterUtil::write_to_stream(
            stream,
            &mut payload,
            &self.config,
            &self.file_name,
            logger,
        )?;

        let mut client = self.conn.connect_and_login()?;
        let upload_res = (|| -> Result<(), AddaxException> {
            client.mkdir_all(&self.path)?;
            if self.write_mode == "append" {
                client.appe(&target_path, &payload)?;
            } else {
                client.stor(&target_path, &payload)?;
            }
            Ok(())
        })();
        let _ = client.quit();
        upload_res?;

        logger.info(TASK_LOGGER, "end do write");
        Ok(())
    }

    /// Task-level post hook (no-op; connection is already closed cleanly after transfer).
    ///
    /// # Errors
    ///
    /// Always returns `Ok(())`.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }
}

fn validate_no_compressed_append(
    conf: &Configuration,
    write_mode: &str,
) -> Result<(), AddaxException> {
    if write_mode != "append" {
        return Ok(());
    }
    let compress = conf
        .get_string(key::COMPRESS)
        .map_err(config_err_to_addax)?;
    if let Some(c) = compress.filter(|s| !s.trim().is_empty())
        && !c.trim().eq_ignore_ascii_case("none")
    {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!("Cannot append to compressed FTP file (compress=[{c}])"),
        ));
    }
    Ok(())
}

fn build_task_file_name(conf: &Configuration) -> Result<String, AddaxException> {
    let name = conf
        .get_necessary_value(key::FILE_NAME)
        .map_err(config_err_to_addax)?;
    if name.contains('.') {
        return Ok(name);
    }

    let suffix = conf
        .get_string(key::SUFFIX)
        .map_err(config_err_to_addax)?
        .filter(|s| !s.trim().is_empty());
    let ext = match suffix {
        Some(s) => s.trim().trim_start_matches('.').to_owned(),
        None => conf
            .get_string_or(key::FILE_FORMAT, constant::DEFAULT_FILE_FORMAT)
            .map_err(config_err_to_addax)?
            .trim()
            .trim_start_matches('.')
            .to_owned(),
    };

    if ext.is_empty() {
        Ok(name)
    } else {
        Ok(format!("{name}.{ext}"))
    }
}

fn build_remote_path(dir: &str, file_name: &str, compress_suffix: &str) -> String {
    let mut out = String::with_capacity(dir.len() + file_name.len() + compress_suffix.len() + 1);
    out.push_str(dir);
    if !dir.ends_with('/') {
        out.push('/');
    }
    out.push_str(file_name);
    out.push_str(compress_suffix);
    out
}

fn basename(path: &str) -> &str {
    let trimmed = path.trim_end_matches('/');
    match trimmed.rfind('/') {
        Some(idx) => &trimmed[idx + 1..],
        None => trimmed,
    }
}
