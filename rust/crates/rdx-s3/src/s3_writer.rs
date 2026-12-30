//! Pure-Rust port of Addax `s3writer` (`S3Writer.Job` and `S3Writer.Task`).

use std::collections::HashSet;

use rdx_compress_gen::get_compress_file_suffix;
use rdx_config::Configuration;
use rdx_core_types::base::key;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_storage::{RecordStream, StorageLogger, StorageWriterUtil};
use serde_json::Value;

use crate::client::{KEY_BUCKET, KEY_OBJECT, S3Client, S3Config, config_err_to_addax};

const JOB_LOGGER: &str = "S3Writer$Job";
const TASK_LOGGER: &str = "S3Writer$Task";
const KEY_FILE_TYPE: &str = "fileType";

/// Job-level coordinator for Addax `s3writer`.
#[derive(Debug, Clone)]
pub struct S3WriterJob {
    conf: Configuration,
    client: Option<S3Client>,
    existing_objects: HashSet<String>,
}

impl S3WriterJob {
    /// Creates a new [`S3WriterJob`] with the given writer plugin [`Configuration`].
    #[must_use]
    pub fn new(conf: Configuration) -> Self {
        Self {
            conf,
            client: None,
            existing_objects: HashSet::new(),
        }
    }

    /// Validates configuration parameters and initializes the S3 client (`S3Writer.Job.init`).
    ///
    /// Explicitly rejects `orc` and `parquet` with [`ErrorCode::ConfigError`] in this
    /// lightweight pure-Rust wave rather than silently stubbing them.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing required keys, unsupported formats/codecs,
    /// invalid `writeMode`, or invalid S3 endpoint URL.
    pub fn init(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let s3_cfg = S3Config::from_configuration(&self.conf)?;
        let _ = self
            .conf
            .get_necessary_value(KEY_OBJECT)
            .map_err(config_err_to_addax)?;

        // Explicitly reject ORC/Parquet on both fileFormat and fileType keys with ConfigError.
        validate_text_or_csv_format(&self.conf, key::FILE_FORMAT)?;
        validate_text_or_csv_format(&self.conf, KEY_FILE_TYPE)?;

        // S3Writer defaults writeMode to "append" when omitted (S3Writer.java:83).
        if self
            .conf
            .get_string(key::WRITE_MODE)
            .map_err(config_err_to_addax)?
            .is_none_or(|s| s.trim().is_empty())
        {
            self.conf
                .set(key::WRITE_MODE, Value::String("append".to_owned()))
                .map_err(config_err_to_addax)?;
        }

        StorageWriterUtil::validate_parameter(&mut self.conf, logger)?;
        StorageWriterUtil::validate_compression(&mut self.conf)?;

        self.client = Some(S3Client::new(s3_cfg)?);
        Ok(())
    }

    /// Enforces `writeMode` (`truncate`, `overwrite`, `nonConflict`, `append`) against the bucket.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] with [`ErrorCode::IllegalValue`] on `nonConflict` collision,
    /// [`ErrorCode::ConfigError`] on compressed `append` collision, or S3 I/O/permission errors.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let client = self.client.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "S3WriterJob::init() must be called before prepare()",
            )
        })?;

        let bucket = self
            .conf
            .get_necessary_value(KEY_BUCKET)
            .map_err(config_err_to_addax)?;
        let object = self
            .conf
            .get_necessary_value(KEY_OBJECT)
            .map_err(config_err_to_addax)?;
        let write_mode = self
            .conf
            .get_string_or(key::WRITE_MODE, "append")
            .map_err(config_err_to_addax)?;
        let compress = self
            .conf
            .get_string(key::COMPRESS)
            .map_err(config_err_to_addax)?;

        let matching = list_matching_objects(client, &object, compress.as_deref())?;

        if write_mode == "truncate" || write_mode == "overwrite" {
            logger.info(
                JOB_LOGGER,
                &format!("It will cleanup all objects which starts with [{object}] in [{bucket}]"),
            );
            for existing_key in &matching {
                client.delete_object(existing_key)?;
            }
            self.existing_objects.clear();
        } else if write_mode == "nonConflict" {
            logger.info(
                JOB_LOGGER,
                &format!(
                    "Begin to check for existing objects that starts with [{object}] in bucket [{bucket}]"
                ),
            );
            if !matching.is_empty() {
                return Err(AddaxException::new(
                    ErrorCode::IllegalValue,
                    format!(
                        "Object conflict: {} existing object(s) match prefix [{}] in bucket [{}]",
                        matching.len(),
                        object,
                        bucket
                    ),
                ));
            }
            self.existing_objects.clear();
        } else {
            // writeMode == "append"
            self.existing_objects = matching.into_iter().collect();
        }

        Ok(())
    }

    /// Splits writer configuration into `mandatory_number` slice configurations.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `object` is missing or config mutation fails.
    pub fn split(
        &self,
        mandatory_number: usize,
        logger: &dyn StorageLogger,
    ) -> Result<Vec<Configuration>, AddaxException> {
        let count = mandatory_number.max(1);
        let object = self
            .conf
            .get_necessary_value(KEY_OBJECT)
            .map_err(config_err_to_addax)?;

        if count == 1 {
            return Ok(vec![self.conf.clone()]);
        }

        let (base, suffix) = split_object_suffix(&object);
        let mut used = self.existing_objects.clone();
        let mut splits = Vec::with_capacity(count);
        let mut seq = 0usize;

        for _ in 0..count {
            let full_name = loop {
                seq += 1;
                let candidate = format!("{base}_{seq:04}{suffix}");
                if !used.contains(&candidate) {
                    break candidate;
                }
            };
            used.insert(full_name.clone());
            let mut slice_conf = self.conf.clone();
            slice_conf
                .set(KEY_OBJECT, Value::String(full_name.clone()))
                .map_err(config_err_to_addax)?;
            logger.info(
                JOB_LOGGER,
                &format!("split write object name:[{full_name}]"),
            );
            splits.push(slice_conf);
        }

        Ok(splits)
    }

    /// Job post-processing hook (no-op for `s3writer`).
    ///
    /// # Errors
    ///
    /// Always returns `Ok(())`.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }
}

/// Task-level writer for Addax `s3writer`.
#[derive(Debug, Clone)]
pub struct S3WriterTask {
    conf: Configuration,
    client: S3Client,
    target_object: String,
    write_mode: String,
    compress: Option<String>,
}

impl S3WriterTask {
    /// Creates a new [`S3WriterTask`] from a task slice [`Configuration`].
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if S3 configuration or `object` is invalid.
    pub fn new(conf: Configuration) -> Result<Self, AddaxException> {
        let s3_cfg = S3Config::from_configuration(&conf)?;
        let object = conf
            .get_necessary_value(KEY_OBJECT)
            .map_err(config_err_to_addax)?;
        let write_mode = conf
            .get_string_or(key::WRITE_MODE, "append")
            .map_err(config_err_to_addax)?;
        let compress = conf
            .get_string(key::COMPRESS)
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let client = S3Client::new(s3_cfg)?;

        Ok(Self {
            conf,
            client,
            target_object: object,
            write_mode,
            compress,
        })
    }

    /// Finalizes the target object key (appending compression extension when configured and absent).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `object` is empty.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        if self.target_object.trim().is_empty() {
            return Err(AddaxException::missing_config(KEY_OBJECT));
        }
        let compress_suffix = get_compress_file_suffix(self.compress.as_deref());
        if !compress_suffix.is_empty()
            && !self
                .target_object
                .to_ascii_lowercase()
                .ends_with(compress_suffix)
        {
            self.target_object.push_str(compress_suffix);
        }
        Ok(())
    }

    /// Returns the resolved target S3 object key.
    #[must_use]
    pub fn target_object(&self) -> &str {
        &self.target_object
    }

    /// Pulls all records from `stream`, formats/compresses them, and uploads to S3 via `PUT`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on compressed append conflict, formatting/compression error,
    /// or S3 upload error.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        logger.info(
            TASK_LOGGER,
            &format!("begin writing to S3 object [{}]", self.target_object),
        );

        let mut existing_prefix: Option<Vec<u8>> = None;
        let mut effective_conf = self.conf.clone();

        let existing_opt = if self.write_mode == "append" {
            self.client.get_object_optional(&self.target_object)?
        } else {
            None
        };
        if let Some(existing) = existing_opt {
            if self.compress.is_some() {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!(
                        "Cannot append to existing compressed S3 object [{}]",
                        self.target_object
                    ),
                ));
            }
            if !existing.is_empty() {
                // Avoid writing a duplicate CSV header when appending to a non-empty object.
                let _ = effective_conf.set(key::HEADER, Value::Array(Vec::new()));
                existing_prefix = Some(existing);
            }
        }

        let mut new_payload = Vec::new();
        StorageWriterUtil::write_to_stream(
            stream,
            &mut new_payload,
            &effective_conf,
            &self.target_object,
            logger,
        )?;

        let final_body = match existing_prefix {
            Some(mut prefix) => {
                prefix.extend_from_slice(&new_payload);
                prefix
            }
            None => new_payload,
        };

        let content_type = resolve_content_type(&self.conf, self.compress.as_deref())?;
        self.client
            .put_object(&self.target_object, final_body, content_type)?;

        logger.info(
            TASK_LOGGER,
            &format!("finished writing to S3 object [{}]", self.target_object),
        );
        Ok(())
    }
}

fn validate_text_or_csv_format(
    conf: &Configuration,
    param_key: &str,
) -> Result<(), AddaxException> {
    let Some(raw) = conf.get_string(param_key).map_err(config_err_to_addax)? else {
        return Ok(());
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    if trimmed.eq_ignore_ascii_case("orc") || trimmed.eq_ignore_ascii_case("parquet") {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!(
                "The {param_key} [{trimmed}] is not supported in lightweight pure-Rust rdx-s3; supported formats are text and csv"
            ),
        ));
    }
    if !trimmed.eq_ignore_ascii_case("text")
        && !trimmed.eq_ignore_ascii_case("csv")
        && !trimmed.eq_ignore_ascii_case("sql")
    {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!(
                "The {param_key} [{trimmed}] is not supported by rdx-s3; supported formats are text, csv, and sql"
            ),
        ));
    }
    Ok(())
}

/// Splits an object key into `(prefix_without_ext, ext_with_dot)` using the last `.` after the last `/`.
fn split_object_suffix(object: &str) -> (&str, &str) {
    let last_slash = object.rfind('/').map_or(0, |i| i + 1);
    match object[last_slash..].rfind('.') {
        Some(rel_dot) if rel_dot > 0 => {
            let dot = last_slash + rel_dot;
            (&object[..dot], &object[dot..])
        }
        _ => (object, ""),
    }
}

fn list_matching_objects(
    client: &S3Client,
    object: &str,
    compress: Option<&str>,
) -> Result<Vec<String>, AddaxException> {
    let (prefix, suffix) = split_object_suffix(object);
    let compress_suffix = get_compress_file_suffix(compress);
    let all_keys = client.list_objects_v2(prefix)?;

    let mut matched = Vec::new();
    for key_name in all_keys {
        if suffix.is_empty() {
            matched.push(key_name);
        } else {
            let with_compress = format!("{suffix}{compress_suffix}");
            if key_name.ends_with(suffix)
                || (!compress_suffix.is_empty() && key_name.ends_with(&with_compress))
            {
                matched.push(key_name);
            }
        }
    }
    Ok(matched)
}

fn resolve_content_type(
    conf: &Configuration,
    compress: Option<&str>,
) -> Result<&'static str, AddaxException> {
    if compress.is_some() {
        return Ok("application/octet-stream");
    }
    let fmt = conf
        .get_string_or(key::FILE_FORMAT, "text")
        .map_err(config_err_to_addax)?;
    if fmt.eq_ignore_ascii_case("csv") {
        Ok("text/csv; charset=utf-8")
    } else {
        Ok("text/plain; charset=utf-8")
    }
}
