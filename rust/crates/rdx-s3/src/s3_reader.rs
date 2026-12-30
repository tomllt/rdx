//! Pure-Rust port of Addax `s3reader` (`S3Reader.Job` and `S3Reader.Task`).

use std::collections::BTreeSet;
use std::io::Cursor;

use rdx_compress_gen::CompressionCodec;
use rdx_config::Configuration;
use rdx_core_types::base::key;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_storage::{RecordEmitter, StorageLogger, StorageReaderUtil};
use serde_json::Value;

use crate::client::{KEY_BUCKET, KEY_OBJECT, S3Client, S3Config, config_err_to_addax};

const JOB_LOGGER: &str = "S3Reader$Job";
const TASK_LOGGER: &str = "S3Reader$Task";

/// Job-level coordinator for Addax `s3reader`.
#[derive(Debug, Clone)]
pub struct S3ReaderJob {
    conf: Configuration,
    client: Option<S3Client>,
    origin_objects: Vec<String>,
    resolved_objects: Vec<String>,
}

impl S3ReaderJob {
    /// Creates a new [`S3ReaderJob`] with the given reader plugin [`Configuration`].
    #[must_use]
    pub const fn new(conf: Configuration) -> Self {
        Self {
            conf,
            client: None,
            origin_objects: Vec::new(),
            resolved_objects: Vec::new(),
        }
    }

    /// Validates configuration parameters and initializes the S3 client (`S3Reader.Job.init`).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing required keys, unsupported `fileFormat`/`compress`,
    /// invalid `column`/`encoding`/`fieldDelimiter`, or invalid S3 endpoint URL.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let s3_cfg = S3Config::from_configuration(&self.conf)?;

        let objects = parse_object_list(&self.conf)?;
        if objects.is_empty() {
            return Err(AddaxException::missing_config(KEY_OBJECT));
        }

        if let Some(file_format) = self
            .conf
            .get_string(key::FILE_FORMAT)
            .map_err(config_err_to_addax)?
        {
            let trimmed = file_format.trim();
            if !trimmed.is_empty()
                && !trimmed.eq_ignore_ascii_case("csv")
                && !trimmed.eq_ignore_ascii_case("text")
            {
                return Err(AddaxException::new(
                    ErrorCode::IllegalValue,
                    format!(
                        "The file format [{trimmed}] is not supported, this reader reads csv and text"
                    ),
                ));
            }
        }

        if let Some(compress) = self
            .conf
            .get_string(key::COMPRESS)
            .map_err(config_err_to_addax)?
        {
            let trimmed = compress.trim();
            if !trimmed.is_empty() {
                let codec = CompressionCodec::parse(trimmed)
                    .map_err(|err| AddaxException::new(ErrorCode::ConfigError, err.to_string()))?;
                if matches!(codec, CompressionCodec::Lzo | CompressionCodec::Lzop) {
                    return Err(AddaxException::new(
                        ErrorCode::ConfigError,
                        format!(
                            "The compress mode [{trimmed}] is unsupported in pure-Rust rdx-s3 (GPL-licensed LZO/LZOP)"
                        ),
                    ));
                }
            }
        }

        StorageReaderUtil::validate_parameter(&mut self.conf)?;
        self.client = Some(S3Client::new(s3_cfg)?);
        self.origin_objects = objects;
        Ok(())
    }

    /// Resolves object keys, prefixes, and `*`/`?` glob wildcards via `ListObjectsV2` (`prepare`).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `init` was not called, S3 listing fails, or no objects match.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let client = self.client.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "S3ReaderJob::init() must be called before prepare()",
            )
        })?;

        let mut matched = BTreeSet::new();
        for pattern in &self.origin_objects {
            if is_wildcard_pattern(pattern) {
                let prefix = literal_prefix_before_wildcard(pattern);
                let keys = client.list_objects_v2(prefix)?;
                for candidate in keys {
                    if wildcard_matches(pattern, &candidate) {
                        matched.insert(candidate);
                    }
                }
            } else if pattern.ends_with('/') {
                let keys = client.list_objects_v2(pattern)?;
                for candidate in keys {
                    if !candidate.ends_with('/') {
                        matched.insert(candidate);
                    }
                }
            } else {
                matched.insert(pattern.clone());
            }
        }

        if matched.is_empty() {
            let bucket = self
                .conf
                .get_string_or(KEY_BUCKET, "")
                .map_err(config_err_to_addax)?;
            return Err(AddaxException::new(
                ErrorCode::RuntimeError,
                format!(
                    "The object {:?} in bucket {} is not found",
                    self.origin_objects, bucket
                ),
            ));
        }

        self.resolved_objects = matched.into_iter().collect();
        logger.info(
            JOB_LOGGER,
            &format!(
                "The number of objects to read is: [{}]",
                self.resolved_objects.len()
            ),
        );
        Ok(())
    }

    /// Returns the resolved, deduplicated, sorted list of S3 object keys.
    #[must_use]
    pub fn resolved_objects(&self) -> &[String] {
        &self.resolved_objects
    }

    /// Splits the resolved object list across up to `advice_number` task configurations.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `prepare` has not resolved any objects or config serialization fails.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.resolved_objects.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::RuntimeError,
                "No resolved S3 objects to split; call prepare() first",
            ));
        }

        let split_count = self.resolved_objects.len().min(advice_number.max(1));
        let mut buckets: Vec<Vec<String>> = vec![Vec::new(); split_count];
        for (idx, obj) in self.resolved_objects.iter().enumerate() {
            buckets[idx % split_count].push(obj.clone());
        }

        let mut slices = Vec::with_capacity(split_count);
        for group in buckets {
            if group.is_empty() {
                continue;
            }
            let mut slice_conf = self.conf.clone();
            let json_arr = Value::Array(group.into_iter().map(Value::String).collect());
            slice_conf
                .set(KEY_OBJECT, json_arr)
                .map_err(config_err_to_addax)?;
            slices.push(slice_conf);
        }

        Ok(slices)
    }

    /// Job post-processing hook (no-op for `s3reader`).
    ///
    /// # Errors
    ///
    /// Always returns `Ok(())`.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }
}

/// Task-level reader for Addax `s3reader`.
#[derive(Debug, Clone)]
pub struct S3ReaderTask {
    conf: Configuration,
    client: S3Client,
    objects: Vec<String>,
}

impl S3ReaderTask {
    /// Creates a new [`S3ReaderTask`] from a task slice [`Configuration`].
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if S3 configuration or `object` list is invalid.
    pub fn new(conf: Configuration) -> Result<Self, AddaxException> {
        let s3_cfg = S3Config::from_configuration(&conf)?;
        let objects = parse_object_list(&conf)?;
        let client = S3Client::new(s3_cfg)?;
        Ok(Self {
            conf,
            client,
            objects,
        })
    }

    /// Downloads, decompresses, parses, and emits all records from this task's S3 objects.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on S3 download, decompression, encoding, or transport failure.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        for key_name in &self.objects {
            logger.info(TASK_LOGGER, &format!("Begin to read object {key_name}"));
            let raw_bytes = self.client.get_object(key_name)?;
            StorageReaderUtil::read_from_stream(
                Cursor::new(raw_bytes),
                key_name,
                &self.conf,
                emitter,
                logger,
            )?;
        }
        Ok(())
    }
}

fn parse_object_list(conf: &Configuration) -> Result<Vec<String>, AddaxException> {
    let Some(raw) = conf.get(KEY_OBJECT).map_err(config_err_to_addax)? else {
        return Ok(Vec::new());
    };
    match raw {
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(Vec::new())
            } else {
                Ok(vec![trimmed.to_owned()])
            }
        }
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let s = item.as_str().ok_or_else(|| {
                    AddaxException::illegal_config_value(KEY_OBJECT, item.to_string())
                })?;
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    out.push(trimmed.to_owned());
                }
            }
            Ok(out)
        }
        other => Err(AddaxException::illegal_config_value(
            KEY_OBJECT,
            other.to_string(),
        )),
    }
}

fn is_wildcard_pattern(object: &str) -> bool {
    object.contains('*') || object.contains('?')
}

fn literal_prefix_before_wildcard(pattern: &str) -> &str {
    match pattern.find(['*', '?']) {
        Some(pos) => &pattern[..pos],
        None => pattern,
    }
}

/// Pure-Rust glob matcher supporting `*` (zero or more chars) and `?` (any single char).
#[must_use]
pub fn wildcard_matches(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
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
