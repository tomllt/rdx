//! Addax plugin Service Provider Interface (SPI), dirty-record collectors, and static
//! [`PluginRegistry`] mirroring `com.wgzhao.addax.core.spi.*`,
//! `com.wgzhao.addax.core.plugin.*`, and `StdoutPluginCollector`.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, AtomicI64, Ordering};

use rdx_config::{Configuration, PluginConfigProvider};
use rdx_core_types::{AddaxException, ErrorCode, PluginType};
use rdx_element::{Column, DefaultRecord};
use serde_json::{Map, Value, json};

use crate::RuntimeResult;
use crate::communication::Communication;
use crate::error_limit::ErrorRecordChecker;
use crate::logger::{RuntimeLogger, current_thread_name};

/// Default maximum number of dirty records printed per collector (`StdoutPluginCollector.java:45`).
pub const DEFAULT_MAX_DIRTY_NUMBER: i32 = 128;

/// Maximum number of binary bytes expanded in dirty-record hex previews (`DirtyRecord.java:144`).
const MAX_BINARY_PREVIEW: usize = 64;

/// Sender handle passed to [`ReaderTask::start_read`] mirroring
/// `com.wgzhao.addax.core.plugin.RecordSender`.
pub trait RecordSender: Send {
    /// Creates an empty [`DefaultRecord`] for the reader plugin to populate.
    fn create_record(&self) -> DefaultRecord;

    /// Sends a populated record downstream through any configured transformers and channel.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on channel shutdown, oversize record, or fatal transformer error.
    fn send_to_writer(&mut self, record: DefaultRecord) -> RuntimeResult<()>;

    /// Flushes any locally buffered records into the underlying transport channel.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if the channel is interrupted or over-limit.
    fn flush(&mut self) -> RuntimeResult<()>;

    /// Flushes buffered records and pushes the `TerminateRecord` end-of-stream sentinel.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if the channel is interrupted.
    fn terminate(&mut self) -> RuntimeResult<()>;

    /// Marks this sender as shut down, drops buffered records, and clears/interrupts the channel.
    fn shutdown(&mut self);
}

/// Receiver handle passed to [`WriterTask::start_write`] mirroring
/// `com.wgzhao.addax.core.plugin.RecordReceiver`.
pub trait RecordReceiver: Send {
    /// Pulls the next record from the reader, returning `Ok(None)` upon `TerminateRecord`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if the channel was interrupted or shut down.
    fn get_from_reader(&mut self) -> RuntimeResult<Option<DefaultRecord>>;

    /// Marks this receiver as shut down, drops buffered records, and clears/interrupts the channel.
    fn shutdown(&mut self);
}

/// Dirty-record and custom-message collector passed to [`ReaderTask`] and [`WriterTask`]
/// mirroring `com.wgzhao.addax.core.plugin.TaskPluginCollector`.
pub trait TaskPluginCollector: Send + Sync {
    /// Collects a dirty record with an optional exception cause (no extra message).
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::OverLimitError`] if the configured dirty-record limit is exceeded.
    fn collect_dirty_record(
        &self,
        dirty_record: Option<&DefaultRecord>,
        err: Option<&AddaxException>,
    ) -> RuntimeResult<()> {
        self.collect_dirty_record_with_msg(dirty_record, err, None)
    }

    /// Collects a dirty record with an optional exception cause and optional human-readable message.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::OverLimitError`] if the configured dirty-record limit is exceeded.
    fn collect_dirty_record_with_msg(
        &self,
        dirty_record: Option<&DefaultRecord>,
        err: Option<&AddaxException>,
        error_message: Option<&str>,
    ) -> RuntimeResult<()>;

    /// Appends a custom task-level message to the task's [`Communication`].
    fn collect_message(&self, key: &str, value: &str);
}

/// Default [`TaskPluginCollector`] implementation mirroring
/// `StdoutPluginCollector` and `AbstractTaskPluginCollector`.
#[derive(Debug)]
pub struct StdoutPluginCollector {
    plugin_type: PluginType,
    communication: Arc<Communication>,
    max_dirty_number: i32,
    current_log_num: AtomicI32,
    error_record_checker: Option<ErrorRecordChecker>,
    job_error_counter: Option<Arc<AtomicI64>>,
    logger: RuntimeLogger,
}

impl StdoutPluginCollector {
    /// Creates a new [`StdoutPluginCollector`].
    #[must_use]
    pub const fn new(
        plugin_type: PluginType,
        communication: Arc<Communication>,
        max_dirty_number: i32,
        error_record_checker: Option<ErrorRecordChecker>,
        job_error_counter: Option<Arc<AtomicI64>>,
        logger: RuntimeLogger,
    ) -> Self {
        Self {
            plugin_type,
            communication,
            max_dirty_number,
            current_log_num: AtomicI32::new(0),
            error_record_checker,
            job_error_counter,
            logger,
        }
    }

    /// Returns the configured maximum printed dirty-record cap.
    #[must_use]
    pub const fn max_dirty_number(&self) -> i32 {
        self.max_dirty_number
    }

    /// Returns how many dirty records have been passed to this collector so far.
    #[must_use]
    pub fn logged_count(&self) -> i32 {
        self.current_log_num.load(Ordering::Acquire)
    }

    /// Formats a dirty record into Addax's JSON schema matching
    /// `StdoutPluginCollector.formatDirty` and `DirtyRecord.java`.
    #[must_use]
    pub fn format_dirty(
        plugin_type: PluginType,
        dirty_record: Option<&DefaultRecord>,
        err: Option<&AddaxException>,
        error_message: Option<&str>,
    ) -> String {
        let mut map = Map::new();
        if let Some(rec) = dirty_record {
            let cols: Vec<Value> = rec
                .columns()
                .iter()
                .map(|slot| match slot {
                    None => json!({"byteSize": 0, "type": "NULL"}),
                    Some(col) => format_dirty_column(col),
                })
                .collect();
            map.insert("record".to_owned(), Value::Array(cols));
        }
        map.insert(
            "type".to_owned(),
            Value::String(plugin_type.as_str().to_owned()),
        );
        if let Some(msg) = error_message
            && !msg.trim().is_empty()
        {
            map.insert("message".to_owned(), Value::String(msg.to_owned()));
        }
        if let Some(ex) = err
            && !ex.message().trim().is_empty()
        {
            map.insert(
                "exception".to_owned(),
                Value::String(ex.message().to_owned()),
            );
        }
        Value::Object(map).to_string()
    }
}

fn format_dirty_column(col: &Column) -> Value {
    if let Column::Bytes { value: Some(bytes) } = col {
        let preview = format_binary_preview(bytes);
        return json!({
            "byteSize": col.byte_size(),
            "rawData": preview,
            "type": col.column_type(),
        });
    }
    col.to_json_value()
}

fn format_binary_preview(bytes: &[u8]) -> String {
    let preview_len = bytes.len().min(MAX_BINARY_PREVIEW);
    let mut out = String::with_capacity(2 + preview_len * 2 + 24);
    out.push_str("0x");
    for &b in &bytes[..preview_len] {
        let _ = write!(out, "{b:02X}");
    }
    if bytes.len() > MAX_BINARY_PREVIEW {
        let _ = write!(out, "...({} bytes)", bytes.len());
    }
    out
}

impl TaskPluginCollector for StdoutPluginCollector {
    fn collect_dirty_record_with_msg(
        &self,
        dirty_record: Option<&DefaultRecord>,
        err: Option<&AddaxException>,
        error_message: Option<&str>,
    ) -> RuntimeResult<()> {
        let prev_log_num = self.current_log_num.fetch_add(1, Ordering::AcqRel);
        let current_after = prev_log_num.saturating_add(1);
        let thread_name = current_thread_name();

        if prev_log_num == 0
            && let Some(ex) = err
        {
            self.logger
                .error(&thread_name, "StdoutPluginCollector", ex.message());
        }

        if self.max_dirty_number < 0 || current_after < self.max_dirty_number {
            let formatted = Self::format_dirty(self.plugin_type, dirty_record, err, error_message);
            self.logger.error(
                &thread_name,
                "StdoutPluginCollector",
                &format!("The dirty data: {formatted}"),
            );
        }

        let Some(rec) = dirty_record else {
            self.logger.warn(
                &thread_name,
                "AbstractTaskPluginCollector",
                "The dirty record is null.",
            );
            return Ok(());
        };

        let byte_size = i64::try_from(rec.byte_size()).unwrap_or(i64::MAX);
        match self.plugin_type {
            PluginType::Reader => {
                self.communication.add_read_failed_records(1);
                self.communication.add_read_failed_bytes(byte_size);
            }
            PluginType::Writer => {
                self.communication.add_write_failed_records(1);
                self.communication.add_write_failed_bytes(byte_size);
            }
            PluginType::Transformer | PluginType::Handler => {
                return Err(AddaxException::new(
                    ErrorCode::RuntimeError,
                    format!(
                        "Unsupported plugin type [{}] for dirty record collection",
                        self.plugin_type
                    ),
                ));
            }
        }

        if let Some(checker) = self.error_record_checker
            && checker.has_record_limit()
        {
            let total_errors = match &self.job_error_counter {
                Some(counter) => counter.fetch_add(1, Ordering::AcqRel) + 1,
                None => self.communication.total_error_records(),
            };
            checker.check_record_limit(total_errors)?;
        }

        Ok(())
    }

    fn collect_message(&self, key: &str, value: &str) {
        self.communication.add_message(key, value.to_owned());
    }
}

type MessageReaderFn = Arc<dyn Fn() -> HashMap<String, Vec<String>> + Send + Sync>;

/// Job-level collector providing `Job::post` access to task messages collected during execution.
#[derive(Clone, Default)]
pub struct JobPluginCollector {
    reader: Option<MessageReaderFn>,
}

impl std::fmt::Debug for JobPluginCollector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JobPluginCollector")
            .field("attached", &self.reader.is_some())
            .finish()
    }
}

impl JobPluginCollector {
    /// Creates an unattached collector (returning empty messages).
    #[must_use]
    pub const fn empty() -> Self {
        Self { reader: None }
    }

    /// Creates a collector backed by a live message-snapshot callback.
    #[must_use]
    pub fn from_fn<F>(reader: F) -> Self
    where
        F: Fn() -> HashMap<String, Vec<String>> + Send + Sync + 'static,
    {
        Self {
            reader: Some(Arc::new(reader)),
        }
    }

    /// Returns all task messages collected across the job.
    #[must_use]
    pub fn get_messages(&self) -> HashMap<String, Vec<String>> {
        self.reader.as_ref().map_or_else(HashMap::new, |f| f())
    }

    /// Returns all task messages collected under `key`.
    #[must_use]
    pub fn get_message(&self, key: &str) -> Vec<String> {
        self.get_messages().remove(key).unwrap_or_default()
    }
}

/// Context passed to [`ReaderJob`] and [`WriterJob`] lifecycle hooks.
#[derive(Debug, Clone)]
pub struct PluginContext {
    /// This plugin's `parameter` configuration block.
    pub plugin_job_conf: Configuration,
    /// Peer plugin's `parameter` configuration block.
    pub peer_plugin_job_conf: Configuration,
    /// Peer plugin name (populated for Writer jobs, matching `JobContainer.java:671`).
    pub peer_plugin_name: Option<String>,
    /// Job-level message collector.
    pub job_plugin_collector: JobPluginCollector,
}

/// Job-level Reader plugin lifecycle trait mirroring `com.wgzhao.addax.core.spi.Reader.Job`.
pub trait ReaderJob: Send {
    /// Initializes the reader job with its configuration and peer configuration.
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()>;

    /// Dry-run pre-check hook (`job.setting.dryRun = true`).
    fn pre_check(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        Ok(())
    }

    /// Runs pre-split preparation work (e.g., listing files or validating tables).
    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        Ok(())
    }

    /// Splits the read work into per-task configurations based on `advice_number`.
    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>>;

    /// Runs post-transfer cleanup/finalization work (after `WriterJob::post`).
    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        Ok(())
    }

    /// Releases resources; always invoked in `JobContainer`'s teardown path.
    fn destroy(&mut self) -> RuntimeResult<()> {
        Ok(())
    }
}

/// Task-level Reader plugin lifecycle trait mirroring `com.wgzhao.addax.core.spi.Reader.Task`.
pub trait ReaderTask: Send {
    /// Initializes this task slice with its split configuration and dirty-record collector.
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()>;

    /// Runs per-task preparation work before `start_read`.
    fn prepare(&mut self) -> RuntimeResult<()> {
        Ok(())
    }

    /// Reads records and pushes them into `sender`.
    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()>;

    /// Runs per-task post work after `sender.terminate()`.
    fn post(&mut self) -> RuntimeResult<()> {
        Ok(())
    }

    /// Releases per-task resources; always called even on failure.
    fn destroy(&mut self) -> RuntimeResult<()> {
        Ok(())
    }
}

/// Job-level Writer plugin lifecycle trait mirroring `com.wgzhao.addax.core.spi.Writer.Job`.
pub trait WriterJob: Send {
    /// Initializes the writer job with its configuration and peer configuration.
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()>;

    /// Dry-run pre-check hook (`job.setting.dryRun = true`).
    fn pre_check(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        Ok(())
    }

    /// Runs pre-split preparation work (e.g., pre-SQL or truncating target paths).
    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        Ok(())
    }

    /// Splits the write work into exactly `mandatory_number` per-task configurations.
    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>>;

    /// Runs post-transfer finalization work (before `ReaderJob::post`).
    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        Ok(())
    }

    /// Releases resources; always invoked in `JobContainer`'s teardown path (before `ReaderJob::destroy`).
    fn destroy(&mut self) -> RuntimeResult<()> {
        Ok(())
    }
}

/// Task-level Writer plugin lifecycle trait mirroring `com.wgzhao.addax.core.spi.Writer.Task`.
pub trait WriterTask: Send {
    /// Initializes this task slice with its split configuration and dirty-record collector.
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()>;

    /// Runs per-task preparation work before `start_write`.
    fn prepare(&mut self) -> RuntimeResult<()> {
        Ok(())
    }

    /// Pulls records from `receiver` until `Ok(None)` and writes them to the target sink.
    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()>;

    /// Runs per-task post work after `start_write` finishes.
    fn post(&mut self) -> RuntimeResult<()> {
        Ok(())
    }

    /// Releases per-task resources; always called even on failure.
    fn destroy(&mut self) -> RuntimeResult<()> {
        Ok(())
    }

    /// Returns `true` if this writer task supports automatic failover retries (default `false`,
    /// matching `Writer.Task.supportFailOver()`).
    fn support_fail_over(&self) -> bool {
        false
    }
}

/// Constructor pair for a registered Reader plugin.
#[derive(Clone)]
pub struct ReaderFactory {
    create_job: Arc<dyn Fn() -> Box<dyn ReaderJob> + Send + Sync>,
    create_task: Arc<dyn Fn() -> Box<dyn ReaderTask> + Send + Sync>,
}

impl ReaderFactory {
    /// Creates a new [`ReaderFactory`] from job and task constructor closures.
    #[must_use]
    pub fn new<FJ, FT>(create_job: FJ, create_task: FT) -> Self
    where
        FJ: Fn() -> Box<dyn ReaderJob> + Send + Sync + 'static,
        FT: Fn() -> Box<dyn ReaderTask> + Send + Sync + 'static,
    {
        Self {
            create_job: Arc::new(create_job),
            create_task: Arc::new(create_task),
        }
    }

    /// Instantiates a fresh [`ReaderJob`].
    #[must_use]
    pub fn create_job(&self) -> Box<dyn ReaderJob> {
        (self.create_job)()
    }

    /// Instantiates a fresh [`ReaderTask`].
    #[must_use]
    pub fn create_task(&self) -> Box<dyn ReaderTask> {
        (self.create_task)()
    }
}

/// Constructor pair for a registered Writer plugin.
#[derive(Clone)]
pub struct WriterFactory {
    create_job: Arc<dyn Fn() -> Box<dyn WriterJob> + Send + Sync>,
    create_task: Arc<dyn Fn() -> Box<dyn WriterTask> + Send + Sync>,
}

impl WriterFactory {
    /// Creates a new [`WriterFactory`] from job and task constructor closures.
    #[must_use]
    pub fn new<FJ, FT>(create_job: FJ, create_task: FT) -> Self
    where
        FJ: Fn() -> Box<dyn WriterJob> + Send + Sync + 'static,
        FT: Fn() -> Box<dyn WriterTask> + Send + Sync + 'static,
    {
        Self {
            create_job: Arc::new(create_job),
            create_task: Arc::new(create_task),
        }
    }

    /// Instantiates a fresh [`WriterJob`].
    #[must_use]
    pub fn create_job(&self) -> Box<dyn WriterJob> {
        (self.create_job)()
    }

    /// Instantiates a fresh [`WriterTask`].
    #[must_use]
    pub fn create_task(&self) -> Box<dyn WriterTask> {
        (self.create_task)()
    }
}

/// Tagged factory enum for registering either a Reader or Writer plugin.
#[derive(Clone)]
pub enum PluginFactory {
    /// Reader plugin constructor pair.
    Reader(ReaderFactory),
    /// Writer plugin constructor pair.
    Writer(WriterFactory),
}

/// Static in-memory registry mapping plugin names to [`ReaderFactory`] and [`WriterFactory`]
/// constructors, replacing JVM `JarLoader` / `LoadUtil` dynamic classloading.
#[derive(Clone, Default)]
pub struct PluginRegistry {
    readers: HashMap<String, ReaderFactory>,
    writers: HashMap<String, WriterFactory>,
}

impl std::fmt::Debug for PluginRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginRegistry")
            .field("readers", &self.list_readers())
            .field("writers", &self.list_writers())
            .finish()
    }
}

impl PluginRegistry {
    /// Creates an empty [`PluginRegistry`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a reader plugin under `name`.
    pub fn register_reader<FJ, FT>(
        &mut self,
        name: impl Into<String>,
        create_job: FJ,
        create_task: FT,
    ) where
        FJ: Fn() -> Box<dyn ReaderJob> + Send + Sync + 'static,
        FT: Fn() -> Box<dyn ReaderTask> + Send + Sync + 'static,
    {
        self.readers
            .insert(name.into(), ReaderFactory::new(create_job, create_task));
    }

    /// Registers a writer plugin under `name`.
    pub fn register_writer<FJ, FT>(
        &mut self,
        name: impl Into<String>,
        create_job: FJ,
        create_task: FT,
    ) where
        FJ: Fn() -> Box<dyn WriterJob> + Send + Sync + 'static,
        FT: Fn() -> Box<dyn WriterTask> + Send + Sync + 'static,
    {
        self.writers
            .insert(name.into(), WriterFactory::new(create_job, create_task));
    }

    /// Registers a [`PluginFactory`] (Reader or Writer) under `name`.
    pub fn register(&mut self, name: impl Into<String>, factory: PluginFactory) {
        match factory {
            PluginFactory::Reader(f) => {
                self.readers.insert(name.into(), f);
            }
            PluginFactory::Writer(f) => {
                self.writers.insert(name.into(), f);
            }
        }
    }

    /// Returns `true` if a reader plugin with `name` is registered.
    #[must_use]
    pub fn has_reader(&self, name: &str) -> bool {
        self.readers.contains_key(name)
    }

    /// Returns `true` if a writer plugin with `name` is registered.
    #[must_use]
    pub fn has_writer(&self, name: &str) -> bool {
        self.writers.contains_key(name)
    }

    /// Returns sorted names of all registered reader plugins.
    #[must_use]
    pub fn list_readers(&self) -> Vec<String> {
        let mut names: Vec<String> = self.readers.keys().cloned().collect();
        names.sort();
        names
    }

    /// Returns sorted names of all registered writer plugins.
    #[must_use]
    pub fn list_writers(&self) -> Vec<String> {
        let mut names: Vec<String> = self.writers.keys().cloned().collect();
        names.sort();
        names
    }

    /// Instantiates a [`ReaderJob`] for `name`, or returns [`ErrorCode::PluginInitError`].
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::PluginInitError`] if `name` is not registered.
    pub fn create_reader_job(&self, name: &str) -> RuntimeResult<Box<dyn ReaderJob>> {
        self.readers
            .get(name)
            .map(ReaderFactory::create_job)
            .ok_or_else(|| {
                AddaxException::new(
                    ErrorCode::PluginInitError,
                    format!("The plugin '{name}' has not installed yet"),
                )
            })
    }

    /// Instantiates a [`ReaderTask`] for `name`, or returns [`ErrorCode::PluginInitError`].
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::PluginInitError`] if `name` is not registered.
    pub fn create_reader_task(&self, name: &str) -> RuntimeResult<Box<dyn ReaderTask>> {
        self.readers
            .get(name)
            .map(ReaderFactory::create_task)
            .ok_or_else(|| {
                AddaxException::new(
                    ErrorCode::PluginInitError,
                    format!("The plugin '{name}' has not installed yet"),
                )
            })
    }

    /// Instantiates a [`WriterJob`] for `name`, or returns [`ErrorCode::PluginInitError`].
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::PluginInitError`] if `name` is not registered.
    pub fn create_writer_job(&self, name: &str) -> RuntimeResult<Box<dyn WriterJob>> {
        self.writers
            .get(name)
            .map(WriterFactory::create_job)
            .ok_or_else(|| {
                AddaxException::new(
                    ErrorCode::PluginInitError,
                    format!("The plugin '{name}' has not installed yet"),
                )
            })
    }

    /// Instantiates a [`WriterTask`] for `name`, or returns [`ErrorCode::PluginInitError`].
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::PluginInitError`] if `name` is not registered.
    pub fn create_writer_task(&self, name: &str) -> RuntimeResult<Box<dyn WriterTask>> {
        self.writers
            .get(name)
            .map(WriterFactory::create_task)
            .ok_or_else(|| {
                AddaxException::new(
                    ErrorCode::PluginInitError,
                    format!("The plugin '{name}' has not installed yet"),
                )
            })
    }
}

impl PluginConfigProvider for PluginRegistry {
    fn load_plugin_config(
        &self,
        plugin_type: &str,
        plugin_name: &str,
    ) -> rdx_config::Result<Option<Configuration>> {
        let installed = match plugin_type {
            "reader" => self.has_reader(plugin_name),
            "writer" => self.has_writer(plugin_name),
            _ => self.has_reader(plugin_name) || self.has_writer(plugin_name),
        };
        if !installed {
            return Ok(None);
        }
        let conf = Configuration::from_value(json!({
            "name": plugin_name,
            "class": plugin_name,
            "path": format!("builtin/{plugin_type}/{plugin_name}"),
        }));
        Ok(Some(conf))
    }
}
