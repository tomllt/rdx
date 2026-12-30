//! Thread-safe task/taskGroup/job communication counters and state aggregation
//! mirroring `com.wgzhao.addax.core.statistics.communication.Communication` and
//! `CommunicationTool`.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use rdx_core_types::{AddaxException, State, TaskState};

// ---------------------------------------------------------------------------
// Counter Key Constants (matching CommunicationTool.java verbatim)
// ---------------------------------------------------------------------------

/// Completed task stage count (`"stage"`).
pub const STAGE: &str = "stage";
/// Byte throughput speed in B/s (`"byteSpeed"`).
pub const BYTE_SPEED: &str = "byteSpeed";
/// Record throughput speed in rec/s (`"recordSpeed"`).
pub const RECORD_SPEED: &str = "recordSpeed";
/// Completion fraction in `[0.0, 1.0]` (`"percentage"`).
pub const PERCENTAGE: &str = "percentage";

/// Records successfully pushed by reader (`"readSucceedRecords"`).
pub const READ_SUCCEED_RECORDS: &str = "readSucceedRecords";
/// Bytes successfully pushed by reader (`"readSucceedBytes"`).
pub const READ_SUCCEED_BYTES: &str = "readSucceedBytes";
/// Dirty records captured on reader / transformer side (`"readFailedRecords"`).
pub const READ_FAILED_RECORDS: &str = "readFailedRecords";
/// Dirty bytes captured on reader / transformer side (`"readFailedBytes"`).
pub const READ_FAILED_BYTES: &str = "readFailedBytes";

/// Records received by writer from channel (`"writeReceivedRecords"`).
pub const WRITE_RECEIVED_RECORDS: &str = "writeReceivedRecords";
/// Bytes received by writer from channel (`"writeReceivedBytes"`).
pub const WRITE_RECEIVED_BYTES: &str = "writeReceivedBytes";
/// Dirty records captured on writer side (`"writeFailedRecords"`).
pub const WRITE_FAILED_RECORDS: &str = "writeFailedRecords";
/// Dirty bytes captured on writer side (`"writeFailedBytes"`).
pub const WRITE_FAILED_BYTES: &str = "writeFailedBytes";

/// Derived total read records (`readSucceedRecords + readFailedRecords`).
pub const TOTAL_READ_RECORDS: &str = "totalReadRecords";
/// Derived total read bytes (`readSucceedBytes + readFailedBytes`).
pub const TOTAL_READ_BYTES: &str = "totalReadBytes";
/// Derived total error records (`readFailedRecords + writeFailedRecords`).
pub const TOTAL_ERROR_RECORDS: &str = "totalErrorRecords";
/// Derived total error bytes (`readFailedBytes + writeFailedBytes`).
pub const TOTAL_ERROR_BYTES: &str = "totalErrorBytes";
/// Derived write succeed records (`writeReceivedRecords - writeFailedRecords`).
pub const WRITE_SUCCEED_RECORDS: &str = "writeSucceedRecords";
/// Derived write succeed bytes (`writeReceivedBytes - writeFailedBytes`).
pub const WRITE_SUCCEED_BYTES: &str = "writeSucceedBytes";

/// Cumulative nanoseconds spent waiting for reader (`"waitReaderTime"`).
pub const WAIT_READER_TIME: &str = "waitReaderTime";
/// Cumulative nanoseconds spent waiting for writer (`"waitWriterTime"`).
pub const WAIT_WRITER_TIME: &str = "waitWriterTime";

/// Records that passed through the transformer pipeline (`"totalTransformerSuccessRecords"`).
pub const TRANSFORMER_SUCCEED_RECORDS: &str = "totalTransformerSuccessRecords";
/// Records that failed in the transformer pipeline (`"totalTransformerFailedRecords"`).
pub const TRANSFORMER_FAILED_RECORDS: &str = "totalTransformerFailedRecords";
/// Records filtered out by the transformer pipeline (`"totalTransformerFilterRecords"`).
pub const TRANSFORMER_FILTER_RECORDS: &str = "totalTransformerFilterRecords";
/// Cumulative nanoseconds spent in transformers (`"totalTransformerUsedTime"`).
pub const TRANSFORMER_USED_TIME: &str = "totalTransformerUsedTime";

/// Returns the current epoch timestamp in milliseconds.
#[must_use]
pub fn current_time_millis() -> i64 {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

/// Thread-safe runtime statistics and algebraic [`TaskState`] carrier shared across
/// channels, exchangers, collectors, task groups, and the job scheduler.
#[derive(Debug)]
pub struct Communication {
    stage: AtomicI64,
    read_succeed_records: AtomicI64,
    read_succeed_bytes: AtomicI64,
    read_failed_records: AtomicI64,
    read_failed_bytes: AtomicI64,
    write_received_records: AtomicI64,
    write_received_bytes: AtomicI64,
    write_failed_records: AtomicI64,
    write_failed_bytes: AtomicI64,
    wait_reader_time: AtomicI64,
    wait_writer_time: AtomicI64,
    transformer_succeed_records: AtomicI64,
    transformer_failed_records: AtomicI64,
    transformer_filter_records: AtomicI64,
    transformer_used_time: AtomicI64,
    byte_speed: AtomicI64,
    record_speed: AtomicI64,
    percentage_bits: AtomicU64,
    timestamp: AtomicI64,
    task_state: Mutex<TaskState>,
    messages: Mutex<HashMap<String, Vec<String>>>,
}

impl Default for Communication {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for Communication {
    /// Produces an independent point-in-time snapshot clone of this [`Communication`].
    fn clone(&self) -> Self {
        let task_state = self.task_state();
        let messages = self.messages();
        Self {
            stage: AtomicI64::new(self.stage.load(Ordering::Acquire)),
            read_succeed_records: AtomicI64::new(self.read_succeed_records.load(Ordering::Acquire)),
            read_succeed_bytes: AtomicI64::new(self.read_succeed_bytes.load(Ordering::Acquire)),
            read_failed_records: AtomicI64::new(self.read_failed_records.load(Ordering::Acquire)),
            read_failed_bytes: AtomicI64::new(self.read_failed_bytes.load(Ordering::Acquire)),
            write_received_records: AtomicI64::new(
                self.write_received_records.load(Ordering::Acquire),
            ),
            write_received_bytes: AtomicI64::new(self.write_received_bytes.load(Ordering::Acquire)),
            write_failed_records: AtomicI64::new(self.write_failed_records.load(Ordering::Acquire)),
            write_failed_bytes: AtomicI64::new(self.write_failed_bytes.load(Ordering::Acquire)),
            wait_reader_time: AtomicI64::new(self.wait_reader_time.load(Ordering::Acquire)),
            wait_writer_time: AtomicI64::new(self.wait_writer_time.load(Ordering::Acquire)),
            transformer_succeed_records: AtomicI64::new(
                self.transformer_succeed_records.load(Ordering::Acquire),
            ),
            transformer_failed_records: AtomicI64::new(
                self.transformer_failed_records.load(Ordering::Acquire),
            ),
            transformer_filter_records: AtomicI64::new(
                self.transformer_filter_records.load(Ordering::Acquire),
            ),
            transformer_used_time: AtomicI64::new(
                self.transformer_used_time.load(Ordering::Acquire),
            ),
            byte_speed: AtomicI64::new(self.byte_speed.load(Ordering::Acquire)),
            record_speed: AtomicI64::new(self.record_speed.load(Ordering::Acquire)),
            percentage_bits: AtomicU64::new(self.percentage_bits.load(Ordering::Acquire)),
            timestamp: AtomicI64::new(self.timestamp.load(Ordering::Acquire)),
            task_state: Mutex::new(task_state),
            messages: Mutex::new(messages),
        }
    }
}

impl Communication {
    /// Creates a new per-task [`Communication`] initialized in [`State::Running`] with current timestamp.
    #[must_use]
    pub fn new() -> Self {
        Self::with_state_and_timestamp(TaskState::running(), current_time_millis())
    }

    /// Creates an aggregate-fold identity [`Communication`] initialized with [`TaskState::EMPTY`]
    /// and timestamp `0`, matching `Communication.newAggregate()`.
    #[must_use]
    pub fn new_aggregate() -> Self {
        Self::with_state_and_timestamp(TaskState::EMPTY, 0)
    }

    fn with_state_and_timestamp(state: TaskState, timestamp: i64) -> Self {
        Self {
            stage: AtomicI64::new(0),
            read_succeed_records: AtomicI64::new(0),
            read_succeed_bytes: AtomicI64::new(0),
            read_failed_records: AtomicI64::new(0),
            read_failed_bytes: AtomicI64::new(0),
            write_received_records: AtomicI64::new(0),
            write_received_bytes: AtomicI64::new(0),
            write_failed_records: AtomicI64::new(0),
            write_failed_bytes: AtomicI64::new(0),
            wait_reader_time: AtomicI64::new(0),
            wait_writer_time: AtomicI64::new(0),
            transformer_succeed_records: AtomicI64::new(0),
            transformer_failed_records: AtomicI64::new(0),
            transformer_filter_records: AtomicI64::new(0),
            transformer_used_time: AtomicI64::new(0),
            byte_speed: AtomicI64::new(0),
            record_speed: AtomicI64::new(0),
            percentage_bits: AtomicU64::new(0.0_f64.to_bits()),
            timestamp: AtomicI64::new(timestamp),
            task_state: Mutex::new(state),
            messages: Mutex::new(HashMap::new()),
        }
    }

    // -----------------------------------------------------------------------
    // Generic Keyed Counter Accessors (matching Communication.java)
    // -----------------------------------------------------------------------

    /// Reads a long counter by Addax key name (returns `0` for unknown keys).
    #[must_use]
    pub fn get_long_counter(&self, key: &str) -> i64 {
        match key {
            STAGE => self.stage.load(Ordering::Acquire),
            READ_SUCCEED_RECORDS => self.read_succeed_records.load(Ordering::Acquire),
            READ_SUCCEED_BYTES => self.read_succeed_bytes.load(Ordering::Acquire),
            READ_FAILED_RECORDS => self.read_failed_records.load(Ordering::Acquire),
            READ_FAILED_BYTES => self.read_failed_bytes.load(Ordering::Acquire),
            WRITE_RECEIVED_RECORDS => self.write_received_records.load(Ordering::Acquire),
            WRITE_RECEIVED_BYTES => self.write_received_bytes.load(Ordering::Acquire),
            WRITE_FAILED_RECORDS => self.write_failed_records.load(Ordering::Acquire),
            WRITE_FAILED_BYTES => self.write_failed_bytes.load(Ordering::Acquire),
            WAIT_READER_TIME => self.wait_reader_time.load(Ordering::Acquire),
            WAIT_WRITER_TIME => self.wait_writer_time.load(Ordering::Acquire),
            TRANSFORMER_SUCCEED_RECORDS => self.transformer_succeed_records.load(Ordering::Acquire),
            TRANSFORMER_FAILED_RECORDS => self.transformer_failed_records.load(Ordering::Acquire),
            TRANSFORMER_FILTER_RECORDS => self.transformer_filter_records.load(Ordering::Acquire),
            TRANSFORMER_USED_TIME => self.transformer_used_time.load(Ordering::Acquire),
            BYTE_SPEED => self.byte_speed.load(Ordering::Acquire),
            RECORD_SPEED => self.record_speed.load(Ordering::Acquire),
            TOTAL_READ_RECORDS => self.total_read_records(),
            TOTAL_READ_BYTES => self.total_read_bytes(),
            TOTAL_ERROR_RECORDS => self.total_error_records(),
            TOTAL_ERROR_BYTES => self.total_error_bytes(),
            WRITE_SUCCEED_RECORDS => self.write_succeed_records(),
            WRITE_SUCCEED_BYTES => self.write_succeed_bytes(),
            _ => 0,
        }
    }

    /// Sets a long counter by Addax key name.
    pub fn set_long_counter(&self, key: &str, value: i64) {
        if let Some(slot) = self.counter_slot(key) {
            slot.store(value, Ordering::Release);
        }
    }

    /// Atomically adds `delta` to a long counter by Addax key name.
    pub fn increase_counter(&self, key: &str, delta: i64) {
        if let Some(slot) = self.counter_slot(key) {
            slot.fetch_add(delta, Ordering::AcqRel);
        }
    }

    fn counter_slot(&self, key: &str) -> Option<&AtomicI64> {
        match key {
            STAGE => Some(&self.stage),
            READ_SUCCEED_RECORDS => Some(&self.read_succeed_records),
            READ_SUCCEED_BYTES => Some(&self.read_succeed_bytes),
            READ_FAILED_RECORDS => Some(&self.read_failed_records),
            READ_FAILED_BYTES => Some(&self.read_failed_bytes),
            WRITE_RECEIVED_RECORDS => Some(&self.write_received_records),
            WRITE_RECEIVED_BYTES => Some(&self.write_received_bytes),
            WRITE_FAILED_RECORDS => Some(&self.write_failed_records),
            WRITE_FAILED_BYTES => Some(&self.write_failed_bytes),
            WAIT_READER_TIME => Some(&self.wait_reader_time),
            WAIT_WRITER_TIME => Some(&self.wait_writer_time),
            TRANSFORMER_SUCCEED_RECORDS => Some(&self.transformer_succeed_records),
            TRANSFORMER_FAILED_RECORDS => Some(&self.transformer_failed_records),
            TRANSFORMER_FILTER_RECORDS => Some(&self.transformer_filter_records),
            TRANSFORMER_USED_TIME => Some(&self.transformer_used_time),
            BYTE_SPEED => Some(&self.byte_speed),
            RECORD_SPEED => Some(&self.record_speed),
            _ => None,
        }
    }

    // -----------------------------------------------------------------------
    // Typed Fast-Path Counter Accessors
    // -----------------------------------------------------------------------

    /// Completed stage count.
    #[must_use]
    pub fn stage(&self) -> i64 {
        self.stage.load(Ordering::Acquire)
    }

    /// `readSucceedRecords` count.
    #[must_use]
    pub fn read_succeed_records(&self) -> i64 {
        self.read_succeed_records.load(Ordering::Acquire)
    }

    /// Adds to `readSucceedRecords`.
    pub fn add_read_succeed_records(&self, delta: i64) {
        self.read_succeed_records
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// `readSucceedBytes` count.
    #[must_use]
    pub fn read_succeed_bytes(&self) -> i64 {
        self.read_succeed_bytes.load(Ordering::Acquire)
    }

    /// Adds to `readSucceedBytes`.
    pub fn add_read_succeed_bytes(&self, delta: i64) {
        self.read_succeed_bytes.fetch_add(delta, Ordering::Relaxed);
    }

    /// `readFailedRecords` count.
    #[must_use]
    pub fn read_failed_records(&self) -> i64 {
        self.read_failed_records.load(Ordering::Acquire)
    }

    /// Adds to `readFailedRecords`.
    pub fn add_read_failed_records(&self, delta: i64) {
        self.read_failed_records.fetch_add(delta, Ordering::Relaxed);
    }

    /// `readFailedBytes` count.
    #[must_use]
    pub fn read_failed_bytes(&self) -> i64 {
        self.read_failed_bytes.load(Ordering::Acquire)
    }

    /// Adds to `readFailedBytes`.
    pub fn add_read_failed_bytes(&self, delta: i64) {
        self.read_failed_bytes.fetch_add(delta, Ordering::Relaxed);
    }

    /// `writeReceivedRecords` count.
    #[must_use]
    pub fn write_received_records(&self) -> i64 {
        self.write_received_records.load(Ordering::Acquire)
    }

    /// Adds to `writeReceivedRecords`.
    pub fn add_write_received_records(&self, delta: i64) {
        self.write_received_records
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// `writeReceivedBytes` count.
    #[must_use]
    pub fn write_received_bytes(&self) -> i64 {
        self.write_received_bytes.load(Ordering::Acquire)
    }

    /// Adds to `writeReceivedBytes`.
    pub fn add_write_received_bytes(&self, delta: i64) {
        self.write_received_bytes
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// `writeFailedRecords` count.
    #[must_use]
    pub fn write_failed_records(&self) -> i64 {
        self.write_failed_records.load(Ordering::Acquire)
    }

    /// Adds to `writeFailedRecords`.
    pub fn add_write_failed_records(&self, delta: i64) {
        self.write_failed_records
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// `writeFailedBytes` count.
    #[must_use]
    pub fn write_failed_bytes(&self) -> i64 {
        self.write_failed_bytes.load(Ordering::Acquire)
    }

    /// Adds to `writeFailedBytes`.
    pub fn add_write_failed_bytes(&self, delta: i64) {
        self.write_failed_bytes.fetch_add(delta, Ordering::Relaxed);
    }

    /// `waitReaderTime` in nanoseconds.
    #[must_use]
    pub fn wait_reader_time(&self) -> i64 {
        self.wait_reader_time.load(Ordering::Acquire)
    }

    /// Adds nanoseconds to `waitReaderTime`.
    pub fn add_wait_reader_time(&self, delta_ns: i64) {
        self.wait_reader_time.fetch_add(delta_ns, Ordering::Relaxed);
    }

    /// `waitWriterTime` in nanoseconds.
    #[must_use]
    pub fn wait_writer_time(&self) -> i64 {
        self.wait_writer_time.load(Ordering::Acquire)
    }

    /// Adds nanoseconds to `waitWriterTime`.
    pub fn add_wait_writer_time(&self, delta_ns: i64) {
        self.wait_writer_time.fetch_add(delta_ns, Ordering::Relaxed);
    }

    /// `totalTransformerSuccessRecords` count.
    #[must_use]
    pub fn transformer_succeed_records(&self) -> i64 {
        self.transformer_succeed_records.load(Ordering::Acquire)
    }

    /// Sets `totalTransformerSuccessRecords`.
    pub fn set_transformer_succeed_records(&self, val: i64) {
        self.transformer_succeed_records
            .store(val, Ordering::Release);
    }

    /// `totalTransformerFailedRecords` count.
    #[must_use]
    pub fn transformer_failed_records(&self) -> i64 {
        self.transformer_failed_records.load(Ordering::Acquire)
    }

    /// Sets `totalTransformerFailedRecords`.
    pub fn set_transformer_failed_records(&self, val: i64) {
        self.transformer_failed_records
            .store(val, Ordering::Release);
    }

    /// `totalTransformerFilterRecords` count.
    #[must_use]
    pub fn transformer_filter_records(&self) -> i64 {
        self.transformer_filter_records.load(Ordering::Acquire)
    }

    /// Sets `totalTransformerFilterRecords`.
    pub fn set_transformer_filter_records(&self, val: i64) {
        self.transformer_filter_records
            .store(val, Ordering::Release);
    }

    /// `totalTransformerUsedTime` in nanoseconds.
    #[must_use]
    pub fn transformer_used_time(&self) -> i64 {
        self.transformer_used_time.load(Ordering::Acquire)
    }

    /// Sets `totalTransformerUsedTime` in nanoseconds.
    pub fn set_transformer_used_time(&self, val_ns: i64) {
        self.transformer_used_time.store(val_ns, Ordering::Release);
    }

    /// `byteSpeed` in B/s.
    #[must_use]
    pub fn byte_speed(&self) -> i64 {
        self.byte_speed.load(Ordering::Acquire)
    }

    /// Sets `byteSpeed` in B/s.
    pub fn set_byte_speed(&self, val: i64) {
        self.byte_speed.store(val, Ordering::Release);
    }

    /// `recordSpeed` in rec/s.
    #[must_use]
    pub fn record_speed(&self) -> i64 {
        self.record_speed.load(Ordering::Acquire)
    }

    /// Sets `recordSpeed` in rec/s.
    pub fn set_record_speed(&self, val: i64) {
        self.record_speed.store(val, Ordering::Release);
    }

    /// Completion fraction in `[0.0, 1.0]`.
    #[must_use]
    pub fn percentage(&self) -> f64 {
        f64::from_bits(self.percentage_bits.load(Ordering::Acquire))
    }

    /// Sets completion fraction in `[0.0, 1.0]`.
    pub fn set_percentage(&self, val: f64) {
        self.percentage_bits.store(val.to_bits(), Ordering::Release);
    }

    /// Snapshot timestamp in epoch milliseconds.
    #[must_use]
    pub fn timestamp(&self) -> i64 {
        self.timestamp.load(Ordering::Acquire)
    }

    /// Sets snapshot timestamp in epoch milliseconds.
    pub fn set_timestamp(&self, ts: i64) {
        self.timestamp.store(ts, Ordering::Release);
    }

    // -----------------------------------------------------------------------
    // Derived Totals (matching CommunicationTool.java)
    // -----------------------------------------------------------------------

    /// `readSucceedRecords + readFailedRecords`.
    #[must_use]
    pub fn total_read_records(&self) -> i64 {
        self.read_succeed_records()
            .saturating_add(self.read_failed_records())
    }

    /// `readSucceedBytes + readFailedBytes`.
    #[must_use]
    pub fn total_read_bytes(&self) -> i64 {
        self.read_succeed_bytes()
            .saturating_add(self.read_failed_bytes())
    }

    /// `readFailedRecords + writeFailedRecords`.
    #[must_use]
    pub fn total_error_records(&self) -> i64 {
        self.read_failed_records()
            .saturating_add(self.write_failed_records())
    }

    /// `readFailedBytes + writeFailedBytes`.
    #[must_use]
    pub fn total_error_bytes(&self) -> i64 {
        self.read_failed_bytes()
            .saturating_add(self.write_failed_bytes())
    }

    /// `writeReceivedRecords - writeFailedRecords`.
    #[must_use]
    pub fn write_succeed_records(&self) -> i64 {
        self.write_received_records()
            .saturating_sub(self.write_failed_records())
    }

    /// `writeReceivedBytes - writeFailedBytes`.
    #[must_use]
    pub fn write_succeed_bytes(&self) -> i64 {
        self.write_received_bytes()
            .saturating_sub(self.write_failed_bytes())
    }

    // -----------------------------------------------------------------------
    // Algebraic TaskState Transitions
    // -----------------------------------------------------------------------

    /// Returns a snapshot of the current [`TaskState`].
    #[must_use]
    pub fn task_state(&self) -> TaskState {
        self.task_state
            .lock()
            .map_or_else(|e| e.into_inner().clone(), |g| g.clone())
    }

    /// Returns the current [`State`] (`Running`, `Failed`, or `Succeeded`).
    #[must_use]
    pub fn state(&self) -> State {
        self.task_state().status()
    }

    /// Returns the first recorded failure cause, if any.
    #[must_use]
    pub fn throwable(&self) -> Option<AddaxException> {
        self.task_state().failure().cloned()
    }

    /// Returns `true` if the state is terminal (`Succeeded` or `Failed`).
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.task_state().is_finished()
    }

    /// Increments `stage` by 1 and transitions to [`State::Succeeded`] unless already [`State::Failed`].
    pub fn mark_success(&self) {
        self.stage.fetch_add(1, Ordering::AcqRel);
        let mut guard = self
            .task_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = guard.succeeded();
    }

    /// Transitions to [`State::Failed`], preserving the first recorded failure cause.
    pub fn mark_failure(&self, cause: Option<AddaxException>) {
        let mut guard = self
            .task_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = guard.failed(cause);
    }

    /// Records a failure cause without changing [`State`] or `changed_at`.
    pub fn record_failure(&self, cause: Option<AddaxException>) {
        let mut guard = self
            .task_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = guard.record_failure(cause);
    }

    // -----------------------------------------------------------------------
    // Custom Plugin Messages
    // -----------------------------------------------------------------------

    /// Appends a custom task message under `key`.
    pub fn add_message(&self, key: &str, value: String) {
        let mut guard = self
            .messages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.entry(key.to_owned()).or_default().push(value);
    }

    /// Returns a cloned snapshot of all collected plugin messages.
    #[must_use]
    pub fn messages(&self) -> HashMap<String, Vec<String>> {
        self.messages
            .lock()
            .map_or_else(|e| e.into_inner().clone(), |g| g.clone())
    }

    /// Returns all collected messages for a specific `key`.
    #[must_use]
    pub fn message(&self, key: &str) -> Vec<String> {
        self.messages
            .lock()
            .map_or_else(
                |e| e.into_inner().get(key).cloned(),
                |g| g.get(key).cloned(),
            )
            .unwrap_or_default()
    }

    // -----------------------------------------------------------------------
    // Aggregation & Delta Report Builder
    // -----------------------------------------------------------------------

    /// Merges counters, algebraic [`TaskState`], and messages from `other` into `self`.
    pub fn merge_from(&self, other: &Self) {
        self.stage
            .fetch_add(other.stage.load(Ordering::Acquire), Ordering::AcqRel);
        self.read_succeed_records.fetch_add(
            other.read_succeed_records.load(Ordering::Acquire),
            Ordering::AcqRel,
        );
        self.read_succeed_bytes.fetch_add(
            other.read_succeed_bytes.load(Ordering::Acquire),
            Ordering::AcqRel,
        );
        self.read_failed_records.fetch_add(
            other.read_failed_records.load(Ordering::Acquire),
            Ordering::AcqRel,
        );
        self.read_failed_bytes.fetch_add(
            other.read_failed_bytes.load(Ordering::Acquire),
            Ordering::AcqRel,
        );
        self.write_received_records.fetch_add(
            other.write_received_records.load(Ordering::Acquire),
            Ordering::AcqRel,
        );
        self.write_received_bytes.fetch_add(
            other.write_received_bytes.load(Ordering::Acquire),
            Ordering::AcqRel,
        );
        self.write_failed_records.fetch_add(
            other.write_failed_records.load(Ordering::Acquire),
            Ordering::AcqRel,
        );
        self.write_failed_bytes.fetch_add(
            other.write_failed_bytes.load(Ordering::Acquire),
            Ordering::AcqRel,
        );
        self.wait_reader_time.fetch_add(
            other.wait_reader_time.load(Ordering::Acquire),
            Ordering::AcqRel,
        );
        self.wait_writer_time.fetch_add(
            other.wait_writer_time.load(Ordering::Acquire),
            Ordering::AcqRel,
        );
        self.transformer_succeed_records.fetch_add(
            other.transformer_succeed_records.load(Ordering::Acquire),
            Ordering::AcqRel,
        );
        self.transformer_failed_records.fetch_add(
            other.transformer_failed_records.load(Ordering::Acquire),
            Ordering::AcqRel,
        );
        self.transformer_filter_records.fetch_add(
            other.transformer_filter_records.load(Ordering::Acquire),
            Ordering::AcqRel,
        );
        self.transformer_used_time.fetch_add(
            other.transformer_used_time.load(Ordering::Acquire),
            Ordering::AcqRel,
        );

        let other_state = other.task_state();
        {
            let mut guard = self
                .task_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *guard = guard.merge(Some(&other_state));
        }

        let other_msgs = other.messages();
        if !other_msgs.is_empty() {
            let mut guard = self
                .messages
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (k, vals) in other_msgs {
                guard.entry(k).or_default().extend(vals);
            }
        }
    }

    /// Computes a report [`Communication`] snapshot from `now` and `old` over `total_stage`,
    /// mirroring `CommunicationTool.getReportCommunication(now, old, totalStage)`.
    #[must_use]
    pub fn build_report_communication(now: &Self, old: &Self, total_stage: usize) -> Self {
        let report = now.clone();
        let diff_ms = now.timestamp().saturating_sub(old.timestamp());
        let time_interval_sec = if diff_ms <= 1000 { 1 } else { diff_ms / 1000 };

        let byte_diff = now
            .total_read_bytes()
            .saturating_sub(old.total_read_bytes())
            .max(0);
        let record_diff = now
            .total_read_records()
            .saturating_sub(old.total_read_records())
            .max(0);

        report.set_byte_speed(byte_diff / time_interval_sec);
        report.set_record_speed(record_diff / time_interval_sec);

        let pct = if total_stage == 0 {
            0.0
        } else {
            (now.stage() as f64) / (total_stage as f64)
        };
        report.set_percentage(pct);
        report
    }
}
