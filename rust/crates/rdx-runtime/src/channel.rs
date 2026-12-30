//! Dual-bounded (record count + memory bytes) in-memory transport channel with windowed
//! byte/record rate-limiting and cooperative interrupt shutdown, mirroring
//! `com.wgzhao.addax.core.transport.channel.Channel` and `MemoryChannel`.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use rdx_config::Configuration;
use rdx_core_types::core_constant::{
    CORE_TRANSPORT_CHANNEL_CAPACITY, CORE_TRANSPORT_CHANNEL_CAPACITY_BYTE,
    CORE_TRANSPORT_CHANNEL_FLOW_CONTROL_INTERVAL, CORE_TRANSPORT_CHANNEL_SPEED_BYTE,
    CORE_TRANSPORT_CHANNEL_SPEED_RECORD, CORE_TRANSPORT_EXCHANGER_BUFFER_SIZE,
};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{DefaultRecord, RecordItem, TerminateRecord};

use crate::communication::{Communication, current_time_millis};
use crate::{RuntimeResult, from_config_error};

/// Default channel record capacity (`conf/core.json`: `512`).
pub const DEFAULT_CHANNEL_CAPACITY: usize = 512;
/// Default channel byte capacity (`conf/core.json`: `67_108_864` = 64 MiB).
pub const DEFAULT_CHANNEL_BYTE_CAPACITY: usize = 67_108_864;
/// Default channel flow-control evaluation interval (`conf/core.json`: `20` ms).
pub const DEFAULT_FLOW_CONTROL_INTERVAL_MS: u64 = 20;
/// Default exchanger batch buffer size (`BufferedRecordExchanger.java`: `32`).
pub const DEFAULT_BUFFER_SIZE: usize = 32;

/// Configuration parameters for [`MemoryChannel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChannelConfig {
    /// Maximum buffered records (`core.transport.channel.capacity`, default `512`).
    pub capacity: usize,
    /// Maximum buffered memory bytes (`core.transport.channel.byteCapacity`, default `67_108_864`).
    pub byte_capacity: usize,
    /// Maximum records drained per `pull_all` (`core.transport.exchanger.bufferSize`, default `32`).
    pub buffer_size: usize,
    /// Per-channel byte speed limit in B/s (`<= 0` disables throttling, default `-1`).
    pub byte_speed: i64,
    /// Per-channel record speed limit in rec/s (`<= 0` disables throttling, default `-1`).
    pub record_speed: i64,
    /// Flow-control measurement window in milliseconds (default `20`).
    pub flow_control_interval_ms: u64,
}

impl Default for ChannelConfig {
    fn default() -> Self {
        Self {
            capacity: DEFAULT_CHANNEL_CAPACITY,
            byte_capacity: DEFAULT_CHANNEL_BYTE_CAPACITY,
            buffer_size: DEFAULT_BUFFER_SIZE,
            byte_speed: -1,
            record_speed: -1,
            flow_control_interval_ms: DEFAULT_FLOW_CONTROL_INTERVAL_MS,
        }
    }
}

impl ChannelConfig {
    /// Parses [`ChannelConfig`] from a merged Addax [`Configuration`].
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConfigError`] or [`ErrorCode::IllegalValue`] if numeric parameters
    /// are malformed or non-positive where positive values are required.
    pub fn from_config(config: &Configuration) -> RuntimeResult<Self> {
        let raw_capacity = config
            .get_int_or(
                CORE_TRANSPORT_CHANNEL_CAPACITY,
                i32::try_from(DEFAULT_CHANNEL_CAPACITY).unwrap_or(512),
            )
            .map_err(from_config_error)?;
        if raw_capacity <= 0 {
            return Err(AddaxException::illegal_config_value(
                CORE_TRANSPORT_CHANNEL_CAPACITY,
                raw_capacity,
            ));
        }

        let raw_byte_capacity = config
            .get_long_or(
                CORE_TRANSPORT_CHANNEL_CAPACITY_BYTE,
                i64::try_from(DEFAULT_CHANNEL_BYTE_CAPACITY).unwrap_or(67_108_864),
            )
            .map_err(from_config_error)?;
        if raw_byte_capacity <= 0 {
            return Err(AddaxException::illegal_config_value(
                CORE_TRANSPORT_CHANNEL_CAPACITY_BYTE,
                raw_byte_capacity,
            ));
        }

        let raw_buffer_size = config
            .get_int_or(
                CORE_TRANSPORT_EXCHANGER_BUFFER_SIZE,
                i32::try_from(DEFAULT_BUFFER_SIZE).unwrap_or(32),
            )
            .map_err(from_config_error)?;
        let buffer_size = usize::try_from(raw_buffer_size)
            .unwrap_or(DEFAULT_BUFFER_SIZE)
            .max(1);

        let byte_speed = config
            .get_long_or(CORE_TRANSPORT_CHANNEL_SPEED_BYTE, -1)
            .map_err(from_config_error)?;
        let record_speed = config
            .get_long_or(CORE_TRANSPORT_CHANNEL_SPEED_RECORD, -1)
            .map_err(from_config_error)?;

        let raw_flow_interval = config
            .get_long_or(
                CORE_TRANSPORT_CHANNEL_FLOW_CONTROL_INTERVAL,
                i64::try_from(DEFAULT_FLOW_CONTROL_INTERVAL_MS).unwrap_or(20),
            )
            .map_err(from_config_error)?;
        let flow_control_interval_ms = u64::try_from(raw_flow_interval)
            .unwrap_or(DEFAULT_FLOW_CONTROL_INTERVAL_MS)
            .max(1);

        Ok(Self {
            capacity: usize::try_from(raw_capacity).unwrap_or(DEFAULT_CHANNEL_CAPACITY),
            byte_capacity: usize::try_from(raw_byte_capacity)
                .unwrap_or(DEFAULT_CHANNEL_BYTE_CAPACITY),
            buffer_size,
            byte_speed,
            record_speed,
            flow_control_interval_ms,
        })
    }
}

#[derive(Debug)]
struct ChannelState {
    queue: VecDeque<RecordItem>,
    memory_bytes: usize,
    closed: bool,
    interrupted: bool,
}

#[derive(Debug)]
struct FlowControlState {
    last_timestamp_ms: i64,
    last_read_bytes: i64,
    last_read_failed_bytes: i64,
    last_read_records: i64,
    last_read_failed_records: i64,
}

/// Thread-safe dual-bounded transport channel connecting one Reader task and one Writer task.
#[derive(Debug)]
pub struct MemoryChannel {
    config: ChannelConfig,
    state: Mutex<ChannelState>,
    not_full: Condvar,
    not_empty: Condvar,
    flow: Mutex<FlowControlState>,
    communication: Arc<Communication>,
}

impl MemoryChannel {
    /// Creates a new [`MemoryChannel`] bound to `communication`.
    #[must_use]
    pub fn new(config: ChannelConfig, communication: Arc<Communication>) -> Self {
        let cap = config.capacity.max(1);
        let byte_cap = config.byte_capacity.max(1);
        let buf_sz = config.buffer_size.max(1);
        let normalized = ChannelConfig {
            capacity: cap,
            byte_capacity: byte_cap,
            buffer_size: buf_sz,
            ..config
        };
        Self {
            config: normalized,
            state: Mutex::new(ChannelState {
                queue: VecDeque::with_capacity(cap.min(1024)),
                memory_bytes: 0,
                closed: false,
                interrupted: false,
            }),
            not_full: Condvar::new(),
            not_empty: Condvar::new(),
            flow: Mutex::new(FlowControlState {
                last_timestamp_ms: current_time_millis(),
                last_read_bytes: 0,
                last_read_failed_bytes: 0,
                last_read_records: 0,
                last_read_failed_records: 0,
            }),
            communication,
        }
    }

    /// Returns the channel configuration.
    #[must_use]
    pub const fn config(&self) -> ChannelConfig {
        self.config
    }

    /// Returns a reference to the shared task [`Communication`].
    #[must_use]
    pub const fn communication(&self) -> &Arc<Communication> {
        &self.communication
    }

    /// Returns the current number of queued items.
    #[must_use]
    pub fn len(&self) -> usize {
        self.state
            .lock()
            .map_or_else(|e| e.into_inner().queue.len(), |g| g.queue.len())
    }

    /// Returns `true` if the channel queue is currently empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the current estimated memory bytes buffered in the channel.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        self.state
            .lock()
            .map_or_else(|e| e.into_inner().memory_bytes, |g| g.memory_bytes)
    }

    /// Returns `true` if [`Self::interrupt`] or [`Self::close`] has been called.
    #[must_use]
    pub fn is_interrupted(&self) -> bool {
        self.state.lock().map_or_else(
            |e| {
                let g = e.into_inner();
                g.interrupted || g.closed
            },
            |g| g.interrupted || g.closed,
        )
    }

    /// Clears all buffered records without marking the channel interrupted, waking any blocked
    /// producers (mirroring `MemoryChannel.clear`).
    pub fn clear(&self) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.queue.clear();
        guard.memory_bytes = 0;
        self.not_full.notify_all();
    }

    /// Closes the channel gracefully and wakes all waiting threads.
    pub fn close(&self) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.closed = true;
        self.not_full.notify_all();
        self.not_empty.notify_all();
    }

    /// Interrupts the channel, clears all queued records, and immediately wakes all blocked
    /// reader and writer threads so they exit with [`ErrorCode::ShutDownTask`].
    pub fn interrupt(&self) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.interrupted = true;
        guard.closed = true;
        guard.queue.clear();
        guard.memory_bytes = 0;
        self.not_full.notify_all();
        self.not_empty.notify_all();
    }

    /// Pushes a single data record into the channel.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::OverLimitError`] or [`ErrorCode::ShutDownTask`].
    pub fn push(&self, record: DefaultRecord) -> RuntimeResult<()> {
        self.push_all(vec![record])
    }

    /// Pushes a batch of data records into the channel record-by-record (preventing deadlocks
    /// when a batch exceeds `capacity` or `byte_capacity`), updates reader throughput counters,
    /// and enforces windowed byte/record rate-limiting.
    ///
    /// # Errors
    ///
    /// - [`ErrorCode::OverLimitError`] if any single record's `memory_size()` exceeds `byte_capacity`.
    /// - [`ErrorCode::ShutDownTask`] if the channel is interrupted or closed while pushing.
    pub fn push_all(&self, records: Vec<DefaultRecord>) -> RuntimeResult<()> {
        if records.is_empty() {
            return Ok(());
        }

        // Defense-in-depth oversize guard before acquiring capacity lock.
        let mut total_payload_bytes: i64 = 0;
        for rec in &records {
            if rec.memory_size() > self.config.byte_capacity {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::OverLimitError,
                    format!(
                        "A single record requires {} bytes, which exceeds the transport channel byte capacity of {}. Raise core.transport.channel.byteCapacity to accept records of this size.",
                        rec.memory_size(),
                        self.config.byte_capacity
                    ),
                ));
            }
            total_payload_bytes =
                total_payload_bytes.saturating_add(i64::try_from(rec.byte_size()).unwrap_or(0));
        }

        let record_count = i64::try_from(records.len()).unwrap_or(0);
        let start = Instant::now();

        {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);

            for rec in records {
                let mem_bytes = rec.memory_size();
                while (guard.queue.len() >= self.config.capacity
                    || guard.memory_bytes.saturating_add(mem_bytes) > self.config.byte_capacity)
                    && !guard.interrupted
                    && !guard.closed
                {
                    let (next_guard, _) = self
                        .not_full
                        .wait_timeout(guard, Duration::from_millis(200))
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard = next_guard;
                }

                if guard.interrupted || guard.closed {
                    return Err(AddaxException::new(
                        ErrorCode::ShutDownTask,
                        "Channel interrupted during push",
                    ));
                }

                guard.queue.push_back(RecordItem::Data(rec));
                guard.memory_bytes = guard.memory_bytes.saturating_add(mem_bytes);
                self.not_empty.notify_all();
            }
        }

        let wait_ns = i64::try_from(start.elapsed().as_nanos()).unwrap_or(i64::MAX);
        self.communication.add_wait_writer_time(wait_ns);
        self.stat_push(record_count, total_payload_bytes)?;
        Ok(())
    }

    /// Pushes the `TerminateRecord` end-of-stream sentinel and immediately wakes any parked writer.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ShutDownTask`] if the channel was interrupted.
    pub fn push_terminate(&self) -> RuntimeResult<()> {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while guard.queue.len() >= self.config.capacity && !guard.interrupted && !guard.closed {
            let (next_guard, _) = self
                .not_full
                .wait_timeout(guard, Duration::from_millis(200))
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard = next_guard;
        }
        if guard.interrupted {
            return Err(AddaxException::new(
                ErrorCode::ShutDownTask,
                "Channel interrupted during push_terminate",
            ));
        }
        guard
            .queue
            .push_back(RecordItem::Terminate(TerminateRecord::get()));
        self.not_empty.notify_all();
        Ok(())
    }

    /// Drains up to `buffer_size` items into `out`, blocking until at least one item arrives or
    /// the channel is interrupted/closed.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ShutDownTask`] if interrupted before any item can be pulled.
    pub fn pull_all(&self, out: &mut Vec<RecordItem>) -> RuntimeResult<()> {
        out.clear();
        let start = Instant::now();

        {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);

            while guard.queue.is_empty() && !guard.interrupted && !guard.closed {
                let (next_guard, _) = self
                    .not_empty
                    .wait_timeout(guard, Duration::from_millis(200))
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard = next_guard;
            }

            if guard.interrupted {
                return Err(AddaxException::new(
                    ErrorCode::ShutDownTask,
                    "Channel interrupted during pull",
                ));
            }

            if guard.queue.is_empty() && guard.closed {
                out.push(RecordItem::Terminate(TerminateRecord::get()));
                return Ok(());
            }

            let take_count = guard.queue.len().min(self.config.buffer_size);
            let mut drained_mem_bytes: usize = 0;
            for _ in 0..take_count {
                if let Some(item) = guard.queue.pop_front() {
                    if let RecordItem::Data(ref r) = item {
                        drained_mem_bytes = drained_mem_bytes.saturating_add(r.memory_size());
                    }
                    out.push(item);
                }
            }
            guard.memory_bytes = guard.memory_bytes.saturating_sub(drained_mem_bytes);
            self.not_full.notify_all();
        }

        let wait_ns = i64::try_from(start.elapsed().as_nanos()).unwrap_or(i64::MAX);
        self.communication.add_wait_reader_time(wait_ns);
        self.stat_pull(out);
        Ok(())
    }

    fn stat_push(&self, record_size: i64, byte_size: i64) -> RuntimeResult<()> {
        self.communication.add_read_succeed_records(record_size);
        self.communication.add_read_succeed_bytes(byte_size);

        let is_byte_limit = self.config.byte_speed > 0;
        let is_record_limit = self.config.record_speed > 0;
        if !is_byte_limit && !is_record_limit {
            return Ok(());
        }

        let now_ms = current_time_millis();
        let sleep_ms = {
            let mut flow = self
                .flow
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let interval = now_ms.saturating_sub(flow.last_timestamp_ms);
            let min_interval = i64::try_from(self.config.flow_control_interval_ms).unwrap_or(20);
            if interval < min_interval || interval <= 0 {
                0
            } else {
                let mut byte_sleep: i64 = 0;
                if is_byte_limit {
                    let delta_bytes = self.communication.total_read_bytes().saturating_sub(
                        flow.last_read_bytes
                            .saturating_add(flow.last_read_failed_bytes),
                    );
                    let current_byte_speed = delta_bytes.saturating_mul(1000) / interval;
                    if current_byte_speed > self.config.byte_speed {
                        byte_sleep = (current_byte_speed.saturating_mul(interval)
                            / self.config.byte_speed)
                            .saturating_sub(interval);
                    }
                }

                let mut record_sleep: i64 = 0;
                if is_record_limit {
                    let delta_records = self.communication.total_read_records().saturating_sub(
                        flow.last_read_records
                            .saturating_add(flow.last_read_failed_records),
                    );
                    let current_record_speed = delta_records.saturating_mul(1000) / interval;
                    if current_record_speed > self.config.record_speed {
                        record_sleep = (current_record_speed.saturating_mul(interval)
                            / self.config.record_speed)
                            .saturating_sub(interval);
                    }
                }

                flow.last_read_bytes = self.communication.read_succeed_bytes();
                flow.last_read_failed_bytes = self.communication.read_failed_bytes();
                flow.last_read_records = self.communication.read_succeed_records();
                flow.last_read_failed_records = self.communication.read_failed_records();
                flow.last_timestamp_ms = now_ms;

                byte_sleep.max(record_sleep).max(0)
            }
        };

        if sleep_ms > 0 {
            let sleep_dur = Duration::from_millis(u64::try_from(sleep_ms).unwrap_or(0));
            let guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !guard.interrupted && !guard.closed {
                let (after_wait, _) = self
                    .not_full
                    .wait_timeout(guard, sleep_dur)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if after_wait.interrupted {
                    return Err(AddaxException::new(
                        ErrorCode::ShutDownTask,
                        "Channel interrupted during flow control sleep",
                    ));
                }
            }
        }

        Ok(())
    }

    fn stat_pull(&self, items: &[RecordItem]) {
        let mut records: i64 = 0;
        let mut bytes: i64 = 0;
        for item in items {
            if let RecordItem::Data(rec) = item {
                records += 1;
                bytes = bytes.saturating_add(i64::try_from(rec.byte_size()).unwrap_or(0));
            }
        }
        if records > 0 {
            self.communication.add_write_received_records(records);
            self.communication.add_write_received_bytes(bytes);
        }
    }
}
