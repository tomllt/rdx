//! Buffered record exchangers (`BufferedRecordExchanger` and
//! `BufferedRecordTransformerExchanger`) mirroring
//! `com.wgzhao.addax.core.transport.exchanger.*`.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{DefaultRecord, PipelineOutcome, RecordItem, TransformerPipeline};

use crate::channel::{DEFAULT_BUFFER_SIZE, MemoryChannel};
use crate::communication::Communication;
use crate::spi::{RecordReceiver, RecordSender, TaskPluginCollector};
use crate::{RuntimeResult, from_element_error};

/// Buffered [`RecordSender`] and [`RecordReceiver`] wrapping a shared [`MemoryChannel`].
///
/// Mirrors `com.wgzhao.addax.core.transport.exchanger.BufferedRecordExchanger`.
pub struct BufferedRecordExchanger {
    channel: Arc<MemoryChannel>,
    collector: Arc<dyn TaskPluginCollector>,
    buffer_size: usize,
    byte_capacity: usize,
    send_buffer: Vec<DefaultRecord>,
    send_memory_bytes: usize,
    recv_buffer: VecDeque<RecordItem>,
    shutdown: AtomicBool,
}

impl BufferedRecordExchanger {
    /// Creates a new [`BufferedRecordExchanger`] around `channel` and `collector`.
    #[must_use]
    pub fn new(channel: Arc<MemoryChannel>, collector: Arc<dyn TaskPluginCollector>) -> Self {
        let cfg = channel.config();
        let buffer_size = cfg.buffer_size.max(1);
        let byte_capacity = cfg.byte_capacity.max(1);
        Self {
            channel,
            collector,
            buffer_size,
            byte_capacity,
            send_buffer: Vec::with_capacity(buffer_size.min(DEFAULT_BUFFER_SIZE * 4)),
            send_memory_bytes: 0,
            recv_buffer: VecDeque::with_capacity(buffer_size.min(DEFAULT_BUFFER_SIZE * 4)),
            shutdown: AtomicBool::new(false),
        }
    }

    /// Returns `true` if `shutdown()` has been called.
    #[must_use]
    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::Acquire)
    }

    fn check_not_shutdown(&self) -> RuntimeResult<()> {
        if self.is_shutdown() {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::ShutDownTask,
                "",
            ));
        }
        Ok(())
    }

    fn validate_record_size(&self, record: &DefaultRecord) -> RuntimeResult<()> {
        if record.memory_size() > self.byte_capacity {
            let msg = format!(
                "A single record requires {} bytes, which exceeds the transport channel byte capacity of {}. Raise core.transport.channel.byteCapacity to accept records of this size.",
                record.memory_size(),
                self.byte_capacity
            );
            let err = AddaxException::new(ErrorCode::OverLimitError, msg);
            // Record dirty row best-effort; preserve the specific oversize error even if
            // errorLimit.record would also trigger.
            let _ = self
                .collector
                .collect_dirty_record_with_msg(Some(record), Some(&err), None);
            return Err(err);
        }
        Ok(())
    }
}

impl RecordSender for BufferedRecordExchanger {
    fn create_record(&self) -> DefaultRecord {
        DefaultRecord::new()
    }

    fn send_to_writer(&mut self, record: DefaultRecord) -> RuntimeResult<()> {
        self.check_not_shutdown()?;
        self.validate_record_size(&record)?;

        let rec_mem = record.memory_size();
        let is_full = self.send_buffer.len() >= self.buffer_size
            || self.send_memory_bytes.saturating_add(rec_mem) > self.byte_capacity;
        if is_full {
            self.flush()?;
        }

        self.send_buffer.push(record);
        self.send_memory_bytes = self.send_memory_bytes.saturating_add(rec_mem);
        Ok(())
    }

    fn flush(&mut self) -> RuntimeResult<()> {
        self.check_not_shutdown()?;
        if !self.send_buffer.is_empty() {
            let batch = std::mem::take(&mut self.send_buffer);
            self.send_memory_bytes = 0;
            self.channel.push_all(batch)?;
        }
        Ok(())
    }

    fn terminate(&mut self) -> RuntimeResult<()> {
        self.check_not_shutdown()?;
        self.flush()?;
        self.channel.push_terminate()
    }

    fn shutdown(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        self.send_buffer.clear();
        self.send_memory_bytes = 0;
        self.recv_buffer.clear();
        self.channel.interrupt();
    }
}

impl RecordReceiver for BufferedRecordExchanger {
    fn get_from_reader(&mut self) -> RuntimeResult<Option<DefaultRecord>> {
        self.check_not_shutdown()?;
        if self.recv_buffer.is_empty() {
            let mut batch = Vec::with_capacity(self.buffer_size);
            self.channel.pull_all(&mut batch)?;
            self.recv_buffer.extend(batch);
        }

        match self.recv_buffer.pop_front() {
            Some(RecordItem::Data(rec)) => Ok(Some(rec)),
            Some(RecordItem::Terminate(_)) | None => Ok(None),
        }
    }

    fn shutdown(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        self.send_buffer.clear();
        self.send_memory_bytes = 0;
        self.recv_buffer.clear();
        self.channel.interrupt();
    }
}

/// Buffered [`RecordSender`] that executes an [`rdx_element::TransformerPipeline`] on every row
/// before buffering and pushing into the [`MemoryChannel`].
///
/// Mirrors `BufferedRecordTransformerExchanger.java` and `TransformerExchanger.java`:
/// - Filtered rows (`PipelineOutcome::Filtered`) increment `TRANSFORMER_FILTER_RECORDS` and are
///   silently dropped (not pushed to channel and not counted as dirty).
/// - Dirty transformer rows (`PipelineOutcome::Dirty`) increment `TRANSFORMER_FAILED_RECORDS` and
///   are routed to `TaskPluginCollector::collect_dirty_record_with_msg` (which increments
///   `READ_FAILED_RECORDS` and enforces `ErrorRecordChecker`).
/// - Fatal bounds errors (`PipelineOutcome::Fatal`) abort the task immediately.
pub struct BufferedRecordTransformerExchanger {
    inner: BufferedRecordExchanger,
    pipeline: TransformerPipeline,
    communication: Arc<Communication>,
    collector: Arc<dyn TaskPluginCollector>,
    used_time_ns: u64,
}

impl BufferedRecordTransformerExchanger {
    /// Creates a new transformer-enabled exchanger.
    #[must_use]
    pub fn new(
        channel: Arc<MemoryChannel>,
        collector: Arc<dyn TaskPluginCollector>,
        pipeline: TransformerPipeline,
    ) -> Self {
        let communication = Arc::clone(channel.communication());
        let inner = BufferedRecordExchanger::new(channel, Arc::clone(&collector));
        Self {
            inner,
            pipeline,
            communication,
            collector,
            used_time_ns: 0,
        }
    }

    fn sync_transformer_stats(&self) {
        let stats = self.pipeline.stats();
        self.communication.set_transformer_succeed_records(
            i64::try_from(stats.succeed_records).unwrap_or(i64::MAX),
        );
        self.communication.set_transformer_failed_records(
            i64::try_from(stats.failed_records).unwrap_or(i64::MAX),
        );
        self.communication.set_transformer_filter_records(
            i64::try_from(stats.filter_records).unwrap_or(i64::MAX),
        );
        self.communication
            .set_transformer_used_time(i64::try_from(self.used_time_ns).unwrap_or(i64::MAX));
    }
}

impl RecordSender for BufferedRecordTransformerExchanger {
    fn create_record(&self) -> DefaultRecord {
        self.inner.create_record()
    }

    fn send_to_writer(&mut self, record: DefaultRecord) -> RuntimeResult<()> {
        self.inner.check_not_shutdown()?;

        let start = Instant::now();
        let outcome = self.pipeline.process(record);
        let elapsed_ns = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.used_time_ns = self.used_time_ns.saturating_add(elapsed_ns);

        match outcome {
            PipelineOutcome::Passed(transformed) => self.inner.send_to_writer(transformed),
            PipelineOutcome::Filtered => Ok(()),
            PipelineOutcome::Dirty {
                record: dirty_rec,
                error_message,
            } => {
                self.sync_transformer_stats();
                self.collector.collect_dirty_record_with_msg(
                    Some(&dirty_rec),
                    None,
                    Some(&error_message),
                )
            }
            PipelineOutcome::Fatal(err) => {
                self.sync_transformer_stats();
                Err(from_element_error(err))
            }
        }
    }

    fn flush(&mut self) -> RuntimeResult<()> {
        self.sync_transformer_stats();
        self.inner.flush()
    }

    fn terminate(&mut self) -> RuntimeResult<()> {
        self.sync_transformer_stats();
        self.inner.terminate()
    }

    fn shutdown(&mut self) {
        self.sync_transformer_stats();
        RecordSender::shutdown(&mut self.inner);
    }
}
