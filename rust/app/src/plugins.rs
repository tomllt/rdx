//! Static plugin registry wiring ALL 74 built-in plugins (100% upstream Addax parity:
//! 38 readers + 36 writers):
//! - Wave 2 (6): `streamreader`, `streamwriter`, `txtfilereader`, `txtfilewriter`,
//!   `jsonfilereader`, `httpreader`
//! - Wave 3 (10): `sqlitereader`, `sqlitewriter`, `mysqlreader`, `mysqlwriter`,
//!   `postgresqlreader`, `postgresqlwriter`, `clickhousereader`, `clickhousewriter`,
//!   `s3reader`, `s3writer`
//! - Wave 4 (6): `redisreader`, `rediswriter`, `elasticsearchreader`,
//!   `elasticsearchwriter`, `ftpreader`, `ftpwriter`
//! - Wave 5 (7): `excelreader`, `excelwriter`, `dorisreader`, `doriswriter`,
//!   `starrockswriter`, `databendreader`, `databendwriter`
//! - Wave 6 (9): `influxdb2reader`, `influxdb2writer`, `tdenginereader`,
//!   `tdenginewriter`, `dbfreader`, `dbfwriter`, `kafkareader`, `kafkawriter`,
//!   `greenplumwriter`
//! - Wave 7 (8): `mongodbreader`, `mongodbwriter`, `cassandrareader`,
//!   `cassandrawriter`, `bigqueryreader`, `bigquerywriter`, `rdbmsreader`,
//!   `rdbmswriter`
//! - Wave 8 (14): `sqlserverreader`, `sqlserverwriter`, `sybasereader`, `sybasewriter`,
//!   `oraclereader`, `oraclewriter`, `hanareader`, `hanawriter`, `accessreader`,
//!   `accesswriter`, `iotdbreader`, `iotdbwriter`, `duckdbreader`, `duckdbwriter`
//! - Wave 9 (8): `hdfsreader`, `hdfswriter`, `hivereader`, `hbase20xreader`,
//!   `hbase20xsqlreader`, `hbase20xsqlwriter`, `kudureader`, `kuduwriter`
//! - Wave 10 (6): `deltalakereader`, `deltalakewriter`, `icebergreader`,
//!   `icebergwriter`, `paimonreader`, `paimonwriter`

use std::sync::Arc;

use rdx_bigquery::{BigQueryReaderJob, BigQueryReaderTask, BigQueryWriterJob, BigQueryWriterTask};
use rdx_cassandra::{
    CassandraReaderJob, CassandraReaderTask, CassandraWriterJob, CassandraWriterTask,
};
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_dbf::{DbfReaderJob, DbfReaderTask, DbfWriterJob, DbfWriterTask};
use rdx_deltalake::{
    DeltaLakeReaderJob, DeltaLakeReaderTask, DeltaLakeWriterJob, DeltaLakeWriterTask,
};
use rdx_duckdb::{DuckDbReaderJob, DuckDbReaderTask, DuckDbWriterJob, DuckDbWriterTask};
use rdx_elasticsearch::{EsReaderJob, EsReaderTask, EsWriterJob, EsWriterTask};
use rdx_element::DefaultRecord;
use rdx_excel::{ExcelReaderJob, ExcelReaderTask, ExcelWriterJob, ExcelWriterTask};
use rdx_ftp::{FtpReaderJob, FtpReaderTask, FtpWriterJob, FtpWriterTask};
use rdx_hbase::{
    Hbase20xReaderJob, Hbase20xReaderTask, Hbase20xSqlReaderJob, Hbase20xSqlReaderTask,
    Hbase20xSqlWriterJob, Hbase20xSqlWriterTask,
};
use rdx_hdfs::{
    HdfsReaderJob, HdfsReaderTask, HdfsWriterJob, HdfsWriterTask, HiveReaderJob, HiveReaderTask,
};
use rdx_iceberg::{IcebergReaderJob, IcebergReaderTask, IcebergWriterJob, IcebergWriterTask};
use rdx_iotdb::{IotdbReaderJob, IotdbReaderTask, IotdbWriterJob, IotdbWriterTask};
use rdx_kafka::{KafkaReaderJob, KafkaReaderTask, KafkaWriterJob, KafkaWriterTask};
use rdx_kudu::{KuduReaderJob, KuduReaderTask, KuduWriterJob, KuduWriterTask};
use rdx_mongodb::{MongoReaderJob, MongoReaderTask, MongoWriterJob, MongoWriterTask};
use rdx_olap_http::{
    DatabendReaderJob, DatabendReaderTask, DatabendWriterJob, DatabendWriterTask, DorisWriterJob,
    DorisWriterTask, StarRocksWriterJob, StarRocksWriterTask,
};
use rdx_paimon::{PaimonReaderJob, PaimonReaderTask, PaimonWriterJob, PaimonWriterTask};
use rdx_plugins_core::{
    HttpReaderJob, HttpReaderTask, StreamReaderJob, StreamReaderTask, StreamWriterJob,
    StreamWriterTask,
};
use rdx_rdbms::{
    RdbmsLogger, SqliteReaderJob, SqliteReaderTask, SqliteWriterJob, SqliteWriterTask,
};
use rdx_rdbms_drivers::{
    ClickHouseReaderJob, ClickHouseReaderTask, ClickHouseWriterJob, ClickHouseWriterTask,
    DriverLogger, MysqlReaderJob, MysqlReaderTask, MysqlWriterJob, MysqlWriterTask,
    PostgresqlReaderJob, PostgresqlReaderTask, PostgresqlWriterJob, PostgresqlWriterTask,
};
use rdx_rdbms_enterprise::{
    AccessReaderJob, AccessReaderTask, AccessWriterJob, AccessWriterTask, HanaReaderJob,
    HanaReaderTask, HanaWriterJob, HanaWriterTask, OracleReaderJob, OracleReaderTask,
    OracleWriterJob, OracleWriterTask, SqlServerReaderJob, SqlServerReaderTask, SqlServerWriterJob,
    SqlServerWriterTask, SybaseReaderJob, SybaseReaderTask, SybaseWriterJob, SybaseWriterTask,
};
use rdx_redis::{RedisReaderJob, RedisReaderTask, RedisWriterJob, RedisWriterTask};
use rdx_runtime::{
    PluginContext, PluginRegistry, ReaderJob, ReaderTask, RecordReceiver, RecordSender,
    RuntimeLogger, RuntimeResult, TaskPluginCollector, WriterJob, WriterTask, current_thread_name,
};
use rdx_s3::{S3ReaderJob, S3ReaderTask, S3WriterJob, S3WriterTask};
use rdx_storage::{
    JsonFileReaderJob, JsonFileReaderTask, StorageLogger, TxtFileReaderJob, TxtFileReaderTask,
    TxtFileWriterJob, TxtFileWriterTask,
};
use rdx_timeseries::{
    InfluxDb2ReaderJob, InfluxDb2ReaderTask, InfluxDb2WriterJob, InfluxDb2WriterTask,
    TdengineReaderJob, TdengineReaderTask, TdengineWriterJob, TdengineWriterTask,
};

struct RuntimeStorageLogger {
    inner: RuntimeLogger,
}

impl StorageLogger for RuntimeStorageLogger {
    fn info(&self, logger: &str, msg: &str) {
        let thread = current_thread_name();
        self.inner.info(&thread, logger, msg);
    }

    fn warn(&self, logger: &str, msg: &str) {
        let thread = current_thread_name();
        self.inner.warn(&thread, logger, msg);
    }

    fn error(&self, logger: &str, msg: &str) {
        let thread = current_thread_name();
        self.inner.error(&thread, logger, msg);
    }
}

impl RdbmsLogger for RuntimeStorageLogger {
    fn info(&self, logger: &str, msg: &str) {
        let thread = current_thread_name();
        self.inner.info(&thread, logger, msg);
    }

    fn warn(&self, logger: &str, msg: &str) {
        let thread = current_thread_name();
        self.inner.warn(&thread, logger, msg);
    }

    fn error(&self, logger: &str, msg: &str) {
        let thread = current_thread_name();
        self.inner.error(&thread, logger, msg);
    }
}

impl DriverLogger for RuntimeStorageLogger {
    fn info(&self, logger: &str, msg: &str) {
        let thread = current_thread_name();
        self.inner.info(&thread, logger, msg);
    }

    fn warn(&self, logger: &str, msg: &str) {
        let thread = current_thread_name();
        self.inner.warn(&thread, logger, msg);
    }

    fn error(&self, logger: &str, msg: &str) {
        let thread = current_thread_name();
        self.inner.error(&thread, logger, msg);
    }
}

struct SenderAdapter<'a> {
    sender: &'a mut dyn RecordSender,
    collector: &'a dyn TaskPluginCollector,
    first_err: Option<AddaxException>,
}

impl rdx_plugins_core::RecordEmitter for SenderAdapter<'_> {
    fn send(&mut self, record: DefaultRecord) -> Result<(), AddaxException> {
        self.sender.send_to_writer(record)
    }

    fn dirty(&mut self, record: Option<DefaultRecord>, msg: &str) {
        if let Err(err) =
            self.collector
                .collect_dirty_record_with_msg(record.as_ref(), None, Some(msg))
            && self.first_err.is_none()
        {
            self.first_err = Some(err);
        }
    }
}

impl rdx_storage::RecordEmitter for SenderAdapter<'_> {
    fn send(&mut self, record: DefaultRecord) -> Result<(), AddaxException> {
        self.sender.send_to_writer(record)
    }

    fn dirty(&mut self, record: Option<DefaultRecord>, msg: &str) {
        if let Err(err) =
            self.collector
                .collect_dirty_record_with_msg(record.as_ref(), None, Some(msg))
            && self.first_err.is_none()
        {
            self.first_err = Some(err);
        }
    }
}

impl rdx_rdbms::RecordEmitter for SenderAdapter<'_> {
    fn send(&mut self, record: DefaultRecord) -> Result<(), AddaxException> {
        self.sender.send_to_writer(record)
    }

    fn dirty(&mut self, record: Option<DefaultRecord>, msg: &str) {
        if let Err(err) =
            self.collector
                .collect_dirty_record_with_msg(record.as_ref(), None, Some(msg))
            && self.first_err.is_none()
        {
            self.first_err = Some(err);
        }
    }
}

impl rdx_rdbms_drivers::RecordEmitter for SenderAdapter<'_> {
    fn send(&mut self, record: DefaultRecord) -> Result<(), AddaxException> {
        self.sender.send_to_writer(record)
    }

    fn dirty(&mut self, record: Option<DefaultRecord>, msg: &str) {
        if let Err(err) =
            self.collector
                .collect_dirty_record_with_msg(record.as_ref(), None, Some(msg))
            && self.first_err.is_none()
        {
            self.first_err = Some(err);
        }
    }
}

struct ReceiverAdapter<'a> {
    receiver: &'a mut dyn RecordReceiver,
    collector: &'a dyn TaskPluginCollector,
    first_err: Option<AddaxException>,
}

impl rdx_plugins_core::RecordStream for ReceiverAdapter<'_> {
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException> {
        self.receiver.get_from_reader()
    }

    fn dirty(&mut self, record: DefaultRecord, msg: &str) {
        if let Err(err) =
            self.collector
                .collect_dirty_record_with_msg(Some(&record), None, Some(msg))
            && self.first_err.is_none()
        {
            self.first_err = Some(err);
        }
    }
}

impl rdx_storage::RecordStream for ReceiverAdapter<'_> {
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException> {
        self.receiver.get_from_reader()
    }

    fn dirty(&mut self, record: DefaultRecord, msg: &str) {
        if let Err(err) =
            self.collector
                .collect_dirty_record_with_msg(Some(&record), None, Some(msg))
            && self.first_err.is_none()
        {
            self.first_err = Some(err);
        }
    }
}

impl rdx_rdbms::RecordStream for ReceiverAdapter<'_> {
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException> {
        self.receiver.get_from_reader()
    }

    fn dirty(&mut self, record: DefaultRecord, msg: &str) {
        if let Err(err) =
            self.collector
                .collect_dirty_record_with_msg(Some(&record), None, Some(msg))
            && self.first_err.is_none()
        {
            self.first_err = Some(err);
        }
    }
}

impl rdx_rdbms_drivers::RecordStream for ReceiverAdapter<'_> {
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException> {
        self.receiver.get_from_reader()
    }

    fn dirty(&mut self, record: DefaultRecord, msg: &str) {
        if let Err(err) =
            self.collector
                .collect_dirty_record_with_msg(Some(&record), None, Some(msg))
            && self.first_err.is_none()
        {
            self.first_err = Some(err);
        }
    }
}

fn require_collector(
    collector: &Option<Arc<dyn TaskPluginCollector>>,
) -> RuntimeResult<Arc<dyn TaskPluginCollector>> {
    collector.clone().ok_or_else(|| {
        AddaxException::new(ErrorCode::RuntimeError, "Task collector not initialized")
    })
}

// =========================================================================
// streamreader
// =========================================================================

struct StreamReaderJobAdapter {
    inner: Option<StreamReaderJob>,
}

impl ReaderJob for StreamReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = StreamReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "StreamReaderJob not initialized")
        })?;
        job.split(advice_number)
    }
}

struct StreamReaderTaskAdapter {
    inner: Option<StreamReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
}

impl ReaderTask for StreamReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let mut task = StreamReaderTask::new(task_conf.clone());
        task.init()?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "StreamReaderTask not initialized")
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

// =========================================================================
// streamwriter
// =========================================================================

struct StreamWriterJobAdapter {
    inner: Option<StreamWriterJob>,
}

impl WriterJob for StreamWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = StreamWriterJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "StreamWriterJob not initialized")
        })?;
        Ok(job.split(mandatory_number))
    }
}

struct StreamWriterTaskAdapter {
    inner: Option<StreamWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
}

impl WriterTask for StreamWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let mut task = StreamWriterTask::new(task_conf.clone());
        task.init()?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "StreamWriterTask not initialized")
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

// =========================================================================
// httpreader
// =========================================================================

struct HttpReaderJobAdapter {
    inner: Option<HttpReaderJob>,
}

impl ReaderJob for HttpReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = HttpReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "HttpReaderJob not initialized")
        })?;
        Ok(job.split(advice_number))
    }
}

struct HttpReaderTaskAdapter {
    inner: Option<HttpReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
}

impl ReaderTask for HttpReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let mut task = HttpReaderTask::new(task_conf.clone());
        task.init()?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "HttpReaderTask not initialized")
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

// =========================================================================
// txtfilereader
// =========================================================================

struct TxtFileReaderJobAdapter {
    inner: Option<TxtFileReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for TxtFileReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = TxtFileReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "TxtFileReaderJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "TxtFileReaderJob not initialized")
        })?;
        job.split(advice_number)
    }
}

struct TxtFileReaderTaskAdapter {
    inner: Option<TxtFileReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for TxtFileReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = TxtFileReaderTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "TxtFileReaderTask not initialized")
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

// =========================================================================
// txtfilewriter
// =========================================================================

struct TxtFileWriterJobAdapter {
    inner: Option<TxtFileWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for TxtFileWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = TxtFileWriterJob::new(ctx.plugin_job_conf.clone());
        job.init(&self.logger)?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "TxtFileWriterJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "TxtFileWriterJob not initialized")
        })?;
        job.split(mandatory_number, &self.logger)
    }
}

struct TxtFileWriterTaskAdapter {
    inner: Option<TxtFileWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for TxtFileWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = TxtFileWriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "TxtFileWriterTask not initialized")
        })?;
        task.prepare()
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "TxtFileWriterTask not initialized")
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

// =========================================================================
// jsonfilereader
// =========================================================================

struct JsonFileReaderJobAdapter {
    inner: Option<JsonFileReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for JsonFileReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = JsonFileReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "JsonFileReaderJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "JsonFileReaderJob not initialized")
        })?;
        job.split(advice_number)
    }
}

struct JsonFileReaderTaskAdapter {
    inner: Option<JsonFileReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for JsonFileReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = JsonFileReaderTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "JsonFileReaderTask not initialized",
            )
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

/// Builds a static [`PluginRegistry`] containing ALL 74 built-in plugins
/// (38 readers + 36 writers: 100% upstream Addax plugin parity).
#[must_use]
pub fn build_plugin_registry(logger: RuntimeLogger) -> PluginRegistry {
    let mut registry = PluginRegistry::new();

    registry.register_reader(
        "streamreader",
        || Box::new(StreamReaderJobAdapter { inner: None }),
        || {
            Box::new(StreamReaderTaskAdapter {
                inner: None,
                collector: None,
            })
        },
    );
    registry.register_writer(
        "streamwriter",
        || Box::new(StreamWriterJobAdapter { inner: None }),
        || {
            Box::new(StreamWriterTaskAdapter {
                inner: None,
                collector: None,
            })
        },
    );
    registry.register_reader(
        "httpreader",
        || Box::new(HttpReaderJobAdapter { inner: None }),
        || {
            Box::new(HttpReaderTaskAdapter {
                inner: None,
                collector: None,
            })
        },
    );

    let l_trj = logger.clone();
    let l_trt = logger.clone();
    registry.register_reader(
        "txtfilereader",
        move || {
            Box::new(TxtFileReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger {
                    inner: l_trj.clone(),
                },
            })
        },
        move || {
            Box::new(TxtFileReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger {
                    inner: l_trt.clone(),
                },
            })
        },
    );

    let l_twj = logger.clone();
    let l_twt = logger.clone();
    registry.register_writer(
        "txtfilewriter",
        move || {
            Box::new(TxtFileWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger {
                    inner: l_twj.clone(),
                },
            })
        },
        move || {
            Box::new(TxtFileWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger {
                    inner: l_twt.clone(),
                },
            })
        },
    );

    let l_jrj = logger.clone();
    let l_jrt = logger.clone();
    registry.register_reader(
        "jsonfilereader",
        move || {
            Box::new(JsonFileReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger {
                    inner: l_jrj.clone(),
                },
            })
        },
        move || {
            Box::new(JsonFileReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger {
                    inner: l_jrt.clone(),
                },
            })
        },
    );

    // =========================================================================
    // Wave 3: SQLite (rdx-rdbms)
    // =========================================================================
    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "sqlitereader",
        move || {
            Box::new(SqliteReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(SqliteReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "sqlitewriter",
        move || {
            Box::new(SqliteWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(SqliteWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    // =========================================================================
    // Wave 3: MySQL / PostgreSQL / ClickHouse (rdx-rdbms-drivers)
    // =========================================================================
    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "mysqlreader",
        move || {
            Box::new(MysqlReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(MysqlReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "mysqlwriter",
        move || {
            Box::new(MysqlWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(MysqlWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "postgresqlreader",
        move || {
            Box::new(PostgresqlReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(PostgresqlReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "postgresqlwriter",
        move || {
            Box::new(PostgresqlWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(PostgresqlWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "clickhousereader",
        move || {
            Box::new(ClickHouseReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(ClickHouseReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "clickhousewriter",
        move || {
            Box::new(ClickHouseWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(ClickHouseWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    // =========================================================================
    // Wave 3: S3 / MinIO (rdx-s3)
    // =========================================================================
    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "s3reader",
        move || {
            Box::new(S3ReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(S3ReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "s3writer",
        move || {
            Box::new(S3WriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(S3WriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    // =========================================================================
    // Wave 4: Redis (rdx-redis)
    // =========================================================================
    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "redisreader",
        move || {
            Box::new(RedisReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(RedisReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "rediswriter",
        move || {
            Box::new(RedisWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(RedisWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    // =========================================================================
    // Wave 4: Elasticsearch (rdx-elasticsearch)
    // =========================================================================
    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "elasticsearchreader",
        move || {
            Box::new(EsReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(EsReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "elasticsearchwriter",
        move || {
            Box::new(EsWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(EsWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    // =========================================================================
    // Wave 4: FTP (rdx-ftp; SFTP explicitly rejected with ConfigError)
    // =========================================================================
    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "ftpreader",
        move || {
            Box::new(FtpReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(FtpReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "ftpwriter",
        move || {
            Box::new(FtpWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(FtpWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    // =========================================================================
    // Wave 5: Excel (rdx-excel)
    // =========================================================================
    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "excelreader",
        move || {
            Box::new(ExcelReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(ExcelReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "excelwriter",
        move || {
            Box::new(ExcelWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(ExcelWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    // =========================================================================
    // Wave 5: OLAP HTTP (Doris / StarRocks / Databend)
    // =========================================================================
    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "dorisreader",
        move || {
            Box::new(MysqlReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(MysqlReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "doriswriter",
        move || {
            Box::new(DorisWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(DorisWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "starrockswriter",
        move || {
            Box::new(StarRocksWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(StarRocksWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "databendreader",
        move || {
            Box::new(DatabendReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(DatabendReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "databendwriter",
        move || {
            Box::new(DatabendWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(DatabendWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    // =========================================================================
    // Wave 6: Time-series (InfluxDB2 / TDengine), DBF, Kafka, Greenplum
    // =========================================================================
    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "influxdb2reader",
        move || {
            Box::new(InfluxDb2ReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(InfluxDb2ReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "influxdb2writer",
        move || {
            Box::new(InfluxDb2WriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(InfluxDb2WriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "tdenginereader",
        move || {
            Box::new(TdengineReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(TdengineReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "tdenginewriter",
        move || {
            Box::new(TdengineWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(TdengineWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "dbfreader",
        move || {
            Box::new(DbfReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(DbfReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "dbfwriter",
        move || {
            Box::new(DbfWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(DbfWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "kafkareader",
        move || {
            Box::new(KafkaReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(KafkaReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "kafkawriter",
        move || {
            Box::new(KafkaWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(KafkaWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "greenplumwriter",
        move || {
            Box::new(PostgresqlWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(PostgresqlWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    // =========================================================================
    // Wave 7: MongoDB, Cassandra, BigQuery, generic RDBMS JDBC dispatcher
    // =========================================================================
    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "mongodbreader",
        move || {
            Box::new(MongoReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(MongoReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "mongodbwriter",
        move || {
            Box::new(MongoWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(MongoWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "cassandrareader",
        move || {
            Box::new(CassandraReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(CassandraReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "cassandrawriter",
        move || {
            Box::new(CassandraWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(CassandraWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "bigqueryreader",
        move || {
            Box::new(BigQueryReaderJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(BigQueryReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "bigquerywriter",
        move || {
            Box::new(BigQueryWriterJobAdapter {
                inner: None,
                logger: RuntimeStorageLogger { inner: l.clone() },
            })
        },
        move || {
            Box::new(BigQueryWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: RuntimeStorageLogger { inner: lt.clone() },
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_reader(
        "rdbmsreader",
        move || {
            Box::new(RdbmsReaderJobAdapter {
                inner: None,
                logger: l.clone(),
            })
        },
        move || {
            Box::new(RdbmsReaderTaskAdapter {
                inner: None,
                logger: lt.clone(),
            })
        },
    );

    let l = logger.clone();
    let lt = logger.clone();
    registry.register_writer(
        "rdbmswriter",
        move || {
            Box::new(RdbmsWriterJobAdapter {
                inner: None,
                logger: l.clone(),
            })
        },
        move || {
            Box::new(RdbmsWriterTaskAdapter {
                inner: None,
                logger: lt.clone(),
            })
        },
    );

    // =========================================================================
    // Waves 8–10: Remaining 28 plugins (reaching 74/74 = 100% upstream parity)
    // =========================================================================
    macro_rules! reg_std_reader {
        ($name:literal, $job_ad:ident, $task_ad:ident) => {{
            let l = logger.clone();
            let lt = logger.clone();
            registry.register_reader(
                $name,
                move || {
                    Box::new($job_ad {
                        inner: None,
                        logger: RuntimeStorageLogger { inner: l.clone() },
                    })
                },
                move || {
                    Box::new($task_ad {
                        inner: None,
                        collector: None,
                        logger: RuntimeStorageLogger { inner: lt.clone() },
                    })
                },
            );
        }};
    }
    macro_rules! reg_std_writer {
        ($name:literal, $job_ad:ident, $task_ad:ident) => {{
            let l = logger.clone();
            let lt = logger.clone();
            registry.register_writer(
                $name,
                move || {
                    Box::new($job_ad {
                        inner: None,
                        logger: RuntimeStorageLogger { inner: l.clone() },
                    })
                },
                move || {
                    Box::new($task_ad {
                        inner: None,
                        collector: None,
                        logger: RuntimeStorageLogger { inner: lt.clone() },
                    })
                },
            );
        }};
    }

    // Wave 8 (14 plugins)
    reg_std_reader!(
        "sqlserverreader",
        SqlServerReaderJobAdapter,
        SqlServerReaderTaskAdapter
    );
    reg_std_writer!(
        "sqlserverwriter",
        SqlServerWriterJobAdapter,
        SqlServerWriterTaskAdapter
    );
    reg_std_reader!(
        "sybasereader",
        SybaseReaderJobAdapter,
        SybaseReaderTaskAdapter
    );
    reg_std_writer!(
        "sybasewriter",
        SybaseWriterJobAdapter,
        SybaseWriterTaskAdapter
    );
    reg_std_reader!(
        "oraclereader",
        OracleReaderJobAdapter,
        OracleReaderTaskAdapter
    );
    reg_std_writer!(
        "oraclewriter",
        OracleWriterJobAdapter,
        OracleWriterTaskAdapter
    );
    reg_std_reader!("hanareader", HanaReaderJobAdapter, HanaReaderTaskAdapter);
    reg_std_writer!("hanawriter", HanaWriterJobAdapter, HanaWriterTaskAdapter);
    reg_std_reader!(
        "accessreader",
        AccessReaderJobAdapter,
        AccessReaderTaskAdapter
    );
    reg_std_writer!(
        "accesswriter",
        AccessWriterJobAdapter,
        AccessWriterTaskAdapter
    );
    reg_std_reader!("iotdbreader", IotdbReaderJobAdapter, IotdbReaderTaskAdapter);
    reg_std_writer!("iotdbwriter", IotdbWriterJobAdapter, IotdbWriterTaskAdapter);
    reg_std_reader!(
        "duckdbreader",
        DuckDbReaderJobAdapter,
        DuckDbReaderTaskAdapter
    );
    reg_std_writer!(
        "duckdbwriter",
        DuckDbWriterJobAdapter,
        DuckDbWriterTaskAdapter
    );

    // Wave 9 (8 plugins)
    reg_std_reader!("hdfsreader", HdfsReaderJobAdapter, HdfsReaderTaskAdapter);
    reg_std_writer!("hdfswriter", HdfsWriterJobAdapter, HdfsWriterTaskAdapter);
    reg_std_reader!("hivereader", HiveReaderJobAdapter, HiveReaderTaskAdapter);
    reg_std_reader!(
        "hbase20xreader",
        Hbase20xReaderJobAdapter,
        Hbase20xReaderTaskAdapter
    );
    reg_std_reader!(
        "hbase20xsqlreader",
        Hbase20xSqlReaderJobAdapter,
        Hbase20xSqlReaderTaskAdapter
    );
    reg_std_writer!(
        "hbase20xsqlwriter",
        Hbase20xSqlWriterJobAdapter,
        Hbase20xSqlWriterTaskAdapter
    );
    reg_std_reader!("kudureader", KuduReaderJobAdapter, KuduReaderTaskAdapter);
    reg_std_writer!("kuduwriter", KuduWriterJobAdapter, KuduWriterTaskAdapter);

    // Wave 10 (6 plugins)
    reg_std_reader!(
        "deltalakereader",
        DeltaLakeReaderJobAdapter,
        DeltaLakeReaderTaskAdapter
    );
    reg_std_writer!(
        "deltalakewriter",
        DeltaLakeWriterJobAdapter,
        DeltaLakeWriterTaskAdapter
    );
    reg_std_reader!(
        "icebergreader",
        IcebergReaderJobAdapter,
        IcebergReaderTaskAdapter
    );
    reg_std_writer!(
        "icebergwriter",
        IcebergWriterJobAdapter,
        IcebergWriterTaskAdapter
    );
    reg_std_reader!(
        "paimonreader",
        PaimonReaderJobAdapter,
        PaimonReaderTaskAdapter
    );
    reg_std_writer!(
        "paimonwriter",
        PaimonWriterJobAdapter,
        PaimonWriterTaskAdapter
    );

    registry
}

// =========================================================================
// Wave 3 adapters: sqlitereader / sqlitewriter
// =========================================================================

struct SqliteReaderJobAdapter {
    inner: Option<SqliteReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for SqliteReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = SqliteReaderJob::new(ctx.plugin_job_conf.clone());
        job.init(&self.logger)?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "SqliteReaderJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "SqliteReaderJob not initialized")
        })?;
        job.split(advice_number, &self.logger)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "SqliteReaderJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct SqliteReaderTaskAdapter {
    inner: Option<SqliteReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for SqliteReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = SqliteReaderTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "SqliteReaderTask not initialized")
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

struct SqliteWriterJobAdapter {
    inner: Option<SqliteWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for SqliteWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = SqliteWriterJob::new(ctx.plugin_job_conf.clone());
        job.init(&self.logger)?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "SqliteWriterJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "SqliteWriterJob not initialized")
        })?;
        job.split(mandatory_number, &self.logger)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "SqliteWriterJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct SqliteWriterTaskAdapter {
    inner: Option<SqliteWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for SqliteWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = SqliteWriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "SqliteWriterTask not initialized")
        })?;
        task.prepare(&self.logger)
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "SqliteWriterTask not initialized")
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "SqliteWriterTask not initialized")
        })?;
        task.post(&self.logger)
    }
}

// =========================================================================
// Wave 3 adapters: mysqlreader / mysqlwriter
// =========================================================================

struct MysqlReaderJobAdapter {
    inner: Option<MysqlReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for MysqlReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = MysqlReaderJob::new(ctx.plugin_job_conf.clone());
        job.init(&self.logger)?;
        self.inner = Some(job);
        Ok(())
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MysqlReaderJob not initialized")
        })?;
        Ok(job.split(advice_number))
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MysqlReaderJob not initialized")
        })?;
        job.post(&self.logger)
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        if let Some(job) = self.inner.as_mut() {
            job.destroy();
        }
        Ok(())
    }
}

struct MysqlReaderTaskAdapter {
    inner: Option<MysqlReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for MysqlReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let mut task = MysqlReaderTask::new(task_conf.clone());
        task.init(&self.logger)?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MysqlReaderTask not initialized")
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MysqlReaderTask not initialized")
        })?;
        task.post(&self.logger)
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        if let Some(task) = self.inner.as_mut() {
            task.destroy();
        }
        Ok(())
    }
}

struct MysqlWriterJobAdapter {
    inner: Option<MysqlWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for MysqlWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = MysqlWriterJob::new(ctx.plugin_job_conf.clone());
        job.init(&self.logger)?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MysqlWriterJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MysqlWriterJob not initialized")
        })?;
        Ok(job.split(mandatory_number))
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MysqlWriterJob not initialized")
        })?;
        job.post(&self.logger)
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        if let Some(job) = self.inner.as_mut() {
            job.destroy();
        }
        Ok(())
    }
}

struct MysqlWriterTaskAdapter {
    inner: Option<MysqlWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for MysqlWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let mut task = MysqlWriterTask::new(task_conf.clone());
        task.init(&self.logger)?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MysqlWriterTask not initialized")
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MysqlWriterTask not initialized")
        })?;
        task.post(&self.logger)
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        if let Some(task) = self.inner.as_mut() {
            task.destroy();
        }
        Ok(())
    }

    fn support_fail_over(&self) -> bool {
        self.inner
            .as_ref()
            .is_some_and(MysqlWriterTask::support_fail_over)
    }
}

// =========================================================================
// Wave 3 adapters: postgresqlreader / postgresqlwriter
// =========================================================================

struct PostgresqlReaderJobAdapter {
    inner: Option<PostgresqlReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for PostgresqlReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = PostgresqlReaderJob::new(ctx.plugin_job_conf.clone());
        job.init(&self.logger)?;
        self.inner = Some(job);
        Ok(())
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "PostgresqlReaderJob not initialized",
            )
        })?;
        Ok(job.split(advice_number))
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "PostgresqlReaderJob not initialized",
            )
        })?;
        job.post(&self.logger)
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        if let Some(job) = self.inner.as_mut() {
            job.destroy();
        }
        Ok(())
    }
}

struct PostgresqlReaderTaskAdapter {
    inner: Option<PostgresqlReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for PostgresqlReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let mut task = PostgresqlReaderTask::new(task_conf.clone());
        task.init(&self.logger)?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "PostgresqlReaderTask not initialized",
            )
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "PostgresqlReaderTask not initialized",
            )
        })?;
        task.post(&self.logger)
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        if let Some(task) = self.inner.as_mut() {
            task.destroy();
        }
        Ok(())
    }
}

struct PostgresqlWriterJobAdapter {
    inner: Option<PostgresqlWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for PostgresqlWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = PostgresqlWriterJob::new(ctx.plugin_job_conf.clone());
        job.init(&self.logger)?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "PostgresqlWriterJob not initialized",
            )
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "PostgresqlWriterJob not initialized",
            )
        })?;
        Ok(job.split(mandatory_number))
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "PostgresqlWriterJob not initialized",
            )
        })?;
        job.post(&self.logger)
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        if let Some(job) = self.inner.as_mut() {
            job.destroy();
        }
        Ok(())
    }
}

struct PostgresqlWriterTaskAdapter {
    inner: Option<PostgresqlWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for PostgresqlWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let mut task = PostgresqlWriterTask::new(task_conf.clone());
        task.init(&self.logger)?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "PostgresqlWriterTask not initialized",
            )
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "PostgresqlWriterTask not initialized",
            )
        })?;
        task.post(&self.logger)
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        if let Some(task) = self.inner.as_mut() {
            task.destroy();
        }
        Ok(())
    }
}

// =========================================================================
// Wave 3 adapters: clickhousereader / clickhousewriter
// =========================================================================

struct ClickHouseReaderJobAdapter {
    inner: Option<ClickHouseReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for ClickHouseReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = ClickHouseReaderJob::new(ctx.plugin_job_conf.clone());
        job.init(&self.logger)?;
        self.inner = Some(job);
        Ok(())
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "ClickHouseReaderJob not initialized",
            )
        })?;
        Ok(job.split(advice_number))
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "ClickHouseReaderJob not initialized",
            )
        })?;
        job.post(&self.logger)
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        if let Some(job) = self.inner.as_mut() {
            job.destroy();
        }
        Ok(())
    }
}

struct ClickHouseReaderTaskAdapter {
    inner: Option<ClickHouseReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for ClickHouseReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let mut task = ClickHouseReaderTask::new(task_conf.clone());
        task.init(&self.logger)?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "ClickHouseReaderTask not initialized",
            )
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "ClickHouseReaderTask not initialized",
            )
        })?;
        task.post(&self.logger)
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        if let Some(task) = self.inner.as_mut() {
            task.destroy();
        }
        Ok(())
    }
}

struct ClickHouseWriterJobAdapter {
    inner: Option<ClickHouseWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for ClickHouseWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = ClickHouseWriterJob::new(ctx.plugin_job_conf.clone());
        job.init(&self.logger)?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "ClickHouseWriterJob not initialized",
            )
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "ClickHouseWriterJob not initialized",
            )
        })?;
        Ok(job.split(mandatory_number))
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "ClickHouseWriterJob not initialized",
            )
        })?;
        job.post(&self.logger)
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        if let Some(job) = self.inner.as_mut() {
            job.destroy();
        }
        Ok(())
    }
}

struct ClickHouseWriterTaskAdapter {
    inner: Option<ClickHouseWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for ClickHouseWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let mut task = ClickHouseWriterTask::new(task_conf.clone());
        task.init(&self.logger)?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "ClickHouseWriterTask not initialized",
            )
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "ClickHouseWriterTask not initialized",
            )
        })?;
        task.post(&self.logger)
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        if let Some(task) = self.inner.as_mut() {
            task.destroy();
        }
        Ok(())
    }
}

// =========================================================================
// Wave 3 adapters: s3reader / s3writer
// =========================================================================

struct S3ReaderJobAdapter {
    inner: Option<S3ReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for S3ReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = S3ReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "S3ReaderJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "S3ReaderJob not initialized")
        })?;
        job.split(advice_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "S3ReaderJob not initialized")
        })?;
        job.post()
    }
}

struct S3ReaderTaskAdapter {
    inner: Option<S3ReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for S3ReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = S3ReaderTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "S3ReaderTask not initialized")
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

struct S3WriterJobAdapter {
    inner: Option<S3WriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for S3WriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = S3WriterJob::new(ctx.plugin_job_conf.clone());
        job.init(&self.logger)?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "S3WriterJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "S3WriterJob not initialized")
        })?;
        job.split(mandatory_number, &self.logger)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "S3WriterJob not initialized")
        })?;
        job.post()
    }
}

struct S3WriterTaskAdapter {
    inner: Option<S3WriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for S3WriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = S3WriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "S3WriterTask not initialized")
        })?;
        task.prepare()
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "S3WriterTask not initialized")
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

// =========================================================================
// Wave 4 adapters: redisreader / rediswriter
// =========================================================================

struct RedisReaderJobAdapter {
    inner: Option<RedisReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for RedisReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = RedisReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RedisReaderJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RedisReaderJob not initialized")
        })?;
        job.split(advice_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RedisReaderJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct RedisReaderTaskAdapter {
    inner: Option<RedisReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for RedisReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = RedisReaderTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RedisReaderTask not initialized")
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

struct RedisWriterJobAdapter {
    inner: Option<RedisWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for RedisWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = RedisWriterJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RedisWriterJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RedisWriterJob not initialized")
        })?;
        job.split(mandatory_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RedisWriterJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct RedisWriterTaskAdapter {
    inner: Option<RedisWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for RedisWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = RedisWriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RedisWriterTask not initialized")
        })?;
        task.prepare()
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RedisWriterTask not initialized")
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RedisWriterTask not initialized")
        })?;
        task.post()
    }
}

// =========================================================================
// Wave 4 adapters: elasticsearchreader / elasticsearchwriter
// =========================================================================

struct EsReaderJobAdapter {
    inner: Option<EsReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for EsReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = EsReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "EsReaderJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "EsReaderJob not initialized")
        })?;
        job.split(advice_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "EsReaderJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct EsReaderTaskAdapter {
    inner: Option<EsReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for EsReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = EsReaderTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "EsReaderTask not initialized")
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

struct EsWriterJobAdapter {
    inner: Option<EsWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for EsWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = EsWriterJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "EsWriterJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "EsWriterJob not initialized")
        })?;
        job.split(mandatory_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "EsWriterJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct EsWriterTaskAdapter {
    inner: Option<EsWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for EsWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = EsWriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "EsWriterTask not initialized")
        })?;
        task.prepare()
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "EsWriterTask not initialized")
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "EsWriterTask not initialized")
        })?;
        task.post()
    }
}

// =========================================================================
// Wave 4 adapters: ftpreader / ftpwriter
// =========================================================================

struct FtpReaderJobAdapter {
    inner: Option<FtpReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for FtpReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = FtpReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "FtpReaderJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "FtpReaderJob not initialized")
        })?;
        job.split(advice_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "FtpReaderJob not initialized")
        })?;
        job.post()
    }
}

struct FtpReaderTaskAdapter {
    inner: Option<FtpReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for FtpReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = FtpReaderTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "FtpReaderTask not initialized")
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

struct FtpWriterJobAdapter {
    inner: Option<FtpWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for FtpWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = FtpWriterJob::new(ctx.plugin_job_conf.clone());
        job.init(&self.logger)?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "FtpWriterJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "FtpWriterJob not initialized")
        })?;
        job.split(mandatory_number, &self.logger)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "FtpWriterJob not initialized")
        })?;
        job.post()
    }
}

struct FtpWriterTaskAdapter {
    inner: Option<FtpWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for FtpWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = FtpWriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "FtpWriterTask not initialized")
        })?;
        task.prepare()
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "FtpWriterTask not initialized")
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "FtpWriterTask not initialized")
        })?;
        task.post()
    }
}

// =========================================================================
// Wave 5 adapters: excelreader / excelwriter
// =========================================================================

struct ExcelReaderJobAdapter {
    inner: Option<ExcelReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for ExcelReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = ExcelReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "ExcelReaderJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "ExcelReaderJob not initialized")
        })?;
        job.split(advice_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "ExcelReaderJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct ExcelReaderTaskAdapter {
    inner: Option<ExcelReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for ExcelReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = ExcelReaderTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "ExcelReaderTask not initialized")
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

struct ExcelWriterJobAdapter {
    inner: Option<ExcelWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for ExcelWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = ExcelWriterJob::new(ctx.plugin_job_conf.clone());
        job.init(&self.logger)?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "ExcelWriterJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "ExcelWriterJob not initialized")
        })?;
        job.split(mandatory_number, &self.logger)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "ExcelWriterJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct ExcelWriterTaskAdapter {
    inner: Option<ExcelWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for ExcelWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = ExcelWriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "ExcelWriterTask not initialized")
        })?;
        task.prepare()
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "ExcelWriterTask not initialized")
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "ExcelWriterTask not initialized")
        })?;
        task.post(&self.logger)
    }
}

// =========================================================================
// Wave 5 adapters: doriswriter / starrockswriter / databendreader / databendwriter
// =========================================================================

struct DorisWriterJobAdapter {
    inner: Option<DorisWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for DorisWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = DorisWriterJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DorisWriterJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DorisWriterJob not initialized")
        })?;
        job.split(mandatory_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DorisWriterJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct DorisWriterTaskAdapter {
    inner: Option<DorisWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for DorisWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = DorisWriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DorisWriterTask not initialized")
        })?;
        task.prepare()
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DorisWriterTask not initialized")
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DorisWriterTask not initialized")
        })?;
        task.post(&self.logger)
    }
}

struct StarRocksWriterJobAdapter {
    inner: Option<StarRocksWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for StarRocksWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = StarRocksWriterJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "StarRocksWriterJob not initialized",
            )
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "StarRocksWriterJob not initialized",
            )
        })?;
        job.split(mandatory_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "StarRocksWriterJob not initialized",
            )
        })?;
        job.post(&self.logger)
    }
}

struct StarRocksWriterTaskAdapter {
    inner: Option<StarRocksWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for StarRocksWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = StarRocksWriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "StarRocksWriterTask not initialized",
            )
        })?;
        task.prepare()
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "StarRocksWriterTask not initialized",
            )
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "StarRocksWriterTask not initialized",
            )
        })?;
        task.post(&self.logger)
    }
}

struct DatabendReaderJobAdapter {
    inner: Option<DatabendReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for DatabendReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = DatabendReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DatabendReaderJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DatabendReaderJob not initialized")
        })?;
        job.split(advice_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DatabendReaderJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct DatabendReaderTaskAdapter {
    inner: Option<DatabendReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for DatabendReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = DatabendReaderTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "DatabendReaderTask not initialized",
            )
        })?;
        task.prepare()
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "DatabendReaderTask not initialized",
            )
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "DatabendReaderTask not initialized",
            )
        })?;
        task.post(&self.logger)
    }
}

struct DatabendWriterJobAdapter {
    inner: Option<DatabendWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for DatabendWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = DatabendWriterJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DatabendWriterJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DatabendWriterJob not initialized")
        })?;
        job.split(mandatory_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DatabendWriterJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct DatabendWriterTaskAdapter {
    inner: Option<DatabendWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for DatabendWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = DatabendWriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "DatabendWriterTask not initialized",
            )
        })?;
        task.prepare()
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "DatabendWriterTask not initialized",
            )
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "DatabendWriterTask not initialized",
            )
        })?;
        task.post(&self.logger)
    }
}

// =========================================================================
// Wave 6 adapters: influxdb2* / tdengine*
// =========================================================================

struct InfluxDb2ReaderJobAdapter {
    inner: Option<InfluxDb2ReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for InfluxDb2ReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = InfluxDb2ReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "InfluxDb2ReaderJob not initialized",
            )
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "InfluxDb2ReaderJob not initialized",
            )
        })?;
        job.split(advice_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "InfluxDb2ReaderJob not initialized",
            )
        })?;
        job.post(&self.logger)
    }
}

struct InfluxDb2ReaderTaskAdapter {
    inner: Option<InfluxDb2ReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for InfluxDb2ReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = InfluxDb2ReaderTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "InfluxDb2ReaderTask not initialized",
            )
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

struct InfluxDb2WriterJobAdapter {
    inner: Option<InfluxDb2WriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for InfluxDb2WriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = InfluxDb2WriterJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "InfluxDb2WriterJob not initialized",
            )
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "InfluxDb2WriterJob not initialized",
            )
        })?;
        job.split(mandatory_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "InfluxDb2WriterJob not initialized",
            )
        })?;
        job.post(&self.logger)
    }
}

struct InfluxDb2WriterTaskAdapter {
    inner: Option<InfluxDb2WriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for InfluxDb2WriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = InfluxDb2WriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "InfluxDb2WriterTask not initialized",
            )
        })?;
        task.prepare(&self.logger)
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "InfluxDb2WriterTask not initialized",
            )
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "InfluxDb2WriterTask not initialized",
            )
        })?;
        task.post(&self.logger)
    }
}

struct TdengineReaderJobAdapter {
    inner: Option<TdengineReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for TdengineReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = TdengineReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "TdengineReaderJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "TdengineReaderJob not initialized")
        })?;
        job.split(advice_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "TdengineReaderJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct TdengineReaderTaskAdapter {
    inner: Option<TdengineReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for TdengineReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = TdengineReaderTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "TdengineReaderTask not initialized",
            )
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

struct TdengineWriterJobAdapter {
    inner: Option<TdengineWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for TdengineWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = TdengineWriterJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "TdengineWriterJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "TdengineWriterJob not initialized")
        })?;
        job.split(mandatory_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "TdengineWriterJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct TdengineWriterTaskAdapter {
    inner: Option<TdengineWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for TdengineWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = TdengineWriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "TdengineWriterTask not initialized",
            )
        })?;
        task.prepare(&self.logger)
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "TdengineWriterTask not initialized",
            )
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "TdengineWriterTask not initialized",
            )
        })?;
        task.post(&self.logger)
    }
}

// =========================================================================
// Wave 6 adapters: dbfreader / dbfwriter
// =========================================================================

struct DbfReaderJobAdapter {
    inner: Option<DbfReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for DbfReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = DbfReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DbfReaderJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DbfReaderJob not initialized")
        })?;
        job.split(advice_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DbfReaderJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct DbfReaderTaskAdapter {
    inner: Option<DbfReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for DbfReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = DbfReaderTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DbfReaderTask not initialized")
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

struct DbfWriterJobAdapter {
    inner: Option<DbfWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for DbfWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = DbfWriterJob::new(ctx.plugin_job_conf.clone());
        job.init(&self.logger)?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DbfWriterJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DbfWriterJob not initialized")
        })?;
        job.split(mandatory_number, &self.logger)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DbfWriterJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct DbfWriterTaskAdapter {
    inner: Option<DbfWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for DbfWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = DbfWriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DbfWriterTask not initialized")
        })?;
        task.prepare()
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DbfWriterTask not initialized")
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "DbfWriterTask not initialized")
        })?;
        task.post(&self.logger)
    }
}

// =========================================================================
// Wave 6 adapters: kafkareader / kafkawriter
// =========================================================================

struct KafkaReaderJobAdapter {
    inner: Option<KafkaReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for KafkaReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = KafkaReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "KafkaReaderJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "KafkaReaderJob not initialized")
        })?;
        job.split(advice_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "KafkaReaderJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct KafkaReaderTaskAdapter {
    inner: Option<KafkaReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for KafkaReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = KafkaReaderTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "KafkaReaderTask not initialized")
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

struct KafkaWriterJobAdapter {
    inner: Option<KafkaWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for KafkaWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = KafkaWriterJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "KafkaWriterJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "KafkaWriterJob not initialized")
        })?;
        job.split(mandatory_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "KafkaWriterJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct KafkaWriterTaskAdapter {
    inner: Option<KafkaWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for KafkaWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = KafkaWriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "KafkaWriterTask not initialized")
        })?;
        task.prepare()
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "KafkaWriterTask not initialized")
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "KafkaWriterTask not initialized")
        })?;
        task.post()
    }
}

// =========================================================================
// Wave 7 adapters: mongodbreader / mongodbwriter
// =========================================================================

struct MongoReaderJobAdapter {
    inner: Option<MongoReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for MongoReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = MongoReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MongoReaderJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MongoReaderJob not initialized")
        })?;
        job.split(advice_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MongoReaderJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct MongoReaderTaskAdapter {
    inner: Option<MongoReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for MongoReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = MongoReaderTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MongoReaderTask not initialized")
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

struct MongoWriterJobAdapter {
    inner: Option<MongoWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for MongoWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = MongoWriterJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MongoWriterJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MongoWriterJob not initialized")
        })?;
        job.split(mandatory_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MongoWriterJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct MongoWriterTaskAdapter {
    inner: Option<MongoWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for MongoWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = MongoWriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MongoWriterTask not initialized")
        })?;
        task.prepare()
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MongoWriterTask not initialized")
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MongoWriterTask not initialized")
        })?;
        task.post()
    }
}

// =========================================================================
// Wave 7 adapters: cassandrareader / cassandrawriter
// =========================================================================

struct CassandraReaderJobAdapter {
    inner: Option<CassandraReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for CassandraReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = CassandraReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "CassandraReaderJob not initialized",
            )
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "CassandraReaderJob not initialized",
            )
        })?;
        job.split(advice_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "CassandraReaderJob not initialized",
            )
        })?;
        job.post(&self.logger)
    }
}

struct CassandraReaderTaskAdapter {
    inner: Option<CassandraReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for CassandraReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = CassandraReaderTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "CassandraReaderTask not initialized",
            )
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }
}

struct CassandraWriterJobAdapter {
    inner: Option<CassandraWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for CassandraWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = CassandraWriterJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "CassandraWriterJob not initialized",
            )
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "CassandraWriterJob not initialized",
            )
        })?;
        job.split(mandatory_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "CassandraWriterJob not initialized",
            )
        })?;
        job.post(&self.logger)
    }
}

struct CassandraWriterTaskAdapter {
    inner: Option<CassandraWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for CassandraWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = CassandraWriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "CassandraWriterTask not initialized",
            )
        })?;
        task.prepare()
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "CassandraWriterTask not initialized",
            )
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "CassandraWriterTask not initialized",
            )
        })?;
        task.post()
    }
}

// =========================================================================
// Wave 7 adapters: bigqueryreader / bigquerywriter
// =========================================================================

struct BigQueryReaderJobAdapter {
    inner: Option<BigQueryReaderJob>,
    logger: RuntimeStorageLogger,
}

impl ReaderJob for BigQueryReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = BigQueryReaderJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "BigQueryReaderJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "BigQueryReaderJob not initialized")
        })?;
        job.split(advice_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "BigQueryReaderJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct BigQueryReaderTaskAdapter {
    inner: Option<BigQueryReaderTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl ReaderTask for BigQueryReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = BigQueryReaderTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "BigQueryReaderTask not initialized",
            )
        })?;
        task.prepare()
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "BigQueryReaderTask not initialized",
            )
        })?;
        let mut adapter = SenderAdapter {
            sender,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_read(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "BigQueryReaderTask not initialized",
            )
        })?;
        task.post(&self.logger)
    }
}

struct BigQueryWriterJobAdapter {
    inner: Option<BigQueryWriterJob>,
    logger: RuntimeStorageLogger,
}

impl WriterJob for BigQueryWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let mut job = BigQueryWriterJob::new(ctx.plugin_job_conf.clone());
        job.init()?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "BigQueryWriterJob not initialized")
        })?;
        job.prepare(&self.logger)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "BigQueryWriterJob not initialized")
        })?;
        job.split(mandatory_number)
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "BigQueryWriterJob not initialized")
        })?;
        job.post(&self.logger)
    }
}

struct BigQueryWriterTaskAdapter {
    inner: Option<BigQueryWriterTask>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    logger: RuntimeStorageLogger,
}

impl WriterTask for BigQueryWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let task = BigQueryWriterTask::new(task_conf.clone())?;
        self.inner = Some(task);
        self.collector = Some(collector);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "BigQueryWriterTask not initialized",
            )
        })?;
        task.prepare()
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let collector = require_collector(&self.collector)?;
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "BigQueryWriterTask not initialized",
            )
        })?;
        let mut adapter = ReceiverAdapter {
            receiver,
            collector: collector.as_ref(),
            first_err: None,
        };
        task.start_write(&mut adapter, &self.logger)?;
        if let Some(err) = adapter.first_err {
            return Err(err);
        }
        Ok(())
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "BigQueryWriterTask not initialized",
            )
        })?;
        task.post(&self.logger)
    }
}

// =========================================================================
// Wave 7 adapters: generic rdbmsreader / rdbmswriter JDBC scheme dispatch
// =========================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RdbmsBackend {
    Sqlite,
    Mysql,
    Postgresql,
    ClickHouse,
    SqlServer,
    Sybase,
    Oracle,
    Hana,
    Access,
    DuckDb,
    Hive,
}

fn extract_url_from_value(val: &serde_json::Value) -> Option<String> {
    match val {
        serde_json::Value::String(s) => Some(s.as_str()),
        serde_json::Value::Array(arr) => arr.first().and_then(serde_json::Value::as_str),
        _ => None,
    }
    .map(str::trim)
    .filter(|s| !s.is_empty())
    .map(str::to_owned)
}

fn extract_jdbc_url(conf: &Configuration) -> RuntimeResult<String> {
    let conn = conf.get("connection").map_err(|err| {
        AddaxException::new(ErrorCode::ConfigError, format!("invalid connection: {err}"))
    })?;
    let from_connection = match conn {
        Some(serde_json::Value::Array(arr)) => arr.first(),
        Some(obj @ serde_json::Value::Object(_)) => Some(obj),
        _ => None,
    }
    .and_then(|conn_obj| conn_obj.get("jdbcUrl"))
    .and_then(extract_url_from_value);

    if let Some(url) = from_connection {
        return Ok(url);
    }

    let top_level = conf.get("jdbcUrl").map_err(|err| {
        AddaxException::new(ErrorCode::ConfigError, format!("invalid jdbcUrl: {err}"))
    })?;
    if let Some(url) = top_level.and_then(extract_url_from_value) {
        return Ok(url);
    }

    Err(AddaxException::new(
        ErrorCode::ConfigError,
        "rdbms plugin requires non-empty 'connection[0].jdbcUrl', 'connection.jdbcUrl', or 'jdbcUrl'",
    ))
}

fn resolve_jdbc_backend(conf: &Configuration) -> RuntimeResult<RdbmsBackend> {
    let url = extract_jdbc_url(conf)?;
    let lower = url.to_ascii_lowercase();
    if lower.starts_with("jdbc:sqlite:") {
        Ok(RdbmsBackend::Sqlite)
    } else if lower.starts_with("jdbc:mysql:") {
        Ok(RdbmsBackend::Mysql)
    } else if lower.starts_with("jdbc:postgresql:") {
        Ok(RdbmsBackend::Postgresql)
    } else if lower.starts_with("jdbc:clickhouse:") {
        Ok(RdbmsBackend::ClickHouse)
    } else if lower.starts_with("jdbc:sqlserver:") {
        Ok(RdbmsBackend::SqlServer)
    } else if lower.starts_with("jdbc:sybase:") {
        Ok(RdbmsBackend::Sybase)
    } else if lower.starts_with("jdbc:oracle:") {
        Ok(RdbmsBackend::Oracle)
    } else if lower.starts_with("jdbc:sap:") {
        Ok(RdbmsBackend::Hana)
    } else if lower.starts_with("jdbc:ucanaccess:") {
        Ok(RdbmsBackend::Access)
    } else if lower.starts_with("jdbc:duckdb:") {
        Ok(RdbmsBackend::DuckDb)
    } else if lower.starts_with("jdbc:hive2:") {
        Ok(RdbmsBackend::Hive)
    } else {
        Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!(
                "unsupported JDBC scheme in '{url}'; expected sqlite, mysql, postgresql, clickhouse, sqlserver, sybase, oracle, sap, ucanaccess, duckdb, or hive2"
            ),
        ))
    }
}

struct RdbmsReaderJobAdapter {
    inner: Option<Box<dyn ReaderJob>>,
    logger: RuntimeLogger,
}

impl ReaderJob for RdbmsReaderJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let storage_logger = RuntimeStorageLogger {
            inner: self.logger.clone(),
        };
        let mut job: Box<dyn ReaderJob> = match resolve_jdbc_backend(&ctx.plugin_job_conf)? {
            RdbmsBackend::Sqlite => Box::new(SqliteReaderJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Mysql => Box::new(MysqlReaderJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Postgresql => Box::new(PostgresqlReaderJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::ClickHouse => Box::new(ClickHouseReaderJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::SqlServer => Box::new(SqlServerReaderJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Sybase => Box::new(SybaseReaderJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Oracle => Box::new(OracleReaderJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Hana => Box::new(HanaReaderJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Access => Box::new(AccessReaderJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::DuckDb => Box::new(DuckDbReaderJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Hive => Box::new(HiveReaderJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
        };
        job.init(ctx)?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RdbmsReaderJob not initialized")
        })?;
        job.prepare(ctx)
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RdbmsReaderJob not initialized")
        })?;
        job.split(advice_number)
    }

    fn post(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RdbmsReaderJob not initialized")
        })?;
        job.post(ctx)
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        if let Some(job) = self.inner.as_mut() {
            job.destroy()?;
        }
        Ok(())
    }
}

struct RdbmsReaderTaskAdapter {
    inner: Option<Box<dyn ReaderTask>>,
    logger: RuntimeLogger,
}

impl ReaderTask for RdbmsReaderTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let storage_logger = RuntimeStorageLogger {
            inner: self.logger.clone(),
        };
        let mut task: Box<dyn ReaderTask> = match resolve_jdbc_backend(task_conf)? {
            RdbmsBackend::Sqlite => Box::new(SqliteReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Mysql => Box::new(MysqlReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Postgresql => Box::new(PostgresqlReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::ClickHouse => Box::new(ClickHouseReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::SqlServer => Box::new(SqlServerReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Sybase => Box::new(SybaseReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Oracle => Box::new(OracleReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Hana => Box::new(HanaReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Access => Box::new(AccessReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::DuckDb => Box::new(DuckDbReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Hive => Box::new(HiveReaderTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
        };
        task.init(task_conf, collector)?;
        self.inner = Some(task);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RdbmsReaderTask not initialized")
        })?;
        task.prepare()
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RdbmsReaderTask not initialized")
        })?;
        task.start_read(sender)
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RdbmsReaderTask not initialized")
        })?;
        task.post()
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        if let Some(task) = self.inner.as_mut() {
            task.destroy()?;
        }
        Ok(())
    }
}

struct RdbmsWriterJobAdapter {
    inner: Option<Box<dyn WriterJob>>,
    logger: RuntimeLogger,
}

impl WriterJob for RdbmsWriterJobAdapter {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let storage_logger = RuntimeStorageLogger {
            inner: self.logger.clone(),
        };
        let mut job: Box<dyn WriterJob> = match resolve_jdbc_backend(&ctx.plugin_job_conf)? {
            RdbmsBackend::Sqlite => Box::new(SqliteWriterJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Mysql => Box::new(MysqlWriterJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Postgresql => Box::new(PostgresqlWriterJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::ClickHouse => Box::new(ClickHouseWriterJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::SqlServer => Box::new(SqlServerWriterJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Sybase => Box::new(SybaseWriterJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Oracle => Box::new(OracleWriterJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Hana => Box::new(HanaWriterJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Access => Box::new(AccessWriterJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::DuckDb => Box::new(DuckDbWriterJobAdapter {
                inner: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Hive => {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    "jdbc:hive2: is read-only; use 'hdfswriter' for writing Hive table files",
                ));
            }
        };
        job.init(ctx)?;
        self.inner = Some(job);
        Ok(())
    }

    fn prepare(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RdbmsWriterJob not initialized")
        })?;
        job.prepare(ctx)
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RdbmsWriterJob not initialized")
        })?;
        job.split(mandatory_number)
    }

    fn post(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        let job = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RdbmsWriterJob not initialized")
        })?;
        job.post(ctx)
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        if let Some(job) = self.inner.as_mut() {
            job.destroy()?;
        }
        Ok(())
    }
}

struct RdbmsWriterTaskAdapter {
    inner: Option<Box<dyn WriterTask>>,
    logger: RuntimeLogger,
}

impl WriterTask for RdbmsWriterTaskAdapter {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        let storage_logger = RuntimeStorageLogger {
            inner: self.logger.clone(),
        };
        let mut task: Box<dyn WriterTask> = match resolve_jdbc_backend(task_conf)? {
            RdbmsBackend::Sqlite => Box::new(SqliteWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Mysql => Box::new(MysqlWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Postgresql => Box::new(PostgresqlWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::ClickHouse => Box::new(ClickHouseWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::SqlServer => Box::new(SqlServerWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Sybase => Box::new(SybaseWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Oracle => Box::new(OracleWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Hana => Box::new(HanaWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Access => Box::new(AccessWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::DuckDb => Box::new(DuckDbWriterTaskAdapter {
                inner: None,
                collector: None,
                logger: storage_logger,
            }),
            RdbmsBackend::Hive => {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    "jdbc:hive2: is read-only; use 'hdfswriter' for writing Hive table files",
                ));
            }
        };
        task.init(task_conf, collector)?;
        self.inner = Some(task);
        Ok(())
    }

    fn prepare(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RdbmsWriterTask not initialized")
        })?;
        task.prepare()
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RdbmsWriterTask not initialized")
        })?;
        task.start_write(receiver)
    }

    fn post(&mut self) -> RuntimeResult<()> {
        let task = self.inner.as_mut().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "RdbmsWriterTask not initialized")
        })?;
        task.post()
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        if let Some(task) = self.inner.as_mut() {
            task.destroy()?;
        }
        Ok(())
    }
}

// =========================================================================
// Waves 8–10 macro-generated adapters (28 plugins, standard lifecycle)
// =========================================================================

macro_rules! impl_std_reader {
    ($job_ad:ident, $job_ty:ty, $task_ad:ident, $task_ty:ty, $label:literal) => {
        struct $job_ad {
            inner: Option<$job_ty>,
            logger: RuntimeStorageLogger,
        }
        impl ReaderJob for $job_ad {
            fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
                let mut job = <$job_ty>::new(ctx.plugin_job_conf.clone());
                job.init()?;
                self.inner = Some(job);
                Ok(())
            }
            fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
                let job = self.inner.as_mut().ok_or_else(|| {
                    AddaxException::new(
                        ErrorCode::RuntimeError,
                        concat!($label, "Job not initialized"),
                    )
                })?;
                job.prepare(&self.logger)
            }
            fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
                let job = self.inner.as_ref().ok_or_else(|| {
                    AddaxException::new(
                        ErrorCode::RuntimeError,
                        concat!($label, "Job not initialized"),
                    )
                })?;
                job.split(advice_number)
            }
            fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
                let job = self.inner.as_mut().ok_or_else(|| {
                    AddaxException::new(
                        ErrorCode::RuntimeError,
                        concat!($label, "Job not initialized"),
                    )
                })?;
                job.post(&self.logger)
            }
        }
        struct $task_ad {
            inner: Option<$task_ty>,
            collector: Option<Arc<dyn TaskPluginCollector>>,
            logger: RuntimeStorageLogger,
        }
        impl ReaderTask for $task_ad {
            fn init(
                &mut self,
                task_conf: &Configuration,
                collector: Arc<dyn TaskPluginCollector>,
            ) -> RuntimeResult<()> {
                let task = <$task_ty>::new(task_conf.clone())?;
                self.inner = Some(task);
                self.collector = Some(collector);
                Ok(())
            }
            fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
                let collector = require_collector(&self.collector)?;
                let task = self.inner.as_ref().ok_or_else(|| {
                    AddaxException::new(
                        ErrorCode::RuntimeError,
                        concat!($label, "Task not initialized"),
                    )
                })?;
                let mut adapter = SenderAdapter {
                    sender,
                    collector: collector.as_ref(),
                    first_err: None,
                };
                task.start_read(&mut adapter, &self.logger)?;
                if let Some(err) = adapter.first_err {
                    return Err(err);
                }
                Ok(())
            }
        }
    };
}

macro_rules! impl_std_writer {
    ($job_ad:ident, $job_ty:ty, $task_ad:ident, $task_ty:ty, $label:literal) => {
        struct $job_ad {
            inner: Option<$job_ty>,
            logger: RuntimeStorageLogger,
        }
        impl WriterJob for $job_ad {
            fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
                let mut job = <$job_ty>::new(ctx.plugin_job_conf.clone());
                job.init()?;
                self.inner = Some(job);
                Ok(())
            }
            fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
                let job = self.inner.as_mut().ok_or_else(|| {
                    AddaxException::new(
                        ErrorCode::RuntimeError,
                        concat!($label, "Job not initialized"),
                    )
                })?;
                job.prepare(&self.logger)
            }
            fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
                let job = self.inner.as_ref().ok_or_else(|| {
                    AddaxException::new(
                        ErrorCode::RuntimeError,
                        concat!($label, "Job not initialized"),
                    )
                })?;
                job.split(mandatory_number)
            }
            fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
                let job = self.inner.as_mut().ok_or_else(|| {
                    AddaxException::new(
                        ErrorCode::RuntimeError,
                        concat!($label, "Job not initialized"),
                    )
                })?;
                job.post(&self.logger)
            }
        }
        struct $task_ad {
            inner: Option<$task_ty>,
            collector: Option<Arc<dyn TaskPluginCollector>>,
            logger: RuntimeStorageLogger,
        }
        impl WriterTask for $task_ad {
            fn init(
                &mut self,
                task_conf: &Configuration,
                collector: Arc<dyn TaskPluginCollector>,
            ) -> RuntimeResult<()> {
                let task = <$task_ty>::new(task_conf.clone())?;
                self.inner = Some(task);
                self.collector = Some(collector);
                Ok(())
            }
            fn prepare(&mut self) -> RuntimeResult<()> {
                let task = self.inner.as_mut().ok_or_else(|| {
                    AddaxException::new(
                        ErrorCode::RuntimeError,
                        concat!($label, "Task not initialized"),
                    )
                })?;
                task.prepare()
            }
            fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
                let collector = require_collector(&self.collector)?;
                let task = self.inner.as_ref().ok_or_else(|| {
                    AddaxException::new(
                        ErrorCode::RuntimeError,
                        concat!($label, "Task not initialized"),
                    )
                })?;
                let mut adapter = ReceiverAdapter {
                    receiver,
                    collector: collector.as_ref(),
                    first_err: None,
                };
                task.start_write(&mut adapter, &self.logger)?;
                if let Some(err) = adapter.first_err {
                    return Err(err);
                }
                Ok(())
            }
            fn post(&mut self) -> RuntimeResult<()> {
                let task = self.inner.as_mut().ok_or_else(|| {
                    AddaxException::new(
                        ErrorCode::RuntimeError,
                        concat!($label, "Task not initialized"),
                    )
                })?;
                task.post()
            }
        }
    };
}

// Wave 8
impl_std_reader!(
    SqlServerReaderJobAdapter,
    SqlServerReaderJob,
    SqlServerReaderTaskAdapter,
    SqlServerReaderTask,
    "SqlServerReader"
);
impl_std_writer!(
    SqlServerWriterJobAdapter,
    SqlServerWriterJob,
    SqlServerWriterTaskAdapter,
    SqlServerWriterTask,
    "SqlServerWriter"
);
impl_std_reader!(
    SybaseReaderJobAdapter,
    SybaseReaderJob,
    SybaseReaderTaskAdapter,
    SybaseReaderTask,
    "SybaseReader"
);
impl_std_writer!(
    SybaseWriterJobAdapter,
    SybaseWriterJob,
    SybaseWriterTaskAdapter,
    SybaseWriterTask,
    "SybaseWriter"
);
impl_std_reader!(
    OracleReaderJobAdapter,
    OracleReaderJob,
    OracleReaderTaskAdapter,
    OracleReaderTask,
    "OracleReader"
);
impl_std_writer!(
    OracleWriterJobAdapter,
    OracleWriterJob,
    OracleWriterTaskAdapter,
    OracleWriterTask,
    "OracleWriter"
);
impl_std_reader!(
    HanaReaderJobAdapter,
    HanaReaderJob,
    HanaReaderTaskAdapter,
    HanaReaderTask,
    "HanaReader"
);
impl_std_writer!(
    HanaWriterJobAdapter,
    HanaWriterJob,
    HanaWriterTaskAdapter,
    HanaWriterTask,
    "HanaWriter"
);
impl_std_reader!(
    AccessReaderJobAdapter,
    AccessReaderJob,
    AccessReaderTaskAdapter,
    AccessReaderTask,
    "AccessReader"
);
impl_std_writer!(
    AccessWriterJobAdapter,
    AccessWriterJob,
    AccessWriterTaskAdapter,
    AccessWriterTask,
    "AccessWriter"
);
impl_std_reader!(
    IotdbReaderJobAdapter,
    IotdbReaderJob,
    IotdbReaderTaskAdapter,
    IotdbReaderTask,
    "IotdbReader"
);
impl_std_writer!(
    IotdbWriterJobAdapter,
    IotdbWriterJob,
    IotdbWriterTaskAdapter,
    IotdbWriterTask,
    "IotdbWriter"
);
impl_std_reader!(
    DuckDbReaderJobAdapter,
    DuckDbReaderJob,
    DuckDbReaderTaskAdapter,
    DuckDbReaderTask,
    "DuckDbReader"
);
impl_std_writer!(
    DuckDbWriterJobAdapter,
    DuckDbWriterJob,
    DuckDbWriterTaskAdapter,
    DuckDbWriterTask,
    "DuckDbWriter"
);

// Wave 9
impl_std_reader!(
    HdfsReaderJobAdapter,
    HdfsReaderJob,
    HdfsReaderTaskAdapter,
    HdfsReaderTask,
    "HdfsReader"
);
impl_std_writer!(
    HdfsWriterJobAdapter,
    HdfsWriterJob,
    HdfsWriterTaskAdapter,
    HdfsWriterTask,
    "HdfsWriter"
);
impl_std_reader!(
    HiveReaderJobAdapter,
    HiveReaderJob,
    HiveReaderTaskAdapter,
    HiveReaderTask,
    "HiveReader"
);
impl_std_reader!(
    Hbase20xReaderJobAdapter,
    Hbase20xReaderJob,
    Hbase20xReaderTaskAdapter,
    Hbase20xReaderTask,
    "Hbase20xReader"
);
impl_std_reader!(
    Hbase20xSqlReaderJobAdapter,
    Hbase20xSqlReaderJob,
    Hbase20xSqlReaderTaskAdapter,
    Hbase20xSqlReaderTask,
    "Hbase20xSqlReader"
);
impl_std_writer!(
    Hbase20xSqlWriterJobAdapter,
    Hbase20xSqlWriterJob,
    Hbase20xSqlWriterTaskAdapter,
    Hbase20xSqlWriterTask,
    "Hbase20xSqlWriter"
);
impl_std_reader!(
    KuduReaderJobAdapter,
    KuduReaderJob,
    KuduReaderTaskAdapter,
    KuduReaderTask,
    "KuduReader"
);
impl_std_writer!(
    KuduWriterJobAdapter,
    KuduWriterJob,
    KuduWriterTaskAdapter,
    KuduWriterTask,
    "KuduWriter"
);

// Wave 10
impl_std_reader!(
    DeltaLakeReaderJobAdapter,
    DeltaLakeReaderJob,
    DeltaLakeReaderTaskAdapter,
    DeltaLakeReaderTask,
    "DeltaLakeReader"
);
impl_std_writer!(
    DeltaLakeWriterJobAdapter,
    DeltaLakeWriterJob,
    DeltaLakeWriterTaskAdapter,
    DeltaLakeWriterTask,
    "DeltaLakeWriter"
);
impl_std_reader!(
    IcebergReaderJobAdapter,
    IcebergReaderJob,
    IcebergReaderTaskAdapter,
    IcebergReaderTask,
    "IcebergReader"
);
impl_std_writer!(
    IcebergWriterJobAdapter,
    IcebergWriterJob,
    IcebergWriterTaskAdapter,
    IcebergWriterTask,
    "IcebergWriter"
);
impl_std_reader!(
    PaimonReaderJobAdapter,
    PaimonReaderJob,
    PaimonReaderTaskAdapter,
    PaimonReaderTask,
    "PaimonReader"
);
impl_std_writer!(
    PaimonWriterJobAdapter,
    PaimonWriterJob,
    PaimonWriterTaskAdapter,
    PaimonWriterTask,
    "PaimonWriter"
);
