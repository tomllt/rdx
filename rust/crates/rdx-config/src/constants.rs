//! Configuration key constants mirroring `CoreConstant.java` and `Constant.java`.

pub const CORE_CONTAINER_TASK_GROUP_CHANNEL: &str = "core.container.taskGroup.channel";
pub const CORE_CONTAINER_JOB_REPORT_INTERVAL: &str = "core.container.job.reportInterval";
pub const CORE_CONTAINER_JOB_SLEEP_INTERVAL: &str = "core.container.job.sleepInterval";
pub const CORE_CONTAINER_TASK_GROUP_ID: &str = "core.container.taskGroup.id";
pub const CORE_CONTAINER_TASK_GROUP_SLEEP_INTERVAL: &str = "core.container.taskGroup.sleepInterval";
pub const CORE_CONTAINER_TASK_GROUP_REPORT_INTERVAL: &str =
    "core.container.taskGroup.reportInterval";
pub const CORE_CONTAINER_TASK_FAIL_OVER_MAX_RETRY_TIMES: &str =
    "core.container.task.failOver.maxRetryTimes";
pub const CORE_CONTAINER_TASK_FAIL_OVER_RETRY_INTERVAL_IN_MSEC: &str =
    "core.container.task.failOver.retryIntervalInMsec";
pub const CORE_CONTAINER_TASK_FAIL_OVER_MAX_WAIT_IN_MSEC: &str =
    "core.container.task.failOver.maxWaitInMsec";
pub const CORE_CONTAINER_TASK_CONFIGS: &str = "core.container.taskConfigs";

pub const CORE_SERVER_ADDRESS: &str = "core.server.address";
pub const CORE_SERVER_TIMEOUT_SEC: &str = "core.server.timeout";

pub const CORE_TRANSPORT_CHANNEL_CLASS: &str = "core.transport.channel.class";
pub const CORE_TRANSPORT_CHANNEL_CAPACITY: &str = "core.transport.channel.capacity";
pub const CORE_TRANSPORT_CHANNEL_CAPACITY_BYTE: &str = "core.transport.channel.byteCapacity";
pub const CORE_TRANSPORT_CHANNEL_SPEED_BYTE: &str = "core.transport.channel.speed.byte";
pub const CORE_TRANSPORT_CHANNEL_SPEED_RECORD: &str = "core.transport.channel.speed.record";
pub const CORE_TRANSPORT_CHANNEL_FLOW_CONTROL_INTERVAL: &str =
    "core.transport.channel.flowControlInterval";
pub const CORE_TRANSPORT_EXCHANGER_BUFFER_SIZE: &str = "core.transport.exchanger.bufferSize";
pub const CORE_TRANSPORT_RECORD_CLASS: &str = "core.transport.record.class";

pub const CORE_STATISTICS_COLLECTOR_PLUGIN_TASK_CLASS: &str =
    "core.statistics.collector.plugin.taskClass";
pub const CORE_STATISTICS_COLLECTOR_PLUGIN_MAX_DIRTY_NUMBER: &str =
    "core.statistics.collector.plugin.maxDirtyNumber";

pub const JOB_CONTENT: &str = "job.content";
pub const JOB_CONTENT_READER: &str = "job.content.reader";
pub const JOB_CONTENT_READER_NAME: &str = "job.content.reader.name";
pub const JOB_CONTENT_READER_PARAMETER: &str = "job.content.reader.parameter";
pub const JOB_CONTENT_READER_PARAMETER_CONNECTION: &str = "job.content.reader.parameter.connection";
pub const JOB_CONTENT_WRITER: &str = "job.content.writer";
pub const JOB_CONTENT_WRITER_NAME: &str = "job.content.writer.name";
pub const JOB_CONTENT_WRITER_PARAMETER: &str = "job.content.writer.parameter";
pub const JOB_CONTENT_WRITER_PARAMETER_CONNECTION: &str = "job.content.writer.parameter.connection";
pub const JOB_CONTENT_WRITER_PATH: &str = "job.content.writer.parameter.path";
pub const JOB_CONTENT_TRANSFORMER: &str = "job.content.transformer";

pub const JOB_SETTING_SPEED_BYTE: &str = "job.setting.speed.byte";
pub const JOB_SETTING_SPEED_RECORD: &str = "job.setting.speed.record";
pub const JOB_SETTING_SPEED_CHANNEL: &str = "job.setting.speed.channel";
pub const JOB_SETTING_ERROR_LIMIT_RECORD: &str = "job.setting.errorLimit.record";
pub const JOB_SETTING_ERROR_LIMIT_PERCENTAGE: &str = "job.setting.errorLimit.percentage";
pub const JOB_SETTING_DRY_RUN: &str = "job.setting.dryRun";

pub const JOB_PRE_HANDLER_PLUGIN_TYPE: &str = "job.preHandler.pluginType";
pub const JOB_PRE_HANDLER_PLUGIN_NAME: &str = "job.preHandler.pluginName";
pub const JOB_POST_HANDLER_PLUGIN_TYPE: &str = "job.postHandler.pluginType";
pub const JOB_POST_HANDLER_PLUGIN_NAME: &str = "job.postHandler.pluginName";

pub const JOB_WRITER: &str = "writer";
pub const JOB_READER: &str = "reader";
pub const JOB_TRANSFORMER: &str = "transformer";
pub const JOB_READER_NAME: &str = "reader.name";
pub const JOB_READER_PARAMETER: &str = "reader.parameter";
pub const JOB_WRITER_NAME: &str = "writer.name";
pub const JOB_WRITER_PARAMETER: &str = "writer.parameter";

pub const CONNECTION: &str = "connection";
pub const TASK_ID: &str = "taskId";

/// Prefix for encrypted password literals in job configs (`Constant.ENC_PASSWORD_PREFIX`).
pub const ENC_PASSWORD_PREFIX: &str = "${enc:";
