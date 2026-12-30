//! Core engine configuration path constants ported from
//! `com.wgzhao.addax.core.util.container.CoreConstant`.

use std::path::{Path, PathBuf};

// --------------------------- global variables --------------------------------

/// Per-task-group channel count (`"core.container.taskGroup.channel"`).
pub const CORE_CONTAINER_TASK_GROUP_CHANNEL: &str = "core.container.taskGroup.channel";
/// Job progress report interval in ms (`"core.container.job.reportInterval"`).
pub const CORE_CONTAINER_JOB_REPORT_INTERVAL: &str = "core.container.job.reportInterval";
/// Job scheduler sleep interval in ms (`"core.container.job.sleepInterval"`).
pub const CORE_CONTAINER_JOB_SLEEP_INTERVAL: &str = "core.container.job.sleepInterval";
/// TaskGroup numeric identifier (`"core.container.taskGroup.id"`).
pub const CORE_CONTAINER_TASK_GROUP_ID: &str = "core.container.taskGroup.id";
/// TaskGroup loop sleep interval in ms (`"core.container.taskGroup.sleepInterval"`).
pub const CORE_CONTAINER_TASK_GROUP_SLEEP_INTERVAL: &str = "core.container.taskGroup.sleepInterval";
/// TaskGroup report interval in ms (`"core.container.taskGroup.reportInterval"`).
pub const CORE_CONTAINER_TASK_GROUP_REPORT_INTERVAL: &str =
    "core.container.taskGroup.reportInterval";
/// Task failover max retry attempts (`"core.container.task.failOver.maxRetryTimes"`).
pub const CORE_CONTAINER_TASK_FAIL_OVER_MAX_RETRY_TIMES: &str =
    "core.container.task.failOver.maxRetryTimes";
/// Task failover cooling interval in ms (`"core.container.task.failOver.retryIntervalInMsec"`).
pub const CORE_CONTAINER_TASK_FAIL_OVER_RETRY_INTERVAL_IN_MSEC: &str =
    "core.container.task.failOver.retryIntervalInMsec";
/// Task failover max termination wait in ms (`"core.container.task.failOver.maxWaitInMsec"`).
pub const CORE_CONTAINER_TASK_FAIL_OVER_MAX_WAIT_IN_MSEC: &str =
    "core.container.task.failOver.maxWaitInMsec";

/// Internal key for the post-split task list; `job.content` stays the user-facing dict.
pub const CORE_CONTAINER_TASK_CONFIGS: &str = "core.container.taskConfigs";

/// Telemetry server address (`"core.server.address"`).
pub const CORE_SERVER_ADDRESS: &str = "core.server.address";
/// Telemetry server timeout in seconds (`"core.server.timeout"`).
pub const CORE_SERVER_TIMEOUT_SEC: &str = "core.server.timeout";

/// Channel implementation class name (`"core.transport.channel.class"`).
pub const CORE_TRANSPORT_CHANNEL_CLASS: &str = "core.transport.channel.class";
/// Channel record capacity (`"core.transport.channel.capacity"`).
pub const CORE_TRANSPORT_CHANNEL_CAPACITY: &str = "core.transport.channel.capacity";
/// Channel memory byte capacity (`"core.transport.channel.byteCapacity"`).
pub const CORE_TRANSPORT_CHANNEL_CAPACITY_BYTE: &str = "core.transport.channel.byteCapacity";
/// Per-channel byte speed limit (`"core.transport.channel.speed.byte"`).
pub const CORE_TRANSPORT_CHANNEL_SPEED_BYTE: &str = "core.transport.channel.speed.byte";
/// Per-channel record speed limit (`"core.transport.channel.speed.record"`).
pub const CORE_TRANSPORT_CHANNEL_SPEED_RECORD: &str = "core.transport.channel.speed.record";
/// Channel flow-control evaluation interval in ms (`"core.transport.channel.flowControlInterval"`).
pub const CORE_TRANSPORT_CHANNEL_FLOW_CONTROL_INTERVAL: &str =
    "core.transport.channel.flowControlInterval";
/// Exchanger local batch buffer size (`"core.transport.exchanger.bufferSize"`).
pub const CORE_TRANSPORT_EXCHANGER_BUFFER_SIZE: &str = "core.transport.exchanger.bufferSize";
/// Record implementation class name (`"core.transport.record.class"`).
pub const CORE_TRANSPORT_RECORD_CLASS: &str = "core.transport.record.class";

/// Task dirty-record collector class name (`"core.statistics.collector.plugin.taskClass"`).
pub const CORE_STATISTICS_COLLECTOR_PLUGIN_TASK_CLASS: &str =
    "core.statistics.collector.plugin.taskClass";
/// Max dirty records printed per collector (`"core.statistics.collector.plugin.maxDirtyNumber"`).
pub const CORE_STATISTICS_COLLECTOR_PLUGIN_MAX_DIRTY_NUMBER: &str =
    "core.statistics.collector.plugin.maxDirtyNumber";

/// Job reader plugin name (`"job.content.reader.name"`).
pub const JOB_CONTENT_READER_NAME: &str = "job.content.reader.name";
/// Job reader block (`"job.content.reader"`).
pub const JOB_CONTENT_READER: &str = "job.content.reader";
/// Job reader parameter block (`"job.content.reader.parameter"`).
pub const JOB_CONTENT_READER_PARAMETER: &str = "job.content.reader.parameter";
/// Job reader connection block (`"job.content.reader.parameter.connection"`).
pub const JOB_CONTENT_READER_PARAMETER_CONNECTION: &str = "job.content.reader.parameter.connection";
/// Job writer plugin name (`"job.content.writer.name"`).
pub const JOB_CONTENT_WRITER_NAME: &str = "job.content.writer.name";
/// Job writer block (`"job.content.writer"`).
pub const JOB_CONTENT_WRITER: &str = "job.content.writer";
/// Job writer parameter block (`"job.content.writer.parameter"`).
pub const JOB_CONTENT_WRITER_PARAMETER: &str = "job.content.writer.parameter";
/// Job content block (`"job.content"`).
pub const JOB_CONTENT: &str = "job.content";
/// Job transformer list (`"job.content.transformer"`).
pub const JOB_CONTENT_TRANSFORMER: &str = "job.content.transformer";

/// Global byte speed limit (`"job.setting.speed.byte"`).
pub const JOB_SETTING_SPEED_BYTE: &str = "job.setting.speed.byte";
/// Global record speed limit (`"job.setting.speed.record"`).
pub const JOB_SETTING_SPEED_RECORD: &str = "job.setting.speed.record";
/// Explicit concurrency channel count (`"job.setting.speed.channel"`).
pub const JOB_SETTING_SPEED_CHANNEL: &str = "job.setting.speed.channel";
/// Dirty-record absolute count limit (`"job.setting.errorLimit.record"`).
pub const JOB_SETTING_ERROR_LIMIT_RECORD: &str = "job.setting.errorLimit.record";
/// Dirty-record percentage limit in `[0.0, 1.0]` (`"job.setting.errorLimit.percentage"`).
pub const JOB_SETTING_ERROR_LIMIT_PERCENTAGE: &str = "job.setting.errorLimit.percentage";
/// Dry-run pre-check flag (`"job.setting.dryRun"`).
pub const JOB_SETTING_DRY_RUN: &str = "job.setting.dryRun";

/// Pre-handler plugin type (`"job.preHandler.pluginType"`).
pub const JOB_PRE_HANDLER_PLUGIN_TYPE: &str = "job.preHandler.pluginType";
/// Pre-handler plugin name (`"job.preHandler.pluginName"`).
pub const JOB_PRE_HANDLER_PLUGIN_NAME: &str = "job.preHandler.pluginName";
/// Post-handler plugin type (`"job.postHandler.pluginType"`).
pub const JOB_POST_HANDLER_PLUGIN_TYPE: &str = "job.postHandler.pluginType";
/// Post-handler plugin name (`"job.postHandler.pluginName"`).
pub const JOB_POST_HANDLER_PLUGIN_NAME: &str = "job.postHandler.pluginName";
/// Job writer output path (`"job.content.writer.parameter.path"`).
pub const JOB_CONTENT_WRITER_PATH: &str = "job.content.writer.parameter.path";

// ----------------------------- local variables -------------------------------

/// Local task writer key (`"writer"`).
pub const JOB_WRITER: &str = "writer";
/// Local task reader key (`"reader"`).
pub const JOB_READER: &str = "reader";
/// Local task transformer key (`"transformer"`).
pub const JOB_TRANSFORMER: &str = "transformer";
/// Local task reader name (`"reader.name"`).
pub const JOB_READER_NAME: &str = "reader.name";
/// Local task reader parameter (`"reader.parameter"`).
pub const JOB_READER_PARAMETER: &str = "reader.parameter";
/// Local task writer name (`"writer.name"`).
pub const JOB_WRITER_NAME: &str = "writer.name";
/// Local task writer parameter (`"writer.parameter"`).
pub const JOB_WRITER_PARAMETER: &str = "writer.parameter";

/// Transformer column index parameter (`"parameter.columnIndex"`).
pub const TRANSFORMER_PARAMETER_COLUMN_INDEX: &str = "parameter.columnIndex";
/// Transformer extra arguments (`"parameter.paras"`).
pub const TRANSFORMER_PARAMETER_PARAS: &str = "parameter.paras";
/// Transformer context (`"parameter.context"`).
pub const TRANSFORMER_PARAMETER_CONTEXT: &str = "parameter.context";
/// Inline transformer code (`"parameter.code"`).
pub const TRANSFORMER_PARAMETER_CODE: &str = "parameter.code";
/// Transformer extra imports (`"parameter.extraPackage"`).
pub const TRANSFORMER_PARAMETER_EXTRA_PACKAGE: &str = "parameter.extraPackage";
/// External transformer code file path (`"parameter.codeFile"`).
pub const TRANSFORMER_PARAMETER_CODE_FILE: &str = "parameter.codeFile";

/// Task numeric identifier key (`"taskId"`).
pub const TASK_ID: &str = "taskId";

// ----------------------------- environment -----------------------------------

/// System property name used by Addax to locate its home directory (`"addax.home"`).
pub const HOME_PROPERTY: &str = "addax.home";

/// Returns `<home>/conf/core.json`, matching `CoreConstant.CONF_PATH`.
#[must_use]
pub fn conf_path(home: impl AsRef<Path>) -> PathBuf {
    home.as_ref().join("conf").join("core.json")
}

/// Returns `<home>/plugin`, matching `CoreConstant.PLUGIN_HOME`.
#[must_use]
pub fn plugin_home(home: impl AsRef<Path>) -> PathBuf {
    home.as_ref().join("plugin")
}

/// Returns `<home>/plugin/reader`, matching `CoreConstant.PLUGIN_READER_HOME`.
#[must_use]
pub fn plugin_reader_home(home: impl AsRef<Path>) -> PathBuf {
    plugin_home(home).join("reader")
}

/// Returns `<home>/plugin/writer`, matching `CoreConstant.PLUGIN_WRITER_HOME`.
#[must_use]
pub fn plugin_writer_home(home: impl AsRef<Path>) -> PathBuf {
    plugin_home(home).join("writer")
}

/// Returns `<home>/local_storage/transformer`, matching `CoreConstant.STORAGE_TRANSFORMER_HOME`.
#[must_use]
pub fn storage_transformer_home(home: impl AsRef<Path>) -> PathBuf {
    home.as_ref().join("local_storage").join("transformer")
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    #[test]
    fn core_constant_paths_match_java_verbatim() {
        assert_eq!(
            CORE_CONTAINER_TASK_GROUP_CHANNEL,
            "core.container.taskGroup.channel"
        );
        assert_eq!(
            CORE_CONTAINER_JOB_REPORT_INTERVAL,
            "core.container.job.reportInterval"
        );
        assert_eq!(
            CORE_CONTAINER_JOB_SLEEP_INTERVAL,
            "core.container.job.sleepInterval"
        );
        assert_eq!(CORE_CONTAINER_TASK_GROUP_ID, "core.container.taskGroup.id");
        assert_eq!(
            CORE_CONTAINER_TASK_FAIL_OVER_MAX_RETRY_TIMES,
            "core.container.task.failOver.maxRetryTimes"
        );
        assert_eq!(
            CORE_CONTAINER_TASK_FAIL_OVER_RETRY_INTERVAL_IN_MSEC,
            "core.container.task.failOver.retryIntervalInMsec"
        );
        assert_eq!(
            CORE_CONTAINER_TASK_FAIL_OVER_MAX_WAIT_IN_MSEC,
            "core.container.task.failOver.maxWaitInMsec"
        );
        assert_eq!(CORE_CONTAINER_TASK_CONFIGS, "core.container.taskConfigs");
        assert_eq!(CORE_SERVER_ADDRESS, "core.server.address");
        assert_eq!(CORE_SERVER_TIMEOUT_SEC, "core.server.timeout");
        assert_eq!(
            CORE_TRANSPORT_CHANNEL_CAPACITY_BYTE,
            "core.transport.channel.byteCapacity"
        );
        assert_eq!(
            CORE_TRANSPORT_CHANNEL_FLOW_CONTROL_INTERVAL,
            "core.transport.channel.flowControlInterval"
        );
        assert_eq!(
            CORE_STATISTICS_COLLECTOR_PLUGIN_MAX_DIRTY_NUMBER,
            "core.statistics.collector.plugin.maxDirtyNumber"
        );
        assert_eq!(JOB_CONTENT_READER_NAME, "job.content.reader.name");
        assert_eq!(
            JOB_CONTENT_READER_PARAMETER_CONNECTION,
            "job.content.reader.parameter.connection"
        );
        assert_eq!(
            JOB_SETTING_ERROR_LIMIT_RECORD,
            "job.setting.errorLimit.record"
        );
        assert_eq!(
            JOB_SETTING_ERROR_LIMIT_PERCENTAGE,
            "job.setting.errorLimit.percentage"
        );
        assert_eq!(JOB_SETTING_DRY_RUN, "job.setting.dryRun");
        assert_eq!(JOB_CONTENT_WRITER_PATH, "job.content.writer.parameter.path");
        assert_eq!(TRANSFORMER_PARAMETER_CODE_FILE, "parameter.codeFile");
        assert_eq!(TASK_ID, "taskId");
        assert_eq!(HOME_PROPERTY, "addax.home");
    }

    #[test]
    fn home_path_builders_compose_subpaths_cleanly() {
        let home = PathBuf::from("/opt/addax");
        assert_eq!(conf_path(&home), PathBuf::from("/opt/addax/conf/core.json"));
        assert_eq!(plugin_home(&home), PathBuf::from("/opt/addax/plugin"));
        assert_eq!(
            plugin_reader_home(&home),
            PathBuf::from("/opt/addax/plugin/reader")
        );
        assert_eq!(
            plugin_writer_home(&home),
            PathBuf::from("/opt/addax/plugin/writer")
        );
        assert_eq!(
            storage_transformer_home(&home),
            PathBuf::from("/opt/addax/local_storage/transformer")
        );
    }
}
