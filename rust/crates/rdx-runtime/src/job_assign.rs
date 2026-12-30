//! Fair round-robin task assignment and channel quota distribution mirroring
//! `com.wgzhao.addax.core.container.util.JobAssignUtil` and `TaskConfig`.

use std::collections::VecDeque;

use rdx_config::Configuration;
use rdx_core_types::core_constant::{
    CORE_CONTAINER_TASK_GROUP_CHANNEL, CORE_CONTAINER_TASK_GROUP_ID,
};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::TransformerConfig;
use serde_json::json;

use crate::{RuntimeResult, from_config_error};

/// Key inside reader/writer `parameter` marking a physical resource (host/table/db)
/// for load-balanced striping across task groups.
pub const LOAD_BALANCE_RESOURCE_MARK: &str = "loadBalanceResourceMark";

/// Paired 1:1 reader/writer task slice created by `JobContainer::split`.
#[derive(Debug, Clone)]
pub struct TaskConfig {
    /// Zero-based sequential task identifier (`0..N`).
    pub task_id: usize,
    /// Reader plugin name.
    pub reader_name: String,
    /// Reader task slice parameter configuration.
    pub reader_parameter: Configuration,
    /// Writer plugin name.
    pub writer_name: String,
    /// Writer task slice parameter configuration.
    pub writer_parameter: Configuration,
    /// Job-level transformer pipeline configurations applied to every task.
    pub transformers: Vec<TransformerConfig>,
}

impl TaskConfig {
    /// Returns the reader's `loadBalanceResourceMark`, if non-blank.
    #[must_use]
    pub fn reader_resource_mark(&self) -> Option<String> {
        self.reader_parameter
            .get_string(LOAD_BALANCE_RESOURCE_MARK)
            .ok()
            .flatten()
            .filter(|s| !s.trim().is_empty())
    }

    /// Returns the writer's `loadBalanceResourceMark`, if non-blank.
    #[must_use]
    pub fn writer_resource_mark(&self) -> Option<String> {
        self.writer_parameter
            .get_string(LOAD_BALANCE_RESOURCE_MARK)
            .ok()
            .flatten()
            .filter(|s| !s.trim().is_empty())
    }
}

/// Execution unit assigned to a single `TaskGroupContainer`.
#[derive(Debug, Clone)]
pub struct TaskGroupConfig {
    /// Zero-based task group identifier (`core.container.taskGroup.id`).
    pub task_group_id: usize,
    /// Number of concurrent channels allocated to this task group (`core.container.taskGroup.channel`).
    pub channel_number: usize,
    /// Tasks assigned to this task group.
    pub tasks: Vec<TaskConfig>,
    /// Merged configuration clone with `taskGroup.id` and `taskGroup.channel` populated.
    pub config: Configuration,
}

/// Fair round-robin task distributor mirroring `com.wgzhao.addax.core.container.util.JobAssignUtil`.
pub struct JobAssignUtil;

impl JobAssignUtil {
    /// Distributes `tasks` and `channel_number` channels fairly across
    /// `ceil(channel_number / channels_per_task_group)` task groups using column-major
    /// round-robin striping over `loadBalanceResourceMark` buckets.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::IllegalValue`] if `tasks` is empty, `channel_number == 0`,
    /// or `channels_per_task_group == 0`.
    pub fn assign_fairly(
        job_config: &Configuration,
        tasks: &[TaskConfig],
        channel_number: usize,
        channels_per_task_group: usize,
    ) -> RuntimeResult<Vec<TaskGroupConfig>> {
        if tasks.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                "The `job.content` is empty",
            ));
        }
        if channel_number == 0 || channels_per_task_group == 0 {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                "channelNumber and channelsPerTaskGroup must be positive numbers.",
            ));
        }

        let task_group_number = channel_number.div_ceil(channels_per_task_group);

        let mut reader_buckets: Vec<(Option<String>, VecDeque<usize>)> = Vec::new();
        let mut writer_buckets: Vec<(Option<String>, VecDeque<usize>)> = Vec::new();

        for (idx, task) in tasks.iter().enumerate() {
            push_bucket(&mut reader_buckets, task.reader_resource_mark(), idx);
            push_bucket(&mut writer_buckets, task.writer_resource_mark(), idx);
        }

        // Choose the side with more distinct resource buckets; break ties in favor of reader.
        let mut chosen_buckets = if reader_buckets.len() >= writer_buckets.len() {
            reader_buckets
        } else {
            writer_buckets
        };

        let max_bucket_len = chosen_buckets
            .iter()
            .map(|(_, q)| q.len())
            .max()
            .unwrap_or(0);

        let mut group_tasks: Vec<Vec<TaskConfig>> = vec![Vec::new(); task_group_number];
        let mut group_cursor = 0usize;

        for _ in 0..max_bucket_len {
            for (_, queue) in &mut chosen_buckets {
                if let Some(task_idx) = queue.pop_front() {
                    group_tasks[group_cursor % task_group_number].push(tasks[task_idx].clone());
                    group_cursor += 1;
                }
            }
        }

        // Fair channel quota distribution: first `rem` groups get `avg + 1`, rest get `avg`.
        let avg_channels = channel_number / task_group_number;
        let rem_channels = channel_number % task_group_number;

        let mut result = Vec::with_capacity(task_group_number);
        for (group_id, assigned_tasks) in group_tasks.into_iter().enumerate() {
            let group_channels = if group_id < rem_channels {
                avg_channels + 1
            } else {
                avg_channels
            };
            let mut tg_conf = job_config.clone();
            let _ = tg_conf
                .set(CORE_CONTAINER_TASK_GROUP_ID, json!(group_id))
                .map_err(from_config_error)?;
            let _ = tg_conf
                .set(CORE_CONTAINER_TASK_GROUP_CHANNEL, json!(group_channels))
                .map_err(from_config_error)?;

            result.push(TaskGroupConfig {
                task_group_id: group_id,
                channel_number: group_channels,
                tasks: assigned_tasks,
                config: tg_conf,
            });
        }

        Ok(result)
    }
}

fn push_bucket(
    buckets: &mut Vec<(Option<String>, VecDeque<usize>)>,
    key: Option<String>,
    task_idx: usize,
) {
    if let Some((_, queue)) = buckets.iter_mut().find(|(k, _)| *k == key) {
        queue.push_back(task_idx);
    } else {
        let mut queue = VecDeque::new();
        queue.push_back(task_idx);
        buckets.push((key, queue));
    }
}
