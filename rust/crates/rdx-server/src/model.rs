//! Data models for HTTP task submission, status inspection, and cancellation.

use std::collections::HashMap;
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Lifecycle state of a managed server task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TaskStatus {
    /// Accepted and queued waiting for an execution slot.
    Pending,
    /// Currently executing in a worker thread.
    Running,
    /// Completed without error.
    Succeeded,
    /// Terminated with an execution error.
    Failed,
    /// Cancelled before or during execution.
    Cancelled,
}

impl TaskStatus {
    /// Returns `true` if the task has reached a final state.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

impl fmt::Display for TaskStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Pending => "Pending",
            Self::Running => "Running",
            Self::Succeeded => "Succeeded",
            Self::Failed => "Failed",
            Self::Cancelled => "Cancelled",
        };
        f.write_str(label)
    }
}

/// JSON-serializable snapshot of a task's metadata and current execution status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskInfo {
    /// Unique identifier assigned when the task was submitted.
    pub task_id: String,
    /// Current lifecycle status.
    pub status: TaskStatus,
    /// RFC 3339 UTC timestamp when the task was submitted.
    pub submit_time: String,
    /// RFC 3339 UTC timestamp when execution began.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time: Option<String>,
    /// RFC 3339 UTC timestamp when the task finished or was cancelled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_time: Option<String>,
    /// Optional error or cancellation detail.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Key-value parameters associated with the submission.
    #[serde(default)]
    pub params: HashMap<String, String>,
}

/// JSON wrapper payload accepted by `POST /api/submit`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmitRequest {
    /// Job definition as either a JSON object/array or a raw JSON/YAML string.
    pub job: Value,
    /// Optional key-value parameters passed to the job executor.
    #[serde(default)]
    pub params: HashMap<String, String>,
    /// Optional explicit format hint (`"json"` or `"yaml"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
}

/// Response returned when a task is accepted for asynchronous execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmitResult {
    /// Unique identifier for polling or cancelling the task.
    pub task_id: String,
    /// Initial task status at submission time.
    pub status: TaskStatus,
}

/// JSON body accepted by `POST /api/cancel` as an alternative to `?taskId=...`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CancelRequest {
    /// Identifier of the task to cancel.
    pub task_id: String,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn task_info_serializes_with_camel_case_fields() {
        let mut params = HashMap::new();
        params.insert("env".to_owned(), "prod".to_owned());

        let info = TaskInfo {
            task_id: "task-1".to_owned(),
            status: TaskStatus::Succeeded,
            submit_time: "2026-01-01T00:00:00Z".to_owned(),
            start_time: Some("2026-01-01T00:00:01Z".to_owned()),
            end_time: Some("2026-01-01T00:00:02Z".to_owned()),
            error: None,
            params,
        };

        let value = serde_json::to_value(&info).expect("serialize TaskInfo");
        assert_eq!(value["taskId"], json!("task-1"));
        assert_eq!(value["status"], json!("Succeeded"));
        assert_eq!(value["submitTime"], json!("2026-01-01T00:00:00Z"));
        assert_eq!(value["startTime"], json!("2026-01-01T00:00:01Z"));
        assert_eq!(value["endTime"], json!("2026-01-01T00:00:02Z"));
        assert!(value.get("error").is_none());
        assert_eq!(value["params"]["env"], json!("prod"));

        let decoded: TaskInfo = serde_json::from_value(value).expect("deserialize TaskInfo");
        assert_eq!(decoded, info);
    }

    #[test]
    fn submit_result_round_trips() {
        let result = SubmitResult {
            task_id: "task-42".to_owned(),
            status: TaskStatus::Pending,
        };
        let encoded = serde_json::to_string(&result).expect("serialize SubmitResult");
        assert!(encoded.contains("\"taskId\":\"task-42\""));
        assert!(encoded.contains("\"status\":\"Pending\""));
        let decoded: SubmitResult =
            serde_json::from_str(&encoded).expect("deserialize SubmitResult");
        assert_eq!(decoded, result);
    }
}
