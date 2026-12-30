//! Task lifecycle state machine ported from `com.wgzhao.addax.core.meta`.
//!
//! Includes [`State`] (`State.java`) and [`TaskState`] (`TaskState.java`).

use std::fmt;
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::error::AddaxException;

/// Error returned when parsing a [`State`] from a string fails.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("unknown task state: '{0}'")]
pub struct ParseStateError(pub String);

/// The status of a task, or of an aggregate of tasks.
///
/// The transition rules and merge priority live in [`TaskState`].
/// Ported from `com.wgzhao.addax.core.meta.State`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum State {
    /// Task is currently running (`value = 30`).
    Running = 30,
    /// Task failed (`value = 60`).
    Failed = 60,
    /// Task completed successfully (`value = 70`).
    Succeeded = 70,
}

impl State {
    /// All [`State`] variants in Java declaration order.
    pub const ALL: [Self; 3] = [Self::Running, Self::Failed, Self::Succeeded];

    /// Returns the numeric code matching Java `State.value()`.
    #[must_use]
    pub const fn value(self) -> i32 {
        self as i32
    }

    /// Converts an Addax numeric state value (`30`, `60`, `70`) back to [`State`].
    #[must_use]
    pub const fn from_value(value: i32) -> Option<Self> {
        match value {
            30 => Some(Self::Running),
            60 => Some(Self::Failed),
            70 => Some(Self::Succeeded),
            _ => None,
        }
    }

    /// Returns the canonical uppercase name matching Java `State.toString()`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "RUNNING",
            Self::Failed => "FAILED",
            Self::Succeeded => "SUCCEEDED",
        }
    }

    /// Returns `true` if the state is [`State::Running`].
    #[must_use]
    pub const fn is_running(self) -> bool {
        matches!(self, Self::Running)
    }

    /// Returns `true` if the state is [`State::Failed`].
    #[must_use]
    pub const fn is_failed(self) -> bool {
        matches!(self, Self::Failed)
    }

    /// Returns `true` if the state is [`State::Succeeded`].
    #[must_use]
    pub const fn is_succeeded(self) -> bool {
        matches!(self, Self::Succeeded)
    }

    /// Returns `true` if the state is terminal ([`State::Succeeded`] or [`State::Failed`]).
    #[must_use]
    pub const fn is_finished(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed)
    }

    /// Parses a [`State`] case-insensitively on ASCII.
    ///
    /// # Errors
    ///
    /// Returns [`ParseStateError`] if `value` does not match any state name.
    pub fn from_str_ignore_ascii_case(value: &str) -> Result<Self, ParseStateError> {
        if value.eq_ignore_ascii_case("RUNNING") {
            Ok(Self::Running)
        } else if value.eq_ignore_ascii_case("FAILED") {
            Ok(Self::Failed)
        } else if value.eq_ignore_ascii_case("SUCCEEDED") {
            Ok(Self::Succeeded)
        } else {
            Err(ParseStateError(value.to_owned()))
        }
    }

    /// Merge priority: `FAILED (2) > RUNNING (1) > SUCCEEDED (0)`.
    ///
    /// Matches `TaskState.priority(State)` in Java, which deliberately does not
    /// use `State.value()`.
    #[must_use]
    const fn merge_priority(self) -> u8 {
        match self {
            Self::Failed => 2,
            Self::Running => 1,
            Self::Succeeded => 0,
        }
    }
}

impl fmt::Display for State {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for State {
    type Err = ParseStateError;

    /// Parses the exact uppercase Java enum name (`RUNNING`, `FAILED`, `SUCCEEDED`).
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "RUNNING" => Ok(Self::Running),
            "FAILED" => Ok(Self::Failed),
            "SUCCEEDED" => Ok(Self::Succeeded),
            _ => Err(ParseStateError(s.to_owned())),
        }
    }
}

/// Immutable lifecycle value of a task or aggregate of tasks:
/// `(status, failure, changed_at)`.
///
/// Ported from `com.wgzhao.addax.core.meta.TaskState`, preserving all algebraic invariants:
/// - **`FAILED` is absorbing**: calling [`TaskState::succeeded`] on a failed state keeps `FAILED`.
/// - **First failure wins**: once a failure cause is recorded, later failures or merges keep it.
/// - **[`TaskState::EMPTY`] is the identity of [`TaskState::merge`]**: folding an empty set of
///   tasks yields `SUCCEEDED` with timestamp `0`, and merging `EMPTY` with any state yields that
///   state.
#[derive(Debug, Clone)]
pub struct TaskState {
    status: State,
    failure: Option<AddaxException>,
    changed_at: i64,
}

impl TaskState {
    /// Identity element for [`TaskState::merge`], covering no tasks (`SUCCEEDED`, no failure, `0`).
    ///
    /// Matches `TaskState.EMPTY` in Java.
    pub const EMPTY: Self = Self {
        status: State::Succeeded,
        failure: None,
        changed_at: 0,
    };

    /// Creates a new `RUNNING` state stamped with the current epoch time in milliseconds.
    ///
    /// Matches `TaskState.running()`.
    #[must_use]
    pub fn running() -> Self {
        Self::running_at(current_time_millis())
    }

    /// Creates a new `RUNNING` state with an explicit millisecond timestamp.
    #[must_use]
    pub const fn running_at(changed_at: i64) -> Self {
        Self {
            status: State::Running,
            failure: None,
            changed_at,
        }
    }

    /// Transitions to `SUCCEEDED` stamped with the current time, unless already `FAILED`.
    ///
    /// Matches `TaskState.succeeded()`.
    #[must_use]
    pub fn succeeded(&self) -> Self {
        self.succeeded_at(current_time_millis())
    }

    /// Transitions to `SUCCEEDED` with an explicit timestamp, unless already `FAILED`.
    #[must_use]
    pub fn succeeded_at(&self, changed_at: i64) -> Self {
        if self.status == State::Failed {
            return self.clone();
        }
        Self {
            status: State::Succeeded,
            failure: self.failure.clone(),
            changed_at,
        }
    }

    /// Transitions to `FAILED` stamped with the current time, keeping the first failure cause.
    ///
    /// Matches `TaskState.failed(Throwable)`.
    #[must_use]
    pub fn failed(&self, cause: Option<AddaxException>) -> Self {
        self.failed_at(cause, current_time_millis())
    }

    /// Transitions to `FAILED` with an explicit timestamp, keeping the first failure cause.
    #[must_use]
    pub fn failed_at(&self, cause: Option<AddaxException>, changed_at: i64) -> Self {
        Self {
            status: State::Failed,
            failure: self.failure.clone().or(cause),
            changed_at,
        }
    }

    /// Records a failure cause without changing `status` or `changed_at`.
    ///
    /// If a failure is already recorded or `cause` is `None`, returns `self.clone()`.
    /// Matches `TaskState.recordFailure(Throwable)`.
    #[must_use]
    pub fn record_failure(&self, cause: Option<AddaxException>) -> Self {
        if self.failure.is_some() || cause.is_none() {
            return self.clone();
        }
        Self {
            status: self.status,
            failure: cause,
            changed_at: self.changed_at,
        }
    }

    /// Combines this state with `other`: the more severe status wins
    /// (`FAILED > RUNNING > SUCCEEDED`), the first recorded failure cause is kept
    /// (left-biased), and `changed_at` takes the maximum.
    ///
    /// Matches `TaskState.merge(TaskState)`.
    #[must_use]
    pub fn merge(&self, other: Option<&Self>) -> Self {
        let Some(other) = other else {
            return self.clone();
        };

        let status = if other.status.merge_priority() > self.status.merge_priority() {
            other.status
        } else {
            self.status
        };
        let failure = self.failure.clone().or_else(|| other.failure.clone());
        let changed_at = self.changed_at.max(other.changed_at);

        Self {
            status,
            failure,
            changed_at,
        }
    }

    /// Returns the current [`State`].
    #[must_use]
    pub const fn status(&self) -> State {
        self.status
    }

    /// Returns the first recorded failure cause, if any.
    #[must_use]
    pub const fn failure(&self) -> Option<&AddaxException> {
        self.failure.as_ref()
    }

    /// Returns the millisecond epoch timestamp when this status took effect.
    #[must_use]
    pub const fn changed_at(&self) -> i64 {
        self.changed_at
    }

    /// Returns `true` if the task is finished (`SUCCEEDED` or `FAILED`).
    #[must_use]
    pub const fn is_finished(&self) -> bool {
        self.status.is_finished()
    }

    /// Returns `true` if the task is currently `RUNNING`.
    #[must_use]
    pub const fn is_running(&self) -> bool {
        self.status.is_running()
    }

    /// Returns `true` if the task is `SUCCEEDED`.
    #[must_use]
    pub const fn is_succeeded(&self) -> bool {
        self.status.is_succeeded()
    }

    /// Returns `true` if the task is `FAILED`.
    #[must_use]
    pub const fn is_failed(&self) -> bool {
        self.status.is_failed()
    }
}

impl fmt::Display for TaskState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.failure {
            None => write!(f, "{}", self.status),
            Some(err) => write!(f, "{}(AddaxException: {err})", self.status),
        }
    }
}

fn current_time_millis() -> i64 {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorCode;

    fn assert_serde<T: Serialize + for<'de> Deserialize<'de>>() {}

    #[test]
    fn state_numeric_values_strings_and_predicates() {
        assert_serde::<State>();
        assert_eq!(
            State::ALL,
            [State::Running, State::Failed, State::Succeeded]
        );

        assert_eq!(State::Running.value(), 30);
        assert_eq!(State::Failed.value(), 60);
        assert_eq!(State::Succeeded.value(), 70);

        assert_eq!(State::from_value(30), Some(State::Running));
        assert_eq!(State::from_value(60), Some(State::Failed));
        assert_eq!(State::from_value(70), Some(State::Succeeded));
        assert_eq!(State::from_value(0), None);
        assert_eq!(State::from_value(10), None);

        assert!(State::Running.is_running());
        assert!(!State::Running.is_finished());
        assert!(!State::Running.is_failed());
        assert!(!State::Running.is_succeeded());

        assert!(State::Failed.is_failed());
        assert!(State::Failed.is_finished());
        assert!(!State::Failed.is_running());
        assert!(!State::Failed.is_succeeded());

        assert!(State::Succeeded.is_succeeded());
        assert!(State::Succeeded.is_finished());
        assert!(!State::Succeeded.is_running());
        assert!(!State::Succeeded.is_failed());

        for (state, name) in [
            (State::Running, "RUNNING"),
            (State::Failed, "FAILED"),
            (State::Succeeded, "SUCCEEDED"),
        ] {
            assert_eq!(state.as_str(), name);
            assert_eq!(state.to_string(), name);
            assert_eq!(State::from_str(name), Ok(state));
            assert_eq!(
                State::from_str_ignore_ascii_case(&name.to_ascii_lowercase()),
                Ok(state)
            );
        }
    }

    #[test]
    fn state_parsing_case_sensitivity_and_invalid() {
        assert_eq!(
            State::from_str("running"),
            Err(ParseStateError("running".to_owned()))
        );
        assert_eq!(
            State::from_str("WAITING"),
            Err(ParseStateError("WAITING".to_owned()))
        );
        assert_eq!(
            State::from_str("KILLED"),
            Err(ParseStateError("KILLED".to_owned()))
        );
        assert_eq!(
            State::from_str_ignore_ascii_case("unknown"),
            Err(ParseStateError("unknown".to_owned()))
        );
        assert_eq!(
            ParseStateError("BAD".to_owned()).to_string(),
            "unknown task state: 'BAD'"
        );
    }

    #[test]
    fn task_state_empty_is_merge_identity() {
        assert_eq!(TaskState::EMPTY.status(), State::Succeeded);
        assert!(TaskState::EMPTY.failure().is_none());
        assert_eq!(TaskState::EMPTY.changed_at(), 0);
        assert!(TaskState::EMPTY.is_finished());
        assert!(TaskState::EMPTY.is_succeeded());
        assert_eq!(TaskState::EMPTY.to_string(), "SUCCEEDED");

        let running = TaskState::running_at(1_000);
        let merged_lr = TaskState::EMPTY.merge(Some(&running));
        let merged_rl = running.merge(Some(&TaskState::EMPTY));
        assert_eq!(merged_lr.status(), State::Running);
        assert_eq!(merged_lr.changed_at(), 1_000);
        assert_eq!(merged_rl.status(), State::Running);
        assert_eq!(merged_rl.changed_at(), 1_000);

        let err = AddaxException::new(ErrorCode::RuntimeError, "boom");
        let failed = running.failed_at(Some(err), 2_000);
        let merged_fail = TaskState::EMPTY.merge(Some(&failed));
        assert_eq!(merged_fail.status(), State::Failed);
        assert_eq!(merged_fail.changed_at(), 2_000);
        assert_eq!(
            merged_fail.failure().map(AddaxException::message),
            Some("boom")
        );
    }

    #[test]
    fn task_state_failed_is_absorbing_and_first_cause_wins() {
        let running = TaskState::running_at(100);
        let first = AddaxException::new(ErrorCode::IoError, "disk full");
        let second = AddaxException::new(ErrorCode::ShutDownTask, "interrupted");

        let failed1 = running.failed_at(Some(first), 200);
        assert!(failed1.is_failed());
        assert!(failed1.is_finished());
        assert_eq!(failed1.changed_at(), 200);
        assert_eq!(failed1.to_string(), "FAILED(AddaxException: disk full)");

        // succeeded() on FAILED is a no-op (keeps FAILED and original timestamp)
        let after_succeed = failed1.succeeded_at(300);
        assert_eq!(after_succeed.status(), State::Failed);
        assert_eq!(after_succeed.changed_at(), 200);
        assert_eq!(
            after_succeed.failure().map(AddaxException::message),
            Some("disk full")
        );

        // second failed() keeps first failure cause but updates changed_at
        let failed2 = failed1.failed_at(Some(second), 400);
        assert_eq!(failed2.status(), State::Failed);
        assert_eq!(failed2.changed_at(), 400);
        assert_eq!(
            failed2.failure().map(AddaxException::message),
            Some("disk full")
        );

        // failed without cause is representable
        let failed_none = running.failed_at(None, 250);
        assert_eq!(failed_none.status(), State::Failed);
        assert!(failed_none.failure().is_none());
        assert_eq!(failed_none.to_string(), "FAILED");
    }

    #[test]
    fn task_state_record_failure_preserves_status_and_timestamp() {
        let running = TaskState::running_at(500);
        let cause1 = AddaxException::new(ErrorCode::ConnectError, "timeout");
        let cause2 = AddaxException::new(ErrorCode::RuntimeError, "later");

        let recorded = running.record_failure(Some(cause1));
        assert_eq!(recorded.status(), State::Running);
        assert_eq!(recorded.changed_at(), 500);
        assert_eq!(
            recorded.failure().map(AddaxException::message),
            Some("timeout")
        );

        // Subsequent record_failure does not overwrite existing cause
        let recorded2 = recorded.record_failure(Some(cause2));
        assert_eq!(
            recorded2.failure().map(AddaxException::message),
            Some("timeout")
        );

        // record_failure(None) is a no-op
        let no_op = running.record_failure(None);
        assert!(no_op.failure().is_none());

        // succeeded() preserves previously recorded failure cause
        let done = recorded.succeeded_at(600);
        assert_eq!(done.status(), State::Succeeded);
        assert_eq!(done.changed_at(), 600);
        assert_eq!(done.failure().map(AddaxException::message), Some("timeout"));
    }

    #[test]
    fn task_state_merge_priority_and_left_biased_failure() {
        let s_ok = TaskState::running_at(100).succeeded_at(150);
        let s_run = TaskState::running_at(200);
        let s_fail_a = TaskState::running_at(100).failed_at(
            Some(AddaxException::new(ErrorCode::ExecuteFail, "first error")),
            120,
        );
        let s_fail_b = TaskState::running_at(100).failed_at(
            Some(AddaxException::new(ErrorCode::IoError, "second error")),
            300,
        );

        // merge(None) returns self
        let same = s_run.merge(None);
        assert_eq!(same.status(), State::Running);
        assert_eq!(same.changed_at(), 200);

        // RUNNING outranks SUCCEEDED
        let run_vs_ok = s_ok.merge(Some(&s_run));
        assert_eq!(run_vs_ok.status(), State::Running);
        assert_eq!(run_vs_ok.changed_at(), 200);

        // FAILED outranks RUNNING and SUCCEEDED
        let fail_vs_run = s_run.merge(Some(&s_fail_a));
        assert_eq!(fail_vs_run.status(), State::Failed);
        assert_eq!(fail_vs_run.changed_at(), 200);
        assert_eq!(
            fail_vs_run.failure().map(AddaxException::message),
            Some("first error")
        );

        // Left-biased failure cause when both sides have failures
        let both_failed = s_fail_a.merge(Some(&s_fail_b));
        assert_eq!(both_failed.status(), State::Failed);
        assert_eq!(both_failed.changed_at(), 300);
        assert_eq!(
            both_failed.failure().map(AddaxException::message),
            Some("first error")
        );
    }

    #[test]
    fn task_state_wall_clock_constructors_produce_non_negative_timestamps() {
        let running = TaskState::running();
        assert!(running.is_running());
        assert!(running.changed_at() >= 0);

        let done = running.succeeded();
        assert!(done.is_succeeded());
        assert!(done.changed_at() >= running.changed_at());

        let failed = running.failed(None);
        assert!(failed.is_failed());
        assert!(failed.changed_at() >= running.changed_at());
    }
}
