//! Dirty-record threshold checker mirroring `com.wgzhao.addax.core.util.ErrorRecordChecker`.

use rdx_config::Configuration;
use rdx_core_types::core_constant::{
    JOB_SETTING_ERROR_LIMIT_PERCENTAGE, JOB_SETTING_ERROR_LIMIT_RECORD,
};
use rdx_core_types::{AddaxException, ErrorCode};

use crate::communication::Communication;
use crate::from_config_error;

/// Checks whether a job or task has exceeded configured dirty-record thresholds.
///
/// Exact Addax precedence and semantics:
/// 1. `percentage_limit` (if present) is validated to lie in `[0.0, 1.0]` **before** checking `record_limit`.
/// 2. `record_limit` (if present) is validated to be `>= 0` and **disables** `percentage_limit` (`record` takes precedence over `percentage`).
/// 3. If neither is set (`None`, `None`), dirty-record checking is completely disabled (unlimited).
/// 4. Threshold breaches are strict `>` (`actual > limit`) and throw [`ErrorCode::OverLimitError`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ErrorRecordChecker {
    record_limit: Option<i64>,
    percentage_limit: Option<f64>,
}

impl ErrorRecordChecker {
    /// Creates an [`ErrorRecordChecker`] with optional record count and percentage limits.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::IllegalValue`] if `percentage_limit` is outside `[0.0, 1.0]`
    /// (or NaN) or if `record_limit` is negative.
    pub fn new(
        record_limit: Option<i64>,
        mut percentage_limit: Option<f64>,
    ) -> Result<Self, AddaxException> {
        if let Some(pct) = percentage_limit
            && !(0.0..=1.0).contains(&pct)
        {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                "The dirty data percentage limit should be between 0.0 and 1.0",
            ));
        }

        if let Some(rec) = record_limit {
            if rec < 0 {
                return Err(AddaxException::new(
                    ErrorCode::IllegalValue,
                    "The number of dirty data records now greater than zero",
                ));
            }
            // record takes precedence over percentage
            percentage_limit = None;
        }

        Ok(Self {
            record_limit,
            percentage_limit,
        })
    }

    /// Reads `job.setting.errorLimit.record` and `job.setting.errorLimit.percentage` from `config`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if config keys are malformed or out of valid bounds.
    pub fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let record_limit = config
            .get_long(JOB_SETTING_ERROR_LIMIT_RECORD)
            .map_err(from_config_error)?;
        let percentage_limit = config
            .get_double(JOB_SETTING_ERROR_LIMIT_PERCENTAGE)
            .map_err(from_config_error)?;
        Self::new(record_limit, percentage_limit)
    }

    /// Returns `true` if a record count limit is active.
    #[must_use]
    pub const fn has_record_limit(&self) -> bool {
        self.record_limit.is_some()
    }

    /// Returns the active record limit, if any.
    #[must_use]
    pub const fn record_limit(&self) -> Option<i64> {
        self.record_limit
    }

    /// Returns the active percentage limit (`[0.0, 1.0]`), if any (always `None` when `record_limit` is set).
    #[must_use]
    pub const fn percentage_limit(&self) -> Option<f64> {
        self.percentage_limit
    }

    /// Checks an explicit dirty record count against `record_limit`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::OverLimitError`] with the exact Addax message when `error_number > limit`.
    pub fn check_record_limit(&self, error_number: i64) -> Result<(), AddaxException> {
        let Some(limit) = self.record_limit else {
            return Ok(());
        };
        if limit < error_number {
            return Err(AddaxException::as_addax_exception(
                ErrorCode::OverLimitError,
                format!(
                    "The number of dirty data records did not pass the check. The limit is [{limit}] records, but [{error_number}] records were actually captured."
                ),
            ));
        }
        Ok(())
    }

    /// Checks the aggregated dirty record count in `communication` against `record_limit`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::OverLimitError`] when `communication.total_error_records() > limit`.
    pub fn check_record_limit_comm(
        &self,
        communication: &Communication,
    ) -> Result<(), AddaxException> {
        if self.record_limit.is_none() {
            return Ok(());
        }
        self.check_record_limit(communication.total_error_records())
    }

    /// Checks the dirty record percentage (`total_error_records / total_read_records`) against
    /// `percentage_limit`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::OverLimitError`] when `total > 0` and `(error / total) > percentage_limit`.
    pub fn check_percentage_limit(
        &self,
        communication: &Communication,
    ) -> Result<(), AddaxException> {
        let Some(limit) = self.percentage_limit else {
            return Ok(());
        };
        let total = communication.total_read_records();
        let error = communication.total_error_records();
        if total > 0 {
            let actual = (error as f64) / (total as f64);
            if actual > limit {
                return Err(AddaxException::as_addax_exception(
                    ErrorCode::OverLimitError,
                    format!(
                        "The dirty data percentage check failed. The limit is [{limit:.6}], but [{actual:.6}] was actually captured"
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Runs both record-count and percentage limit checks against `communication`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::OverLimitError`] if either active limit is exceeded.
    pub fn check_limit(&self, communication: &Communication) -> Result<(), AddaxException> {
        self.check_record_limit_comm(communication)?;
        self.check_percentage_limit(communication)
    }
}
