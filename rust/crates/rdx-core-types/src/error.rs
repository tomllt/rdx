//! Error codes and exception model ported from Addax 6.x.
//!
//! Upstream Addax 6.5.2 consolidated legacy DataX `CommonErrorCode` and
//! `FrameworkErrorCode` into a single enum `com.wgzhao.addax.core.spi.ErrorCode`,
//! paired with `com.wgzhao.addax.core.exception.AddaxException`.

use std::error::Error;
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

/// Error returned when parsing an [`ErrorCode`] from a string fails.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown error code: '{0}'")]
pub struct ParseErrorCodeError(pub String);

/// Common error codes and their descriptions.
///
/// Ported verbatim from `com.wgzhao.addax.core.spi.ErrorCode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    /// `"1001"`: `"Missing required parameters"`.
    RequiredValue,
    /// `"1002"`: `"Illegal parameter value"`.
    IllegalValue,
    /// `"1003"`: `"Configuration error"`.
    ConfigError,

    /// `"2001"`: `"Permission denied"`.
    PermissionError,
    /// `"2002"`: `"Connection error"`.
    ConnectError,
    /// `"2003"`: `"Login error"`.
    LoginError,

    /// `"3001"`: `"Unsupported data type conversion"`.
    ConvertNotSupport,
    /// `"3002"`: `"Unsupported data type"`.
    NotSupportType,
    /// `"3003"`: `"Data type conversion overflow"`.
    ConvertOverFlow,
    /// `"3004"`: `"Encoding error"`.
    EncodingError,

    /// `"4002"`: `"Execution failed"`.
    ExecuteFail,
    /// `"4003"`: `"IO error"`.
    IoError,

    /// `"5001"`: `"Runtime error"`.
    RuntimeError,
    /// `"5003"`: `"Task shutdown"`.
    ShutDownTask,
    /// `"5004"`: `"Wait time exceeded"`.
    WaitTimeExceed,
    /// `"5005"`: `"Task hung expired"`.
    TaskHungExpired,

    /// `"6001"`: `"Plugins installation error"`.
    PluginInstallError,
    /// `"6002"`: `"Plugins initialization error"`.
    PluginInitError,
    /// `"6003"`: `"Over limit error"`.
    OverLimitError,
}

impl ErrorCode {
    /// All 19 [`ErrorCode`] variants in Java declaration order.
    pub const ALL: [Self; 19] = [
        Self::RequiredValue,
        Self::IllegalValue,
        Self::ConfigError,
        Self::PermissionError,
        Self::ConnectError,
        Self::LoginError,
        Self::ConvertNotSupport,
        Self::NotSupportType,
        Self::ConvertOverFlow,
        Self::EncodingError,
        Self::ExecuteFail,
        Self::IoError,
        Self::RuntimeError,
        Self::ShutDownTask,
        Self::WaitTimeExceed,
        Self::TaskHungExpired,
        Self::PluginInstallError,
        Self::PluginInitError,
        Self::OverLimitError,
    ];

    /// Returns the numeric string code matching Java `ErrorCode.getCode()`.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::RequiredValue => "1001",
            Self::IllegalValue => "1002",
            Self::ConfigError => "1003",
            Self::PermissionError => "2001",
            Self::ConnectError => "2002",
            Self::LoginError => "2003",
            Self::ConvertNotSupport => "3001",
            Self::NotSupportType => "3002",
            Self::ConvertOverFlow => "3003",
            Self::EncodingError => "3004",
            Self::ExecuteFail => "4002",
            Self::IoError => "4003",
            Self::RuntimeError => "5001",
            Self::ShutDownTask => "5003",
            Self::WaitTimeExceed => "5004",
            Self::TaskHungExpired => "5005",
            Self::PluginInstallError => "6001",
            Self::PluginInitError => "6002",
            Self::OverLimitError => "6003",
        }
    }

    /// Returns the exact description string matching Java `ErrorCode.getDescription()`.
    #[must_use]
    pub const fn description(self) -> &'static str {
        match self {
            Self::RequiredValue => "Missing required parameters",
            Self::IllegalValue => "Illegal parameter value",
            Self::ConfigError => "Configuration error",
            Self::PermissionError => "Permission denied",
            Self::ConnectError => "Connection error",
            Self::LoginError => "Login error",
            Self::ConvertNotSupport => "Unsupported data type conversion",
            Self::NotSupportType => "Unsupported data type",
            Self::ConvertOverFlow => "Data type conversion overflow",
            Self::EncodingError => "Encoding error",
            Self::ExecuteFail => "Execution failed",
            Self::IoError => "IO error",
            Self::RuntimeError => "Runtime error",
            Self::ShutDownTask => "Task shutdown",
            Self::WaitTimeExceed => "Wait time exceeded",
            Self::TaskHungExpired => "Task hung expired",
            Self::PluginInstallError => "Plugins installation error",
            Self::PluginInitError => "Plugins initialization error",
            Self::OverLimitError => "Over limit error",
        }
    }

    /// Returns the canonical Java enum constant name (e.g. `"REQUIRED_VALUE"`).
    #[must_use]
    pub const fn java_name(self) -> &'static str {
        match self {
            Self::RequiredValue => "REQUIRED_VALUE",
            Self::IllegalValue => "ILLEGAL_VALUE",
            Self::ConfigError => "CONFIG_ERROR",
            Self::PermissionError => "PERMISSION_ERROR",
            Self::ConnectError => "CONNECT_ERROR",
            Self::LoginError => "LOGIN_ERROR",
            Self::ConvertNotSupport => "CONVERT_NOT_SUPPORT",
            Self::NotSupportType => "NOT_SUPPORT_TYPE",
            Self::ConvertOverFlow => "CONVERT_OVER_FLOW",
            Self::EncodingError => "ENCODING_ERROR",
            Self::ExecuteFail => "EXECUTE_FAIL",
            Self::IoError => "IO_ERROR",
            Self::RuntimeError => "RUNTIME_ERROR",
            Self::ShutDownTask => "SHUT_DOWN_TASK",
            Self::WaitTimeExceed => "WAIT_TIME_EXCEED",
            Self::TaskHungExpired => "TASK_HUNG_EXPIRED",
            Self::PluginInstallError => "PLUGIN_INSTALL_ERROR",
            Self::PluginInitError => "PLUGIN_INIT_ERROR",
            Self::OverLimitError => "OVER_LIMIT_ERROR",
        }
    }

    /// Looks up an [`ErrorCode`] by its exact numeric code string (e.g. `"1001"`).
    #[must_use]
    pub fn from_code(code: &str) -> Option<Self> {
        match code {
            "1001" => Some(Self::RequiredValue),
            "1002" => Some(Self::IllegalValue),
            "1003" => Some(Self::ConfigError),
            "2001" => Some(Self::PermissionError),
            "2002" => Some(Self::ConnectError),
            "2003" => Some(Self::LoginError),
            "3001" => Some(Self::ConvertNotSupport),
            "3002" => Some(Self::NotSupportType),
            "3003" => Some(Self::ConvertOverFlow),
            "3004" => Some(Self::EncodingError),
            "4002" => Some(Self::ExecuteFail),
            "4003" => Some(Self::IoError),
            "5001" => Some(Self::RuntimeError),
            "5003" => Some(Self::ShutDownTask),
            "5004" => Some(Self::WaitTimeExceed),
            "5005" => Some(Self::TaskHungExpired),
            "6001" => Some(Self::PluginInstallError),
            "6002" => Some(Self::PluginInitError),
            "6003" => Some(Self::OverLimitError),
            _ => None,
        }
    }
}

impl fmt::Display for ErrorCode {
    /// Formats matching Java `ErrorCode.toString()`:
    /// `"Error code: <code>, Description: <description>"`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Error code: {}, Description: {}",
            self.code(),
            self.description()
        )
    }
}

impl FromStr for ErrorCode {
    type Err = ParseErrorCodeError;

    /// Parses either a numeric code (e.g. `"1001"`) or an exact Java enum constant name
    /// (e.g. `"REQUIRED_VALUE"`).
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if let Some(code) = Self::from_code(s) {
            return Ok(code);
        }
        match s {
            "REQUIRED_VALUE" => Ok(Self::RequiredValue),
            "ILLEGAL_VALUE" => Ok(Self::IllegalValue),
            "CONFIG_ERROR" => Ok(Self::ConfigError),
            "PERMISSION_ERROR" => Ok(Self::PermissionError),
            "CONNECT_ERROR" => Ok(Self::ConnectError),
            "LOGIN_ERROR" => Ok(Self::LoginError),
            "CONVERT_NOT_SUPPORT" => Ok(Self::ConvertNotSupport),
            "NOT_SUPPORT_TYPE" => Ok(Self::NotSupportType),
            "CONVERT_OVER_FLOW" => Ok(Self::ConvertOverFlow),
            "ENCODING_ERROR" => Ok(Self::EncodingError),
            "EXECUTE_FAIL" => Ok(Self::ExecuteFail),
            "IO_ERROR" => Ok(Self::IoError),
            "RUNTIME_ERROR" => Ok(Self::RuntimeError),
            "SHUT_DOWN_TASK" => Ok(Self::ShutDownTask),
            "WAIT_TIME_EXCEED" => Ok(Self::WaitTimeExceed),
            "TASK_HUNG_EXPIRED" => Ok(Self::TaskHungExpired),
            "PLUGIN_INSTALL_ERROR" => Ok(Self::PluginInstallError),
            "PLUGIN_INIT_ERROR" => Ok(Self::PluginInitError),
            "OVER_LIMIT_ERROR" => Ok(Self::OverLimitError),
            _ => Err(ParseErrorCodeError(s.to_owned())),
        }
    }
}

/// Core runtime exception type ported from `com.wgzhao.addax.core.exception.AddaxException`.
///
/// `Display` emits only `message` to match Java's `AddaxException.getMessage()` behavior
/// (which `Engine.main` logs verbatim). Use [`AddaxException::detailed_display`] when
/// structured `Code:[...], Description:[...]. - ...` formatting is desired.
#[derive(Debug, Clone)]
pub struct AddaxException {
    error_code: ErrorCode,
    message: String,
    cause: Option<Arc<dyn Error + Send + Sync + 'static>>,
}

/// Ergonomic Rust alias for [`AddaxException`].
pub type AddaxError = AddaxException;

impl AddaxException {
    /// Creates a new [`AddaxException`] with the given [`ErrorCode`] and message.
    ///
    /// Matches Java `new AddaxException(ErrorCode, String)`.
    #[must_use]
    pub fn new(error_code: ErrorCode, error_message: impl Into<String>) -> Self {
        Self {
            error_code,
            message: error_message.into(),
            cause: None,
        }
    }

    /// Creates a new [`AddaxException`] with an underlying cause.
    #[must_use]
    pub fn with_cause<E>(error_code: ErrorCode, error_message: impl Into<String>, cause: E) -> Self
    where
        E: Error + Send + Sync + 'static,
    {
        Self {
            error_code,
            message: error_message.into(),
            cause: Some(Arc::new(cause)),
        }
    }

    /// Creates an [`AddaxException`], falling back to `error_code.description()` if
    /// `message` is blank (empty or whitespace-only).
    ///
    /// Matches Java `AddaxException.asAddaxException(ErrorCode, String)`.
    #[must_use]
    pub fn as_addax_exception(error_code: ErrorCode, message: impl AsRef<str>) -> Self {
        let raw = message.as_ref();
        let error_message = if raw.trim().is_empty() {
            error_code.description().to_owned()
        } else {
            raw.to_owned()
        };
        Self::new(error_code, error_message)
    }

    /// Wraps `cause` in an [`AddaxException`] unless `cause` is already an [`AddaxException`],
    /// in which case the existing [`AddaxException`] is returned unchanged (preserving its
    /// original [`ErrorCode`]).
    ///
    /// Matches Java `AddaxException.asAddaxException(ErrorCode, String, Throwable)`.
    #[must_use]
    pub fn as_addax_exception_with_cause<E>(
        error_code: ErrorCode,
        message: impl Into<String>,
        cause: E,
    ) -> Self
    where
        E: Error + Send + Sync + 'static,
    {
        let dyn_err: &(dyn Error + 'static) = &cause;
        if let Some(existing) = dyn_err.downcast_ref::<Self>() {
            return existing.clone();
        }
        Self {
            error_code,
            message: message.into(),
            cause: Some(Arc::new(cause)),
        }
    }

    /// Wraps `cause` in an [`AddaxException`] using `cause.to_string()` as the message,
    /// unless `cause` is already an [`AddaxException`], in which case it is returned unchanged.
    ///
    /// Matches Java `AddaxException.asAddaxException(ErrorCode, Throwable)`.
    #[must_use]
    pub fn as_addax_exception_from_cause<E>(error_code: ErrorCode, cause: E) -> Self
    where
        E: Error + Send + Sync + 'static,
    {
        let dyn_err: &(dyn Error + 'static) = &cause;
        if let Some(existing) = dyn_err.downcast_ref::<Self>() {
            return existing.clone();
        }
        let message = cause.to_string();
        Self {
            error_code,
            message,
            cause: Some(Arc::new(cause)),
        }
    }

    /// Builds an [`ErrorCode::IllegalValue`] exception for an invalid configuration value.
    ///
    /// Matches Java `AddaxException.illegalConfigValue(String, Object)`.
    #[must_use]
    pub fn illegal_config_value(config_name: &str, config_value: impl fmt::Display) -> Self {
        Self::new(
            ErrorCode::IllegalValue,
            format!(
                "The configuration value for '{config_name}' is illegal or unsupported: '{config_value}'"
            ),
        )
    }

    /// Builds an [`ErrorCode::IllegalValue`] exception with an additional detail message.
    ///
    /// Matches Java `AddaxException.illegalConfigValue(String, Object, String)`.
    #[must_use]
    pub fn illegal_config_value_with_message(
        config_name: &str,
        config_value: impl fmt::Display,
        message: &str,
    ) -> Self {
        Self::new(
            ErrorCode::IllegalValue,
            format!(
                "The configuration value for '{config_name}' is illegal or unsupported: '{config_value}': {message}"
            ),
        )
    }

    /// Builds an [`ErrorCode::RequiredValue`] exception for a missing configuration item.
    ///
    /// Matches Java `AddaxException.missingConfig(String)`.
    #[must_use]
    pub fn missing_config(config_name: &str) -> Self {
        Self::new(
            ErrorCode::RequiredValue,
            format!("The configuration for '{config_name}' is required but not provided"),
        )
    }

    /// Returns the [`ErrorCode`] associated with this exception.
    #[must_use]
    pub const fn error_code(&self) -> ErrorCode {
        self.error_code
    }

    /// Returns the raw error message matching Java `getMessage()`.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Formats the error with its code and description prefix:
    /// `"Code:[<code>], Description:[<description>]. - <message>"`.
    #[must_use]
    pub fn detailed_display(&self) -> String {
        format!(
            "Code:[{}], Description:[{}]. - {}",
            self.error_code.code(),
            self.error_code.description(),
            self.message
        )
    }

    /// Walks this exception and its `source()` chain, returning `true` if any
    /// [`AddaxException`] in the chain carries `target`.
    ///
    /// Mirrors Addax's `TaskGroupContainer.isOverLimitError(Throwable)` cause-chain check.
    #[must_use]
    pub fn has_error_code_in_chain(&self, target: ErrorCode) -> bool {
        if self.error_code == target {
            return true;
        }
        let mut current = self.source();
        while let Some(err) = current {
            if err
                .downcast_ref::<Self>()
                .is_some_and(|addax| addax.error_code == target)
            {
                return true;
            }
            current = err.source();
        }
        false
    }
}

impl fmt::Display for AddaxException {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for AddaxException {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.cause
            .as_deref()
            .map(|err| err as &(dyn Error + 'static))
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::*;

    fn assert_serde<T: Serialize + for<'de> Deserialize<'de>>() {}

    #[test]
    fn error_code_catalog_exact_codes_and_descriptions() {
        assert_serde::<ErrorCode>();
        assert_eq!(ErrorCode::ALL.len(), 19);

        let expected = [
            (
                ErrorCode::RequiredValue,
                "1001",
                "Missing required parameters",
                "REQUIRED_VALUE",
            ),
            (
                ErrorCode::IllegalValue,
                "1002",
                "Illegal parameter value",
                "ILLEGAL_VALUE",
            ),
            (
                ErrorCode::ConfigError,
                "1003",
                "Configuration error",
                "CONFIG_ERROR",
            ),
            (
                ErrorCode::PermissionError,
                "2001",
                "Permission denied",
                "PERMISSION_ERROR",
            ),
            (
                ErrorCode::ConnectError,
                "2002",
                "Connection error",
                "CONNECT_ERROR",
            ),
            (ErrorCode::LoginError, "2003", "Login error", "LOGIN_ERROR"),
            (
                ErrorCode::ConvertNotSupport,
                "3001",
                "Unsupported data type conversion",
                "CONVERT_NOT_SUPPORT",
            ),
            (
                ErrorCode::NotSupportType,
                "3002",
                "Unsupported data type",
                "NOT_SUPPORT_TYPE",
            ),
            (
                ErrorCode::ConvertOverFlow,
                "3003",
                "Data type conversion overflow",
                "CONVERT_OVER_FLOW",
            ),
            (
                ErrorCode::EncodingError,
                "3004",
                "Encoding error",
                "ENCODING_ERROR",
            ),
            (
                ErrorCode::ExecuteFail,
                "4002",
                "Execution failed",
                "EXECUTE_FAIL",
            ),
            (ErrorCode::IoError, "4003", "IO error", "IO_ERROR"),
            (
                ErrorCode::RuntimeError,
                "5001",
                "Runtime error",
                "RUNTIME_ERROR",
            ),
            (
                ErrorCode::ShutDownTask,
                "5003",
                "Task shutdown",
                "SHUT_DOWN_TASK",
            ),
            (
                ErrorCode::WaitTimeExceed,
                "5004",
                "Wait time exceeded",
                "WAIT_TIME_EXCEED",
            ),
            (
                ErrorCode::TaskHungExpired,
                "5005",
                "Task hung expired",
                "TASK_HUNG_EXPIRED",
            ),
            (
                ErrorCode::PluginInstallError,
                "6001",
                "Plugins installation error",
                "PLUGIN_INSTALL_ERROR",
            ),
            (
                ErrorCode::PluginInitError,
                "6002",
                "Plugins initialization error",
                "PLUGIN_INIT_ERROR",
            ),
            (
                ErrorCode::OverLimitError,
                "6003",
                "Over limit error",
                "OVER_LIMIT_ERROR",
            ),
        ];

        for (variant, code, desc, java_name) in expected {
            assert_eq!(variant.code(), code);
            assert_eq!(variant.description(), desc);
            assert_eq!(variant.java_name(), java_name);
            assert_eq!(
                variant.to_string(),
                format!("Error code: {code}, Description: {desc}")
            );
            assert_eq!(ErrorCode::from_code(code), Some(variant));
            assert_eq!(ErrorCode::from_str(code), Ok(variant));
            assert_eq!(ErrorCode::from_str(java_name), Ok(variant));
        }
    }

    #[test]
    fn error_code_invalid_parsing_and_case_sensitivity() {
        assert_eq!(ErrorCode::from_code("4001"), None);
        assert_eq!(ErrorCode::from_code("5002"), None);
        assert_eq!(ErrorCode::from_code(""), None);
        assert_eq!(
            ErrorCode::from_str("required_value"),
            Err(ParseErrorCodeError("required_value".to_owned()))
        );
        assert_eq!(
            ErrorCode::from_str("9999"),
            Err(ParseErrorCodeError("9999".to_owned()))
        );
        assert_eq!(
            ParseErrorCodeError("9999".to_owned()).to_string(),
            "unknown error code: '9999'"
        );
    }

    #[test]
    fn as_addax_exception_blank_message_falls_back_to_description() {
        let empty = AddaxException::as_addax_exception(ErrorCode::ConfigError, "");
        assert_eq!(empty.error_code(), ErrorCode::ConfigError);
        assert_eq!(empty.message(), "Configuration error");
        assert_eq!(empty.to_string(), "Configuration error");

        let spaces = AddaxException::as_addax_exception(ErrorCode::IoError, "   \t\n ");
        assert_eq!(spaces.message(), "IO error");

        let explicit = AddaxException::as_addax_exception(ErrorCode::ConfigError, "bad json");
        assert_eq!(explicit.message(), "bad json");
        assert_eq!(
            explicit.detailed_display(),
            "Code:[1003], Description:[Configuration error]. - bad json"
        );
    }

    #[test]
    fn as_addax_exception_preserves_existing_addax_exception() {
        let original = AddaxException::new(ErrorCode::OverLimitError, "dirty limit reached");

        let wrapped_msg = AddaxException::as_addax_exception_with_cause(
            ErrorCode::RuntimeError,
            "outer wrapper",
            original.clone(),
        );
        assert_eq!(wrapped_msg.error_code(), ErrorCode::OverLimitError);
        assert_eq!(wrapped_msg.message(), "dirty limit reached");
        assert!(wrapped_msg.source().is_none());

        let wrapped_cause =
            AddaxException::as_addax_exception_from_cause(ErrorCode::RuntimeError, original);
        assert_eq!(wrapped_cause.error_code(), ErrorCode::OverLimitError);
        assert_eq!(wrapped_cause.message(), "dirty limit reached");
    }

    #[test]
    fn as_addax_exception_wraps_non_addax_error_and_preserves_source() {
        let io_err = io::Error::new(io::ErrorKind::NotFound, "missing file");
        let wrapped = AddaxException::as_addax_exception_with_cause(
            ErrorCode::IoError,
            "read failed",
            io_err,
        );
        assert_eq!(wrapped.error_code(), ErrorCode::IoError);
        assert_eq!(wrapped.message(), "read failed");
        assert_eq!(
            wrapped.source().map(ToString::to_string).as_deref(),
            Some("missing file")
        );

        let io_err2 = io::Error::new(io::ErrorKind::PermissionDenied, "denied");
        let from_cause =
            AddaxException::as_addax_exception_from_cause(ErrorCode::PermissionError, io_err2);
        assert_eq!(from_cause.error_code(), ErrorCode::PermissionError);
        assert_eq!(from_cause.message(), "denied");
        assert!(from_cause.source().is_some());
    }

    #[test]
    fn config_helper_constructors_match_java_verbatim() {
        let illegal = AddaxException::illegal_config_value("channel", -1);
        assert_eq!(illegal.error_code(), ErrorCode::IllegalValue);
        assert_eq!(
            illegal.message(),
            "The configuration value for 'channel' is illegal or unsupported: '-1'"
        );

        let illegal_msg =
            AddaxException::illegal_config_value_with_message("encoding", "ebcdic", "use UTF-8");
        assert_eq!(illegal_msg.error_code(), ErrorCode::IllegalValue);
        assert_eq!(
            illegal_msg.message(),
            "The configuration value for 'encoding' is illegal or unsupported: 'ebcdic': use UTF-8"
        );

        let missing = AddaxException::missing_config("job.content");
        assert_eq!(missing.error_code(), ErrorCode::RequiredValue);
        assert_eq!(
            missing.message(),
            "The configuration for 'job.content' is required but not provided"
        );
    }

    #[test]
    fn has_error_code_in_chain_walks_nested_causes() {
        let inner = AddaxException::new(ErrorCode::OverLimitError, "too many dirty rows");
        let outer = AddaxException::with_cause(ErrorCode::RuntimeError, "task failed", inner);

        assert!(outer.has_error_code_in_chain(ErrorCode::RuntimeError));
        assert!(outer.has_error_code_in_chain(ErrorCode::OverLimitError));
        assert!(!outer.has_error_code_in_chain(ErrorCode::IoError));
    }
}
