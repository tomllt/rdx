//! Error codes and error types mirroring Addax's `ErrorCode` and `AddaxException`.

use std::fmt;

/// Common error codes mirroring `com.wgzhao.addax.core.spi.ErrorCode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorCode {
    /// `"1001"` — Missing required parameters.
    RequiredValue,
    /// `"1002"` — Illegal parameter value.
    IllegalValue,
    /// `"1003"` — Configuration error.
    ConfigError,

    /// `"2001"` — Permission denied.
    PermissionError,
    /// `"2002"` — Connection error.
    ConnectError,
    /// `"2003"` — Login error.
    LoginError,

    /// `"3001"` — Unsupported data type conversion.
    ConvertNotSupport,
    /// `"3002"` — Unsupported data type.
    NotSupportType,
    /// `"3003"` — Data type conversion overflow.
    ConvertOverFlow,
    /// `"3004"` — Encoding error.
    EncodingError,

    /// `"4002"` — Execution failed.
    ExecuteFail,
    /// `"4003"` — IO error.
    IoError,

    /// `"5001"` — Runtime error.
    RuntimeError,
    /// `"5003"` — Task shutdown.
    ShutDownTask,
    /// `"5004"` — Wait time exceeded.
    WaitTimeExceed,
    /// `"5005"` — Task hung expired.
    TaskHungExpired,

    /// `"6001"` — Plugins installation error.
    PluginInstallError,
    /// `"6002"` — Plugins initialization error.
    PluginInitError,
    /// `"6003"` — Over limit error.
    OverLimitError,
}

impl ErrorCode {
    /// Returns the numeric string code matching Addax's `ErrorCode.getCode()`.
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

    /// Returns the canonical description matching Addax's `ErrorCode.getDescription()`.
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
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Error code: {}, Description: {}",
            self.code(),
            self.description()
        )
    }
}

/// Primary error type mirroring `com.wgzhao.addax.core.exception.AddaxException`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("Code:[{code}], Description:[{desc}]. - {message}", code = self.code.code(), desc = self.code.description())]
pub struct AddaxError {
    code: ErrorCode,
    message: String,
}

impl AddaxError {
    /// Creates a new `AddaxError` with the given error code and message.
    #[must_use]
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    /// Returns the error code.
    #[must_use]
    pub const fn code(&self) -> ErrorCode {
        self.code
    }

    /// Returns the detail message.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Shorthand for `ErrorCode::ConvertNotSupport`.
    #[must_use]
    pub fn convert_not_support(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::ConvertNotSupport, message)
    }

    /// Shorthand for `ErrorCode::ConvertOverFlow`.
    #[must_use]
    pub fn convert_overflow(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::ConvertOverFlow, message)
    }

    /// Shorthand for `ErrorCode::ConfigError`.
    #[must_use]
    pub fn config_error(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::ConfigError, message)
    }

    /// Shorthand for `ErrorCode::RequiredValue`.
    #[must_use]
    pub fn required_value(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::RequiredValue, message)
    }

    /// Shorthand for `ErrorCode::IllegalValue`.
    #[must_use]
    pub fn illegal_value(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::IllegalValue, message)
    }

    /// Shorthand for `ErrorCode::RuntimeError`.
    #[must_use]
    pub fn runtime_error(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::RuntimeError, message)
    }
}

/// Crate result alias.
pub type Result<T> = std::result::Result<T, AddaxError>;
