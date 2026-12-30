//! Error codes and error types mirroring Addax's `ErrorCode` and `AddaxException`.

use std::fmt;
use thiserror::Error;

/// Error codes matching `com.wgzhao.addax.core.spi.ErrorCode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorCode {
    /// Missing required parameters (`1001`).
    RequiredValue,
    /// Illegal parameter value (`1002`).
    IllegalValue,
    /// Configuration error (`1003`).
    ConfigError,
    /// Permission denied (`2001`).
    PermissionError,
    /// Connection error (`2002`).
    ConnectError,
    /// Login error (`2003`).
    LoginError,
    /// Unsupported data type conversion (`3001`).
    ConvertNotSupport,
    /// Unsupported data type (`3002`).
    NotSupportType,
    /// Data type conversion overflow (`3003`).
    ConvertOverFlow,
    /// Encoding error (`3004`).
    EncodingError,
    /// Execution failed (`4002`).
    ExecuteFail,
    /// IO error (`4003`).
    IoError,
    /// Runtime error (`5001`).
    RuntimeError,
    /// Task shutdown (`5003`).
    ShutDownTask,
    /// Wait time exceeded (`5004`).
    WaitTimeExceed,
    /// Task hung expired (`5005`).
    TaskHungExpired,
    /// Plugins installation error (`6001`).
    PluginInstallError,
    /// Plugins initialization error (`6002`).
    PluginInitError,
    /// Over limit error (`6003`).
    OverLimitError,
}

impl ErrorCode {
    /// Returns the numeric string code (e.g., `"1001"`).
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

    /// Returns the human-readable description matching Java `ErrorCode.getDescription()`.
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

/// Error returned by configuration parsing, navigation, validation, and encryption APIs.
///
/// Mirrors `com.wgzhao.addax.core.exception.AddaxException`: `Display` formats the
/// `message` directly while `code()` exposes the structured [`ErrorCode`].
#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[error("{message}")]
pub struct ConfigError {
    code: ErrorCode,
    message: String,
}

impl ConfigError {
    /// Creates a new [`ConfigError`] with the given [`ErrorCode`] and message.
    #[must_use]
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    /// Creates a [`ConfigError`] with [`ErrorCode::ConfigError`].
    #[must_use]
    pub fn config(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::ConfigError, message)
    }

    /// Creates a [`ConfigError`] with [`ErrorCode::RequiredValue`].
    #[must_use]
    pub fn required_value(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::RequiredValue, message)
    }

    /// Creates a [`ConfigError`] with [`ErrorCode::IllegalValue`].
    #[must_use]
    pub fn illegal_value(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::IllegalValue, message)
    }

    /// Creates a [`ConfigError`] with [`ErrorCode::RuntimeError`].
    #[must_use]
    pub fn runtime(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::RuntimeError, message)
    }

    /// Creates a [`ConfigError`] with [`ErrorCode::PluginInitError`].
    #[must_use]
    pub fn plugin_init(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::PluginInitError, message)
    }

    /// Returns the associated [`ErrorCode`].
    #[must_use]
    pub const fn code(&self) -> ErrorCode {
        self.code
    }

    /// Returns the error message string.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

/// Convenience result alias for `rdx-config`.
pub type Result<T> = std::result::Result<T, ConfigError>;
