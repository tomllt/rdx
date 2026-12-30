//! Typed errors mirroring Addax `ErrorCode` categories for compression, template generation,
//! and stream utility operations.

use std::fmt;
use thiserror::Error;

/// Coarse error category mirroring Addax `ErrorCode` semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorKind {
    /// Mirrors Addax `ErrorCode::CONFIG_ERROR` (`Common-01`).
    ConfigError,
    /// Mirrors Addax `ErrorCode::ILLEGAL_VALUE` (`Common-02`).
    IllegalValue,
    /// Mirrors Addax `ErrorCode::IO_ERROR` (`Common-20`).
    IoError,
    /// Explicit typed error for codecs that cannot be supported in a pure-Rust Apache-2.0 crate
    /// (notably GPL-licensed `lzo` / `lzop`).
    UnsupportedCodec,
    /// Corrupt, truncated, or malformed compressed payload.
    CorruptStream,
}

impl ErrorKind {
    /// Returns the Addax-compatible error code string.
    #[must_use]
    pub const fn addax_code(self) -> &'static str {
        match self {
            Self::ConfigError | Self::UnsupportedCodec => "CONFIG_ERROR",
            Self::IllegalValue => "ILLEGAL_VALUE",
            Self::IoError | Self::CorruptStream => "IO_ERROR",
        }
    }
}

impl fmt::Display for ErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.addax_code())
    }
}

/// Unified error type for `rdx-compress-gen`.
#[derive(Debug, Error)]
pub enum Error {
    /// A codec is intentionally unsupported (e.g., `lzo` / `lzop` due to GPL licensing).
    #[error("[CONFIG_ERROR] unsupported compression codec '{codec}': {reason}")]
    UnsupportedCodec {
        /// Requested or detected codec name.
        codec: String,
        /// Actionable explanation of why the codec is unsupported.
        reason: String,
    },

    /// Invalid configuration or unknown codec/plugin name.
    #[error("[CONFIG_ERROR] {0}")]
    Config(String),

    /// Invalid argument or malformed value (such as an invalid connection string).
    #[error("[ILLEGAL_VALUE] {0}")]
    IllegalValue(String),

    /// Corrupt, truncated, or invalid compressed stream data.
    #[error("[IO_ERROR] corrupt {codec} stream: {message}")]
    CorruptStream {
        /// Codec name that failed to decode.
        codec: String,
        /// Underlying decoder diagnostic.
        message: String,
    },

    /// Underlying I/O failure.
    #[error("[IO_ERROR] {0}")]
    Io(#[from] std::io::Error),
}

impl Error {
    /// Returns the coarse [`ErrorKind`] for programmatic matching.
    #[must_use]
    pub const fn kind(&self) -> ErrorKind {
        match self {
            Self::UnsupportedCodec { .. } => ErrorKind::UnsupportedCodec,
            Self::Config(_) => ErrorKind::ConfigError,
            Self::IllegalValue(_) => ErrorKind::IllegalValue,
            Self::CorruptStream { .. } => ErrorKind::CorruptStream,
            Self::Io(_) => ErrorKind::IoError,
        }
    }

    /// Returns the Addax-compatible error code string (`CONFIG_ERROR`, `ILLEGAL_VALUE`, `IO_ERROR`).
    #[must_use]
    pub const fn addax_code(&self) -> &'static str {
        self.kind().addax_code()
    }
}

/// Convenience result alias for `rdx-compress-gen`.
pub type Result<T> = std::result::Result<T, Error>;
