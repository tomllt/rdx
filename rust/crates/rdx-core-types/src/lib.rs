//! Core leaf types, constants, configuration keys, task state machine, and error model
//! ported from `wgzhao/Addax` (`6.5.2-SNAPSHOT`).
//!
//! # Modules
//! - [`constant`]: [`PluginType`] and [`Type`] enums (`com.wgzhao.addax.core.constant`).
//! - [`meta`]: [`State`] and [`TaskState`] algebraic state machine (`com.wgzhao.addax.core.meta`).
//! - [`error`]: [`ErrorCode`] and [`AddaxException`] (`com.wgzhao.addax.core.spi` & `exception`).
//! - [`base`]: `Constant`, `Key`, `HBaseConstant`, and `HBaseKey` (`com.wgzhao.addax.core.base`).
//! - [`core_constant`]: `CoreConstant` keys and path builders (`com.wgzhao.addax.core.util.container`).

#![forbid(unsafe_code)]

pub mod base;
pub mod constant;
pub mod core_constant;
pub mod error;
pub mod meta;

pub use constant::{ParsePluginTypeError, ParseTypeError, PluginType, Type};
pub use error::{AddaxError, AddaxException, ErrorCode, ParseErrorCodeError};
pub use meta::{ParseStateError, State, TaskState};
