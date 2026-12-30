//! Pure-Rust HTTP task server ported from `com.wgzhao.addax.server`.
//!
//! Provides a bounded-concurrency asynchronous task manager and a minimal HTTP/1.1
//! server over `std::net::TcpListener` with zero external HTTP server dependencies.

#![forbid(unsafe_code)]

pub mod manager;
pub mod model;
pub mod server;

pub use manager::{TaskExecutor, TaskManager, parse_job_config};
pub use model::{CancelRequest, SubmitRequest, SubmitResult, TaskInfo, TaskStatus};
pub use server::{AddaxServer, ServerConfig};
