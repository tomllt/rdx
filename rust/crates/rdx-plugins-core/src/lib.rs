//! Pure-Rust port of Addax's three core non-storage plugins:
//!
//! - [`stream_reader`]: `streamreader` (`StreamReaderJob`, `StreamReaderTask`, `ColumnSpec`,
//!   `Generator`) for constant, random, incrementing, and synthetic data generation.
//! - [`stream_writer`][]: `streamwriter` (`StreamWriterJob`, `StreamWriterTask`, `StreamWriterStats`)
//!   for console, generic `std::io::Write`, file, and discard-counting output.
//! - [`http_reader`]: `httpreader` (`HttpReaderJob`, `HttpReaderTask`) for HTTP GET/POST JSON
//!   extraction with headers, Basic/Bearer/dynamic auth, nested `resultKey`, and pagination.
//! - [`traits`]: Decoupled [`RecordEmitter`] and [`RecordStream`] callbacks plus shared helpers.

#![forbid(unsafe_code)]

pub mod http_reader;
pub mod stream_reader;
pub mod stream_writer;
pub mod traits;

pub use http_reader::{HttpReaderJob, HttpReaderTask};
pub use stream_reader::{
    ColumnRule, ColumnSpec, DateUnit, Generator, StreamColumnType, StreamReaderJob,
    StreamReaderTask,
};
pub use stream_writer::{StreamWriterJob, StreamWriterStats, StreamWriterTask};
pub use traits::{RecordEmitter, RecordStream, VecEmitter, VecStream};
