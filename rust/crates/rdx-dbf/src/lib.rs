#![forbid(unsafe_code)]
//! Pure-Rust port of Addax's `dbfreader` and `dbfwriter` plugins.
//!
//! - [`dbf_codec`]: Pure-Rust dBASE III/IV binary codec ([`DbfReader`], [`DbfWriter`],
//!   [`DbfFieldSpec`], [`DbfFieldType`], [`DbfHeader`], [`DbfValue`]).
//! - [`dbf_reader`]: [`DbfReaderJob`] and [`DbfReaderTask`] for reading local `.dbf` files.
//! - [`dbf_writer`]: [`DbfWriterJob`] and [`DbfWriterTask`] for writing local `.dbf` files.

pub mod dbf_codec;
pub mod dbf_reader;
pub mod dbf_writer;

pub use dbf_codec::{DbfFieldSpec, DbfFieldType, DbfHeader, DbfReader, DbfValue, DbfWriter};
pub use dbf_reader::{DbfReaderJob, DbfReaderTask};
pub use dbf_writer::{DbfWriterJob, DbfWriterTask};
