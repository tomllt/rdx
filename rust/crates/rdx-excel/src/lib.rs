#![forbid(unsafe_code)]
//! Pure-Rust port of Addax's `excelreader` and `excelwriter` plugins.
//!
//! - [`excel_reader`]: [`ExcelReaderJob`] and [`ExcelReaderTask`] backed by `calamine`
//!   (`.xlsx`, `.xls`, `.ods`).
//! - [`excel_writer`]: [`ExcelWriterJob`] and [`ExcelWriterTask`] backed by `rust_xlsxwriter`
//!   (`.xlsx`).

pub mod excel_reader;
pub mod excel_writer;

pub use excel_reader::{ExcelReaderJob, ExcelReaderTask};
pub use excel_writer::{ExcelWriterJob, ExcelWriterTask};
