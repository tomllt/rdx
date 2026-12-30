#![forbid(unsafe_code)]
//! Pure-Rust port of Addax `elasticsearchreader` and `elasticsearchwriter` plugins.

pub mod es_client;
pub mod es_reader;
pub mod es_writer;

pub use es_client::{EsClient, EsConfig};
pub use es_reader::{EsReaderJob, EsReaderTask};
pub use es_writer::{BulkActionType, EsColumnSpec, EsFieldType, EsWriterJob, EsWriterTask};
