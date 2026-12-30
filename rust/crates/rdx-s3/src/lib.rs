#![forbid(unsafe_code)]
//! Pure-Rust Addax `s3reader` and `s3writer` plugins with AWS Signature Version 4 signing.
//!
//! # Modules
//! - [`sigv4`]: Pure-Rust AWS Signature Version 4 signer (`sign_request`, `uri_encode`, `sha256_hex`).
//! - [`client`]: Lightweight blocking [`S3Client`] and `ListObjectsV2` XML parser.
//! - [`s3_reader`]: [`S3ReaderJob`] and [`S3ReaderTask`] supporting wildcards, compression, and CSV parsing.
//! - [`s3_writer`]: [`S3WriterJob`] and [`S3WriterTask`] supporting `truncate`, `nonConflict`, `append`, CSV/text, and compression.

pub mod client;
pub mod s3_reader;
pub mod s3_writer;
pub mod sigv4;

pub use client::{
    KEY_ACCESS_ID, KEY_ACCESS_KEY, KEY_BUCKET, KEY_ENDPOINT, KEY_OBJECT, KEY_PATH_STYLE,
    KEY_REGION, KEY_SESSION_TOKEN, ListObjectsPage, S3Client, S3Config, parse_list_objects_v2_xml,
    unescape_xml_entities,
};
pub use rdx_storage::{NoopLogger, RecordEmitter, RecordStream, StorageLogger};
pub use s3_reader::{S3ReaderJob, S3ReaderTask, wildcard_matches};
pub use s3_writer::{S3WriterJob, S3WriterTask};
pub use sigv4::{
    SignParams, SignedHeaders, build_canonical_query_string, hex_encode, hmac_sha256, sha256_hex,
    sign_request, uri_encode,
};
