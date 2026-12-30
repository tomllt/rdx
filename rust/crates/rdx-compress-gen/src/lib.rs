//! Pure-Rust port of three Addax subsystems:
//!
//! 1. [`compress`]: Compression codecs (`none`, `gzip`/`gz`, `bzip2`/`bz2`, `xz`, `zstd`,
//!    `snappy`/`snappy-framed`, `zip` with Addax `ZipCycleInputStream`/`ZipCycleOutputStream`
//!    multi-entry semantics, and explicit GPL-gap error handling for `lzo`/`lzop`).
//! 2. [`template_gen`]: `addax gen` CLI template generator (both legacy `-l` / `-r` / `-w`
//!    template stitching matching `addax.sh` and URI connection-string generation matching
//!    `AddaxGen` + `ConnectionString`).
//! 3. [`stream_util`]: All 11 synthetic data generators from `streamreader/util/`.

pub mod compress;
pub mod error;
pub mod stream_util;
#[path = "gen.rs"]
pub mod template_gen;

pub use compress::{
    CompressionCodec, ZipCycleReader, ZipCycleWriter, compress_bytes, compress_writer,
    decompress_bytes, decompress_reader, detect_codec, get_compress_file_suffix,
};
pub use error::{Error, ErrorKind, Result};
pub use template_gen::{
    ColumnInfo, ConnectionString, DataBaseType, GenOutput, HdfsTargetOptions, PluginRegistry,
    map_column_type, run_gen, run_gen_with_registry,
};
