//! `rdx-rdbms` — Pure-Rust port of Addax `lib/addax-rdbms` shared utilities plus
//! `sqlitereader` and `sqlitewriter` plugins backed by bundled `rusqlite`.
//!
//! # Modules
//! - [`traits`]: Decoupled runtime callback traits (`RdbmsLogger`, `NoopLogger`,
//!   `RecordEmitter`, `RecordStream`) and error mapping helpers.
//! - [`db_type`]: [`DataBaseType`] dialect enum, identifier quoting, JDBC URL parsing &
//!   suffixes, `splitPk` range SQL, and multi-dialect write SQL generation.
//! - [`table_expand`]: [`TableExpandUtil`] for expanding Addax `table_[0-3]` / `table_[00-09]`
//!   range patterns.
//! - [`sql_builder`]: SELECT/MIN-MAX/split-range/write SQL builders and `@table` rendering.
//! - [`sqlite_reader`]: [`SqliteReaderJob`] and [`SqliteReaderTask`].
//! - [`sqlite_writer`]: [`SqliteWriterJob`] and [`SqliteWriterTask`].

#![forbid(unsafe_code)]

pub mod db_type;
pub mod sql_builder;
pub mod sqlite_reader;
pub mod sqlite_writer;
pub mod table_expand;
pub mod traits;

pub use db_type::{
    DataBaseType, append_jdbc_suffix, build_insert_sql, parse_jdbc_url_type, quote_identifier,
    split_pk_range_sql,
};
pub use sql_builder::{
    SplitRange, build_min_max_sql, build_select_sql, build_split_ranges, build_write_sql,
    render_pre_or_post_sqls,
};
pub use sqlite_reader::{SqliteReaderJob, SqliteReaderTask, parse_sqlite_path};
pub use sqlite_writer::{SqliteWriterJob, SqliteWriterTask};
pub use table_expand::TableExpandUtil;
pub use traits::{
    NoopLogger, RdbmsLogger, RecordEmitter, RecordStream, config_err_to_addax, element_err_to_addax,
};
