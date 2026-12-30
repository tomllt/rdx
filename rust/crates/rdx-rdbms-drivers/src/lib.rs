//! Pure-Rust Addax RDBMS drivers for MySQL (`mysqlreader`/`mysqlwriter`),
//! PostgreSQL (`postgresqlreader`/`postgresqlwriter`), and ClickHouse
//! (`clickhousereader`/`clickhousewriter`).

#![forbid(unsafe_code)]

pub mod clickhouse_plugin;
mod config_util;
pub mod dialect;
pub mod jdbc_url;
pub mod mysql_plugin;
pub mod postgresql_plugin;
pub mod traits;

pub use clickhouse_plugin::{
    ClickHouseReaderJob, ClickHouseReaderTask, ClickHouseWriterJob, ClickHouseWriterTask,
};
pub use dialect::SqlDialect;
pub use jdbc_url::{JdbcEndpoint, parse_jdbc_url};
pub use mysql_plugin::{MysqlReaderJob, MysqlReaderTask, MysqlWriterJob, MysqlWriterTask};
pub use postgresql_plugin::{
    PostgresqlReaderJob, PostgresqlReaderTask, PostgresqlWriterJob, PostgresqlWriterTask,
};
pub use traits::{
    DriverLogger, NoopLogger, RecordEmitter, RecordStream, config_err_to_addax,
    element_err_to_addax, split_configs,
};
