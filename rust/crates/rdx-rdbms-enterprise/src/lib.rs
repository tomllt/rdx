#![forbid(unsafe_code)]
//! Pure-Rust implementation of 10 Addax enterprise RDBMS plugins:
//! - `sqlserverreader` / `sqlserverwriter` (TDS 7.4 over TCP)
//! - `sybasereader` / `sybasewriter` (TDS 5.0 over TCP)
//! - `oraclereader` / `oraclewriter` (Oracle TNS over TCP)
//! - `hanareader` / `hanawriter` (SAP HANA SQL Command Network Protocol over TCP)
//! - `accessreader` / `accesswriter` (on-disk binary MS Access Jet 4 `.mdb`)

pub mod access_mdb;
pub mod hana;
pub mod plugins;
pub mod sql_common;
pub mod tds;
pub mod tns;

pub use access_mdb::{
    AccessDatabase, JET4_MAGIC, JET4_VERSION, MdbCell, MdbColumnDesc, MdbColumnType, MdbTable,
    parse_access_jdbc_url,
};
pub use hana::{
    HanaClient, HanaEndpoint, HanaPacket, hana_quote_ident, hana_upsert_sql, parse_hana_jdbc_url,
    read_hana_packet, write_hana_packet,
};
pub use plugins::{
    AccessReaderJob, AccessReaderTask, AccessWriterJob, AccessWriterTask, HanaReaderJob,
    HanaReaderTask, HanaWriterJob, HanaWriterTask, OracleReaderJob, OracleReaderTask,
    OracleWriterJob, OracleWriterTask, SqlServerReaderJob, SqlServerReaderTask, SqlServerWriterJob,
    SqlServerWriterTask, SybaseReaderJob, SybaseReaderTask, SybaseWriterJob, SybaseWriterTask,
};
pub use sql_common::{
    RdbmsConfig, SqlDialect, WriteMode, build_insert_sql, build_select_sql, build_upsert_sql,
    format_sql_literal, quote_sql_string, split_rdbms_configs,
};
pub use tds::{
    SqlServerEndpoint, SybaseEndpoint, Tds50Client, Tds74Client, decode_utf16le, encode_utf16le,
    parse_sqlserver_jdbc_url, parse_sybase_jdbc_url, read_tds_message, sqlserver_quote_ident,
    sqlserver_top_select, sybase_quote_ident, write_tds_packet,
};
pub use tns::{
    OracleEndpoint, TnsClient, oracle_quote_ident, oracle_rownum_select, parse_oracle_jdbc_url,
    read_tns_packet, write_tns_packet,
};
