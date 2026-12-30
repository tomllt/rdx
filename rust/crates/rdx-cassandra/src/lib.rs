#![forbid(unsafe_code)]
//! Pure-Rust Cassandra CQL Binary Native Protocol v4 client and Addax-compatible
//! `cassandrareader` / `cassandrawriter` plugins.

pub mod cassandra_reader;
pub mod cassandra_writer;
pub mod cql_proto;

pub use cassandra_reader::{CassandraReaderJob, CassandraReaderTask};
pub use cassandra_writer::{
    CassandraWriterJob, CassandraWriterTask, escape_cql_string, format_cql_blob, format_cql_literal,
};
pub use cql_proto::{
    CQL_ERR_BAD_CREDENTIALS, ConsistencyLevel, CqlClient, CqlColumnSpec, CqlDataType, CqlError,
    CqlFrame, CqlResult, CqlRows, FRAME_HEADER_LEN, OPCODE_AUTH_RESPONSE, OPCODE_AUTH_SUCCESS,
    OPCODE_AUTHENTICATE, OPCODE_ERROR, OPCODE_QUERY, OPCODE_READY, OPCODE_RESULT, OPCODE_STARTUP,
    QUERY_FLAG_PAGE_SIZE, QUERY_FLAG_PAGING_STATE, RESULT_KIND_ROWS, RESULT_KIND_SET_KEYSPACE,
    RESULT_KIND_VOID, ROWS_FLAG_GLOBAL_TABLES_SPEC, ROWS_FLAG_HAS_MORE_PAGES,
    ROWS_FLAG_NO_METADATA, VERSION_REQUEST_V4, VERSION_RESPONSE_V4, decode_cell_to_column,
    decode_error_body, decode_frame, decode_result_body, encode_auth_response_body, encode_frame,
    encode_query_body, encode_startup_body, format_uuid, read_frame, write_frame,
};
