#![forbid(unsafe_code)]
//! Pure-Rust BSON 1.1 encoder/decoder, MongoDB `OP_MSG` (opcode `2013`) wire client,
//! and Addax-compatible `mongodbreader` / `mongodbwriter` plugins.

pub mod bson;
pub mod mongo_reader;
pub mod mongo_writer;
pub mod wire;

pub use bson::{
    BsonDocument, BsonValue, bson_doc_to_json, bson_to_json, decode_document,
    decode_document_prefix, doc_get, encode_document, format_object_id_hex, get_dot_path,
    json_object_to_doc, json_to_bson, parse_object_id_hex, set_dot_path,
};
pub use mongo_reader::{MongoReaderJob, MongoReaderTask};
pub use mongo_writer::{MongoWriteMode, MongoWriterJob, MongoWriterTask, column_to_bson};
pub use wire::{
    CursorBatch, DEFAULT_CONNECT_TIMEOUT, DEFAULT_MONGO_PORT, DEFAULT_SOCKET_TIMEOUT, MongoClient,
    MongoEndpoint, OP_MSG_OPCODE, OpMsgFrame, UpdateResult, UpdateSpec, encode_op_msg, read_op_msg,
};
