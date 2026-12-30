#![forbid(unsafe_code)]
//! Pure-Rust RESP2 Redis client and Addax-compatible `redisreader` / `rediswriter` plugins.

pub mod redis_reader;
pub mod redis_writer;
pub mod resp;

pub use redis_reader::{RedisReaderJob, RedisReaderTask};
pub use redis_writer::{RedisDataType, RedisWriteMode, RedisWriterJob, RedisWriterTask};
pub use resp::{RedisClient, RedisEndpoint, RespValue, decode_value, encode_command};
