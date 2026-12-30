//! Pure-Rust Kafka binary wire protocol codec and blocking TCP client over `std::net::TcpStream`.
//!
//! Implements big-endian `i32` length-prefixed framing for:
//! - `Produce` v2 (`api_key = 0`) with CRC32-verified MessageSet v1 (`magic = 1`)
//! - `Fetch` v1 (`api_key = 1`) with CRC32-verified MessageSet decoding
//! - `ListOffsets` v0 (`api_key = 2`, earliest `-2`, latest `-1`)
//! - `Metadata` v0 (`api_key = 3`)

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::time::Duration;

use rdx_config::{ConfigError, Configuration, ErrorCode as ConfigErrorCode};
use rdx_core_types::{AddaxException, ErrorCode};

/// Kafka API key for `Produce`.
pub const API_KEY_PRODUCE: i16 = 0;
/// Kafka API version for `Produce` (`v2`, supports MessageSet v1 timestamps).
pub const API_VERSION_PRODUCE: i16 = 2;

/// Kafka API key for `Fetch`.
pub const API_KEY_FETCH: i16 = 1;
/// Kafka API version for `Fetch` (`v1`, includes `throttle_time_ms`).
pub const API_VERSION_FETCH: i16 = 1;

/// Kafka API key for `ListOffsets`.
pub const API_KEY_LIST_OFFSETS: i16 = 2;
/// Kafka API version for `ListOffsets` (`v0`).
pub const API_VERSION_LIST_OFFSETS: i16 = 0;

/// Kafka API key for `Metadata`.
pub const API_KEY_METADATA: i16 = 3;
/// Kafka API version for `Metadata` (`v0`).
pub const API_VERSION_METADATA: i16 = 0;

/// Sentinel timestamp for `ListOffsets` requesting the earliest available offset.
pub const OFFSET_EARLIEST: i64 = -2;
/// Sentinel timestamp for `ListOffsets` requesting the latest (next) offset.
pub const OFFSET_LATEST: i64 = -1;

/// Default Kafka broker TCP port.
pub const DEFAULT_KAFKA_PORT: u16 = 9092;
/// Default client socket connect/read/write timeout in milliseconds.
pub const DEFAULT_TIMEOUT_MS: u64 = 10_000;
/// Maximum allowed incoming Kafka response frame size (64 MiB).
const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// MessageSet v1 magic byte.
const MESSAGE_MAGIC_V1: i8 = 1;
/// MessageSet v0 magic byte (accepted on decode for compatibility).
const MESSAGE_MAGIC_V0: i8 = 0;
/// Uncompressed message attributes byte.
const ATTRIBUTES_NONE: i8 = 0;

/// Kafka request header (v1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestHeader {
    /// Kafka API key.
    pub api_key: i16,
    /// Kafka API version.
    pub api_version: i16,
    /// Client-assigned correlation ID echoed by the broker.
    pub correlation_id: i32,
    /// Optional client identifier string.
    pub client_id: Option<String>,
}

/// Broker metadata entry returned in [`MetadataResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerMetadata {
    /// Broker node ID.
    pub node_id: i32,
    /// Broker hostname or IP.
    pub host: String,
    /// Broker TCP port.
    pub port: i32,
}

/// Partition metadata entry returned in [`TopicMetadata`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionMetadata {
    /// Broker error code (`0` means success).
    pub error_code: i16,
    /// Partition index.
    pub partition_id: i32,
    /// Leader broker node ID.
    pub leader: i32,
    /// Replica broker node IDs.
    pub replicas: Vec<i32>,
    /// In-sync replica broker node IDs.
    pub isr: Vec<i32>,
}

/// Topic metadata entry returned in [`MetadataResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicMetadata {
    /// Broker error code (`0` means success).
    pub error_code: i16,
    /// Topic name.
    pub name: String,
    /// Partition metadata list.
    pub partitions: Vec<PartitionMetadata>,
}

/// `Metadata` v0 request payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataRequest {
    /// Topics to query (empty requests all topics).
    pub topics: Vec<String>,
}

/// `Metadata` v0 response payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataResponse {
    /// Cluster brokers.
    pub brokers: Vec<BrokerMetadata>,
    /// Topic metadata entries.
    pub topics: Vec<TopicMetadata>,
}

/// `ListOffsets` v0 request payload for a single topic/partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsRequest {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// Timestamp (`-2` for earliest, `-1` for latest, or epoch milliseconds).
    pub timestamp: i64,
    /// Maximum number of offsets to return.
    pub max_num_offsets: i32,
}

/// Partition-level response entry in [`ListOffsetsTopicResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsPartitionResponse {
    /// Partition index.
    pub partition: i32,
    /// Broker error code (`0` means success).
    pub error_code: i16,
    /// Returned offsets.
    pub offsets: Vec<i64>,
}

/// Topic-level response entry in [`ListOffsetsResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsTopicResponse {
    /// Topic name.
    pub topic: String,
    /// Per-partition offset responses.
    pub partitions: Vec<ListOffsetsPartitionResponse>,
}

/// `ListOffsets` v0 response payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsResponse {
    /// Topic offset responses.
    pub topics: Vec<ListOffsetsTopicResponse>,
}

/// Outbound message encoded into a MessageSet v1 (`magic = 1`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceMessage {
    /// Optional message key bytes.
    pub key: Option<Vec<u8>>,
    /// Optional message value bytes.
    pub value: Option<Vec<u8>>,
    /// Record timestamp in Unix epoch milliseconds.
    pub timestamp_ms: i64,
}

/// `Produce` v2 request payload for a single topic/partition batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceRequest {
    /// Required acknowledgements (`1` = leader ack).
    pub acks: i16,
    /// Broker-side request timeout in milliseconds.
    pub timeout_ms: i32,
    /// Target topic name.
    pub topic: String,
    /// Target partition index.
    pub partition: i32,
    /// Batch of messages to produce.
    pub messages: Vec<ProduceMessage>,
}

/// Partition-level response entry in [`ProduceTopicResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducePartitionResponse {
    /// Partition index.
    pub partition: i32,
    /// Broker error code (`0` means success).
    pub error_code: i16,
    /// Assigned base offset.
    pub base_offset: i64,
    /// Broker log append timestamp (`-1` if create-time is used).
    pub log_append_time_ms: i64,
}

/// Topic-level response entry in [`ProduceResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceTopicResponse {
    /// Topic name.
    pub topic: String,
    /// Partition responses.
    pub partitions: Vec<ProducePartitionResponse>,
}

/// `Produce` v2 response payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceResponse {
    /// Topic produce responses.
    pub topics: Vec<ProduceTopicResponse>,
    /// Broker throttle time in milliseconds.
    pub throttle_time_ms: i32,
}

/// Decoded message from a Kafka MessageSet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchedMessage {
    /// Broker-assigned message offset.
    pub offset: i64,
    /// Record timestamp in Unix epoch milliseconds (`0` for MessageSet v0).
    pub timestamp_ms: i64,
    /// Optional message key bytes.
    pub key: Option<Vec<u8>>,
    /// Optional message value bytes.
    pub value: Option<Vec<u8>>,
}

/// `Fetch` v1 request payload for a single topic/partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchRequest {
    /// Maximum time in milliseconds the broker should wait for `min_bytes`.
    pub max_wait_ms: i32,
    /// Minimum bytes to accumulate before responding.
    pub min_bytes: i32,
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// Starting offset to fetch from.
    pub fetch_offset: i64,
    /// Maximum bytes to return for this partition.
    pub max_bytes: i32,
}

/// Partition-level response entry in [`FetchTopicResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchPartitionResponse {
    /// Partition index.
    pub partition: i32,
    /// Broker error code (`0` means success).
    pub error_code: i16,
    /// Partition high watermark offset.
    pub high_watermark: i64,
    /// CRC32-verified decoded messages.
    pub messages: Vec<FetchedMessage>,
}

/// Topic-level response entry in [`FetchResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchTopicResponse {
    /// Topic name.
    pub topic: String,
    /// Partition fetch responses.
    pub partitions: Vec<FetchPartitionResponse>,
}

/// `Fetch` v1 response payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchResponse {
    /// Broker throttle time in milliseconds.
    pub throttle_time_ms: i32,
    /// Topic fetch responses.
    pub topics: Vec<FetchTopicResponse>,
}

// ---------------------------------------------------------------------------
// Wire Encoding / Decoding Helpers
// ---------------------------------------------------------------------------

/// Big-endian Kafka wire buffer writer.
#[derive(Debug, Default)]
struct WireWriter {
    buf: Vec<u8>,
}

impl WireWriter {
    fn new() -> Self {
        Self { buf: Vec::new() }
    }

    fn write_i8(&mut self, v: i8) {
        self.buf.push(v as u8);
    }

    fn write_i16(&mut self, v: i16) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    fn write_i32(&mut self, v: i32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    fn write_u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    fn write_i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    fn write_string(&mut self, s: &str) -> Result<(), AddaxException> {
        let len = i16::try_from(s.len()).map_err(|_| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Kafka string exceeds i16::MAX bytes ({} bytes)", s.len()),
            )
        })?;
        self.write_i16(len);
        self.buf.extend_from_slice(s.as_bytes());
        Ok(())
    }

    fn write_nullable_string(&mut self, s: Option<&str>) -> Result<(), AddaxException> {
        match s {
            None => {
                self.write_i16(-1);
                Ok(())
            }
            Some(text) => self.write_string(text),
        }
    }

    fn write_bytes(&mut self, data: Option<&[u8]>) -> Result<(), AddaxException> {
        match data {
            None => {
                self.write_i32(-1);
                Ok(())
            }
            Some(slice) => {
                let len = i32::try_from(slice.len()).map_err(|_| {
                    AddaxException::new(
                        ErrorCode::ExecuteFail,
                        format!(
                            "Kafka byte field exceeds i32::MAX bytes ({} bytes)",
                            slice.len()
                        ),
                    )
                })?;
                self.write_i32(len);
                self.buf.extend_from_slice(slice);
                Ok(())
            }
        }
    }

    fn write_raw(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    fn into_vec(self) -> Vec<u8> {
        self.buf
    }
}

/// Big-endian Kafka wire buffer reader.
#[derive(Debug)]
struct WireReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> WireReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn read_slice(&mut self, len: usize) -> Result<&'a [u8], AddaxException> {
        let end = self.pos.checked_add(len).ok_or_else(|| {
            AddaxException::new(ErrorCode::ExecuteFail, "Kafka wire buffer offset overflow")
        })?;
        if end > self.buf.len() {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!(
                    "Unexpected EOF reading Kafka frame: needed {len} bytes, only {} remaining",
                    self.remaining()
                ),
            ));
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_i8(&mut self) -> Result<i8, AddaxException> {
        let s = self.read_slice(1)?;
        Ok(s[0] as i8)
    }

    fn read_i16(&mut self) -> Result<i16, AddaxException> {
        let s = self.read_slice(2)?;
        Ok(i16::from_be_bytes([s[0], s[1]]))
    }

    fn read_i32(&mut self) -> Result<i32, AddaxException> {
        let s = self.read_slice(4)?;
        Ok(i32::from_be_bytes([s[0], s[1], s[2], s[3]]))
    }

    fn read_u32(&mut self) -> Result<u32, AddaxException> {
        let s = self.read_slice(4)?;
        Ok(u32::from_be_bytes([s[0], s[1], s[2], s[3]]))
    }

    fn read_i64(&mut self) -> Result<i64, AddaxException> {
        let s = self.read_slice(8)?;
        Ok(i64::from_be_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    fn read_string(&mut self) -> Result<String, AddaxException> {
        let len = self.read_i16()?;
        if len < 0 {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Invalid negative Kafka string length: {len}"),
            ));
        }
        let ulen = usize::try_from(len).map_err(|_| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Invalid Kafka string length: {len}"),
            )
        })?;
        let bytes = self.read_slice(ulen)?;
        String::from_utf8(bytes.to_vec()).map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Invalid UTF-8 in Kafka string: {e}"),
            )
        })
    }

    fn read_bytes(&mut self) -> Result<Option<Vec<u8>>, AddaxException> {
        let len = self.read_i32()?;
        if len == -1 {
            return Ok(None);
        }
        if len < -1 {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Invalid negative Kafka bytes length: {len}"),
            ));
        }
        let ulen = usize::try_from(len).map_err(|_| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Invalid Kafka bytes length: {len}"),
            )
        })?;
        let slice = self.read_slice(ulen)?;
        Ok(Some(slice.to_vec()))
    }

    fn read_array_len(&mut self) -> Result<usize, AddaxException> {
        let len = self.read_i32()?;
        if len <= 0 {
            return Ok(0);
        }
        usize::try_from(len).map_err(|_| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Invalid Kafka array length: {len}"),
            )
        })
    }
}

/// Wraps a Kafka request header and body in a big-endian `i32` length-prefixed frame.
pub fn encode_request_frame(
    header: &RequestHeader,
    body: &[u8],
) -> Result<Vec<u8>, AddaxException> {
    let mut payload = WireWriter::new();
    payload.write_i16(header.api_key);
    payload.write_i16(header.api_version);
    payload.write_i32(header.correlation_id);
    payload.write_nullable_string(header.client_id.as_deref())?;
    payload.write_raw(body);
    let payload_bytes = payload.into_vec();

    let frame_len = i32::try_from(payload_bytes.len()).map_err(|_| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!(
                "Kafka request frame exceeds i32::MAX bytes ({} bytes)",
                payload_bytes.len()
            ),
        )
    })?;

    let mut framed = Vec::with_capacity(4 + payload_bytes.len());
    framed.extend_from_slice(&frame_len.to_be_bytes());
    framed.extend_from_slice(&payload_bytes);
    Ok(framed)
}

/// Encodes a batch of [`ProduceMessage`] values into a CRC32-protected Kafka MessageSet v1
/// (`magic = 1`, `attributes = 0`, `timestamp = epoch_ms`).
pub fn encode_message_set(messages: &[ProduceMessage]) -> Result<Vec<u8>, AddaxException> {
    let mut out = WireWriter::new();
    for (idx, msg) in messages.iter().enumerate() {
        let mut inner = WireWriter::new();
        inner.write_i8(MESSAGE_MAGIC_V1);
        inner.write_i8(ATTRIBUTES_NONE);
        inner.write_i64(msg.timestamp_ms);
        inner.write_bytes(msg.key.as_deref())?;
        inner.write_bytes(msg.value.as_deref())?;
        let inner_bytes = inner.into_vec();

        let crc = crc32fast::hash(&inner_bytes);
        let msg_size = i32::try_from(4 + inner_bytes.len()).map_err(|_| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!(
                    "Kafka message exceeds i32::MAX bytes ({} bytes)",
                    4 + inner_bytes.len()
                ),
            )
        })?;
        let offset = i64::try_from(idx).map_err(|_| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                "Kafka batch offset overflow during encoding",
            )
        })?;

        out.write_i64(offset);
        out.write_i32(msg_size);
        out.write_u32(crc);
        out.write_raw(&inner_bytes);
    }
    Ok(out.into_vec())
}

/// Decodes a Kafka MessageSet (v1 `magic = 1` or v0 `magic = 0`) and verifies CRC32 on every
/// complete record.
///
/// Returns `Err(AddaxException(ExecuteFail))` immediately if any record fails CRC32 validation
/// or carries an unsupported magic byte or compression attribute.
pub fn decode_message_set(bytes: &[u8]) -> Result<Vec<FetchedMessage>, AddaxException> {
    let mut reader = WireReader::new(bytes);
    let mut messages = Vec::new();

    while reader.remaining() > 0 {
        if reader.remaining() < 12 {
            if messages.is_empty() {
                return Err(AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!(
                        "Truncated Kafka MessageSet header ({} bytes remaining)",
                        reader.remaining()
                    ),
                ));
            }
            break;
        }

        let offset = reader.read_i64()?;
        let message_size = reader.read_i32()?;
        if message_size < 6 {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Invalid Kafka message size: {message_size}"),
            ));
        }
        let msg_len = usize::try_from(message_size).map_err(|_| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Invalid Kafka message size: {message_size}"),
            )
        })?;

        if reader.remaining() < msg_len {
            if messages.is_empty() {
                return Err(AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!(
                        "Truncated Kafka message body: expected {msg_len} bytes, only {} remaining",
                        reader.remaining()
                    ),
                ));
            }
            break;
        }

        let msg_slice = reader.read_slice(msg_len)?;
        let mut msg_reader = WireReader::new(msg_slice);
        let expected_crc = msg_reader.read_u32()?;
        let payload_after_crc = &msg_slice[4..];
        let actual_crc = crc32fast::hash(payload_after_crc);
        if actual_crc != expected_crc {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!(
                    "Kafka message CRC32 mismatch at offset {offset}: expected 0x{expected_crc:08x}, computed 0x{actual_crc:08x}"
                ),
            ));
        }

        let magic = msg_reader.read_i8()?;
        let attributes = msg_reader.read_i8()?;
        let compression = attributes & 0x07;
        if compression != 0 {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!(
                    "Unsupported Kafka message compression codec {compression} at offset {offset}"
                ),
            ));
        }

        let timestamp_ms = match magic {
            MESSAGE_MAGIC_V1 => msg_reader.read_i64()?,
            MESSAGE_MAGIC_V0 => 0,
            other => {
                return Err(AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("Unsupported Kafka message magic version {other} at offset {offset}"),
                ));
            }
        };

        let key = msg_reader.read_bytes()?;
        let value = msg_reader.read_bytes()?;

        messages.push(FetchedMessage {
            offset,
            timestamp_ms,
            key,
            value,
        });
    }

    Ok(messages)
}

/// Encodes a `Metadata` v0 request body.
pub fn encode_metadata_request(req: &MetadataRequest) -> Result<Vec<u8>, AddaxException> {
    let mut writer = WireWriter::new();
    let count = i32::try_from(req.topics.len()).map_err(|_| {
        AddaxException::new(ErrorCode::ExecuteFail, "Too many topics in MetadataRequest")
    })?;
    writer.write_i32(count);
    for topic in &req.topics {
        writer.write_string(topic)?;
    }
    Ok(writer.into_vec())
}

/// Decodes a `Metadata` v0 response body (after the 4-byte `correlation_id`).
pub fn decode_metadata_response(body: &[u8]) -> Result<MetadataResponse, AddaxException> {
    let mut reader = WireReader::new(body);
    let broker_count = reader.read_array_len()?;
    let mut brokers = Vec::with_capacity(broker_count);
    for _ in 0..broker_count {
        let node_id = reader.read_i32()?;
        let host = reader.read_string()?;
        let port = reader.read_i32()?;
        brokers.push(BrokerMetadata {
            node_id,
            host,
            port,
        });
    }

    let topic_count = reader.read_array_len()?;
    let mut topics = Vec::with_capacity(topic_count);
    for _ in 0..topic_count {
        let error_code = reader.read_i16()?;
        let name = reader.read_string()?;
        let part_count = reader.read_array_len()?;
        let mut partitions = Vec::with_capacity(part_count);
        for _ in 0..part_count {
            let p_err = reader.read_i16()?;
            let partition_id = reader.read_i32()?;
            let leader = reader.read_i32()?;
            let replica_count = reader.read_array_len()?;
            let mut replicas = Vec::with_capacity(replica_count);
            for _ in 0..replica_count {
                replicas.push(reader.read_i32()?);
            }
            let isr_count = reader.read_array_len()?;
            let mut isr = Vec::with_capacity(isr_count);
            for _ in 0..isr_count {
                isr.push(reader.read_i32()?);
            }
            partitions.push(PartitionMetadata {
                error_code: p_err,
                partition_id,
                leader,
                replicas,
                isr,
            });
        }
        topics.push(TopicMetadata {
            error_code,
            name,
            partitions,
        });
    }

    Ok(MetadataResponse { brokers, topics })
}

/// Encodes a `ListOffsets` v0 request body.
pub fn encode_list_offsets_request(req: &ListOffsetsRequest) -> Result<Vec<u8>, AddaxException> {
    let mut writer = WireWriter::new();
    writer.write_i32(-1); // replica_id = -1 (normal consumer)
    writer.write_i32(1); // 1 topic
    writer.write_string(&req.topic)?;
    writer.write_i32(1); // 1 partition
    writer.write_i32(req.partition);
    writer.write_i64(req.timestamp);
    writer.write_i32(req.max_num_offsets);
    Ok(writer.into_vec())
}

/// Decodes a `ListOffsets` v0 response body (after the 4-byte `correlation_id`).
pub fn decode_list_offsets_response(body: &[u8]) -> Result<ListOffsetsResponse, AddaxException> {
    let mut reader = WireReader::new(body);
    let topic_count = reader.read_array_len()?;
    let mut topics = Vec::with_capacity(topic_count);
    for _ in 0..topic_count {
        let topic = reader.read_string()?;
        let part_count = reader.read_array_len()?;
        let mut partitions = Vec::with_capacity(part_count);
        for _ in 0..part_count {
            let partition = reader.read_i32()?;
            let error_code = reader.read_i16()?;
            let offset_count = reader.read_array_len()?;
            let mut offsets = Vec::with_capacity(offset_count);
            for _ in 0..offset_count {
                offsets.push(reader.read_i64()?);
            }
            partitions.push(ListOffsetsPartitionResponse {
                partition,
                error_code,
                offsets,
            });
        }
        topics.push(ListOffsetsTopicResponse { topic, partitions });
    }
    Ok(ListOffsetsResponse { topics })
}

/// Encodes a `Produce` v2 request body with CRC32-verified MessageSet v1 (`magic = 1`).
pub fn encode_produce_request(req: &ProduceRequest) -> Result<Vec<u8>, AddaxException> {
    let message_set = encode_message_set(&req.messages)?;
    let mut writer = WireWriter::new();
    writer.write_i16(req.acks);
    writer.write_i32(req.timeout_ms);
    writer.write_i32(1); // 1 topic
    writer.write_string(&req.topic)?;
    writer.write_i32(1); // 1 partition
    writer.write_i32(req.partition);
    writer.write_bytes(Some(&message_set))?;
    Ok(writer.into_vec())
}

/// Decodes a `Produce` v2 response body (after the 4-byte `correlation_id`).
pub fn decode_produce_response(body: &[u8]) -> Result<ProduceResponse, AddaxException> {
    let mut reader = WireReader::new(body);
    let topic_count = reader.read_array_len()?;
    let mut topics = Vec::with_capacity(topic_count);
    for _ in 0..topic_count {
        let topic = reader.read_string()?;
        let part_count = reader.read_array_len()?;
        let mut partitions = Vec::with_capacity(part_count);
        for _ in 0..part_count {
            let partition = reader.read_i32()?;
            let error_code = reader.read_i16()?;
            let base_offset = reader.read_i64()?;
            let log_append_time_ms = reader.read_i64()?;
            partitions.push(ProducePartitionResponse {
                partition,
                error_code,
                base_offset,
                log_append_time_ms,
            });
        }
        topics.push(ProduceTopicResponse { topic, partitions });
    }
    let throttle_time_ms = reader.read_i32()?;
    Ok(ProduceResponse {
        topics,
        throttle_time_ms,
    })
}

/// Encodes a `Fetch` v1 request body.
pub fn encode_fetch_request(req: &FetchRequest) -> Result<Vec<u8>, AddaxException> {
    let mut writer = WireWriter::new();
    writer.write_i32(-1); // replica_id = -1
    writer.write_i32(req.max_wait_ms);
    writer.write_i32(req.min_bytes);
    writer.write_i32(1); // 1 topic
    writer.write_string(&req.topic)?;
    writer.write_i32(1); // 1 partition
    writer.write_i32(req.partition);
    writer.write_i64(req.fetch_offset);
    writer.write_i32(req.max_bytes);
    Ok(writer.into_vec())
}

/// Decodes a `Fetch` v1 response body (after the 4-byte `correlation_id`), verifying CRC32
/// on all returned MessageSet records.
pub fn decode_fetch_response(body: &[u8]) -> Result<FetchResponse, AddaxException> {
    let mut reader = WireReader::new(body);
    let throttle_time_ms = reader.read_i32()?;
    let topic_count = reader.read_array_len()?;
    let mut topics = Vec::with_capacity(topic_count);
    for _ in 0..topic_count {
        let topic = reader.read_string()?;
        let part_count = reader.read_array_len()?;
        let mut partitions = Vec::with_capacity(part_count);
        for _ in 0..part_count {
            let partition = reader.read_i32()?;
            let error_code = reader.read_i16()?;
            let high_watermark = reader.read_i64()?;
            let raw_set = reader.read_bytes()?.unwrap_or_default();
            let messages = if error_code == 0 && !raw_set.is_empty() {
                decode_message_set(&raw_set)?
            } else {
                Vec::new()
            };
            partitions.push(FetchPartitionResponse {
                partition,
                error_code,
                high_watermark,
                messages,
            });
        }
        topics.push(FetchTopicResponse { topic, partitions });
    }
    Ok(FetchResponse {
        throttle_time_ms,
        topics,
    })
}

// ---------------------------------------------------------------------------
// Blocking TCP Kafka Client
// ---------------------------------------------------------------------------

/// Blocking pure-Rust Kafka binary protocol client backed by `std::net::TcpStream`.
#[derive(Debug)]
pub struct KafkaClient {
    stream: TcpStream,
    client_id: String,
    next_correlation_id: i32,
}

impl KafkaClient {
    /// Connects to the first reachable broker in `bootstrap_servers` (comma-separated `host:port`)
    /// using `timeout` for connect, read, and write operations.
    ///
    /// Fails closed with [`ErrorCode::ConnectError`] if no broker can be resolved or reached.
    pub fn connect(
        bootstrap_servers: &str,
        client_id: impl Into<String>,
        timeout: Duration,
    ) -> Result<Self, AddaxException> {
        Self::connect_with_timeouts(bootstrap_servers, client_id, timeout, timeout, timeout)
    }

    /// Connects to the first reachable broker in `bootstrap_servers` with distinct connect,
    /// read, and write timeouts.
    pub fn connect_with_timeouts(
        bootstrap_servers: &str,
        client_id: impl Into<String>,
        connect_timeout: Duration,
        read_timeout: Duration,
        write_timeout: Duration,
    ) -> Result<Self, AddaxException> {
        let brokers = parse_broker_addresses(bootstrap_servers)?;
        let mut last_error = String::new();

        for broker in &brokers {
            match broker.to_socket_addrs() {
                Ok(addrs) => {
                    let resolved: Vec<SocketAddr> = addrs.collect();
                    if resolved.is_empty() {
                        last_error = format!("no socket addresses resolved for '{broker}'");
                        continue;
                    }
                    for addr in resolved {
                        match TcpStream::connect_timeout(&addr, connect_timeout) {
                            Ok(stream) => {
                                stream.set_read_timeout(Some(read_timeout)).map_err(|e| {
                                    AddaxException::new(
                                        ErrorCode::ConnectError,
                                        format!("failed to set Kafka read timeout: {e}"),
                                    )
                                })?;
                                stream.set_write_timeout(Some(write_timeout)).map_err(|e| {
                                    AddaxException::new(
                                        ErrorCode::ConnectError,
                                        format!("failed to set Kafka write timeout: {e}"),
                                    )
                                })?;
                                let _ = stream.set_nodelay(true);
                                return Ok(Self {
                                    stream,
                                    client_id: client_id.into(),
                                    next_correlation_id: 1,
                                });
                            }
                            Err(e) => {
                                last_error = format!("connect to {addr} failed: {e}");
                            }
                        }
                    }
                }
                Err(e) => {
                    last_error = format!("DNS resolution failed for '{broker}': {e}");
                }
            }
        }

        Err(AddaxException::new(
            ErrorCode::ConnectError,
            format!(
                "Unable to connect to Kafka bootstrap servers '{bootstrap_servers}': {last_error}"
            ),
        ))
    }

    /// Sends a `Metadata` v0 request and fails closed if any requested topic or partition
    /// carries a non-zero broker error code.
    pub fn metadata(&mut self, topics: &[&str]) -> Result<MetadataResponse, AddaxException> {
        let req = MetadataRequest {
            topics: topics.iter().map(|t| (*t).to_owned()).collect(),
        };
        let body = encode_metadata_request(&req)?;
        let resp_body = self.send_and_recv(API_KEY_METADATA, API_VERSION_METADATA, &body)?;
        let resp = decode_metadata_response(&resp_body)?;

        for topic in &resp.topics {
            if topic.error_code != 0 {
                return Err(AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!(
                        "Kafka Metadata error for topic '{}': broker error_code={}",
                        topic.name, topic.error_code
                    ),
                ));
            }
            for part in &topic.partitions {
                if part.error_code != 0 {
                    return Err(AddaxException::new(
                        ErrorCode::ExecuteFail,
                        format!(
                            "Kafka Metadata error for topic '{}' partition {}: broker error_code={}",
                            topic.name, part.partition_id, part.error_code
                        ),
                    ));
                }
            }
        }

        Ok(resp)
    }

    /// Sends a `ListOffsets` v0 request for `(topic, partition)` at `timestamp`
    /// (`OFFSET_EARLIEST = -2`, `OFFSET_LATEST = -1`, or epoch ms) and returns the first offset.
    pub fn list_offsets(
        &mut self,
        topic: &str,
        partition: i32,
        timestamp: i64,
    ) -> Result<i64, AddaxException> {
        let req = ListOffsetsRequest {
            topic: topic.to_owned(),
            partition,
            timestamp,
            max_num_offsets: 1,
        };
        let body = encode_list_offsets_request(&req)?;
        let resp_body =
            self.send_and_recv(API_KEY_LIST_OFFSETS, API_VERSION_LIST_OFFSETS, &body)?;
        let resp = decode_list_offsets_response(&resp_body)?;

        for t in resp.topics {
            if t.topic != topic {
                continue;
            }
            for p in t.partitions {
                if p.partition != partition {
                    continue;
                }
                if p.error_code != 0 {
                    return Err(AddaxException::new(
                        ErrorCode::ExecuteFail,
                        format!(
                            "Kafka ListOffsets error for topic '{topic}' partition {partition}: broker error_code={}",
                            p.error_code
                        ),
                    ));
                }
                return p.offsets.first().copied().ok_or_else(|| {
                    AddaxException::new(
                        ErrorCode::ExecuteFail,
                        format!(
                            "Kafka ListOffsets returned empty offset list for topic '{topic}' partition {partition}"
                        ),
                    )
                });
            }
        }

        Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("Kafka ListOffsets response missing topic '{topic}' partition {partition}"),
        ))
    }

    /// Sends a `Produce` v2 request carrying a CRC32-verified MessageSet v1 batch.
    pub fn produce(
        &mut self,
        topic: &str,
        partition: i32,
        messages: &[ProduceMessage],
        acks: i16,
        timeout_ms: i32,
    ) -> Result<ProducePartitionResponse, AddaxException> {
        let req = ProduceRequest {
            acks,
            timeout_ms,
            topic: topic.to_owned(),
            partition,
            messages: messages.to_vec(),
        };
        let body = encode_produce_request(&req)?;
        let resp_body = self.send_and_recv(API_KEY_PRODUCE, API_VERSION_PRODUCE, &body)?;
        let resp = decode_produce_response(&resp_body)?;

        for t in resp.topics {
            if t.topic != topic {
                continue;
            }
            for p in t.partitions {
                if p.partition != partition {
                    continue;
                }
                if p.error_code != 0 {
                    return Err(AddaxException::new(
                        ErrorCode::ExecuteFail,
                        format!(
                            "Kafka Produce error for topic '{topic}' partition {partition}: broker error_code={}",
                            p.error_code
                        ),
                    ));
                }
                return Ok(p);
            }
        }

        Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("Kafka Produce response missing topic '{topic}' partition {partition}"),
        ))
    }

    /// Sends a `Fetch` v1 request for `(topic, partition)` starting at `fetch_offset`.
    pub fn fetch(
        &mut self,
        topic: &str,
        partition: i32,
        fetch_offset: i64,
        max_wait_ms: i32,
        max_bytes: i32,
    ) -> Result<FetchPartitionResponse, AddaxException> {
        let req = FetchRequest {
            max_wait_ms,
            min_bytes: 1,
            topic: topic.to_owned(),
            partition,
            fetch_offset,
            max_bytes,
        };
        let body = encode_fetch_request(&req)?;
        let resp_body = self.send_and_recv(API_KEY_FETCH, API_VERSION_FETCH, &body)?;
        let resp = decode_fetch_response(&resp_body)?;

        for t in resp.topics {
            if t.topic != topic {
                continue;
            }
            for p in t.partitions {
                if p.partition != partition {
                    continue;
                }
                if p.error_code != 0 {
                    return Err(AddaxException::new(
                        ErrorCode::ExecuteFail,
                        format!(
                            "Kafka Fetch error for topic '{topic}' partition {partition}: broker error_code={}",
                            p.error_code
                        ),
                    ));
                }
                return Ok(p);
            }
        }

        Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("Kafka Fetch response missing topic '{topic}' partition {partition}"),
        ))
    }

    fn send_and_recv(
        &mut self,
        api_key: i16,
        api_version: i16,
        body: &[u8],
    ) -> Result<Vec<u8>, AddaxException> {
        let correlation_id = self.next_correlation_id;
        self.next_correlation_id = self.next_correlation_id.wrapping_add(1);
        if self.next_correlation_id <= 0 {
            self.next_correlation_id = 1;
        }

        let header = RequestHeader {
            api_key,
            api_version,
            correlation_id,
            client_id: Some(self.client_id.clone()),
        };
        let frame = encode_request_frame(&header, body)?;

        self.stream.write_all(&frame).map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Failed to write Kafka request (api_key={api_key}): {e}"),
            )
        })?;
        self.stream.flush().map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Failed to flush Kafka request (api_key={api_key}): {e}"),
            )
        })?;

        let mut len_buf = [0u8; 4];
        self.stream.read_exact(&mut len_buf).map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Failed to read Kafka response length (api_key={api_key}): {e}"),
            )
        })?;
        let resp_len_i32 = i32::from_be_bytes(len_buf);
        if resp_len_i32 < 4 {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Invalid Kafka response frame length: {resp_len_i32}"),
            ));
        }
        let resp_len = usize::try_from(resp_len_i32).map_err(|_| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Invalid Kafka response frame length: {resp_len_i32}"),
            )
        })?;
        if resp_len > MAX_FRAME_BYTES {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Kafka response frame length {resp_len} exceeds limit {MAX_FRAME_BYTES}"),
            ));
        }

        let mut payload = vec![0u8; resp_len];
        self.stream.read_exact(&mut payload).map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Failed to read Kafka response body (api_key={api_key}): {e}"),
            )
        })?;

        let resp_corr_id = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
        if resp_corr_id != correlation_id {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!(
                    "Kafka correlation_id mismatch: expected {correlation_id}, got {resp_corr_id}"
                ),
            ));
        }

        Ok(payload[4..].to_vec())
    }
}

// ---------------------------------------------------------------------------
// Shared Config & Address Helpers
// ---------------------------------------------------------------------------

/// Parses a comma-separated Kafka bootstrap server list into `host:port` strings.
pub(crate) fn parse_broker_addresses(raw: &str) -> Result<Vec<String>, AddaxException> {
    let mut out = Vec::new();
    for entry in raw.split(',') {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            continue;
        }
        let without_scheme = trimmed
            .strip_prefix("PLAINTEXT://")
            .or_else(|| trimmed.strip_prefix("plaintext://"))
            .or_else(|| trimmed.strip_prefix("kafka://"))
            .unwrap_or(trimmed);
        if without_scheme.is_empty() {
            continue;
        }
        if has_explicit_port(without_scheme) {
            out.push(without_scheme.to_owned());
        } else {
            out.push(format!("{without_scheme}:{DEFAULT_KAFKA_PORT}"));
        }
    }
    if out.is_empty() {
        return Err(AddaxException::illegal_config_value(
            "bootstrapServers",
            raw,
        ));
    }
    Ok(out)
}

fn has_explicit_port(addr: &str) -> bool {
    if let Some(rest) = addr.strip_prefix('[') {
        rest.contains("]:")
    } else {
        addr.contains(':')
    }
}

/// Resolves bootstrap servers from `bootstrapServers`, `brokerList`, or `server` config keys.
pub(crate) fn extract_bootstrap_servers(cfg: &Configuration) -> Result<String, AddaxException> {
    for key in ["bootstrapServers", "brokerList", "server"] {
        if let Some(val) = cfg.get_string(key).map_err(map_config_err)? {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                let _ = parse_broker_addresses(trimmed)?;
                return Ok(trimmed.to_owned());
            }
        }
    }
    Err(AddaxException::missing_config(
        "bootstrapServers / brokerList / server",
    ))
}

/// Maps a [`ConfigError`] from `rdx-config` into [`AddaxException`].
#[must_use]
pub(crate) fn map_config_err(err: ConfigError) -> AddaxException {
    let code = match err.code() {
        ConfigErrorCode::RequiredValue => ErrorCode::RequiredValue,
        ConfigErrorCode::IllegalValue => ErrorCode::IllegalValue,
        ConfigErrorCode::ConfigError => ErrorCode::ConfigError,
        ConfigErrorCode::PermissionError => ErrorCode::PermissionError,
        ConfigErrorCode::ConnectError => ErrorCode::ConnectError,
        ConfigErrorCode::LoginError => ErrorCode::LoginError,
        ConfigErrorCode::ConvertNotSupport => ErrorCode::ConvertNotSupport,
        ConfigErrorCode::NotSupportType => ErrorCode::NotSupportType,
        ConfigErrorCode::ConvertOverFlow => ErrorCode::ConvertOverFlow,
        ConfigErrorCode::EncodingError => ErrorCode::EncodingError,
        ConfigErrorCode::ExecuteFail => ErrorCode::ExecuteFail,
        ConfigErrorCode::IoError => ErrorCode::IoError,
        ConfigErrorCode::RuntimeError => ErrorCode::RuntimeError,
        ConfigErrorCode::ShutDownTask => ErrorCode::ShutDownTask,
        ConfigErrorCode::WaitTimeExceed => ErrorCode::WaitTimeExceed,
        ConfigErrorCode::TaskHungExpired => ErrorCode::TaskHungExpired,
        ConfigErrorCode::PluginInstallError => ErrorCode::PluginInstallError,
        ConfigErrorCode::PluginInitError => ErrorCode::PluginInitError,
        ConfigErrorCode::OverLimitError => ErrorCode::OverLimitError,
    };
    AddaxException::new(code, err.message())
}
