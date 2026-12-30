#![forbid(unsafe_code)]
//! Pure-Rust Kafka binary wire protocol client and Addax-compatible `kafkareader` /
//! `kafkawriter` plugins.

pub mod kafka_reader;
pub mod kafka_writer;
pub mod protocol;

pub use kafka_reader::{KafkaMessageFormat, KafkaReaderJob, KafkaReaderTask, KafkaStartOffset};
pub use kafka_writer::{KafkaWriterJob, KafkaWriterTask};
pub use protocol::{
    API_KEY_FETCH, API_KEY_LIST_OFFSETS, API_KEY_METADATA, API_KEY_PRODUCE, API_VERSION_FETCH,
    API_VERSION_LIST_OFFSETS, API_VERSION_METADATA, API_VERSION_PRODUCE, BrokerMetadata,
    FetchPartitionResponse, FetchRequest, FetchResponse, FetchTopicResponse, FetchedMessage,
    KafkaClient, ListOffsetsPartitionResponse, ListOffsetsRequest, ListOffsetsResponse,
    ListOffsetsTopicResponse, MetadataRequest, MetadataResponse, OFFSET_EARLIEST, OFFSET_LATEST,
    PartitionMetadata, ProduceMessage, ProducePartitionResponse, ProduceRequest, ProduceResponse,
    ProduceTopicResponse, RequestHeader, TopicMetadata, decode_fetch_response,
    decode_list_offsets_response, decode_message_set, decode_metadata_response,
    decode_produce_response, encode_fetch_request, encode_list_offsets_request, encode_message_set,
    encode_metadata_request, encode_produce_request, encode_request_frame,
};
