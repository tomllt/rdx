//! Standalone callback traits and shared utility helpers for `rdx-plugins-core`.

use std::collections::VecDeque;

use encoding_rs::{EncoderResult, Encoding};
use rdx_config::ConfigError;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{AddaxError, DefaultRecord};

/// Callback sink used by reader tasks to emit records and report dirty rows.
pub trait RecordEmitter {
    /// Emits one produced record downstream.
    fn send(&mut self, record: DefaultRecord) -> Result<(), AddaxException>;

    /// Reports a dirty record (or parse failure with `None`) with a diagnostic message.
    fn dirty(&mut self, record: Option<DefaultRecord>, msg: &str);
}

/// Callback source used by writer tasks to pull records and report dirty rows.
pub trait RecordStream {
    /// Pulls the next record from upstream, or `Ok(None)` on end-of-stream.
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException>;

    /// Reports a dirty record encountered while formatting or writing.
    fn dirty(&mut self, record: DefaultRecord, msg: &str);
}

/// Simple in-memory [`RecordEmitter`] that collects emitted and dirty records.
#[derive(Debug, Default)]
pub struct VecEmitter {
    /// All records emitted via [`RecordEmitter::send`].
    pub records: Vec<DefaultRecord>,
    /// All dirty records reported via [`RecordEmitter::dirty`].
    pub dirty_records: Vec<(Option<DefaultRecord>, String)>,
}

impl VecEmitter {
    /// Creates an empty [`VecEmitter`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl RecordEmitter for VecEmitter {
    fn send(&mut self, record: DefaultRecord) -> Result<(), AddaxException> {
        self.records.push(record);
        Ok(())
    }

    fn dirty(&mut self, record: Option<DefaultRecord>, msg: &str) {
        self.dirty_records.push((record, msg.to_owned()));
    }
}

/// Simple in-memory [`RecordStream`] backed by a [`VecDeque`].
#[derive(Debug, Default)]
pub struct VecStream {
    records: VecDeque<DefaultRecord>,
    /// All dirty records reported via [`RecordStream::dirty`].
    pub dirty_records: Vec<(DefaultRecord, String)>,
}

impl VecStream {
    /// Creates a [`VecStream`] from an iterable of records.
    #[must_use]
    pub fn from_records(records: impl IntoIterator<Item = DefaultRecord>) -> Self {
        Self {
            records: records.into_iter().collect(),
            dirty_records: Vec::new(),
        }
    }
}

impl RecordStream for VecStream {
    fn next_record(&mut self) -> Result<Option<DefaultRecord>, AddaxException> {
        Ok(self.records.pop_front())
    }

    fn dirty(&mut self, record: DefaultRecord, msg: &str) {
        self.dirty_records.push((record, msg.to_owned()));
    }
}

/// Converts an `rdx_config::ConfigError` into an [`AddaxException`] preserving its numeric code.
#[must_use]
pub fn map_config_err(err: ConfigError) -> AddaxException {
    let code = ErrorCode::from_code(err.code().code()).unwrap_or(ErrorCode::ConfigError);
    AddaxException::as_addax_exception(code, err.message())
}

/// Converts an `rdx_element::AddaxError` into an [`AddaxException`] preserving its numeric code.
#[must_use]
pub fn map_element_err(err: AddaxError) -> AddaxException {
    let code = ErrorCode::from_code(err.code().code()).unwrap_or(ErrorCode::RuntimeError);
    AddaxException::as_addax_exception(code, err.message())
}

/// Resolves a character encoding label via `encoding_rs` plus common Java aliases (`US-ASCII`/`ASCII`).
#[must_use]
pub fn resolve_encoding(label: &str) -> Option<&'static Encoding> {
    let trimmed = label.trim();
    if let Some(enc) = Encoding::for_label(trimmed.as_bytes()) {
        return Some(enc);
    }
    if trimmed.eq_ignore_ascii_case("US-ASCII") || trimmed.eq_ignore_ascii_case("ASCII") {
        return Some(encoding_rs::WINDOWS_1252);
    }
    None
}

/// Encodes a UTF-8 string into bytes for `encoding`, replacing unmappable characters with `'?'`
/// to match Java's `CharsetEncoder` replacement behavior.
#[must_use]
pub fn encode_string(text: &str, encoding: &'static Encoding) -> Vec<u8> {
    if std::ptr::eq(encoding, encoding_rs::UTF_8) {
        return text.as_bytes().to_vec();
    }

    let mut encoder = encoding.new_encoder();
    let mut out = Vec::with_capacity(text.len());
    let mut buf = [0u8; 256];
    let mut remaining = text;

    loop {
        let (result, read, written) =
            encoder.encode_from_utf8_without_replacement(remaining, &mut buf, true);
        out.extend_from_slice(&buf[..written]);
        remaining = &remaining[read..];
        match result {
            EncoderResult::InputEmpty => break,
            EncoderResult::OutputFull => {}
            EncoderResult::Unmappable(_) => {
                out.push(b'?');
            }
        }
    }

    out
}

/// Standard RFC 4648 Base64 encoder (used for HTTP Basic authentication headers).
#[must_use]
pub fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);

        out.push(char::from(TABLE[usize::from(b0 >> 2)]));
        out.push(char::from(
            TABLE[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))],
        ));
        if chunk.len() > 1 {
            out.push(char::from(
                TABLE[usize::from(((b1 & 0x0f) << 2) | (b2 >> 6))],
            ));
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(char::from(TABLE[usize::from(b2 & 0x3f)]));
        } else {
            out.push('=');
        }
    }
    out
}
