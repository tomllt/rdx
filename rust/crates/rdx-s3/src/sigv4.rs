//! Pure-Rust AWS Signature Version 4 (SigV4) request signer for S3-compatible services.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use rdx_core_types::{AddaxException, ErrorCode};
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

/// Inputs required to sign an S3 HTTP request with AWS Signature Version 4.
#[derive(Debug, Clone, Copy)]
pub struct SignParams<'a> {
    /// Uppercase HTTP method (`GET`, `PUT`, `DELETE`, `HEAD`, `POST`).
    pub method: &'a str,
    /// Value of the `Host` header (e.g. `s3.us-east-1.amazonaws.com` or `127.0.0.1:9000`).
    pub host: &'a str,
    /// URI-encoded canonical path starting with `/` (e.g. `/my-bucket/path/to/file.csv`).
    pub canonical_uri: &'a str,
    /// Unencoded query parameter key/value pairs.
    pub query_params: &'a [(&'a str, &'a str)],
    /// Additional headers to include in signing (e.g. `("content-type", "text/csv")`).
    pub extra_headers: &'a [(&'a str, &'a str)],
    /// Request body bytes (empty slice for `GET` / `DELETE`).
    pub payload: &'a [u8],
    /// AWS access key ID (`accessId`).
    pub access_id: &'a str,
    /// AWS secret access key (`accessKey`).
    pub access_key: &'a str,
    /// Optional STS session token (`x-amz-security-token`).
    pub session_token: Option<&'a str>,
    /// AWS region (e.g. `us-east-1`).
    pub region: &'a str,
    /// AWS service name (typically `"s3"`).
    pub service: &'a str,
    /// UTC timestamp for `x-amz-date` and credential scope.
    pub timestamp: DateTime<Utc>,
}

/// Output headers produced by [`sign_request`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedHeaders {
    /// Complete `Authorization` header value (`AWS4-HMAC-SHA256 Credential=..., SignedHeaders=..., Signature=...`).
    pub authorization: String,
    /// `x-amz-date` header value (`YYYYMMDDTHHMMSSZ`).
    pub x_amz_date: String,
    /// `x-amz-content-sha256` lowercase hex SHA-256 digest of the payload.
    pub x_amz_content_sha256: String,
    /// Optional `x-amz-security-token` header value.
    pub x_amz_security_token: Option<String>,
    /// Canonical request string (exposed for testing and diagnostics).
    pub canonical_request: String,
    /// Semicolon-separated list of signed lowercase header names.
    pub signed_headers: String,
    /// 64-character lowercase hex signature.
    pub signature: String,
}

/// Encodes `bytes` as lowercase hexadecimal without external crate dependencies.
#[must_use]
pub fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// Computes the lowercase hex-encoded SHA-256 digest of `data`.
#[must_use]
pub fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex_encode(&hasher.finalize())
}

/// Computes HMAC-SHA256 over `data` using `key`.
///
/// # Errors
///
/// Returns [`AddaxException`] with [`ErrorCode::RuntimeError`] if HMAC initialization fails.
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> Result<[u8; 32], AddaxException> {
    let mut mac = HmacSha256::new_from_slice(key).map_err(|err| {
        AddaxException::new(
            ErrorCode::RuntimeError,
            format!("Failed to initialize HMAC-SHA256: {err}"),
        )
    })?;
    mac.update(data);
    let result = mac.finalize().into_bytes();
    let mut out = [0u8; 32];
    out.copy_from_slice(&result);
    Ok(out)
}

/// Percent-encodes `input` according to AWS Signature Version 4 `UriEncode` rules.
///
/// Unreserved characters (`A-Z`, `a-z`, `0-9`, `-`, `_`, `.`, `~`) are left untouched;
/// `/` is preserved when `encode_slash` is `false`. All other UTF-8 bytes are encoded
/// as uppercase `%XX`.
#[must_use]
pub fn uri_encode(input: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        let is_unreserved = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~');
        if is_unreserved || (!encode_slash && b == b'/') {
            out.push(char::from(b));
        } else {
            let _ = write!(&mut out, "%{b:02X}");
        }
    }
    out
}

/// Normalizes a header value per SigV4 rules: trims outer whitespace and collapses runs of
/// spaces/tabs to a single space.
fn normalize_header_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut prev_ws = false;
    for ch in value.trim().chars() {
        if ch == ' ' || ch == '\t' {
            if !prev_ws {
                out.push(' ');
                prev_ws = true;
            }
        } else {
            out.push(ch);
            prev_ws = false;
        }
    }
    out
}

/// Builds the canonical query string from unencoded `(key, value)` pairs.
#[must_use]
pub fn build_canonical_query_string(params: &[(&str, &str)]) -> String {
    if params.is_empty() {
        return String::new();
    }
    let mut encoded: Vec<(String, String)> = params
        .iter()
        .map(|(k, v)| (uri_encode(k, true), uri_encode(v, true)))
        .collect();
    encoded.sort();
    encoded
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// Signs an HTTP request using AWS Signature Version 4.
///
/// # Errors
///
/// Returns [`AddaxException`] if HMAC-SHA256 key derivation fails.
pub fn sign_request(params: &SignParams<'_>) -> Result<SignedHeaders, AddaxException> {
    let amz_date = params.timestamp.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = params.timestamp.format("%Y%m%d").to_string();
    let payload_hash = sha256_hex(params.payload);

    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    headers.insert("host".to_owned(), normalize_header_value(params.host));
    headers.insert("x-amz-content-sha256".to_owned(), payload_hash.clone());
    headers.insert("x-amz-date".to_owned(), amz_date.clone());
    if let Some(token) = params.session_token {
        headers.insert(
            "x-amz-security-token".to_owned(),
            normalize_header_value(token),
        );
    }
    for (k, v) in params.extra_headers {
        let lower = k.trim().to_ascii_lowercase();
        if !lower.is_empty() {
            headers.insert(lower, normalize_header_value(v));
        }
    }

    let mut canonical_headers = String::new();
    let mut signed_header_names = Vec::with_capacity(headers.len());
    for (k, v) in &headers {
        let _ = writeln!(&mut canonical_headers, "{k}:{v}");
        signed_header_names.push(k.as_str());
    }
    let signed_headers = signed_header_names.join(";");
    let canonical_query = build_canonical_query_string(params.query_params);
    let canonical_uri = if params.canonical_uri.is_empty() {
        "/"
    } else {
        params.canonical_uri
    };

    let canonical_request = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        params.method,
        canonical_uri,
        canonical_query,
        canonical_headers,
        signed_headers,
        payload_hash
    );

    let credential_scope = format!(
        "{}/{}/{}/aws4_request",
        date_stamp, params.region, params.service
    );
    let canonical_request_hash = sha256_hex(canonical_request.as_bytes());
    let string_to_sign =
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{canonical_request_hash}");

    let secret_prefixed = format!("AWS4{}", params.access_key);
    let k_date = hmac_sha256(secret_prefixed.as_bytes(), date_stamp.as_bytes())?;
    let k_region = hmac_sha256(&k_date, params.region.as_bytes())?;
    let k_service = hmac_sha256(&k_region, params.service.as_bytes())?;
    let k_signing = hmac_sha256(&k_service, b"aws4_request")?;
    let signature = hex_encode(&hmac_sha256(&k_signing, string_to_sign.as_bytes())?);

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
        params.access_id, credential_scope, signed_headers, signature
    );

    Ok(SignedHeaders {
        authorization,
        x_amz_date: amz_date,
        x_amz_content_sha256: payload_hash,
        x_amz_security_token: params.session_token.map(str::to_owned),
        canonical_request,
        signed_headers,
        signature,
    })
}
