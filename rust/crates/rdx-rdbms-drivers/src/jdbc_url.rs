//! JDBC URL parser for MySQL, PostgreSQL, and ClickHouse endpoints.

use std::collections::BTreeMap;

use rdx_core_types::{AddaxException, ErrorCode};
use url::Url;

use crate::dialect::SqlDialect;

/// Parsed JDBC connection endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JdbcEndpoint {
    /// Target database dialect.
    pub dialect: SqlDialect,
    /// Transport scheme (`"mysql"`, `"postgresql"`, `"http"`, or `"https"`).
    pub scheme: String,
    /// Hostname or IP address.
    pub host: String,
    /// TCP port (defaulted per dialect if omitted in the JDBC URL).
    pub port: u16,
    /// Database / catalog name (may be empty if omitted).
    pub database: String,
    /// Parsed query parameters in deterministic key order.
    pub params: BTreeMap<String, String>,
}

impl JdbcEndpoint {
    /// Builds the HTTP/HTTPS base URL for ClickHouse HTTP protocol requests.
    #[must_use]
    pub fn clickhouse_http_base_url(&self) -> String {
        let http_scheme = if self.scheme.eq_ignore_ascii_case("https") {
            "https"
        } else {
            "http"
        };
        format!("{http_scheme}://{}:{}", self.host, self.port)
    }
}

/// Parses an Addax JDBC URL into a [`JdbcEndpoint`].
///
/// Supported prefixes (case-insensitive):
/// - `jdbc:mysql://host[:port][/db][?params]` (default port `3306`)
/// - `jdbc:postgresql://host[:port][/db][?params]` (default port `5432`)
/// - `jdbc:clickhouse://host[:port][/db][?params]` (default port `8123`, HTTP)
/// - `jdbc:clickhouse:http://host[:port][/db][?params]` (default port `8123`, HTTP)
/// - `jdbc:clickhouse:https://host[:port][/db][?params]` (default port `8123`, HTTPS)
///
/// # Errors
///
/// Returns [`ErrorCode::ConfigError`] if the URL is empty, has an unsupported scheme,
/// lacks a host, or cannot be parsed.
pub fn parse_jdbc_url(raw: &str) -> Result<JdbcEndpoint, AddaxException> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "JDBC URL cannot be empty",
        ));
    }

    let lower = trimmed.to_ascii_lowercase();
    let (dialect, scheme, default_port, normalized_url) = if let Some(rest) =
        strip_prefix_ignore_ascii_case(trimmed, "jdbc:mysql://")
    {
        (
            SqlDialect::MySql,
            "mysql".to_string(),
            3306_u16,
            format!("mysql://{rest}"),
        )
    } else if let Some(rest) = strip_prefix_ignore_ascii_case(trimmed, "jdbc:postgresql://") {
        (
            SqlDialect::PostgreSql,
            "postgresql".to_string(),
            5432_u16,
            format!("postgresql://{rest}"),
        )
    } else if let Some(rest) = strip_prefix_ignore_ascii_case(trimmed, "jdbc:clickhouse:https://") {
        (
            SqlDialect::ClickHouse,
            "https".to_string(),
            8123_u16,
            format!("https://{rest}"),
        )
    } else if let Some(rest) = strip_prefix_ignore_ascii_case(trimmed, "jdbc:clickhouse:http://") {
        (
            SqlDialect::ClickHouse,
            "http".to_string(),
            8123_u16,
            format!("http://{rest}"),
        )
    } else if let Some(rest) = strip_prefix_ignore_ascii_case(trimmed, "jdbc:clickhouse://") {
        (
            SqlDialect::ClickHouse,
            "http".to_string(),
            8123_u16,
            format!("http://{rest}"),
        )
    } else {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!("Unsupported or invalid JDBC URL [{lower}]"),
        ));
    };

    let parsed = Url::parse(&normalized_url).map_err(|e| {
        AddaxException::new(
            ErrorCode::ConfigError,
            format!("Invalid JDBC URL [{trimmed}]: {e}"),
        )
    })?;

    let host = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("JDBC URL [{trimmed}] is missing a hostname"),
            )
        })?
        .to_string();

    let port = parsed.port().unwrap_or(default_port);
    let database = parsed.path().trim_start_matches('/').to_string();
    let mut params = BTreeMap::new();
    for (k, v) in parsed.query_pairs() {
        params.insert(k.into_owned(), v.into_owned());
    }

    Ok(JdbcEndpoint {
        dialect,
        scheme,
        host,
        port,
        database,
        params,
    })
}

fn strip_prefix_ignore_ascii_case<'a>(input: &'a str, prefix: &str) -> Option<&'a str> {
    if input.len() < prefix.len() {
        return None;
    }
    let head = input.get(..prefix.len())?;
    if head.eq_ignore_ascii_case(prefix) {
        input.get(prefix.len()..)
    } else {
        None
    }
}
