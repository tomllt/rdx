//! Database dialect enum and SQL/JDBC helpers ported from
//! `com.wgzhao.addax.rdbms.util.DataBaseType` and `WriterUtil`.

use std::fmt;

use rdx_core_types::base::constant;
use rdx_core_types::base::key;
use rdx_core_types::{AddaxException, ErrorCode};

/// Supported RDBMS dialects and their JDBC driver/SQL quoting conventions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DataBaseType {
    /// MySQL / MariaDB.
    MySql,
    /// Oracle Database.
    Oracle,
    /// Microsoft SQL Server.
    SqlServer,
    /// PostgreSQL.
    PostgreSql,
    /// ClickHouse.
    ClickHouse,
    /// SQLite embedded relational database.
    SQLite,
    /// DuckDB embedded analytical database.
    DuckDB,
    /// IBM DB2.
    Db2,
    /// PrestoDB.
    Presto,
    /// Trino.
    Trino,
    /// StarRocks (MySQL-compatible dialect).
    StarRocks,
    /// Apache Doris (MySQL-compatible dialect).
    Doris,
    /// SAP Sybase ASE.
    Sybase,
    /// SAP HANA.
    Hana,
    /// H2 Database.
    H2,
    /// TDengine time-series database.
    Tdengine,
    /// Transwarp Inceptor2.
    Inceptor,
    /// Generic RDBMS fallback.
    Rdbms,
}

impl DataBaseType {
    /// Returns the short Addax type name identifier for this dialect.
    #[must_use]
    pub const fn type_name(self) -> &'static str {
        match self {
            Self::MySql | Self::Doris | Self::StarRocks => "mysql",
            Self::Oracle => "oracle",
            Self::SqlServer => "sqlserver",
            Self::PostgreSql => "postgresql",
            Self::ClickHouse => "clickhouse",
            Self::SQLite => "sqlite",
            Self::DuckDB => "duckdb",
            Self::Db2 => "db2",
            Self::Presto => "presto",
            Self::Trino => "trino",
            Self::Sybase => "sybase",
            Self::Hana => "hana",
            Self::H2 => "h2",
            Self::Tdengine => "tdengine",
            Self::Inceptor => "inceptor2",
            Self::Rdbms => "rdbms",
        }
    }

    /// Returns the default JDBC driver class name matching upstream `DataBaseType.java`.
    #[must_use]
    pub const fn driver_class_name(self) -> &'static str {
        match self {
            Self::MySql | Self::StarRocks => "com.mysql.cj.jdbc.Driver",
            Self::Doris => "org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver",
            Self::Oracle => "oracle.jdbc.OracleDriver",
            Self::SqlServer => "com.microsoft.sqlserver.jdbc.SQLServerDriver",
            Self::PostgreSql => "org.postgresql.Driver",
            Self::ClickHouse => "com.clickhouse.jdbc.ClickHouseDriver",
            Self::SQLite => "org.sqlite.JDBC",
            Self::DuckDB => "org.duckdb.DuckDBDriver",
            Self::Db2 => "com.ibm.db2.jcc.DB2Driver",
            Self::Presto => "io.prestosql.jdbc.PrestoDriver",
            Self::Trino => "io.trino.jdbc.TrinoDriver",
            Self::Sybase => "com.sybase.jdbc4.jdbc.SybDriver",
            Self::Hana => "com.sap.db.jdbc.Driver",
            Self::H2 => "org.h2.Driver",
            Self::Tdengine => "com.taosdata.jdbc.TSDBDriver",
            Self::Inceptor => "org.apache.hive.jdbc.HiveDriver",
            Self::Rdbms => "com.wgzhao.addax.rdbms.util.DataBaseType",
        }
    }

    /// Infers [`DataBaseType`] from a JDBC URL prefix (case-insensitive).
    #[must_use]
    pub fn parse_jdbc_url_type(jdbc_url: &str) -> Option<Self> {
        parse_jdbc_url_type(jdbc_url)
    }

    /// Extracts host/IP portion from a JDBC URL if present.
    #[must_use]
    pub fn parse_ip_from_jdbc_url(jdbc_url: &str) -> Option<String> {
        let lower = jdbc_url.trim();
        let rest = lower.strip_prefix("jdbc:")?;
        let after_scheme = rest.split_once(':')?.1;
        let stripped = after_scheme
            .strip_prefix("thin:url=")
            .or_else(|| after_scheme.strip_prefix("thin:@//"))
            .or_else(|| after_scheme.strip_prefix("thin:@"))
            .or_else(|| after_scheme.strip_prefix("//"))
            .unwrap_or(after_scheme);

        let host: String = stripped
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | ',' | '-' | '_'))
            .collect();
        if host.is_empty() { None } else { Some(host) }
    }

    /// Quotes an identifier according to this dialect's rules.
    ///
    /// When `force_quote` is `false`, matches Addax `DataBaseType.quoteColumnName`:
    /// leaves `*`, `"null"`, digit-only literals, already-quoted names, single-char
    /// identifiers, and non-reserved words untouched.
    #[must_use]
    pub fn quote_identifier(self, ident: &str, force_quote: bool) -> String {
        quote_identifier(self, ident, force_quote)
    }

    /// Removes surrounding dialect quote characters (`` ` ``, `"`, or `[...]`), if present.
    #[must_use]
    pub fn unquote_identifier(ident: &str) -> &str {
        let trimmed = ident.trim();
        let bytes = trimmed.as_bytes();
        if bytes.len() >= 2 {
            let first = bytes[0];
            let last = bytes[bytes.len() - 1];
            if (first == b'`' && last == b'`')
                || (first == b'"' && last == b'"')
                || (first == b'[' && last == b']')
            {
                return &trimmed[1..trimmed.len() - 1];
            }
        }
        trimmed
    }

    /// Appends dialect-specific JDBC query parameters for reader or writer connections.
    #[must_use]
    pub fn append_jdbc_suffix(
        self,
        jdbc_url: &str,
        for_writer: bool,
        driver_class: Option<&str>,
    ) -> String {
        append_jdbc_suffix(self, jdbc_url, for_writer, driver_class)
    }

    /// Builds the `SELECT MIN(pk), MAX(pk) FROM table [WHERE (where)]` query for PK splitting.
    #[must_use]
    pub fn split_pk_range_sql(
        self,
        split_pk: &str,
        table: &str,
        where_clause: Option<&str>,
    ) -> String {
        split_pk_range_sql(self, split_pk, table, where_clause)
    }

    /// Builds a dialect-specific parameterized write SQL statement (`insert`, `replace`,
    /// `update`, or `upsert`).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] (`IllegalValue` or `ConfigError`) if `write_mode` is
    /// unsupported or `columns` is empty.
    pub fn build_insert_sql(
        self,
        write_mode: &str,
        table: &str,
        columns: &[String],
    ) -> Result<String, AddaxException> {
        build_insert_sql(self, write_mode, table, columns)
    }
}

impl fmt::Display for DataBaseType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.type_name())
    }
}

/// Infers [`DataBaseType`] from a JDBC URL prefix (case-insensitive).
#[must_use]
pub fn parse_jdbc_url_type(jdbc_url: &str) -> Option<DataBaseType> {
    let trimmed = jdbc_url.trim();
    let lower = trimmed.to_ascii_lowercase();
    let rest = lower.strip_prefix("jdbc:")?;
    let scheme = rest.split(':').next()?;
    match scheme {
        "mysql" | "mariadb" => Some(DataBaseType::MySql),
        "oracle" => Some(DataBaseType::Oracle),
        "sqlserver" | "microsoft" => Some(DataBaseType::SqlServer),
        "postgresql" | "postgres" => Some(DataBaseType::PostgreSql),
        "clickhouse" => Some(DataBaseType::ClickHouse),
        "sqlite" => Some(DataBaseType::SQLite),
        "duckdb" => Some(DataBaseType::DuckDB),
        "db2" => Some(DataBaseType::Db2),
        "presto" => Some(DataBaseType::Presto),
        "trino" => Some(DataBaseType::Trino),
        "starrocks" => Some(DataBaseType::StarRocks),
        "doris" | "arrow-flight-sql" => Some(DataBaseType::Doris),
        "sybase" => Some(DataBaseType::Sybase),
        "sap" | "hana" => Some(DataBaseType::Hana),
        "h2" => Some(DataBaseType::H2),
        "taos" | "taos-rs" | "taos-ws" | "tdengine" => Some(DataBaseType::Tdengine),
        "hive2" | "inceptor2" => Some(DataBaseType::Inceptor),
        _ => None,
    }
}

/// Quotes an identifier according to `db_type`'s rules.
#[must_use]
pub fn quote_identifier(db_type: DataBaseType, ident: &str, force_quote: bool) -> String {
    if ident.is_empty() || ident == "*" {
        return ident.to_owned();
    }
    if force_quote {
        return quote_with_dialect(db_type, ident);
    }
    if ident.len() < 2 {
        return ident.to_owned();
    }
    let first = ident.as_bytes()[0];
    if matches!(first, b'\'' | b'`' | b'"' | b'[') {
        return ident.to_owned();
    }
    if ident.eq_ignore_ascii_case("null") {
        return ident.to_owned();
    }
    if ident.bytes().all(|b| b.is_ascii_digit()) {
        return ident.to_owned();
    }
    if !constant::is_sql_reserved_word_ignore_ascii_case(ident) {
        return ident.to_owned();
    }
    quote_with_dialect(db_type, ident)
}

fn quote_with_dialect(db_type: DataBaseType, ident: &str) -> String {
    match db_type {
        DataBaseType::MySql
        | DataBaseType::Doris
        | DataBaseType::StarRocks
        | DataBaseType::Inceptor
        | DataBaseType::Tdengine => {
            if ident.len() >= 2 && ident.starts_with('`') && ident.ends_with('`') {
                ident.to_owned()
            } else {
                format!("`{}`", ident.replace('`', "``"))
            }
        }
        DataBaseType::SqlServer | DataBaseType::Sybase => {
            if ident.len() >= 2 && ident.starts_with('[') && ident.ends_with(']') {
                ident.to_owned()
            } else {
                format!("[{}]", ident.replace(']', "]]"))
            }
        }
        DataBaseType::Oracle
        | DataBaseType::PostgreSql
        | DataBaseType::Presto
        | DataBaseType::Trino
        | DataBaseType::DuckDB
        | DataBaseType::SQLite
        | DataBaseType::Db2
        | DataBaseType::Hana
        | DataBaseType::H2
        | DataBaseType::ClickHouse => {
            if ident.len() >= 2 && ident.starts_with('"') && ident.ends_with('"') {
                ident.to_owned()
            } else {
                format!("\"{}\"", ident.replace('"', "\"\""))
            }
        }
        DataBaseType::Rdbms => ident.to_owned(),
    }
}

/// Appends dialect-specific JDBC query parameters matching upstream `DataBaseType.java`.
#[must_use]
pub fn append_jdbc_suffix(
    db_type: DataBaseType,
    jdbc_url: &str,
    for_writer: bool,
    driver_class: Option<&str>,
) -> String {
    match db_type {
        DataBaseType::DuckDB => {
            if jdbc_url.contains("jdbc_stream_results") {
                jdbc_url.to_owned()
            } else {
                format!("{jdbc_url};jdbc_stream_results=true")
            }
        }
        DataBaseType::ClickHouse if for_writer => {
            if jdbc_url.contains("async_insert") {
                jdbc_url.to_owned()
            } else {
                append_query_param(jdbc_url, "clickhouse_setting_async_insert=0")
            }
        }
        DataBaseType::MySql => {
            let effective_driver = driver_class
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| db_type.driver_class_name());
            if for_writer {
                let suffix = if effective_driver == "com.mysql.jdbc.Driver"
                    || effective_driver == "com.mysql.cj.jdbc.Driver"
                {
                    "yearIsDateType=false&zeroDateTimeBehavior=convertToNull&rewriteBatchedStatements=true&tinyInt1isBit=false"
                } else {
                    "yearIsDateType=false&zeroDateTimeBehavior=CONVERT_TO_NULL&rewriteBatchedStatements=true&tinyInt1isBit=false&useSSL=false"
                };
                append_query_param(jdbc_url, suffix)
            } else {
                let mut suffix = String::new();
                if !jdbc_url.contains("yearIsDateType=") {
                    suffix.push_str("yearIsDateType=false&");
                }
                suffix.push_str(
                    "zeroDateTimeBehavior=convertToNull&tinyInt1isBit=false&rewriteBatchedStatements=true",
                );
                if effective_driver != "com.mysql.jdbc.Driver" && !jdbc_url.contains("useSSL=") {
                    suffix.push_str("&useSSL=false");
                }
                append_query_param(jdbc_url, &suffix)
            }
        }
        _ => jdbc_url.to_owned(),
    }
}

fn append_query_param(jdbc_url: &str, suffix: &str) -> String {
    if jdbc_url.contains('?') {
        format!("{jdbc_url}&{suffix}")
    } else {
        format!("{jdbc_url}?{suffix}")
    }
}

/// Builds `SELECT MIN(pk), MAX(pk) FROM table [WHERE (where)]` using dialect-quoted `split_pk`.
#[must_use]
pub fn split_pk_range_sql(
    db_type: DataBaseType,
    split_pk: &str,
    table: &str,
    where_clause: Option<&str>,
) -> String {
    let quoted_pk = quote_identifier(db_type, split_pk.trim(), false);
    let base = format!(
        "SELECT MIN({quoted_pk}), MAX({quoted_pk}) FROM {}",
        table.trim()
    );
    match where_clause.map(str::trim).filter(|w| !w.is_empty()) {
        Some(w) => format!("{base} WHERE ({w})"),
        None => base,
    }
}

/// Builds a dialect-specific parameterized write SQL statement supporting `insert`,
/// `replace`, `update`, and `upsert` modes.
///
/// # Errors
///
/// Returns [`AddaxException`] on empty `columns`, unsupported `write_mode`, or malformed
/// conflict key lists.
pub fn build_insert_sql(
    db_type: DataBaseType,
    write_mode: &str,
    table: &str,
    columns: &[String],
) -> Result<String, AddaxException> {
    if columns.is_empty() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "Column list cannot be empty when building write SQL",
        ));
    }

    let trimmed = write_mode.trim();
    let mode_lower = trimmed.to_ascii_lowercase();
    let is_insert = mode_lower.starts_with("insert");
    let is_replace = mode_lower.starts_with("replace");
    let is_update = mode_lower.starts_with("update") || mode_lower.starts_with("upsert");

    if !is_insert && !is_replace && !is_update {
        return Err(AddaxException::illegal_config_value(
            key::WRITE_MODE,
            mode_lower,
        ));
    }

    let col_list = columns.join(",");
    let placeholders = vec!["?"; columns.len()].join(",");

    if is_update {
        return match db_type {
            DataBaseType::MySql | DataBaseType::Doris | DataBaseType::StarRocks => {
                let updates: Vec<String> =
                    columns.iter().map(|c| format!("{c}=VALUES({c})")).collect();
                Ok(format!(
                    "INSERT INTO {table} ({col_list}) VALUES ({placeholders}) ON DUPLICATE KEY UPDATE {}",
                    updates.join(",")
                ))
            }
            DataBaseType::PostgreSql | DataBaseType::DuckDB | DataBaseType::SQLite => {
                let conflict_clause = build_on_conflict_clause(trimmed, columns)?;
                Ok(format!(
                    "INSERT INTO {table} ({col_list}) VALUES ({placeholders}){conflict_clause}"
                ))
            }
            DataBaseType::Oracle | DataBaseType::SqlServer => {
                build_merge_sql(db_type, trimmed, table, columns)
            }
            _ => Err(AddaxException::illegal_config_value(
                key::WRITE_MODE,
                write_mode,
            )),
        };
    }

    if is_replace {
        return match db_type {
            DataBaseType::SQLite | DataBaseType::DuckDB => Ok(format!(
                "INSERT OR REPLACE INTO {table} ({col_list}) VALUES ({placeholders})"
            )),
            _ => Ok(format!(
                "REPLACE INTO {table} ({col_list}) VALUES ({placeholders})"
            )),
        };
    }

    // Insert mode (also supports "insert or ignore" for SQLite)
    if db_type == DataBaseType::SQLite && mode_lower == "insert or ignore" {
        return Ok(format!(
            "INSERT OR IGNORE INTO {table} ({col_list}) VALUES ({placeholders})"
        ));
    }

    Ok(format!(
        "INSERT INTO {table} ({col_list}) VALUES ({placeholders})"
    ))
}

fn parse_conflict_keys(write_mode: &str) -> Result<Vec<String>, AddaxException> {
    let trimmed = write_mode.trim();
    let rest = if trimmed.len() >= 6
        && (trimmed[..6].eq_ignore_ascii_case("update")
            || trimmed[..6].eq_ignore_ascii_case("upsert"))
    {
        trimmed[6..].trim()
    } else {
        return Err(AddaxException::illegal_config_value(
            key::WRITE_MODE,
            write_mode,
        ));
    };

    if rest.len() < 2 || !rest.starts_with('(') || !rest.ends_with(')') {
        return Err(AddaxException::illegal_config_value(
            key::WRITE_MODE,
            write_mode,
        ));
    }
    let inner = rest[1..rest.len() - 1].trim();
    let keys: Vec<String> = inner
        .split(',')
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect();
    if keys.is_empty() {
        return Err(AddaxException::illegal_config_value(
            key::WRITE_MODE,
            write_mode,
        ));
    }
    Ok(keys)
}

fn is_key_column(key_columns: &[String], col: &str) -> bool {
    let norm = DataBaseType::unquote_identifier(col);
    key_columns
        .iter()
        .any(|k| DataBaseType::unquote_identifier(k).eq_ignore_ascii_case(norm))
}

fn build_on_conflict_clause(
    write_mode: &str,
    columns: &[String],
) -> Result<String, AddaxException> {
    let keys = parse_conflict_keys(write_mode)?;
    let conflict = format!("({})", keys.join(","));
    let updates: Vec<String> = columns
        .iter()
        .filter(|c| !is_key_column(&keys, c))
        .map(|c| format!("{c}=excluded.{c}"))
        .collect();
    if updates.is_empty() {
        Ok(format!(" ON CONFLICT {conflict} DO NOTHING"))
    } else {
        Ok(format!(
            " ON CONFLICT {conflict} DO UPDATE SET {}",
            updates.join(",")
        ))
    }
}

fn build_merge_sql(
    db_type: DataBaseType,
    write_mode: &str,
    table: &str,
    columns: &[String],
) -> Result<String, AddaxException> {
    let keys = parse_conflict_keys(write_mode)?;
    let mut select_parts = Vec::new();
    let mut join_parts = Vec::new();
    let mut update_parts = Vec::new();

    for col in columns {
        if is_key_column(&keys, col) {
            select_parts.push(format!("? AS {col}"));
            join_parts.push(format!("TMP.{col} = A.{col}"));
        } else {
            update_parts.push(format!("{col} = ?"));
        }
    }

    let from_dual = if db_type == DataBaseType::Oracle {
        " FROM DUAL"
    } else {
        ""
    };
    let col_list = columns.join(",");
    let placeholders = vec!["?"; columns.len()].join(",");
    let trailing = if db_type == DataBaseType::SqlServer {
        ";"
    } else {
        ""
    };

    Ok(format!(
        "MERGE INTO {table} A USING (SELECT {}{from_dual}) TMP ON ({}) WHEN MATCHED THEN UPDATE SET {} WHEN NOT MATCHED THEN INSERT ({col_list}) VALUES ({placeholders}){trailing}",
        select_parts.join(", "),
        join_parts.join(" AND "),
        update_parts.join(", ")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_jdbc_url_and_ip() {
        assert_eq!(
            parse_jdbc_url_type("jdbc:sqlite:/tmp/test.db"),
            Some(DataBaseType::SQLite)
        );
        assert_eq!(
            parse_jdbc_url_type("JDBC:MYSQL://127.0.0.1:3306/app"),
            Some(DataBaseType::MySql)
        );
        assert_eq!(
            parse_jdbc_url_type("jdbc:postgresql://localhost:5432/db"),
            Some(DataBaseType::PostgreSql)
        );
        assert_eq!(
            parse_jdbc_url_type("jdbc:duckdb:/data/a.duckdb"),
            Some(DataBaseType::DuckDB)
        );
        assert_eq!(parse_jdbc_url_type("not-a-jdbc-url"), None);

        assert_eq!(
            DataBaseType::parse_ip_from_jdbc_url("jdbc:mysql://127.0.0.1:3306/db").as_deref(),
            Some("127.0.0.1")
        );
        assert_eq!(
            DataBaseType::parse_ip_from_jdbc_url("jdbc:oracle:thin:@192.168.1.11:1521/orcl")
                .as_deref(),
            Some("192.168.1.11")
        );
    }

    #[test]
    fn quote_and_unquote_identifiers() {
        assert_eq!(
            DataBaseType::MySql.quote_identifier("select", false),
            "`select`"
        );
        assert_eq!(
            DataBaseType::MySql.quote_identifier("user_id", false),
            "user_id"
        );
        assert_eq!(
            DataBaseType::MySql.quote_identifier("user_id", true),
            "`user_id`"
        );
        assert_eq!(
            DataBaseType::SQLite.quote_identifier("order", false),
            "\"order\""
        );
        assert_eq!(DataBaseType::SQLite.quote_identifier("*", false), "*");
        assert_eq!(DataBaseType::SQLite.quote_identifier("123", false), "123");
        assert_eq!(DataBaseType::SQLite.quote_identifier("null", false), "null");
        assert_eq!(
            DataBaseType::SqlServer.quote_identifier("table", false),
            "[table]"
        );

        assert_eq!(DataBaseType::unquote_identifier("`col`"), "col");
        assert_eq!(DataBaseType::unquote_identifier("\"col\""), "col");
        assert_eq!(DataBaseType::unquote_identifier("[col]"), "col");
        assert_eq!(DataBaseType::unquote_identifier("plain"), "plain");
    }

    #[test]
    fn append_jdbc_suffix_dialects() {
        let mysql_reader =
            DataBaseType::MySql.append_jdbc_suffix("jdbc:mysql://127.0.0.1:3306/db", false, None);
        assert!(mysql_reader.contains("yearIsDateType=false"));
        assert!(mysql_reader.contains("useSSL=false"));

        let ch_writer = DataBaseType::ClickHouse.append_jdbc_suffix(
            "jdbc:clickhouse://127.0.0.1:8123/default",
            true,
            None,
        );
        assert!(ch_writer.ends_with("?clickhouse_setting_async_insert=0"));

        let duck = DataBaseType::DuckDB.append_jdbc_suffix("jdbc:duckdb:/tmp/a.db", false, None);
        assert_eq!(duck, "jdbc:duckdb:/tmp/a.db;jdbc_stream_results=true");

        let sqlite = DataBaseType::SQLite.append_jdbc_suffix("jdbc:sqlite:/tmp/a.db", false, None);
        assert_eq!(sqlite, "jdbc:sqlite:/tmp/a.db");
    }

    #[test]
    fn build_insert_sql_across_dialects() {
        let cols = vec!["id".to_owned(), "name".to_owned()];

        assert_eq!(
            DataBaseType::SQLite
                .build_insert_sql("insert", "users", &cols)
                .ok()
                .as_deref(),
            Some("INSERT INTO users (id,name) VALUES (?,?)")
        );
        assert_eq!(
            DataBaseType::SQLite
                .build_insert_sql("replace", "users", &cols)
                .ok()
                .as_deref(),
            Some("INSERT OR REPLACE INTO users (id,name) VALUES (?,?)")
        );
        assert_eq!(
            DataBaseType::SQLite
                .build_insert_sql("update(id)", "users", &cols)
                .ok()
                .as_deref(),
            Some(
                "INSERT INTO users (id,name) VALUES (?,?) ON CONFLICT (id) DO UPDATE SET name=excluded.name"
            )
        );
        assert_eq!(
            DataBaseType::PostgreSql
                .build_insert_sql("upsert(id)", "users", &["id".to_owned()])
                .ok()
                .as_deref(),
            Some("INSERT INTO users (id) VALUES (?) ON CONFLICT (id) DO NOTHING")
        );
        assert_eq!(
            DataBaseType::MySql
                .build_insert_sql("update", "users", &cols)
                .ok()
                .as_deref(),
            Some(
                "INSERT INTO users (id,name) VALUES (?,?) ON DUPLICATE KEY UPDATE id=VALUES(id),name=VALUES(name)"
            )
        );
        assert!(
            DataBaseType::SQLite
                .build_insert_sql("delete", "users", &cols)
                .is_err()
        );
        assert!(
            DataBaseType::SQLite
                .build_insert_sql("insert", "users", &[])
                .is_err()
        );
    }
}
