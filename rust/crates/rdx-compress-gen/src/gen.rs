//! Addax `gen` subcommand and template generator ported from `addax.sh` (legacy template
//! stitching) and `com.wgzhao.addax.gen.{AddaxGen, ConnectionString}` (URI mode).

use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::path::Path;

use serde_json::{Map, Value, json};

use crate::error::{Error, Result};

/// Built-in Wave 2 `httpreader` `plugin_job_template.json`.
pub const HTTPREADER_TEMPLATE: &str = r#"{
  "name": "httpreader",
  "parameter": {
    "connection": {
      "url": "http://127.0.0.1:9090/mock/17/LDJSC/ASSET",
      "proxy": {
        "host": "http://127.0.0.1:3128",
        "auth": "user:pass"
      }
    },
    "reqParams": {
      "CURR_DATE": "2021-01-18",
      "DEPT": "9700"
    },
    "isPage": true,
    "pageParams": {
      "pageSize": {
        "key": "pageSize",
        "value": 10
      },
      "pageIndex": {
        "key": "pageNo",
        "value": 1
      }
    },
    "resultKey": "result",
    "method": "GET",
    "authConfig": {
      "url": "http://127.0.0.1:9090/mock/auth/login",
      "method": "POST",
      "reqParams": {
        "username": "demo",
        "password": "demo"
      },
      "headers": {
        "X-Auth-Client": "Addax"
      },
      "resultKey": "data.token",
      "tokenHeader": "Authorization",
      "tokenPrefix": "Bearer "
    },
    "column": [
      "CURR_DATE",
      "DEPT",
      "TOTAL_MANAGED_MARKET_VALUE",
      "TOTAL_MANAGED_MARKET_VALUE_GROWTH"
    ],
    "username": "user",
    "password": "passw0rd",
    "headers": {
      "X-Powered-by": "Addax"
    }
  }
}"#;

/// Built-in Wave 2 `jsonfilereader` `plugin_job_template.json`.
pub const JSONFILEREADER_TEMPLATE: &str = r#"{
  "name": "jsonfilereader",
  "parameter": {
    "path": [
      "/tmp/test*.json"
    ],
    "singleLine": true,
    "column": [
      {
        "index": "$.id",
        "type": "long"
      },
      {
        "index": "$.name",
        "type": "string"
      },
      {
        "index": "$.age",
        "type": "long"
      },
      {
        "index": "$.score.math",
        "type": "double"
      },
      {
        "index": "$.score.english",
        "type": "double"
      },
      {
        "index": "$.pubdate",
        "type": "date"
      },
      {
        "type": "string",
        "value": "constant string"
      }
    ]
  }
}"#;

/// Built-in Wave 2 `streamreader` `plugin_job_template.json`.
pub const STREAMREADER_TEMPLATE: &str = r#"{
  "name": "streamreader",
  "parameter": {
    "column": [
      {
        "value": "unique_id",
        "type": "string"
      },
      {
        "value": "1989-06-04 08:12:13",
        "type": "date",
        "dateFormat": "yyyy-MM-dd HH:mm:ss"
      },
      {
        "value": 1984,
        "type": "long"
      },
      {
        "value": 1989.64,
        "type": "double"
      },
      {
        "value": true,
        "type": "bool"
      },
      {
        "value": "a long text",
        "type": "bytes"
      }
    ],
    "sliceRecordCount": 10
  }
}"#;

/// Built-in Wave 2 `txtfilereader` `plugin_job_template.json`.
pub const TXTFILEREADER_TEMPLATE: &str = r#"{
  "name": "txtfilereader",
  "parameter": {
    "path": [
      "/tmp/data"
    ],
    "encoding": "UTF-8",
    "column": [
      {
        "index": 0,
        "type": "long"
      },
      {
        "index": 1,
        "type": "boolean"
      },
      {
        "index": 2,
        "type": "double"
      },
      {
        "index": 3,
        "type": "string"
      },
      {
        "index": 4,
        "type": "date",
        "format": "yyyy.MM.dd"
      }
    ],
    "fieldDelimiter": ","
  }
}"#;

/// Built-in Wave 2 `streamwriter` `plugin_job_template.json`.
pub const STREAMWRITER_TEMPLATE: &str = r#"{
  "name": "streamwriter",
  "parameter": {
    "encoding": "utf-8",
    "print": true
  }
}"#;

/// Built-in Wave 2 `txtfilewriter` `plugin_job_template.json`.
pub const TXTFILEWRITER_TEMPLATE: &str = r#"{
  "name": "txtfilewriter",
  "parameter": {
    "path": "/tmp/result",
    "fileName": "test",
    "writeMode": "truncate",
    "dateFormat": "yyyy-MM-dd"
  }
}"#;

const URI_USAGE: &str = "\
Usage: addax gen [options] <source-connection-string> --to <target>
  --to <connection-string>   target JDBC connection string, or hdfs://host:port/path (required)
  --table <table>            table name, once per side (default: same table)
  --columns a,b,c            explicit column list (default: all probed columns)
  --channel N                parallel channels (default: 1)
  --password-env VAR         read source password from environment variable
  --output <file>            write job to file instead of stdout
  --overwrite                allow overwriting an existing output file
  --no-probe                 skip schema probing, emit template skeleton
  -l                         list all reader/writer plugin names
HDFS target options (only with --to hdfs://...):
  --file-type orc|parquet|text   output file type (default: orc)
  --write-mode append|overwrite|nonConflict (default: overwrite)
  --compress NONE|GZIP|SNAPPY|LZO|BZIP2 (default: SNAPPY)
  --field-delimiter <char>       text file delimiter (default: template default)
  --encoding <charset>           text file encoding
  --file-name <name>             output file name (default: source table name)
  --have-kerberos true|false     enable kerberos (default: false)
  --kerberos-principal <p>       kerberos principal (with --have-kerberos true)
  --kerberos-keytab <path>       kerberos keytab path (with --have-kerberos true)
  --hadoop-config k=v           extra hadoop config entry (repeatable, e.g. HA nameservices)
  --hdfs-site-path <path>       path to hdfs-site.xml (alternative to --hadoop-config)
Connection string: scheme://user:password@host:port/database
";

const LEGACY_USAGE: &str = "\
Usage: addax gen [options]
Options:
\t -r specify reader plugin name
\t -w specify writer plugin name
\t -l [r|w] list all reader/writer plugin names
\t -h Print Usage and exit
";

/// Captured stdout, stderr, and exit code returned by [`run_gen`] / [`run_gen_with_registry`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenOutput {
    /// Standard output text.
    pub stdout: String,
    /// Standard error text.
    pub stderr: String,
    /// Process exit code (`0` = success, `1` = runtime/config error, `2` = missing/bad args,
    /// `3` = unknown plugin).
    pub exit_code: i32,
}

impl GenOutput {
    fn ok(stdout: String) -> Self {
        Self {
            stdout,
            stderr: String::new(),
            exit_code: 0,
        }
    }

    fn stdout_err(stdout: String, exit_code: i32) -> Self {
        Self {
            stdout,
            stderr: String::new(),
            exit_code,
        }
    }

    fn stderr_err(stderr: String, exit_code: i32) -> Self {
        Self {
            stdout: String::new(),
            stderr,
            exit_code,
        }
    }
}

/// Registry of reader and writer `plugin_job_template.json` definitions.
#[derive(Debug, Clone, Default)]
pub struct PluginRegistry {
    readers: BTreeMap<String, String>,
    writers: BTreeMap<String, String>,
}

impl PluginRegistry {
    /// Creates an empty plugin registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a registry pre-populated with the 6 built-in Wave 2 plugins
    /// (`httpreader`, `jsonfilereader`, `streamreader`, `txtfilereader`,
    /// `streamwriter`, `txtfilewriter`).
    #[must_use]
    pub fn wave2_builtin() -> Self {
        let mut reg = Self::new();
        reg.register_reader("httpreader", HTTPREADER_TEMPLATE);
        reg.register_reader("jsonfilereader", JSONFILEREADER_TEMPLATE);
        reg.register_reader("streamreader", STREAMREADER_TEMPLATE);
        reg.register_reader("txtfilereader", TXTFILEREADER_TEMPLATE);
        reg.register_writer("streamwriter", STREAMWRITER_TEMPLATE);
        reg.register_writer("txtfilewriter", TXTFILEWRITER_TEMPLATE);
        reg
    }

    /// Loads `plugin/{reader,writer}/*/plugin_job_template.json` from an Addax home directory.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Io`] if reading template files fails.
    pub fn from_addax_home(addax_home: &Path) -> Result<Self> {
        let mut reg = Self::new();
        for (kind, is_reader) in [("reader", true), ("writer", false)] {
            let dir = addax_home.join("plugin").join(kind);
            if !dir.is_dir() {
                continue;
            }
            for entry in fs::read_dir(&dir)? {
                let entry = entry?;
                let path = entry.path();
                if !path.is_dir() {
                    continue;
                }
                let template_path = path.join("plugin_job_template.json");
                if !template_path.is_file() {
                    continue;
                }
                if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                    let content = fs::read_to_string(&template_path)?;
                    if is_reader {
                        reg.register_reader(name, content);
                    } else {
                        reg.register_writer(name, content);
                    }
                }
            }
        }
        Ok(reg)
    }

    /// Registers a reader plugin template.
    pub fn register_reader(&mut self, name: impl Into<String>, template_json: impl Into<String>) {
        self.readers.insert(name.into(), template_json.into());
    }

    /// Registers a writer plugin template.
    pub fn register_writer(&mut self, name: impl Into<String>, template_json: impl Into<String>) {
        self.writers.insert(name.into(), template_json.into());
    }

    /// Returns sorted reader plugin names.
    #[must_use]
    pub fn readers(&self) -> Vec<&str> {
        self.readers.keys().map(String::as_str).collect()
    }

    /// Returns sorted writer plugin names.
    #[must_use]
    pub fn writers(&self) -> Vec<&str> {
        self.writers.keys().map(String::as_str).collect()
    }

    /// Looks up a reader plugin template by name.
    #[must_use]
    pub fn reader_template(&self, name: &str) -> Option<&str> {
        self.readers.get(name).map(String::as_str)
    }

    /// Looks up a writer plugin template by name.
    #[must_use]
    pub fn writer_template(&self, name: &str) -> Option<&str> {
        self.writers.get(name).map(String::as_str)
    }
}

/// Supported RDBMS types in `ConnectionString` (mirroring `com.wgzhao.addax.rdbms.util.DataBaseType`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DataBaseType {
    /// MySQL (`mysql://`).
    MySql,
    /// PostgreSQL (`postgresql://`).
    PostgreSQL,
    /// Oracle (`oracle://`).
    Oracle,
    /// ClickHouse (`clickhouse://`).
    ClickHouse,
    /// Microsoft SQL Server (`sqlserver://`).
    SQLServer,
    /// Sybase (`sybase://`).
    Sybase,
    /// SAP HANA (`hana://`).
    Hana,
    /// SQLite (`sqlite://`).
    SQLite,
    /// DuckDB (`duckdb://`).
    DuckDB,
    /// TDengine (`tdengine://`).
    TDengine,
    /// Databend (`databend://`).
    Databend,
}

impl DataBaseType {
    /// Returns the Addax `DataBaseType.getTypeName()` lowercase scheme name.
    #[must_use]
    pub const fn type_name(self) -> &'static str {
        match self {
            Self::MySql => "mysql",
            Self::PostgreSQL => "postgresql",
            Self::Oracle => "oracle",
            Self::ClickHouse => "clickhouse",
            Self::SQLServer => "sqlserver",
            Self::Sybase => "sybase",
            Self::Hana => "hana",
            Self::SQLite => "sqlite",
            Self::DuckDB => "duckdb",
            Self::TDengine => "tdengine",
            Self::Databend => "databend",
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct SchemeMeta {
    db_type: DataBaseType,
    default_port: u16,
    url_template: &'static str,
    reader_plugin: &'static str,
    writer_plugin: &'static str,
}

const SCHEMES: &[(&str, SchemeMeta)] = &[
    (
        "mysql",
        SchemeMeta {
            db_type: DataBaseType::MySql,
            default_port: 3306,
            url_template: "jdbc:mysql://{host}:{port}/{db}?useUnicode=true&characterEncoding=utf-8",
            reader_plugin: "mysqlreader",
            writer_plugin: "mysqlwriter",
        },
    ),
    (
        "postgresql",
        SchemeMeta {
            db_type: DataBaseType::PostgreSQL,
            default_port: 5432,
            url_template: "jdbc:postgresql://{host}:{port}/{db}",
            reader_plugin: "postgresqlreader",
            writer_plugin: "postgresqlwriter",
        },
    ),
    (
        "oracle",
        SchemeMeta {
            db_type: DataBaseType::Oracle,
            default_port: 1521,
            url_template: "jdbc:oracle:thin:@//{host}:{port}/{db}",
            reader_plugin: "oraclereader",
            writer_plugin: "oraclewriter",
        },
    ),
    (
        "clickhouse",
        SchemeMeta {
            db_type: DataBaseType::ClickHouse,
            default_port: 8123,
            url_template: "jdbc:clickhouse://{host}:{port}/{db}",
            reader_plugin: "clickhousereader",
            writer_plugin: "clickhousewriter",
        },
    ),
    (
        "sqlserver",
        SchemeMeta {
            db_type: DataBaseType::SQLServer,
            default_port: 1433,
            url_template: "jdbc:sqlserver://{host}:{port};DatabaseName={db}",
            reader_plugin: "sqlserverreader",
            writer_plugin: "sqlserverwriter",
        },
    ),
    (
        "sybase",
        SchemeMeta {
            db_type: DataBaseType::Sybase,
            default_port: 5000,
            url_template: "jdbc:sybase:Tds:{host}:{port}/{db}",
            reader_plugin: "sybasereader",
            writer_plugin: "sybasewriter",
        },
    ),
    (
        "hana",
        SchemeMeta {
            db_type: DataBaseType::Hana,
            default_port: 30015,
            url_template: "jdbc:sap://{host}:{port}/?databaseName={db}",
            reader_plugin: "hanareader",
            writer_plugin: "hanawriter",
        },
    ),
    (
        "sqlite",
        SchemeMeta {
            db_type: DataBaseType::SQLite,
            default_port: 0,
            url_template: "jdbc:sqlite:{db}",
            reader_plugin: "sqlitereader",
            writer_plugin: "sqlitewriter",
        },
    ),
    (
        "duckdb",
        SchemeMeta {
            db_type: DataBaseType::DuckDB,
            default_port: 0,
            url_template: "jdbc:duckdb:{db}",
            reader_plugin: "duckdbreader",
            writer_plugin: "duckdbwriter",
        },
    ),
    (
        "tdengine",
        SchemeMeta {
            db_type: DataBaseType::TDengine,
            default_port: 6030,
            url_template: "jdbc:TAOS-RS://{host}:{port}/{db}",
            reader_plugin: "tdenginereader",
            writer_plugin: "tdenginewriter",
        },
    ),
    (
        "databend",
        SchemeMeta {
            db_type: DataBaseType::Databend,
            default_port: 8000,
            url_template: "jdbc:databend://{host}:{port}/{db}",
            reader_plugin: "databendreader",
            writer_plugin: "databendwriter",
        },
    ),
];

fn lookup_scheme(name: &str) -> Option<SchemeMeta> {
    SCHEMES.iter().find_map(|(k, v)| (*k == name).then_some(*v))
}

/// Parsed connection string mirroring `com.wgzhao.addax.gen.ConnectionString`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionString {
    db_type: DataBaseType,
    reader_plugin: &'static str,
    writer_plugin: &'static str,
    url_template: &'static str,
    username: Option<String>,
    password: Option<String>,
    host: String,
    port: u16,
    database: String,
}

impl ConnectionString {
    /// Parses `scheme://[user[:password]@]host[:port]/database` (or `sqlite:///path`, `duckdb:///path`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::IllegalValue`] if the URI is malformed or uses an unsupported scheme.
    pub fn parse(input: &str) -> Result<Self> {
        let Some(scheme_end) = input.find("://") else {
            return Err(Error::IllegalValue(format!(
                "Invalid connection string (expected scheme://user:pass@host:port/db): {input}"
            )));
        };
        if scheme_end == 0 {
            return Err(Error::IllegalValue(format!(
                "Invalid connection string (expected scheme://user:pass@host:port/db): {input}"
            )));
        }

        let scheme_name = input[..scheme_end].to_ascii_lowercase();
        let Some(meta) = lookup_scheme(&scheme_name) else {
            let supported = SCHEMES
                .iter()
                .map(|(k, _)| *k)
                .collect::<Vec<_>>()
                .join(", ");
            return Err(Error::IllegalValue(format!(
                "Unsupported scheme '{scheme_name}' — supported schemes: {supported}"
            )));
        };

        let rest = &input[scheme_end + 3..];
        let (username, password, host_part) = if let Some(at_idx) = rest.rfind('@') {
            let user_info = &rest[..at_idx];
            let after_at = &rest[at_idx + 1..];
            if let Some(colon) = user_info.find(':') {
                (
                    Some(user_info[..colon].to_owned()),
                    Some(user_info[colon + 1..].to_owned()),
                    after_at,
                )
            } else {
                (Some(user_info.to_owned()), None, after_at)
            }
        } else {
            (None, None, rest)
        };

        let (host, port, database) = if scheme_name == "sqlite" || scheme_name == "duckdb" {
            ("localhost".to_owned(), 0, host_part.to_owned())
        } else {
            let (host_port, db) = match host_part.find('/') {
                Some(slash) => (&host_part[..slash], &host_part[slash + 1..]),
                None => (host_part, ""),
            };
            if db.is_empty() {
                return Err(Error::IllegalValue(format!(
                    "Missing database name in connection string: {input}"
                )));
            }
            let (h, p) = if let Some(colon) = host_port.find(':') {
                let port_str = &host_port[colon + 1..];
                let parsed_port = port_str.parse::<u16>().map_err(|_| {
                    Error::IllegalValue(format!(
                        "Invalid port '{port_str}' in connection string: {input}"
                    ))
                })?;
                (&host_port[..colon], parsed_port)
            } else {
                (host_port, meta.default_port)
            };
            if h.is_empty() {
                return Err(Error::IllegalValue(format!(
                    "Missing host in connection string: {input}"
                )));
            }
            (h.to_owned(), p, db.to_owned())
        };

        Ok(Self {
            db_type: meta.db_type,
            reader_plugin: meta.reader_plugin,
            writer_plugin: meta.writer_plugin,
            url_template: meta.url_template,
            username,
            password,
            host,
            port,
            database,
        })
    }

    /// Returns the parsed [`DataBaseType`].
    #[must_use]
    pub const fn database_type(&self) -> DataBaseType {
        self.db_type
    }

    /// Returns the optional username.
    #[must_use]
    pub fn username(&self) -> Option<&str> {
        self.username.as_deref()
    }

    /// Returns the optional password.
    #[must_use]
    pub fn password(&self) -> Option<&str> {
        self.password.as_deref()
    }

    /// Returns the host name.
    #[must_use]
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Returns the resolved port (`0` for file-based databases like SQLite/DuckDB).
    #[must_use]
    pub const fn port(&self) -> u16 {
        self.port
    }

    /// Returns the database name (or file path for SQLite/DuckDB).
    #[must_use]
    pub fn database(&self) -> &str {
        &self.database
    }

    /// Returns the corresponding Addax reader plugin name (e.g. `"mysqlreader"`).
    #[must_use]
    pub const fn reader_plugin(&self) -> &'static str {
        self.reader_plugin
    }

    /// Returns the corresponding Addax writer plugin name (e.g. `"mysqlwriter"`).
    #[must_use]
    pub const fn writer_plugin(&self) -> &'static str {
        self.writer_plugin
    }

    /// Converts this connection string into the canonical JDBC URL.
    #[must_use]
    pub fn to_jdbc_url(&self) -> String {
        self.url_template
            .replace("{host}", &self.host)
            .replace("{port}", &self.port.to_string())
            .replace("{db}", &self.database)
    }
}

impl fmt::Display for ConnectionString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}://{}:{}/{}",
            self.db_type.type_name(),
            self.host,
            self.port,
            self.database
        )
    }
}

/// Column metadata mirroring `SchemaProbe.ColumnInfo`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnInfo {
    /// Column name.
    pub name: String,
    /// JDBC type name (e.g. `"varchar"`, `"bigint"`, `"timestamp"`).
    pub type_name: String,
}

/// Options for HDFS target generation (`--to hdfs://host:port/path`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HdfsTargetOptions {
    /// Output file type (`orc`, `parquet`, `text`).
    pub file_type: Option<String>,
    /// Write mode (`append`, `overwrite`, `nonConflict`).
    pub write_mode: Option<String>,
    /// Compression codec (`NONE`, `GZIP`, `SNAPPY`, `LZO`, `BZIP2`).
    pub compress: Option<String>,
    /// Text file field delimiter.
    pub field_delimiter: Option<String>,
    /// Text file encoding.
    pub encoding: Option<String>,
    /// Output file name (defaults to source table name).
    pub file_name: Option<String>,
    /// Enable Kerberos authentication.
    pub have_kerberos: bool,
    /// Kerberos principal.
    pub kerberos_principal: Option<String>,
    /// Kerberos keytab path.
    pub kerberos_keytab: Option<String>,
    /// Extra `k=v` Hadoop configuration entries.
    pub hadoop_configs: Vec<String>,
    /// Path to `hdfs-site.xml`.
    pub hdfs_site_path: Option<String>,
}

/// Maps a JDBC type name to its Hive type string for `hdfswriter`, mirroring
/// `AddaxGen.mapColumnType`. Returns `(hive_type, optional_warning)`.
#[must_use]
pub fn map_column_type(jdbc_type_name: Option<&str>) -> (&'static str, Option<String>) {
    let Some(raw) = jdbc_type_name else {
        return ("string", None);
    };
    let ty = raw.to_ascii_lowercase();
    if ty.contains("bool") {
        return ("boolean", None);
    }
    if ty == "tinyint" {
        return ("tinyint", None);
    }
    if ty == "smallint" || ty == "int2" {
        return ("smallint", None);
    }
    if ty == "bigint" || ty == "int8" || ty == "serial8" {
        return ("bigint", None);
    }
    if matches!(
        ty.as_str(),
        "int" | "int4" | "integer" | "mediumint" | "serial" | "serial4"
    ) {
        return ("int", None);
    }
    if ty.contains("char")
        || ty.contains("text")
        || ty.contains("uuid")
        || ty.contains("json")
        || ty.contains("bytea")
    {
        return ("string", None);
    }
    if ty.contains("double") || ty.contains("float") || ty.contains("real") || ty.contains("money")
    {
        return ("double", None);
    }
    if ty.contains("decimal") || ty.contains("numeric") {
        return ("decimal", None);
    }
    if ty.contains("timestamp") {
        return ("timestamp", None);
    }
    if ty == "date" {
        return ("date", None);
    }
    if ty == "time" || ty == "timetz" {
        return (
            "string",
            Some(format!(
                "Warning: column type '{raw}' has no Hive equivalent, mapped to string"
            )),
        );
    }
    if ty == "interval" {
        return (
            "string",
            Some(
                "Warning: column type 'interval' has no Hive equivalent, mapped to string"
                    .to_owned(),
            ),
        );
    }
    (
        "string",
        Some(format!(
            "Warning: unmapped column type '{raw}' falls back to string"
        )),
    )
}

/// Fills an `hdfswriter` JSON template from an `hdfs://host:port/path` target and column schema,
/// mirroring `AddaxGen.fillHdfsWriter`.
///
/// # Errors
///
/// Returns [`Error::Config`] if `hdfs_target` or any `--hadoop-config` entry is malformed.
pub fn fill_hdfs_writer(
    template: &mut Value,
    hdfs_target: &str,
    source_table: &str,
    probed_columns: &[ColumnInfo],
    selected_columns: &[String],
    opts: &HdfsTargetOptions,
) -> Result<Vec<String>> {
    let Some(rest) = hdfs_target.strip_prefix("hdfs://") else {
        return Err(Error::Config(format!(
            "Invalid HDFS target (expected hdfs://host:port/path): {hdfs_target}"
        )));
    };
    let Some(slash) = rest.find('/') else {
        return Err(Error::Config(format!(
            "Invalid HDFS target (expected hdfs://host:port/path): {hdfs_target}"
        )));
    };
    if slash == 0 || slash == rest.len() - 1 {
        return Err(Error::Config(format!(
            "Invalid HDFS target (expected hdfs://host:port/path): {hdfs_target}"
        )));
    }

    let default_fs = format!("hdfs://{}", &rest[..slash]);
    let path = &rest[slash..];

    let param = template
        .as_object_mut()
        .and_then(|obj| obj.get_mut("parameter"))
        .and_then(Value::as_object_mut)
        .ok_or_else(|| {
            Error::Config("hdfswriter template missing 'parameter' object".to_owned())
        })?;

    param.insert("defaultFS".to_owned(), Value::String(default_fs));
    param.insert("path".to_owned(), Value::String(path.to_owned()));
    param.insert(
        "fileName".to_owned(),
        Value::String(opts.file_name.as_deref().unwrap_or(source_table).to_owned()),
    );
    if let Some(ft) = &opts.file_type {
        param.insert("fileType".to_owned(), Value::String(ft.clone()));
    }
    if let Some(wm) = &opts.write_mode {
        param.insert("writeMode".to_owned(), Value::String(wm.clone()));
    }
    if let Some(c) = &opts.compress {
        param.insert("compress".to_owned(), Value::String(c.clone()));
    }
    if let Some(delim) = &opts.field_delimiter {
        param.insert("fieldDelimiter".to_owned(), Value::String(delim.clone()));
    }
    if let Some(enc) = &opts.encoding {
        param.insert("encoding".to_owned(), Value::String(enc.clone()));
    }

    let mut warnings = Vec::new();
    let mut column_entries = Vec::new();
    for col in probed_columns {
        if !selected_columns.iter().any(|sel| sel == &col.name) {
            continue;
        }
        let (hive_type, warn) = map_column_type(Some(&col.type_name));
        if let Some(w) = warn {
            warnings.push(w);
        }
        column_entries.push(json!({
            "name": col.name,
            "type": hive_type,
        }));
    }
    param.insert("column".to_owned(), Value::Array(column_entries));

    param.insert(
        "haveKerberos".to_owned(),
        Value::String(opts.have_kerberos.to_string()),
    );
    if opts.have_kerberos {
        param.insert(
            "kerberosPrincipal".to_owned(),
            Value::String(opts.kerberos_principal.clone().unwrap_or_default()),
        );
        param.insert(
            "kerberosKeytabFilePath".to_owned(),
            Value::String(opts.kerberos_keytab.clone().unwrap_or_default()),
        );
    } else {
        param.remove("kerberosPrincipal");
        param.remove("kerberosKeytabFilePath");
    }

    if !opts.hadoop_configs.is_empty() {
        let mut cfg = Map::new();
        for entry in &opts.hadoop_configs {
            let Some(eq) = entry.find('=') else {
                return Err(Error::Config(format!(
                    "Invalid --hadoop-config entry (expected k=v): {entry}"
                )));
            };
            if eq == 0 {
                return Err(Error::Config(format!(
                    "Invalid --hadoop-config entry (expected k=v): {entry}"
                )));
            }
            cfg.insert(
                entry[..eq].to_owned(),
                Value::String(entry[eq + 1..].to_owned()),
            );
        }
        param.insert("hadoopConfig".to_owned(), Value::Object(cfg));
    } else {
        param.remove("hadoopConfig");
    }

    if let Some(site_path) = &opts.hdfs_site_path {
        param.insert("hdfsSitePath".to_owned(), Value::String(site_path.clone()));
    }

    param.remove("bloomColumns");
    param.remove("bloomFpp");

    Ok(warnings)
}

/// Runs `addax gen` using the built-in Wave 2 [`PluginRegistry`].
///
/// Mirrors `addax.sh` routing: if any argument contains `"://"`, dispatches to URI mode
/// (`AddaxGen`); otherwise runs legacy template stitching (`generate_json`).
#[must_use]
pub fn run_gen(args: &[&str]) -> GenOutput {
    let registry = PluginRegistry::wave2_builtin();
    run_gen_with_registry(args, &registry)
}

/// Runs `addax gen` against a caller-supplied [`PluginRegistry`].
#[must_use]
pub fn run_gen_with_registry(args: &[&str], registry: &PluginRegistry) -> GenOutput {
    if args.iter().any(|arg| arg.contains("://")) {
        run_uri_mode(args, registry)
    } else {
        run_legacy_mode(args, registry)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListFilter {
    All,
    Readers,
    Writers,
}

fn format_plugin_list(registry: &PluginRegistry, filter: ListFilter) -> String {
    let mut out = String::new();
    match filter {
        ListFilter::All => {
            out.push_str("Reader Plugins:\n");
            for r in registry.readers() {
                out.push_str("  ");
                out.push_str(r);
                out.push('\n');
            }
            out.push('\n');
            out.push_str("Writer Plugins:\n");
            for w in registry.writers() {
                out.push_str("  ");
                out.push_str(w);
                out.push('\n');
            }
        }
        ListFilter::Readers => {
            out.push_str("Reader Plugins:\n");
            for r in registry.readers() {
                out.push_str("  ");
                out.push_str(r);
                out.push('\n');
            }
        }
        ListFilter::Writers => {
            out.push_str("Writer Plugins:\n");
            for w in registry.writers() {
                out.push_str("  ");
                out.push_str(w);
                out.push('\n');
            }
        }
    }
    out
}

fn indent_six_spaces(template: &str) -> String {
    template
        .trim_end_matches('\n')
        .lines()
        .map(|line| format!("      {line}"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn run_legacy_mode(args: &[&str], registry: &PluginRegistry) -> GenOutput {
    let mut list_filter: Option<ListFilter> = None;
    let mut reader: Option<&str> = None;
    let mut writer: Option<&str> = None;

    let mut i = 0;
    while i < args.len() {
        let arg = args[i];
        match arg {
            "-r" => {
                if let Some(val) = args.get(i + 1) {
                    reader = Some(val);
                    i += 2;
                } else {
                    return GenOutput::ok(LEGACY_USAGE.to_owned());
                }
            }
            "-w" => {
                if let Some(val) = args.get(i + 1) {
                    writer = Some(val);
                    i += 2;
                } else {
                    return GenOutput::ok(LEGACY_USAGE.to_owned());
                }
            }
            "-l" => {
                let filter = match args.get(i + 1).copied() {
                    Some("r") => {
                        i += 2;
                        ListFilter::Readers
                    }
                    Some("w") => {
                        i += 2;
                        ListFilter::Writers
                    }
                    _ => {
                        i += 1;
                        ListFilter::All
                    }
                };
                list_filter = Some(filter);
            }
            "-lr" => {
                list_filter = Some(ListFilter::Readers);
                i += 1;
            }
            "-lw" => {
                list_filter = Some(ListFilter::Writers);
                i += 1;
            }
            "-h" | "--help" => {
                return GenOutput::ok(LEGACY_USAGE.to_owned());
            }
            other if other.starts_with("-r") && other.len() > 2 => {
                reader = Some(&other[2..]);
                i += 1;
            }
            other if other.starts_with("-w") && other.len() > 2 => {
                writer = Some(&other[2..]);
                i += 1;
            }
            other if other.starts_with('-') => {
                return GenOutput::ok(LEGACY_USAGE.to_owned());
            }
            _ => {
                i += 1;
            }
        }
    }

    if let Some(filter) = list_filter {
        return GenOutput::ok(format_plugin_list(registry, filter));
    }

    let (Some(reader_name), Some(writer_name)) = (reader, writer) else {
        return GenOutput::stdout_err(
            "Error: Both -r (reader) and -w (writer) are required arguments\n".to_owned(),
            2,
        );
    };
    if reader_name.is_empty() || writer_name.is_empty() {
        return GenOutput::stdout_err(
            "Error: Both -r (reader) and -w (writer) are required arguments\n".to_owned(),
            2,
        );
    }

    let Some(reader_tpl) = registry.reader_template(reader_name) else {
        let mut msg = format!(
            "Error: Reader plugin {reader_name} does not exist or has not been installed yet\nAvailable reader plugins:\n"
        );
        for r in registry.readers() {
            msg.push_str("  ");
            msg.push_str(r);
            msg.push('\n');
        }
        return GenOutput::stdout_err(msg, 3);
    };

    let Some(writer_tpl) = registry.writer_template(writer_name) else {
        let mut msg = format!(
            "Error: Writer plugin {writer_name} does not exist or has not been installed yet\nAvailable writer plugins:\n"
        );
        for w in registry.writers() {
            msg.push_str("  ");
            msg.push_str(w);
            msg.push('\n');
        }
        return GenOutput::stdout_err(msg, 3);
    };

    let reader_indented = indent_six_spaces(reader_tpl);
    let writer_indented = indent_six_spaces(writer_tpl);

    let out = format!(
        "{{\n      \"job\": {{\n        \"setting\": {{\n          \"speed\": {{\n            \"byte\": -1,\n            \"channel\": 1\n          }}\n        }},\n        \"content\": {{\n          \"reader\": {reader_indented},\n          \"writer\": {writer_indented}\n        }}\n      }}\n    }}\n"
    );

    GenOutput::ok(out)
}

fn default_rdbms_reader_template(plugin: &str) -> Value {
    json!({
        "name": plugin,
        "parameter": {
            "username": "",
            "password": "",
            "column": ["*"],
            "splitPk": "",
            "connection": {
                "jdbcUrl": "",
                "table": [""]
            }
        }
    })
}

fn default_rdbms_writer_template(plugin: &str) -> Value {
    json!({
        "name": plugin,
        "parameter": {
            "username": "",
            "password": "",
            "column": ["*"],
            "connection": {
                "jdbcUrl": "",
                "table": [""]
            }
        }
    })
}

fn default_hdfs_writer_template() -> Value {
    json!({
        "name": "hdfswriter",
        "parameter": {
            "defaultFS": "hdfs://127.0.0.1:9000",
            "fileType": "orc",
            "path": "/tmp",
            "fileName": "addax",
            "column": [],
            "writeMode": "overwrite",
            "fieldDelimiter": "\t",
            "compress": "SNAPPY",
            "haveKerberos": "false"
        }
    })
}

fn resolve_uri_template(registry: &PluginRegistry, is_reader: bool, plugin: &str) -> Value {
    let raw = if is_reader {
        registry.reader_template(plugin)
    } else {
        registry.writer_template(plugin)
    };

    if let Some(text) = raw
        && let Ok(val) = serde_json::from_str::<Value>(text)
    {
        return val;
    }

    if is_reader {
        default_rdbms_reader_template(plugin)
    } else if plugin == "hdfswriter" {
        default_hdfs_writer_template()
    } else {
        default_rdbms_writer_template(plugin)
    }
}

fn require_arg<'a>(
    args: &[&'a str],
    idx: usize,
    opt: &str,
) -> std::result::Result<&'a str, String> {
    match args.get(idx).copied() {
        Some(val) if !val.starts_with('-') => Ok(val),
        _ => Err(format!("Missing value for {opt}")),
    }
}

fn run_uri_mode(args: &[&str], registry: &PluginRegistry) -> GenOutput {
    let mut positional: Vec<String> = Vec::new();
    let mut to_target: Option<String> = None;
    let mut tables: Vec<String> = Vec::new();
    let mut explicit_columns: Option<Vec<String>> = None;
    let mut channel: i64 = 1;
    let mut output_file: Option<String> = None;
    let mut overwrite = false;
    let mut no_probe = false;
    let mut hdfs_opts = HdfsTargetOptions::default();

    let mut i = 0;
    while i < args.len() {
        let arg = args[i];
        match arg {
            "--to" => match require_arg(args, i + 1, arg) {
                Ok(v) => {
                    to_target = Some(v.to_owned());
                    i += 2;
                }
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            other if other.starts_with("--to=") => {
                to_target = Some(other["--to=".len()..].to_owned());
                i += 1;
            }
            "--table" => match require_arg(args, i + 1, arg) {
                Ok(v) => {
                    tables.push(v.to_owned());
                    i += 2;
                }
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            "--columns" => match require_arg(args, i + 1, arg) {
                Ok(v) => {
                    explicit_columns = Some(v.split(',').map(str::to_owned).collect());
                    i += 2;
                }
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            "--channel" => match require_arg(args, i + 1, arg) {
                Ok(v) => match v.parse::<i64>() {
                    Ok(n) if n > 0 => {
                        channel = n;
                        i += 2;
                    }
                    _ => {
                        return GenOutput::stderr_err(
                            format!("Error: Invalid --channel value: {v}\n"),
                            2,
                        );
                    }
                },
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            "--password-env" => match require_arg(args, i + 1, arg) {
                Ok(_) => i += 2,
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            "--output" => match require_arg(args, i + 1, arg) {
                Ok(v) => {
                    output_file = Some(v.to_owned());
                    i += 2;
                }
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            "--overwrite" => {
                overwrite = true;
                i += 1;
            }
            "--no-probe" => {
                no_probe = true;
                i += 1;
            }
            "--file-type" => match require_arg(args, i + 1, arg) {
                Ok(v) => {
                    hdfs_opts.file_type = Some(v.to_owned());
                    i += 2;
                }
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            "--write-mode" => match require_arg(args, i + 1, arg) {
                Ok(v) => {
                    hdfs_opts.write_mode = Some(v.to_owned());
                    i += 2;
                }
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            "--compress" => match require_arg(args, i + 1, arg) {
                Ok(v) => {
                    hdfs_opts.compress = Some(v.to_owned());
                    i += 2;
                }
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            "--field-delimiter" => match require_arg(args, i + 1, arg) {
                Ok(v) => {
                    hdfs_opts.field_delimiter = Some(v.to_owned());
                    i += 2;
                }
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            "--encoding" => match require_arg(args, i + 1, arg) {
                Ok(v) => {
                    hdfs_opts.encoding = Some(v.to_owned());
                    i += 2;
                }
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            "--file-name" => match require_arg(args, i + 1, arg) {
                Ok(v) => {
                    hdfs_opts.file_name = Some(v.to_owned());
                    i += 2;
                }
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            "--have-kerberos" => match require_arg(args, i + 1, arg) {
                Ok(v) => {
                    hdfs_opts.have_kerberos = v.eq_ignore_ascii_case("true");
                    i += 2;
                }
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            "--kerberos-principal" => match require_arg(args, i + 1, arg) {
                Ok(v) => {
                    hdfs_opts.kerberos_principal = Some(v.to_owned());
                    i += 2;
                }
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            "--kerberos-keytab" => match require_arg(args, i + 1, arg) {
                Ok(v) => {
                    hdfs_opts.kerberos_keytab = Some(v.to_owned());
                    i += 2;
                }
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            "--hadoop-config" => match require_arg(args, i + 1, arg) {
                Ok(v) => {
                    hdfs_opts.hadoop_configs.push(v.to_owned());
                    i += 2;
                }
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            "--hdfs-site-path" => match require_arg(args, i + 1, arg) {
                Ok(v) => {
                    hdfs_opts.hdfs_site_path = Some(v.to_owned());
                    i += 2;
                }
                Err(e) => return GenOutput::stderr_err(format!("Error: {e}\n"), 2),
            },
            "-l" => return GenOutput::ok(format_plugin_list(registry, ListFilter::All)),
            "-h" | "--help" => return GenOutput::ok(URI_USAGE.to_owned()),
            other if other.starts_with('-') => {
                return GenOutput::stderr_err(format!("Unknown option: {other}\n{URI_USAGE}"), 2);
            }
            other => {
                positional.push(other.to_owned());
                i += 1;
            }
        }
    }

    let Some(source_conn_str) = positional.first() else {
        return GenOutput::stderr_err(format!("Missing source connection string\n{URI_USAGE}"), 2);
    };
    let Some(target_conn_str) = to_target else {
        return GenOutput::stderr_err(
            format!("Missing --to target connection string\n{URI_USAGE}"),
            2,
        );
    };
    let Some(source_table) = tables.first() else {
        return GenOutput::stderr_err(format!("Missing --table\n{URI_USAGE}"), 2);
    };
    let target_table = tables.get(1).unwrap_or(source_table);

    let source = match ConnectionString::parse(source_conn_str) {
        Ok(c) => c,
        Err(err) => return GenOutput::stderr_err(format!("Error: {err}\n"), 1),
    };

    let is_hdfs = target_conn_str.starts_with("hdfs://");
    let writer_plugin = if is_hdfs {
        "hdfswriter"
    } else {
        match ConnectionString::parse(&target_conn_str) {
            Ok(target) => target.writer_plugin(),
            Err(err) => return GenOutput::stderr_err(format!("Error: {err}\n"), 1),
        }
    };

    let mut reader_tpl = resolve_uri_template(registry, true, source.reader_plugin());
    let mut writer_tpl = resolve_uri_template(registry, false, writer_plugin);

    if !no_probe {
        return GenOutput::stderr_err(
            "Error: live JDBC schema probing is not available in offline mode; pass --no-probe to emit a template skeleton\n"
                .to_owned(),
            1,
        );
    }

    let cols = explicit_columns.unwrap_or_else(|| vec!["*".to_owned()]);
    apply_connection_to_template(&mut reader_tpl, &source, source_table, &cols);
    if is_hdfs {
        let probed: Vec<ColumnInfo> = cols
            .iter()
            .filter(|c| c.as_str() != "*")
            .map(|c| ColumnInfo {
                name: c.clone(),
                type_name: "string".to_owned(),
            })
            .collect();
        if let Err(err) = fill_hdfs_writer(
            &mut writer_tpl,
            &target_conn_str,
            source_table,
            &probed,
            &cols,
            &hdfs_opts,
        ) {
            return GenOutput::stderr_err(format!("Error: {err}\n"), 1);
        }
    } else if let Ok(target) = ConnectionString::parse(&target_conn_str) {
        apply_connection_to_template(&mut writer_tpl, &target, target_table, &cols);
    }

    let job = json!({
        "job": {
            "setting": {
                "speed": {
                    "byte": -1,
                    "channel": channel
                }
            },
            "content": {
                "reader": reader_tpl,
                "writer": writer_tpl
            }
        }
    });

    let rendered = match serde_json::to_string_pretty(&job) {
        Ok(s) => format!("{s}\n"),
        Err(err) => return GenOutput::stderr_err(format!("Error: {err}\n"), 1),
    };

    if let Some(out_path) = output_file {
        let path = Path::new(&out_path);
        if path.exists() && !overwrite {
            return GenOutput::stderr_err(
                format!(
                    "Error: output file already exists: {out_path} (use --overwrite to replace)\n"
                ),
                1,
            );
        }
        if let Err(err) = fs::write(path, &rendered) {
            return GenOutput::stderr_err(
                format!("Error: Failed to write output file {out_path}: {err}\n"),
                1,
            );
        }
        return GenOutput {
            stdout: String::new(),
            stderr: format!("Job written to {out_path}\n"),
            exit_code: 0,
        };
    }

    GenOutput::ok(rendered)
}

fn apply_connection_to_template(
    template: &mut Value,
    conn: &ConnectionString,
    table: &str,
    columns: &[String],
) {
    let Some(param) = template
        .as_object_mut()
        .and_then(|obj| obj.get_mut("parameter"))
        .and_then(Value::as_object_mut)
    else {
        return;
    };

    if let Some(conn_val) = param.get_mut("connection") {
        let conn_obj = if conn_val.is_object() {
            conn_val.as_object_mut()
        } else {
            conn_val
                .as_array_mut()
                .and_then(|arr| arr.first_mut())
                .and_then(Value::as_object_mut)
        };
        if let Some(obj) = conn_obj {
            obj.insert("jdbcUrl".to_owned(), Value::String(conn.to_jdbc_url()));
            obj.insert(
                "table".to_owned(),
                Value::Array(vec![Value::String(table.to_owned())]),
            );
        }
    }
    if let Some(user) = conn.username() {
        param.insert("username".to_owned(), Value::String(user.to_owned()));
    }
    param.insert(
        "column".to_owned(),
        Value::Array(columns.iter().cloned().map(Value::String).collect()),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gen_list_all_matches_ground_truth() {
        let out = run_gen(&["-l"]);
        assert_eq!(out.exit_code, 0);
        assert_eq!(out.stderr, "");
        assert_eq!(
            out.stdout,
            "Reader Plugins:\n  httpreader\n  jsonfilereader\n  streamreader\n  txtfilereader\n\nWriter Plugins:\n  streamwriter\n  txtfilewriter\n"
        );
    }

    #[test]
    fn gen_list_filtered_readers_and_writers() {
        let readers = run_gen(&["-l", "r"]);
        assert_eq!(readers.exit_code, 0);
        assert_eq!(readers.stderr, "");
        assert_eq!(
            readers.stdout,
            "Reader Plugins:\n  httpreader\n  jsonfilereader\n  streamreader\n  txtfilereader\n"
        );

        let writers = run_gen(&["-l", "w"]);
        assert_eq!(writers.exit_code, 0);
        assert_eq!(writers.stderr, "");
        assert_eq!(
            writers.stdout,
            "Writer Plugins:\n  streamwriter\n  txtfilewriter\n"
        );
    }

    #[test]
    fn gen_stream_template_matches_ground_truth() {
        let out = run_gen(&["-r", "streamreader", "-w", "streamwriter"]);
        assert_eq!(out.exit_code, 0);
        assert_eq!(out.stderr, "");

        let expected = "{\n      \"job\": {\n        \"setting\": {\n          \"speed\": {\n            \"byte\": -1,\n            \"channel\": 1\n          }\n        },\n        \"content\": {\n          \"reader\":       {\n        \"name\": \"streamreader\",\n        \"parameter\": {\n          \"column\": [\n            {\n              \"value\": \"unique_id\",\n              \"type\": \"string\"\n            },\n            {\n              \"value\": \"1989-06-04 08:12:13\",\n              \"type\": \"date\",\n              \"dateFormat\": \"yyyy-MM-dd HH:mm:ss\"\n            },\n            {\n              \"value\": 1984,\n              \"type\": \"long\"\n            },\n            {\n              \"value\": 1989.64,\n              \"type\": \"double\"\n            },\n            {\n              \"value\": true,\n              \"type\": \"bool\"\n            },\n            {\n              \"value\": \"a long text\",\n              \"type\": \"bytes\"\n            }\n          ],\n          \"sliceRecordCount\": 10\n        }\n      },\n          \"writer\":       {\n        \"name\": \"streamwriter\",\n        \"parameter\": {\n          \"encoding\": \"utf-8\",\n          \"print\": true\n        }\n      }\n        }\n      }\n    }\n";
        assert_eq!(out.stdout, expected);
    }

    #[test]
    fn gen_missing_args_matches_ground_truth() {
        let out = run_gen(&[]);
        assert_eq!(out.exit_code, 2);
        assert_eq!(out.stderr, "");
        assert_eq!(
            out.stdout,
            "Error: Both -r (reader) and -w (writer) are required arguments\n"
        );

        let only_reader = run_gen(&["-r", "streamreader"]);
        assert_eq!(only_reader.exit_code, 2);
        assert_eq!(only_reader.stderr, "");
        assert_eq!(
            only_reader.stdout,
            "Error: Both -r (reader) and -w (writer) are required arguments\n"
        );

        let empty_reader = run_gen(&["-r", "", "-w", "streamwriter"]);
        assert_eq!(empty_reader.exit_code, 2);
        assert_eq!(
            empty_reader.stdout,
            "Error: Both -r (reader) and -w (writer) are required arguments\n"
        );

        let empty_writer = run_gen(&["-r", "streamreader", "-w", ""]);
        assert_eq!(empty_writer.exit_code, 2);
        assert_eq!(
            empty_writer.stdout,
            "Error: Both -r (reader) and -w (writer) are required arguments\n"
        );
    }

    #[test]
    fn gen_unknown_reader_and_writer_match_ground_truth() {
        let out = run_gen(&["-r", "no_such_reader", "-w", "streamwriter"]);
        assert_eq!(out.exit_code, 3);
        assert_eq!(out.stderr, "");
        assert_eq!(
            out.stdout,
            "Error: Reader plugin no_such_reader does not exist or has not been installed yet\nAvailable reader plugins:\n  httpreader\n  jsonfilereader\n  streamreader\n  txtfilereader\n"
        );

        let bad_writer = run_gen(&["-r", "streamreader", "-w", "no_such_writer"]);
        assert_eq!(bad_writer.exit_code, 3);
        assert_eq!(bad_writer.stderr, "");
        assert_eq!(
            bad_writer.stdout,
            "Error: Writer plugin no_such_writer does not exist or has not been installed yet\nAvailable writer plugins:\n  streamwriter\n  txtfilewriter\n"
        );
    }

    #[test]
    fn connection_string_parses_all_schemes() -> Result<()> {
        let mysql = ConnectionString::parse("mysql://root:secret@db.local/app")?;
        assert_eq!(mysql.database_type(), DataBaseType::MySql);
        assert_eq!(mysql.port(), 3306);
        assert_eq!(mysql.username(), Some("root"));
        assert_eq!(mysql.password(), Some("secret"));
        assert_eq!(mysql.reader_plugin(), "mysqlreader");
        assert_eq!(mysql.writer_plugin(), "mysqlwriter");
        assert_eq!(
            mysql.to_jdbc_url(),
            "jdbc:mysql://db.local:3306/app?useUnicode=true&characterEncoding=utf-8"
        );

        let pg = ConnectionString::parse("postgresql://alice@pg.host:5433/warehouse")?;
        assert_eq!(pg.database_type(), DataBaseType::PostgreSQL);
        assert_eq!(pg.port(), 5433);
        assert_eq!(pg.username(), Some("alice"));
        assert_eq!(pg.password(), None);
        assert_eq!(pg.to_jdbc_url(), "jdbc:postgresql://pg.host:5433/warehouse");

        let sqlite = ConnectionString::parse("sqlite:///tmp/local.db")?;
        assert_eq!(sqlite.database_type(), DataBaseType::SQLite);
        assert_eq!(sqlite.port(), 0);
        assert_eq!(sqlite.to_jdbc_url(), "jdbc:sqlite:/tmp/local.db");

        assert!(ConnectionString::parse("redis://localhost:6379/0").is_err());
        assert!(ConnectionString::parse("mysql://localhost:3306").is_err());
        Ok(())
    }

    #[test]
    fn uri_mode_rdbms_and_hdfs_no_probe() -> Result<()> {
        let out = run_gen(&[
            "mysql://root:pass@127.0.0.1:3306/srcdb",
            "--to",
            "postgresql://pg:pass@127.0.0.1:5432/dstdb",
            "--table",
            "orders",
            "--columns",
            "id,amount",
            "--channel",
            "4",
            "--no-probe",
        ]);
        assert_eq!(out.exit_code, 0, "stderr: {}", out.stderr);
        let parsed: Value =
            serde_json::from_str(&out.stdout).map_err(|e| Error::IllegalValue(e.to_string()))?;
        assert_eq!(parsed["job"]["setting"]["speed"]["channel"], 4);
        assert_eq!(parsed["job"]["content"]["reader"]["name"], "mysqlreader");
        assert_eq!(
            parsed["job"]["content"]["writer"]["name"],
            "postgresqlwriter"
        );
        assert_eq!(
            parsed["job"]["content"]["reader"]["parameter"]["connection"]["table"][0],
            "orders"
        );

        let hdfs_out = run_gen(&[
            "mysql://root:pass@127.0.0.1:3306/srcdb",
            "--to",
            "hdfs://namenode:8020/warehouse/orders",
            "--table",
            "orders",
            "--columns",
            "id,name",
            "--file-type",
            "parquet",
            "--compress",
            "GZIP",
            "--hadoop-config",
            "dfs.nameservices=mycluster",
            "--no-probe",
        ]);
        assert_eq!(hdfs_out.exit_code, 0, "stderr: {}", hdfs_out.stderr);
        let hdfs_json: Value = serde_json::from_str(&hdfs_out.stdout)
            .map_err(|e| Error::IllegalValue(e.to_string()))?;
        assert_eq!(hdfs_json["job"]["content"]["writer"]["name"], "hdfswriter");
        assert_eq!(
            hdfs_json["job"]["content"]["writer"]["parameter"]["defaultFS"],
            "hdfs://namenode:8020"
        );
        assert_eq!(
            hdfs_json["job"]["content"]["writer"]["parameter"]["path"],
            "/warehouse/orders"
        );
        assert_eq!(
            hdfs_json["job"]["content"]["writer"]["parameter"]["fileType"],
            "parquet"
        );
        assert_eq!(
            hdfs_json["job"]["content"]["writer"]["parameter"]["hadoopConfig"]["dfs.nameservices"],
            "mycluster"
        );
        Ok(())
    }

    #[test]
    fn map_column_type_covers_hive_mappings_and_warnings() {
        assert_eq!(map_column_type(Some("INT4")), ("int", None));
        assert_eq!(map_column_type(Some("BIGINT")), ("bigint", None));
        assert_eq!(map_column_type(Some("VARCHAR(64)")), ("string", None));
        assert_eq!(map_column_type(Some("DECIMAL(10,2)")), ("decimal", None));
        assert_eq!(map_column_type(Some("TIMESTAMP")), ("timestamp", None));
        assert_eq!(map_column_type(Some("DATE")), ("date", None));
        assert_eq!(map_column_type(Some("BOOLEAN")), ("boolean", None));

        let (ty, warn) = map_column_type(Some("interval"));
        assert_eq!(ty, "string");
        assert!(warn.is_some());
    }
}
