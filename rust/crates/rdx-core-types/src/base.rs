//! Base constants and configuration keys ported from `com.wgzhao.addax.core.base`.
//!
//! Includes:
//! - [`constant`] (`Constant.java`)
//! - [`key`] (`Key.java`)
//! - [`hbase_constant`] (`HBaseConstant.java`)
//! - [`hbase_key`] (`HBaseKey.java`)
//!
//! Note: Java's `BaseObject` (`BaseObject.java`) only provides reflection-based
//! `equals`, `hashCode`, and `toString`, which in Rust are idiomatically provided by
//! `#[derive(Debug, PartialEq, Eq, Hash)]`.

/// Default configuration values and shared constants ported from `Constant.java`.
pub mod constant {
    /// Default date-time format string (`"yyyy-MM-dd HH:mm:ss"`).
    pub const DEFAULT_DATE_FORMAT: &str = "yyyy-MM-dd HH:mm:ss";
    /// Default character encoding (`"UTF-8"`).
    pub const DEFAULT_ENCODING: &str = "UTF-8";
    /// Default file format (`"text"`).
    pub const DEFAULT_FILE_FORMAT: &str = "text";
    /// Default CSV/TSV skip-header flag (`false`).
    pub const DEFAULT_SKIP_HEADER: bool = false;
    /// Default field delimiter (`','`).
    pub const DEFAULT_FIELD_DELIMITER: char = ',';
    /// Default null representation string (`"\\N"`).
    pub const DEFAULT_NULL_FORMAT: &str = "\\N";

    /// Default maximum bytes per batch (32 MiB).
    pub const DEFAULT_BATCH_BYTE_SIZE: usize = 32 * 1024 * 1024;
    /// Default maximum records per batch (`2048`).
    pub const DEFAULT_BATCH_SIZE: usize = 2048;
    /// Default file I/O buffer size (`8192`).
    pub const DEFAULT_BUFFER_SIZE: usize = 8192;
    /// Default per-table split size (`5`).
    pub const DEFAULT_EACH_TABLE_SPLIT_SIZE: usize = 5;
    /// Default RDBMS fetch size (`2048`).
    pub const DEFAULT_FETCH_SIZE: usize = 2048;
    /// Default decimal max precision (`38`).
    pub const DEFAULT_DECIMAL_MAX_PRECISION: usize = 38;
    /// Default decimal max scale (`18`).
    pub const DEFAULT_DECIMAL_MAX_SCALE: usize = 18;

    /// Internal marker for insert-or-replace SQL template (`"insertOrReplaceTemplate"`).
    pub const INSERT_OR_REPLACE_TEMPLATE_MARK: &str = "insertOrReplaceTemplate";
    /// SQL query template with WHERE clause (`"SELECT %s FROM %s WHERE (%s)"`).
    pub const QUERY_SQL_TEMPLATE: &str = "SELECT %s FROM %s WHERE (%s)";
    /// SQL query template without WHERE clause (`"SELECT %s FROM %s "`, including trailing space).
    pub const QUERY_SQL_TEMPLATE_WITHOUT_WHERE: &str = "SELECT %s FROM %s ";
    /// Placeholder token replaced by table name (`"@table"`).
    pub const TABLE_NAME_PLACEHOLDER: &str = "@table";

    /// Prefix identifying an AES-GCM encrypted password literal (`"${enc:"`).
    pub const ENC_PASSWORD_PREFIX: &str = "${enc:";

    /// Supported writer write modes (sorted for binary search).
    pub const SUPPORTED_WRITE_MODE: &[&str] = &["append", "nonConflict", "overwrite", "truncate"];

    /// SQL file format identifier (`"sql"`).
    pub const SQL_FORMAT: &str = "sql";

    /// Supported text/file formats (sorted for binary search).
    pub const SUPPORTED_FILE_FORMAT: &[&str] = &["csv", "text", "sql"];

    /// SQL reserved words ported verbatim from `Constant.SQL_RESERVED_WORDS` (sorted).
    pub const SQL_RESERVED_WORDS: &[&str] = &[
        "ALL",
        "ALTER",
        "AND",
        "ANY",
        "AS",
        "ASC",
        "AUTHORIZATION",
        "BACKUP",
        "BEFORE",
        "BETWEEN",
        "BREAK",
        "BROWSE",
        "BULK",
        "BY",
        "CASCADE",
        "CASE",
        "CAST",
        "CATALOG",
        "CHECK",
        "CHECKPOINT",
        "CLOSE",
        "CLUSTERED",
        "COALESCE",
        "COLLATE",
        "COLUMN",
        "COMMIT",
        "COMPUTE",
        "CONSTRAINT",
        "CONTAINS",
        "CONTINUE",
        "CONVERT",
        "CREATE",
        "CURRENT",
        "CURRENT_DATE",
        "CURRENT_TIME",
        "CURRENT_TIMESTAMP",
        "CURRENT_USER",
        "CURSOR",
        "DATABASE",
        "DATE",
        "DAY",
        "DEALLOCATE",
        "DECLARE",
        "DEFAULT",
        "DELETE",
        "DESC",
        "DISK",
        "DISTINCT",
        "DISTRIBUTED",
        "DO",
        "DROP",
        "DUMP",
        "ELSE",
        "END",
        "ERRLVL",
        "ESCAPE",
        "EXCEPT",
        "EXEC",
        "EXECUTE",
        "EXISTS",
        "EXIT",
        "EXTERNAL",
        "FETCH",
        "FILE",
        "FOR",
        "FOREIGN",
        "FREETEXT",
        "FREETEXTTABLE",
        "FROM",
        "FULL",
        "FUNCTION",
        "GOTO",
        "GRANT",
        "GROUP",
        "HAVING",
        "HOLDLOCK",
        "IDENTITY",
        "IDENTITYCOL",
        "IDENTITY_INSERT",
        "IF",
        "IN",
        "INDEX",
        "INNER",
        "INSERT",
        "INTERSECT",
        "INTO",
        "IS",
        "JOIN",
        "KEY",
        "KILL",
        "LEFT",
        "LIKE",
        "LINENO",
        "LOAD",
        "MERGE",
        "NATIONAL",
        "NOCHECK",
        "NONCLUSTERED",
        "NOT",
        "NULL",
        "NULLIF",
        "OF",
        "OFF",
        "OFFSETS",
        "ON",
        "OPEN",
        "OPENDATASOURCE",
        "OPENQUERY",
        "OPENROWSET",
        "OPENXML",
        "OPTION",
        "OR",
        "ORDER",
        "OUTER",
        "OVER",
        "PERCENT",
        "PIVOT",
        "PLAN",
        "PRECISION",
        "PRIMARY",
        "PRINT",
        "PROC",
        "PROCEDURE",
        "PUBLIC",
        "RAISERROR",
        "RANK",
        "READ",
        "READTEXT",
        "RECONFIGURE",
        "REFERENCES",
        "REPLICATION",
        "RESTORE",
        "RESTRICT",
        "RETURN",
        "REVOKE",
        "RIGHT",
        "ROLLBACK",
        "ROWCOUNT",
        "ROWGUIDCOL",
        "RULE",
        "SAVE",
        "SCHEMA",
        "SECURITYAUDIT",
        "SELECT",
        "SEMANTICKEYPHRASETABLE",
        "SESSION_USER",
        "SET",
        "SETUSER",
        "SHUTDOWN",
        "SOME",
        "STATISTICS",
        "SYSTEM",
        "SYSTEM_USER",
        "TABLE",
        "TABLESAMPLE",
        "TEXTSIZE",
        "THEN",
        "TO",
        "TOP",
        "TRAN",
        "TRANSACTION",
        "TRIGGER",
        "TRUNCATE",
        "TRY_CONVERT",
        "TSEQUAL",
        "UNION",
        "UNIQUE",
        "UNPIVOT",
        "UPDATE",
        "UPDATETEXT",
        "USE",
        "USER",
        "VALUES",
        "VARYING",
        "VIEW",
        "WAITFOR",
        "WHEN",
        "WHERE",
        "WHILE",
        "WITH",
        "WRITETEXT",
        "XACT_ABORT",
    ];

    /// Parameter key for load-balance resource grouping (`"loadBalanceResourceMark"`).
    pub const LOAD_BALANCE_RESOURCE_MARK: &str = "loadBalanceResourceMark";

    /// Returns `true` if `mode` is in [`SUPPORTED_WRITE_MODE`] (exact case-sensitive match).
    #[must_use]
    pub fn is_supported_write_mode(mode: &str) -> bool {
        SUPPORTED_WRITE_MODE.contains(&mode)
    }

    /// Returns `true` if `format` is in [`SUPPORTED_FILE_FORMAT`] (exact case-sensitive match).
    #[must_use]
    pub fn is_supported_file_format(format: &str) -> bool {
        SUPPORTED_FILE_FORMAT.contains(&format)
    }

    /// Returns `true` if `word` is an exact uppercase match in [`SQL_RESERVED_WORDS`].
    #[must_use]
    pub fn is_sql_reserved_word(word: &str) -> bool {
        SQL_RESERVED_WORDS.binary_search(&word).is_ok()
    }

    /// Returns `true` if `word` matches an entry in [`SQL_RESERVED_WORDS`] ignoring ASCII case.
    #[must_use]
    pub fn is_sql_reserved_word_ignore_ascii_case(word: &str) -> bool {
        let upper = word.to_ascii_uppercase();
        SQL_RESERVED_WORDS.binary_search(&upper.as_str()).is_ok()
    }
}

/// Common plugin parameter keys ported from `Key.java`.
pub mod key {
    /// Connection configuration block (`"connection"`).
    pub const CONNECTION: &str = "connection";
    /// Columns list (`"column"`).
    pub const COLUMN: &str = "column";
    /// Field name (`"name"`).
    pub const NAME: &str = "name";
    /// Field position index (`"index"`).
    pub const INDEX: &str = "index";
    /// Field data type (`"type"`).
    pub const TYPE: &str = "type";
    /// Field constant value (`"value"`).
    pub const VALUE: &str = "value";
    /// Compression algorithm (`"compress"`).
    pub const COMPRESS: &str = "compress";
    /// ORC bloom filter columns (`"bloomColumns"`).
    pub const BLOOM_FILTER_COLUMNS: &str = "bloomColumns";
    /// ORC bloom filter false positive probability (`"bloomFpp"`).
    pub const BLOOM_FILTER_FPP: &str = "bloomFpp";
    /// Data encoding (`"encoding"`).
    pub const ENCODING: &str = "encoding";
    /// JDBC driver class name (`"driver"`).
    pub const JDBC_DRIVER: &str = "driver";
    /// JDBC URL (`"jdbcUrl"`).
    pub const JDBC_URL: &str = "jdbcUrl";
    /// HTTP-style endpoint URL (`"endpoint"`).
    pub const ENDPOINT: &str = "endpoint";
    /// Connection username (`"username"`).
    pub const USERNAME: &str = "username";
    /// Connection password (`"password"`).
    pub const PASSWORD: &str = "password";
    /// Database name (`"database"`).
    pub const DATABASE: &str = "database";
    /// Table name(s) (`"table"`).
    pub const TABLE: &str = "table";
    /// SQL WHERE filter clause (`"where"`).
    pub const WHERE: &str = "where";
    /// SQL statements executed after task completion (`"postSql"`).
    pub const POST_SQL: &str = "postSql";
    /// SQL statements executed before task execution (`"preSql"`).
    pub const PRE_SQL: &str = "preSql";
    /// Custom SQL query statements (`"querySql"`).
    pub const QUERY_SQL: &str = "querySql";
    /// Primary key column used for splitting (`"splitPk"`).
    pub const SPLIT_PK: &str = "splitPk";
    /// Auto-detect split primary key (`"autoPk"`).
    pub const AUTO_PK: &str = "autoPk";
    /// Split count per table (`"eachTableSplitSize"`).
    pub const EACH_TABLE_SPLIT_SIZE: &str = "eachTableSplitSize";
    /// Dry-run mode flag (`"dryRun"`).
    pub const DRY_RUN: &str = "dryRun";
    /// RDBMS fetch batch size (`"fetchSize"`).
    pub const FETCH_SIZE: &str = "fetchSize";
    /// Maximum bytes per batch (`"batchByteSize"`).
    pub const BATCH_BYTE_SIZE: &str = "batchByteSize";
    /// Maximum records per batch (`"batchSize"`).
    pub const BATCH_SIZE: &str = "batchSize";
    /// File I/O buffer size (`"bufferSize"`).
    pub const BUFFER_SIZE: &str = "bufferSize";
    /// Date format string (`"dateFormat"`).
    pub const DATE_FORMAT: &str = "dateFormat";
    /// Format specification (`"format"`).
    pub const FORMAT: &str = "format";
    /// Write mode (`"writeMode"`).
    pub const WRITE_MODE: &str = "writeMode";
    /// File or directory path (`"path"`).
    pub const PATH: &str = "path";
    /// Field delimiter (`"fieldDelimiter"`).
    pub const FIELD_DELIMITER: &str = "fieldDelimiter";
    /// Output or input file name (`"fileName"`).
    pub const FILE_NAME: &str = "fileName";
    /// Resolved list of source files (`"sourceFiles"`).
    pub const SOURCE_FILES: &str = "sourceFiles";
    /// File format for text/CSV plugins (`"fileFormat"`).
    pub const FILE_FORMAT: &str = "fileFormat";
    /// Hadoop HDFS `defaultFS` URI (`"defaultFS"`).
    pub const DEFAULT_FS: &str = "defaultFS";
    /// HDFS file type such as ORC, Parquet, Text (`"fileType"`).
    pub const FILE_TYPE: &str = "fileType";
    /// Path to `hdfs-site.xml` (`"hdfsSitePath"`).
    pub const HDFS_SITE_PATH: &str = "hdfsSitePath";
    /// Null format string (`"nullFormat"`).
    pub const NULL_FORMAT: &str = "nullFormat";
    /// Record count per slice for `streamreader` (`"sliceRecordCount"`).
    pub const SLICE_RECORD_COUNT: &str = "sliceRecordCount";

    /// Whether Kerberos authentication is enabled (`"haveKerberos"`).
    pub const HAVE_KERBEROS: &str = "haveKerberos";
    /// Kerberos keytab file path (`"kerberosKeytabFilePath"`).
    pub const KERBEROS_KEYTAB_FILE_PATH: &str = "kerberosKeytabFilePath";
    /// Kerberos principal (`"kerberosPrincipal"`).
    pub const KERBEROS_PRINCIPAL: &str = "kerberosPrincipal";
    /// Extra Hadoop configuration map (`"hadoopConfig"`).
    pub const HADOOP_CONFIG: &str = "hadoopConfig";
    /// Extra CSV reader configuration map (`"csvReaderConfig"`).
    pub const CSV_READER_CONFIG: &str = "csvReaderConfig";
    /// Whether to skip CSV/TSV header row (`"skipHeader"`).
    pub const SKIP_HEADER: &str = "skipHeader";

    /// Decimal precision (`"precision"`).
    pub const PRECISION: &str = "precision";
    /// Decimal scale (`"scale"`).
    pub const SCALE: &str = "scale";
    /// Character column length (`"length"`).
    pub const LENGTH: &str = "length";

    /// Oracle reader SQL hint (`"hint"`).
    pub const HINT: &str = "hint";
    /// Oracle reader sample percentage (`"samplePercentage"`).
    pub const SAMPLE_PERCENTAGE: &str = "samplePercentage";
    /// Extra JDBC connection session statements (`"session"`).
    pub const SESSION: &str = "session";
    /// FTP writer file suffix (`"suffix"`).
    pub const SUFFIX: &str = "suffix";

    /// Internal resolved column list (`"columnList"`).
    pub const COLUMN_LIST: &str = "columnList";
    /// Internal split-PK SQL (`"splitPkSql"`).
    pub const SPLIT_PK_SQL: &str = "splitPkSql";
    /// Treat empty strings as null (`"emptyAsNull"`).
    pub const EMPTY_AS_NULL: &str = "emptyAsNull";
    /// Mandatory encoding override (`"mandatoryEncoding"`).
    pub const MANDATORY_ENCODING: &str = "mandatoryEncoding";
    /// Header column names (`"header"`).
    pub const HEADER: &str = "header";
    /// Internal table-mode flag (`"isTableMode"`).
    pub const IS_TABLE_MODE: &str = "isTableMode";
    /// Extended multi-row INSERT flag (`"extendedInsert"`).
    pub const EXTENDED_INSERT: &str = "extendedInsert";
    /// Internal table count (`"tableNumber"`).
    pub const TABLE_NUMBER: &str = "tableNumber";
    /// Effective resolved JDBC driver class (`"driverClass"`).
    pub const DRIVER_CLASS: &str = "driverClass";

    /// Shell command executed before job (`"preShell"`).
    pub const PRE_SHELL: &str = "preShell";
    /// Shell command executed after job (`"postShell"`).
    pub const POST_SHELL: &str = "postShell";
    /// Ignore non-fatal errors flag (`"ignoreError"`).
    pub const IGNORE_ERROR: &str = "ignoreError";
}

/// HBase / Phoenix constants ported from `HBaseConstant.java`.
pub mod hbase_constant {
    /// Range key (`"range"`).
    pub const RANGE: &str = "range";
    /// Rowkey column marker (`"rowkey"`).
    pub const ROWKEY_FLAG: &str = "rowkey";
    /// Default HBase scan cache size (`256`).
    pub const DEFAULT_SCAN_CACHE_SIZE: usize = 256;
    /// Default HBase scan batch size (`100`).
    pub const DEFAULT_SCAN_BATCH_SIZE: usize = 100;

    /// Default Phoenix serialization format (`"PROTOBUF"`).
    pub const DEFAULT_SERIALIZATION: &str = "PROTOBUF";
    /// Phoenix thin-client JDBC URL template.
    pub const CONNECT_STRING_TEMPLATE: &str = "jdbc:phoenix:thin:url=%s;serialization=%s";
    /// Phoenix thin-client JDBC driver class name.
    pub const CONNECT_DRIVER_STRING: &str = "org.apache.phoenix.queryserver.client.Driver";
    /// Phoenix system catalog column lookup SQL template.
    pub const SELECT_COLUMNS_TEMPLATE: &str = "SELECT COLUMN_NAME, COLUMN_FAMILY FROM SYSTEM.CATALOG WHERE TABLE_NAME='%s' AND COLUMN_NAME IS NOT NULL";
    /// Internal per-split query SQL key (`"querySqlPerSplit"`).
    pub const QUERY_SQL_PER_SPLIT: &str = "querySqlPerSplit";

    /// Default null mode (`"skip"`).
    pub const DEFAULT_NULL_MODE: &str = "skip";
    /// Default ZooKeeper parent znode (`"/hbase"`).
    pub const DEFAULT_ZNODE: &str = "/hbase";
    /// Default batch row count (`256`).
    pub const DEFAULT_BATCH_ROW_COUNT: usize = 256;
    /// Default truncate flag (`false`).
    pub const DEFAULT_TRUNCATE: bool = false;
    /// Default thin-client flag (`false`).
    pub const DEFAULT_USE_THIN_CLIENT: bool = false;
    /// Default Kerberos flag (`false`).
    pub const DEFAULT_HAVE_KERBEROS: bool = false;
    /// Default Kerberos keytab file path (`None`).
    pub const DEFAULT_KERBEROS_KEYTAB_FILE_PATH: Option<&str> = None;
    /// Default Kerberos principal (`None`).
    pub const DEFAULT_KERBEROS_PRINCIPAL: Option<&str> = None;

    /// Phoenix SQL type code for `UNSIGNED_TINYINT` (`11`).
    pub const TYPE_UNSIGNED_TINYINT: i32 = 11;
    /// Phoenix SQL type code for `UNSIGNED_SMALLINT` (`13`).
    pub const TYPE_UNSIGNED_SMALLINT: i32 = 13;
    /// Phoenix SQL type code for `UNSIGNED_INTEGER` (`9`).
    pub const TYPE_UNSIGNED_INTEGER: i32 = 9;
    /// Phoenix SQL type code for `UNSIGNED_LONG` (`10`).
    pub const TYPE_UNSIGNED_LONG: i32 = 10;
    /// Phoenix SQL type code for `UNSIGNED_DATE` (`19`).
    pub const TYPE_UNSIGNED_DATE: i32 = 19;
    /// Phoenix SQL type code for `UNSIGNED_TIME` (`18`).
    pub const TYPE_UNSIGNED_TIME: i32 = 18;
    /// Phoenix SQL type code for `UNSIGNED_TIMESTAMP` (`20`).
    pub const TYPE_UNSIGNED_TIMESTAMP: i32 = 20;

    /// Default write buffer size in bytes (8 MiB).
    pub const DEFAULT_WRITE_BUFFER_SIZE: i64 = 8 * 1024 * 1024;
}

/// HBase / Phoenix configuration keys ported from `HBaseKey.java`.
pub mod hbase_key {
    /// HBase client configuration map (`"hbaseConfig"`).
    pub const HBASE_CONFIG: &str = "hbaseConfig";
    /// Read/write mode (`"mode"`).
    pub const MODE: &str = "mode";
    /// Maximum cell versions to read (`"maxVersion"`).
    pub const MAX_VERSION: &str = "maxVersion";
    /// Column family name (`"columnFamily"`).
    pub const COLUMN_FAMILY: &str = "columnFamily";
    /// Scan start rowkey (`"startRowkey"`).
    pub const START_ROW_KEY: &str = "startRowkey";
    /// Scan end rowkey (`"endRowkey"`).
    pub const END_ROW_KEY: &str = "endRowkey";
    /// Whether start/end rowkeys are binary (`"isBinaryRowkey"`).
    pub const IS_BINARY_ROW_KEY: &str = "isBinaryRowkey";
    /// Scan cache size (`"scanCacheSize"`).
    pub const SCAN_CACHE_SIZE: &str = "scanCacheSize";
    /// Scan batch size (`"scanBatchSize"`).
    pub const SCAN_BATCH_SIZE: &str = "scanBatchSize";

    /// Phoenix serialization format (`"serialization"`).
    pub const SERIALIZATION_NAME: &str = "serialization";
    /// Phoenix schema name (`"schema"`).
    pub const SCHEMA: &str = "schema";
    /// Split key for table reading (`"splitKey"`).
    pub const SPLIT_KEY: &str = "splitKey";
    /// Split points for table reading (`"splitPoint"`).
    pub const SPLIT_POINT: &str = "splitPoint";

    /// Phoenix Query Server address (`"queryServerAddress"`).
    pub const QUERY_SERVER_ADDRESS: &str = "queryServerAddress";
    /// HBase thin-client connect URL (`"hbase.thin.connect.url"`).
    pub const HBASE_THIN_CONNECT_URL: &str = "hbase.thin.connect.url";
    /// HBase thin-client namespace (`"hbase.thin.connect.namespace"`).
    pub const HBASE_THIN_CONNECT_NAMESPACE: &str = "hbase.thin.connect.namespace";
    /// HBase thin-client username (`"hbase.thin.connect.username"`).
    pub const HBASE_THIN_CONNECT_USERNAME: &str = "hbase.thin.connect.username";
    /// HBase thin-client password (`"hbase.thin.connect.password"`).
    pub const HBASE_THIN_CONNECT_PASSWORD: &str = "hbase.thin.connect.password";
    /// Whether to use thin client (`"thinClient"`).
    pub const THIN_CLIENT: &str = "thinClient";
    /// Whether to truncate table before write (`"truncate"`).
    pub const TRUNCATE: &str = "truncate";
    /// Rowkey column spec (`"rowkeyColumn"`).
    pub const ROW_KEY_COLUMN: &str = "rowkeyColumn";
    /// Version column spec (`"versionColumn"`).
    pub const VERSION_COLUMN: &str = "versionColumn";
    /// Null handling mode (`"nullMode"`).
    pub const NULL_MODE: &str = "nullMode";
    /// Write-ahead log flag (`"walFlag"`).
    pub const WAL_FLAG: &str = "walFlag";
    /// Write buffer size (`"writeBufferSize"`).
    pub const WRITE_BUFFER_SIZE: &str = "writeBufferSize";
}

#[cfg(test)]
mod tests {
    use super::{constant, hbase_constant, hbase_key, key};

    #[test]
    fn constant_defaults_and_templates_match_java() {
        assert_eq!(constant::DEFAULT_DATE_FORMAT, "yyyy-MM-dd HH:mm:ss");
        assert_eq!(constant::DEFAULT_ENCODING, "UTF-8");
        assert_eq!(constant::DEFAULT_FILE_FORMAT, "text");
        const { assert!(!constant::DEFAULT_SKIP_HEADER) };
        assert_eq!(constant::DEFAULT_FIELD_DELIMITER, ',');
        assert_eq!(constant::DEFAULT_NULL_FORMAT, "\\N");
        assert_eq!(constant::DEFAULT_BATCH_BYTE_SIZE, 33_554_432);
        assert_eq!(constant::DEFAULT_BATCH_SIZE, 2048);
        assert_eq!(constant::DEFAULT_BUFFER_SIZE, 8192);
        assert_eq!(constant::DEFAULT_EACH_TABLE_SPLIT_SIZE, 5);
        assert_eq!(constant::DEFAULT_FETCH_SIZE, 2048);
        assert_eq!(constant::DEFAULT_DECIMAL_MAX_PRECISION, 38);
        assert_eq!(constant::DEFAULT_DECIMAL_MAX_SCALE, 18);
        assert_eq!(constant::QUERY_SQL_TEMPLATE, "SELECT %s FROM %s WHERE (%s)");
        assert_eq!(
            constant::QUERY_SQL_TEMPLATE_WITHOUT_WHERE,
            "SELECT %s FROM %s "
        );
        assert_eq!(constant::TABLE_NAME_PLACEHOLDER, "@table");
        assert_eq!(constant::ENC_PASSWORD_PREFIX, "${enc:");
        assert_eq!(constant::SQL_FORMAT, "sql");
        assert_eq!(
            constant::LOAD_BALANCE_RESOURCE_MARK,
            "loadBalanceResourceMark"
        );
    }

    #[test]
    fn supported_modes_and_formats_are_case_sensitive() {
        for mode in ["append", "nonConflict", "overwrite", "truncate"] {
            assert!(constant::is_supported_write_mode(mode));
        }
        assert!(!constant::is_supported_write_mode("nonconflict"));
        assert!(!constant::is_supported_write_mode("APPEND"));
        assert!(!constant::is_supported_write_mode(""));

        for fmt in ["csv", "text", "sql"] {
            assert!(constant::is_supported_file_format(fmt));
        }
        assert!(!constant::is_supported_file_format("CSV"));
        assert!(!constant::is_supported_file_format("parquet"));
    }

    #[test]
    fn sql_reserved_words_sorted_unique_and_searchable() {
        assert_eq!(constant::SQL_RESERVED_WORDS.len(), 182);
        for pair in constant::SQL_RESERVED_WORDS.windows(2) {
            assert!(
                pair[0] < pair[1],
                "SQL_RESERVED_WORDS must be strictly sorted: {} >= {}",
                pair[0],
                pair[1]
            );
        }

        assert!(constant::is_sql_reserved_word("SELECT"));
        assert!(constant::is_sql_reserved_word("XACT_ABORT"));
        assert!(constant::is_sql_reserved_word("ALL"));
        assert!(!constant::is_sql_reserved_word("select"));
        assert!(!constant::is_sql_reserved_word("NOT_A_KEYWORD"));

        assert!(constant::is_sql_reserved_word_ignore_ascii_case("select"));
        assert!(constant::is_sql_reserved_word_ignore_ascii_case("Where"));
        assert!(!constant::is_sql_reserved_word_ignore_ascii_case("foobar"));
    }

    #[test]
    fn key_and_hbase_constants_match_java_strings() {
        assert_eq!(key::CONNECTION, "connection");
        assert_eq!(key::JDBC_DRIVER, "driver");
        assert_eq!(key::JDBC_URL, "jdbcUrl");
        assert_eq!(key::BLOOM_FILTER_COLUMNS, "bloomColumns");
        assert_eq!(key::BLOOM_FILTER_FPP, "bloomFpp");
        assert_eq!(key::DEFAULT_FS, "defaultFS");
        assert_eq!(key::DRIVER_CLASS, "driverClass");
        assert_eq!(key::IGNORE_ERROR, "ignoreError");

        assert_eq!(hbase_constant::DEFAULT_SCAN_CACHE_SIZE, 256);
        assert_eq!(hbase_constant::DEFAULT_SCAN_BATCH_SIZE, 100);
        assert_eq!(hbase_constant::DEFAULT_SERIALIZATION, "PROTOBUF");
        assert_eq!(hbase_constant::DEFAULT_ZNODE, "/hbase");
        assert_eq!(hbase_constant::DEFAULT_KERBEROS_KEYTAB_FILE_PATH, None);
        assert_eq!(hbase_constant::DEFAULT_KERBEROS_PRINCIPAL, None);
        assert_eq!(hbase_constant::TYPE_UNSIGNED_INTEGER, 9);
        assert_eq!(hbase_constant::TYPE_UNSIGNED_TIMESTAMP, 20);
        assert_eq!(hbase_constant::DEFAULT_WRITE_BUFFER_SIZE, 8_388_608);

        assert_eq!(hbase_key::HBASE_CONFIG, "hbaseConfig");
        assert_eq!(hbase_key::START_ROW_KEY, "startRowkey");
        assert_eq!(hbase_key::END_ROW_KEY, "endRowkey");
        assert_eq!(hbase_key::IS_BINARY_ROW_KEY, "isBinaryRowkey");
        assert_eq!(hbase_key::HBASE_THIN_CONNECT_URL, "hbase.thin.connect.url");
        assert_eq!(hbase_key::WRITE_BUFFER_SIZE, "writeBufferSize");
    }
}
