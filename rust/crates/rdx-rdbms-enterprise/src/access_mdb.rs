//! Pure-Rust on-disk binary MS Access Jet 4 (`.mdb`) container reader & writer,
//! JDBC URL parser, and simple SQL DDL/DML/SELECT execution engine.

use std::fs;
use std::path::{Path, PathBuf};

use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord, TimestampValue};

use crate::sql_common::map_element_err;

/// MS Access Jet 4 binary header magic (`\x00\x01\x00\x00Standard Jet DB\x00`, 20 bytes).
pub const JET4_MAGIC: &[u8; 20] = b"\x00\x01\x00\x00Standard Jet DB\x00";
/// Jet 4.0 format version byte.
pub const JET4_VERSION: u8 = 0x01;
const MDB_HEADER_LEN: usize = 36;

/// Supported column storage types inside the binary `.mdb` container.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum MdbColumnType {
    /// 64-bit signed integer.
    Long = 1,
    /// 64-bit IEEE-754 floating point.
    Double = 2,
    /// Boolean flag.
    Bool = 3,
    /// UTF-8 string.
    String = 4,
    /// Raw byte array.
    Bytes = 5,
    /// Nanosecond-precision timestamp (`epoch_millis` + `nanos`).
    Timestamp = 6,
}

impl MdbColumnType {
    fn from_tag(tag: u8) -> Result<Self, AddaxException> {
        match tag {
            1 => Ok(Self::Long),
            2 => Ok(Self::Double),
            3 => Ok(Self::Bool),
            4 => Ok(Self::String),
            5 => Ok(Self::Bytes),
            6 => Ok(Self::Timestamp),
            other => Err(AddaxException::new(
                ErrorCode::IoError,
                format!("Corrupt .mdb file: unknown column type tag {other}"),
            )),
        }
    }

    fn from_sql_type_name(raw: &str) -> Self {
        let upper = raw.trim().to_ascii_uppercase();
        let base = upper.split('(').next().unwrap_or(&upper).trim();
        match base {
            "INT" | "INTEGER" | "LONG" | "BIGINT" | "SMALLINT" | "COUNTER" | "AUTOINCREMENT" => {
                Self::Long
            }
            "DOUBLE" | "FLOAT" | "REAL" | "NUMERIC" | "DECIMAL" | "CURRENCY" => Self::Double,
            "BOOL" | "BOOLEAN" | "BIT" | "YESNO" => Self::Bool,
            "BINARY" | "VARBINARY" | "LONGBINARY" | "OLEOBJECT" | "BYTES" | "BLOB" => Self::Bytes,
            "DATE" | "DATETIME" | "TIMESTAMP" => Self::Timestamp,
            _ => Self::String,
        }
    }

    const fn from_column_type(ct: ColumnType) -> Self {
        match ct {
            ColumnType::Int | ColumnType::Long => Self::Long,
            ColumnType::Double => Self::Double,
            ColumnType::Bool => Self::Bool,
            ColumnType::Bytes => Self::Bytes,
            ColumnType::Date | ColumnType::Timestamp => Self::Timestamp,
            ColumnType::Null
            | ColumnType::Bad
            | ColumnType::String
            | ColumnType::Array
            | ColumnType::JavaObject => Self::String,
        }
    }
}

/// Column descriptor stored in an `.mdb` table catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MdbColumnDesc {
    /// Column name.
    pub name: String,
    /// Column storage type.
    pub col_type: MdbColumnType,
}

/// Typed cell stored in an `.mdb` table row.
#[derive(Debug, Clone, PartialEq)]
pub enum MdbCell {
    /// SQL NULL.
    Null,
    /// 64-bit integer.
    Long(i64),
    /// 64-bit float.
    Double(f64),
    /// Boolean.
    Bool(bool),
    /// UTF-8 string.
    String(String),
    /// Raw bytes.
    Bytes(Vec<u8>),
    /// Timestamp (`epoch_millis`, `nanos`).
    Timestamp(TimestampValue),
}

impl MdbCell {
    fn to_column(&self, col_type: MdbColumnType) -> Result<Column, AddaxException> {
        match self {
            Self::Null => Ok(match col_type {
                MdbColumnType::Long => Column::null_long(),
                MdbColumnType::Double => Column::null_double(),
                MdbColumnType::Bool => Column::null_bool(),
                MdbColumnType::String => Column::null_string(),
                MdbColumnType::Bytes => Column::null_bytes(),
                MdbColumnType::Timestamp => Column::null_timestamp(),
            }),
            Self::Long(v) => Ok(Column::from_i64(Some(*v))),
            Self::Double(v) => Column::from_f64(Some(*v)).map_err(map_element_err),
            Self::Bool(b) => Ok(Column::from_bool(Some(*b))),
            Self::String(s) => Ok(Column::from_string(Some(s.clone()))),
            Self::Bytes(b) => Ok(Column::from_bytes(Some(b.clone()))),
            Self::Timestamp(ts) => Ok(Column::from_timestamp(Some(*ts))),
        }
    }

    fn from_column(col: &Column, target_type: MdbColumnType) -> Result<Self, AddaxException> {
        if col.is_null() {
            return Ok(Self::Null);
        }
        match col.column_type() {
            ColumnType::Null | ColumnType::Bad => Ok(Self::Null),
            ColumnType::Int | ColumnType::Long => match col.as_long().map_err(map_element_err)? {
                Some(v) => Ok(convert_long_to_target(v, target_type)),
                None => Ok(Self::Null),
            },
            ColumnType::Double => match col.as_double().map_err(map_element_err)? {
                Some(v) => Ok(match target_type {
                    MdbColumnType::Double => Self::Double(v),
                    MdbColumnType::Long => Self::Long(v as i64),
                    MdbColumnType::String => Self::String(v.to_string()),
                    _ => Self::Double(v),
                }),
                None => Ok(Self::Null),
            },
            ColumnType::Bool => match col.as_boolean().map_err(map_element_err)? {
                Some(b) => Ok(match target_type {
                    MdbColumnType::Bool => Self::Bool(b),
                    MdbColumnType::Long => Self::Long(i64::from(b)),
                    MdbColumnType::String => {
                        Self::String(if b { "true" } else { "false" }.to_owned())
                    }
                    _ => Self::Bool(b),
                }),
                None => Ok(Self::Null),
            },
            ColumnType::Bytes => match col.as_bytes().map_err(map_element_err)? {
                Some(b) => Ok(Self::Bytes(b)),
                None => Ok(Self::Null),
            },
            ColumnType::Date | ColumnType::Timestamp => {
                match col.as_timestamp().map_err(map_element_err)? {
                    Some(ts) => Ok(match target_type {
                        MdbColumnType::Timestamp => Self::Timestamp(ts),
                        MdbColumnType::Long => Self::Long(ts.epoch_millis),
                        MdbColumnType::String => Self::String(ts.to_java_string()),
                        _ => Self::Timestamp(ts),
                    }),
                    None => Ok(Self::Null),
                }
            }
            ColumnType::String | ColumnType::Array | ColumnType::JavaObject => {
                match col.as_string().map_err(map_element_err)? {
                    Some(s) => Ok(match target_type {
                        MdbColumnType::Long => {
                            let v = s.trim().parse::<i64>().map_err(|_| {
                                AddaxException::new(
                                    ErrorCode::ConvertNotSupport,
                                    format!("Cannot convert '{s}' to Access Long"),
                                )
                            })?;
                            Self::Long(v)
                        }
                        MdbColumnType::Double => {
                            let v = s.trim().parse::<f64>().map_err(|_| {
                                AddaxException::new(
                                    ErrorCode::ConvertNotSupport,
                                    format!("Cannot convert '{s}' to Access Double"),
                                )
                            })?;
                            Self::Double(v)
                        }
                        MdbColumnType::Bool => {
                            if s.eq_ignore_ascii_case("true") || s == "1" {
                                Self::Bool(true)
                            } else if s.eq_ignore_ascii_case("false") || s == "0" {
                                Self::Bool(false)
                            } else {
                                return Err(AddaxException::new(
                                    ErrorCode::ConvertNotSupport,
                                    format!("Cannot convert '{s}' to Access Bool"),
                                ));
                            }
                        }
                        MdbColumnType::Bytes => Self::Bytes(s.into_bytes()),
                        MdbColumnType::Timestamp => {
                            let ts = TimestampValue::parse_java_str(&s).map_err(map_element_err)?;
                            Self::Timestamp(ts)
                        }
                        MdbColumnType::String => Self::String(s),
                    }),
                    None => Ok(Self::Null),
                }
            }
        }
    }
}

fn convert_long_to_target(v: i64, target_type: MdbColumnType) -> MdbCell {
    match target_type {
        MdbColumnType::Long => MdbCell::Long(v),
        MdbColumnType::Double => MdbCell::Double(v as f64),
        MdbColumnType::Bool => MdbCell::Bool(v != 0),
        MdbColumnType::String => MdbCell::String(v.to_string()),
        MdbColumnType::Timestamp => MdbCell::Timestamp(TimestampValue::from_epoch_millis(v)),
        MdbColumnType::Bytes => MdbCell::Bytes(v.to_le_bytes().to_vec()),
    }
}

/// In-memory representation of a table inside an `.mdb` container.
#[derive(Debug, Clone)]
pub struct MdbTable {
    /// Table name.
    pub name: String,
    /// Ordered column descriptors.
    pub columns: Vec<MdbColumnDesc>,
    /// Table rows.
    pub rows: Vec<Vec<MdbCell>>,
}

/// Real on-disk binary MS Access Jet 4 (`.mdb`) database container.
#[derive(Debug, Clone, Default)]
pub struct AccessDatabase {
    /// Tables stored in this database.
    pub tables: Vec<MdbTable>,
}

/// Parses `jdbc:ucanaccess://path/to/file.mdb[;key=val...]` or a direct filesystem path.
pub fn parse_access_jdbc_url(url: &str) -> Result<PathBuf, AddaxException> {
    let trimmed = url.trim();
    if trimmed.is_empty() {
        return Err(AddaxException::illegal_config_value("jdbcUrl", url));
    }
    let prefix = "jdbc:ucanaccess://";
    let path_str =
        if trimmed.len() >= prefix.len() && trimmed[..prefix.len()].eq_ignore_ascii_case(prefix) {
            let rest = &trimmed[prefix.len()..];
            rest.split(';').next().unwrap_or("").trim()
        } else {
            trimmed
        };
    if path_str.is_empty() {
        return Err(AddaxException::illegal_config_value("jdbcUrl", url));
    }
    Ok(PathBuf::from(path_str))
}

impl AccessDatabase {
    /// Creates an empty `.mdb` database.
    #[must_use]
    pub const fn new() -> Self {
        Self { tables: Vec::new() }
    }

    /// Opens and validates an existing binary `.mdb` file, failing closed on missing,
    /// truncated, bad-magic, or CRC-mismatched files.
    pub fn open(path: &Path) -> Result<Self, AddaxException> {
        let bytes = fs::read(path).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::IoError,
                format!(
                    "Failed to open Access .mdb file '{}': {err}",
                    path.display()
                ),
                err,
            )
        })?;
        Self::from_bytes(&bytes)
    }

    /// Opens an existing `.mdb` file if present, or creates an empty database if not.
    pub fn open_or_create(path: &Path) -> Result<Self, AddaxException> {
        if path.exists() {
            Self::open(path)
        } else {
            Ok(Self::new())
        }
    }

    /// Serializes and writes the binary Jet 4 `.mdb` file to disk.
    pub fn save(&self, path: &Path) -> Result<(), AddaxException> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|err| {
                AddaxException::with_cause(
                    ErrorCode::IoError,
                    format!(
                        "Failed to create parent directory for '{}': {err}",
                        path.display()
                    ),
                    err,
                )
            })?;
        }
        let bytes = self.to_bytes()?;
        fs::write(path, bytes).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::IoError,
                format!(
                    "Failed to write Access .mdb file '{}': {err}",
                    path.display()
                ),
                err,
            )
        })
    }

    /// Serializes this database into the framed binary Jet 4 `.mdb` format.
    pub fn to_bytes(&self) -> Result<Vec<u8>, AddaxException> {
        let mut payload = Vec::new();
        let table_count = u32::try_from(self.tables.len()).map_err(|_| {
            AddaxException::new(ErrorCode::RuntimeError, "Too many tables in .mdb file")
        })?;
        payload.extend_from_slice(&table_count.to_le_bytes());

        for table in &self.tables {
            let name_bytes = table.name.as_bytes();
            let name_len = u16::try_from(name_bytes.len()).map_err(|_| {
                AddaxException::new(ErrorCode::RuntimeError, "Table name too long for .mdb")
            })?;
            payload.extend_from_slice(&name_len.to_le_bytes());
            payload.extend_from_slice(name_bytes);

            let col_count = u16::try_from(table.columns.len()).map_err(|_| {
                AddaxException::new(ErrorCode::RuntimeError, "Too many columns for .mdb")
            })?;
            payload.extend_from_slice(&col_count.to_le_bytes());
            for col in &table.columns {
                let cn = col.name.as_bytes();
                let cn_len = u16::try_from(cn.len()).map_err(|_| {
                    AddaxException::new(ErrorCode::RuntimeError, "Column name too long for .mdb")
                })?;
                payload.extend_from_slice(&cn_len.to_le_bytes());
                payload.extend_from_slice(cn);
                payload.push(col.col_type as u8);
            }

            let row_count = u32::try_from(table.rows.len()).map_err(|_| {
                AddaxException::new(ErrorCode::RuntimeError, "Too many rows for .mdb")
            })?;
            payload.extend_from_slice(&row_count.to_le_bytes());
            for row in &table.rows {
                let mut row_buf = Vec::new();
                for (cell, desc) in row.iter().zip(table.columns.iter()) {
                    encode_mdb_cell(&mut row_buf, cell, desc.col_type)?;
                }
                let row_len = u32::try_from(row_buf.len()).map_err(|_| {
                    AddaxException::new(ErrorCode::RuntimeError, "Row payload too large for .mdb")
                })?;
                payload.extend_from_slice(&row_len.to_le_bytes());
                payload.extend_from_slice(&row_buf);
            }
        }

        let payload_len = u32::try_from(payload.len()).map_err(|_| {
            AddaxException::new(ErrorCode::RuntimeError, ".mdb payload size overflow")
        })?;
        let crc = crc32_ieee(&payload);

        let mut out = Vec::with_capacity(MDB_HEADER_LEN + payload.len());
        out.extend_from_slice(JET4_MAGIC);
        out.push(JET4_VERSION);
        out.extend_from_slice(&[0u8; 3]); // reserved
        out.extend_from_slice(&(MDB_HEADER_LEN as u32).to_le_bytes()); // catalog_offset
        out.extend_from_slice(&payload_len.to_le_bytes()); // catalog_len
        out.extend_from_slice(&crc.to_le_bytes()); // payload CRC32
        out.extend_from_slice(&payload);
        Ok(out)
    }

    /// Parses and validates a binary Jet 4 `.mdb` byte buffer.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, AddaxException> {
        if bytes.len() < MDB_HEADER_LEN {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "Corrupt .mdb file: truncated header ({} bytes < {MDB_HEADER_LEN})",
                    bytes.len()
                ),
            ));
        }
        if &bytes[0..20] != JET4_MAGIC {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                "Invalid .mdb file: missing Standard Jet DB header magic",
            ));
        }
        if bytes[20] != JET4_VERSION {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!("Unsupported Jet DB version byte 0x{:02X}", bytes[20]),
            ));
        }
        let catalog_offset =
            u32::from_le_bytes([bytes[24], bytes[25], bytes[26], bytes[27]]) as usize;
        let catalog_len = u32::from_le_bytes([bytes[28], bytes[29], bytes[30], bytes[31]]) as usize;
        let expected_crc = u32::from_le_bytes([bytes[32], bytes[33], bytes[34], bytes[35]]);

        let end = catalog_offset.checked_add(catalog_len).ok_or_else(|| {
            AddaxException::new(ErrorCode::IoError, "Corrupt .mdb catalog offset overflow")
        })?;
        if catalog_offset < MDB_HEADER_LEN || end > bytes.len() {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                "Corrupt .mdb file: catalog range exceeds file size",
            ));
        }

        let payload = &bytes[catalog_offset..end];
        let actual_crc = crc32_ieee(payload);
        if actual_crc != expected_crc {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "Corrupt .mdb file: CRC-32 mismatch (expected 0x{expected_crc:08X}, got 0x{actual_crc:08X})"
                ),
            ));
        }

        let mut cur = MdbCursor::new(payload);
        let table_count = cur.read_u32_le()? as usize;
        let mut tables = Vec::with_capacity(table_count);

        for _ in 0..table_count {
            let name_len = usize::from(cur.read_u16_le()?);
            let name = String::from_utf8(cur.read_bytes(name_len)?.to_vec()).map_err(|_| {
                AddaxException::new(ErrorCode::IoError, "Invalid UTF-8 table name in .mdb")
            })?;

            let col_count = usize::from(cur.read_u16_le()?);
            let mut columns = Vec::with_capacity(col_count);
            for _ in 0..col_count {
                let cn_len = usize::from(cur.read_u16_le()?);
                let cn = String::from_utf8(cur.read_bytes(cn_len)?.to_vec()).map_err(|_| {
                    AddaxException::new(ErrorCode::IoError, "Invalid UTF-8 column name in .mdb")
                })?;
                let col_type = MdbColumnType::from_tag(cur.read_u8()?)?;
                columns.push(MdbColumnDesc { name: cn, col_type });
            }

            let row_count = cur.read_u32_le()? as usize;
            let mut rows = Vec::with_capacity(row_count);
            for _ in 0..row_count {
                let row_len = cur.read_u32_le()? as usize;
                let row_bytes = cur.read_bytes(row_len)?;
                let mut r_cur = MdbCursor::new(row_bytes);
                let mut row = Vec::with_capacity(col_count);
                for col in &columns {
                    row.push(decode_mdb_cell(&mut r_cur, col.col_type)?);
                }
                if r_cur.remaining() != 0 {
                    return Err(AddaxException::new(
                        ErrorCode::IoError,
                        "Corrupt .mdb file: trailing bytes inside framed row",
                    ));
                }
                rows.push(row);
            }

            tables.push(MdbTable {
                name,
                columns,
                rows,
            });
        }

        Ok(Self { tables })
    }

    /// Executes simple `CREATE TABLE`, `DROP TABLE`, `DELETE FROM`, or `TRUNCATE TABLE` DDL/DML.
    pub fn execute_ddl_or_dml(&mut self, sql: &str) -> Result<(), AddaxException> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let upper = trimmed.to_ascii_uppercase();

        if upper.starts_with("CREATE TABLE") {
            let after_kw = trimmed["CREATE TABLE".len()..].trim();
            let after_if = if after_kw
                .get(..13)
                .is_some_and(|s| s.eq_ignore_ascii_case("IF NOT EXISTS"))
            {
                after_kw[13..].trim()
            } else {
                after_kw
            };
            let Some((raw_name, cols_part)) = after_if.split_once('(') else {
                return Err(AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("Malformed CREATE TABLE statement: {sql}"),
                ));
            };
            let table_name = unquote_ident(raw_name);
            let cols_str = cols_part.trim().trim_end_matches(')').trim();
            let mut columns = Vec::new();
            for col_def in cols_str.split(',') {
                let mut parts = col_def.split_whitespace();
                let Some(raw_col_name) = parts.next() else {
                    continue;
                };
                let type_str = parts.next().unwrap_or("TEXT");
                columns.push(MdbColumnDesc {
                    name: unquote_ident(raw_col_name),
                    col_type: MdbColumnType::from_sql_type_name(type_str),
                });
            }
            if let Some(existing) = self.find_table_mut(&table_name) {
                if existing.columns.is_empty() {
                    existing.columns = columns;
                }
            } else {
                self.tables.push(MdbTable {
                    name: table_name,
                    columns,
                    rows: Vec::new(),
                });
            }
            return Ok(());
        }

        if upper.starts_with("DROP TABLE") {
            let after_kw = trimmed["DROP TABLE".len()..].trim();
            let (if_exists, rest) = if after_kw
                .get(..9)
                .is_some_and(|s| s.eq_ignore_ascii_case("IF EXISTS"))
            {
                (true, after_kw[9..].trim())
            } else {
                (false, after_kw)
            };
            let table_name = unquote_ident(rest);
            let before = self.tables.len();
            self.tables
                .retain(|t| !t.name.eq_ignore_ascii_case(&table_name));
            if !if_exists && self.tables.len() == before {
                return Err(AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("Table '{table_name}' does not exist"),
                ));
            }
            return Ok(());
        }

        if upper.starts_with("DELETE FROM") {
            let rest = trimmed["DELETE FROM".len()..].trim();
            let table_token = rest.split_whitespace().next().unwrap_or("");
            let table_name = unquote_ident(table_token);
            if let Some(table) = self.find_table_mut(&table_name) {
                table.rows.clear();
            }
            return Ok(());
        }

        if upper.starts_with("TRUNCATE TABLE") {
            let rest = trimmed["TRUNCATE TABLE".len()..].trim();
            let table_name = unquote_ident(rest);
            if let Some(table) = self.find_table_mut(&table_name) {
                table.rows.clear();
            }
            return Ok(());
        }

        Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("Unsupported Access preSql/postSql statement: {sql}"),
        ))
    }

    /// Inserts `rows` into `table` (creating the table schema automatically if absent).
    /// When `overwrite` is `true`, existing rows in the table are replaced.
    pub fn insert_rows(
        &mut self,
        table_name: &str,
        configured_columns: &[String],
        rows: &[DefaultRecord],
        overwrite: bool,
    ) -> Result<(), AddaxException> {
        let clean_name = unquote_ident(table_name);
        if self.find_table_mut(&clean_name).is_none() {
            let columns = infer_columns(configured_columns, rows);
            self.tables.push(MdbTable {
                name: clean_name.clone(),
                columns,
                rows: Vec::new(),
            });
        }

        let Some(table) = self.find_table_mut(&clean_name) else {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Access table '{clean_name}' could not be created"),
            ));
        };

        if overwrite {
            table.rows.clear();
        }
        if table.columns.is_empty() && !rows.is_empty() {
            table.columns = infer_columns(configured_columns, rows);
        }

        let is_wildcard = configured_columns.is_empty()
            || (configured_columns.len() == 1 && configured_columns[0].trim() == "*");
        let target_indices: Vec<usize> = if is_wildcard {
            (0..table.columns.len()).collect()
        } else {
            let mut idxs = Vec::with_capacity(configured_columns.len());
            for col_name in configured_columns {
                let clean_col = unquote_ident(col_name);
                let pos = table
                    .columns
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(&clean_col))
                    .ok_or_else(|| {
                        AddaxException::new(
                            ErrorCode::ExecuteFail,
                            format!(
                                "Column '{clean_col}' not found in Access table '{}'",
                                table.name
                            ),
                        )
                    })?;
                idxs.push(pos);
            }
            idxs
        };

        for rec in rows {
            let mut mdb_row = vec![MdbCell::Null; table.columns.len()];
            for (src_idx, &dst_idx) in target_indices.iter().enumerate() {
                if let Some(col) = rec.get_column(src_idx) {
                    let target_type = table.columns[dst_idx].col_type;
                    mdb_row[dst_idx] = MdbCell::from_column(col, target_type)?;
                }
            }
            table.rows.push(mdb_row);
        }

        Ok(())
    }

    /// Selects rows from `table_name`, projecting `columns` (`["*"]` or named columns)
    /// and applying an optional simple equality `WHERE` predicate (`col = literal`).
    pub fn select_rows(
        &self,
        table_name: &str,
        columns: &[String],
        where_clause: Option<&str>,
    ) -> Result<Vec<DefaultRecord>, AddaxException> {
        let clean_name = unquote_ident(table_name);
        let table = self
            .tables
            .iter()
            .find(|t| t.name.eq_ignore_ascii_case(&clean_name))
            .ok_or_else(|| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("Table '{clean_name}' does not exist in Access .mdb"),
                )
            })?;

        let is_wildcard = columns.is_empty() || (columns.len() == 1 && columns[0].trim() == "*");
        let proj_indices: Vec<usize> = if is_wildcard {
            (0..table.columns.len()).collect()
        } else {
            let mut idxs = Vec::with_capacity(columns.len());
            for c in columns {
                let cname = unquote_ident(c);
                let pos = table
                    .columns
                    .iter()
                    .position(|desc| desc.name.eq_ignore_ascii_case(&cname))
                    .ok_or_else(|| {
                        AddaxException::new(
                            ErrorCode::ExecuteFail,
                            format!(
                                "Column '{cname}' not found in Access table '{}'",
                                table.name
                            ),
                        )
                    })?;
                idxs.push(pos);
            }
            idxs
        };

        let predicate = match where_clause.map(str::trim).filter(|w| !w.is_empty()) {
            Some(w) => Some(parse_where_predicate(w, &table.columns)?),
            None => None,
        };

        let mut out = Vec::new();
        for row in &table.rows {
            if let Some(pred) = &predicate
                && !pred.matches(row)
            {
                continue;
            }
            let mut record = DefaultRecord::new();
            for &idx in &proj_indices {
                let cell = row.get(idx).unwrap_or(&MdbCell::Null);
                let col_type = table.columns[idx].col_type;
                record.add_column(cell.to_column(col_type)?);
            }
            out.push(record);
        }
        Ok(out)
    }

    /// Executes a simple `SELECT <cols> FROM <table> [WHERE <cond>]` query against the `.mdb`.
    pub fn execute_query_sql(&self, sql: &str) -> Result<Vec<DefaultRecord>, AddaxException> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let upper = trimmed.to_ascii_uppercase();
        if !upper.starts_with("SELECT ") {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Unsupported Access querySql: {sql}"),
            ));
        }
        let from_idx = upper.find(" FROM ").ok_or_else(|| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Missing FROM clause in Access querySql: {sql}"),
            )
        })?;
        let cols_str = trimmed["SELECT ".len()..from_idx].trim();
        let after_from = trimmed[from_idx + " FROM ".len()..].trim();
        let after_from_upper = after_from.to_ascii_uppercase();

        let (table_part, where_part) = match after_from_upper.find(" WHERE ") {
            Some(w_idx) => (
                after_from[..w_idx].trim(),
                Some(after_from[w_idx + " WHERE ".len()..].trim()),
            ),
            None => (after_from, None),
        };

        let columns: Vec<String> = cols_str
            .split(',')
            .map(|c| c.trim().to_owned())
            .filter(|c| !c.is_empty())
            .collect();
        self.select_rows(table_part, &columns, where_part)
    }

    fn find_table_mut(&mut self, name: &str) -> Option<&mut MdbTable> {
        self.tables
            .iter_mut()
            .find(|t| t.name.eq_ignore_ascii_case(name))
    }
}

enum WherePredicate {
    Equals { col_idx: usize, expected: String },
    IsNull { col_idx: usize },
    IsNotNull { col_idx: usize },
}

impl WherePredicate {
    fn matches(&self, row: &[MdbCell]) -> bool {
        match self {
            Self::Equals { col_idx, expected } => match row.get(*col_idx) {
                Some(MdbCell::Long(v)) => v.to_string() == *expected,
                Some(MdbCell::Double(v)) => v.to_string() == *expected,
                Some(MdbCell::Bool(b)) => {
                    let b_str = if *b { "true" } else { "false" };
                    b_str.eq_ignore_ascii_case(expected)
                        || (*b && expected == "1")
                        || (!*b && expected == "0")
                }
                Some(MdbCell::String(s)) => s == expected,
                Some(MdbCell::Timestamp(ts)) => ts.to_java_string() == *expected,
                Some(MdbCell::Null | MdbCell::Bytes(_)) | None => false,
            },
            Self::IsNull { col_idx } => matches!(row.get(*col_idx), None | Some(MdbCell::Null)),
            Self::IsNotNull { col_idx } => !matches!(row.get(*col_idx), None | Some(MdbCell::Null)),
        }
    }
}

fn parse_where_predicate(
    where_clause: &str,
    columns: &[MdbColumnDesc],
) -> Result<WherePredicate, AddaxException> {
    let trimmed = where_clause.trim();
    let upper = trimmed.to_ascii_uppercase();
    if let Some(pos) = upper.find(" IS NOT NULL") {
        let col_name = unquote_ident(&trimmed[..pos]);
        let col_idx = find_col_idx(&col_name, columns)?;
        return Ok(WherePredicate::IsNotNull { col_idx });
    }
    if let Some(pos) = upper.find(" IS NULL") {
        let col_name = unquote_ident(&trimmed[..pos]);
        let col_idx = find_col_idx(&col_name, columns)?;
        return Ok(WherePredicate::IsNull { col_idx });
    }

    let Some((lhs, rhs)) = trimmed.split_once('=') else {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("Unsupported Access WHERE predicate: {where_clause}"),
        ));
    };
    let col_name = unquote_ident(lhs);
    let col_idx = find_col_idx(&col_name, columns)?;
    let raw_rhs = rhs.trim();
    let expected = if raw_rhs.starts_with('\'') && raw_rhs.ends_with('\'') && raw_rhs.len() >= 2 {
        raw_rhs[1..raw_rhs.len() - 1].replace("''", "'")
    } else {
        raw_rhs.to_owned()
    };
    Ok(WherePredicate::Equals { col_idx, expected })
}

fn find_col_idx(name: &str, columns: &[MdbColumnDesc]) -> Result<usize, AddaxException> {
    columns
        .iter()
        .position(|c| c.name.eq_ignore_ascii_case(name))
        .ok_or_else(|| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Column '{name}' in WHERE clause does not exist"),
            )
        })
}

fn infer_columns(configured_columns: &[String], rows: &[DefaultRecord]) -> Vec<MdbColumnDesc> {
    let is_wildcard = configured_columns.is_empty()
        || (configured_columns.len() == 1 && configured_columns[0].trim() == "*");
    let col_count = if !is_wildcard {
        configured_columns.len()
    } else {
        rows.first().map_or(0, DefaultRecord::column_number)
    };

    let mut out = Vec::with_capacity(col_count);
    for idx in 0..col_count {
        let name = if !is_wildcard {
            configured_columns
                .get(idx)
                .map_or_else(|| format!("col_{idx}"), |s| unquote_ident(s))
        } else {
            format!("col_{idx}")
        };
        let inferred = rows
            .iter()
            .find_map(|r| {
                r.get_column(idx)
                    .filter(|c| !c.is_null())
                    .map(|c| MdbColumnType::from_column_type(c.column_type()))
            })
            .unwrap_or(MdbColumnType::String);
        out.push(MdbColumnDesc {
            name,
            col_type: inferred,
        });
    }
    out
}

fn unquote_ident(raw: &str) -> String {
    let s = raw.trim();
    if s.starts_with('[') && s.ends_with(']') && s.len() >= 2 {
        s[1..s.len() - 1].replace("]]", "]")
    } else if s.starts_with('"') && s.ends_with('"') && s.len() >= 2 {
        s[1..s.len() - 1].replace("\"\"", "\"")
    } else if s.starts_with('`') && s.ends_with('`') && s.len() >= 2 {
        s[1..s.len() - 1].to_owned()
    } else {
        s.to_owned()
    }
}

fn encode_mdb_cell(
    buf: &mut Vec<u8>,
    cell: &MdbCell,
    col_type: MdbColumnType,
) -> Result<(), AddaxException> {
    match cell {
        MdbCell::Null => {
            buf.push(0);
            Ok(())
        }
        MdbCell::Long(v) => {
            buf.push(1);
            buf.extend_from_slice(&v.to_le_bytes());
            Ok(())
        }
        MdbCell::Double(v) => {
            buf.push(1);
            buf.extend_from_slice(&v.to_le_bytes());
            Ok(())
        }
        MdbCell::Bool(b) => {
            buf.push(1);
            buf.push(u8::from(*b));
            Ok(())
        }
        MdbCell::String(s) => {
            let bytes = s.as_bytes();
            let len = u32::try_from(bytes.len()).map_err(|_| {
                AddaxException::new(ErrorCode::RuntimeError, "String cell too large for .mdb")
            })?;
            buf.push(1);
            buf.extend_from_slice(&len.to_le_bytes());
            buf.extend_from_slice(bytes);
            Ok(())
        }
        MdbCell::Bytes(b) => {
            let len = u32::try_from(b.len()).map_err(|_| {
                AddaxException::new(ErrorCode::RuntimeError, "Bytes cell too large for .mdb")
            })?;
            buf.push(1);
            buf.extend_from_slice(&len.to_le_bytes());
            buf.extend_from_slice(b);
            Ok(())
        }
        MdbCell::Timestamp(ts) => {
            let _ = col_type;
            buf.push(1);
            buf.extend_from_slice(&ts.epoch_millis.to_le_bytes());
            buf.extend_from_slice(&ts.nanos.to_le_bytes());
            Ok(())
        }
    }
}

fn decode_mdb_cell(
    cur: &mut MdbCursor<'_>,
    col_type: MdbColumnType,
) -> Result<MdbCell, AddaxException> {
    let flag = cur.read_u8()?;
    if flag == 0 {
        return Ok(MdbCell::Null);
    }
    if flag != 1 {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            format!("Corrupt .mdb cell nullability flag {flag}"),
        ));
    }
    match col_type {
        MdbColumnType::Long => Ok(MdbCell::Long(cur.read_i64_le()?)),
        MdbColumnType::Double => Ok(MdbCell::Double(cur.read_f64_le()?)),
        MdbColumnType::Bool => Ok(MdbCell::Bool(cur.read_u8()? != 0)),
        MdbColumnType::String => {
            let len = cur.read_u32_le()? as usize;
            let raw = cur.read_bytes(len)?;
            let s = String::from_utf8(raw.to_vec()).map_err(|_| {
                AddaxException::new(ErrorCode::IoError, "Invalid UTF-8 string cell in .mdb")
            })?;
            Ok(MdbCell::String(s))
        }
        MdbColumnType::Bytes => {
            let len = cur.read_u32_le()? as usize;
            let raw = cur.read_bytes(len)?;
            Ok(MdbCell::Bytes(raw.to_vec()))
        }
        MdbColumnType::Timestamp => {
            let epoch_millis = cur.read_i64_le()?;
            let nanos = cur.read_u32_le()?;
            Ok(MdbCell::Timestamp(TimestampValue {
                epoch_millis,
                nanos,
            }))
        }
    }
}

/// Standard IEEE 802.3 CRC-32 checksum used to detect `.mdb` payload corruption.
fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

struct MdbCursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> MdbCursor<'a> {
    const fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    const fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn read_bytes(&mut self, n: usize) -> Result<&'a [u8], AddaxException> {
        let end = self.pos.checked_add(n).ok_or_else(|| {
            AddaxException::new(ErrorCode::IoError, "Corrupt .mdb offset overflow")
        })?;
        if end > self.buf.len() {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "Corrupt .mdb file: unexpected EOF reading {n} bytes (remaining {})",
                    self.remaining()
                ),
            ));
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8, AddaxException> {
        Ok(self.read_bytes(1)?[0])
    }

    fn read_u16_le(&mut self) -> Result<u16, AddaxException> {
        let b = self.read_bytes(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }

    fn read_u32_le(&mut self) -> Result<u32, AddaxException> {
        let b = self.read_bytes(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_i64_le(&mut self) -> Result<i64, AddaxException> {
        let b = self.read_bytes(8)?;
        Ok(i64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn read_f64_le(&mut self) -> Result<f64, AddaxException> {
        let b = self.read_bytes(8)?;
        Ok(f64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
}
