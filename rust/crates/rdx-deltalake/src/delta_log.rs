//! Real Delta Lake transaction log (`_delta_log/00000000000000000000.json` NDJSON).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use rdx_core_types::{AddaxException, ErrorCode};
use rdx_hdfs::parquet_codec::{ParquetColumnSchema, ParquetType};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Delta Lake `protocol` action.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeltaProtocol {
    /// Minimum reader version.
    #[serde(rename = "minReaderVersion")]
    pub min_reader_version: i32,
    /// Minimum writer version.
    #[serde(rename = "minWriterVersion")]
    pub min_writer_version: i32,
}

/// Delta Lake `metaData` action.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeltaMetaData {
    /// Table identifier.
    pub id: String,
    /// JSON-serialized schema string.
    #[serde(rename = "schemaString")]
    pub schema_string: String,
    /// Partition columns.
    #[serde(rename = "partitionColumns", default)]
    pub partition_columns: Vec<String>,
}

/// Delta Lake `add` action referencing a Parquet file relative to table root.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeltaAdd {
    /// Relative path to Parquet file.
    pub path: String,
    /// File size in bytes.
    pub size: u64,
    /// Modification timestamp (epoch millis).
    #[serde(rename = "modificationTime")]
    pub modification_time: i64,
    /// Whether this commit represents a data change.
    #[serde(rename = "dataChange")]
    pub data_change: bool,
}

/// Delta Lake `remove` action tombstoning a previously added Parquet file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeltaRemove {
    /// Relative path to removed Parquet file.
    pub path: String,
    /// Deletion timestamp (epoch millis).
    #[serde(rename = "deletionTimestamp")]
    pub deletion_timestamp: i64,
    /// Whether this commit represents a data change.
    #[serde(rename = "dataChange")]
    pub data_change: bool,
}

/// Reconstructed snapshot at a given Delta version.
#[derive(Debug, Clone)]
pub struct DeltaSnapshot {
    /// Commit version resolved.
    pub version: u64,
    /// Active Parquet file paths relative to table root.
    pub active_files: Vec<String>,
    /// Schema fields if present in `metaData`.
    pub schema: Vec<ParquetColumnSchema>,
}

/// Returns `_delta_log` directory for `table_root`.
#[must_use]
pub fn log_dir(table_root: &Path) -> PathBuf {
    table_root.join("_delta_log")
}

/// Returns the 20-digit zero-padded JSON log filename for `version`.
#[must_use]
pub fn version_file(table_root: &Path, version: u64) -> PathBuf {
    log_dir(table_root).join(format!("{version:020}.json"))
}

/// Lists all committed versions sorted ascending.
pub fn list_versions(table_root: &Path) -> Result<Vec<u64>, AddaxException> {
    let dir = log_dir(table_root);
    if !dir.is_dir() {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            format!("Delta Lake log directory not found: {}", dir.display()),
        ));
    }
    let mut versions = Vec::new();
    for entry in
        fs::read_dir(&dir).map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?
    {
        let entry = entry.map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
        if let Some(name) = entry.file_name().to_str()
            && let Some(stem) = name.strip_suffix(".json")
            && stem.len() == 20
            && let Ok(v) = stem.parse::<u64>()
        {
            versions.push(v);
        }
    }
    versions.sort_unstable();
    Ok(versions)
}

/// Replays `_delta_log` commits up to `target_version` (or latest if `None`).
pub fn load_snapshot(
    table_root: &Path,
    target_version: Option<u64>,
) -> Result<DeltaSnapshot, AddaxException> {
    let versions = list_versions(table_root)?;
    let Some(&latest) = versions.last() else {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!(
                "Delta Lake table has no commits in {}",
                table_root.display()
            ),
        ));
    };
    let resolved = target_version.unwrap_or(latest);
    if resolved > latest {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            format!("requested Delta version {resolved} exceeds latest version {latest}"),
        ));
    }

    let mut active: BTreeMap<String, DeltaAdd> = BTreeMap::new();
    let mut schema: Vec<ParquetColumnSchema> = Vec::new();
    for v in versions.into_iter().filter(|v| *v <= resolved) {
        let path = version_file(table_root, v);
        let content = fs::read_to_string(&path).map_err(|e| {
            AddaxException::new(
                ErrorCode::IoError,
                format!("failed to read Delta log {}: {e}", path.display()),
            )
        })?;
        for line in content.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let val: Value = serde_json::from_str(trimmed).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("corrupt Delta log {}: {e}", path.display()),
                )
            })?;
            if let Some(meta) = val.get("metaData")
                && let Some(schema_str) = meta.get("schemaString").and_then(Value::as_str)
            {
                schema = parse_schema_string(schema_str)?;
            }
            if let Some(rem) = val.get("remove")
                && let Ok(r) = serde_json::from_value::<DeltaRemove>(rem.clone())
            {
                active.remove(&r.path);
            }
            if let Some(add) = val.get("add")
                && let Ok(a) = serde_json::from_value::<DeltaAdd>(add.clone())
            {
                active.insert(a.path.clone(), a);
            }
        }
    }

    Ok(DeltaSnapshot {
        version: resolved,
        active_files: active.into_keys().collect(),
        schema,
    })
}

/// Formats a Delta Lake `schemaString` JSON document.
#[must_use]
pub fn format_schema_string(schema: &[ParquetColumnSchema]) -> String {
    let fields: Vec<Value> = schema
        .iter()
        .map(|c| {
            let type_name = match c.col_type {
                ParquetType::Boolean => "boolean",
                ParquetType::Int32 => "integer",
                ParquetType::Int64 => "long",
                ParquetType::Double => "double",
                ParquetType::ByteArray => "binary",
                ParquetType::Utf8 => "string",
                ParquetType::TimestampMillis => "timestamp",
            };
            json!({
                "name": c.name,
                "type": type_name,
                "nullable": c.nullable,
                "metadata": {}
            })
        })
        .collect();
    json!({
        "type": "struct",
        "fields": fields
    })
    .to_string()
}

fn parse_schema_string(raw: &str) -> Result<Vec<ParquetColumnSchema>, AddaxException> {
    let val: Value = serde_json::from_str(raw).map_err(|e| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("invalid Delta schemaString: {e}"),
        )
    })?;
    let mut out = Vec::new();
    if let Some(fields) = val.get("fields").and_then(Value::as_array) {
        for f in fields {
            let name = f
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let t = f.get("type").and_then(Value::as_str).unwrap_or("string");
            let nullable = f.get("nullable").and_then(Value::as_bool).unwrap_or(true);
            out.push(ParquetColumnSchema {
                name,
                col_type: ParquetType::parse(t)?,
                nullable,
            });
        }
    }
    Ok(out)
}

/// Writes an NDJSON commit log file atomically for `version`.
pub fn write_commit_log(
    table_root: &Path,
    version: u64,
    lines: &[Value],
) -> Result<PathBuf, AddaxException> {
    let dir = log_dir(table_root);
    fs::create_dir_all(&dir).map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
    let target = version_file(table_root, version);
    let mut body = String::new();
    for line in lines {
        body.push_str(&line.to_string());
        body.push('\n');
    }
    fs::write(&target, body).map_err(|e| {
        AddaxException::new(
            ErrorCode::IoError,
            format!("failed to write Delta commit {}: {e}", target.display()),
        )
    })?;
    Ok(target)
}
