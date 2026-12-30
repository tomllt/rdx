//! Apache Iceberg v2 metadata files (`version-hint.text`, `v<N>.metadata.json`,
//! `snap-*.json`) and optional REST Catalog HTTP lookup.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_hdfs::parquet_codec::{ParquetColumnSchema, ParquetType};
use reqwest::blocking::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::config_err_to_addax;

/// Iceberg snapshot manifest entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcebergSnapshot {
    /// Monotonic snapshot ID.
    #[serde(rename = "snapshot-id")]
    pub snapshot_id: i64,
    /// Optional parent snapshot ID.
    #[serde(rename = "parent-snapshot-id")]
    pub parent_snapshot_id: Option<i64>,
    /// Commit timestamp in epoch millis.
    #[serde(rename = "timestamp-ms")]
    pub timestamp_ms: i64,
    /// Relative path to snapshot manifest JSON (e.g. `metadata/snap-1.json`).
    #[serde(rename = "manifest-list")]
    pub manifest_list: String,
    /// Operation (`append` / `overwrite`).
    pub operation: String,
    /// Data files added in this snapshot (relative to table root).
    #[serde(default)]
    pub added_files: Vec<String>,
}

/// Iceberg v2 table metadata document (`metadata/v<N>.metadata.json`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcebergTableMetadata {
    /// Format version (`2`).
    #[serde(rename = "format-version")]
    pub format_version: i32,
    /// Table UUID / identifier.
    #[serde(rename = "table-uuid")]
    pub table_uuid: String,
    /// Table root location.
    pub location: String,
    /// Current schema fields serialized as `{name, type, nullable}`.
    pub fields: Vec<Value>,
    /// Active snapshot ID (`-1` when empty).
    #[serde(rename = "current-snapshot-id")]
    pub current_snapshot_id: i64,
    /// History of committed snapshots.
    #[serde(default)]
    pub snapshots: Vec<IcebergSnapshot>,
}

/// Resolves the local filesystem table root for `hadoop` or `rest` catalog configs.
pub fn resolve_table_root(config: &Configuration) -> Result<PathBuf, AddaxException> {
    let catalog_type = config
        .get_string_or("catalogType", "hadoop")
        .map_err(config_err_to_addax)?
        .trim()
        .to_ascii_lowercase();
    let table_name = config
        .get_string("tableName")
        .map_err(config_err_to_addax)?
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AddaxException::missing_config("tableName"))?;

    if catalog_type == "rest" {
        let uri = config
            .get_string("uri")
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().trim_end_matches('/').to_owned())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AddaxException::missing_config("uri"))?;
        let (ns, tbl) = match table_name.rsplit_once('.') {
            Some((n, t)) => (n, t),
            None => ("default", table_name.as_str()),
        };
        let url = format!("{uri}/v1/namespaces/{ns}/tables/{tbl}");
        let client = Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| AddaxException::new(ErrorCode::PluginInitError, e.to_string()))?;
        let resp = client
            .get(&url)
            .send()
            .map_err(|e| AddaxException::new(ErrorCode::ConnectError, e.to_string()))?;
        let status = resp.status();
        let text = resp
            .text()
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
        if !status.is_success() {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Iceberg REST catalog HTTP {}: {text}", status.as_u16()),
            ));
        }
        let val: Value = serde_json::from_str(&text)
            .map_err(|e| AddaxException::new(ErrorCode::ExecuteFail, e.to_string()))?;
        let loc = val
            .get("metadata")
            .and_then(|m| m.get("location"))
            .or_else(|| val.get("location"))
            .and_then(Value::as_str)
            .ok_or_else(|| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    "Iceberg REST response missing table location",
                )
            })?;
        let stripped = loc.strip_prefix("file://").unwrap_or(loc);
        return Ok(PathBuf::from(stripped));
    }

    let warehouse = config
        .get_string("warehouse")
        .map_err(config_err_to_addax)?
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AddaxException::missing_config("warehouse"))?;
    let base = PathBuf::from(warehouse.strip_prefix("file://").unwrap_or(&warehouse));
    let mut path = base;
    for part in table_name.split('.').filter(|s| !s.is_empty()) {
        path = path.join(part);
    }
    Ok(path)
}

/// Reads current Iceberg metadata version and JSON document from `table_root/metadata/`.
pub fn load_latest_metadata(
    table_root: &Path,
) -> Result<(u64, IcebergTableMetadata), AddaxException> {
    let meta_dir = table_root.join("metadata");
    let hint_path = meta_dir.join("version-hint.text");
    if !hint_path.is_file() {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            format!(
                "Iceberg version-hint.text not found: {}",
                hint_path.display()
            ),
        ));
    }
    let ver_str = fs::read_to_string(&hint_path)
        .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
    let ver: u64 = ver_str.trim().parse().map_err(|_| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("corrupt Iceberg version-hint.text: '{ver_str}'"),
        )
    })?;
    let meta_path = meta_dir.join(format!("v{ver}.metadata.json"));
    let text = fs::read_to_string(&meta_path).map_err(|e| {
        AddaxException::new(
            ErrorCode::IoError,
            format!(
                "failed to read Iceberg metadata {}: {e}",
                meta_path.display()
            ),
        )
    })?;
    let meta: IcebergTableMetadata = serde_json::from_str(&text).map_err(|e| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("corrupt Iceberg metadata {}: {e}", meta_path.display()),
        )
    })?;
    Ok((ver, meta))
}

/// Resolves active data files for full, snapshot-pinned, or incremental scans.
pub fn resolve_data_files(
    table_root: &Path,
    meta: &IcebergTableMetadata,
    snapshot_id: Option<i64>,
    start_snapshot_id: Option<i64>,
    end_snapshot_id: Option<i64>,
) -> Result<Vec<String>, AddaxException> {
    if let Some(start) = start_snapshot_id {
        let end = end_snapshot_id.unwrap_or(meta.current_snapshot_id);
        let mut files = Vec::new();
        for snap in &meta.snapshots {
            if snap.snapshot_id > start && snap.snapshot_id <= end {
                files.extend(read_manifest_field(table_root, snap, "added_files")?);
            }
        }
        return Ok(files);
    }

    let target_id = snapshot_id.unwrap_or(meta.current_snapshot_id);
    let snap = meta
        .snapshots
        .iter()
        .find(|s| s.snapshot_id == target_id)
        .ok_or_else(|| {
            AddaxException::new(
                ErrorCode::IllegalValue,
                format!("Iceberg snapshot {target_id} not found"),
            )
        })?;
    read_manifest_field(table_root, snap, "data_files")
}

fn read_manifest_field(
    table_root: &Path,
    snap: &IcebergSnapshot,
    field: &str,
) -> Result<Vec<String>, AddaxException> {
    let manifest_path = table_root.join(&snap.manifest_list);
    if !manifest_path.is_file() {
        return Ok(snap.added_files.clone());
    }
    let text = fs::read_to_string(&manifest_path)
        .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
    let val: Value = serde_json::from_str(&text)
        .map_err(|e| AddaxException::new(ErrorCode::ExecuteFail, e.to_string()))?;
    let files = val
        .get(field)
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    Ok(files)
}

/// Converts Iceberg schema definitions to [`Value`] array.
#[must_use]
pub fn schema_to_json_fields(schema: &[ParquetColumnSchema]) -> Vec<Value> {
    schema
        .iter()
        .map(|c| {
            let t = match c.col_type {
                ParquetType::Boolean => "boolean",
                ParquetType::Int32 => "int",
                ParquetType::Int64 => "long",
                ParquetType::Double => "double",
                ParquetType::ByteArray => "binary",
                ParquetType::Utf8 => "string",
                ParquetType::TimestampMillis => "timestamp",
            };
            json!({
                "name": c.name,
                "type": t,
                "nullable": c.nullable
            })
        })
        .collect()
}

/// Writes `metadata/snap-<id>.json`, `metadata/v<ver>.metadata.json`, and updates `version-hint.text`.
pub fn write_metadata_commit(
    table_root: &Path,
    version: u64,
    meta: &IcebergTableMetadata,
    snapshot: &IcebergSnapshot,
    active_files: &[String],
) -> Result<(), AddaxException> {
    let meta_dir = table_root.join("metadata");
    fs::create_dir_all(&meta_dir)
        .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
    let manifest_path = table_root.join(&snapshot.manifest_list);
    let manifest_body = json!({
        "snapshot-id": snapshot.snapshot_id,
        "operation": snapshot.operation,
        "data_files": active_files,
        "added_files": snapshot.added_files
    })
    .to_string();
    fs::write(&manifest_path, manifest_body)
        .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;

    let meta_path = meta_dir.join(format!("v{version}.metadata.json"));
    let meta_body = serde_json::to_string_pretty(meta)
        .map_err(|e| AddaxException::new(ErrorCode::ExecuteFail, e.to_string()))?;
    fs::write(&meta_path, meta_body)
        .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;

    let hint_path = meta_dir.join("version-hint.text");
    fs::write(&hint_path, version.to_string())
        .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
    Ok(())
}
