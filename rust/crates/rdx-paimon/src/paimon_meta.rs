//! Apache Paimon on-disk metadata layout (`schema/`, `snapshot/`, `tag/`, `manifest/`).

use std::fs;
use std::path::{Path, PathBuf};

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_hdfs::parquet_codec::{ParquetColumnSchema, ParquetType};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::config_err_to_addax;

/// Paimon snapshot metadata JSON (`snapshot/snapshot-<id>`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaimonSnapshot {
    /// Format version (`3`).
    pub version: i32,
    /// Snapshot ID starting at `1`.
    pub id: i64,
    /// Schema ID (`0`).
    #[serde(rename = "schemaId")]
    pub schema_id: i64,
    /// Manifest list filename inside `manifest/`.
    #[serde(rename = "baseManifestList")]
    pub base_manifest_list: String,
    /// Commit kind (`APPEND` / `OVERWRITE`).
    #[serde(rename = "commitKind")]
    pub commit_kind: String,
    /// Commit time millis.
    #[serde(rename = "timeMillis")]
    pub time_millis: i64,
}

/// Resolves `<warehouse>/<db>.db/<table>` from `paimonConfig.warehouse` (or `warehouse`), `dbName`, and `tableName`.
pub fn resolve_paimon_table_root(config: &Configuration) -> Result<PathBuf, AddaxException> {
    let warehouse = config
        .get_string("paimonConfig.warehouse")
        .map_err(config_err_to_addax)?
        .or_else(|| config.get_string("warehouse").ok().flatten())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AddaxException::missing_config("paimonConfig.warehouse"))?;
    let db = config
        .get_string("dbName")
        .map_err(config_err_to_addax)?
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "default".to_owned());
    let table = config
        .get_string("tableName")
        .map_err(config_err_to_addax)?
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AddaxException::missing_config("tableName"))?;
    let clean_wh = warehouse.strip_prefix("file://").unwrap_or(&warehouse);
    let db_dir = if db.ends_with(".db") {
        db
    } else {
        format!("{db}.db")
    };
    Ok(PathBuf::from(clean_wh).join(db_dir).join(table))
}

/// Reads the latest snapshot ID from `snapshot/LATEST`.
pub fn read_latest_snapshot_id(table_root: &Path) -> Result<i64, AddaxException> {
    let latest = table_root.join("snapshot").join("LATEST");
    if !latest.is_file() {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            format!("Paimon snapshot/LATEST not found: {}", latest.display()),
        ));
    }
    let text = fs::read_to_string(&latest)
        .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
    text.trim().parse::<i64>().map_err(|_| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("corrupt Paimon snapshot/LATEST: '{text}'"),
        )
    })
}

/// Loads a Paimon snapshot by ID or `tagName` or `LATEST`.
pub fn load_snapshot(
    table_root: &Path,
    snapshot_id: Option<i64>,
    tag_name: Option<&str>,
) -> Result<PaimonSnapshot, AddaxException> {
    let snap_path = if let Some(tag) = tag_name.map(str::trim).filter(|s| !s.is_empty()) {
        table_root.join("tag").join(format!("tag-{tag}"))
    } else {
        let id = match snapshot_id {
            Some(v) => v,
            None => read_latest_snapshot_id(table_root)?,
        };
        table_root.join("snapshot").join(format!("snapshot-{id}"))
    };
    if !snap_path.is_file() {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            format!("Paimon snapshot file not found: {}", snap_path.display()),
        ));
    }
    let text = fs::read_to_string(&snap_path)
        .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
    serde_json::from_str(&text).map_err(|e| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("corrupt Paimon snapshot {}: {e}", snap_path.display()),
        )
    })
}

/// Reads the list of active Parquet files referenced by `snap`.
pub fn read_snapshot_files(
    table_root: &Path,
    snap: &PaimonSnapshot,
) -> Result<Vec<String>, AddaxException> {
    let ml_path = table_root.join("manifest").join(&snap.base_manifest_list);
    let text = fs::read_to_string(&ml_path).map_err(|e| {
        AddaxException::new(
            ErrorCode::IoError,
            format!(
                "failed to read Paimon manifest list {}: {e}",
                ml_path.display()
            ),
        )
    })?;
    let manifest_names: Vec<String> = serde_json::from_str(&text).map_err(|e| {
        AddaxException::new(ErrorCode::ExecuteFail, format!("bad manifest list: {e}"))
    })?;
    let mut files = Vec::new();
    for name in manifest_names {
        let m_path = table_root.join("manifest").join(name);
        let m_text = fs::read_to_string(&m_path)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
        let val: Value = serde_json::from_str(&m_text)
            .map_err(|e| AddaxException::new(ErrorCode::ExecuteFail, e.to_string()))?;
        if let Some(arr) = val.get("files").and_then(Value::as_array) {
            for f in arr {
                if let Some(s) = f.as_str() {
                    files.push(s.to_owned());
                }
            }
        }
    }
    Ok(files)
}

/// Writes `schema/schema-0` if it does not yet exist.
pub fn ensure_schema_file(
    table_root: &Path,
    schema: &[ParquetColumnSchema],
) -> Result<(), AddaxException> {
    let schema_dir = table_root.join("schema");
    fs::create_dir_all(&schema_dir)
        .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
    let schema_path = schema_dir.join("schema-0");
    if schema_path.is_file() {
        return Ok(());
    }
    let fields: Vec<Value> = schema
        .iter()
        .enumerate()
        .map(|(id, c)| {
            let t = match c.col_type {
                ParquetType::Boolean => "BOOLEAN",
                ParquetType::Int32 => "INT",
                ParquetType::Int64 => "BIGINT",
                ParquetType::Double => "DOUBLE",
                ParquetType::ByteArray => "BYTES",
                ParquetType::Utf8 => "STRING",
                ParquetType::TimestampMillis => "TIMESTAMP",
            };
            json!({
                "id": id,
                "name": c.name,
                "type": t
            })
        })
        .collect();
    let doc = json!({
        "id": 0,
        "fields": fields,
        "highestFieldId": fields.len().saturating_sub(1),
        "partitionKeys": [],
        "primaryKeys": [],
        "options": {}
    })
    .to_string();
    fs::write(&schema_path, doc).map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))
}

/// Commits a Paimon manifest, manifest-list, snapshot JSON, and updates `snapshot/LATEST`.
pub fn write_snapshot_commit(
    table_root: &Path,
    snap: &PaimonSnapshot,
    active_files: &[String],
) -> Result<(), AddaxException> {
    let manifest_dir = table_root.join("manifest");
    let snapshot_dir = table_root.join("snapshot");
    fs::create_dir_all(&manifest_dir)
        .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
    fs::create_dir_all(&snapshot_dir)
        .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;

    let manifest_name = format!("manifest-{}", snap.id);
    let manifest_body = json!({ "files": active_files }).to_string();
    fs::write(manifest_dir.join(&manifest_name), manifest_body)
        .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;

    let list_body = json!([manifest_name]).to_string();
    fs::write(manifest_dir.join(&snap.base_manifest_list), list_body)
        .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;

    let snap_body = serde_json::to_string_pretty(snap)
        .map_err(|e| AddaxException::new(ErrorCode::ExecuteFail, e.to_string()))?;
    fs::write(
        snapshot_dir.join(format!("snapshot-{}", snap.id)),
        snap_body,
    )
    .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;

    fs::write(snapshot_dir.join("LATEST"), snap.id.to_string())
        .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
    Ok(())
}
