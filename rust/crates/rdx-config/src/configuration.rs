//! Hierarchical JSON/YAML configuration tree mirroring
//! `com.wgzhao.addax.core.util.Configuration`.

use std::collections::HashMap;
use std::fmt;
use std::fs;
use std::path::Path;

use indexmap::IndexSet;
use serde_json::{Map, Value};

use crate::error::{ConfigError, ErrorCode, Result};
use crate::json_format::{normalize_fastjson, serialize_beautify, serialize_compact};
use crate::str_util::StrUtil;

/// Hierarchical configuration tree supporting dot and bracket path addressing
/// (e.g., `job.content.reader.parameter.column[0].value`), `${var}` interpolation,
/// key-order-preserving `beautify()` formatting, and leaf-level `merge()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Configuration {
    root: Value,
}

impl Default for Configuration {
    fn default() -> Self {
        Self::new_default()
    }
}

impl fmt::Display for Configuration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_json())
    }
}

impl Configuration {
    /// Creates an empty JSON object configuration `{}`.
    #[must_use]
    pub fn new_default() -> Self {
        Self {
            root: Value::Object(Map::new()),
        }
    }

    /// Wraps an existing [`serde_json::Value`] directly without re-running variable substitution.
    #[must_use]
    pub fn from_value(root: Value) -> Self {
        Self { root }
    }

    /// Parses a JSON string (accepting `fastjson2` line comments, single quotes, and trailing
    /// commas) after substituting `${var}` placeholders from process environment variables.
    pub fn from_json(json: &str) -> Result<Self> {
        let substituted = StrUtil::replace_variable(json);
        Self::parse_json_raw(&substituted)
    }

    /// Parses a JSON string after substituting `${var}` placeholders with `props` taking
    /// precedence over process environment variables.
    pub fn from_json_with_props(json: &str, props: &HashMap<String, String>) -> Result<Self> {
        let substituted = StrUtil::replace_variable_with_props(json, props);
        Self::parse_json_raw(&substituted)
    }

    /// Parses a JSON string without running variable substitution.
    pub fn from_json_unsubstituted(json: &str) -> Result<Self> {
        Self::parse_json_raw(json)
    }

    fn parse_json_raw(json: &str) -> Result<Self> {
        if json.trim().is_empty() {
            return Err(ConfigError::config("The configure file is empty."));
        }
        let normalized = normalize_fastjson(json);
        let root: Value = serde_json::from_str(&normalized).map_err(|e| {
            ConfigError::config(format!(
                "The configuration is incorrect. The configuration you provided is not in valid JSON format: {e}."
            ))
        })?;
        Ok(Self { root })
    }

    /// Parses a YAML string (top-level map or list) and applies `${var}` substitution from
    /// process environment variables.
    pub fn from_yaml(yaml: &str) -> Result<Self> {
        let empty_props = HashMap::new();
        Self::from_yaml_with_props(yaml, &empty_props)
    }

    /// Parses a YAML string (top-level map or list) and applies `${var}` substitution with
    /// `props` taking precedence over process environment variables.
    pub fn from_yaml_with_props(yaml: &str, props: &HashMap<String, String>) -> Result<Self> {
        if yaml.trim().is_empty() {
            return Err(ConfigError::config("The configure file is empty."));
        }
        let parsed: Value = serde_yaml_ng::from_str(yaml).map_err(|e| {
            ConfigError::config(format!(
                "The configuration is incorrect. The configuration you provided is not in valid YAML format: {e}."
            ))
        })?;
        match parsed {
            Value::Null => Err(ConfigError::config("The configure file is empty.")),
            Value::Object(_) | Value::Array(_) => {
                let json = serialize_compact(&parsed);
                Self::from_json_with_props(&json, props)
            }
            _ => Err(ConfigError::config(
                "The configuration is incorrect. The configuration you provided is not in valid YAML format: top-level node must be a map or list.",
            )),
        }
    }

    /// Reads and parses a JSON or YAML file (dispatched by `.yaml` / `.yml` extension,
    /// case-insensitively) using process environment variables for `${var}` substitution.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let empty_props = HashMap::new();
        Self::from_file_with_props(path, &empty_props)
    }

    /// Reads and parses a JSON or YAML file with `props` taking precedence over process
    /// environment variables for `${var}` substitution.
    pub fn from_file_with_props(
        path: impl AsRef<Path>,
        props: &HashMap<String, String>,
    ) -> Result<Self> {
        let path_ref = path.as_ref();
        let content = fs::read_to_string(path_ref).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                ConfigError::config(format!("No such file: {}", path_ref.display()))
            } else {
                ConfigError::config(format!(
                    "Failed to read the configuration [{}], reason: {e}.",
                    path_ref.display()
                ))
            }
        })?;

        if is_yaml_path(path_ref) {
            Self::from_yaml_with_props(&content, props)
        } else {
            Self::from_json_with_props(&content, props)
        }
    }

    /// Returns a reference to the underlying [`serde_json::Value`] tree.
    #[must_use]
    pub const fn as_value(&self) -> &Value {
        &self.root
    }

    /// Consumes this [`Configuration`] and returns the underlying [`serde_json::Value`].
    #[must_use]
    pub fn into_value(self) -> Value {
        self.root
    }

    /// Returns the value at `path`, or `Ok(None)` if the key is absent, `null`, or the list
    /// index is out of range.
    ///
    /// Returns `Err(ConfigError(CONFIG_ERROR))` for malformed paths or intermediate type
    /// mismatches (e.g., indexing into a map or key lookup on a scalar).
    pub fn get(&self, path: &str) -> Result<Option<&Value>> {
        check_path(path)?;
        if path.trim().is_empty() {
            return Ok(Some(&self.root));
        }

        let mut target = &self.root;
        for segment in split_to_segments(path) {
            if is_path_map(&segment) {
                let Value::Object(map) = target else {
                    return Err(ConfigError::config(format!(
                        "Invalid configuration path [{path}], reason: The item [{segment}] requires a Map object in json format, but the actual type is [{}].",
                        value_type_name(target)
                    )));
                };
                match map.get(&segment) {
                    None | Some(Value::Null) => return Ok(None),
                    Some(v) => target = v,
                }
            } else {
                let Value::Array(list) = target else {
                    return Err(ConfigError::config(format!(
                        "Invalid configuration path [{path}], reason: The item [{segment}] requires a Map object in json format, but the actual type is [{}].",
                        value_type_name(target)
                    )));
                };
                let idx = parse_list_index(&segment).map_err(|raw| {
                    ConfigError::config(format!(
                        "Invalid configuration path [{path}], reason: The list subscript must be a numeric type, but the actual type is [{raw}]."
                    ))
                })?;
                match list.get(idx) {
                    None | Some(Value::Null) => return Ok(None),
                    Some(v) => target = v,
                }
            }
        }

        Ok(Some(target))
    }

    /// Returns a cloned sub-configuration at `path`, or `Ok(None)` if missing.
    pub fn get_configuration(&self, path: &str) -> Result<Option<Self>> {
        let Some(value) = self.get(path)? else {
            return Ok(None);
        };
        Self::from_json(&serialize_compact(value)).map(Some)
    }

    /// Returns a sub-configuration list from an array at `path`, or an empty `Vec` if missing.
    pub fn get_list_configuration(&self, path: &str) -> Result<Vec<Self>> {
        let Some(list) = self.get_list(path)? else {
            return Ok(Vec::new());
        };
        let mut result = Vec::with_capacity(list.len());
        for item in list {
            result.push(Self::from_json(&serialize_compact(item))?);
        }
        Ok(result)
    }

    /// Returns the string representation of the value at `path`, or `Ok(None)` if missing.
    pub fn get_string(&self, path: &str) -> Result<Option<String>> {
        let Some(value) = self.get(path)? else {
            return Ok(None);
        };
        Ok(Some(value_to_string(value)))
    }

    /// Returns the string value at `path`, or `default_value` if missing (empty string `""`
    /// is returned as-is, matching Java `getString(path, defaultValue)`).
    pub fn get_string_or(&self, path: &str, default_value: &str) -> Result<String> {
        Ok(self
            .get_string(path)?
            .unwrap_or_else(|| default_value.to_string()))
    }

    /// Returns the first character of the string value at `path`.
    pub fn get_char(&self, path: &str) -> Result<Option<char>> {
        let Some(result) = self.get_string(path)? else {
            return Ok(None);
        };
        match result.chars().next() {
            Some(ch) => Ok(Some(ch)),
            None => Err(ConfigError::config(format!(
                "Illegal configuration, cannot be converted to string for [{path}], reason: The String must not be empty."
            ))),
        }
    }

    /// Returns the first character of the string value at `path`, or `default_value` if missing.
    pub fn get_char_or(&self, path: &str, default_value: char) -> Result<char> {
        Ok(self.get_char(path)?.unwrap_or(default_value))
    }

    /// Returns a boolean at `path` (`true`/`yes` -> `true`, `false`/`no` -> `false`,
    /// case-insensitive).
    pub fn get_bool(&self, path: &str) -> Result<Option<bool>> {
        let Some(result) = self.get_string(path)? else {
            return Ok(None);
        };
        if result.eq_ignore_ascii_case("true") || result.eq_ignore_ascii_case("yes") {
            Ok(Some(true))
        } else if result.eq_ignore_ascii_case("false") || result.eq_ignore_ascii_case("no") {
            Ok(Some(false))
        } else {
            Err(ConfigError::config(format!(
                "Illegal configuration, the value [{path}] of [{result}] cannot be converted to bool type."
            )))
        }
    }

    /// Returns a boolean at `path`, or `default_value` if missing.
    pub fn get_bool_or(&self, path: &str, default_value: bool) -> Result<bool> {
        Ok(self.get_bool(path)?.unwrap_or(default_value))
    }

    /// Returns a 32-bit integer at `path`. Rejects blank strings with `CONFIG_ERROR`,
    /// matching Java `Configuration.getInt`.
    pub fn get_int(&self, path: &str) -> Result<Option<i32>> {
        let Some(result) = self.get_string(path)? else {
            return Ok(None);
        };
        result.parse::<i32>().map(Some).map_err(|e| {
            ConfigError::config(format!(
                "Illegal configuration, the value [{path}] of [{e}] is expected integer type."
            ))
        })
    }

    /// Returns a 32-bit integer at `path`, or `default_value` if missing.
    pub fn get_int_or(&self, path: &str, default_value: i32) -> Result<i32> {
        Ok(self.get_int(path)?.unwrap_or(default_value))
    }

    /// Returns a 64-bit integer at `path`. Blank strings return `Ok(None)`, matching
    /// Java `Configuration.getLong`.
    pub fn get_long(&self, path: &str) -> Result<Option<i64>> {
        let Some(result) = self.get_string(path)? else {
            return Ok(None);
        };
        if result.trim().is_empty() {
            return Ok(None);
        }
        result.parse::<i64>().map(Some).map_err(|e| {
            ConfigError::config(format!(
                "Illegal configuration, the value [{path}] of [{e}] is expected integer/long type."
            ))
        })
    }

    /// Returns a 64-bit integer at `path`, or `default_value` if missing or blank.
    pub fn get_long_or(&self, path: &str, default_value: i64) -> Result<i64> {
        Ok(self.get_long(path)?.unwrap_or(default_value))
    }

    /// Returns an `f64` at `path`. Blank strings return `Ok(None)`, matching Java
    /// `Configuration.getDouble`.
    pub fn get_double(&self, path: &str) -> Result<Option<f64>> {
        let Some(result) = self.get_string(path)? else {
            return Ok(None);
        };
        if result.trim().is_empty() {
            return Ok(None);
        }
        result.parse::<f64>().map(Some).map_err(|e| {
            ConfigError::config(format!(
                "Illegal configuration, the value [{path}] of [{e}] is expected float type."
            ))
        })
    }

    /// Returns an `f64` at `path`, or `default_value` if missing or blank.
    pub fn get_double_or(&self, path: &str, default_value: f64) -> Result<f64> {
        Ok(self.get_double(path)?.unwrap_or(default_value))
    }

    /// Returns a reference to the JSON array at `path`, or `Ok(None)` if missing.
    pub fn get_list(&self, path: &str) -> Result<Option<&Vec<Value>>> {
        let Some(val) = self.get(path)? else {
            return Ok(None);
        };
        match val {
            Value::Array(arr) => Ok(Some(arr)),
            other => Err(ConfigError::config(format!(
                "Illegal configuration, the value of [{path}] is expected list type, but actual type is [{}].",
                value_type_name(other)
            ))),
        }
    }

    /// Returns a list of strings at `path`, or an empty `Vec` if missing.
    pub fn get_string_list(&self, path: &str) -> Result<Vec<String>> {
        let Some(arr) = self.get_list(path)? else {
            return Ok(Vec::new());
        };
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            match item {
                Value::String(s) => out.push(s.clone()),
                other => {
                    return Err(ConfigError::config(format!(
                        "Illegal configuration, element of [{path}] is expected string type, but actual type is [{}].",
                        value_type_name(other)
                    )));
                }
            }
        }
        Ok(out)
    }

    /// Returns a reference to the JSON object at `path`, or `Ok(None)` if missing.
    pub fn get_map(&self, path: &str) -> Result<Option<&Map<String, Value>>> {
        let Some(val) = self.get(path)? else {
            return Ok(None);
        };
        match val {
            Value::Object(map) => Ok(Some(map)),
            other => Err(ConfigError::config(format!(
                "Illegal configuration, the value of [{path}] is expected map type, but actual type is [{}].",
                value_type_name(other)
            ))),
        }
    }

    /// Returns the required non-blank string at `key`, or `Err(RequiredValue)`.
    pub fn get_necessary_value(&self, key: &str) -> Result<String> {
        let value = self.get_string(key)?;
        match value {
            Some(v) if !v.trim().is_empty() => Ok(v),
            _ => Err(ConfigError::required_value(format!(
                "The required item {key} is not found"
            ))),
        }
    }

    /// Returns the required non-blank string at `key`, or `Err(error_code)` with single-quoted key.
    pub fn get_necessary_value_with_code(
        &self,
        key: &str,
        error_code: ErrorCode,
    ) -> Result<String> {
        let value = self.get_string(key)?;
        match value {
            Some(v) if !v.trim().is_empty() => Ok(v),
            _ => Err(ConfigError::new(
                error_code,
                format!("The required item '{key}' is not found"),
            )),
        }
    }

    /// Verifies that every key in `keys` is present and non-blank.
    pub fn get_necessary_values(&self, keys: &[&str]) -> Result<()> {
        for key in keys {
            let _ = self.get_necessary_value(key)?;
        }
        Ok(())
    }

    /// Returns the string at `key`, or `default_value` if missing or blank.
    pub fn get_unnecessary_value(&self, key: &str, default_value: &str) -> Result<String> {
        match self.get_string(key)? {
            Some(v) if !v.trim().is_empty() => Ok(v),
            _ => Ok(default_value.to_string()),
        }
    }

    /// Inserts `value` at `path` (creating intermediate objects/arrays as needed) and returns
    /// the previous value, if any.
    pub fn set(&mut self, path: &str, value: Value) -> Result<Option<Value>> {
        check_path(path)?;
        let previous = self.get(path)?.cloned();

        let segments = split_to_segments(path);
        if segments.is_empty() {
            if !is_suit_for_root(&value) {
                return Err(ConfigError::runtime(format!(
                    "Illegal value, cannot set value [{value}] for key [{path}]"
                )));
            }
            self.root = value;
            return Ok(previous);
        }

        let current = std::mem::replace(&mut self.root, Value::Null);
        match set_object_recursive(current, &segments, 0, value) {
            Ok(new_root) if is_suit_for_root(&new_root) => {
                self.root = new_root;
                Ok(previous)
            }
            Ok(other) => {
                self.root = Value::Object(Map::new());
                Err(ConfigError::runtime(format!(
                    "Illegal value, cannot set value [{other}] for key [{path}]"
                )))
            }
            Err(err) => {
                self.root = Value::Object(Map::new());
                Err(err)
            }
        }
    }

    /// Inserts another [`Configuration`]'s underlying value at `path`.
    pub fn set_configuration(&mut self, path: &str, config: &Self) -> Result<Option<Value>> {
        self.set(path, config.root.clone())
    }

    /// Sets `path` to `null` (matching Java `Configuration.remove` tombstone semantics) and
    /// returns the previous value. Errors with `RUNTIME_ERROR` if `path` does not exist.
    pub fn remove(&mut self, path: &str) -> Result<Value> {
        let Some(existing) = self.get(path)?.cloned() else {
            return Err(ConfigError::runtime(format!(
                "Illegal configuration, the key '{path}' does not exists."
            )));
        };
        let _ = self.set(path, Value::Null)?;
        Ok(existing)
    }

    /// Returns all flattened leaf paths in deterministic insertion order.
    ///
    /// Empty objects `{}` and empty arrays `[]` yield no leaf keys, matching Java `getKeys()`.
    #[must_use]
    pub fn get_keys(&self) -> IndexSet<String> {
        let mut collect = IndexSet::new();
        get_keys_recursive(&self.root, "", &mut collect);
        collect
    }

    /// Merges leaf keys from `another` into `self`.
    ///
    /// - When `update_when_conflict` is `true`, every leaf in `another` overwrites `self`.
    /// - When `update_when_conflict` is `false`, only keys missing (or `null`) in `self` are set.
    pub fn merge(&mut self, another: &Self, update_when_conflict: bool) -> Result<()> {
        for key in another.get_keys() {
            let another_val = another.get(&key)?.cloned().unwrap_or(Value::Null);
            if update_when_conflict {
                let _ = self.set(&key, another_val)?;
                continue;
            }
            if self.get(&key)?.is_some() {
                continue;
            }
            let _ = self.set(&key, another_val)?;
        }
        Ok(())
    }

    /// Serializes to compact JSON (omitting `null` object entries), matching `Configuration.toJSON()`.
    #[must_use]
    pub fn to_json(&self) -> String {
        serialize_compact(&self.root)
    }

    /// Serializes to Addax's exact tab-indented JSON format (`\t` indent, `"key":value` with
    /// no space after `:`, key order preserved), matching `Configuration.beautify()`.
    #[must_use]
    pub fn beautify(&self) -> String {
        serialize_beautify(&self.root)
    }
}

pub(crate) fn is_yaml_path(path: &Path) -> bool {
    let s = path.to_string_lossy();
    let lower = s.to_ascii_lowercase();
    lower.ends_with(".yaml") || lower.ends_with(".yml")
}

fn check_path(path: &str) -> Result<()> {
    for segment in path.split('.').filter(|s| !s.is_empty()) {
        if segment.trim().is_empty() {
            return Err(ConfigError::config(format!(
                "The item '{path}' is invalid, Blank characters should not  appear here."
            )));
        }
    }
    Ok(())
}

fn split_to_segments(path: &str) -> Vec<String> {
    let normalized = path.replace('[', ".[");
    normalized
        .split('.')
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

fn is_path_list(segment: &str) -> bool {
    segment.contains('[') && segment.contains(']')
}

fn is_path_map(segment: &str) -> bool {
    !segment.trim().is_empty() && !is_path_list(segment)
}

fn parse_list_index(segment: &str) -> std::result::Result<usize, String> {
    let raw = segment.replace(['[', ']'], "");
    if raw.is_empty() || !raw.chars().all(|c| c.is_ascii_digit()) {
        return Err(raw);
    }
    raw.parse::<usize>().map_err(|_| raw)
}

fn is_suit_for_root(value: &Value) -> bool {
    matches!(value, Value::Object(_) | Value::Array(_))
}

fn value_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "Null",
        Value::Bool(_) => "Boolean",
        Value::Number(_) => "Number",
        Value::String(_) => "String",
        Value::Array(_) => "List",
        Value::Object(_) => "Map",
    }
}

fn value_to_string(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        Value::Array(_) | Value::Object(_) => serialize_compact(value),
    }
}

fn get_keys_recursive(current: &Value, path: &str, collect: &mut IndexSet<String>) {
    match current {
        Value::Object(map) => {
            for (key, val) in map {
                let trimmed = key.trim();
                let next_path = if path.trim().is_empty() {
                    trimmed.to_string()
                } else {
                    format!("{path}.{trimmed}")
                };
                get_keys_recursive(val, &next_path, collect);
            }
        }
        Value::Array(list) => {
            for (i, item) in list.iter().enumerate() {
                let next_path = format!("{path}[{i}]");
                get_keys_recursive(item, &next_path, collect);
            }
        }
        _ => {
            collect.insert(path.to_string());
        }
    }
}

fn build_object(segments: &[String], value: Value) -> Result<Value> {
    if segments.len() == 1 && segments[0].trim().is_empty() {
        return Ok(value);
    }
    let mut child = value;
    for raw_seg in segments.iter().rev() {
        let seg = raw_seg.trim();
        if is_path_map(seg) {
            let mut map = Map::new();
            map.insert(seg.to_string(), child);
            child = Value::Object(map);
        } else if is_path_list(seg) {
            let idx = parse_list_index(seg).map_err(|raw| {
                ConfigError::runtime(format!(
                    "the value [{}] of [{raw}] is illegal.",
                    segments.join(".")
                ))
            })?;
            let mut list = vec![Value::Null; idx + 1];
            list[idx] = child;
            child = Value::Array(list);
        } else {
            return Err(ConfigError::runtime(format!(
                "the value [{}] of [{seg}] is illegal.",
                segments.join(".")
            )));
        }
    }
    Ok(child)
}

fn set_object_recursive(
    current: Value,
    segments: &[String],
    index: usize,
    value: Value,
) -> Result<Value> {
    if index == segments.len() {
        return Ok(value);
    }

    let seg = segments[index].trim();
    if is_path_map(seg) {
        if let Value::Object(mut map) = current {
            if let Some(slot) = map.get_mut(seg) {
                let existing = std::mem::replace(slot, Value::Null);
                *slot = set_object_recursive(existing, segments, index + 1, value)?;
            } else {
                let built = build_object(&segments[index + 1..], value)?;
                map.insert(seg.to_string(), built);
            }
            return Ok(Value::Object(map));
        }
        let mut map = Map::new();
        map.insert(
            seg.to_string(),
            build_object(&segments[index + 1..], value)?,
        );
        return Ok(Value::Object(map));
    }

    if is_path_list(seg) {
        let idx = parse_list_index(seg).map_err(|raw| {
            ConfigError::config(format!(
                "The list subscript must be a numeric type, but the actual type is [{raw}]."
            ))
        })?;
        if let Value::Array(mut list) = current {
            if list.len() <= idx {
                list.resize(idx + 1, Value::Null);
            }
            if list[idx].is_null() {
                list[idx] = build_object(&segments[index + 1..], value)?;
            } else {
                let existing = std::mem::replace(&mut list[idx], Value::Null);
                list[idx] = set_object_recursive(existing, segments, index + 1, value)?;
            }
            return Ok(Value::Array(list));
        }
        let mut list = vec![Value::Null; idx + 1];
        list[idx] = build_object(&segments[index + 1..], value)?;
        return Ok(Value::Array(list));
    }

    Err(ConfigError::runtime("System internal error."))
}
