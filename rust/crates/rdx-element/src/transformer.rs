//! Built-in Addax row transformers, registry, dual named/positional parameter parser,
//! and execution pipeline mirroring `com.wgzhao.addax.core.transport.transformer.*` and
//! `TransformerUtil.java` / `TransformerExchanger.java`.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::column::Column;
use crate::error::{AddaxError, ErrorCode, Result};
use crate::math_util;
use crate::record::DefaultRecord;

/// Context map passed to `ComplexTransformer` (`parameter.context`).
pub type TransformerContext = BTreeMap<String, Value>;

/// Row-level transformer trait mirroring `ComplexTransformer` / `Transformer`.
///
/// Returning `Ok(Some(record))` passes the (possibly mutated) record downstream;
/// returning `Ok(None)` filters/drops the record;
/// returning `Err(err)` marks the record as dirty in `TransformerPipeline`.
pub trait Transformer: Send + Sync {
    /// Canonical transformer name (e.g., `"dx_substr"`).
    fn name(&self) -> &str;

    /// Evaluates the transformer on `record` with optional `context`.
    fn evaluate(
        &self,
        record: DefaultRecord,
        context: Option<&TransformerContext>,
    ) -> Result<Option<DefaultRecord>>;
}

/// Factory function instantiating a fresh per-task `Transformer` from parsed parameters.
pub type TransformerFactory =
    Box<dyn Fn(&[String], Option<usize>) -> Result<Box<dyn Transformer>> + Send + Sync>;

/// Metadata entry in `TransformerRegistry`, mirroring `TransformerInfo.java`.
pub struct TransformerInfo {
    /// Registered name.
    pub name: String,
    /// `true` for built-in `dx_*` transformers, `false` for custom transformers.
    pub is_native: bool,
    factory: TransformerFactory,
}

impl TransformerInfo {
    /// Builds a fresh `Transformer` instance for a task execution.
    pub fn build(
        &self,
        paras: &[String],
        column_index: Option<usize>,
    ) -> Result<Box<dyn Transformer>> {
        (self.factory)(paras, column_index)
    }
}

/// JSON configuration for a single transformer step in a job config (`content.transformer[*]`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TransformerConfig {
    /// Transformer name (e.g., `"dx_substr"`, `"dx_filter"`).
    pub name: String,
    /// Parameter object (`parameter`).
    #[serde(default)]
    pub parameter: Value,
}

/// Parsed execution parameters mirroring `TransformerExecutionParas.java`.
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedTransformerParas {
    /// Optional target column index (`None` for `dx_null_to_default` and `dx_groovy`).
    pub column_index: Option<usize>,
    /// Finalized string parameter list passed to the transformer constructor.
    pub paras: Vec<String>,
    /// Optional `parameter.context` map for `ComplexTransformer`.
    pub context: Option<TransformerContext>,
}

/// Per-task transformer execution unit mirroring `TransformerExecution.java`.
pub struct TransformerExecution {
    name: String,
    is_native: bool,
    column_index: Option<usize>,
    context: Option<TransformerContext>,
    transformer: Box<dyn Transformer>,
    is_checked: bool,
}

impl TransformerExecution {
    /// Returns the transformer name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns whether this is a built-in `dx_*` transformer.
    #[must_use]
    pub const fn is_native(&self) -> bool {
        self.is_native
    }

    /// Returns the configured column index, if any.
    #[must_use]
    pub const fn column_index(&self) -> Option<usize> {
        self.column_index
    }

    /// Evaluates this single transformer step directly.
    pub fn evaluate(&self, record: DefaultRecord) -> Result<Option<DefaultRecord>> {
        self.transformer.evaluate(record, self.context.as_ref())
    }
}

/// Outcome of running a `DefaultRecord` through a `TransformerPipeline`.
#[derive(Debug, Clone, PartialEq)]
pub enum PipelineOutcome {
    /// Record passed all transformers.
    Passed(DefaultRecord),
    /// Record was filtered/dropped (`evaluate` returned `Ok(None)`).
    Filtered,
    /// A transformer returned a runtime error; `record` carries any mutations made by earlier
    /// transformers in the chain (matching `TransformerExchanger.java:111-133`).
    Dirty {
        /// The record at the moment of failure.
        record: DefaultRecord,
        /// Formatted error message matching Addax's `TransformerExchanger`.
        error_message: String,
    },
    /// Fatal configuration/bounds error on the first record (`columnIndex >= columnNumber`),
    /// which aborts the task immediately rather than recording a dirty row.
    Fatal(AddaxError),
}

/// Pipeline execution counters mirroring `TransformerExchanger` statistics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransformerStats {
    /// Number of records that succeeded through all transformers.
    pub succeed_records: u64,
    /// Number of dirty/failed records.
    pub failed_records: u64,
    /// Number of filtered (dropped) records.
    pub filter_records: u64,
}

/// Ordered sequence of `TransformerExecution` units mirroring `TransformerExchanger`.
pub struct TransformerPipeline {
    executions: Vec<TransformerExecution>,
    stats: TransformerStats,
}

impl TransformerPipeline {
    /// Creates a new pipeline from validated `TransformerExecution` items.
    #[must_use]
    pub const fn new(executions: Vec<TransformerExecution>) -> Self {
        Self {
            executions,
            stats: TransformerStats {
                succeed_records: 0,
                failed_records: 0,
                filter_records: 0,
            },
        }
    }

    /// Returns accumulated pipeline statistics.
    #[must_use]
    pub const fn stats(&self) -> TransformerStats {
        self.stats
    }

    /// Runs `record` through every transformer in order, mirroring `TransformerExchanger.doTransformer`.
    pub fn process(&mut self, mut record: DefaultRecord) -> PipelineOutcome {
        for exec in &mut self.executions {
            // First-record upper-bound check is FATAL (not a dirty record),
            // matching TransformerExchanger.java:93-103.
            if !exec.is_checked {
                if let Some(col_idx) = exec.column_index
                    && col_idx >= record.column_number()
                {
                    return PipelineOutcome::Fatal(AddaxError::illegal_value(format!(
                        "columnIndex[{col_idx}] out of bound[{}]. name={}",
                        record.column_number(),
                        exec.name
                    )));
                }
                exec.is_checked = true;
            }

            let snapshot = record.clone();
            match exec.transformer.evaluate(record, exec.context.as_ref()) {
                Ok(Some(updated)) => {
                    record = updated;
                }
                Ok(None) => {
                    self.stats.filter_records += 1;
                    return PipelineOutcome::Filtered;
                }
                Err(e) => {
                    self.stats.failed_records += 1;
                    let error_message = format!(
                        "The transformer({}) has encountered an exception({})",
                        exec.name,
                        e.message()
                    );
                    return PipelineOutcome::Dirty {
                        record: snapshot,
                        error_message,
                    };
                }
            }
        }

        self.stats.succeed_records += 1;
        PipelineOutcome::Passed(record)
    }
}

/// Static transformer registry mirroring `TransformerRegistry.java`.
pub struct TransformerRegistry {
    entries: HashMap<String, TransformerInfo>,
}

impl Default for TransformerRegistry {
    fn default() -> Self {
        Self::with_builtins()
    }
}

impl TransformerRegistry {
    /// Creates a registry pre-populated with all 7 built-in `dx_*` transformers.
    #[must_use]
    pub fn with_builtins() -> Self {
        let mut reg = Self {
            entries: HashMap::new(),
        };
        reg.register_native("dx_substr", |paras, col_idx| {
            Ok(Box::new(SubstrTransformer::from_paras(paras, col_idx)?))
        });
        reg.register_native("dx_pad", |paras, col_idx| {
            Ok(Box::new(PadTransformer::from_paras(paras, col_idx)?))
        });
        reg.register_native("dx_replace", |paras, col_idx| {
            Ok(Box::new(ReplaceTransformer::from_paras(paras, col_idx)?))
        });
        reg.register_native("dx_filter", |paras, col_idx| {
            Ok(Box::new(FilterTransformer::from_paras(paras, col_idx)?))
        });
        reg.register_native("dx_map", |paras, col_idx| {
            Ok(Box::new(MapTransformer::from_paras(paras, col_idx)?))
        });
        reg.register_native("dx_null_to_default", |paras, _col_idx| {
            Ok(Box::new(NullToDefaultTransformer::from_paras(paras)?))
        });
        reg.register_native("dx_groovy", |paras, _col_idx| {
            Ok(Box::new(GroovyTransformer::from_paras(paras)?))
        });
        reg
    }

    fn register_native<F>(&mut self, name: &str, factory: F)
    where
        F: Fn(&[String], Option<usize>) -> Result<Box<dyn Transformer>> + Send + Sync + 'static,
    {
        self.entries.insert(
            name.to_string(),
            TransformerInfo {
                name: name.to_string(),
                is_native: true,
                factory: Box::new(factory),
            },
        );
    }

    /// Registers a custom (non-`dx_`) statically compiled transformer.
    pub fn register_custom<F>(&mut self, name: impl Into<String>, factory: F) -> Result<()>
    where
        F: Fn(&[String], Option<usize>) -> Result<Box<dyn Transformer>> + Send + Sync + 'static,
    {
        let name = name.into();
        if name.starts_with("dx_") {
            return Err(AddaxError::config_error(format!(
                "Custom transformer name [{name}] must not start with 'dx_'"
            )));
        }
        self.entries.insert(
            name.clone(),
            TransformerInfo {
                name,
                is_native: false,
                factory: Box::new(factory),
            },
        );
        Ok(())
    }

    /// Looks up a registered transformer by name.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&TransformerInfo> {
        self.entries.get(name)
    }

    /// Validates and builds a `TransformerPipeline` from job configs, mirroring `TransformerUtil.build`.
    pub fn build_pipeline(&self, configs: &[TransformerConfig]) -> Result<TransformerPipeline> {
        let mut executions = Vec::with_capacity(configs.len());
        let mut groovy_count = 0usize;

        for cfg in configs {
            let name = cfg.name.trim();
            if name.is_empty() {
                return Err(AddaxError::config_error(format!(
                    "The transformer name is missing: config={}",
                    serde_json::to_string(cfg).unwrap_or_default()
                )));
            }

            if name == "dx_groovy" {
                groovy_count += 1;
                if groovy_count > 1 {
                    return Err(AddaxError::config_error(
                        "dx_groovy can be invoked once only.",
                    ));
                }
            }

            let info = self.entries.get(name).ok_or_else(|| {
                AddaxError::required_value(format!(
                    "transformer name={name} (install it under local_storage/transformer or check the configured name)"
                ))
            })?;

            let parsed = parse_transformer_config(name, &cfg.parameter)?;
            let transformer = info.build(&parsed.paras, parsed.column_index)?;

            executions.push(TransformerExecution {
                name: info.name.clone(),
                is_native: info.is_native,
                column_index: parsed.column_index,
                context: parsed.context,
                transformer,
                is_checked: false,
            });
        }

        Ok(TransformerPipeline::new(executions))
    }
}

/// Parses both named and legacy positional (`columnIndex`/`paras`) transformer parameter schemas,
/// mirroring `TransformerUtil.java:159-347`.
pub fn parse_transformer_config(name: &str, parameter: &Value) -> Result<ParsedTransformerParas> {
    let obj = parameter.as_object();
    let context = obj
        .and_then(|m| m.get("context"))
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<TransformerContext>()
        });

    if name == "dx_groovy" {
        let code = obj
            .and_then(|m| m.get("code"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let code_file = obj
            .and_then(|m| m.get("codeFile"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if code.is_empty() && code_file.is_empty() {
            return Err(AddaxError::required_value(
                "groovy code or codeFile must be set by UDF: name=dx_groovy",
            ));
        }
        if let Some(extra) = obj.and_then(|m| m.get("extraPackage"))
            && !extra.is_null()
            && !extra.is_array()
        {
            return Err(AddaxError::config_error(
                "dx_groovy: the parameter [extraPackage] must be an array",
            ));
        }
        return Ok(ParsedTransformerParas {
            column_index: None,
            paras: vec![code.to_string()],
            context,
        });
    }

    let has_positional = obj.is_some_and(|m| {
        m.get("columnIndex").is_some_and(|v| !v.is_null())
            || m.get("paras").is_some_and(|v| !v.is_null())
    });

    if name == "dx_null_to_default" {
        if has_positional {
            return Err(AddaxError::config_error(
                "dx_null_to_default does not accept columnIndex/paras; configure its column list in parameter.column",
            ));
        }
        if obj.and_then(|m| m.get("column")).is_none_or(Value::is_null) {
            return Err(AddaxError::config_error(
                "dx_null_to_default requires parameter.column, for example: \"parameter\": {\"column\": [{\"name\": \"id\", \"type\": \"string\"}]}",
            ));
        }
        return Ok(ParsedTransformerParas {
            column_index: None,
            paras: vec![parameter.to_string()],
            context,
        });
    }

    let named_keys: &[&str] = match name {
        "dx_substr" => &["idx", "pos", "length"],
        "dx_pad" => &["idx", "flag", "length", "chr"],
        "dx_replace" => &["idx", "pos", "length", "str"],
        "dx_filter" => &["idx", "operator", "expr"],
        "dx_map" => &["idx", "operator", "value"],
        _ => &[],
    };

    if has_positional {
        let has_named = obj.is_some_and(|m| {
            named_keys
                .iter()
                .any(|k| m.get(*k).is_some_and(|v| !v.is_null()))
        });
        if has_named {
            return Err(AddaxError::config_error(format!(
                "{name} mixes the positional (columnIndex/paras) and named parameter styles; use one of them"
            )));
        }
        return parse_positional(name, obj, context);
    }

    if !named_keys.is_empty() {
        return parse_named(name, named_keys, obj, context);
    }

    // Custom transformer fallback: accept optional positional style or empty paras
    parse_positional(name, obj, context)
}

fn parse_named(
    name: &str,
    keys: &[&str],
    obj: Option<&serde_json::Map<String, Value>>,
    context: Option<TransformerContext>,
) -> Result<ParsedTransformerParas> {
    let map = obj.ok_or_else(|| {
        AddaxError::required_value(format!("{name} requires the parameter [idx]"))
    })?;

    let raw_idx = map.get("idx").filter(|v| !v.is_null()).ok_or_else(|| {
        AddaxError::required_value(format!("{name} requires the parameter [idx]"))
    })?;
    let idx_i64 = parse_json_int(name, "idx", raw_idx)?;
    if idx_i64 < 0 {
        return Err(AddaxError::config_error(format!(
            "{name}: the parameter [idx] must not be negative"
        )));
    }
    let column_index = usize::try_from(idx_i64).map_err(|_| {
        AddaxError::config_error(format!("{name}: the parameter [idx] must not be negative"))
    })?;

    let mut paras = Vec::with_capacity(keys.len());
    paras.push(column_index.to_string());
    for &key in &keys[1..] {
        let raw_val = map.get(key).filter(|v| !v.is_null()).ok_or_else(|| {
            AddaxError::required_value(format!("{name} requires the parameter [{key}]"))
        })?;
        paras.push(json_value_to_java_string(raw_val));
    }

    Ok(ParsedTransformerParas {
        column_index: Some(column_index),
        paras,
        context,
    })
}

fn parse_positional(
    name: &str,
    obj: Option<&serde_json::Map<String, Value>>,
    context: Option<TransformerContext>,
) -> Result<ParsedTransformerParas> {
    let map = obj.ok_or_else(|| {
        AddaxError::required_value(format!("columnIndex must be set by UDF: name={name}"))
    })?;

    let raw_idx = map
        .get("columnIndex")
        .filter(|v| !v.is_null())
        .ok_or_else(|| {
            AddaxError::required_value(format!("columnIndex must be set by UDF: name={name}"))
        })?;
    let idx_i64 = parse_json_int(name, "columnIndex", raw_idx)?;
    if idx_i64 < 0 {
        return Err(AddaxError::config_error(format!(
            "{name}: the parameter [columnIndex] must not be negative"
        )));
    }
    let column_index = usize::try_from(idx_i64).map_err(|_| {
        AddaxError::config_error(format!(
            "{name}: the parameter [columnIndex] must not be negative"
        ))
    })?;

    let mut paras = vec![column_index.to_string()];
    if let Some(raw_paras) = map.get("paras")
        && !raw_paras.is_null()
    {
        let arr = raw_paras.as_array().ok_or_else(|| {
            AddaxError::config_error(format!("{name}: the parameter [paras] must be an array"))
        })?;
        for item in arr {
            paras.push(json_value_to_java_string(item));
        }
    }

    Ok(ParsedTransformerParas {
        column_index: Some(column_index),
        paras,
        context,
    })
}

fn parse_json_int(fn_name: &str, param_name: &str, val: &Value) -> Result<i64> {
    match val {
        Value::Number(n) => n.as_i64().ok_or_else(|| {
            AddaxError::config_error(format!(
                "{fn_name}: the parameter [{param_name}] must be an integer, but was [{n}]"
            ))
        }),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Err(AddaxError::config_error(format!(
                    "{fn_name}: the parameter [{param_name}] is required and must be an integer"
                )));
            }
            trimmed.parse::<i64>().map_err(|_| {
                AddaxError::config_error(format!(
                    "{fn_name}: the parameter [{param_name}] must be an integer, but was [{s}]"
                ))
            })
        }
        other => Err(AddaxError::config_error(format!(
            "{fn_name}: the parameter [{param_name}] must be an integer, but was [{other}]"
        ))),
    }
}

fn json_value_to_java_string(val: &Value) -> String {
    match val {
        Value::String(s) => s.clone(),
        Value::Null => "null".to_string(),
        other => other.to_string(),
    }
}

fn parse_int_param(fn_name: &str, param_name: &str, raw: &str) -> Result<i64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AddaxError::config_error(format!(
            "{fn_name}: the parameter [{param_name}] is required and must be an integer"
        )));
    }
    trimmed.parse::<i64>().map_err(|_| {
        AddaxError::config_error(format!(
            "{fn_name}: the parameter [{param_name}] must be an integer, but was [{raw}]"
        ))
    })
}

fn parse_non_neg_usize(fn_name: &str, param_name: &str, raw: &str) -> Result<usize> {
    let v = parse_int_param(fn_name, param_name, raw)?;
    if v < 0 {
        return Err(AddaxError::config_error(format!(
            "{fn_name}: the parameter [{param_name}] must not be negative"
        )));
    }
    usize::try_from(v).map_err(|_| {
        AddaxError::config_error(format!(
            "{fn_name}: the parameter [{param_name}] must not be negative"
        ))
    })
}

// =============================================================================
// 1. dx_substr (SubstrTransformer.java)
// =============================================================================

/// Built-in `dx_substr` transformer mirroring `SubstrTransformer.java`.
#[derive(Debug, Clone)]
pub struct SubstrTransformer {
    column_index: usize,
    start_index: usize,
    length: usize,
}

impl SubstrTransformer {
    /// Creates a `SubstrTransformer` directly from typed parameters.
    #[must_use]
    pub const fn new(column_index: usize, start_index: usize, length: usize) -> Self {
        Self {
            column_index,
            start_index,
            length,
        }
    }

    /// Parses `[idx, pos, length]` parameters.
    pub fn from_paras(paras: &[String], col_idx: Option<usize>) -> Result<Self> {
        if paras.len() != 3 {
            return Err(AddaxError::config_error(
                "dx_substr: requires 3 parameters: idx, pos and length",
            ));
        }
        let column_index = match col_idx {
            Some(i) => i,
            None => parse_non_neg_usize("dx_substr", "idx", &paras[0])?,
        };
        let start_index = parse_non_neg_usize("dx_substr", "pos", &paras[1])?;
        let length = parse_non_neg_usize("dx_substr", "length", &paras[2])?;
        Ok(Self::new(column_index, start_index, length))
    }
}

impl Transformer for SubstrTransformer {
    fn name(&self) -> &str {
        "dx_substr"
    }

    fn evaluate(
        &self,
        mut record: DefaultRecord,
        _context: Option<&TransformerContext>,
    ) -> Result<Option<DefaultRecord>> {
        let Some(column) = record.get_column(self.column_index) else {
            return Err(AddaxError::runtime_error(format!(
                "columnIndex[{}] out of bound[{}]",
                self.column_index,
                record.column_number()
            )));
        };
        let Some(ori_value) = column.as_string()? else {
            return Ok(Some(record));
        };
        let new_value = utf16_substr(&ori_value, self.start_index, self.length)?;
        record.set_column(
            self.column_index,
            Some(Column::from_string(Some(new_value))),
        );
        Ok(Some(record))
    }
}

/// UTF-16 code-unit substring mirroring `SubstrTransformer.evaluate`.
pub fn utf16_substr(ori: &str, start_index: usize, length: usize) -> Result<String> {
    if ori.is_ascii() {
        if start_index > ori.len() {
            return Err(AddaxError::runtime_error(format!(
                "The dx_substr startIndex({start_index}) out of range({}) of ({ori})",
                ori.len()
            )));
        }
        let end_index = start_index.saturating_add(length);
        return Ok(if end_index >= ori.len() {
            ori[start_index..].to_string()
        } else {
            ori[start_index..end_index].to_string()
        });
    }

    let units: Vec<u16> = ori.encode_utf16().collect();
    if start_index > units.len() {
        return Err(AddaxError::runtime_error(format!(
            "The dx_substr startIndex({start_index}) out of range({}) of ({ori})",
            units.len()
        )));
    }
    let end_index = start_index.saturating_add(length);
    let slice = if end_index >= units.len() {
        &units[start_index..]
    } else {
        &units[start_index..end_index]
    };
    Ok(String::from_utf16_lossy(slice))
}

// =============================================================================
// 2. dx_pad (PadTransformer.java)
// =============================================================================

/// Built-in `dx_pad` transformer mirroring `PadTransformer.java`.
#[derive(Debug, Clone)]
pub struct PadTransformer {
    column_index: usize,
    pad_left: bool,
    length: usize,
    pad_string: String,
}

impl PadTransformer {
    /// Creates a `PadTransformer` directly from typed parameters.
    pub fn new(
        column_index: usize,
        flag: &str,
        length: usize,
        pad_string: impl Into<String>,
    ) -> Result<Self> {
        let pad_left = if flag.eq_ignore_ascii_case("l") {
            true
        } else if flag.eq_ignore_ascii_case("r") {
            false
        } else {
            return Err(AddaxError::config_error(format!(
                "dx_pad: the parameter [flag] must be either l or r, but was [{flag}]"
            )));
        };
        let pad_string = pad_string.into();
        if pad_string.is_empty() {
            return Err(AddaxError::config_error(
                "dx_pad: the parameter [chr] must not be empty",
            ));
        }
        Ok(Self {
            column_index,
            pad_left,
            length,
            pad_string,
        })
    }

    /// Parses `[idx, flag, length, chr]` parameters.
    pub fn from_paras(paras: &[String], col_idx: Option<usize>) -> Result<Self> {
        if paras.len() != 4 {
            return Err(AddaxError::config_error(
                "dx_pad: requires 4 parameters: idx, flag, length and chr",
            ));
        }
        let column_index = match col_idx {
            Some(i) => i,
            None => parse_non_neg_usize("dx_pad", "idx", &paras[0])?,
        };
        let flag = &paras[1];
        let length = parse_non_neg_usize("dx_pad", "length", &paras[2])?;
        let chr = &paras[3];
        Self::new(column_index, flag, length, chr.clone())
    }
}

impl Transformer for PadTransformer {
    fn name(&self) -> &str {
        "dx_pad"
    }

    fn evaluate(
        &self,
        mut record: DefaultRecord,
        _context: Option<&TransformerContext>,
    ) -> Result<Option<DefaultRecord>> {
        let Some(column) = record.get_column(self.column_index) else {
            return Err(AddaxError::runtime_error(format!(
                "columnIndex[{}] out of bound[{}]",
                self.column_index,
                record.column_number()
            )));
        };
        // NULL asymmetry: PadTransformer treats null as "" and produces a padded non-null StringColumn!
        let ori_value = column.as_string()?.unwrap_or_default();
        let new_value = utf16_pad(&ori_value, self.pad_left, self.length, &self.pad_string);
        record.set_column(
            self.column_index,
            Some(Column::from_string(Some(new_value))),
        );
        Ok(Some(record))
    }
}

/// UTF-16 code-unit padding/truncation mirroring `PadTransformer.evaluate`.
#[must_use]
pub fn utf16_pad(ori: &str, pad_left: bool, target_len: usize, pad_str: &str) -> String {
    if ori.is_ascii() && pad_str.is_ascii() {
        if target_len <= ori.len() {
            return ori[..target_len].to_string();
        }
        let mut need = target_len - ori.len();
        let mut final_pad = String::with_capacity(need);
        while need > 0 {
            if need >= pad_str.len() {
                final_pad.push_str(pad_str);
                need -= pad_str.len();
            } else {
                final_pad.push_str(&pad_str[..need]);
                need = 0;
            }
        }
        return if pad_left {
            format!("{final_pad}{ori}")
        } else {
            format!("{ori}{final_pad}")
        };
    }

    let ori_units: Vec<u16> = ori.encode_utf16().collect();
    if target_len <= ori_units.len() {
        return String::from_utf16_lossy(&ori_units[..target_len]);
    }
    let pad_units: Vec<u16> = pad_str.encode_utf16().collect();
    let mut need = target_len - ori_units.len();
    let mut pad_buf = Vec::with_capacity(need);
    while need > 0 {
        if need >= pad_units.len() {
            pad_buf.extend_from_slice(&pad_units);
            need -= pad_units.len();
        } else {
            pad_buf.extend_from_slice(&pad_units[..need]);
            need = 0;
        }
    }

    let mut combined = Vec::with_capacity(target_len);
    if pad_left {
        combined.extend_from_slice(&pad_buf);
        combined.extend_from_slice(&ori_units);
    } else {
        combined.extend_from_slice(&ori_units);
        combined.extend_from_slice(&pad_buf);
    }
    String::from_utf16_lossy(&combined)
}

// =============================================================================
// 3. dx_replace (ReplaceTransformer.java)
// =============================================================================

/// Built-in `dx_replace` transformer mirroring `ReplaceTransformer.java`.
#[derive(Debug, Clone)]
pub struct ReplaceTransformer {
    column_index: usize,
    start_index: usize,
    length: usize,
    replace_string: String,
}

impl ReplaceTransformer {
    /// Creates a `ReplaceTransformer` directly from typed parameters.
    #[must_use]
    pub fn new(
        column_index: usize,
        start_index: usize,
        length: usize,
        replace_string: impl Into<String>,
    ) -> Self {
        Self {
            column_index,
            start_index,
            length,
            replace_string: replace_string.into(),
        }
    }

    /// Parses `[idx, pos, length, str]` parameters.
    pub fn from_paras(paras: &[String], col_idx: Option<usize>) -> Result<Self> {
        if paras.len() != 4 {
            return Err(AddaxError::config_error(
                "dx_replace: requires 4 parameters: idx, pos, length and str",
            ));
        }
        let column_index = match col_idx {
            Some(i) => i,
            None => parse_non_neg_usize("dx_replace", "idx", &paras[0])?,
        };
        let start_index = parse_non_neg_usize("dx_replace", "pos", &paras[1])?;
        let length = parse_non_neg_usize("dx_replace", "length", &paras[2])?;
        let replace_string = paras[3].clone();
        Ok(Self::new(column_index, start_index, length, replace_string))
    }
}

impl Transformer for ReplaceTransformer {
    fn name(&self) -> &str {
        "dx_replace"
    }

    fn evaluate(
        &self,
        mut record: DefaultRecord,
        _context: Option<&TransformerContext>,
    ) -> Result<Option<DefaultRecord>> {
        let Some(column) = record.get_column(self.column_index) else {
            return Err(AddaxError::runtime_error(format!(
                "columnIndex[{}] out of bound[{}]",
                self.column_index,
                record.column_number()
            )));
        };
        let Some(ori_value) = column.as_string()? else {
            return Ok(Some(record));
        };
        let new_value = utf16_replace(
            &ori_value,
            self.start_index,
            self.length,
            &self.replace_string,
        )?;
        record.set_column(
            self.column_index,
            Some(Column::from_string(Some(new_value))),
        );
        Ok(Some(record))
    }
}

/// UTF-16 code-unit splice replacement mirroring `ReplaceTransformer.evaluate`.
pub fn utf16_replace(
    ori: &str,
    start_index: usize,
    length: usize,
    replace_str: &str,
) -> Result<String> {
    if ori.is_ascii() {
        if start_index > ori.len() {
            return Err(AddaxError::runtime_error(format!(
                "The dx_replace startIndex({start_index}) out of range({})",
                ori.len()
            )));
        }
        let end_index = start_index.saturating_add(length);
        return Ok(if end_index >= ori.len() {
            format!("{}{replace_str}", &ori[..start_index])
        } else {
            format!("{}{replace_str}{}", &ori[..start_index], &ori[end_index..])
        });
    }

    let units: Vec<u16> = ori.encode_utf16().collect();
    if start_index > units.len() {
        return Err(AddaxError::runtime_error(format!(
            "The dx_replace startIndex({start_index}) out of range({})",
            units.len()
        )));
    }
    let end_index = start_index.saturating_add(length);
    let mut out = Vec::with_capacity(units.len() + replace_str.len());
    out.extend_from_slice(&units[..start_index]);
    out.extend(replace_str.encode_utf16());
    if end_index < units.len() {
        out.extend_from_slice(&units[end_index..]);
    }
    Ok(String::from_utf16_lossy(&out))
}

// =============================================================================
// 4. dx_filter (FilterTransformer.java)
// =============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FilterOp {
    Like,
    NotLike,
    Gt,
    Lt,
    Eq,
    Ne,
    Ge,
    Le,
}

/// Built-in `dx_filter` transformer mirroring `FilterTransformer.java`.
///
/// **Note**: Addax `dx_filter` uses inverted ("filter out") semantics: when `<column> <op> <expr>`
/// evaluates to `true`, the record is **dropped** (`Ok(None)`); when `false`, the record is **kept** (`Ok(Some(record))`).
#[derive(Debug, Clone)]
pub struct FilterTransformer {
    column_index: usize,
    op: FilterOp,
    expr: String,
    like_regex: Option<Regex>,
    long_value: Option<i64>,
    double_value: Option<f64>,
}

impl FilterTransformer {
    /// Creates a `FilterTransformer` directly from typed parameters.
    pub fn new(column_index: usize, operator: &str, expr: impl Into<String>) -> Result<Self> {
        let op_str = operator.trim().to_ascii_lowercase();
        let op = match op_str.as_str() {
            "like" => FilterOp::Like,
            "not like" => FilterOp::NotLike,
            ">" => FilterOp::Gt,
            "<" => FilterOp::Lt,
            "=" | "==" => FilterOp::Eq,
            "!=" => FilterOp::Ne,
            ">=" => FilterOp::Ge,
            "<=" => FilterOp::Le,
            _ => {
                return Err(AddaxError::config_error(format!(
                    "dx_filter: the operator [{op_str}] is unsupported, supported operators are [like, not like, >, <, =, ==, !=, >=, <=]"
                )));
            }
        };
        let expr = expr.into();
        if expr.is_empty() {
            return Err(AddaxError::config_error(
                "dx_filter: the parameter [expr] must not be empty",
            ));
        }

        let (like_regex, long_value, double_value) = match op {
            FilterOp::Like | FilterOp::NotLike => {
                let anchored = format!(r"\A(?:{expr})\z");
                let re = Regex::new(&anchored).map_err(|e| {
                    AddaxError::config_error(format!(
                        "dx_filter: the parameter [expr] is not a valid regular expression: {e}"
                    ))
                })?;
                (Some(re), None, None)
            }
            _ => {
                let lv = expr.trim().parse::<i64>().ok();
                let dv = parse_java_double(&expr);
                (None, lv, dv)
            }
        };

        Ok(Self {
            column_index,
            op,
            expr,
            like_regex,
            long_value,
            double_value,
        })
    }

    /// Parses `[idx, operator, expr]` parameters.
    pub fn from_paras(paras: &[String], col_idx: Option<usize>) -> Result<Self> {
        if paras.len() != 3 {
            return Err(AddaxError::config_error(
                "dx_filter: requires 3 parameters: idx, operator and expr",
            ));
        }
        let column_index = match col_idx {
            Some(i) => i,
            None => parse_non_neg_usize("dx_filter", "idx", &paras[0])?,
        };
        Self::new(column_index, &paras[1], paras[2].clone())
    }

    fn require_long(&self) -> Result<i64> {
        self.long_value.ok_or_else(|| {
            AddaxError::runtime_error(format!(
                "The dx_filter expr [{}] cannot be parsed as a long value",
                self.expr
            ))
        })
    }

    fn require_double(&self) -> Result<f64> {
        self.double_value.ok_or_else(|| {
            AddaxError::runtime_error(format!(
                "The dx_filter expr [{}] cannot be parsed as a double value",
                self.expr
            ))
        })
    }
}

impl Transformer for FilterTransformer {
    fn name(&self) -> &str {
        "dx_filter"
    }

    fn evaluate(
        &self,
        record: DefaultRecord,
        _context: Option<&TransformerContext>,
    ) -> Result<Option<DefaultRecord>> {
        let Some(column) = record.get_column(self.column_index) else {
            return Err(AddaxError::runtime_error(format!(
                "columnIndex[{}] out of bound[{}]",
                self.column_index,
                record.column_number()
            )));
        };

        let drop_row = match self.op {
            FilterOp::Like => {
                let re = self
                    .like_regex
                    .as_ref()
                    .ok_or_else(|| AddaxError::runtime_error("Missing regex"))?;
                match column.as_string()? {
                    None => false,
                    Some(s) => re.is_match(&s),
                }
            }
            FilterOp::NotLike => {
                let re = self
                    .like_regex
                    .as_ref()
                    .ok_or_else(|| AddaxError::runtime_error("Missing regex"))?;
                match column.as_string()? {
                    // Mirrors FilterTransformer.java:263: null is DROPPED by `not like`!
                    None => true,
                    Some(s) => !re.is_match(&s),
                }
            }
            FilterOp::Gt | FilterOp::Ge => {
                if column.is_null() {
                    false
                } else {
                    let has_equal = self.op == FilterOp::Ge;
                    match column {
                        Column::Double { .. } => {
                            let ori = column.as_double()?.unwrap_or(0.0);
                            let val = self.require_double()?;
                            if has_equal { ori >= val } else { ori > val }
                        }
                        Column::Long { .. } | Column::Date { .. } => {
                            let ori = column.as_long()?.unwrap_or(0);
                            let val = self.require_long()?;
                            if has_equal { ori >= val } else { ori > val }
                        }
                        Column::String { .. } | Column::Bytes { .. } | Column::Bool { .. } => {
                            let ori = column.as_string()?.unwrap_or_default();
                            let ord = cmp_utf16(&ori, &self.expr);
                            if has_equal {
                                ord != Ordering::Less
                            } else {
                                ord == Ordering::Greater
                            }
                        }
                        Column::Timestamp { .. } => {
                            return Err(AddaxError::runtime_error(format!(
                                ">=,> can't support this columnType:{}",
                                column.java_class_name()
                            )));
                        }
                    }
                }
            }
            FilterOp::Lt | FilterOp::Le => {
                if column.is_null() {
                    false
                } else {
                    let has_equal = self.op == FilterOp::Le;
                    match column {
                        Column::Double { .. } => {
                            let ori = column.as_double()?.unwrap_or(0.0);
                            let val = self.require_double()?;
                            if has_equal { ori <= val } else { ori < val }
                        }
                        Column::Long { .. } | Column::Date { .. } => {
                            let ori = column.as_long()?.unwrap_or(0);
                            let val = self.require_long()?;
                            if has_equal { ori <= val } else { ori < val }
                        }
                        Column::String { .. } | Column::Bytes { .. } | Column::Bool { .. } => {
                            let ori = column.as_string()?.unwrap_or_default();
                            let ord = cmp_utf16(&ori, &self.expr);
                            if has_equal {
                                ord != Ordering::Greater
                            } else {
                                ord == Ordering::Less
                            }
                        }
                        Column::Timestamp { .. } => {
                            return Err(AddaxError::runtime_error(format!(
                                "<=,< can't support this columnType:{}",
                                column.java_class_name()
                            )));
                        }
                    }
                }
            }
            FilterOp::Eq => {
                if column.is_null() {
                    self.expr.eq_ignore_ascii_case("null")
                } else {
                    match column {
                        Column::Double { .. } => {
                            let ori = column.as_double()?.unwrap_or(0.0);
                            let val = self.require_double()?;
                            java_double_cmp(ori, val) == Ordering::Equal
                        }
                        Column::Long { .. } | Column::Date { .. } => {
                            let ori = column.as_long()?.unwrap_or(0);
                            let val = self.require_long()?;
                            ori == val
                        }
                        Column::String { .. } | Column::Bytes { .. } | Column::Bool { .. } => {
                            let ori = column.as_string()?.unwrap_or_default();
                            ori == self.expr
                        }
                        Column::Timestamp { .. } => {
                            return Err(AddaxError::runtime_error(format!(
                                "== can't support this columnType:{}",
                                column.java_class_name()
                            )));
                        }
                    }
                }
            }
            FilterOp::Ne => {
                if column.is_null() {
                    !self.expr.eq_ignore_ascii_case("null")
                } else {
                    match column {
                        Column::Double { .. } => {
                            let ori = column.as_double()?.unwrap_or(0.0);
                            let val = self.require_double()?;
                            java_double_cmp(ori, val) != Ordering::Equal
                        }
                        Column::Long { .. } | Column::Date { .. } => {
                            let ori = column.as_long()?.unwrap_or(0);
                            let val = self.require_long()?;
                            ori != val
                        }
                        Column::String { .. } | Column::Bytes { .. } | Column::Bool { .. } => {
                            let ori = column.as_string()?.unwrap_or_default();
                            ori != self.expr
                        }
                        Column::Timestamp { .. } => {
                            // Sic: FilterTransformer.java:250 uses "== can't support..."
                            return Err(AddaxError::runtime_error(format!(
                                "== can't support this columnType:{}",
                                column.java_class_name()
                            )));
                        }
                    }
                }
            }
        };

        if drop_row { Ok(None) } else { Ok(Some(record)) }
    }
}

/// Lexicographic comparison in UTF-16 code-unit order (matching `java.lang.String.compareTo`).
fn cmp_utf16(a: &str, b: &str) -> Ordering {
    if a.is_ascii() && b.is_ascii() {
        return a.cmp(b);
    }
    a.encode_utf16().cmp(b.encode_utf16())
}

/// Total ordering matching `java.lang.Double.compare` (`-0.0 < +0.0`, `NaN == NaN`, `NaN > +inf`).
fn java_double_cmp(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => a.total_cmp(&b),
    }
}

/// Parses a string matching `java.lang.Double.valueOf(String)` (trimmed, allowing `"NaN"`, `"Infinity"`, `"-Infinity"`, `"+Infinity"`).
fn parse_java_double(s: &str) -> Option<f64> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return None;
    }
    match trimmed {
        "NaN" | "+NaN" | "-NaN" => return Some(f64::NAN),
        "Infinity" | "+Infinity" => return Some(f64::INFINITY),
        "-Infinity" => return Some(f64::NEG_INFINITY),
        _ => {}
    }
    // Java Double.valueOf allows trailing 'd'/'D'/'f'/'F' type suffixes.
    let stripped = trimmed
        .strip_suffix(['d', 'D', 'f', 'F'])
        .unwrap_or(trimmed);
    f64::from_str(stripped).ok()
}

// =============================================================================
// 5. dx_map (MapTransformer.java)
// =============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MapOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Pow,
}

/// Built-in `dx_map` transformer mirroring `MapTransformer.java`.
#[derive(Debug, Clone)]
pub struct MapTransformer {
    column_index: usize,
    op: MapOp,
    value: String,
}

impl MapTransformer {
    /// Creates a `MapTransformer` directly from typed parameters.
    pub fn new(column_index: usize, operator: &str, value: impl Into<String>) -> Result<Self> {
        let op_str = operator.trim();
        let op = match op_str {
            "+" => MapOp::Add,
            "-" => MapOp::Sub,
            "*" => MapOp::Mul,
            "/" => MapOp::Div,
            "%" => MapOp::Mod,
            "^" => MapOp::Pow,
            _ => {
                return Err(AddaxError::config_error(format!(
                    "dx_map: the operator [{op_str}] is unsupported, supported operators are [+, -, *, /, %, ^]"
                )));
            }
        };
        let value = value.into();
        if parse_java_double(&value).is_none() {
            return Err(AddaxError::config_error(format!(
                "dx_map: the parameter [value] must be a number, but was [{value}]"
            )));
        }
        Ok(Self {
            column_index,
            op,
            value,
        })
    }

    /// Parses `[idx, operator, value]` parameters.
    pub fn from_paras(paras: &[String], col_idx: Option<usize>) -> Result<Self> {
        if paras.len() != 3 {
            return Err(AddaxError::config_error(
                "dx_map: requires 3 parameters: idx, operator and value",
            ));
        }
        let column_index = match col_idx {
            Some(i) => i,
            None => parse_non_neg_usize("dx_map", "idx", &paras[0])?,
        };
        Self::new(column_index, &paras[1], paras[2].clone())
    }
}

impl Transformer for MapTransformer {
    fn name(&self) -> &str {
        "dx_map"
    }

    fn evaluate(
        &self,
        mut record: DefaultRecord,
        _context: Option<&TransformerContext>,
    ) -> Result<Option<DefaultRecord>> {
        let Some(column) = record.get_column(self.column_index) else {
            return Err(AddaxError::runtime_error(format!(
                "columnIndex[{}] out of bound[{}]",
                self.column_index,
                record.column_number()
            )));
        };
        if column.is_null() {
            return Ok(Some(record));
        }
        let Some(ori_value) = column.as_string()? else {
            return Ok(Some(record));
        };
        // Reject non-numeric strings before BigDecimal arithmetic (MapTransformer.java:96).
        if parse_java_double(&ori_value).is_none() {
            return Err(AddaxError::runtime_error(format!(
                "For input string: \"{ori_value}\""
            )));
        }

        let scale = match ori_value.find('.') {
            Some(dot) if dot + 1 < ori_value.len() => {
                i32::try_from(ori_value.len() - dot - 1).unwrap_or(math_util::DEF_DIV_SCALE)
            }
            _ => math_util::DEF_DIV_SCALE,
        };

        let new_value = match self.op {
            MapOp::Add => math_util::add_str(Some(&ori_value), Some(&self.value))?,
            MapOp::Sub => math_util::subtract_str(Some(&ori_value), Some(&self.value))?,
            MapOp::Mul => math_util::multiply_str(Some(&ori_value), Some(&self.value))?,
            MapOp::Div => {
                math_util::divide_str_with_scale(Some(&ori_value), Some(&self.value), scale)?
            }
            MapOp::Mod => math_util::mod_str(Some(&ori_value), Some(&self.value))?,
            MapOp::Pow => math_util::pow_str(Some(&ori_value), Some(&self.value))?,
        };

        record.set_column(
            self.column_index,
            Some(Column::from_string(Some(new_value))),
        );
        Ok(Some(record))
    }
}

// =============================================================================
// 6. dx_null_to_default (NullToDefaultTransformer.java)
// =============================================================================

/// Built-in `dx_null_to_default` transformer mirroring `NullToDefaultTransformer.java`.
#[derive(Debug, Clone)]
pub struct NullToDefaultTransformer {
    column_types: Vec<String>,
}

impl NullToDefaultTransformer {
    /// Creates a `NullToDefaultTransformer` from a list of type names.
    pub fn new(column_types: Vec<String>) -> Result<Self> {
        if column_types.is_empty() {
            return Err(AddaxError::config_error(
                "dx_null_to_default: the parameter [column] is required and must not be empty",
            ));
        }
        Ok(Self { column_types })
    }

    /// Parses the JSON parameter string `{"column": [{"name": ..., "type": ...}, ...]}`.
    pub fn from_paras(paras: &[String]) -> Result<Self> {
        let json_str = paras.first().ok_or_else(|| {
            AddaxError::config_error(
                "dx_null_to_default: the parameter [column] is required and must not be empty",
            )
        })?;
        let val: Value = serde_json::from_str(json_str).map_err(|e| {
            AddaxError::config_error(format!("dx_null_to_default: invalid JSON parameter: {e}"))
        })?;
        let arr = val
            .get("column")
            .and_then(Value::as_array)
            .filter(|a| !a.is_empty())
            .ok_or_else(|| {
                AddaxError::config_error(
                    "dx_null_to_default: the parameter [column] is required and must not be empty",
                )
            })?;

        let mut column_types = Vec::with_capacity(arr.len());
        for (i, entry) in arr.iter().enumerate() {
            let col_type = entry
                .as_object()
                .and_then(|m| m.get("type"))
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    AddaxError::config_error(format!(
                        "dx_null_to_default: the parameter [column] entry at index {i} must have a [type]"
                    ))
                })?;
            column_types.push(col_type.to_string());
        }

        Ok(Self { column_types })
    }

    fn create_default_column(type_name: &str) -> Column {
        match type_name.to_ascii_lowercase().as_str() {
            "int" | "integer" | "tinyint" | "smallint" | "mediumint" | "bigint" | "long" => {
                Column::from_i64(Some(0))
            }
            "float" | "double" | "decimal" | "numeric" | "real" => {
                // INFALLIBLE: 0.0 is finite and produces DoubleColumn("0.0") with byteSize = 3.
                Column::from_f64(Some(0.0)).expect("0.0 is finite")
            }
            "bool" | "boolean" => Column::from_bool(Some(false)),
            "bytes" | "binary" | "varbinary" | "blob" => Column::from_bytes(Some(Vec::new())),
            // Matches NullToDefaultTransformer.java: string, date/datetime/timestamp/time, array/json, and default all produce StringColumn("").
            _ => Column::from_string(Some(String::new())),
        }
    }
}

impl Transformer for NullToDefaultTransformer {
    fn name(&self) -> &str {
        "dx_null_to_default"
    }

    fn evaluate(
        &self,
        mut record: DefaultRecord,
        _context: Option<&TransformerContext>,
    ) -> Result<Option<DefaultRecord>> {
        let len = record.column_number().min(self.column_types.len());
        for i in 0..len {
            let is_null = record.get_column(i).is_none_or(Column::is_null);
            if is_null {
                let default_col = Self::create_default_column(&self.column_types[i]);
                record.set_column(i, Some(default_col));
            }
        }
        Ok(Some(record))
    }
}

// =============================================================================
// 7. dx_groovy (GroovyTransformer.java — explicit unsupported error per ADR-001/003)
// =============================================================================

/// Placeholder for `dx_groovy` that fails fast with `ErrorCode::ConfigError` in pure-Rust `rdx`
/// (per ADR-001 and `core-element-transformer.md` Section 3.2.7).
#[derive(Debug, Clone)]
pub struct GroovyTransformer;

impl GroovyTransformer {
    /// Always returns an explicit `ErrorCode::ConfigError` explaining JVM Groovy is unsupported.
    pub fn from_paras(_paras: &[String]) -> Result<Self> {
        Err(AddaxError::new(
            ErrorCode::ConfigError,
            "dx_groovy requires a JVM (GroovyClassLoader) and is unsupported in pure-Rust rdx; use built-in transformers or a statically compiled Rust transformer instead.",
        ))
    }
}

impl Transformer for GroovyTransformer {
    fn name(&self) -> &str {
        "dx_groovy"
    }

    fn evaluate(
        &self,
        _record: DefaultRecord,
        _context: Option<&TransformerContext>,
    ) -> Result<Option<DefaultRecord>> {
        Err(AddaxError::new(
            ErrorCode::ConfigError,
            "dx_groovy requires a JVM (GroovyClassLoader) and is unsupported in pure-Rust rdx.",
        ))
    }
}
