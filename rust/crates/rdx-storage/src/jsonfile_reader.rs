//! Local JSON / NDJSON file reader plugin ported from
//! `com.wgzhao.addax.plugin.reader.jsonfilereader.JsonReader`.

use std::path::Path;

use rdx_config::Configuration;
use rdx_core_types::base::{constant, key};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnCast, DefaultRecord};
use serde_json::Value;

use crate::file_helper::FileHelper;
use crate::traits::{
    RecordEmitter, StorageLogger, config_err_to_addax, element_err_to_addax, resolve_encoding,
};

const JOB_LOGGER: &str = "JsonReader$Job";
const TASK_LOGGER: &str = "JsonReader$Task";
const SINGLE_LINE_KEY: &str = "singleLine";
const EXCLUDE_PATTERN_KEY: &str = "excludePattern";

/// Declared column type in `jsonfilereader`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JsonColumnType {
    String,
    Long,
    Double,
    Boolean,
    Date,
}

impl JsonColumnType {
    fn parse(name: &str) -> Result<Self, AddaxException> {
        match name.trim().to_ascii_lowercase().as_str() {
            "string" => Ok(Self::String),
            "long" => Ok(Self::Long),
            "double" => Ok(Self::Double),
            "boolean" => Ok(Self::Boolean),
            "date" => Ok(Self::Date),
            _ => Err(AddaxException::new(
                ErrorCode::NotSupportType,
                format!("The type {name} is unsupported"),
            )),
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::String => "STRING",
            Self::Long => "LONG",
            Self::Double => "DOUBLE",
            Self::Boolean => "BOOLEAN",
            Self::Date => "DATE",
        }
    }

    fn parse_str(
        self,
        value: Option<&str>,
        date_format: Option<&str>,
    ) -> Result<Column, AddaxException> {
        let Some(raw) = value else {
            return Ok(self.null_column());
        };
        let res = match self {
            Self::String => Ok(Column::from_string(Some(raw))),
            Self::Long => Column::from_long_str(Some(raw)).map_err(element_err_to_addax),
            Self::Double => {
                let col = Column::from_double_str(Some(raw));
                let _ = col.as_double().map_err(element_err_to_addax)?;
                Ok(col)
            }
            Self::Boolean => Column::from_bool_str(Some(raw)).map_err(element_err_to_addax),
            Self::Date => {
                let cast_cfg = ColumnCast::current();
                ColumnCast::parse_date_column(Some(raw), date_format, &cast_cfg)
                    .map_err(element_err_to_addax)
            }
        };
        res.map_err(|_| {
            AddaxException::new(
                ErrorCode::ConvertNotSupport,
                format!("Cannot convert the value [{raw}] to {}", self.name()),
            )
        })
    }

    const fn null_column(self) -> Column {
        match self {
            Self::String => Column::null_string(),
            Self::Long => Column::null_long(),
            Self::Double => Column::null_double(),
            Self::Boolean => Column::null_bool(),
            Self::Date => Column::null_date(),
        }
    }
}

/// Compiled JSONPath segment supporting Addax's JSONPath subset (`$.id`, `$.score.math`,
/// `$.items[0].name`, `$['a.b']`, `$.data[*].id`, `$..field`).
#[derive(Debug, Clone, PartialEq, Eq)]
enum PathSegment {
    Field(String),
    Index(isize),
    Wildcard,
    RecursiveField(String),
}

/// Compiled JSONPath expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonPathExpr {
    raw: String,
    segments: Vec<PathSegment>,
    is_indefinite: bool,
}

impl JsonPathExpr {
    /// Parses and validates a JSONPath expression starting with `$`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] with `ErrorCode::ConfigError` on invalid syntax.
    pub fn parse(expr: &str) -> Result<Self, AddaxException> {
        let trimmed = expr.trim();
        if trimmed.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "Column index must not be blank",
            ));
        }
        let Some(rest) = trimmed.strip_prefix('$') else {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!("Invalid JsonPath expression [{expr}]: must start with '$'"),
            ));
        };

        let bytes = rest.as_bytes();
        let mut pos = 0;
        let mut segments = Vec::new();
        let mut is_indefinite = false;

        while pos < bytes.len() {
            match bytes[pos] {
                b'.' => {
                    if pos + 1 < bytes.len() && bytes[pos + 1] == b'.' {
                        pos += 2;
                        let start = pos;
                        while pos < bytes.len() && bytes[pos] != b'.' && bytes[pos] != b'[' {
                            pos += 1;
                        }
                        let field = &rest[start..pos];
                        if field.is_empty() {
                            return Err(AddaxException::new(
                                ErrorCode::ConfigError,
                                format!(
                                    "Invalid JsonPath expression [{expr}]: empty recursive field"
                                ),
                            ));
                        }
                        is_indefinite = true;
                        segments.push(PathSegment::RecursiveField(field.to_owned()));
                    } else {
                        pos += 1;
                        let start = pos;
                        while pos < bytes.len() && bytes[pos] != b'.' && bytes[pos] != b'[' {
                            pos += 1;
                        }
                        let field = &rest[start..pos];
                        if field.is_empty() {
                            return Err(AddaxException::new(
                                ErrorCode::ConfigError,
                                format!(
                                    "Invalid JsonPath expression [{expr}]: empty field segment"
                                ),
                            ));
                        }
                        if field == "*" {
                            is_indefinite = true;
                            segments.push(PathSegment::Wildcard);
                        } else {
                            segments.push(PathSegment::Field(field.to_owned()));
                        }
                    }
                }
                b'[' => {
                    pos += 1;
                    let close = rest[pos..].find(']').ok_or_else(|| {
                        AddaxException::new(
                            ErrorCode::ConfigError,
                            format!("Invalid JsonPath expression [{expr}]: unclosed '['"),
                        )
                    })?;
                    let inner = rest[pos..pos + close].trim();
                    pos += close + 1;

                    if inner == "*" {
                        is_indefinite = true;
                        segments.push(PathSegment::Wildcard);
                    } else if (inner.starts_with('\'') && inner.ends_with('\'') && inner.len() >= 2)
                        || (inner.starts_with('"') && inner.ends_with('"') && inner.len() >= 2)
                    {
                        let key = &inner[1..inner.len() - 1];
                        segments.push(PathSegment::Field(key.to_owned()));
                    } else {
                        let idx: isize = inner.parse().map_err(|_| {
                            AddaxException::new(
                                ErrorCode::ConfigError,
                                format!(
                                    "Invalid JsonPath expression [{expr}]: invalid bracket token [{inner}]"
                                ),
                            )
                        })?;
                        segments.push(PathSegment::Index(idx));
                    }
                }
                other => {
                    return Err(AddaxException::new(
                        ErrorCode::ConfigError,
                        format!(
                            "Invalid JsonPath expression [{expr}]: unexpected character '{}'",
                            char::from(other)
                        ),
                    ));
                }
            }
        }

        Ok(Self {
            raw: trimmed.to_owned(),
            segments,
            is_indefinite,
        })
    }

    /// Returns the original trimmed path string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.raw
    }

    /// Returns `true` if the path contains a wildcard (`[*]`) or recursive descent (`..`).
    #[must_use]
    pub const fn is_indefinite(&self) -> bool {
        self.is_indefinite
    }

    /// Evaluates a definite path against `root`, returning `None` if any segment is absent.
    #[must_use]
    pub fn eval_one<'a>(&self, root: &'a Value) -> Option<&'a Value> {
        let mut current = root;
        for seg in &self.segments {
            match seg {
                PathSegment::Field(name) => {
                    current = current.as_object()?.get(name)?;
                }
                PathSegment::Index(idx) => {
                    let arr = current.as_array()?;
                    let resolved = resolve_index(*idx, arr.len())?;
                    current = arr.get(resolved)?;
                }
                PathSegment::Wildcard | PathSegment::RecursiveField(_) => return None,
            }
        }
        Some(current)
    }

    /// Evaluates an indefinite (or array-valued) path against `root`, preserving `None`
    /// placeholders for missing leaf fields (matching Jayway `DEFAULT_PATH_LEAF_TO_NULL`).
    #[must_use]
    pub fn eval_many<'a>(&self, root: &'a Value) -> Vec<Option<&'a Value>> {
        if !self.is_indefinite {
            return match self.eval_one(root) {
                Some(Value::Array(items)) => items.iter().map(Some).collect(),
                Some(other) => vec![Some(other)],
                None => Vec::new(),
            };
        }

        let mut current: Vec<Option<&'a Value>> = vec![Some(root)];
        let last_idx = self.segments.len().saturating_sub(1);

        for (seg_idx, seg) in self.segments.iter().enumerate() {
            let is_leaf = seg_idx == last_idx;
            let mut next = Vec::new();
            for node_opt in current {
                let Some(node) = node_opt else {
                    if is_leaf {
                        next.push(None);
                    }
                    continue;
                };
                match seg {
                    PathSegment::Field(name) => {
                        if let Some(obj) = node.as_object() {
                            if let Some(v) = obj.get(name) {
                                next.push(Some(v));
                            } else if is_leaf {
                                next.push(None);
                            }
                        } else if is_leaf {
                            next.push(None);
                        }
                    }
                    PathSegment::Index(idx) => {
                        if let Some(arr) = node.as_array() {
                            if let Some(resolved) = resolve_index(*idx, arr.len()) {
                                next.push(arr.get(resolved));
                            } else if is_leaf {
                                next.push(None);
                            }
                        } else if is_leaf {
                            next.push(None);
                        }
                    }
                    PathSegment::Wildcard => match node {
                        Value::Array(arr) => {
                            for item in arr {
                                next.push(Some(item));
                            }
                        }
                        Value::Object(map) => {
                            for v in map.values() {
                                next.push(Some(v));
                            }
                        }
                        _ => {}
                    },
                    PathSegment::RecursiveField(name) => {
                        collect_recursive_field(node, name, &mut next);
                    }
                }
            }
            current = next;
        }
        current
    }
}

fn resolve_index(idx: isize, len: usize) -> Option<usize> {
    if idx >= 0 {
        let u = usize::try_from(idx).ok()?;
        (u < len).then_some(u)
    } else {
        let abs = idx.unsigned_abs();
        len.checked_sub(abs)
    }
}

fn collect_recursive_field<'a>(node: &'a Value, name: &str, out: &mut Vec<Option<&'a Value>>) {
    match node {
        Value::Object(map) => {
            if let Some(v) = map.get(name) {
                out.push(Some(v));
            }
            for v in map.values() {
                collect_recursive_field(v, name, out);
            }
        }
        Value::Array(arr) => {
            for item in arr {
                collect_recursive_field(item, name, out);
            }
        }
        _ => {}
    }
}

/// Job-level coordinator mirroring `JsonReader.Job`.
#[derive(Debug, Clone)]
pub struct JsonFileReaderJob {
    origin_config: Configuration,
    paths: Vec<String>,
    source_files: Vec<String>,
}

impl JsonFileReaderJob {
    /// Creates a new `JsonFileReaderJob` wrapping the reader plugin parameter configuration.
    #[must_use]
    pub const fn new(origin_config: Configuration) -> Self {
        Self {
            origin_config,
            paths: Vec::new(),
            source_files: Vec::new(),
        }
    }

    /// Validates `path`, `encoding`, and `column` definitions (including JSONPath syntax).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing or invalid configuration values.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        self.paths = self.parse_paths()?;
        self.validate_encoding()?;
        self.validate_columns()?;
        Ok(())
    }

    /// Discovers source files from configured paths/globs and logs
    /// `"The number of files you will read: [N]"` under logger `"JsonReader$Job"`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on configuration read failure.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let exclude_pattern = self
            .origin_config
            .get_string(EXCLUDE_PATTERN_KEY)
            .map_err(config_err_to_addax)?;
        self.source_files =
            FileHelper::build_source_targets(&self.paths, exclude_pattern.as_deref(), logger);
        logger.info(
            JOB_LOGGER,
            &format!(
                "The number of files you will read: [{}]",
                self.source_files.len()
            ),
        );
        Ok(())
    }

    /// Splits discovered source files into at most `advice_number` task configurations.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] with `ErrorCode::ConfigError` when zero source files were found.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        let split_number = self.source_files.len().min(advice_number.max(1));
        if split_number == 0 {
            let path_display = self
                .origin_config
                .get_string(key::PATH)
                .ok()
                .flatten()
                .unwrap_or_default();
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!("none find path {path_display}"),
            ));
        }

        let grouped = FileHelper::split_source_files(&self.source_files, split_number);
        let mut splits = Vec::with_capacity(grouped.len());
        for files in grouped {
            let mut slice_conf = self.origin_config.clone();
            let json_files = Value::Array(files.into_iter().map(Value::String).collect());
            slice_conf
                .set(key::SOURCE_FILES, json_files)
                .map_err(config_err_to_addax)?;
            splits.push(slice_conf);
        }
        Ok(splits)
    }

    /// Returns the discovered source files after [`Self::prepare`].
    #[must_use]
    pub fn source_files(&self) -> &[String] {
        &self.source_files
    }

    fn parse_paths(&self) -> Result<Vec<String>, AddaxException> {
        let raw_path = self
            .origin_config
            .get(key::PATH)
            .map_err(config_err_to_addax)?;
        let Some(val) = raw_path else {
            return Err(AddaxException::new(
                ErrorCode::RequiredValue,
                "The required item path is not found",
            ));
        };

        if val.is_array() {
            let paths = self
                .origin_config
                .get_string_list(key::PATH)
                .map_err(config_err_to_addax)?;
            if paths.is_empty() {
                return Err(AddaxException::new(
                    ErrorCode::RequiredValue,
                    "The item `path` must be not empty",
                ));
            }
            return Ok(paths);
        }

        let single = self
            .origin_config
            .get_string(key::PATH)
            .map_err(config_err_to_addax)?;
        match single {
            Some(s) if !s.trim().is_empty() => Ok(vec![s]),
            _ => Err(AddaxException::new(
                ErrorCode::RequiredValue,
                "The item `path` must be not empty",
            )),
        }
    }

    fn validate_encoding(&mut self) -> Result<(), AddaxException> {
        let encoding = self
            .origin_config
            .get_string_or(key::ENCODING, constant::DEFAULT_ENCODING)
            .map_err(config_err_to_addax)?;
        if encoding.trim().is_empty() {
            self.origin_config
                .set(
                    key::ENCODING,
                    Value::String(constant::DEFAULT_ENCODING.to_owned()),
                )
                .map_err(config_err_to_addax)?;
        } else {
            let trimmed = encoding.trim().to_owned();
            let _ = resolve_encoding(&trimmed)?;
            self.origin_config
                .set(key::ENCODING, Value::String(trimmed))
                .map_err(config_err_to_addax)?;
        }
        Ok(())
    }

    fn validate_columns(&self) -> Result<(), AddaxException> {
        let columns = self
            .origin_config
            .get_list_configuration(key::COLUMN)
            .map_err(config_err_to_addax)?;
        if columns.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::RequiredValue,
                "The item `column` must be not empty",
            ));
        }

        for col in &columns {
            let type_name = col
                .get_necessary_value(key::TYPE)
                .map_err(config_err_to_addax)?;
            let _ = JsonColumnType::parse(&type_name)?;

            let col_index = col.get_string(key::INDEX).map_err(config_err_to_addax)?;
            let col_value = col.get_string(key::VALUE).map_err(config_err_to_addax)?;

            if col_index.is_none() && col_value.is_none() {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    "Either index or value is required for type configuration",
                ));
            }
            if col_index.is_some() && col_value.is_some() {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    "Both index and value are set, only one is allowed",
                ));
            }
            if let Some(ref idx_expr) = col_index {
                let _ = JsonPathExpr::parse(idx_expr)?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct ColumnPlan {
    col_type: JsonColumnType,
    path: Option<JsonPathExpr>,
    constant: Option<Column>,
    date_format: Option<String>,
}

/// Task-level executor mirroring `JsonReader.Task`.
#[derive(Debug, Clone)]
pub struct JsonFileReaderTask {
    source_files: Vec<String>,
    column_plans: Vec<ColumnPlan>,
    encoding: String,
    compress: Option<String>,
    single_line: bool,
}

impl JsonFileReaderTask {
    /// Initializes a `JsonFileReaderTask` from a split slice configuration, pre-compiling
    /// JSONPath expressions and parsing constant columns once.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing configuration, invalid JSONPath, or unparseable
    /// constant column values.
    pub fn new(slice_config: Configuration) -> Result<Self, AddaxException> {
        let source_files = slice_config
            .get_string_list(key::SOURCE_FILES)
            .map_err(config_err_to_addax)?;
        let encoding = slice_config
            .get_string_or(key::ENCODING, constant::DEFAULT_ENCODING)
            .map_err(config_err_to_addax)?;
        let compress = slice_config
            .get_string(key::COMPRESS)
            .map_err(config_err_to_addax)?;
        let single_line = slice_config
            .get_bool_or(SINGLE_LINE_KEY, true)
            .map_err(config_err_to_addax)?;

        let raw_cols = slice_config
            .get_list_configuration(key::COLUMN)
            .map_err(config_err_to_addax)?;
        let mut column_plans = Vec::with_capacity(raw_cols.len());
        for col in &raw_cols {
            let type_name = col
                .get_necessary_value(key::TYPE)
                .map_err(config_err_to_addax)?;
            let col_type = JsonColumnType::parse(&type_name)?;
            let date_format = col
                .get_string(key::FORMAT)
                .map_err(config_err_to_addax)?
                .filter(|s| !s.trim().is_empty());
            let const_value = col.get_string(key::VALUE).map_err(config_err_to_addax)?;

            if let Some(ref val) = const_value {
                let parsed_const = col_type.parse_str(Some(val), date_format.as_deref())?;
                column_plans.push(ColumnPlan {
                    col_type,
                    path: None,
                    constant: Some(parsed_const),
                    date_format,
                });
            } else {
                let expr = col
                    .get_necessary_value(key::INDEX)
                    .map_err(config_err_to_addax)?;
                let compiled = JsonPathExpr::parse(&expr)?;
                column_plans.push(ColumnPlan {
                    col_type,
                    path: Some(compiled),
                    constant: None,
                    date_format,
                });
            }
        }

        Ok(Self {
            source_files,
            column_plans,
            encoding,
            compress,
            single_line,
        })
    }

    /// Reads all assigned JSON/NDJSON files and emits records to `emitter`.
    ///
    /// Logs `"reading file : [{path}]"` under logger `"JsonReader$Task"` for each file.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on file I/O, decompression, encoding, document-level schema
    /// mismatch (`singleLine: false`), or fatal emitter errors.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        for file_name in &self.source_files {
            logger.info(TASK_LOGGER, &format!("reading file : [{file_name}]"));
            let content = FileHelper::read_file_to_string(
                Path::new(file_name),
                self.compress.as_deref(),
                &self.encoding,
            )?;

            let emitted = if self.single_line {
                self.parse_json_lines(&content, emitter, logger)?
            } else {
                self.parse_json_document(&content, emitter, logger)?
            };

            if emitted == 0 {
                logger.warn(
                    TASK_LOGGER,
                    &format!(
                        "No record was read from the file [{file_name}], check that it holds data and that the indexes match its content"
                    ),
                );
            }
        }
        Ok(())
    }

    fn parse_json_lines(
        &self,
        content: &str,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<usize, AddaxException> {
        let mut emitted = 0usize;
        let mut null_warned = vec![false; self.column_plans.len()];

        for line in content.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let doc: Value = match serde_json::from_str(line) {
                Ok(v) => v,
                Err(err) => {
                    emitter.dirty(None, &format!("Invalid JSON line: {err}"));
                    continue;
                }
            };

            let mut record = Some(DefaultRecord::new());

            for (i, plan) in self.column_plans.iter().enumerate() {
                if let Some(ref constant) = plan.constant {
                    if let Some(rec) = record.as_mut() {
                        rec.add_column(constant.clone());
                    }
                    continue;
                }
                let Some(ref path) = plan.path else {
                    continue;
                };
                let extracted: Option<Value> = if path.is_indefinite() {
                    let matched: Vec<Value> = path
                        .eval_many(&doc)
                        .into_iter()
                        .flatten()
                        .cloned()
                        .collect();
                    Some(Value::Array(matched))
                } else {
                    path.eval_one(&doc).cloned()
                };

                if extracted.is_none() && !null_warned[i] {
                    null_warned[i] = true;
                    logger.warn(
                        TASK_LOGGER,
                        &format!(
                            "The index [{}] matches no value in some records, the column is null there",
                            path.as_str()
                        ),
                    );
                }

                match value_to_column(plan, extracted.as_ref()) {
                    Ok(col) => {
                        if let Some(rec) = record.as_mut() {
                            rec.add_column(col);
                        }
                    }
                    Err(err) => {
                        emitter.dirty(record.take(), err.message());
                        break;
                    }
                }
            }

            if let Some(rec) = record {
                emitter.send(rec)?;
                emitted += 1;
            }
        }

        Ok(emitted)
    }

    fn parse_json_document(
        &self,
        content: &str,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<usize, AddaxException> {
        if content.trim().is_empty() {
            return Ok(0);
        }

        let doc: Value = serde_json::from_str(content).map_err(|err| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("Failed to parse JSON document: {err}"),
            )
        })?;

        let has_indefinite = self
            .column_plans
            .iter()
            .filter_map(|p| p.path.as_ref())
            .any(JsonPathExpr::is_indefinite);

        // Mode A: Root JSON array with per-element definite paths (e.g. `$.id` over `[{"id":1}, ...]`).
        if !has_indefinite && let Value::Array(items) = &doc {
            let mut emitted = 0usize;
            for item in items {
                emitted += usize::from(self.emit_single_value(item, emitter)?);
            }
            return Ok(emitted);
        }

        // Mode B: Root JSON object with definite scalar paths (not returning arrays).
        if !has_indefinite && doc.is_object() {
            let all_non_const_are_arrays = self
                .column_plans
                .iter()
                .filter(|p| p.constant.is_none())
                .all(|p| {
                    p.path
                        .as_ref()
                        .and_then(|path| path.eval_one(&doc))
                        .is_some_and(Value::is_array)
                });
            if !all_non_const_are_arrays {
                return Ok(usize::from(self.emit_single_value(&doc, emitter)?));
            }
        }

        // Mode C: Jayway document array-alignment mode (`$.data[*].field`, `$[*].field`, or array fields).
        let mut columns: Vec<Option<Vec<Option<&Value>>>> =
            Vec::with_capacity(self.column_plans.len());
        let mut counter_path: Option<&str> = None;
        let mut has_document_column = false;
        let mut record_num: Option<usize> = None;

        for plan in &self.column_plans {
            if plan.constant.is_some() {
                columns.push(None);
                continue;
            }
            has_document_column = true;
            let Some(ref path) = plan.path else {
                columns.push(None);
                continue;
            };

            let values = if path.is_indefinite() {
                path.eval_many(&doc)
            } else {
                match path.eval_one(&doc) {
                    Some(Value::Array(arr)) => arr.iter().map(Some).collect(),
                    _ => {
                        return Err(AddaxException::new(
                            ErrorCode::ConfigError,
                            format!(
                                "The index [{}] does not match a json array, when `{SINGLE_LINE_KEY}` is false every index must be a multi-value path such as $.data[*].field",
                                path.as_str()
                            ),
                        ));
                    }
                }
            };

            if values.is_empty() {
                logger.warn(
                    TASK_LOGGER,
                    &format!(
                        "The index [{}] matches no element in the document, the column is null for every record",
                        path.as_str()
                    ),
                );
                columns.push(None);
                continue;
            }

            if values
                .iter()
                .all(|v| v.is_none() || matches!(v, Some(Value::Null)))
            {
                logger.warn(
                    TASK_LOGGER,
                    &format!(
                        "The index [{}] matches only null values in the document",
                        path.as_str()
                    ),
                );
            }

            match record_num {
                None => {
                    counter_path = Some(path.as_str());
                    record_num = Some(values.len());
                }
                Some(expected) if expected != values.len() => {
                    return Err(AddaxException::new(
                        ErrorCode::ConfigError,
                        format!(
                            "The index [{}] matches {expected} elements, but the index [{}] matches {}, when `{SINGLE_LINE_KEY}` is false every index must match the same number of elements",
                            counter_path.unwrap_or_default(),
                            path.as_str(),
                            values.len()
                        ),
                    ));
                }
                Some(_) => {}
            }

            columns.push(Some(values));
        }

        if !has_document_column {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!(
                    "No column reads a json array, when `{SINGLE_LINE_KEY}` is false at least one index must do so, otherwise the number of records is unknown"
                ),
            ));
        }

        let total = record_num.unwrap_or(0);
        let mut emitted = 0usize;
        for row_idx in 0..total {
            let mut record = Some(DefaultRecord::new());

            for (col_idx, plan) in self.column_plans.iter().enumerate() {
                if let Some(ref constant) = plan.constant {
                    if let Some(rec) = record.as_mut() {
                        rec.add_column(constant.clone());
                    }
                    continue;
                }
                let cell = columns[col_idx]
                    .as_ref()
                    .and_then(|vals| vals.get(row_idx).copied().flatten());
                match value_to_column(plan, cell) {
                    Ok(col) => {
                        if let Some(rec) = record.as_mut() {
                            rec.add_column(col);
                        }
                    }
                    Err(err) => {
                        emitter.dirty(record.take(), err.message());
                        break;
                    }
                }
            }

            if let Some(rec) = record {
                emitter.send(rec)?;
                emitted += 1;
            }
        }

        Ok(emitted)
    }

    fn emit_single_value(
        &self,
        item: &Value,
        emitter: &mut dyn RecordEmitter,
    ) -> Result<bool, AddaxException> {
        let mut record = DefaultRecord::new();
        for plan in &self.column_plans {
            if let Some(ref constant) = plan.constant {
                record.add_column(constant.clone());
                continue;
            }
            let val = plan.path.as_ref().and_then(|p| p.eval_one(item));
            match value_to_column(plan, val) {
                Ok(col) => record.add_column(col),
                Err(err) => {
                    emitter.dirty(Some(record), err.message());
                    return Ok(false);
                }
            }
        }
        emitter.send(record)?;
        Ok(true)
    }
}

fn value_to_column(plan: &ColumnPlan, value: Option<&Value>) -> Result<Column, AddaxException> {
    let Some(val) = value else {
        return Ok(plan.col_type.null_column());
    };
    match val {
        Value::Null => Ok(plan.col_type.null_column()),
        Value::Object(_) | Value::Array(_) => {
            let serialized = val.to_string();
            plan.col_type
                .parse_str(Some(&serialized), plan.date_format.as_deref())
        }
        Value::Bool(b) => {
            if plan.col_type == JsonColumnType::Boolean {
                Ok(Column::from_bool(Some(*b)))
            } else {
                let s = b.to_string();
                plan.col_type
                    .parse_str(Some(&s), plan.date_format.as_deref())
            }
        }
        Value::Number(n) => {
            if plan.col_type == JsonColumnType::Long
                && let Some(i) = n.as_i64()
            {
                return Ok(Column::from_i64(Some(i)));
            }
            let s = n.to_string();
            plan.col_type
                .parse_str(Some(&s), plan.date_format.as_deref())
        }
        Value::String(s) => plan
            .col_type
            .parse_str(Some(s), plan.date_format.as_deref()),
    }
}
