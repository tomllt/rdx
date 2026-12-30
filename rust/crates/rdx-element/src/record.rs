//! `Record`, `DefaultRecord`, `TerminateRecord`, and `ClassSize` memory accounting
//! mirroring `com.wgzhao.addax.core.transport.record.*` and `ClassSize.java`.

use std::collections::HashMap;
use std::fmt;

use crate::column::Column;
use crate::error::{AddaxError, Result};

/// 64-bit JVM layout constants mirroring `com.wgzhao.addax.core.util.ClassSize`.
pub mod class_size {
    /// 8-byte alignment helper: `((num + 7) >> 3) << 3`.
    #[must_use]
    pub const fn align(num: usize) -> usize {
        ((num + 7) >> 3) << 3
    }

    /// Reference size on 64-bit JVM (`ClassSize.REFERENCE = 8`).
    pub const REFERENCE: usize = 8;
    /// Object header size (`ClassSize.OBJECT = 16`).
    pub const OBJECT: usize = 2 * REFERENCE;
    /// Array header size (`ClassSize.ARRAY = 24`).
    pub const ARRAY: usize = align(3 * REFERENCE);
    /// `ArrayList` overhead (`ClassSize.ARRAYLIST = 64`).
    pub const ARRAYLIST: usize = align(OBJECT + align(REFERENCE) + align(ARRAY) + 16);
    /// Base memory footprint of an empty `DefaultRecord` (`ClassSize.DEFAULT_RECORD_HEAD = 80`).
    pub const DEFAULT_RECORD_HEAD: usize = align(align(REFERENCE) + ARRAYLIST + 8);
    /// Per-`Column` object header overhead (`ClassSize.COLUMN_HEAD = 24`).
    pub const COLUMN_HEAD: usize = align(2 * REFERENCE + 4);
}

/// Default initial column capacity (`DefaultRecord.RECORD_AVERAGE_COLUMN_NUMBER = 16`).
pub const RECORD_AVERAGE_COLUMN_NUMBER: usize = 16;

/// Ordered row of nullable `Column` cells with exact Addax `byteSize` and `memorySize` accounting,
/// mirroring `com.wgzhao.addax.core.transport.record.DefaultRecord`.
#[derive(Debug, Clone, PartialEq)]
pub struct DefaultRecord {
    /// `Option<Column>` mirrors Java's `List<Column>` where `expandCapacity` pads skipped slots
    /// with `null` references (which contribute `0` to `byte_size` and `memory_size`, whereas
    /// `Some(Column::null_string())` contributes `COLUMN_HEAD = 24` to `memory_size`).
    columns: Vec<Option<Column>>,
    byte_size: usize,
    memory_size: usize,
    meta: Option<HashMap<String, String>>,
}

/// Alias matching `rdx_core::element::Record` in `rust/GLOSSARY.md`.
pub type Record = DefaultRecord;

impl Default for DefaultRecord {
    fn default() -> Self {
        Self::new()
    }
}

impl DefaultRecord {
    /// Creates an empty `DefaultRecord` with `byte_size = 0` and `memory_size = 80`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            columns: Vec::with_capacity(RECORD_AVERAGE_COLUMN_NUMBER),
            byte_size: 0,
            memory_size: class_size::DEFAULT_RECORD_HEAD,
            meta: None,
        }
    }

    /// Appends a `Column` cell to the end of the record (`DefaultRecord.addColumn`).
    pub fn add_column(&mut self, column: Column) {
        self.incr_byte_size(&column);
        self.columns.push(Some(column));
    }

    /// Appends an optional `Column` slot (supporting `None` null-reference slots).
    pub fn add_column_opt(&mut self, column: Option<Column>) {
        if let Some(ref c) = column {
            self.incr_byte_size(c);
        }
        self.columns.push(column);
    }

    /// Returns a reference to the column at `index`, or `None` if out of bounds or a `null` slot.
    /// Never panics on out-of-bounds indices (`DefaultRecord.getColumn`).
    #[must_use]
    pub fn get_column(&self, index: usize) -> Option<&Column> {
        self.columns.get(index).and_then(Option::as_ref)
    }

    /// Returns a mutable reference to the column at `index`, if present.
    #[must_use]
    pub fn get_column_mut(&mut self, index: usize) -> Option<&mut Column> {
        self.columns.get_mut(index).and_then(Option::as_mut)
    }

    /// Sets column at signed index `i` (rejecting negative indices with `IllegalValue`),
    /// padding skipped slots with `None` (`DefaultRecord.setColumn`).
    pub fn set_column_signed(&mut self, index: isize, column: Option<Column>) -> Result<()> {
        if index < 0 {
            return Err(AddaxError::illegal_value(
                "Cannot set a value for a column with an index less than 0",
            ));
        }
        let idx = usize::try_from(index)
            .map_err(|_| AddaxError::illegal_value("Invalid column index"))?;
        self.set_column(idx, column);
        Ok(())
    }

    /// Sets column at `index`, expanding with `None` padding slots if `index >= len`.
    pub fn set_column(&mut self, index: usize, column: Option<Column>) {
        if index >= self.columns.len() {
            self.expand_capacity(index + 1);
        }
        if let Some(old) = self.columns[index].take() {
            self.decr_byte_size(&old);
        }
        if let Some(ref new_col) = column {
            self.incr_byte_size(new_col);
        }
        self.columns[index] = column;
    }

    /// Number of column slots (`DefaultRecord.getColumnNumber`).
    #[must_use]
    pub fn column_number(&self) -> usize {
        self.columns.len()
    }

    /// Sum of `column.byte_size()` across all non-null `Column` slots (`DefaultRecord.getByteSize`).
    #[must_use]
    pub const fn byte_size(&self) -> usize {
        self.byte_size
    }

    /// Total estimated JVM memory footprint (`80 + sum(24 + col.byte_size())`, `DefaultRecord.getMemorySize`).
    #[must_use]
    pub const fn memory_size(&self) -> usize {
        self.memory_size
    }

    /// Returns a slice of all column slots.
    #[must_use]
    pub fn columns(&self) -> &[Option<Column>] {
        &self.columns
    }

    /// Sets optional record metadata (`DefaultRecord.setMeta`), excluded from size accounting and `toString()`.
    pub fn set_meta(&mut self, meta: Option<HashMap<String, String>>) {
        self.meta = meta;
    }

    /// Returns optional record metadata (`DefaultRecord.getMeta`).
    #[must_use]
    pub const fn meta(&self) -> Option<&HashMap<String, String>> {
        self.meta.as_ref()
    }

    /// Serializes the record to JSON (`{"size": N, "data": [...]}`), mirroring `DefaultRecord.toString()`.
    #[must_use]
    pub fn to_json_string(&self) -> String {
        let data: Vec<serde_json::Value> = self
            .columns
            .iter()
            .map(|slot| match slot {
                Some(col) => col.to_json_value(),
                None => serde_json::Value::Null,
            })
            .collect();
        serde_json::json!({
            "size": self.columns.len(),
            "data": data,
        })
        .to_string()
    }

    fn expand_capacity(&mut self, total_size: usize) {
        if total_size > self.columns.len() {
            self.columns.resize(total_size, None);
        }
    }

    fn incr_byte_size(&mut self, col: &Column) {
        let bs = col.byte_size();
        self.byte_size = self.byte_size.saturating_add(bs);
        self.memory_size = self
            .memory_size
            .saturating_add(class_size::COLUMN_HEAD)
            .saturating_add(bs);
    }

    fn decr_byte_size(&mut self, col: &Column) {
        let bs = col.byte_size();
        self.byte_size = self.byte_size.saturating_sub(bs);
        self.memory_size = self
            .memory_size
            .saturating_sub(class_size::COLUMN_HEAD)
            .saturating_sub(bs);
    }
}

impl fmt::Display for DefaultRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_json_string())
    }
}

/// End-of-stream sentinel mirroring `com.wgzhao.addax.core.transport.record.TerminateRecord`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TerminateRecord;

impl TerminateRecord {
    /// Returns the singleton `TerminateRecord` marker.
    #[must_use]
    pub const fn get() -> Self {
        Self
    }

    /// Always `0` (`TerminateRecord.getColumnNumber`).
    #[must_use]
    pub const fn column_number(self) -> usize {
        0
    }

    /// Always `0` (`TerminateRecord.getByteSize`).
    #[must_use]
    pub const fn byte_size(self) -> usize {
        0
    }

    /// Always `0` (`TerminateRecord.getMemorySize`).
    #[must_use]
    pub const fn memory_size(self) -> usize {
        0
    }

    /// Always `None` (`TerminateRecord.getColumn`).
    #[must_use]
    pub const fn get_column(self, _index: usize) -> Option<&'static Column> {
        None
    }
}

/// Transport-layer record item distinguishing live data rows from the `TerminateRecord` sentinel.
#[derive(Debug, Clone, PartialEq)]
pub enum RecordItem {
    /// A regular data row.
    Data(DefaultRecord),
    /// End-of-stream sentinel.
    Terminate(TerminateRecord),
}

impl RecordItem {
    /// Returns `true` if this item is the `TerminateRecord` sentinel.
    #[must_use]
    pub const fn is_terminate(&self) -> bool {
        matches!(self, Self::Terminate(_))
    }

    /// Converts `RecordItem` into `Option<DefaultRecord>` (`Terminate` -> `None`, mirroring
    /// `BufferedRecordExchanger.getFromReader()`).
    #[must_use]
    pub fn into_data(self) -> Option<DefaultRecord> {
        match self {
            Self::Data(r) => Some(r),
            Self::Terminate(_) => None,
        }
    }
}
