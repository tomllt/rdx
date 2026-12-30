//! SQL statement and split-range builders ported from Addax's
//! `SingleTableSplitUtil` and `WriterUtil`.

use rdx_core_types::base::constant;
use rdx_core_types::{AddaxException, ErrorCode};

use crate::db_type::{DataBaseType, build_insert_sql};

/// A single integer split range `[start, end)` or `[start, end]` for `splitPk` parallel reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SplitRange {
    /// Inclusive lower bound (`pk >= start`).
    pub start: i64,
    /// Upper bound (`pk < end` when `include_end == false`, `pk <= end` when `true`).
    pub end: i64,
    /// Whether the upper bound is inclusive (`<=`) or exclusive (`<`).
    pub include_end: bool,
}

impl SplitRange {
    /// Formats this range into a SQL predicate over `column`.
    #[must_use]
    pub fn to_where_clause(self, column: &str) -> String {
        let op = if self.include_end { "<=" } else { "<" };
        format!("{column} >= {} AND {column} {op} {}", self.start, self.end)
    }
}

/// Builds a `SELECT` query from `(columns, table, where_clause)` or returns `query_sql` verbatim
/// when provided.
///
/// Matches `SingleTableSplitUtil.buildQuerySql`.
///
/// # Errors
///
/// Returns [`AddaxException`] (`ConfigError`) if `query_sql` is absent/blank and either
/// `table` is blank or `columns` is empty.
pub fn build_select_sql(
    columns: &[String],
    table: &str,
    where_clause: Option<&str>,
    query_sql: Option<&str>,
) -> Result<String, AddaxException> {
    if let Some(sql) = query_sql.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(sql.to_owned());
    }

    let trimmed_table = table.trim();
    if trimmed_table.is_empty() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "Table name cannot be empty when building SELECT SQL",
        ));
    }
    if columns.is_empty() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "Column list cannot be empty when building SELECT SQL",
        ));
    }

    let cols = columns.join(",");
    match where_clause.map(str::trim).filter(|w| !w.is_empty()) {
        Some(w) => Ok(format!("SELECT {cols} FROM {trimmed_table} WHERE ({w})")),
        None => Ok(format!("SELECT {cols} FROM {trimmed_table} ")),
    }
}

/// Builds `SELECT MIN(split_pk), MAX(split_pk) FROM table [WHERE (where_clause)]`.
///
/// Matches `SingleTableSplitUtil.genPKSql`.
#[must_use]
pub fn build_min_max_sql(split_pk: &str, table: &str, where_clause: Option<&str>) -> String {
    let pk = split_pk.trim();
    let tbl = table.trim();
    match where_clause.map(str::trim).filter(|w| !w.is_empty()) {
        Some(w) => format!("SELECT MIN({pk}), MAX({pk}) FROM {tbl} WHERE ({w})"),
        None => format!("SELECT MIN({pk}), MAX({pk}) FROM {tbl}"),
    }
}

/// Partitions the inclusive integer interval `[min, max]` into up to `advice_num`
/// non-overlapping, gap-free [`SplitRange`] slices.
#[must_use]
pub fn build_split_ranges(min: i64, max: i64, advice_num: usize) -> Vec<SplitRange> {
    if advice_num <= 1 || min >= max {
        return vec![SplitRange {
            start: min,
            end: max,
            include_end: true,
        }];
    }

    let min_wide = i128::from(min);
    let max_wide = i128::from(max);
    let total_points = max_wide - min_wide + 1;
    let target_splits = (advice_num as i128).min(total_points);

    let mut boundaries = Vec::new();
    let mut prev = min_wide;
    for idx in 1..target_splits {
        let point = min_wide + (total_points * idx) / target_splits;
        if point > prev && point <= max_wide {
            boundaries.push(point);
            prev = point;
        }
    }

    if boundaries.is_empty() {
        return vec![SplitRange {
            start: min,
            end: max,
            include_end: true,
        }];
    }

    let mut ranges = Vec::with_capacity(boundaries.len() + 1);
    let mut cursor = min;
    for bound_wide in boundaries {
        let bound = i64::try_from(bound_wide).unwrap_or(max);
        ranges.push(SplitRange {
            start: cursor,
            end: bound,
            include_end: false,
        });
        cursor = bound;
    }
    ranges.push(SplitRange {
        start: cursor,
        end: max,
        include_end: true,
    });
    ranges
}

/// Builds a parameterized write SQL statement for `db_type` and `write_mode`.
///
/// # Errors
///
/// Returns [`AddaxException`] if `columns` is empty or `write_mode` is unsupported.
pub fn build_write_sql(
    write_mode: &str,
    db_type: DataBaseType,
    table: &str,
    columns: &[String],
) -> Result<String, AddaxException> {
    build_insert_sql(db_type, write_mode, table, columns)
}

/// Renders `preSql` / `postSql` templates by replacing `@table` with `table`, skipping
/// blank entries.
///
/// Matches `WriterUtil.renderPreOrPostSqls`.
#[must_use]
pub fn render_pre_or_post_sqls(sqls: &[String], table: &str) -> Vec<String> {
    sqls.iter()
        .filter(|sql| !sql.trim().is_empty())
        .map(|sql| sql.replace(constant::TABLE_NAME_PLACEHOLDER, table))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn select_and_min_max_sql_builders() {
        let cols = vec!["id".to_owned(), "name".to_owned()];
        assert_eq!(
            build_select_sql(&cols, "users", None, None).ok().as_deref(),
            Some("SELECT id,name FROM users ")
        );
        assert_eq!(
            build_select_sql(&cols, "users", Some("id > 0"), None)
                .ok()
                .as_deref(),
            Some("SELECT id,name FROM users WHERE (id > 0)")
        );
        assert_eq!(
            build_select_sql(&[], "", None, Some("SELECT 1"))
                .ok()
                .as_deref(),
            Some("SELECT 1")
        );
        assert!(build_select_sql(&[], "users", None, None).is_err());
        assert!(build_select_sql(&cols, "", None, None).is_err());

        assert_eq!(
            build_min_max_sql("id", "users", None),
            "SELECT MIN(id), MAX(id) FROM users"
        );
        assert_eq!(
            build_min_max_sql("id", "users", Some("active = 1")),
            "SELECT MIN(id), MAX(id) FROM users WHERE (active = 1)"
        );
    }

    #[test]
    fn split_ranges_partition_disjointly_without_gaps() {
        let ranges = build_split_ranges(1, 10, 3);
        assert_eq!(ranges.len(), 3);
        assert_eq!(ranges[0].to_where_clause("id"), "id >= 1 AND id < 4");
        assert_eq!(ranges[1].to_where_clause("id"), "id >= 4 AND id < 7");
        assert_eq!(ranges[2].to_where_clause("id"), "id >= 7 AND id <= 10");

        // Verify every integer 1..=10 matches exactly one range.
        for v in 1..=10 {
            let hits = ranges
                .iter()
                .filter(|r| v >= r.start && if r.include_end { v <= r.end } else { v < r.end })
                .count();
            assert_eq!(hits, 1, "value {v} matched {hits} ranges");
        }

        // Edge case: advice_num > span
        let tiny = build_split_ranges(5, 7, 10);
        assert_eq!(tiny.len(), 3);
        for v in 5..=7 {
            let hits = tiny
                .iter()
                .filter(|r| v >= r.start && if r.include_end { v <= r.end } else { v < r.end })
                .count();
            assert_eq!(hits, 1);
        }

        // Edge case: min == max or advice_num == 1
        assert_eq!(
            build_split_ranges(42, 42, 4),
            vec![SplitRange {
                start: 42,
                end: 42,
                include_end: true
            }]
        );
        assert_eq!(
            build_split_ranges(1, 100, 1),
            vec![SplitRange {
                start: 1,
                end: 100,
                include_end: true
            }]
        );
    }

    #[test]
    fn render_pre_or_post_sql_replaces_table_placeholder() {
        let sqls = vec![
            "DELETE FROM @table".to_owned(),
            "   ".to_owned(),
            "ANALYZE @table".to_owned(),
        ];
        assert_eq!(
            render_pre_or_post_sqls(&sqls, "events_01"),
            vec!["DELETE FROM events_01", "ANALYZE events_01"]
        );
    }
}
