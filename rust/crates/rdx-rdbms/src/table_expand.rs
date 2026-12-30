//! Table name range expansion ported from `com.wgzhao.addax.rdbms.util.TableExpandUtil`.
//!
//! Supports comma-separated lists and Addax bracket range syntax such as:
//! - `table_[0-3]` -> `["table_0", "table_1", "table_2", "table_3"]`
//! - `table_[00-02]` -> `["table_00", "table_01", "table_02"]`
//! - `schema.t_[1-2]_bak` -> `["schema.t_1_bak", "schema.t_2_bak"]`

use crate::db_type::DataBaseType;

/// Utility for expanding Addax table name patterns into concrete table names.
pub struct TableExpandUtil;

impl TableExpandUtil {
    /// Expands a single table pattern string (which may contain comma-separated entries
    /// and/or `[start-end]` numeric ranges) into concrete table names.
    ///
    /// Matches `TableExpandUtil.splitTables(String)`.
    #[must_use]
    pub fn expand_table_name(tables: &str) -> Vec<String> {
        let mut expanded = Vec::new();
        for part in tables.split(',') {
            let trimmed = part.trim();
            if let Some(mut names) = try_expand_single_range(trimmed) {
                expanded.append(&mut names);
            } else {
                expanded.push(trimmed.to_owned());
            }
        }
        expanded
    }

    /// Expands a list of table patterns based on database dialect.
    ///
    /// Preserves SQL Server bracket-quoted table names starting with `[` verbatim
    /// because they may legally contain commas.
    /// Matches `TableExpandUtil.expandTableConf(DataBaseType, List<String>)`.
    #[must_use]
    pub fn expand_table_conf(db_type: DataBaseType, tables: &[String]) -> Vec<String> {
        let mut result = Vec::new();
        for table in tables {
            if db_type == DataBaseType::SqlServer && table.starts_with('[') {
                result.push(table.clone());
            } else {
                result.extend(Self::expand_table_name(table));
            }
        }
        result
    }
}

/// Parses `(\w+\.)?(\w+)\[(\d+)-(\d+)\](.*)` without external regex dependencies.
fn try_expand_single_range(input: &str) -> Option<Vec<String>> {
    let open = input.find('[')?;
    let close_rel = input[open + 1..].find(']')?;
    let close = open + 1 + close_rel;

    let prefix = &input[..open];
    let range_body = &input[open + 1..close];
    let suffix = input[close + 1..].trim();

    if !is_valid_prefix(prefix) {
        return None;
    }

    let (raw_start, raw_end) = range_body.split_once('-')?;
    if raw_start.is_empty()
        || raw_end.is_empty()
        || !raw_start.bytes().all(|b| b.is_ascii_digit())
        || !raw_end.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }

    let mut start_num: usize = raw_start.parse().ok()?;
    let mut end_num: usize = raw_end.parse().ok()?;
    let mut start_str = raw_start;

    if start_num > end_num {
        std::mem::swap(&mut start_num, &mut end_num);
        start_str = raw_end;
    }

    let zero_pad = start_str.starts_with('0');
    let pad_width = start_str.len();

    let mut out = Vec::with_capacity(end_num.saturating_sub(start_num).saturating_add(1));
    for k in start_num..=end_num {
        if zero_pad {
            out.push(format!("{prefix}{k:0pad_width$}{suffix}"));
        } else {
            out.push(format!("{prefix}{k}{suffix}"));
        }
    }
    Some(out)
}

fn is_valid_prefix(prefix: &str) -> bool {
    if prefix.is_empty() {
        return false;
    }
    match prefix.split_once('.') {
        Some((schema, table)) => {
            !schema.is_empty()
                && !table.is_empty()
                && schema.bytes().all(is_word_byte)
                && table.bytes().all(is_word_byte)
        }
        None => prefix.bytes().all(is_word_byte),
    }
}

const fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expand_simple_and_zero_padded_ranges() {
        assert_eq!(
            TableExpandUtil::expand_table_name("table_[0-3]"),
            vec!["table_0", "table_1", "table_2", "table_3"]
        );
        assert_eq!(
            TableExpandUtil::expand_table_name("table_[00-02]"),
            vec!["table_00", "table_01", "table_02"]
        );
        assert_eq!(
            TableExpandUtil::expand_table_name("db.orders_[01-03]_bak"),
            vec!["db.orders_01_bak", "db.orders_02_bak", "db.orders_03_bak"]
        );
    }

    #[test]
    fn expand_reversed_comma_and_plain_names() {
        assert_eq!(
            TableExpandUtil::expand_table_name("t_[3-1]"),
            vec!["t_1", "t_2", "t_3"]
        );
        assert_eq!(
            TableExpandUtil::expand_table_name("alpha, t_[0-1], beta"),
            vec!["alpha", "t_0", "t_1", "beta"]
        );
        assert_eq!(
            TableExpandUtil::expand_table_name("plain_table"),
            vec!["plain_table"]
        );
        assert_eq!(
            TableExpandUtil::expand_table_name("not_a_range_[abc]"),
            vec!["not_a_range_[abc]"]
        );
    }

    #[test]
    fn expand_table_conf_respects_sqlserver_brackets() {
        let input = vec!["[my,table]".to_owned(), "t_[0-1]".to_owned()];
        assert_eq!(
            TableExpandUtil::expand_table_conf(DataBaseType::SqlServer, &input),
            vec!["[my,table]", "t_0", "t_1"]
        );
        assert_eq!(
            TableExpandUtil::expand_table_conf(DataBaseType::SQLite, &input),
            vec!["[my", "table]", "t_0", "t_1"]
        );
    }
}
