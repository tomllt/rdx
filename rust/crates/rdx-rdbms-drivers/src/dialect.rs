//! SQL dialect quoting, placeholder formatting, and SELECT / INSERT / UPSERT SQL builders
//! for MySQL, PostgreSQL, and ClickHouse.

use rdx_core_types::{AddaxException, ErrorCode};

/// Supported RDBMS SQL dialects in `rdx-rdbms-drivers`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SqlDialect {
    /// MySQL / MariaDB dialect (backtick identifiers, `?` placeholders).
    MySql,
    /// PostgreSQL dialect (double-quote identifiers, `$1, $2, ...` placeholders).
    PostgreSql,
    /// ClickHouse dialect (backtick identifiers, `FORMAT JSONEachRow` HTTP transport).
    ClickHouse,
}

impl SqlDialect {
    /// Quotes a single SQL identifier or dot-separated qualified identifier (e.g. `schema.table`).
    ///
    /// Already-quoted segments and wildcard `*` are preserved cleanly; embedded quote characters
    /// are escaped by doubling.
    #[must_use]
    pub fn quote_ident(self, ident: &str) -> String {
        let trimmed = ident.trim();
        if trimmed == "*" {
            return "*".to_string();
        }
        let q = match self {
            Self::MySql | Self::ClickHouse => '`',
            Self::PostgreSql => '"',
        };
        trimmed
            .split('.')
            .map(|part| {
                let p = part.trim();
                if p == "*" {
                    return "*".to_string();
                }
                if p.len() >= 2 && p.starts_with(q) && p.ends_with(q) {
                    return p.to_string();
                }
                let escaped = p.replace(q, &format!("{q}{q}"));
                format!("{q}{escaped}{q}")
            })
            .collect::<Vec<_>>()
            .join(".")
    }

    /// Escapes a SQL string literal by wrapping in single quotes and doubling internal `'`.
    #[must_use]
    pub fn escape_string_literal(value: &str) -> String {
        let escaped = value.replace('\'', "''");
        format!("'{escaped}'")
    }

    /// Formats the positional parameter placeholder list for `column_count` columns.
    ///
    /// - MySQL: `?, ?, ?`
    /// - PostgreSQL: `$1, $2, $3`
    /// - ClickHouse: `FORMAT JSONEachRow`
    #[must_use]
    pub fn format_placeholders(self, column_count: usize) -> String {
        match self {
            Self::MySql => vec!["?"; column_count].join(", "),
            Self::PostgreSql => (1..=column_count)
                .map(|i| format!("${i}"))
                .collect::<Vec<_>>()
                .join(", "),
            Self::ClickHouse => "FORMAT JSONEachRow".to_string(),
        }
    }

    /// Builds a `SELECT` query from table, columns, and optional `WHERE` clause.
    ///
    /// If `columns` is empty or contains only `"*"`, selects `*`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConfigError`] if `table` is blank.
    pub fn build_select_sql(
        self,
        table: &str,
        columns: &[String],
        where_clause: Option<&str>,
    ) -> Result<String, AddaxException> {
        let table_trimmed = table.trim();
        if table_trimmed.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "Table name cannot be empty when building SELECT SQL",
            ));
        }

        let col_list = if columns.is_empty() || (columns.len() == 1 && columns[0].trim() == "*") {
            "*".to_string()
        } else {
            columns
                .iter()
                .map(|c| self.quote_ident(c))
                .collect::<Vec<_>>()
                .join(", ")
        };

        let quoted_table = self.quote_ident(table_trimmed);
        let mut sql = format!("SELECT {col_list} FROM {quoted_table}");
        if let Some(cond) = where_clause.map(str::trim).filter(|s| !s.is_empty()) {
            sql.push_str(" WHERE ");
            sql.push_str(cond);
        }
        Ok(sql)
    }

    /// Builds a write SQL statement according to dialect and Addax `writeMode`.
    ///
    /// Supported `writeMode` values:
    /// - `"insert"` (default):
    ///   - MySQL: `INSERT INTO `t` (`c1`, `c2`) VALUES (?, ?)`
    ///   - PostgreSQL: `INSERT INTO "t" ("c1", "c2") VALUES ($1, $2)`
    ///   - ClickHouse: `INSERT INTO `t` (`c1`, `c2`) FORMAT JSONEachRow`
    /// - `"replace"` (MySQL only): `REPLACE INTO `t` (`c1`, `c2`) VALUES (?, ?)`
    /// - `"update"` / `"update(k1,k2)"`:
    ///   - MySQL: `INSERT INTO `t` (`c1`, `c2`) VALUES (?, ?) ON DUPLICATE KEY UPDATE `c1`=VALUES(`c1`), ...`
    ///   - PostgreSQL: `INSERT INTO "t" ("c1", "c2") VALUES ($1, $2) ON CONFLICT ("k1", "k2") DO UPDATE SET "c2"=EXCLUDED."c2", ...`
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::IllegalValue`] or [`ErrorCode::ConfigError`] for unsupported
    /// write modes, empty table/columns, or PostgreSQL `update` without conflict key columns.
    pub fn build_write_sql(
        self,
        table: &str,
        columns: &[String],
        write_mode: &str,
    ) -> Result<String, AddaxException> {
        let table_trimmed = table.trim();
        if table_trimmed.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "Table name cannot be empty when building write SQL",
            ));
        }
        if columns.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "Columns cannot be empty when building write SQL",
            ));
        }

        let quoted_table = self.quote_ident(table_trimmed);
        let quoted_cols: Vec<String> = columns.iter().map(|c| self.quote_ident(c)).collect();
        let col_list = quoted_cols.join(", ");
        let mode_trimmed = write_mode.trim();
        let mode_lower = mode_trimmed.to_ascii_lowercase();

        match self {
            Self::ClickHouse => {
                if !mode_lower.is_empty() && mode_lower != "insert" {
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!(
                            "ClickHouse writer only supports writeMode 'insert', got [{write_mode}]"
                        ),
                    ));
                }
                Ok(format!(
                    "INSERT INTO {quoted_table} ({col_list}) FORMAT JSONEachRow"
                ))
            }
            Self::MySql => {
                let placeholders = self.format_placeholders(columns.len());
                if mode_lower.is_empty() || mode_lower == "insert" {
                    Ok(format!(
                        "INSERT INTO {quoted_table} ({col_list}) VALUES ({placeholders})"
                    ))
                } else if mode_lower == "replace" {
                    Ok(format!(
                        "REPLACE INTO {quoted_table} ({col_list}) VALUES ({placeholders})"
                    ))
                } else if mode_lower == "update" || mode_lower.starts_with("update(") {
                    let updates = quoted_cols
                        .iter()
                        .map(|c| format!("{c}=VALUES({c})"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    Ok(format!(
                        "INSERT INTO {quoted_table} ({col_list}) VALUES ({placeholders}) ON DUPLICATE KEY UPDATE {updates}"
                    ))
                } else {
                    Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!("Unsupported MySQL writeMode [{write_mode}]"),
                    ))
                }
            }
            Self::PostgreSql => {
                let placeholders = self.format_placeholders(columns.len());
                if mode_lower.is_empty() || mode_lower == "insert" {
                    Ok(format!(
                        "INSERT INTO {quoted_table} ({col_list}) VALUES ({placeholders})"
                    ))
                } else if mode_lower.starts_with("update") {
                    let conflict_keys = parse_conflict_keys(mode_trimmed)?;
                    if conflict_keys.is_empty() {
                        return Err(AddaxException::new(
                            ErrorCode::IllegalValue,
                            format!(
                                "PostgreSQL writeMode [{write_mode}] requires conflict key columns, e.g. update(id)"
                            ),
                        ));
                    }
                    let quoted_keys = conflict_keys
                        .iter()
                        .map(|k| self.quote_ident(k))
                        .collect::<Vec<_>>();
                    let update_cols: Vec<String> = columns
                        .iter()
                        .filter(|c| {
                            !conflict_keys
                                .iter()
                                .any(|k| k.eq_ignore_ascii_case(c.trim()))
                        })
                        .map(|c| {
                            let qc = self.quote_ident(c);
                            format!("{qc}=EXCLUDED.{qc}")
                        })
                        .collect();

                    let conflict_clause = quoted_keys.join(", ");
                    if update_cols.is_empty() {
                        Ok(format!(
                            "INSERT INTO {quoted_table} ({col_list}) VALUES ({placeholders}) ON CONFLICT ({conflict_clause}) DO NOTHING"
                        ))
                    } else {
                        Ok(format!(
                            "INSERT INTO {quoted_table} ({col_list}) VALUES ({placeholders}) ON CONFLICT ({conflict_clause}) DO UPDATE SET {}",
                            update_cols.join(", ")
                        ))
                    }
                } else {
                    Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!(
                            "The writeMode should be insert or update or updateAndInsert, but not : {write_mode}"
                        ),
                    ))
                }
            }
        }
    }
}

fn parse_conflict_keys(write_mode: &str) -> Result<Vec<String>, AddaxException> {
    let Some(open) = write_mode.find('(') else {
        return Ok(Vec::new());
    };
    let Some(close) = write_mode.rfind(')') else {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            format!("Malformed writeMode [{write_mode}]: missing closing ')'"),
        ));
    };
    if close <= open + 1 {
        return Ok(Vec::new());
    }
    let inner = &write_mode[open + 1..close];
    Ok(inner
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect())
}
