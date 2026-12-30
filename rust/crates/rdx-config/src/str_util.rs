//! String, byte-size formatting, CLI `-p` parsing, and `${var}` substitution utilities
//! mirroring `com.wgzhao.addax.core.util.StrUtil`.

use std::collections::HashMap;
use std::sync::OnceLock;

use regex::{Captures, Regex};

use crate::error::{ConfigError, Result};

const KB_IN_BYTES: i64 = 1024;
const MB_IN_BYTES: i64 = 1024 * KB_IN_BYTES;
const GB_IN_BYTES: i64 = 1024 * MB_IN_BYTES;
const TB_IN_BYTES: i64 = 1024 * GB_IN_BYTES;

fn variable_pattern() -> &'static Regex {
    static PATTERN: OnceLock<Regex> = OnceLock::new();
    PATTERN.get_or_init(|| {
        // INFALLIBLE: static ASCII regex pattern verified at compile/test time.
        // `(?-u)` ensures `\w` matches strictly ASCII `[a-zA-Z0-9_]`, matching Java `Pattern`.
        Regex::new(r"(?-u)(\$)\{?(\w+)\}?").expect("valid static variable regex")
    })
}

/// Namespace struct mirroring Java `StrUtil` static utility methods.
pub struct StrUtil;

impl StrUtil {
    /// Formats a byte count into human-readable `B` / `KB` / `MB` / `GB` / `TB` strings,
    /// matching `StrUtil.stringify(long)`.
    #[must_use]
    pub fn stringify(byte_number: i64) -> String {
        if byte_number / TB_IN_BYTES > 0 {
            format!("{:.2}TB", byte_number as f64 / TB_IN_BYTES as f64)
        } else if byte_number / GB_IN_BYTES > 0 {
            format!("{:.2}GB", byte_number as f64 / GB_IN_BYTES as f64)
        } else if byte_number / MB_IN_BYTES > 0 {
            format!("{:.2}MB", byte_number as f64 / MB_IN_BYTES as f64)
        } else if byte_number / KB_IN_BYTES > 0 {
            format!("{:.2}KB", byte_number as f64 / KB_IN_BYTES as f64)
        } else {
            format!("{byte_number}B")
        }
    }

    /// Replaces `${var}` / `$var` placeholders using process environment variables.
    ///
    /// Unresolved or blank variables are preserved verbatim.
    #[must_use]
    pub fn replace_variable(param: &str) -> String {
        Self::replace_variable_with_lookup(param, |var| std::env::var(var).ok())
    }

    /// Replaces `${var}` / `$var` placeholders with CLI `-p` properties taking precedence
    /// over OS environment variables.
    ///
    /// If a property is absent or blank (whitespace-only), falls back to the environment
    /// variable; if still absent or blank, preserves the original placeholder verbatim.
    #[must_use]
    pub fn replace_variable_with_props(param: &str, props: &HashMap<String, String>) -> String {
        Self::replace_variable_with_lookup(param, |var| {
            if let Some(val) = props.get(var).filter(|v| !v.trim().is_empty()) {
                return Some(val.clone());
            }
            std::env::var(var).ok()
        })
    }

    /// Replaces `${var}` / `$var` placeholders using only the supplied property map
    /// (mirroring Java `System.getProperty` without OS environment fallback).
    #[must_use]
    pub fn replace_variable_props_only(param: &str, props: &HashMap<String, String>) -> String {
        Self::replace_variable_with_lookup(param, |var| props.get(var).cloned())
    }

    /// Replaces `${var}` / `$var` placeholders using an arbitrary lookup function.
    ///
    /// Matches Java `Pattern.compile("(\\$)\\{?(\\w+)\\}?")` (ASCII `\w` only).
    /// When `lookup(variable)` returns `None` or a whitespace-only string, the matched
    /// placeholder is preserved verbatim.
    #[must_use]
    pub fn replace_variable_with_lookup<F>(param: &str, lookup: F) -> String
    where
        F: Fn(&str) -> Option<String>,
    {
        variable_pattern()
            .replace_all(param, |caps: &Captures<'_>| {
                let full_match = caps.get(0).map_or("", |m| m.as_str());
                let variable = caps.get(2).map_or("", |m| m.as_str());
                match lookup(variable) {
                    Some(value) if !value.trim().is_empty() => value,
                    _ => full_match.to_string(),
                }
            })
            .into_owned()
    }

    /// Parses Addax CLI `-p` / `--params` strings such as `"-Dk1=v1 -Dk2='hello world'"`
    /// into a `HashMap<String, String>`.
    ///
    /// Supports single-quoted and double-quoted segments, backslash escapes outside single
    /// quotes, and later `-Dkey=value` entries overriding earlier ones. Non-`-D` tokens are
    /// ignored.
    #[must_use]
    pub fn parse_cli_params(params: &str) -> HashMap<String, String> {
        let mut map = HashMap::new();
        for token in split_shell_words(params) {
            let Some(rest) = token.strip_prefix("-D") else {
                continue;
            };
            let Some((key, value)) = rest.split_once('=') else {
                continue;
            };
            if !key.is_empty() {
                map.insert(key.to_string(), value.to_string());
            }
        }
        map
    }

    /// Compresses the middle of `s` to `head + "..." + tail` when
    /// `head_length + tail_length < s.chars().count()`.
    ///
    /// Mirrors `StrUtil.compressMiddle(String, int, int)`.
    pub fn compress_middle(s: &str, head_length: usize, tail_length: usize) -> Result<String> {
        if head_length == 0 {
            return Err(ConfigError::illegal_value(
                "Head length must be larger than 0",
            ));
        }
        if tail_length == 0 {
            return Err(ConfigError::illegal_value(
                "Tail length must be larger than 0",
            ));
        }

        let chars: Vec<char> = s.chars().collect();
        if head_length.saturating_add(tail_length) >= chars.len() {
            return Ok(s.to_string());
        }

        let head: String = chars[..head_length].iter().collect();
        let tail: String = chars[chars.len() - tail_length..].iter().collect();
        Ok(format!("{head}...{tail}"))
    }
}

/// Splits a shell-like parameter string into tokens, respecting single/double quotes and
/// backslash escapes.
fn split_shell_words(input: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut in_token = false;
    let mut in_single = false;
    let mut in_double = false;
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        if in_single {
            if ch == '\'' {
                in_single = false;
            } else {
                current.push(ch);
            }
        } else if in_double {
            if ch == '"' {
                in_double = false;
            } else if ch == '\\' {
                match chars.peek() {
                    Some(&next) if matches!(next, '"' | '\\' | '$' | '`') => {
                        chars.next();
                        current.push(next);
                    }
                    _ => current.push(ch),
                }
            } else {
                current.push(ch);
            }
        } else {
            match ch {
                '\'' => {
                    in_single = true;
                    in_token = true;
                }
                '"' => {
                    in_double = true;
                    in_token = true;
                }
                '\\' => {
                    in_token = true;
                    if let Some(next) = chars.next() {
                        current.push(next);
                    }
                }
                c if c.is_whitespace() => {
                    if in_token {
                        tokens.push(std::mem::take(&mut current));
                        in_token = false;
                    }
                }
                other => {
                    in_token = true;
                    current.push(other);
                }
            }
        }
    }

    if in_token {
        tokens.push(current);
    }

    tokens
}
