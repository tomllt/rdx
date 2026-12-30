//! Sensitive-field masking mirroring `Engine.filterJobConfiguration` and
//! `Engine.filterSensitiveConfiguration`.

use serde_json::Value;

use crate::configuration::Configuration;
use crate::error::{ConfigError, Result};

const MASK_VALUE: &str = "*****";

/// Masks sensitive string leaf fields in place within `configuration`.
///
/// Matches any flattened leaf key ending case-insensitively with `"password"`,
/// `"accessKey"`, or `"token"` whose value is a JSON string, replacing it with `"*****"`.
/// Non-string values (numbers, booleans, nulls) and array-of-string leaves (whose key
/// ends with `"[0]"`) are left untouched, matching `Engine.filterSensitiveConfiguration`.
pub fn filter_sensitive_configuration(configuration: &mut Configuration) -> Result<()> {
    let keys = configuration.get_keys();
    for key in keys {
        if is_sensitive_key(&key) && matches!(configuration.get(&key)?, Some(Value::String(_))) {
            let _ = configuration.set(&key, Value::String(MASK_VALUE.to_string()))?;
        }
    }
    Ok(())
}

/// Clones the `"job"` subtree of `configuration`, masks sensitive string fields inside
/// `"job.content"` via [`filter_sensitive_configuration`], and returns the `beautify()`
/// formatted JSON string.
///
/// Mirrors `Engine.filterJobConfiguration`.
pub fn filter_job_configuration(configuration: &Configuration) -> Result<String> {
    let mut job_conf = configuration
        .get_configuration("job")?
        .ok_or_else(|| ConfigError::required_value("The configuration item 'job' is required"))?;

    if let Some(mut job_content) = job_conf.get_configuration("content")? {
        filter_sensitive_configuration(&mut job_content)?;
        let _ = job_conf.set_configuration("content", &job_content)?;
    }

    Ok(job_conf.beautify())
}

fn is_sensitive_key(key: &str) -> bool {
    ends_with_ignore_ascii_case(key, "password")
        || ends_with_ignore_ascii_case(key, "accessKey")
        || ends_with_ignore_ascii_case(key, "token")
}

fn ends_with_ignore_ascii_case(haystack: &str, suffix: &str) -> bool {
    if haystack.len() < suffix.len() {
        return false;
    }
    let start = haystack.len() - suffix.len();
    haystack.is_char_boundary(start) && haystack[start..].eq_ignore_ascii_case(suffix)
}
