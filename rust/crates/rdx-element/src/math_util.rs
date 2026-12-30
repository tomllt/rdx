//! Exact decimal math utilities mirroring `com.wgzhao.addax.core.util.MathUtil`.

use std::str::FromStr;

use crate::decimal::BigDecimal;
use crate::error::{AddaxError, Result};

/// Default division scale (`MathUtil.DEF_DIV_SCALE = 2`).
pub const DEF_DIV_SCALE: i32 = 2;

/// Exact addition of optional `BigDecimal` values (`None` treated as `0`).
#[must_use]
pub fn add(v1: Option<&BigDecimal>, v2: Option<&BigDecimal>) -> BigDecimal {
    let zero = BigDecimal::zero();
    v1.unwrap_or(&zero).add_exact(v2.unwrap_or(&zero))
}

/// Exact subtraction of optional `BigDecimal` values (`None` treated as `0`).
#[must_use]
pub fn subtract(v1: Option<&BigDecimal>, v2: Option<&BigDecimal>) -> BigDecimal {
    let zero = BigDecimal::zero();
    v1.unwrap_or(&zero).sub_exact(v2.unwrap_or(&zero))
}

/// Exact multiplication of optional `BigDecimal` values (`None` treated as `1`).
#[must_use]
pub fn multiply(v1: Option<&BigDecimal>, v2: Option<&BigDecimal>) -> BigDecimal {
    let one = BigDecimal::one();
    v1.unwrap_or(&one).mul_exact(v2.unwrap_or(&one))
}

/// Integer power of an optional `BigDecimal` (`None` treated as `1`).
pub fn pow(v1: Option<&BigDecimal>, exp: i32) -> Result<BigDecimal> {
    let one = BigDecimal::one();
    v1.unwrap_or(&one).pow_exact(exp)
}

/// Division with default scale `2` and `RoundingMode.HALF_UP`.
pub fn divide(v1: &BigDecimal, v2: &BigDecimal) -> Result<BigDecimal> {
    v1.div_half_up(v2, DEF_DIV_SCALE)
}

/// Division with explicit scale and `RoundingMode.HALF_UP` (`v1 == None` -> `0`, `v2 == None` -> `1`).
pub fn divide_with_scale(
    v1: Option<&BigDecimal>,
    v2: Option<&BigDecimal>,
    scale: i32,
) -> Result<BigDecimal> {
    let Some(lhs) = v1 else {
        return Ok(BigDecimal::zero());
    };
    let one = BigDecimal::one();
    let rhs = v2.unwrap_or(&one);
    lhs.div_half_up(rhs, scale)
}

/// Remainder (`BigDecimal.divideAndRemainder(v2)[1]`, `v1 == None` -> `0`, `v2 == None` -> `1`).
pub fn mod_decimal(v1: Option<&BigDecimal>, v2: Option<&BigDecimal>) -> Result<BigDecimal> {
    let Some(lhs) = v1 else {
        return Ok(BigDecimal::zero());
    };
    let one = BigDecimal::one();
    let rhs = v2.unwrap_or(&one);
    if rhs.is_zero() {
        return Err(AddaxError::illegal_value("The divisor cannot be zero."));
    }
    lhs.rem_exact(rhs)
}

/// Exact string addition (`None` or blank treated as `"0"`).
pub fn add_str(v1: Option<&str>, v2: Option<&str>) -> Result<String> {
    let s1 = v1.map(str::trim).filter(|s| !s.is_empty()).unwrap_or("0");
    let s2 = v2.map(str::trim).filter(|s| !s.is_empty()).unwrap_or("0");
    let b1 = BigDecimal::from_str(s1)?;
    let b2 = BigDecimal::from_str(s2)?;
    Ok(add(Some(&b1), Some(&b2)).to_string())
}

/// Exact string subtraction (`None` or blank treated as `"0"`).
pub fn subtract_str(v1: Option<&str>, v2: Option<&str>) -> Result<String> {
    let s1 = v1.map(str::trim).filter(|s| !s.is_empty()).unwrap_or("0");
    let s2 = v2.map(str::trim).filter(|s| !s.is_empty()).unwrap_or("0");
    let b1 = BigDecimal::from_str(s1)?;
    let b2 = BigDecimal::from_str(s2)?;
    Ok(subtract(Some(&b1), Some(&b2)).to_string())
}

/// Exact string multiplication (`None` or blank treated as `"1"`).
pub fn multiply_str(v1: Option<&str>, v2: Option<&str>) -> Result<String> {
    let s1 = v1.map(str::trim).filter(|s| !s.is_empty()).unwrap_or("1");
    let s2 = v2.map(str::trim).filter(|s| !s.is_empty()).unwrap_or("1");
    let b1 = BigDecimal::from_str(s1)?;
    let b2 = BigDecimal::from_str(s2)?;
    Ok(multiply(Some(&b1), Some(&b2)).to_string())
}

/// Exact string power (`v1` blank -> `"1"`, `v2` blank -> `"0"`).
pub fn pow_str(v1: Option<&str>, v2: Option<&str>) -> Result<String> {
    let s1 = v1.map(str::trim).filter(|s| !s.is_empty()).unwrap_or("1");
    let s2 = v2.map(str::trim).filter(|s| !s.is_empty()).unwrap_or("0");
    let b1 = BigDecimal::from_str(s1)?;
    let exp = s2
        .parse::<i32>()
        .map_err(|_| AddaxError::runtime_error(format!("For input string: \"{s2}\"")))?;
    Ok(pow(Some(&b1), exp)?.to_string())
}

/// String division with default scale `2`.
pub fn divide_str(v1: Option<&str>, v2: Option<&str>) -> Result<String> {
    divide_str_with_scale(v1, v2, DEF_DIV_SCALE)
}

/// String division with explicit scale and `RoundingMode.HALF_UP`.
pub fn divide_str_with_scale(v1: Option<&str>, v2: Option<&str>, scale: i32) -> Result<String> {
    let Some(s1) = v1 else {
        return Ok("0".to_string());
    };
    let s2 = v2.unwrap_or("1");
    let b1 = BigDecimal::from_str(s1.trim())?;
    let b2 = BigDecimal::from_str(s2.trim())?;
    Ok(divide_with_scale(Some(&b1), Some(&b2), scale)?.to_string())
}

/// String remainder (`BigDecimal.divideAndRemainder(b2)[1]`).
pub fn mod_str(v1: Option<&str>, v2: Option<&str>) -> Result<String> {
    let Some(s1) = v1 else {
        return Ok("0".to_string());
    };
    let s2 = v2.unwrap_or("1");
    let b1 = BigDecimal::from_str(s1.trim())?;
    let b2 = BigDecimal::from_str(s2.trim())?;
    Ok(b1.rem_exact(&b2)?.to_string())
}

/// Sum of a slice of optional `BigDecimal` values (ignoring `None`).
#[must_use]
pub fn sum(values: &[Option<BigDecimal>]) -> BigDecimal {
    let mut acc = BigDecimal::zero();
    for val in values.iter().flatten() {
        acc = acc.add_exact(val);
    }
    acc
}

/// Average of a slice of optional `BigDecimal` values using default division scale `2`.
pub fn avg(values: &[Option<BigDecimal>]) -> Result<BigDecimal> {
    if values.is_empty() {
        return Ok(BigDecimal::zero());
    }
    let total = sum(values);
    let count = BigDecimal::from(i64::try_from(values.len()).unwrap_or(i64::MAX));
    divide(&total, &count)
}

/// Maximum of a slice of `BigDecimal` values, returning `None` if empty.
#[must_use]
pub fn max_slice(values: &[BigDecimal]) -> Option<BigDecimal> {
    values.iter().max().cloned()
}

/// Minimum of a slice of `BigDecimal` values, returning `None` if empty.
#[must_use]
pub fn min_slice(values: &[BigDecimal]) -> Option<BigDecimal> {
    values.iter().min().cloned()
}
