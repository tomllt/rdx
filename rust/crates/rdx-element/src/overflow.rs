//! Checked numeric overflow/underflow validators mirroring `com.wgzhao.addax.core.util.OverFlowUtil`.

use std::str::FromStr;
use std::sync::LazyLock;

use num_bigint::BigInt;

use crate::decimal::BigDecimal;
use crate::error::{AddaxError, Result};

static MIN_LONG: LazyLock<BigInt> = LazyLock::new(|| BigInt::from(i64::MIN));
static MAX_LONG: LazyLock<BigInt> = LazyLock::new(|| BigInt::from(i64::MAX));

// Exact Java constants:
// MIN_DOUBLE_POSITIVE = new BigDecimal(String.valueOf(Double.MIN_VALUE)) = 4.9E-324
// MAX_DOUBLE_POSITIVE = new BigDecimal(String.valueOf(Double.MAX_VALUE)) = 1.7976931348623157E308
static MIN_DOUBLE_POSITIVE: LazyLock<BigDecimal> = LazyLock::new(|| {
    // INFALLIBLE: constant valid decimal literal matching Java Double.MIN_VALUE
    BigDecimal::from_str("4.9E-324").expect("valid constant 4.9E-324")
});
static MAX_DOUBLE_POSITIVE: LazyLock<BigDecimal> = LazyLock::new(|| {
    // INFALLIBLE: constant valid decimal literal matching Java Double.MAX_VALUE
    BigDecimal::from_str("1.7976931348623157E308").expect("valid constant 1.7976931348623157E308")
});

/// Returns `true` if `integer` is outside `[i64::MIN, i64::MAX]`.
#[must_use]
pub fn is_long_overflow(integer: &BigInt) -> bool {
    integer > &*MAX_LONG || integer < &*MIN_LONG
}

/// Validates that `integer` fits in signed 64-bit `i64`, otherwise returns `ErrorCode::ConvertOverFlow`.
pub fn validate_long_not_overflow(integer: &BigInt) -> Result<()> {
    if is_long_overflow(integer) {
        return Err(AddaxError::convert_overflow(format!(
            "An overflow occurred when converting {integer} to Long type."
        )));
    }
    Ok(())
}

/// Returns `true` if a non-zero `decimal` has magnitude `< 4.9E-324` or `> 1.7976931348623157E308`.
///
/// Mirrors `OverFlowUtil.isDoubleOverFlow` — note that zero returns `false`, while sub-subnormal
/// non-zero values (such as `1E-325`) return `true` (underflow treated as overflow).
#[must_use]
pub fn is_double_overflow(decimal: &BigDecimal) -> bool {
    if decimal.is_zero() {
        return false;
    }
    let abs = decimal.abs();
    abs < *MIN_DOUBLE_POSITIVE || abs > *MAX_DOUBLE_POSITIVE
}

/// Validates that `decimal` is within Addax's allowed `f64` magnitude range, otherwise returns
/// `ErrorCode::ConvertOverFlow`.
pub fn validate_double_not_overflow(decimal: &BigDecimal) -> Result<()> {
    if is_double_overflow(decimal) {
        return Err(AddaxError::convert_overflow(format!(
            "An overflow occurred when converting {} to Double type.",
            decimal.to_plain_string()
        )));
    }
    Ok(())
}
