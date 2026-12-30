//! Arbitrary-precision decimal type mirroring Java `java.math.BigDecimal`.
//!
//! Backed by `num_bigint::BigInt` and an `i64` scale (`value = int_val * 10^(-scale)`),
//! supporting the full exponent range needed by Addax's `OverFlowUtil` (`4.9E-324` to
//! `1.7976931348623157E308`) and exact `MathUtil` / `dx_map` arithmetic with `HALF_UP` rounding.

use std::cmp::Ordering;
use std::fmt;
use std::str::FromStr;

use num_bigint::{BigInt, Sign};
use num_traits::{Signed, ToPrimitive, Zero};

use crate::error::{AddaxError, Result};

/// Arbitrary-precision decimal value `int_val * 10^(-scale)`, matching `java.math.BigDecimal`.
#[derive(Debug, Clone)]
pub struct BigDecimal {
    int_val: BigInt,
    scale: i64,
}

impl BigDecimal {
    /// Creates a `BigDecimal` from an unscaled `BigInt` and decimal scale (`int_val * 10^(-scale)`).
    #[must_use]
    pub const fn new(int_val: BigInt, scale: i64) -> Self {
        Self { int_val, scale }
    }

    /// Returns `0` with scale `0`.
    #[must_use]
    pub fn zero() -> Self {
        Self {
            int_val: BigInt::zero(),
            scale: 0,
        }
    }

    /// Returns `1` with scale `0`.
    #[must_use]
    pub fn one() -> Self {
        Self {
            int_val: BigInt::from(1),
            scale: 0,
        }
    }

    /// Returns the unscaled integer value.
    #[must_use]
    pub const fn int_val(&self) -> &BigInt {
        &self.int_val
    }

    /// Returns the decimal scale (`value = int_val * 10^(-scale)`).
    #[must_use]
    pub const fn scale(&self) -> i64 {
        self.scale
    }

    /// Returns true if the numeric value is zero.
    #[must_use]
    pub fn is_zero(&self) -> bool {
        self.int_val.is_zero()
    }

    /// Returns the signum (`-1`, `0`, or `1`).
    #[must_use]
    pub fn signum(&self) -> i8 {
        match self.int_val.sign() {
            Sign::Minus => -1,
            Sign::NoSign => 0,
            Sign::Plus => 1,
        }
    }

    /// Returns the absolute value, preserving scale.
    #[must_use]
    pub fn abs(&self) -> Self {
        Self {
            int_val: self.int_val.abs(),
            scale: self.scale,
        }
    }

    /// Truncates the fractional part toward zero, matching `java.math.BigDecimal.toBigInteger()`.
    #[must_use]
    pub fn to_big_int(&self) -> BigInt {
        if self.int_val.is_zero() {
            return BigInt::zero();
        }
        if self.scale == 0 {
            self.int_val.clone()
        } else if self.scale > 0 {
            let divisor = pow10(self.scale.unsigned_abs());
            &self.int_val / divisor
        } else {
            let factor = pow10(self.scale.unsigned_abs());
            &self.int_val * factor
        }
    }

    /// Converts to `i64` by truncating toward zero, matching `BigDecimal.longValue()` for in-range values.
    #[must_use]
    pub fn to_i64_trunc(&self) -> Option<i64> {
        self.to_big_int().to_i64()
    }

    /// Converts to `f64`, matching `BigDecimal.doubleValue()`.
    #[must_use]
    pub fn to_f64(&self) -> f64 {
        if self.int_val.is_zero() {
            return 0.0;
        }
        let s = self.to_string();
        s.parse::<f64>().unwrap_or_else(|_| {
            if self.int_val.is_negative() {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            }
        })
    }

    /// Exact addition matching `BigDecimal.add(BigDecimal)` (`scale = max(self.scale, rhs.scale)`).
    #[must_use]
    pub fn add_exact(&self, rhs: &Self) -> Self {
        let target_scale = self.scale.max(rhs.scale);
        let a = scale_up(&self.int_val, target_scale - self.scale);
        let b = scale_up(&rhs.int_val, target_scale - rhs.scale);
        Self {
            int_val: a + b,
            scale: target_scale,
        }
    }

    /// Exact subtraction matching `BigDecimal.subtract(BigDecimal)` (`scale = max(self.scale, rhs.scale)`).
    #[must_use]
    pub fn sub_exact(&self, rhs: &Self) -> Self {
        let target_scale = self.scale.max(rhs.scale);
        let a = scale_up(&self.int_val, target_scale - self.scale);
        let b = scale_up(&rhs.int_val, target_scale - rhs.scale);
        Self {
            int_val: a - b,
            scale: target_scale,
        }
    }

    /// Exact multiplication matching `BigDecimal.multiply(BigDecimal)` (`scale = self.scale + rhs.scale`).
    #[must_use]
    pub fn mul_exact(&self, rhs: &Self) -> Self {
        Self {
            int_val: &self.int_val * &rhs.int_val,
            scale: self.scale.saturating_add(rhs.scale),
        }
    }

    /// Division with explicit scale and `RoundingMode.HALF_UP`, matching
    /// `BigDecimal.divide(BigDecimal, int scale, RoundingMode.HALF_UP)`.
    pub fn div_half_up(&self, rhs: &Self, scale: i32) -> Result<Self> {
        if rhs.is_zero() {
            return Err(AddaxError::illegal_value("The divisor cannot be zero."));
        }
        if scale < 0 {
            return Err(AddaxError::illegal_value(
                "The scale cannot be less than zero.",
            ));
        }

        let target_scale = i64::from(scale);
        if self.is_zero() {
            return Ok(Self {
                int_val: BigInt::zero(),
                scale: target_scale,
            });
        }

        // Compute round_half_up((self / rhs) * 10^target_scale)
        // = round_half_up((m1 / m2) * 10^(s2 - s1 + target_scale))
        let shift = rhs.scale - self.scale + target_scale;
        let (num, den) = if shift >= 0 {
            (
                &self.int_val * pow10(shift.unsigned_abs()),
                rhs.int_val.clone(),
            )
        } else {
            (
                self.int_val.clone(),
                &rhs.int_val * pow10(shift.unsigned_abs()),
            )
        };

        let is_negative = (num.sign() == Sign::Minus) ^ (den.sign() == Sign::Minus);
        let abs_num = num.abs();
        let abs_den = den.abs();

        let quot = &abs_num / &abs_den;
        let rem = &abs_num % &abs_den;
        let twice_rem = &rem << 1;

        let rounded_abs = if twice_rem >= abs_den {
            quot + BigInt::from(1)
        } else {
            quot
        };

        let signed_val = if is_negative && !rounded_abs.is_zero() {
            -rounded_abs
        } else {
            rounded_abs
        };

        Ok(Self {
            int_val: signed_val,
            scale: target_scale,
        })
    }

    /// Remainder matching `BigDecimal.divideAndRemainder(BigDecimal)[1]`.
    pub fn rem_exact(&self, rhs: &Self) -> Result<Self> {
        if rhs.is_zero() {
            return Err(AddaxError::illegal_value("Division by zero"));
        }
        let target_scale = self.scale.max(rhs.scale);
        let a = scale_up(&self.int_val, target_scale - self.scale);
        let b = scale_up(&rhs.int_val, target_scale - rhs.scale);
        Ok(Self {
            int_val: a % b,
            scale: target_scale,
        })
    }

    /// Integer power matching `BigDecimal.pow(int n)` (`0 <= n <= 999_999_999`).
    pub fn pow_exact(&self, n: i32) -> Result<Self> {
        if !(0..=999_999_999).contains(&n) {
            return Err(AddaxError::runtime_error("Invalid operation"));
        }
        let exp = u32::try_from(n).map_err(|_| AddaxError::runtime_error("Invalid operation"))?;
        Ok(Self {
            int_val: self.int_val.pow(exp),
            scale: self.scale.saturating_mul(i64::from(exp)),
        })
    }

    /// Formats without scientific notation, matching `java.math.BigDecimal.toPlainString()`.
    #[must_use]
    pub fn to_plain_string(&self) -> String {
        let neg = self.int_val.is_negative();
        let digits = self.int_val.abs().to_str_radix(10);
        let mut out = String::new();
        if neg {
            out.push('-');
        }

        if self.scale == 0 {
            out.push_str(&digits);
            return out;
        }

        if self.scale < 0 {
            out.push_str(&digits);
            if !self.int_val.is_zero() {
                for _ in 0..self.scale.unsigned_abs() {
                    out.push('0');
                }
            }
            return out;
        }

        let scale_usize = usize::try_from(self.scale).unwrap_or(usize::MAX);
        if digits.len() > scale_usize {
            let split = digits.len() - scale_usize;
            out.push_str(&digits[..split]);
            out.push('.');
            out.push_str(&digits[split..]);
        } else {
            out.push_str("0.");
            for _ in 0..(scale_usize - digits.len()) {
                out.push('0');
            }
            out.push_str(&digits);
        }
        out
    }

    /// Compares numeric value regardless of scale, matching `BigDecimal.compareTo`.
    #[must_use]
    pub fn cmp_numeric(&self, other: &Self) -> Ordering {
        match (self.signum(), other.signum()) {
            (a, b) if a != b => a.cmp(&b),
            (0, 0) => Ordering::Equal,
            _ => {
                let target_scale = self.scale.max(other.scale);
                let a = scale_up(&self.int_val, target_scale - self.scale);
                let b = scale_up(&other.int_val, target_scale - other.scale);
                a.cmp(&b)
            }
        }
    }
}

impl From<i64> for BigDecimal {
    fn from(v: i64) -> Self {
        Self::new(BigInt::from(v), 0)
    }
}

impl From<i32> for BigDecimal {
    fn from(v: i32) -> Self {
        Self::new(BigInt::from(v), 0)
    }
}

impl From<BigInt> for BigDecimal {
    fn from(v: BigInt) -> Self {
        Self::new(v, 0)
    }
}

impl PartialEq for BigDecimal {
    fn eq(&self, other: &Self) -> bool {
        self.cmp_numeric(other) == Ordering::Equal
    }
}

impl Eq for BigDecimal {}

impl PartialOrd for BigDecimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for BigDecimal {
    fn cmp(&self, other: &Self) -> Ordering {
        self.cmp_numeric(other)
    }
}

/// Formats matching `java.math.BigDecimal.toString()` (canonical scientific notation when
/// `scale < 0` or `scale > 0 && adjusted_exp < -6`).
impl fmt::Display for BigDecimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.scale == 0 {
            return write!(f, "{}", self.int_val);
        }

        let neg = self.int_val.is_negative();
        let digits = self.int_val.abs().to_str_radix(10);
        let precision = i64::try_from(digits.len()).unwrap_or(i64::MAX);
        let adjusted = -self.scale + (precision - 1);

        if self.scale >= 0 && adjusted >= -6 {
            return f.write_str(&self.to_plain_string());
        }

        // Scientific notation: d[.ddd]E[+|-]exp
        if neg {
            f.write_str("-")?;
        }
        let mut chars = digits.chars();
        if let Some(first) = chars.next() {
            write!(f, "{first}")?;
            let rest = chars.as_str();
            if !rest.is_empty() {
                write!(f, ".{rest}")?;
            }
        }
        if adjusted >= 0 {
            write!(f, "E+{adjusted}")
        } else {
            write!(f, "E{adjusted}")
        }
    }
}

impl FromStr for BigDecimal {
    type Err = AddaxError;

    /// Parses a decimal string matching `new java.math.BigDecimal(String)` (no leading/trailing whitespace).
    fn from_str(s: &str) -> Result<Self> {
        if s.is_empty() {
            return Err(AddaxError::convert_not_support(
                "Empty string cannot be parsed as BigDecimal",
            ));
        }

        // Java BigDecimal rejects leading/trailing whitespace.
        if s.bytes().any(|b| b.is_ascii_whitespace()) {
            return Err(AddaxError::convert_not_support(format!(
                "Invalid BigDecimal string: '{s}'"
            )));
        }

        let bytes = s.as_bytes();
        let mut idx = 0usize;
        let negative = match bytes.first() {
            Some(b'-') => {
                idx = 1;
                true
            }
            Some(b'+') => {
                idx = 1;
                false
            }
            _ => false,
        };

        let rest = &s[idx..];
        let (mantissa, exp_part) = match rest.find(['e', 'E']) {
            Some(e_pos) => (&rest[..e_pos], Some(&rest[e_pos + 1..])),
            None => (rest, None),
        };

        let (int_part, frac_part) = match mantissa.find('.') {
            Some(dot_pos) => {
                let frac = &mantissa[dot_pos + 1..];
                if frac.contains('.') {
                    return Err(AddaxError::convert_not_support(format!(
                        "Invalid BigDecimal string: '{s}'"
                    )));
                }
                (&mantissa[..dot_pos], Some(frac))
            }
            None => (mantissa, None),
        };

        let frac_str = frac_part.unwrap_or("");
        if int_part.is_empty() && frac_str.is_empty() {
            return Err(AddaxError::convert_not_support(format!(
                "Invalid BigDecimal string: '{s}'"
            )));
        }
        if !int_part.bytes().all(|b| b.is_ascii_digit())
            || !frac_str.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(AddaxError::convert_not_support(format!(
                "Invalid BigDecimal string: '{s}'"
            )));
        }

        let exp: i64 = if let Some(exp_str) = exp_part {
            if exp_str.is_empty() {
                return Err(AddaxError::convert_not_support(format!(
                    "Invalid BigDecimal exponent: '{s}'"
                )));
            }
            exp_str.parse::<i64>().map_err(|_| {
                AddaxError::convert_not_support(format!("Invalid BigDecimal exponent: '{s}'"))
            })?
        } else {
            0
        };

        let mut digits = String::with_capacity(int_part.len() + frac_str.len() + 1);
        if negative {
            digits.push('-');
        }
        digits.push_str(int_part);
        digits.push_str(frac_str);

        let int_val = BigInt::parse_bytes(digits.as_bytes(), 10).ok_or_else(|| {
            AddaxError::convert_not_support(format!("Invalid BigDecimal digits: '{s}'"))
        })?;

        let frac_len = i64::try_from(frac_str.len()).map_err(|_| {
            AddaxError::convert_overflow(format!("BigDecimal scale overflow: '{s}'"))
        })?;
        let scale = frac_len.checked_sub(exp).ok_or_else(|| {
            AddaxError::convert_overflow(format!("BigDecimal scale overflow: '{s}'"))
        })?;

        Ok(Self { int_val, scale })
    }
}

/// Formats a finite `f64` using Java `Double.toString(double)` conventions (ensuring `.0` on
/// whole numbers such as `0.0` -> `"0.0"`), suitable for `DoubleColumn::from_f64`.
#[must_use]
pub fn format_java_double_plain(v: f64) -> String {
    let raw = if v == 0.0 {
        if v.is_sign_negative() {
            "-0.0".to_string()
        } else {
            "0.0".to_string()
        }
    } else {
        let s = v.to_string();
        if !s.contains('.') && !s.contains('e') && !s.contains('E') {
            format!("{s}.0")
        } else {
            s
        }
    };

    // Expand scientific notation via BigDecimal::to_plain_string, matching
    // `new BigDecimal(String.valueOf(data)).toPlainString()` in DoubleColumn.java:83.
    match BigDecimal::from_str(&raw) {
        Ok(bd) => {
            if v == 0.0 && v.is_sign_negative() {
                "-0.0".to_string()
            } else {
                bd.to_plain_string()
            }
        }
        Err(_) => raw,
    }
}

fn pow10(exp: u64) -> BigInt {
    let exp_u32 = u32::try_from(exp).unwrap_or(u32::MAX);
    BigInt::from(10u32).pow(exp_u32)
}

fn scale_up(val: &BigInt, delta: i64) -> BigInt {
    if delta <= 0 || val.is_zero() {
        val.clone()
    } else {
        val * pow10(delta.unsigned_abs())
    }
}
