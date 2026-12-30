//! Common RNG helpers ported from `com.wgzhao.addax.plugin.reader.streamreader.util.CommonUtil`.

use rand::Rng;

const ALPHANUMERIC_CHARS: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

/// Generates a random numeric string of `length` digits (`0`..`9`).
///
/// Returns `None` if `length == 0`, matching Addax `CommonUtil.randomDigitalString`.
#[must_use]
pub fn random_digital_string<R: Rng + ?Sized>(rng: &mut R, length: usize) -> Option<String> {
    random_digital_string_range(rng, length, 0, 10)
}

/// Generates a random digital string of `length` numbers each drawn from `[origin, bound)`.
///
/// Returns `None` if `length == 0` or `bound <= origin`.
#[must_use]
pub fn random_digital_string_range<R: Rng + ?Sized>(
    rng: &mut R,
    length: usize,
    origin: u32,
    bound: u32,
) -> Option<String> {
    if length == 0 || bound <= origin {
        return None;
    }
    let mut out = String::with_capacity(length);
    for _ in 0..length {
        let val = rng.gen_range(origin..bound);
        out.push_str(&val.to_string());
    }
    Some(out)
}

/// Generates `length` ASCII digits (`'0'..='9'`) using the caller's RNG.
#[must_use]
pub fn random_numeric<R: Rng + ?Sized>(rng: &mut R, length: usize) -> String {
    let mut out = String::with_capacity(length);
    for _ in 0..length {
        let digit = rng.gen_range(0_u8..10_u8);
        out.push(char::from(b'0' + digit));
    }
    out
}

/// Generates `length` ASCII alphanumeric characters (`0-9`, `A-Z`, `a-z`) using the caller's RNG.
#[must_use]
pub fn random_alphanumeric<R: Rng + ?Sized>(rng: &mut R, length: usize) -> String {
    let mut out = String::with_capacity(length);
    for _ in 0..length {
        let idx = rng.gen_range(0..ALPHANUMERIC_CHARS.len());
        out.push(char::from(ALPHANUMERIC_CHARS[idx]));
    }
    out
}

/// Picks a random element from `container`, returning `None` if `container` is empty.
#[must_use]
pub fn rand_choose<'a, T, R: Rng + ?Sized>(rng: &mut R, container: &'a [T]) -> Option<&'a T> {
    if container.is_empty() {
        return None;
    }
    let idx = rng.gen_range(0..container.len());
    container.get(idx)
}
