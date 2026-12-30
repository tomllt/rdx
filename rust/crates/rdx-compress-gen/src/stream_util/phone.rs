//! Synthetic Chinese mobile phone number generator ported from `PhoneUtil.java`.

use rand::Rng;

use super::common::random_numeric;

const PHONE_NUMBER_PREFIXES: &[&str] = &[
    "134", "135", "136", "137", "138", "139", "147", "150", "151", "152", "157", "158", "159",
    "177", "182", "187", "188", "130", "131", "132", "145", "155", "156", "185", "186", "133",
    "153", "180", "181", "189", "190", "191", "193",
];

/// Generates an 11-digit Chinese mobile phone number using `rng`.
#[must_use]
pub fn next_phone_number<R: Rng + ?Sized>(rng: &mut R) -> String {
    let prefix = PHONE_NUMBER_PREFIXES[rng.gen_range(0..PHONE_NUMBER_PREFIXES.len())];
    let suffix = random_numeric(rng, 8);
    format!("{prefix}{suffix}")
}

/// Generates an 11-digit Chinese mobile phone number using `rand::thread_rng()`.
#[must_use]
pub fn next_phone_number_default() -> String {
    let mut rng = rand::thread_rng();
    next_phone_number(&mut rng)
}
