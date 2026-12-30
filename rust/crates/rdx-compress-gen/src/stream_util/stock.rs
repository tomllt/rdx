//! Synthetic Chinese stock code and stock account generator ported from `StockUtil.java`.

use rand::Rng;

use super::common::random_numeric;

const CODE_PREFIXES: &[&str] = &[
    "68", "10", "16", "75", "42", "73", "07", "90", "87", "13", "14", "08", "11", "43", "19", "71",
    "01", "56", "70", "37", "76", "12", "88", "00", "51", "72", "60", "50", "03", "29", "83", "18",
    "02", "20", "40", "06", "15", "09", "38", "58", "17", "36", "30", "78",
];

/// Generates a 6-digit China stock code using `rng`.
#[must_use]
pub fn next_stock_code<R: Rng + ?Sized>(rng: &mut R) -> String {
    let prefix = CODE_PREFIXES[rng.gen_range(0..CODE_PREFIXES.len())];
    let suffix = random_numeric(rng, 4);
    format!("{prefix}{suffix}")
}

/// Generates a 6-digit China stock code using `rand::thread_rng()`.
#[must_use]
pub fn next_stock_code_default() -> String {
    let mut rng = rand::thread_rng();
    next_stock_code(&mut rng)
}

/// Generates a 10-digit stock account number using `rng`.
#[must_use]
pub fn next_stock_account<R: Rng + ?Sized>(rng: &mut R) -> String {
    random_numeric(rng, 10)
}

/// Generates a 10-digit stock account number using `rand::thread_rng()`.
#[must_use]
pub fn next_stock_account_default() -> String {
    let mut rng = rand::thread_rng();
    next_stock_account(&mut rng)
}
