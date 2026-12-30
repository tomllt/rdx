//! Synthetic email address generator ported from `EmailUtil.java`.

use rand::Rng;

use super::common::random_alphanumeric;

pub(crate) const EMAIL_DOMAINS: &[&str] = &[
    "gmail.com",
    "yahoo.com",
    "aol.com",
    "qq.com",
    "163.com",
    "sina.com",
    "sina.com.cn",
    "proton.me",
    "outlook.com",
    "hotmail.com",
    "icloud.com",
];

const USER_LENGTH_UPPER: usize = 10;

/// Generates a synthetic email address (`3..10` alphanumeric characters + `@` + domain) using `rng`.
#[must_use]
pub fn next_email<R: Rng + ?Sized>(rng: &mut R) -> String {
    let user_len = rng.gen_range(3..USER_LENGTH_UPPER);
    let user = random_alphanumeric(rng, user_len);
    let domain = EMAIL_DOMAINS[rng.gen_range(0..EMAIL_DOMAINS.len())];
    format!("{user}@{domain}")
}

/// Generates a synthetic email address using `rand::thread_rng()`.
#[must_use]
pub fn next_email_default() -> String {
    let mut rng = rand::thread_rng();
    next_email(&mut rng)
}
