//! Synthetic data generators ported from all 11 Addax `streamreader/util/*.java` utilities:
//! - [`common`] (`CommonUtil`)
//! - [`address`] (`AddressUtil`)
//! - [`bank`] (`BankUtil`)
//! - [`company`] (`CompanyUtil`)
//! - [`email`] (`EmailUtil`)
//! - [`geo`] (`GeoUtil`)
//! - [`id_card`] (`IdCardUtil`)
//! - [`job`] (`JobUtil`)
//! - [`person`] (`PersonUtil`)
//! - [`phone`] (`PhoneUtil`)
//! - [`stock`] (`StockUtil`)

pub mod address;
pub mod bank;
pub mod common;
pub mod company;
pub mod email;
pub mod geo;
pub mod id_card;
pub mod job;
pub mod person;
pub mod phone;
pub mod stock;

pub use address::{next_address, next_address_default, next_country, next_country_default};
pub use bank::{
    next_bank, next_bank_default, next_credit_card, next_credit_card_default, next_debit_card,
    next_debit_card_default,
};
pub use common::{
    rand_choose, random_alphanumeric, random_digital_string, random_digital_string_range,
    random_numeric,
};
pub use company::{next_company, next_company_default};
pub use email::{next_email, next_email_default};
pub use geo::{
    LandCoord, latitude, latitude_default, longitude, longitude_default, next_land_coord,
    next_land_coord_default, next_latlng, next_latlng_default, next_latlng_on_land,
    next_latlng_on_land_default,
};
pub use id_card::{
    checksum as id_card_checksum, is_valid_id_card, next_id_card, next_id_card_as_of,
    next_id_card_default,
};
pub use job::{next_job, next_job_default};
pub use person::{next_name, next_name_default};
pub use phone::{next_phone_number, next_phone_number_default};
pub use stock::{
    next_stock_account, next_stock_account_default, next_stock_code, next_stock_code_default,
};

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    use super::*;

    #[test]
    fn common_helpers_produce_valid_lengths_and_charsets() {
        let mut rng = StdRng::seed_from_u64(42);
        let d = random_digital_string(&mut rng, 12);
        assert_eq!(d.as_deref().map(str::len), Some(12));
        assert!(
            d.as_deref()
                .is_some_and(|s| s.bytes().all(|b| b.is_ascii_digit()))
        );
        assert!(random_digital_string(&mut rng, 0).is_none());

        for _ in 0..32 {
            let ranged = random_digital_string_range(&mut rng, 5, 3, 8);
            assert_eq!(ranged.as_deref().map(str::len), Some(5));
            assert!(
                ranged
                    .as_deref()
                    .is_some_and(|s| s.bytes().all(|b| (b'3'..b'8').contains(&b)))
            );
        }
        assert!(random_digital_string_range(&mut rng, 5, 8, 3).is_none());

        let an = random_alphanumeric(&mut rng, 20);
        assert_eq!(an.len(), 20);
        assert!(an.bytes().all(|b| b.is_ascii_alphanumeric()));

        assert!(rand_choose::<i32, _>(&mut rng, &[]).is_none());
        assert_eq!(rand_choose(&mut rng, &[7]), Some(&7));
    }

    #[test]
    fn deterministic_reproducibility_with_seeded_rng() {
        let fixed_day = NaiveDate::from_ymd_opt(2026, 6, 15).unwrap_or(NaiveDate::MIN);

        let mut rng_a = StdRng::seed_from_u64(2026_1229);
        let mut rng_b = StdRng::seed_from_u64(2026_1229);

        assert_eq!(next_address(&mut rng_a), next_address(&mut rng_b));
        assert_eq!(next_country(&mut rng_a), next_country(&mut rng_b));
        assert_eq!(next_bank(&mut rng_a), next_bank(&mut rng_b));
        assert_eq!(next_debit_card(&mut rng_a), next_debit_card(&mut rng_b));
        assert_eq!(next_credit_card(&mut rng_a), next_credit_card(&mut rng_b));
        assert_eq!(next_company(&mut rng_a), next_company(&mut rng_b));
        assert_eq!(next_email(&mut rng_a), next_email(&mut rng_b));
        assert_eq!(next_latlng(&mut rng_a), next_latlng(&mut rng_b));
        assert_eq!(
            next_latlng_on_land(&mut rng_a),
            next_latlng_on_land(&mut rng_b)
        );
        assert_eq!(
            next_id_card_as_of(&mut rng_a, fixed_day),
            next_id_card_as_of(&mut rng_b, fixed_day)
        );
        assert_eq!(next_job(&mut rng_a), next_job(&mut rng_b));
        assert_eq!(next_name(&mut rng_a), next_name(&mut rng_b));
        assert_eq!(next_phone_number(&mut rng_a), next_phone_number(&mut rng_b));
        assert_eq!(next_stock_code(&mut rng_a), next_stock_code(&mut rng_b));
        assert_eq!(
            next_stock_account(&mut rng_a),
            next_stock_account(&mut rng_b)
        );
    }

    #[test]
    fn address_and_country_formats() {
        let mut rng = StdRng::seed_from_u64(1);
        for _ in 0..50 {
            let addr = next_address(&mut rng);
            assert!(!addr.is_empty());
            assert!(addr.contains('号'));

            let country = next_country(&mut rng);
            assert!(!country.is_empty());
            assert!(address::COUNTRIES.contains(&country));
        }
    }

    #[test]
    fn bank_debit_and_credit_card_formats() {
        let mut rng = StdRng::seed_from_u64(2);
        for _ in 0..50 {
            let bank = next_bank(&mut rng);
            assert!(bank::BANKS.contains(&bank));

            let debit = next_debit_card(&mut rng);
            assert_eq!(debit.len(), 19);
            assert!(debit.bytes().all(|b| b.is_ascii_digit()));

            let credit = next_credit_card(&mut rng);
            assert_eq!(credit.len(), 16);
            assert!(credit.bytes().all(|b| b.is_ascii_digit()));
        }
    }

    #[test]
    fn company_job_and_person_formats() {
        let mut rng = StdRng::seed_from_u64(3);
        for _ in 0..50 {
            let company = next_company(&mut rng);
            assert!(!company.is_empty());
            assert!(
                company.contains("公司") || company.contains("集团") || company.contains("企业")
            );

            let job = next_job(&mut rng);
            assert!(job::JOBS.contains(&job));

            let name = next_name(&mut rng);
            let char_count = name.chars().count();
            assert!((2..=4).contains(&char_count), "unexpected name: {name}");
        }
    }

    #[test]
    fn email_format_is_valid() {
        let mut rng = StdRng::seed_from_u64(4);
        for _ in 0..50 {
            let mail = next_email(&mut rng);
            let parts: Vec<&str> = mail.split('@').collect();
            assert_eq!(parts.len(), 2, "invalid email: {mail}");
            let user = parts[0];
            let domain = parts[1];
            assert!((3..=10).contains(&user.len()));
            assert!(user.bytes().all(|b| b.is_ascii_alphanumeric()));
            assert!(email::EMAIL_DOMAINS.contains(&domain));
        }
    }

    #[test]
    fn phone_and_stock_formats() {
        let mut rng = StdRng::seed_from_u64(5);
        for _ in 0..50 {
            let phone = next_phone_number(&mut rng);
            assert_eq!(phone.len(), 11);
            assert!(phone.starts_with('1'));
            assert!(phone.bytes().all(|b| b.is_ascii_digit()));

            let code = next_stock_code(&mut rng);
            assert_eq!(code.len(), 6);
            assert!(code.bytes().all(|b| b.is_ascii_digit()));

            let account = next_stock_account(&mut rng);
            assert_eq!(account.len(), 10);
            assert!(account.bytes().all(|b| b.is_ascii_digit()));
        }
    }

    #[test]
    fn id_card_checksum_and_generation() {
        // Known GB/T 11643 vector: 11010519491231002 -> 'X'
        assert_eq!(id_card_checksum("11010519491231002"), Some('X'));
        assert!(is_valid_id_card("11010519491231002X"));
        assert!(!is_valid_id_card("110105194912310020"));
        assert_eq!(id_card_checksum("12345"), None);

        let fixed_day = NaiveDate::from_ymd_opt(2026, 6, 15).unwrap_or(NaiveDate::MIN);
        let mut rng = StdRng::seed_from_u64(6);
        for _ in 0..100 {
            let id = next_id_card_as_of(&mut rng, fixed_day);
            assert_eq!(id.len(), 18);
            assert!(
                id_card::AREA_CODES.contains(&&id[..6]),
                "unknown area code in {id}"
            );
            assert!(is_valid_id_card(&id), "invalid generated id card: {id}");
        }
    }

    #[test]
    fn geo_coordinates_within_valid_bounds() {
        let mut rng = StdRng::seed_from_u64(7);
        for _ in 0..100 {
            let (lat, lng) = next_latlng(&mut rng);
            assert!((-90.0..=90.0).contains(&lat), "lat out of range: {lat}");
            assert!((-180.0..=180.0).contains(&lng), "lng out of range: {lng}");

            let (land_lat, land_lng) = next_latlng_on_land(&mut rng);
            assert!(
                (-90.0..=90.0).contains(&land_lat),
                "land lat out of range: {land_lat}"
            );
            assert!(
                (-180.0..=180.0).contains(&land_lng),
                "land lng out of range: {land_lng}"
            );
        }
    }
}
