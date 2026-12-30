//! `rdx-element` — Pure-Rust port of Addax core element columns, 7×9 conversion matrix,
//! `Record` / `DefaultRecord` / `TerminateRecord`, `MathUtil`, `OverFlowUtil`, `ColumnCast`,
//! and all built-in row transformers (`dx_substr`, `dx_pad`, `dx_replace`, `dx_filter`,
//! `dx_map`, `dx_null_to_default`, and `dx_groovy` unsupported sentinel).

pub mod cast;
pub mod column;
pub mod decimal;
pub mod error;
pub mod math_util;
pub mod overflow;
pub mod record;
pub mod transformer;

pub use cast::{ColumnCast, ColumnCastConfig, ColumnEntry, ColumnTimeZone};
pub use column::{
    Column, ColumnType, DatePayload, DateSubType, LongValue, TimestampValue, utf16_len,
};
pub use decimal::BigDecimal;
pub use error::{AddaxError, ErrorCode, Result};
pub use record::{DefaultRecord, Record, RecordItem, TerminateRecord, class_size};
pub use transformer::{
    FilterTransformer, GroovyTransformer, MapTransformer, NullToDefaultTransformer, PadTransformer,
    PipelineOutcome, ReplaceTransformer, SubstrTransformer, Transformer, TransformerConfig,
    TransformerContext, TransformerExecution, TransformerInfo, TransformerPipeline,
    TransformerRegistry, TransformerStats,
};

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
    use num_bigint::BigInt;
    use serde_json::json;

    use super::*;

    // =========================================================================
    // 1. BigDecimal & OverFlowUtil & MathUtil tests
    // =========================================================================

    #[test]
    fn big_decimal_exact_arithmetic_and_formatting() {
        let a = BigDecimal::from_str("12.5").expect("valid decimal");
        let b = BigDecimal::from_str("2").expect("valid decimal");
        assert_eq!(a.mul_exact(&b).to_string(), "25.0");

        let ten = BigDecimal::from_str("10").expect("valid decimal");
        assert_eq!(ten.div_half_up(&b, 2).expect("div").to_string(), "5.00");

        // HALF_UP rounding on ties (both positive and negative)
        let one = BigDecimal::from_str("1").expect("valid");
        let two = BigDecimal::from_str("2").expect("valid");
        assert_eq!(one.div_half_up(&two, 0).expect("div").to_string(), "1");
        let neg_one = BigDecimal::from_str("-1").expect("valid");
        assert_eq!(neg_one.div_half_up(&two, 0).expect("div").to_string(), "-1");

        // Scientific notation rule: adjusted_exp < -6 && scale > 0
        let tiny = BigDecimal::from_str("0.0000001").expect("valid");
        assert_eq!(tiny.to_string(), "1E-7");
        assert_eq!(tiny.to_plain_string(), "0.0000001");

        // Whitespace rejected by Java BigDecimal(String)
        assert!(BigDecimal::from_str(" 12.5 ").is_err());
    }

    #[test]
    fn overflow_util_boundaries() {
        assert!(!overflow::is_long_overflow(&BigInt::from(i64::MAX)));
        assert!(!overflow::is_long_overflow(&BigInt::from(i64::MIN)));
        assert!(overflow::is_long_overflow(&(BigInt::from(i64::MAX) + 1)));
        assert!(overflow::is_long_overflow(&(BigInt::from(i64::MIN) - 1)));

        // Zero is never overflow
        assert!(!overflow::is_double_overflow(&BigDecimal::zero()));
        // Exact Java Double.MIN_VALUE and MAX_VALUE
        assert!(!overflow::is_double_overflow(
            &BigDecimal::from_str("4.9E-324").expect("valid")
        ));
        assert!(!overflow::is_double_overflow(
            &BigDecimal::from_str("1.7976931348623157E308").expect("valid")
        ));
        // Sub-subnormal underflow -> overflow
        assert!(overflow::is_double_overflow(
            &BigDecimal::from_str("1E-325").expect("valid")
        ));
        // Above Double.MAX_VALUE -> overflow
        assert!(overflow::is_double_overflow(
            &BigDecimal::from_str("1.8E308").expect("valid")
        ));
    }

    #[test]
    fn math_util_operations() {
        assert_eq!(
            math_util::add_str(Some("1.2"), Some("3.45")).expect("add"),
            "4.65"
        );
        assert_eq!(
            math_util::subtract_str(Some("5.0"), Some("2.25")).expect("sub"),
            "2.75"
        );
        assert_eq!(
            math_util::multiply_str(Some("12.5"), Some("2")).expect("mul"),
            "25.0"
        );
        assert_eq!(
            math_util::divide_str(Some("10"), Some("2")).expect("div"),
            "5.00"
        );
        assert_eq!(
            math_util::divide_str_with_scale(Some("1"), Some("3"), 4).expect("div"),
            "0.3333"
        );
        assert_eq!(
            math_util::mod_str(Some("10.5"), Some("3")).expect("mod"),
            "1.5"
        );
        assert_eq!(
            math_util::pow_str(Some("2.5"), Some("2")).expect("pow"),
            "6.25"
        );
        assert!(math_util::divide_str(Some("10"), Some("0")).is_err());
    }

    // =========================================================================
    // 2. Full 7x9 Conversion Matrix Tests (including nulls, overflow, quirks)
    // =========================================================================

    #[test]
    fn matrix_bool_column() {
        let t = Column::from_bool(Some(true));
        let f = Column::from_bool(Some(false));
        let n_bool = Column::null_bool();
        let n_str = Column::from_bool_str(None).expect("null bool str");

        // byteSize asymmetry: BoolColumn() / BoolColumn(null) -> 1, BoolColumn((String)null) -> 0
        assert_eq!(t.byte_size(), 1);
        assert_eq!(n_bool.byte_size(), 1);
        assert_eq!(n_str.byte_size(), 0);

        assert_eq!(t.as_long().expect("ok"), Some(1));
        assert_eq!(f.as_long().expect("ok"), Some(0));
        assert_eq!(n_bool.as_long().expect("ok"), None);

        assert_eq!(t.as_double().expect("ok"), Some(1.0));
        assert_eq!(f.as_double().expect("ok"), Some(0.0));
        assert_eq!(n_bool.as_double().expect("ok"), None);

        assert_eq!(t.as_boolean().expect("ok"), Some(true));
        assert_eq!(f.as_boolean().expect("ok"), Some(false));
        assert_eq!(n_bool.as_boolean().expect("ok"), None);

        assert_eq!(t.as_string().expect("ok").as_deref(), Some("true"));
        assert_eq!(f.as_string().expect("ok").as_deref(), Some("false"));
        assert_eq!(n_bool.as_string().expect("ok"), None);

        assert_eq!(t.as_big_decimal().expect("ok"), Some(BigDecimal::from(1)));
        assert_eq!(t.as_big_integer().expect("ok"), Some(BigInt::from(1)));

        // Unsupported even when null
        assert_eq!(
            n_bool.as_date().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
        assert_eq!(
            n_bool.as_bytes().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
        assert_eq!(
            n_bool.as_timestamp().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );

        // BoolColumn(String) invalid
        assert_eq!(
            Column::from_bool_str(Some("yes")).unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
    }

    #[test]
    fn matrix_bytes_column() {
        let b = Column::from_bytes(Some(vec![0x01, 0x02]));
        let n = Column::null_bytes();
        assert_eq!(b.byte_size(), 2);
        assert_eq!(n.byte_size(), 0);

        // asBytes and asLong NEVER return None
        assert_eq!(b.as_bytes().expect("ok"), Some(vec![0x01, 0x02]));
        assert_eq!(n.as_bytes().expect("ok"), Some(Vec::new()));
        assert_eq!(b.as_long().expect("ok"), Some(0x0102));
        assert_eq!(n.as_long().expect("ok"), Some(0));

        // asString decodes with encoding
        let hi = Column::from_bytes(Some(b"hello".to_vec()));
        assert_eq!(hi.as_string().expect("ok").as_deref(), Some("hello"));
        assert_eq!(n.as_string().expect("ok"), None);

        // Unsupported conversions
        assert_eq!(
            b.as_double().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
        assert_eq!(
            b.as_boolean().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
        assert_eq!(
            b.as_big_decimal().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
        assert_eq!(
            b.as_big_integer().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
        assert_eq!(
            b.as_date().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
        assert_eq!(
            b.as_timestamp().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
    }

    #[test]
    fn matrix_long_column() {
        let l = Column::from_i64(Some(42));
        let l_zero = Column::from_i64(Some(0));
        let l_str = Column::from_long_str(Some("12.99")).expect("truncates decimal");
        let n = Column::null_long();

        assert_eq!(l.byte_size(), 8);
        assert_eq!(l_str.byte_size(), 5); // "12.99".length()
        assert_eq!(l_str.as_long().expect("ok"), Some(12));
        assert_eq!(n.byte_size(), 0);

        assert_eq!(l.as_boolean().expect("ok"), Some(true));
        assert_eq!(l_zero.as_boolean().expect("ok"), Some(false));
        assert_eq!(l.as_double().expect("ok"), Some(42.0));
        assert_eq!(l.as_string().expect("ok").as_deref(), Some("42"));
        assert_eq!(l.as_big_decimal().expect("ok"), Some(BigDecimal::from(42)));
        assert_eq!(l.as_big_integer().expect("ok"), Some(BigInt::from(42)));
        assert_eq!(l.as_date().expect("ok"), Some(42));
        assert_eq!(l.as_timestamp().expect("ok").expect("ts").epoch_millis, 42);
        assert_eq!(
            l.as_bytes().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );

        // Null LongColumn.asTimestamp() NPE trap
        assert_eq!(
            n.as_timestamp().unwrap_err().code(),
            ErrorCode::RuntimeError
        );

        // BigInteger overflow on asLong
        let huge = Column::from_big_int(Some(BigInt::from(i64::MAX) + 1));
        assert_eq!(huge.byte_size(), 8);
        assert_eq!(
            huge.as_long().unwrap_err().code(),
            ErrorCode::ConvertOverFlow
        );
        assert_eq!(
            huge.as_big_integer().expect("ok"),
            Some(BigInt::from(i64::MAX) + 1)
        );
    }

    #[test]
    fn matrix_double_column() {
        let d = Column::from_f64(Some(12.5)).expect("finite");
        let d_zero = Column::from_f64(Some(0.0)).expect("finite");
        assert_eq!(d.as_string().expect("ok").as_deref(), Some("12.5"));
        assert_eq!(d_zero.as_string().expect("ok").as_deref(), Some("0.0"));
        assert_eq!(d_zero.byte_size(), 3);

        // NaN/Infinity rejected in DoubleColumn(Double) constructor
        assert!(Column::from_f64(Some(f64::NAN)).is_err());
        assert!(Column::from_f64(Some(f64::INFINITY)).is_err());

        // Lazy DoubleColumn(String) allows "+Infinity" and rejects bare "Infinity"
        let pos_inf = Column::from_double_str(Some("+Infinity"));
        assert_eq!(pos_inf.as_double().expect("ok"), Some(f64::INFINITY));
        let bare_inf = Column::from_double_str(Some("Infinity"));
        assert_eq!(
            bare_inf.as_double().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );

        // Truncates toward zero on asLong / asBigInteger
        assert_eq!(d.as_long().expect("ok"), Some(12));
        assert_eq!(d.as_big_integer().expect("ok"), Some(BigInt::from(12)));

        // Overflow/underflow
        let tiny = Column::from_double_str(Some("1E-325"));
        assert_eq!(
            tiny.as_double().unwrap_err().code(),
            ErrorCode::ConvertOverFlow
        );

        // Unsupported
        assert_eq!(
            d.as_boolean().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
        assert_eq!(
            d.as_date().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
        assert_eq!(
            d.as_bytes().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
        assert_eq!(
            d.as_timestamp().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
    }

    #[test]
    fn matrix_string_column_and_utf16_bytesize() {
        // UTF-16 code unit count: "hello " (6) + "你好" (2) + " " (1) + "🚀" (2) = 11
        let emoji = Column::from_string(Some("hello 你好 🚀"));
        assert_eq!(emoji.byte_size(), 11);

        // StringColumn.asLong() truncates decimals & wraps overflow into CONVERT_NOT_SUPPORT
        let dec = Column::from_string(Some("12.99"));
        assert_eq!(dec.as_long().expect("ok"), Some(12));
        let huge = Column::from_string(Some("99999999999999999999999999"));
        assert_eq!(
            huge.as_long().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );

        // StringColumn.asDouble() accepts "Infinity" and rejects "+Infinity"; propagates CONVERT_OVER_FLOW
        assert_eq!(
            Column::from_string(Some("Infinity"))
                .as_double()
                .expect("ok"),
            Some(f64::INFINITY)
        );
        assert_eq!(
            Column::from_string(Some("+Infinity"))
                .as_double()
                .unwrap_err()
                .code(),
            ErrorCode::ConvertNotSupport
        );
        assert_eq!(
            Column::from_string(Some("1E-325"))
                .as_double()
                .unwrap_err()
                .code(),
            ErrorCode::ConvertOverFlow
        );

        // Boolean case-insensitive
        assert_eq!(
            Column::from_string(Some("TrUe")).as_boolean().expect("ok"),
            Some(true)
        );
        assert_eq!(
            Column::from_string(Some("FALSE")).as_boolean().expect("ok"),
            Some(false)
        );
        assert_eq!(
            Column::from_string(Some("1"))
                .as_boolean()
                .unwrap_err()
                .code(),
            ErrorCode::ConvertNotSupport
        );

        // Null StringColumn.asBytes() returns Some([]) (never None)
        assert_eq!(
            Column::null_string().as_bytes().expect("ok"),
            Some(Vec::new())
        );

        // Timestamp parsing
        let ts = Column::from_string(Some("2026-12-29 10:20:30.123"))
            .as_timestamp()
            .expect("ok")
            .expect("some");
        assert_eq!(ts.nanos, 123_000_000);
        assert_eq!(
            Column::from_string(Some("not-a-ts"))
                .as_timestamp()
                .unwrap_err()
                .code(),
            ErrorCode::IllegalValue
        );
    }

    #[test]
    fn matrix_date_and_timestamp_columns_with_prc_and_encoding() {
        let prc_cfg = ColumnCastConfig::core_json_defaults();

        // PRC 1989-06-04 00:00:00 (observed Chinese DST +09:00!)
        // Civil DateTime stays zone-free when formatted
        let civil_dt = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(1989, 6, 4).expect("date"),
            NaiveTime::from_hms_opt(0, 0, 0).expect("time"),
        );
        let d_civil = Column::date_from_naive_datetime(Some(civil_dt));
        assert_eq!(
            d_civil
                .as_string_with_cast(&prc_cfg)
                .expect("ok")
                .as_deref(),
            Some("1989-06-04 00:00:00")
        );

        // Round-trip String -> EpochMillis -> String under PRC timezone
        let parsed_ms = Column::from_string(Some("1989-06-04 00:00:00"))
            .as_date_with_cast(&prc_cfg)
            .expect("ok")
            .expect("some");
        let d_epoch = Column::date_from_epoch_millis(Some(parsed_ms));
        assert_eq!(
            d_epoch
                .as_string_with_cast(&prc_cfg)
                .expect("ok")
                .as_deref(),
            Some("1989-06-04 00:00:00")
        );

        // Extra format yyyyMMdd
        let extra_ms = Column::from_string(Some("20261229"))
            .as_date_with_cast(&prc_cfg)
            .expect("ok")
            .expect("some");
        let d_extra = Column::date_from_epoch_millis(Some(extra_ms));
        assert_eq!(
            d_extra
                .as_string_with_cast(&prc_cfg)
                .expect("ok")
                .as_deref(),
            Some("2026-12-29 00:00:00")
        );

        // Non-UTF-8 encoding (GBK): valid CJK + unmappable emoji -> '?'
        let gbk_cfg = ColumnCastConfig::core_json_defaults().with_encoding("GBK");
        let gbk_bytes = Column::from_string(Some("你好🚀"))
            .as_bytes_with_cast(&gbk_cfg)
            .expect("gbk encode")
            .expect("bytes");
        // "你好" in GBK is 4 bytes (0xC4, 0xE3, 0xBA, 0xC3) + '?' (0x3F)
        assert_eq!(gbk_bytes, vec![0xC4, 0xE3, 0xBA, 0xC3, b'?']);
        let decoded = Column::from_bytes(Some(gbk_bytes))
            .as_string_with_cast(&gbk_cfg)
            .expect("gbk decode");
        assert_eq!(decoded.as_deref(), Some("你好?"));

        // TimestampColumn
        let ts_col = Column::from_timestamp_millis(1_700_000_000_123);
        assert_eq!(ts_col.byte_size(), 12);
        assert_eq!(ts_col.as_long().expect("ok"), Some(1_700_000_000_123));
        assert_eq!(ts_col.as_date().expect("ok"), Some(1_700_000_000_123));
        assert_eq!(
            ts_col.as_double().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
        assert_eq!(
            ts_col.as_bytes().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
        assert_eq!(
            ts_col.as_boolean().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
        assert_eq!(
            ts_col.as_big_decimal().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
        assert_eq!(
            ts_col.as_big_integer().unwrap_err().code(),
            ErrorCode::ConvertNotSupport
        );
    }

    // =========================================================================
    // 3. DefaultRecord & TerminateRecord Size Accounting Tests
    // =========================================================================

    #[test]
    fn default_record_size_accounting_and_terminate() {
        let mut rec = DefaultRecord::new();
        assert_eq!(rec.byte_size(), 0);
        assert_eq!(rec.memory_size(), 80); // DEFAULT_RECORD_HEAD

        // Add StringColumn("addax") (byteSize=5) -> memorySize = 80 + 24 + 5 = 109
        rec.add_column(Column::from_string(Some("addax")));
        assert_eq!(rec.byte_size(), 5);
        assert_eq!(rec.memory_size(), 109);

        // setColumn at index 3 pads slots 1 and 2 with None (0 memory overhead!)
        rec.set_column(3, Some(Column::null_bool())); // BoolColumn() has byteSize=1
        assert_eq!(rec.column_number(), 4);
        assert!(rec.get_column(1).is_none());
        assert!(rec.get_column(2).is_none());
        assert_eq!(rec.byte_size(), 6);
        assert_eq!(rec.memory_size(), 109 + 24 + 1);

        // Replacing slot 0 updates byte_size and memory_size accurately
        rec.set_column(0, Some(Column::from_string(Some("***addax"))));
        assert_eq!(rec.byte_size(), 9);
        assert_eq!(rec.memory_size(), 80 + (24 + 8) + (24 + 1));

        // Negative index rejected
        assert_eq!(
            rec.set_column_signed(-1, None).unwrap_err().code(),
            ErrorCode::IllegalValue
        );

        // TerminateRecord sentinel
        let term = TerminateRecord::get();
        assert_eq!(term.column_number(), 0);
        assert_eq!(term.byte_size(), 0);
        assert_eq!(term.memory_size(), 0);
        assert!(RecordItem::Terminate(term).is_terminate());
        assert!(RecordItem::Terminate(term).into_data().is_none());
    }

    // =========================================================================
    // 4. Built-in Transformers & Exact transformer-happy.stdout Parity Test
    // =========================================================================

    #[test]
    fn transformer_happy_stdout_exact_parity() {
        let registry = TransformerRegistry::with_builtins();
        let configs = vec![
            TransformerConfig {
                name: "dx_pad".to_string(),
                parameter: json!({"idx": 0, "flag": "l", "length": 8, "chr": "*"}),
            },
            TransformerConfig {
                name: "dx_replace".to_string(),
                parameter: json!({"idx": 1, "pos": 1, "length": 2, "str": "XY"}),
            },
            TransformerConfig {
                name: "dx_substr".to_string(),
                parameter: json!({"idx": 2, "pos": 2, "length": 4}),
            },
            TransformerConfig {
                name: "dx_map".to_string(),
                parameter: json!({"idx": 3, "operator": "*", "value": 2}),
            },
            TransformerConfig {
                name: "dx_filter".to_string(),
                parameter: json!({"idx": 4, "operator": ">", "expr": 5}),
            },
        ];

        let mut pipeline = registry.build_pipeline(&configs).expect("valid pipeline");

        let mut rec = DefaultRecord::new();
        rec.add_column(Column::from_string(Some("addax")));
        rec.add_column(Column::from_string(Some("abcdef")));
        rec.add_column(Column::from_string(Some("0123456789")));
        rec.add_column(Column::from_f64(Some(12.5)).expect("double"));
        // StreamReader parses "3" via LongColumn("3") -> byteSize = 1
        rec.add_column(Column::from_long_str(Some("3")).expect("long"));

        let outcome = pipeline.process(rec);
        let PipelineOutcome::Passed(out) = outcome else {
            panic!("expected Passed, got {outcome:?}");
        };

        let row: Vec<String> = (0..out.column_number())
            .map(|i| {
                out.get_column(i)
                    .and_then(|c| c.as_string().ok().flatten())
                    .unwrap_or_default()
            })
            .collect();
        // Exact match with rust/app-cases/transformer-happy.stdout!
        assert_eq!(row.join("\t"), "***addax\taXYdef\t2345\t25.0\t3");
        assert_eq!(out.byte_size(), 23);
        assert_eq!(pipeline.stats().succeed_records, 1);
        assert_eq!(pipeline.stats().failed_records, 0);
        assert_eq!(pipeline.stats().filter_records, 0);
    }

    #[test]
    fn transformers_edge_cases_utf16_filter_null_and_errors() {
        let registry = TransformerRegistry::with_builtins();

        // 1. dx_substr: start == len yields "", start > len yields dirty error, emoji UTF-16 indexing
        let mut sub_pipe = registry
            .build_pipeline(&[TransformerConfig {
                name: "dx_substr".to_string(),
                parameter: json!({"idx": 0, "pos": 2, "length": 2}),
            }])
            .expect("ok");
        let mut r1 = DefaultRecord::new();
        r1.add_column(Column::from_string(Some("ab")));
        if let PipelineOutcome::Passed(out) = sub_pipe.process(r1) {
            assert_eq!(
                out.get_column(0)
                    .expect("c")
                    .as_string()
                    .expect("s")
                    .as_deref(),
                Some("")
            );
        } else {
            panic!("start == len should pass with empty string");
        }
        let mut r2 = DefaultRecord::new();
        r2.add_column(Column::from_string(Some("a")));
        assert!(matches!(
            sub_pipe.process(r2),
            PipelineOutcome::Dirty { .. }
        ));

        // Emoji "🚀a" has UTF-16 length 3 (surrogate pair 0..2, 'a' at 2..3)
        let mut r3 = DefaultRecord::new();
        r3.add_column(Column::from_string(Some("🚀a")));
        if let PipelineOutcome::Passed(out) = sub_pipe.process(r3) {
            assert_eq!(
                out.get_column(0)
                    .expect("c")
                    .as_string()
                    .expect("s")
                    .as_deref(),
                Some("a")
            );
        } else {
            panic!("expected Passed on UTF-16 index 2");
        }

        // 2. dx_pad: null becomes padded string; length <= ori.len() truncates from left!
        let pad = PadTransformer::new(0, "r", 4, "ab").expect("pad");
        let mut r_null = DefaultRecord::new();
        r_null.add_column(Column::null_string());
        let out_null = pad.evaluate(r_null, None).expect("ok").expect("some");
        assert_eq!(
            out_null
                .get_column(0)
                .expect("c")
                .as_string()
                .expect("s")
                .as_deref(),
            Some("abab")
        );

        let pad_trunc = PadTransformer::new(0, "l", 3, "*").expect("pad");
        let mut r_long = DefaultRecord::new();
        r_long.add_column(Column::from_string(Some("abcdef")));
        let out_trunc = pad_trunc.evaluate(r_long, None).expect("ok").expect("some");
        assert_eq!(
            out_trunc
                .get_column(0)
                .expect("c")
                .as_string()
                .expect("s")
                .as_deref(),
            Some("abc")
        );

        // 3. dx_filter: inverted drop semantics, null handling, regex like / not like
        let flt_eq_null = FilterTransformer::new(0, "=", "null").expect("ok");
        let mut rn = DefaultRecord::new();
        rn.add_column(Column::null_string());
        assert!(flt_eq_null.evaluate(rn, None).expect("ok").is_none()); // dropped!

        let flt_not_like = FilterTransformer::new(0, "not like", "abc.*").expect("ok");
        let mut rn2 = DefaultRecord::new();
        rn2.add_column(Column::null_string());
        assert!(flt_not_like.evaluate(rn2, None).expect("ok").is_none()); // null dropped by not like!

        // 4. dx_null_to_default
        let mut ntd_pipe = registry
            .build_pipeline(&[TransformerConfig {
                name: "dx_null_to_default".to_string(),
                parameter: json!({
                    "column": [
                        {"name": "s", "type": "string"},
                        {"name": "i", "type": "bigint"},
                        {"name": "d", "type": "double"},
                        {"name": "b", "type": "boolean"},
                        {"name": "dt", "type": "datetime"},
                        {"name": "bin", "type": "bytes"}
                    ]
                }),
            }])
            .expect("ok");
        let mut r_nulls = DefaultRecord::new();
        r_nulls.add_column(Column::null_string());
        r_nulls.add_column(Column::null_long());
        r_nulls.add_column(Column::null_double());
        r_nulls.add_column(Column::null_bool());
        r_nulls.add_column(Column::null_date());
        r_nulls.add_column(Column::null_bytes());

        if let PipelineOutcome::Passed(out) = ntd_pipe.process(r_nulls) {
            assert_eq!(
                out.get_column(0)
                    .expect("c")
                    .as_string()
                    .expect("s")
                    .as_deref(),
                Some("")
            );
            assert_eq!(out.get_column(1).expect("c").as_long().expect("l"), Some(0));
            assert_eq!(
                out.get_column(2)
                    .expect("c")
                    .as_string()
                    .expect("s")
                    .as_deref(),
                Some("0.0")
            );
            assert_eq!(
                out.get_column(3).expect("c").as_boolean().expect("b"),
                Some(false)
            );
            assert_eq!(
                out.get_column(4).expect("c").column_type(),
                ColumnType::String
            );
            assert_eq!(
                out.get_column(5).expect("c").as_bytes().expect("b"),
                Some(Vec::new())
            );
        } else {
            panic!("expected Passed");
        }

        // 5. dx_groovy returns explicit ConfigError
        let groovy_err = registry
            .build_pipeline(&[TransformerConfig {
                name: "dx_groovy".to_string(),
                parameter: json!({"code": "return record;"}),
            }])
            .err()
            .expect("groovy must fail in pure Rust");
        assert_eq!(groovy_err.code(), ErrorCode::ConfigError);

        // 6. Legacy positional style works, mixed style rejected
        let pos_pipe = registry.build_pipeline(&[TransformerConfig {
            name: "dx_substr".to_string(),
            parameter: json!({"columnIndex": 0, "paras": ["1", "2"]}),
        }]);
        assert!(pos_pipe.is_ok());

        let mixed_err = registry
            .build_pipeline(&[TransformerConfig {
                name: "dx_substr".to_string(),
                parameter: json!({"columnIndex": 0, "idx": 0, "paras": ["1", "2"]}),
            }])
            .err()
            .expect("mixed must fail");
        assert_eq!(mixed_err.code(), ErrorCode::ConfigError);

        // 7. First-record out-of-bounds is Fatal (not Dirty)
        let mut fatal_pipe = registry
            .build_pipeline(&[TransformerConfig {
                name: "dx_substr".to_string(),
                parameter: json!({"idx": 5, "pos": 0, "length": 1}),
            }])
            .expect("ok");
        let mut small = DefaultRecord::new();
        small.add_column(Column::from_string(Some("only_one")));
        assert!(matches!(
            fatal_pipe.process(small),
            PipelineOutcome::Fatal(_)
        ));
    }
}
