//! Core constant enums ported from `com.wgzhao.addax.core.constant`.
//!
//! Includes [`PluginType`] (`PluginType.java`) and [`Type`] (`Type.java`).

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Error returned when parsing a [`PluginType`] from a string fails.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("unknown plugin type: '{0}'")]
pub struct ParsePluginTypeError(pub String);

/// Addax plugin category, also representing the plugin resource directory layout.
///
/// Ported from `com.wgzhao.addax.core.constant.PluginType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PluginType {
    /// Source plugin (`"reader"`).
    Reader,
    /// Row-level transformation plugin (`"transformer"`).
    Transformer,
    /// Sink plugin (`"writer"`).
    Writer,
    /// Pre/post job handler plugin (`"handler"`).
    Handler,
}

impl PluginType {
    /// All [`PluginType`] variants in Java declaration order.
    pub const ALL: [Self; 4] = [Self::Reader, Self::Transformer, Self::Writer, Self::Handler];

    /// Returns the canonical lowercase string matching Java `PluginType.toString()`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Reader => "reader",
            Self::Transformer => "transformer",
            Self::Writer => "writer",
            Self::Handler => "handler",
        }
    }

    /// Parses a [`PluginType`] case-insensitively on ASCII, matching Addax's
    /// `PluginType.valueOf(str.toUpperCase())` convention in `JobContainer`.
    ///
    /// # Errors
    ///
    /// Returns [`ParsePluginTypeError`] if `value` does not match any plugin type.
    pub fn from_str_ignore_ascii_case(value: &str) -> Result<Self, ParsePluginTypeError> {
        if value.eq_ignore_ascii_case("reader") {
            Ok(Self::Reader)
        } else if value.eq_ignore_ascii_case("transformer") {
            Ok(Self::Transformer)
        } else if value.eq_ignore_ascii_case("writer") {
            Ok(Self::Writer)
        } else if value.eq_ignore_ascii_case("handler") {
            Ok(Self::Handler)
        } else {
            Err(ParsePluginTypeError(value.to_owned()))
        }
    }
}

impl fmt::Display for PluginType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for PluginType {
    type Err = ParsePluginTypeError;

    /// Parses the exact canonical lowercase string returned by [`PluginType::as_str`].
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "reader" => Ok(Self::Reader),
            "transformer" => Ok(Self::Transformer),
            "writer" => Ok(Self::Writer),
            "handler" => Ok(Self::Handler),
            _ => Err(ParsePluginTypeError(s.to_owned())),
        }
    }
}

/// Error returned when parsing a [`Type`] from a string fails.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("unknown internal data type: '{0}'")]
pub struct ParseTypeError(pub String);

/// Internal data types used by Addax.
///
/// Ported from `com.wgzhao.addax.core.constant.Type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Type {
    /// String value (`"STRING"`).
    String,
    /// 64-bit signed integer value (`"LONG"`).
    Long,
    /// Boolean value (`"BOOLEAN"`).
    Boolean,
    /// 64-bit floating-point value (`"DOUBLE"`).
    Double,
    /// Date/time value (`"DATE"`).
    Date,
}

impl Type {
    /// All [`Type`] variants in Java declaration order.
    pub const ALL: [Self; 5] = [
        Self::String,
        Self::Long,
        Self::Boolean,
        Self::Double,
        Self::Date,
    ];

    /// Returns the canonical uppercase Java enum name matching `Type.toString()`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::String => "STRING",
            Self::Long => "LONG",
            Self::Boolean => "BOOLEAN",
            Self::Double => "DOUBLE",
            Self::Date => "DATE",
        }
    }

    /// Parses a [`Type`] case-insensitively on ASCII.
    ///
    /// # Errors
    ///
    /// Returns [`ParseTypeError`] if `value` does not match any internal data type.
    pub fn from_str_ignore_ascii_case(value: &str) -> Result<Self, ParseTypeError> {
        if value.eq_ignore_ascii_case("STRING") {
            Ok(Self::String)
        } else if value.eq_ignore_ascii_case("LONG") {
            Ok(Self::Long)
        } else if value.eq_ignore_ascii_case("BOOLEAN") {
            Ok(Self::Boolean)
        } else if value.eq_ignore_ascii_case("DOUBLE") {
            Ok(Self::Double)
        } else if value.eq_ignore_ascii_case("DATE") {
            Ok(Self::Date)
        } else {
            Err(ParseTypeError(value.to_owned()))
        }
    }
}

impl fmt::Display for Type {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Type {
    type Err = ParseTypeError;

    /// Parses the exact uppercase Java enum name (`STRING`, `LONG`, `BOOLEAN`, `DOUBLE`, `DATE`).
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "STRING" => Ok(Self::String),
            "LONG" => Ok(Self::Long),
            "BOOLEAN" => Ok(Self::Boolean),
            "DOUBLE" => Ok(Self::Double),
            "DATE" => Ok(Self::Date),
            _ => Err(ParseTypeError(s.to_owned())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_serde<T: Serialize + for<'de> Deserialize<'de>>() {}

    #[test]
    fn plugin_type_strings_and_roundtrip() {
        assert_serde::<PluginType>();
        assert_eq!(PluginType::ALL.len(), 4);

        let expected = [
            (PluginType::Reader, "reader"),
            (PluginType::Transformer, "transformer"),
            (PluginType::Writer, "writer"),
            (PluginType::Handler, "handler"),
        ];

        for (variant, text) in expected {
            assert_eq!(variant.as_str(), text);
            assert_eq!(variant.to_string(), text);
            assert_eq!(PluginType::from_str(text), Ok(variant));
            assert_eq!(PluginType::from_str_ignore_ascii_case(text), Ok(variant));
            assert_eq!(
                PluginType::from_str_ignore_ascii_case(&text.to_ascii_uppercase()),
                Ok(variant)
            );
        }
    }

    #[test]
    fn plugin_type_case_sensitivity_and_invalid() {
        assert_eq!(
            PluginType::from_str("READER"),
            Err(ParsePluginTypeError("READER".to_owned()))
        );
        assert_eq!(
            PluginType::from_str("Reader"),
            Err(ParsePluginTypeError("Reader".to_owned()))
        );
        assert_eq!(
            PluginType::from_str(""),
            Err(ParsePluginTypeError(String::new()))
        );
        assert_eq!(
            PluginType::from_str(" reader "),
            Err(ParsePluginTypeError(" reader ".to_owned()))
        );
        assert_eq!(
            PluginType::from_str_ignore_ascii_case("ReAdEr"),
            Ok(PluginType::Reader)
        );
        assert_eq!(
            PluginType::from_str_ignore_ascii_case("unknown"),
            Err(ParsePluginTypeError("unknown".to_owned()))
        );
        assert_eq!(
            ParsePluginTypeError("bad".to_owned()).to_string(),
            "unknown plugin type: 'bad'"
        );
    }

    #[test]
    fn internal_type_strings_and_roundtrip() {
        assert_serde::<Type>();
        assert_eq!(Type::ALL.len(), 5);

        let expected = [
            (Type::String, "STRING"),
            (Type::Long, "LONG"),
            (Type::Boolean, "BOOLEAN"),
            (Type::Double, "DOUBLE"),
            (Type::Date, "DATE"),
        ];

        for (variant, text) in expected {
            assert_eq!(variant.as_str(), text);
            assert_eq!(variant.to_string(), text);
            assert_eq!(Type::from_str(text), Ok(variant));
            assert_eq!(Type::from_str_ignore_ascii_case(text), Ok(variant));
            assert_eq!(
                Type::from_str_ignore_ascii_case(&text.to_ascii_lowercase()),
                Ok(variant)
            );
        }
    }

    #[test]
    fn internal_type_case_sensitivity_and_invalid() {
        assert_eq!(
            Type::from_str("string"),
            Err(ParseTypeError("string".to_owned()))
        );
        assert_eq!(
            Type::from_str("Long"),
            Err(ParseTypeError("Long".to_owned()))
        );
        assert_eq!(Type::from_str(""), Err(ParseTypeError(String::new())));
        assert_eq!(Type::from_str_ignore_ascii_case("dAtE"), Ok(Type::Date));
        assert_eq!(
            Type::from_str_ignore_ascii_case("BYTES"),
            Err(ParseTypeError("BYTES".to_owned()))
        );
        assert_eq!(
            ParseTypeError("INT".to_owned()).to_string(),
            "unknown internal data type: 'INT'"
        );
    }
}
