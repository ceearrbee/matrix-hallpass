// SPDX-License-Identifier: AGPL-3.0-or-later
//! Human durations: `90s`, `10m`, `1h30m`, `2d`. Our own parser, so no crate.

use std::fmt;
use std::time::Duration;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ParseError {
    #[error("empty duration")]
    Empty,
    #[error("duration `{0}` has a number with no unit (use s, m, h or d)")]
    MissingUnit(String),
    #[error("duration `{0}` has an unknown unit (use s, m, h or d)")]
    BadUnit(String),
    #[error("duration `{0}` is too large")]
    Overflow(String),
}

/// Parse `1h30m`-style text. Units: `s`, `m`, `h`, `d`. Whitespace is not allowed.
pub fn parse(text: &str) -> Result<Duration, ParseError> {
    let text = text.trim();
    if text.is_empty() {
        return Err(ParseError::Empty);
    }
    let mut total: u64 = 0;
    let mut number: Option<u64> = None;
    for ch in text.chars() {
        if let Some(digit) = ch.to_digit(10) {
            let n = number.unwrap_or(0);
            number = Some(
                n.checked_mul(10)
                    .and_then(|n| n.checked_add(u64::from(digit)))
                    .ok_or_else(|| ParseError::Overflow(text.to_owned()))?,
            );
            continue;
        }
        let n = number.take().ok_or_else(|| ParseError::BadUnit(text.to_owned()))?;
        let unit = match ch {
            's' => 1,
            'm' => 60,
            'h' => 3600,
            'd' => 86_400,
            _ => return Err(ParseError::BadUnit(text.to_owned())),
        };
        total = n
            .checked_mul(unit)
            .and_then(|v| total.checked_add(v))
            .ok_or_else(|| ParseError::Overflow(text.to_owned()))?;
    }
    if number.is_some() {
        return Err(ParseError::MissingUnit(text.to_owned()));
    }
    Ok(Duration::from_secs(total))
}

/// Shows a duration the way [`parse`] reads it, for notices and `config show`.
pub struct Human(pub Duration);

impl fmt::Display for Human {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut secs = self.0.as_secs();
        if secs == 0 {
            return f.write_str("0s");
        }
        for (unit, size) in [("d", 86_400), ("h", 3600), ("m", 60), ("s", 1)] {
            if secs >= size {
                write!(f, "{}{unit}", secs / size)?;
                secs %= size;
            }
        }
        Ok(())
    }
}

/// Serde adapter for config fields.
pub mod serde_human {
    pub mod option {
        use serde::{Deserialize, Deserializer, Serializer};
        use std::time::Duration;

        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Duration>, D::Error> {
            let s = Option::<String>::deserialize(d)?;
            s.map(|s| super::super::parse(&s).map_err(serde::de::Error::custom)).transpose()
        }

        #[expect(clippy::ref_option, reason = "serde `with` passes &Option")]
        pub fn serialize<S: Serializer>(v: &Option<Duration>, s: S) -> Result<S::Ok, S::Error> {
            match v {
                Some(d) => s.serialize_str(&super::super::Human(*d).to_string()),
                None => s.serialize_none(),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_units() {
        assert_eq!(parse("90s"), Ok(Duration::from_secs(90)));
        assert_eq!(parse("10m"), Ok(Duration::from_secs(600)));
        assert_eq!(parse("1h30m"), Ok(Duration::from_secs(5400)));
        assert_eq!(parse("2d"), Ok(Duration::from_secs(172_800)));
        assert_eq!(parse(" 5m "), Ok(Duration::from_secs(300)));
    }

    #[test]
    fn rejects_bad() {
        assert_eq!(parse(""), Err(ParseError::Empty));
        assert!(matches!(parse("10"), Err(ParseError::MissingUnit(_))));
        assert!(matches!(parse("10x"), Err(ParseError::BadUnit(_))));
        assert!(matches!(parse("m"), Err(ParseError::BadUnit(_))));
        assert!(matches!(parse("-5m"), Err(ParseError::BadUnit(_))));
        assert!(matches!(parse("99999999999999999999d"), Err(ParseError::Overflow(_))));
        assert!(matches!(parse("999999999999999999d"), Err(ParseError::Overflow(_))));
    }

    #[test]
    fn round_trips() {
        for s in ["1h30m", "10m", "2d1s", "45s"] {
            let d = parse(s).unwrap();
            assert_eq!(Human(d).to_string(), s);
        }
    }
}
