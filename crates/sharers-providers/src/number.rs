use sharers_core::{Error, ErrorKind, Result};

pub(crate) fn parse_f64(value: &str, name: &str) -> Result<f64> {
    let parsed = lexical_core::parse::<f64>(value.as_bytes())
        .map_err(|err| Error::new(ErrorKind::Parse, format!("invalid {name}: {err}")))?;
    if parsed.is_finite() {
        Ok(parsed)
    } else {
        Err(Error::new(
            ErrorKind::Parse,
            format!("invalid non-finite {name}"),
        ))
    }
}

pub(crate) fn parse_i64(value: &str, name: &str) -> Result<i64> {
    lexical_core::parse::<i64>(value.as_bytes())
        .map_err(|err| Error::new(ErrorKind::Parse, format!("invalid {name}: {err}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_decimal_float_and_integer() -> Result<()> {
        assert_eq!(parse_f64("12.34", "value")?, 12.34);
        assert_eq!(parse_i64("-1234", "value")?, -1234);
        Ok(())
    }

    #[test]
    fn rejects_invalid_or_non_finite_values() {
        assert!(parse_f64("NaN", "value").is_err());
        assert!(parse_f64("abc", "value").is_err());
        assert!(parse_i64("12.3", "value").is_err());
    }
}
