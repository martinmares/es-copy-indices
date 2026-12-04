use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use time::macros::format_description;

pub(crate) fn compact_now() -> String {
    OffsetDateTime::now_utc()
        .format(format_description!(
            "[year][month][day]-[hour][minute][second]"
        ))
        .expect("UTC timestamp must be formattable")
}

pub(crate) fn compact_micros_now() -> String {
    OffsetDateTime::now_utc()
        .format(format_description!(
            "[year][month][day]-[hour][minute][second]-[subsecond digits:6]"
        ))
        .expect("UTC timestamp must be formattable")
}

pub(crate) fn compact_nanos_now() -> String {
    OffsetDateTime::now_utc()
        .format(format_description!(
            "[year][month][day]-[hour][minute][second]-[subsecond digits:9]"
        ))
        .expect("UTC timestamp must be formattable")
}

pub(crate) fn now_rfc3339() -> String {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .expect("current UTC timestamp must fit RFC 3339")
}

pub(crate) fn parse_number_or_timestamp(text: &str) -> Option<f64> {
    if let Ok(number) = text.parse::<f64>() {
        return Some(number);
    }

    let timestamp = OffsetDateTime::parse(text, &Rfc3339).ok().or_else(|| {
        // Older backup metadata can contain timestamps with offsets like +0100.
        let offset = text.get(text.len().checked_sub(5)?..)?;
        let (sign, digits) = offset.split_at_checked(1)?;
        if !matches!(sign, "+" | "-") || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let (prefix, minutes) = text.split_at_checked(text.len() - 2)?;
        OffsetDateTime::parse(&format!("{prefix}:{minutes}"), &Rfc3339).ok()
    })?;
    Some(timestamp.unix_timestamp_nanos().div_euclid(1_000_000) as f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_legacy_offsets_and_preserves_millisecond_rounding() {
        for value in [
            "1969-12-31T23:59:59.9995Z",
            "1969-12-31T23:59:59.9995+00:00",
            "1970-01-01T00:59:59.9995+0100",
        ] {
            assert_eq!(parse_number_or_timestamp(value), Some(-1.0));
        }
        assert_eq!(
            parse_number_or_timestamp("1970-01-01T01:00:00+0100"),
            Some(0.0)
        );
        assert_eq!(parse_number_or_timestamp("42.5"), Some(42.5));
        assert_eq!(parse_number_or_timestamp("bad time"), None);
    }
}
