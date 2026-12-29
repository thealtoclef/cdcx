//! Postgres's ISO output of dates and timestamps (`DateStyle=ISO`), over its whole range: from 4713 BC, written
//! `4714-11-24 BC`, to years with more than four digits. Arrow's casts read neither era suffixes nor years past
//! 9999, so these are read here. Values are proleptic Gregorian, as in Postgres and Arrow.

const MICROS_PER_SECOND: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;
/// days from 0000-03-01 to 1970-01-01 in the proleptic Gregorian calendar
const UNIX_EPOCH_DAYS_FROM_MARCH_0000: i64 = 719_468;
const DAYS_PER_400_YEARS: i64 = 146_097;
const ERA_SUFFIX: &str = " BC";

/// Days since 1970-01-01 of a date such as `2024-02-29`, `10000-01-01` or `0044-03-15 BC`.
pub(crate) fn parse_date(text: &str) -> Option<i32> {
    let (date, before_christ) = strip_era(text);
    i32::try_from(parse_days(date, before_christ)?).ok()
}

/// Microseconds since 1970-01-01 00:00:00 UTC of a timestamp such as `2024-01-01 00:00:01.5`, with an optional UTC
/// offset (`+00`, `+05:30`) for a `timestamptz`, and ` BC` after years before 1.
pub(crate) fn parse_timestamp(text: &str) -> Option<i64> {
    let (text, before_christ) = strip_era(text);
    let (date, time) = text.split_once(' ')?;
    let days = parse_days(date, before_christ)?;
    let (time, offset_seconds) = split_offset(time)?;
    let seconds = days
        .checked_mul(SECONDS_PER_DAY)?
        .checked_sub(offset_seconds)?
        .checked_mul(MICROS_PER_SECOND)?;
    seconds.checked_add(parse_time(time)?)
}

/// Whether a timestamp Postgres writes is a valid one past the microseconds an i64 counts from 1970 (Postgres goes
/// on to year 294276, Arrow stops in year 294247), rather than text that is no timestamp.
pub(crate) fn is_past_micros_range(text: &str) -> bool {
    let (text, before_christ) = strip_era(text);
    let Some((date, time)) = text.split_once(' ') else {
        return false;
    };
    parse_timestamp(text).is_none()
        && parse_days(date, before_christ).is_some()
        && split_offset(time).is_some_and(|(time, _)| parse_time(time).is_some())
}

/// Microseconds since midnight of a time such as `12:34:56.123456`; Postgres allows `24:00:00`.
pub(crate) fn parse_time(text: &str) -> Option<i64> {
    let (clock, fraction) = match text.split_once('.') {
        Some((clock, fraction)) => (clock, Some(fraction)),
        None => (text, None),
    };
    let mut parts = clock.split(':');
    let hours = parse_digits(parts.next()?)?;
    let minutes = parse_digits(parts.next()?)?;
    let seconds = parse_digits(parts.next()?)?;
    if parts.next().is_some() || minutes > 59 || seconds > 60 || hours > 24 {
        return None;
    }
    let micros = match fraction {
        None => 0,
        Some(fraction) if (1..=6).contains(&fraction.len()) => {
            parse_digits(fraction)? * 10_i64.pow(6 - fraction.len() as u32)
        }
        Some(_) => return None,
    };
    Some(((hours * 60 + minutes) * 60 + seconds) * MICROS_PER_SECOND + micros)
}

fn strip_era(text: &str) -> (&str, bool) {
    match text.strip_suffix(ERA_SUFFIX) {
        Some(text) => (text, true),
        None => (text, false),
    }
}

/// A time followed by an optional `+HH`, `+HH:MM` or `+HH:MM:SS` offset, or the same with `-`.
fn split_offset(time: &str) -> Option<(&str, i64)> {
    let Some(at) = time.find(['+', '-']) else {
        return Some((time, 0));
    };
    let (time, offset) = time.split_at(at);
    let sign = if offset.starts_with('-') { -1 } else { 1 };
    let mut seconds = 0;
    for (part, unit) in offset[1..].split(':').zip([3600, 60, 1]) {
        seconds += parse_digits(part)? * unit;
    }
    Some((time, sign * seconds))
}

/// Days since 1970-01-01 of `Y-MM-DD`, where `Y` has four or more digits and counts years before 1 backwards.
fn parse_days(date: &str, before_christ: bool) -> Option<i64> {
    let mut parts = date.split('-');
    let year = parse_digits(parts.next()?)?;
    let month = parse_digits(parts.next()?)?;
    let day = parse_digits(parts.next()?)?;
    if parts.next().is_some() || year == 0 || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    // 1 BC is year 0 of the proleptic Gregorian calendar, 2 BC is -1
    let year = if before_christ { 1 - year } else { year };
    Some(days_from_civil(year, month, day))
}

/// Howard Hinnant's `days_from_civil`: counts from 0000-03-01 so a leap day ends its year.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * DAYS_PER_400_YEARS + day_of_era - UNIX_EPOCH_DAYS_FROM_MARCH_0000
}

fn parse_digits(text: &str) -> Option<i64> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY_MICROS: i64 = SECONDS_PER_DAY * MICROS_PER_SECOND;
    /// 0001-01-01, the first day of the common era
    const YEAR_ONE: i32 = -719_162;

    #[test]
    fn reads_dates_across_eras_and_past_year_9999() {
        assert_eq!(parse_date("1970-01-01"), Some(0));
        assert_eq!(parse_date("2024-02-29"), Some(19_782));
        assert_eq!(parse_date("0001-01-01"), Some(YEAR_ONE));
        assert_eq!(parse_date("0001-12-31 BC"), Some(YEAR_ONE - 1));
        // 1 BC is a leap year
        assert_eq!(parse_date("0001-01-01 BC"), Some(YEAR_ONE - 366));
        assert_eq!(parse_date("9999-12-31"), Some(2_932_896));
        assert_eq!(parse_date("10000-01-01"), Some(2_932_897));
        // Postgres's earliest date, Julian day 0
        assert_eq!(parse_date("4714-11-24 BC"), Some(-2_440_588));
    }

    #[test]
    fn reads_timestamps_with_offsets_and_eras() {
        assert_eq!(parse_timestamp("1970-01-01 00:00:01.5"), Some(1_500_000));
        assert_eq!(parse_timestamp("2024-01-01 00:00:01.5+00"), Some(1_704_067_201_500_000));
        assert_eq!(parse_timestamp("1970-01-01 05:30:00+05:30"), Some(0));
        assert_eq!(parse_timestamp("1969-12-31 23:00:00-01"), Some(0));
        assert_eq!(
            parse_timestamp("0001-12-31 23:00:00+00 BC"),
            Some(i64::from(YEAR_ONE - 1) * DAY_MICROS + 23 * 3600 * MICROS_PER_SECOND)
        );
        assert_eq!(parse_timestamp("10000-01-01 00:00:00"), Some(2_932_897 * DAY_MICROS));
    }

    #[test]
    fn reads_times_up_to_the_end_of_the_day() {
        assert_eq!(parse_time("12:34:56.123456"), Some(45_296_123_456));
        assert_eq!(parse_time("00:00:00.5"), Some(500_000));
        assert_eq!(parse_time("24:00:00"), Some(DAY_MICROS));
    }

    #[test]
    fn rejects_what_postgres_does_not_write() {
        for text in [
            "",
            "2024-13-01",
            "2024-01-32",
            "0000-01-01",
            "2024-01",
            "20x4-01-01",
            "2024-01-01 BC BC",
        ] {
            assert_eq!(parse_date(text), None, "{text}");
        }
        for text in [
            "2024-01-01",
            "2024-01-01 25:00:00",
            "2024-01-01 00:00:00.1234567",
            "2024-01-01 0:0",
        ] {
            assert_eq!(parse_timestamp(text), None, "{text}");
        }
    }

    #[test]
    fn rejects_timestamps_beyond_arrow_microseconds() {
        assert_eq!(parse_timestamp("294277-01-01 00:00:00"), None);
    }
}
