use std::fmt;
use std::str::FromStr;

use google_cloud_wkt::Timestamp;

use crate::{Error, Result};

const NANOS_PER_SECOND: i128 = 1_000_000_000;

/// A commit timestamp of the database: a read from it yields the changes committed after it. Its text form is
/// RFC 3339 in UTC with up to nanoseconds, as Spanner writes timestamps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SpannerPosition {
    /// nanoseconds since the Unix epoch
    nanos: i128,
}

impl SpannerPosition {
    /// Nanoseconds since the Unix epoch.
    pub fn nanos(&self) -> i128 {
        self.nanos
    }

    /// The position just before this one: a read from it yields the changes committed at this one too.
    pub(crate) fn before(&self) -> Self {
        Self { nanos: self.nanos - 1 }
    }

    fn timestamp(&self) -> Result<Timestamp> {
        let seconds = self.nanos.div_euclid(NANOS_PER_SECOND);
        let nanos = self.nanos.rem_euclid(NANOS_PER_SECOND);
        i64::try_from(seconds)
            .ok()
            .and_then(|seconds| Timestamp::new(seconds, nanos as i32).ok())
            .ok_or_else(|| Error::InvalidPosition {
                text: self.nanos.to_string(),
                message: "out of the range of a timestamp".to_owned(),
            })
    }

    /// The text Spanner takes for a timestamp parameter.
    pub(crate) fn to_rfc3339(self) -> Result<String> {
        Ok(String::from(self.timestamp()?))
    }
}

impl fmt::Display for SpannerPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.timestamp() {
            Ok(timestamp) => f.write_str(&String::from(timestamp)),
            Err(_) => write!(f, "{} ns", self.nanos),
        }
    }
}

impl FromStr for SpannerPosition {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self> {
        let timestamp = Timestamp::try_from(text).map_err(|err| Error::InvalidPosition {
            text: text.to_owned(),
            message: format!("not an RFC 3339 timestamp: {err}"),
        })?;
        Ok(Self::from(timestamp))
    }
}

impl From<Timestamp> for SpannerPosition {
    fn from(timestamp: Timestamp) -> Self {
        Self {
            nanos: i128::from(timestamp.seconds()) * NANOS_PER_SECOND + i128::from(timestamp.nanos()),
        }
    }
}

cdcx_core::serialize_as_text!(SpannerPosition);

impl cdcx_core::Position for SpannerPosition {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_its_text_with_nanoseconds() {
        let position: SpannerPosition = "2026-12-16T22:45:33.123456789Z".parse().unwrap();
        let text = position.to_string();

        assert_eq!(text.parse::<SpannerPosition>().unwrap(), position);
        assert_eq!(position.nanos() % NANOS_PER_SECOND, 123_456_789);
        assert!(text.ends_with('Z'), "{text}");
    }

    #[test]
    fn serializes_as_its_text() {
        let position: SpannerPosition = "2026-12-16T22:45:33.123456789Z".parse().unwrap();
        let json = serde_json::to_string(&position).unwrap();

        assert_eq!(json, format!("\"{position}\""));
        assert_eq!(serde_json::from_str::<SpannerPosition>(&json).unwrap(), position);
    }

    #[test]
    fn orders_by_time_and_steps_back_one_nanosecond() {
        let earlier: SpannerPosition = "2026-12-16T22:45:33Z".parse().unwrap();
        let later: SpannerPosition = "2026-12-16T22:45:33.000000001Z".parse().unwrap();

        assert!(earlier < later);
        assert_eq!(later.before(), earlier);
    }

    #[test]
    fn rejects_text_that_is_not_a_timestamp() {
        let err = "0/16B3748".parse::<SpannerPosition>().unwrap_err().to_string();

        assert!(err.contains("0/16B3748"), "{err}");
    }
}
