use std::fmt;
use std::str::FromStr;

/// A point in a source's change stream: a plain value the caller stores and passes back to resume, never one the
/// reader persists. Its text form is what a caller stores; parsing it gives the same position back. Positions are
/// partially ordered: a MySQL GTID set is after another only when it holds every transaction of the other.
pub trait Position: Clone + PartialOrd + fmt::Display + fmt::Debug + FromStr + Send + 'static {}

/// Implements `Serialize` and `Deserialize` for a position as its text form, the form a caller stores, so a
/// position in JSON or any other serde format reads the same as the text it is resumed from.
#[macro_export]
macro_rules! serialize_as_text {
    ($position:ty) => {
        impl ::serde::Serialize for $position {
            fn serialize<S: ::serde::Serializer>(&self, serializer: S) -> ::std::result::Result<S::Ok, S::Error> {
                serializer.collect_str(self)
            }
        }

        impl<'de> ::serde::Deserialize<'de> for $position {
            fn deserialize<D: ::serde::Deserializer<'de>>(deserializer: D) -> ::std::result::Result<Self, D::Error> {
                let text = <::std::string::String as ::serde::Deserialize>::deserialize(deserializer)?;
                text.parse().map_err(<D::Error as ::serde::de::Error>::custom)
            }
        }
    };
}
