//! The Arrow type of every column cdcx reads, whatever its source.
//!
//! A source maps each of its column types to a [`ColumnType`], and the Arrow field follows from it alone, so the
//! same kind of value has the same Arrow type from every source: a Postgres `uuid` and a Spanner `UUID` are both
//! `FixedSizeBinary(16)` tagged `arrow.uuid`. Values without an Arrow equivalent are their source's text, tagged
//! `arrow.opaque` with the source's name for its type. A consumer that does not know an extension type reads its
//! storage type.
//!
//! The decoders here read the text forms engines share: ISO 8601 dates and times, decimals and booleans
//! ([`cast_text`]), hexadecimal bytes ([`decode_hex`]) and uuids ([`decode_uuids`]). A source decodes its own text
//! forms itself and hands the shared ones here.

use std::sync::Arc;

use arrow_array::builder::FixedSizeBinaryBuilder;
use arrow_array::{Array, ArrayRef, StringArray};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::extension::{Json, Opaque, Uuid};
use arrow_schema::{ArrowError, DataType, Field, IntervalUnit, TimeUnit};

/// The zone of every timestamp with a time zone: the values are instants, written in UTC.
pub const TIMESTAMP_ZONE: &str = "UTC";
pub const UUID_BYTES: i32 = 16;
/// The most digits Arrow's Decimal128 holds.
pub const DECIMAL128_MAX_PRECISION: u8 = 38;

/// A column's type as cdcx reads it, which decides its Arrow field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnType {
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
    /// an exact decimal with a declared precision and scale: Decimal128 up to 38 digits, Decimal256 beyond
    Decimal {
        precision: u8,
        scale: i8,
    },
    Date,
    /// a time of day, in microseconds
    Time,
    /// a timestamp without a time zone, in microseconds
    Timestamp,
    /// an instant, in microseconds, written in UTC
    TimestampUtc,
    /// months, days and nanoseconds kept apart, as Postgres and Arrow do
    Interval,
    /// a signed span of time, in microseconds, such as a MySQL `TIME`, which is not a time of day
    Duration,
    Binary,
    Uuid,
    Json,
    Text,
    /// a type without an Arrow equivalent, as its source's text, tagged with the source's name for the type
    Opaque {
        vendor: &'static str,
        type_name: Arc<str>,
    },
    List(Box<ColumnType>),
}

impl ColumnType {
    /// The field of a column of this type, tagged with Arrow's canonical extension type where one applies, on
    /// nested fields too. Every field is nullable: a change may not carry every value, such as a delete that carries only
    /// the key.
    pub fn field(&self, name: &str) -> Result<Field, ArrowError> {
        let mut field = Field::new(name, self.data_type()?, true);
        match self {
            Self::Json => field.try_with_extension_type(Json::default())?,
            Self::Uuid => field.try_with_extension_type(Uuid)?,
            Self::Opaque { vendor, type_name } => {
                field.try_with_extension_type(Opaque::new(type_name.as_ref(), *vendor))?
            }
            _ => {}
        }
        Ok(field)
    }

    pub fn data_type(&self) -> Result<DataType, ArrowError> {
        Ok(match self {
            Self::Boolean => DataType::Boolean,
            Self::Int8 => DataType::Int8,
            Self::Int16 => DataType::Int16,
            Self::Int32 => DataType::Int32,
            Self::Int64 => DataType::Int64,
            Self::UInt8 => DataType::UInt8,
            Self::UInt16 => DataType::UInt16,
            Self::UInt32 => DataType::UInt32,
            Self::UInt64 => DataType::UInt64,
            Self::Float32 => DataType::Float32,
            Self::Float64 => DataType::Float64,
            Self::Decimal { precision, scale } if *precision <= DECIMAL128_MAX_PRECISION => {
                DataType::Decimal128(*precision, *scale)
            }
            Self::Decimal { precision, scale } => DataType::Decimal256(*precision, *scale),
            Self::Date => DataType::Date32,
            Self::Time => DataType::Time64(TimeUnit::Microsecond),
            Self::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::TimestampUtc => DataType::Timestamp(TimeUnit::Microsecond, Some(TIMESTAMP_ZONE.into())),
            Self::Interval => DataType::Interval(IntervalUnit::MonthDayNano),
            Self::Duration => DataType::Duration(TimeUnit::Microsecond),
            Self::Binary => DataType::Binary,
            Self::Uuid => DataType::FixedSizeBinary(UUID_BYTES),
            Self::Json | Self::Text | Self::Opaque { .. } => DataType::Utf8,
            Self::List(element) => DataType::List(Arc::new(element.field("item")?)),
        })
    }
}

/// Parses text with Arrow's casts, which read ISO 8601 dates, times and timestamps, decimal numbers and booleans.
/// A value that does not parse is an error, never a null.
pub fn cast_text(values: &StringArray, data_type: &DataType) -> Result<ArrayRef, ArrowError> {
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    cast_with_options(values, data_type, &options)
}

/// Uuids as 32 hexadecimal digits, in groups separated by hyphens or not.
pub fn decode_uuids(values: &StringArray) -> Result<ArrayRef, ArrowError> {
    let mut builder = FixedSizeBinaryBuilder::with_capacity(values.len(), UUID_BYTES);
    let mut bytes = Vec::with_capacity(UUID_BYTES as usize);
    for value in values.iter() {
        match value {
            None => builder.append_null(),
            Some(text) => {
                let invalid = || ArrowError::CastError(format!("Uuid {text} is not 32 hexadecimal digits"));
                let digits: Vec<u8> = text.bytes().filter(|&b| b != b'-').collect();
                if digits.len() != 2 * UUID_BYTES as usize {
                    return Err(invalid());
                }
                decode_hex(&digits, &mut bytes).ok_or_else(invalid)?;
                builder.append_value(&bytes)?;
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

/// Hexadecimal digits to bytes, or `None` for an odd count or a byte that is not a digit.
pub fn decode_hex(digits: &[u8], out: &mut Vec<u8>) -> Option<()> {
    let (pairs, rest) = digits.as_chunks::<2>();
    if !rest.is_empty() {
        return None;
    }
    out.clear();
    for [high, low] in pairs {
        let high = (*high as char).to_digit(16)?;
        let low = (*low as char).to_digit(16)?;
        out.push((high << 4 | low) as u8);
    }
    Some(())
}

#[cfg(test)]
mod tests {

    use arrow_array::cast::AsArray;
    use arrow_schema::extension::EXTENSION_TYPE_NAME_KEY;

    use super::*;

    fn extension(field: &Field) -> Option<&str> {
        field.metadata().get(EXTENSION_TYPE_NAME_KEY).map(String::as_str)
    }

    #[test]
    fn maps_a_decimal_to_the_narrowest_arrow_decimal_that_holds_its_precision() {
        let narrow = ColumnType::Decimal {
            precision: 38,
            scale: 2,
        };
        let wide = ColumnType::Decimal {
            precision: 65,
            scale: 30,
        };

        assert_eq!(narrow.data_type().unwrap(), DataType::Decimal128(38, 2));
        assert_eq!(wide.data_type().unwrap(), DataType::Decimal256(65, 30));
    }

    #[test]
    fn maps_a_duration_to_microseconds() {
        assert_eq!(
            ColumnType::Duration.data_type().unwrap(),
            DataType::Duration(TimeUnit::Microsecond)
        );
    }

    #[test]
    fn tags_fields_with_canonical_extension_types_on_list_items_too() {
        let opaque = ColumnType::Opaque {
            vendor: "PostgreSQL",
            type_name: "point".into(),
        };
        let nested = ColumnType::List(Box::new(ColumnType::List(Box::new(ColumnType::Json))));

        let field = nested.field("tags").unwrap();

        assert_eq!(extension(&ColumnType::Uuid.field("u").unwrap()), Some("arrow.uuid"));
        assert_eq!(extension(&opaque.field("p").unwrap()), Some("arrow.opaque"));
        let DataType::List(inner) = field.data_type() else {
            panic!("{field:?}");
        };
        let DataType::List(item) = inner.data_type() else {
            panic!("{inner:?}");
        };
        assert_eq!(extension(item), Some("arrow.json"));
        assert!(field.is_nullable());
    }

    #[test]
    fn decodes_uuids_and_fails_on_malformed_ones() {
        let uuids = decode_uuids(&StringArray::from(vec!["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"])).unwrap();
        let err = decode_uuids(&StringArray::from(vec!["a0ee"])).unwrap_err();

        assert_eq!(uuids.as_fixed_size_binary().value(0)[..2], [0xa0, 0xee]);
        assert!(err.to_string().contains("a0ee"), "{err}");
    }
}
