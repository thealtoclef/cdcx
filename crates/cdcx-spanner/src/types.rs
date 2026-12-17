//! Every Spanner type cdcx reads and its Arrow type, and the decoding of Spanner's values, shared by snapshots and
//! changes: a query returns each value in Spanner's JSON encoding (`google.protobuf.Value`), and a change stream
//! record writes a row's values in the same encoding, so both decode the same way.
//!
//! Spanner has no Arrow driver of its own, so the reference is Google's own mapping of Spanner's types: BigQuery's
//! federated queries and its export to Spanner, whose Arrow form is BigQuery's Storage Read API. The second is the
//! community ADBC driver for Spanner (`adbc-spanner`), built on the same official client as cdcx.
//!
//! | Spanner | Google (BigQuery) | adbc-spanner | cdcx |
//! |---|---|---|---|
//! | BOOL | Boolean | Boolean | Boolean |
//! | INT64 | Int64 | Int64 | Int64 |
//! | FLOAT32, FLOAT64 | Float64 | Float32, Float64 | Float32, Float64 |
//! | NUMERIC | Decimal128(38, 9) | Decimal128(38, 9) | Decimal128(38, 9) |
//! | STRING | Utf8 | Utf8 | Utf8 |
//! | JSON | Utf8, JSON | Utf8 `arrow.json` | Utf8 `arrow.json` |
//! | BYTES | Binary | Binary | Binary |
//! | DATE | Date32 | Date32 | Date32 |
//! | TIMESTAMP | Timestamp(µs, "UTC"), nanoseconds truncated | Timestamp(ns, "UTC"), or µs by option | Timestamp(µs, "UTC") |
//! | **UUID** | — | Utf8 | FixedSizeBinary(16) `arrow.uuid` |
//! | PROTO | Binary, its serialized message | Binary | Binary |
//! | ENUM | Int64, its number | Int64 | Int64 |
//! | ARRAY<T> | List of T | List of T | List of T |
//!
//! A dash marks a type the reference does not map. The row in bold is where cdcx differs, and why:
//! - **UUID** is tagged with Arrow's canonical `arrow.uuid` over its 16 bytes, as a Postgres `uuid` is, rather than
//!   read as text, so a consumer knows it holds a UUID.
//!
//! `FLOAT32` stays Float32 where BigQuery, which has no 32-bit float, widens it. A timestamp is truncated toward the
//! past to a microsecond, as BigQuery does: Arrow's nanosecond timestamps reach only from 1677 to 2262, and
//! Spanner's from year 1 to 9999. A `PROTO` or `ENUM` is its serialized message or its number: their names and
//! fields live only in the proto bundle's descriptors, which a change record does not carry.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float32Builder, Float64Builder, Int64Builder, StringBuilder,
};
use arrow_array::{ArrayRef, ListArray, StringArray, TimestampMicrosecondArray};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_cast::base64::{BASE64_STANDARD as BASE64, Engine};
use arrow_schema::ArrowError;
use cdcx_core::ColumnType;
use cdcx_core::types::{TIMESTAMP_ZONE, cast_text, decode_uuids};
use google_cloud_spanner::model;
use google_cloud_spanner::types::Type;
use google_cloud_spanner::value::{Kind, Value};
use google_cloud_wkt::Timestamp;

/// Spanner keeps NUMERIC values with 38 digits, 9 of them after the decimal point.
const NUMERIC_PRECISION: u8 = 38;
const NUMERIC_SCALE: i8 = 9;
const MICROS_PER_SECOND: i64 = 1_000_000;
const NANOS_PER_MICRO: i32 = 1_000;

/// A column type of a GoogleSQL table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SpannerType {
    Bool,
    Int64,
    Float32,
    Float64,
    Numeric,
    String,
    Json,
    Bytes,
    Date,
    Timestamp,
    Uuid,
    /// a protocol buffer message, by its fully qualified name
    Proto(String),
    /// a protocol buffer enum, by its fully qualified name
    Enum(String),
    Array(Box<SpannerType>),
}

/// A type as Spanner describes it, from a query's metadata or a change record's `column_types`.
struct TypeDescription {
    code: String,
    element: Option<Box<TypeDescription>>,
    proto_type_fqn: String,
    annotation: String,
}

impl SpannerType {
    /// The type of a query's result column.
    pub(crate) fn from_query_type(ty: &Type) -> Result<Self, String> {
        Self::from_description(&describe_query_type(&model::Type::from(ty.clone())))
    }

    /// The type of a column in a change record's `column_types`, a JSON object such as
    /// `{"array_element_type":{"code":"INT64"},"code":"ARRAY"}`.
    pub(crate) fn from_record_type(json: &serde_json::Value) -> Result<Self, String> {
        Self::from_description(&describe_record_type(json)?)
    }

    fn from_description(description: &TypeDescription) -> Result<Self, String> {
        match description.annotation.as_str() {
            "" | "TYPE_ANNOTATION_CODE_UNSPECIFIED" => {}
            annotation => {
                return Err(format!(
                    "{} {annotation} is a PostgreSQL-dialect type; cdcx reads GoogleSQL databases",
                    description.code
                ));
            }
        }
        Ok(match description.code.as_str() {
            "BOOL" => Self::Bool,
            "INT64" => Self::Int64,
            "FLOAT32" => Self::Float32,
            "FLOAT64" => Self::Float64,
            "NUMERIC" => Self::Numeric,
            "STRING" => Self::String,
            "JSON" => Self::Json,
            "BYTES" => Self::Bytes,
            "DATE" => Self::Date,
            "TIMESTAMP" => Self::Timestamp,
            "UUID" => Self::Uuid,
            "PROTO" => Self::Proto(description.proto_type_fqn.clone()),
            "ENUM" => Self::Enum(description.proto_type_fqn.clone()),
            "ARRAY" => {
                let element = description.element.as_deref().ok_or("ARRAY without an element type")?;
                Self::Array(Box::new(Self::from_description(element)?))
            }
            other => return Err(format!("{other} is not a type a table column has")),
        })
    }

    /// The Arrow-facing type: a protocol buffer message is its serialized bytes, an enum its number.
    pub(crate) fn column_type(&self) -> ColumnType {
        match self {
            Self::Bool => ColumnType::Boolean,
            Self::Int64 | Self::Enum(_) => ColumnType::Int64,
            Self::Float32 => ColumnType::Float32,
            Self::Float64 => ColumnType::Float64,
            Self::Numeric => ColumnType::Decimal {
                precision: NUMERIC_PRECISION,
                scale: NUMERIC_SCALE,
            },
            Self::String => ColumnType::Text,
            Self::Json => ColumnType::Json,
            Self::Bytes | Self::Proto(_) => ColumnType::Binary,
            Self::Date => ColumnType::Date,
            Self::Timestamp => ColumnType::TimestampUtc,
            Self::Uuid => ColumnType::Uuid,
            Self::Array(element) => ColumnType::List(Box::new(element.column_type())),
        }
    }

    /// Decodes a value in Spanner's JSON encoding.
    pub(crate) fn decode<V: Wire>(&self, value: &V) -> Result<Option<Cell>, String> {
        if value.is_null() {
            return Ok(None);
        }
        let text = || {
            value
                .text()
                .ok_or_else(|| format!("{} is not a string", value.describe()))
        };
        let cell = match self {
            Self::Bool => Cell::Bool(
                value
                    .boolean()
                    .ok_or_else(|| format!("{} is not a bool", value.describe()))?,
            ),
            Self::Int64 | Self::Enum(_) => {
                let text = text()?;
                Cell::Int(text.parse().map_err(|_| format!("{text:?} is not a 64-bit integer"))?)
            }
            Self::Float32 | Self::Float64 => Cell::Float(decode_float(value)?),
            Self::Numeric | Self::String | Self::Json | Self::Date | Self::Uuid => Cell::Text(text()?.to_owned()),
            Self::Bytes | Self::Proto(_) => {
                let text = text()?;
                Cell::Bytes(
                    BASE64
                        .decode(text)
                        .map_err(|err| format!("{text:?} is not base64: {err}"))?,
                )
            }
            Self::Timestamp => Cell::Int(decode_timestamp(text()?)?),
            Self::Array(element) => {
                let items = value
                    .items()
                    .ok_or_else(|| format!("{} is not an array", value.describe()))?;
                Cell::List(
                    items
                        .into_iter()
                        .map(|item| element.decode(item))
                        .collect::<Result<_, _>>()?,
                )
            }
        };
        Ok(Some(cell))
    }

    /// Whether a snapshot can split a table by a key column of this type: one whose values compare exactly. A
    /// float key can be NaN, which compares with nothing.
    pub(crate) fn splits(&self) -> Result<(), &'static str> {
        match self {
            Self::Bool
            | Self::Int64
            | Self::Numeric
            | Self::String
            | Self::Bytes
            | Self::Date
            | Self::Timestamp
            | Self::Uuid => Ok(()),
            Self::Float32 | Self::Float64 => Err("a float key can be NaN, which no range holds"),
            _ => Err("its values have no order a range can be written in"),
        }
    }

    /// The type of a query parameter of this type.
    pub(crate) fn parameter_type(&self) -> Option<Type> {
        use google_cloud_spanner::types;
        Some(match self {
            Self::Bool => types::bool(),
            Self::Int64 => types::int64(),
            Self::Numeric => types::numeric(),
            Self::String => types::string(),
            Self::Bytes => types::bytes(),
            Self::Date => types::date(),
            Self::Timestamp => types::timestamp(),
            Self::Uuid => types::uuid(),
            _ => return None,
        })
    }
}

fn describe_query_type(ty: &model::Type) -> TypeDescription {
    TypeDescription {
        code: ty.code.name().unwrap_or_default().to_owned(),
        element: ty
            .array_element_type
            .as_deref()
            .map(|element| Box::new(describe_query_type(element))),
        proto_type_fqn: ty.proto_type_fqn.clone(),
        annotation: ty.type_annotation.name().unwrap_or_default().to_owned(),
    }
}

fn describe_record_type(json: &serde_json::Value) -> Result<TypeDescription, String> {
    let field = |name: &str| {
        json.get(name)
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    let code = json
        .get("code")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| format!("type {json} has no code"))?
        .to_owned();
    let element = json
        .get("array_element_type")
        .map(describe_record_type)
        .transpose()?
        .map(Box::new);
    Ok(TypeDescription {
        code,
        element,
        proto_type_fqn: field("proto_type_fqn"),
        annotation: field("type_annotation"),
    })
}

/// A float as Spanner encodes it: a number, or `"NaN"`, `"Infinity"` or `"-Infinity"`.
fn decode_float<V: Wire>(value: &V) -> Result<f64, String> {
    if let Some(number) = value.number() {
        return Ok(number);
    }
    match value.text() {
        Some("NaN") => Ok(f64::NAN),
        Some("Infinity") => Ok(f64::INFINITY),
        Some("-Infinity") => Ok(f64::NEG_INFINITY),
        _ => Err(format!("{} is not a float", value.describe())),
    }
}

/// A timestamp in RFC 3339, in microseconds since the Unix epoch, which hold every year Spanner does (1 to 9999);
/// digits below a microsecond are dropped, as most destinations hold microseconds.
pub(crate) fn decode_timestamp(text: &str) -> Result<i64, String> {
    let timestamp = Timestamp::try_from(text).map_err(|err| format!("{text:?} is not a timestamp: {err}"))?;
    // the seconds are floored and the nanoseconds never negative, so dividing them truncates toward the past
    Ok(timestamp.seconds() * MICROS_PER_SECOND + i64::from(timestamp.nanos() / NANOS_PER_MICRO))
}

/// A value in Spanner's JSON encoding: a query result's `google.protobuf.Value`, or a JSON value of a change record.
pub(crate) trait Wire {
    fn is_null(&self) -> bool;
    fn boolean(&self) -> Option<bool>;
    fn number(&self) -> Option<f64>;
    fn text(&self) -> Option<&str>;
    fn items(&self) -> Option<Vec<&Self>>;
    /// the value, for an error message
    fn describe(&self) -> String;
}

impl Wire for Value {
    fn is_null(&self) -> bool {
        Value::is_null(self)
    }

    fn boolean(&self) -> Option<bool> {
        self.as_bool()
    }

    fn number(&self) -> Option<f64> {
        match self.kind() {
            Kind::Number => self.as_f64(),
            _ => None,
        }
    }

    fn text(&self) -> Option<&str> {
        self.as_str()
    }

    fn items(&self) -> Option<Vec<&Self>> {
        self.as_list().map(|list| list.iter().collect())
    }

    fn describe(&self) -> String {
        format!("{self:?}")
    }
}

impl Wire for serde_json::Value {
    fn is_null(&self) -> bool {
        serde_json::Value::is_null(self)
    }

    fn boolean(&self) -> Option<bool> {
        self.as_bool()
    }

    fn number(&self) -> Option<f64> {
        match self {
            serde_json::Value::Number(number) => number.as_f64(),
            _ => None,
        }
    }

    fn text(&self) -> Option<&str> {
        self.as_str()
    }

    fn items(&self) -> Option<Vec<&Self>> {
        self.as_array().map(|items| items.iter().collect())
    }

    fn describe(&self) -> String {
        self.to_string()
    }
}

/// A decoded value: what each type's Arrow array is built from.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Cell {
    Bool(bool),
    /// an integer, an enum's number, or a timestamp in microseconds
    Int(i64),
    Float(f64),
    /// a string, JSON text, or the text of a NUMERIC, DATE or UUID, parsed when the array is built
    Text(String),
    Bytes(Vec<u8>),
    List(Vec<Option<Cell>>),
}

impl Cell {
    /// The bytes the value takes in a batch, which limits a batch's size.
    pub(crate) fn size(&self) -> usize {
        match self {
            Self::Text(text) => text.len(),
            Self::Bytes(bytes) => bytes.len(),
            Self::List(items) => items.iter().flatten().map(Cell::size).sum::<usize>() + 8,
            _ => 8,
        }
    }
}

/// The Arrow array of a column's values.
pub(crate) fn build_array(column_type: &ColumnType, cells: &[Option<Cell>]) -> Result<ArrayRef, ArrowError> {
    let wrong = |cell: &Cell| ArrowError::CastError(format!("value {cell:?} for a {column_type:?} column"));
    macro_rules! build {
        ($builder:expr, $($pattern:pat => $value:expr),+) => {{
            let mut builder = $builder;
            for cell in cells {
                match cell {
                    None => builder.append_null(),
                    $(Some($pattern) => builder.append_value($value),)+
                    Some(other) => return Err(wrong(other)),
                }
            }
            Arc::new(builder.finish()) as ArrayRef
        }};
    }
    let texts = || -> Result<StringArray, ArrowError> {
        cells
            .iter()
            .map(|cell| match cell {
                None => Ok(None),
                Some(Cell::Text(text)) => Ok(Some(text.as_str())),
                Some(other) => Err(wrong(other)),
            })
            .collect()
    };
    let array = match column_type {
        ColumnType::Boolean => build!(BooleanBuilder::with_capacity(cells.len()), Cell::Bool(value) => *value),
        ColumnType::Int64 => build!(Int64Builder::with_capacity(cells.len()), Cell::Int(value) => *value),
        // a FLOAT32 value is a float32 widened to a float64, so narrowing it back is exact
        ColumnType::Float32 => {
            build!(Float32Builder::with_capacity(cells.len()), Cell::Float(value) => *value as f32)
        }
        ColumnType::Float64 => build!(Float64Builder::with_capacity(cells.len()), Cell::Float(value) => *value),
        ColumnType::Text | ColumnType::Json => {
            build!(StringBuilder::with_capacity(cells.len(), 0), Cell::Text(text) => text)
        }
        ColumnType::Binary => build!(BinaryBuilder::with_capacity(cells.len(), 0), Cell::Bytes(bytes) => bytes),
        ColumnType::Decimal { .. } | ColumnType::Date => cast_text(&texts()?, &column_type.data_type()?)?,
        ColumnType::Uuid => decode_uuids(&texts()?)?,
        ColumnType::TimestampUtc => {
            let micros: TimestampMicrosecondArray = cells
                .iter()
                .map(|cell| match cell {
                    None => Ok(None),
                    Some(Cell::Int(micros)) => Ok(Some(*micros)),
                    Some(other) => Err(wrong(other)),
                })
                .collect::<Result<_, _>>()?;
            Arc::new(micros.with_timezone(TIMESTAMP_ZONE)) as ArrayRef
        }
        ColumnType::List(element) => {
            let mut items = Vec::new();
            let mut lengths = Vec::with_capacity(cells.len());
            let mut valid = Vec::with_capacity(cells.len());
            for cell in cells {
                match cell {
                    None => {
                        lengths.push(0);
                        valid.push(false);
                    }
                    Some(Cell::List(list)) => {
                        lengths.push(list.len());
                        valid.push(true);
                        items.extend(list.iter().cloned());
                    }
                    Some(other) => return Err(wrong(other)),
                }
            }
            let values = build_array(element, &items)?;
            let field = Arc::new(element.field("item")?);
            Arc::new(ListArray::try_new(
                field,
                OffsetBuffer::from_lengths(lengths),
                values,
                Some(NullBuffer::from(valid)),
            )?) as ArrayRef
        }
        other => return Err(ArrowError::CastError(format!("no Spanner column reads as {other:?}"))),
    };
    Ok(array)
}

#[cfg(test)]
mod tests {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Date32Type, Decimal128Type, Float32Type, Int64Type, TimestampMicrosecondType};
    use arrow_schema::DataType;
    use serde_json::json;

    use super::*;

    fn record_type(json: serde_json::Value) -> SpannerType {
        SpannerType::from_record_type(&json).unwrap()
    }

    fn decode_all(spanner_type: &SpannerType, values: &[serde_json::Value]) -> ArrayRef {
        let cells: Vec<Option<Cell>> = values.iter().map(|value| spanner_type.decode(value).unwrap()).collect();
        build_array(&spanner_type.column_type(), &cells).unwrap()
    }

    #[test]
    fn maps_every_column_type_to_its_arrow_type() {
        let cases = [
            (json!({"code": "BOOL"}), DataType::Boolean),
            (json!({"code": "INT64"}), DataType::Int64),
            (json!({"code": "FLOAT32"}), DataType::Float32),
            (json!({"code": "FLOAT64"}), DataType::Float64),
            (json!({"code": "NUMERIC"}), DataType::Decimal128(38, 9)),
            (json!({"code": "STRING"}), DataType::Utf8),
            (json!({"code": "JSON"}), DataType::Utf8),
            (json!({"code": "BYTES"}), DataType::Binary),
            (json!({"code": "DATE"}), DataType::Date32),
            (
                json!({"code": "TIMESTAMP"}),
                DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
            ),
            (json!({"code": "UUID"}), DataType::FixedSizeBinary(16)),
            (
                json!({"code": "PROTO", "proto_type_fqn": "shop.Order"}),
                DataType::Binary,
            ),
            (
                json!({"code": "ENUM", "proto_type_fqn": "shop.Status"}),
                DataType::Int64,
            ),
        ];
        for (json, expected) in cases {
            assert_eq!(
                record_type(json.clone()).column_type().data_type().unwrap(),
                expected,
                "{json}"
            );
        }
        let array = record_type(json!({"code": "ARRAY", "array_element_type": {"code": "STRING"}}));
        assert!(matches!(array.column_type().data_type().unwrap(), DataType::List(_)));
    }

    #[test]
    fn rejects_types_a_table_column_cannot_have_and_postgresql_types() {
        let structure = SpannerType::from_record_type(&json!({"code": "STRUCT"})).unwrap_err();
        let interval = SpannerType::from_record_type(&json!({"code": "INTERVAL"})).unwrap_err();
        let pg =
            SpannerType::from_record_type(&json!({"code": "NUMERIC", "type_annotation": "PG_NUMERIC"})).unwrap_err();

        assert!(structure.contains("STRUCT"), "{structure}");
        assert!(interval.contains("INTERVAL"), "{interval}");
        assert!(pg.contains("PostgreSQL"), "{pg}");
    }

    #[test]
    fn reads_the_same_type_from_a_query_and_from_a_change_record() {
        use google_cloud_spanner::types;
        let query = SpannerType::from_query_type(&types::array(types::timestamp())).unwrap();

        let record = record_type(json!({"array_element_type": {"code": "TIMESTAMP"}, "code": "ARRAY"}));

        assert_eq!(query, record);
    }

    #[test]
    fn decodes_integers_numerics_and_dates_from_their_text() {
        let ints = decode_all(&SpannerType::Int64, &[json!("-9223372036854775808"), json!(null)]);
        let numerics = decode_all(
            &SpannerType::Numeric,
            &[json!("99999999999999999999999999999.999999999")],
        );
        let dates = decode_all(&SpannerType::Date, &[json!("0001-01-01"), json!("9999-12-31")]);

        assert_eq!(ints.as_primitive::<Int64Type>().value(0), i64::MIN);
        assert!(ints.is_null(1));
        assert_eq!(
            numerics.as_primitive::<Decimal128Type>().value(0),
            99_999_999_999_999_999_999_999_999_999_999_999_999
        );
        assert_eq!(dates.as_primitive::<Date32Type>().value(0), -719_162);
        assert_eq!(dates.as_primitive::<Date32Type>().value(1), 2_932_896);
    }

    #[test]
    fn decodes_floats_with_their_special_values() {
        let floats = decode_all(&SpannerType::Float32, &[json!(1.5), json!("NaN"), json!("-Infinity")]);

        let floats = floats.as_primitive::<Float32Type>();
        assert_eq!(floats.value(0), 1.5);
        assert!(floats.value(1).is_nan());
        assert_eq!(floats.value(2), f32::NEG_INFINITY);
    }

    #[test]
    fn decodes_timestamps_in_microseconds_across_spanner_s_range() {
        let timestamps = decode_all(
            &SpannerType::Timestamp,
            &[
                json!("2024-01-02T03:04:05.123456789Z"),
                json!("9999-12-31T23:59:59.999999999Z"),
                json!("0001-01-01T00:00:00Z"),
                json!("1960-01-01T00:00:00.0000009Z"),
            ],
        );

        let micros = timestamps.as_primitive::<TimestampMicrosecondType>();
        assert_eq!(
            micros.values().to_vec(),
            [
                1_704_164_645_123_456,
                253_402_300_799_999_999,
                -62_135_596_800_000_000,
                -315_619_200_000_000
            ]
        );
    }

    #[test]
    fn decodes_bytes_uuids_and_arrays_with_null_elements() {
        let bytes = decode_all(&SpannerType::Bytes, &[json!("AAE=")]);
        let uuids = decode_all(&SpannerType::Uuid, &[json!("69fb626a-d814-4c8f-a2e8-aafcb245b29e")]);
        let arrays = decode_all(
            &SpannerType::Array(Box::new(SpannerType::Int64)),
            &[json!(["1", null, "3"]), json!(null), json!([])],
        );

        assert_eq!(bytes.as_binary::<i32>().value(0), [0, 1]);
        assert_eq!(uuids.as_fixed_size_binary().value(0)[0], 0x69);
        let arrays = arrays.as_list::<i32>();
        assert_eq!(
            arrays.value(0).as_primitive::<Int64Type>().iter().collect::<Vec<_>>(),
            [Some(1), None, Some(3)]
        );
        assert!(arrays.is_null(1));
        assert_eq!(arrays.value(2).len(), 0);
    }

    #[test]
    fn fails_loudly_on_a_value_that_is_not_of_its_type() {
        assert!(SpannerType::Int64.decode(&json!("1.5")).is_err());
        assert!(SpannerType::Bool.decode(&json!("true")).is_err());
        assert!(SpannerType::Bytes.decode(&json!("not base64!")).is_err());
        let uuids = vec![SpannerType::Uuid.decode(&json!("not-a-uuid")).unwrap()];
        assert!(build_array(&ColumnType::Uuid, &uuids).is_err());
    }

    #[test]
    fn decodes_query_values_as_change_record_values() {
        let value = Value::from("2024-01-02T03:04:05.123456789Z");

        let from_query = SpannerType::Timestamp.decode(&value).unwrap();
        let from_record = SpannerType::Timestamp
            .decode(&json!("2024-01-02T03:04:05.123456789Z"))
            .unwrap();

        assert_eq!(from_query, from_record);
    }
}
