//! The Postgres to Arrow type mapping, shared by change reads and snapshots.
//!
//! Values arrive as Postgres text, with session settings that fix its format (`DateStyle=ISO`, `TimeZone=UTC`,
//! `IntervalStyle=iso_8601`, `bytea_output=hex`, `extra_float_digits=3`, `lc_monetary=C`). The reference is
//! Arrow's own Postgres driver, ADBC (`arrow-adbc`, `c/driver/postgresql`). Where cdcx differs, the second
//! reference is DuckDB's Postgres scanner (`duckdb-postgres`), which is also Arrow-native.
//!
//! | Postgres | ADBC | DuckDB | cdcx |
//! |---|---|---|---|
//! | bool | Boolean | Boolean | Boolean |
//! | int2, int4, int8 | Int16, Int32, Int64 | same | same |
//! | float4, float8 | Float32, Float64 | same | same |
//! | text, varchar, bpchar, name, "char" | Utf8 | Utf8 | Utf8 |
//! | bytea | Binary | Binary | Binary |
//! | date | Date32 | Date32 | Date32 |
//! | time | Time64(µs) | Time64(µs) | Time64(µs) |
//! | timestamp | Timestamp(µs) | Timestamp(µs) | Timestamp(µs) |
//! | timestamptz | Timestamp(µs, "UTC") | Timestamp(µs, zone) | Timestamp(µs, "UTC") |
//! | interval | Interval(MonthDayNano) | Interval(MonthDayNano) | Interval(MonthDayNano) |
//! | money | Int64, minor units | Utf8 | Int64, minor units |
//! | enum | Utf8 | Dictionary | Utf8 |
//! | domain | its base type | — | its base type |
//! | array of T | List of T | List of T | List of T |
//! | **composite** | Struct | Struct | Utf8 `arrow.opaque`, row literal |
//! | json, jsonb | Utf8 `arrow.json` | Utf8, or `arrow.json` [1] | Utf8 `arrow.json` |
//! | uuid | FixedSizeBinary(16) `arrow.uuid` | Utf8, or `arrow.uuid` [1] | FixedSizeBinary(16) `arrow.uuid` |
//! | **oid** | Int32 | UInt32 | UInt32 |
//! | numeric(p, s) | Utf8 `arrow.opaque` | Decimal128(p, s) | **Utf8 `arrow.opaque`, `numeric(p,s)`** |
//! | numeric | Utf8 `arrow.opaque` | Float64, or Utf8 by option | Utf8 `arrow.opaque`, `numeric` |
//! | **pg_lsn** | Binary `arrow.opaque` | Utf8 | UInt64 |
//! | **every other type** | Binary `arrow.opaque`, raw bytes | Utf8 | Utf8 `arrow.opaque`, text |
//!
//! A dash marks a type the reference's source does not map explicitly. [1] DuckDB tags json and uuid with
//! Arrow's canonical extension types, and types without an Arrow equivalent with `arrow.opaque`, when
//! `arrow_lossless_conversion` is set. cdcx always tags, as ADBC does: `arrow.json`, `arrow.uuid`, and
//! `arrow.opaque` with `vendor_name` `PostgreSQL` and `type_name` the Postgres type's name, so a consumer knows
//! what each column holds. A consumer that does not know an extension type reads its storage type.
//!
//! The rows in bold are where cdcx differs from ADBC, and why:
//! - **oid**: Postgres defines `oid` as an unsigned 32-bit number. ADBC copies its bytes into an Int32, so an
//!   oid above 2³¹ reads as negative; DuckDB reads it as UInt32, and so does cdcx.
//! - **numeric**: cdcx reads every numeric as opaque text, as ADBC does, but tags it with its declared type
//!   (`numeric(10,2)`), so a consumer can choose a decimal of that precision. DuckDB reads a `numeric(p, s)` as
//!   Decimal128, but Postgres lets that column hold `NaN`, which no decimal holds: one such value
//!   would fail every retry of a read, and a change stream cannot skip it. Text holds every value exactly.
//! - **composite**: cdcx reads a composite as opaque text, Postgres's row literal such as `(2,3)`. Postgres lets a
//!   composite type gain and lose attributes while columns use it, and logical decoding writes each value with the
//!   attributes it had then, which no catalog read later describes: a struct of today's fields would fail every
//!   retry of a read. Debezium, supabase/etl and Materialize read composites as text too.
//! - **pg_lsn** is the 64-bit WAL position it denotes, the same number as `_cdc_position`.
//! - **Every other type** keeps ADBC's `arrow.opaque` tag, but its storage is the type's Postgres text output,
//!   as in DuckDB, rather than ADBC's raw binary bytes: ADBC reads Postgres's binary format, whose bytes no
//!   consumer can decode without the type's binary layout, while Postgres parses the text back.
//!
//! Where no reference decides, cdcx chooses:
//! - A date or timestamp `infinity` becomes `9999-12-31 23:59:59.999999`, and `-infinity` becomes
//!   `0001-01-01 00:00:00`: Arrow has no infinity, and this is the range of Python's `datetime` and of the common
//!   warehouses.
//! - The time `24:00:00` becomes `23:59:59.999999`: Arrow's times of day end before midnight.
//! - Dates and timestamps keep Postgres's whole range, from `4714-11-24 BC` to years past 9999, as Arrow's 32-bit
//!   days and 64-bit microseconds hold them; a timestamp past those microseconds (after year 294246) is an error
//!   naming the table and column.
//! - A multidimensional array is an error naming the table and column.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{BinaryBuilder, Int64Builder, IntervalMonthDayNanoBuilder, StringBuilder, UInt64Builder};
use arrow_array::types::IntervalMonthDayNano;
use arrow_array::{
    Array, ArrayRef, Date32Array, ListArray, StringArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer, OffsetBuffer};
use arrow_schema::ArrowError;
use cdcx_core::types::{TIMESTAMP_ZONE, cast_text, decode_hex, decode_uuids};
use cdcx_core::{AlteredValues, ColumnType};

use super::Lsn;
use super::array::{ArrayError, split_array};
use super::datetime::{is_past_micros_range, parse_date, parse_time, parse_timestamp};
use crate::LOG_TARGET;

/// `money` text with `lc_monetary=C` always has two fractional digits
const MONEY_SCALE: u32 = 2;
/// the vendor of opaque types, as Arrow's Postgres driver names it
const VENDOR_NAME: &str = "PostgreSQL";
const NUMERIC_TYPE_NAME: &str = "numeric";
/// arrays nest only through domains over arrays, so real nesting stays far below this; it bounds a malformed catalog
const MAX_TYPE_DEPTH: usize = 64;
/// `atttypmod` of a column whose type takes no modifier, or was declared without one
const NO_MODIFIER: i32 = -1;
/// a numeric type modifier is `(precision << 16 | scale) + 4`
const NUMERIC_MODIFIER_OFFSET: i32 = 4;
const NANOS_PER_MICRO: i64 = 1_000;
/// Arrow has no infinity, so `infinity` and `-infinity` become the latest and earliest values every common
/// destination and Python's `datetime` hold
const LATEST_DATE: &str = "9999-12-31";
/// `23:59:59.999999`, the latest time of day Arrow holds
const LAST_TIME: i64 = 86_400_000_000 - 1;
const EARLIEST_DATE: &str = "0001-01-01";
const LATEST_TIMESTAMP: &str = "9999-12-31 23:59:59.999999";
const EARLIEST_TIMESTAMP: &str = "0001-01-01 00:00:00";
const LATEST_TIMESTAMPTZ: &str = "9999-12-31 23:59:59.999999+00";
const EARLIEST_TIMESTAMPTZ: &str = "0001-01-01 00:00:00+00";

/// A Postgres scalar type as cdcx reads it from text format.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PgScalar {
    Bool,
    Bytea,
    Int2,
    Int4,
    Int8,
    Oid,
    Float4,
    Float8,
    /// an amount in the currency's minor unit
    Money,
    Date,
    Time,
    Timestamp,
    TimestampTz,
    Interval,
    PgLsn,
    Uuid,
    Json,
    /// text types and enums, as their text
    Text,
    /// a type without an Arrow equivalent, as its Postgres text output, tagged with the Postgres type's name
    Opaque(Arc<str>),
}

impl PgScalar {
    /// The built-in type with this fixed OID and type modifier; other types need the catalog.
    pub(crate) fn builtin(oid: u32, modifier: i32) -> Option<Self> {
        Some(match oid {
            16 => Self::Bool,
            17 => Self::Bytea,
            20 => Self::Int8,
            21 => Self::Int2,
            23 => Self::Int4,
            // text, bpchar, varchar, name, "char"
            25 | 1042 | 1043 | 19 | 18 => Self::Text,
            26 => Self::Oid,
            // json, jsonb
            114 | 3802 => Self::Json,
            700 => Self::Float4,
            701 => Self::Float8,
            790 => Self::Money,
            1082 => Self::Date,
            1083 => Self::Time,
            1114 => Self::Timestamp,
            1184 => Self::TimestampTz,
            1186 => Self::Interval,
            1700 => resolve_numeric(modifier),
            2950 => Self::Uuid,
            3220 => Self::PgLsn,
            _ => return None,
        })
    }

    /// The type cdcx reads this Postgres type as, which decides its Arrow field.
    pub(crate) fn column_type(&self) -> ColumnType {
        match self {
            Self::Bool => ColumnType::Boolean,
            Self::Bytea => ColumnType::Binary,
            Self::Int2 => ColumnType::Int16,
            Self::Int4 => ColumnType::Int32,
            Self::Int8 | Self::Money => ColumnType::Int64,
            Self::Oid => ColumnType::UInt32,
            Self::Float4 => ColumnType::Float32,
            Self::Float8 => ColumnType::Float64,
            Self::Interval => ColumnType::Interval,
            Self::Date => ColumnType::Date,
            Self::Time => ColumnType::Time,
            Self::Timestamp => ColumnType::Timestamp,
            Self::TimestampTz => ColumnType::TimestampUtc,
            Self::PgLsn => ColumnType::UInt64,
            Self::Uuid => ColumnType::Uuid,
            Self::Json => ColumnType::Json,
            Self::Text => ColumnType::Text,
            Self::Opaque(type_name) => ColumnType::Opaque {
                vendor: VENDOR_NAME,
                type_name: Arc::clone(type_name),
            },
        }
    }

    /// Converts values in Postgres text output format (with `DateStyle=ISO`, `TimeZone=UTC`,
    /// `IntervalStyle=iso_8601` and `bytea_output=hex`) to this type's Arrow array. A value that does not convert
    /// exactly is an error, except one no Arrow value of the type holds, which is null and given to `altered`.
    pub(crate) fn convert_text(
        &self,
        values: &StringArray,
        altered: &mut dyn FnMut(Altered),
    ) -> Result<ArrayRef, ArrowError> {
        let data_type = || self.column_type().data_type();
        match self {
            Self::Json | Self::Text | Self::Opaque(_) => Ok(Arc::new(values.clone())),
            Self::Bytea => decode_bytea(values),
            Self::Uuid => decode_uuids(values),
            Self::Interval => decode_intervals(values, altered),
            Self::PgLsn => decode_lsns(values),
            Self::Money => decode_money(values),
            Self::Date => {
                let values = clamp_infinity(values, LATEST_DATE, EARLIEST_DATE);
                let days = decode_each(&values, "date", parse_date)?;
                Ok(Arc::new(Date32Array::from(days)))
            }
            Self::Time => {
                // Arrow's times end before midnight, so Postgres's `24:00:00` becomes the last microsecond of the day
                let micros = decode_each(values, "time", |text| {
                    parse_time(text).map(|micros| micros.min(LAST_TIME))
                })?;
                Ok(Arc::new(Time64MicrosecondArray::from(micros)))
            }
            Self::Timestamp => {
                let values = clamp_infinity(values, LATEST_TIMESTAMP, EARLIEST_TIMESTAMP);
                let micros = decode_timestamps(&values, "timestamp", LATEST_TIMESTAMP, altered)?;
                Ok(Arc::new(TimestampMicrosecondArray::from(micros)))
            }
            Self::TimestampTz => {
                let values = clamp_infinity(values, LATEST_TIMESTAMPTZ, EARLIEST_TIMESTAMPTZ);
                let micros = decode_timestamps(&values, "timestamptz", LATEST_TIMESTAMPTZ, altered)?;
                Ok(Arc::new(
                    TimestampMicrosecondArray::from(micros).with_timezone(TIMESTAMP_ZONE),
                ))
            }
            _ => cast_text(values, &data_type()?),
        }
    }
}

/// Warns once per table, column and reason of the values a read or a snapshot chunk read as null, naming no value.
pub(crate) fn warn_altered(altered: &AlteredValues) {
    for column in altered.iter() {
        tracing::warn!(
            target: LOG_TARGET,
            table = %column.table,
            column = %column.column,
            count = column.count,
            "{}",
            column.reason
        );
    }
}

/// Why a value was read other than as written: the source's data is not cdcx's to fix, so a value no Arrow value of its column's
/// type holds never fails a read; it is counted for a warning instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Altered {
    /// an interval whose time part passes `MonthDayNano`'s nanoseconds
    OverlongInterval,
    /// a multidimensional array in a column read as a list of its element type
    MultidimensionalArray,
    /// a timestamp past Arrow's microseconds (after year 294247), read as `infinity` is
    FarTimestamp,
}

impl Altered {
    pub(crate) fn reason(self) -> &'static str {
        match self {
            Self::OverlongInterval => {
                "Intervals whose time part passes the nanoseconds an Arrow interval holds (about 2.5 million hours) \
                 were read as null"
            }
            Self::FarTimestamp => {
                "Timestamps after year 294247, past the microseconds an Arrow timestamp holds, were read as \
                 9999-12-31 23:59:59.999999, as infinity is"
            }
            Self::MultidimensionalArray => {
                "Multidimensional arrays, which a list of the element type does not hold, were read as null"
            }
        }
    }
}

/// A numeric is its exact text, tagged with its declared type: Postgres lets even a `numeric(p, s)` hold `NaN`, and an
/// undeclared one infinities too, which no Arrow decimal holds, so a typed decimal would make a legal value stop the read for good.
/// The tag (`numeric(10,2)`, or `numeric` without a declared precision) lets a consumer choose its decimal.
fn resolve_numeric(modifier: i32) -> PgScalar {
    if modifier < NUMERIC_MODIFIER_OFFSET {
        return PgScalar::Opaque(NUMERIC_TYPE_NAME.into());
    }
    let modifier = modifier - NUMERIC_MODIFIER_OFFSET;
    let precision = (modifier >> 16) & 0xffff;
    // the scale is an 11-bit signed number since Postgres 15, which allows negative scales
    let scale = ((modifier & 0x7ff) ^ 0x400) - 0x400;
    PgScalar::Opaque(format!("{NUMERIC_TYPE_NAME}({precision},{scale})").into())
}

/// A column's type: a scalar or a one-dimensional array.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PgType {
    Scalar(PgScalar),
    Array {
        element: Box<PgType>,
        /// the element type's `typdelim`
        delimiter: u8,
    },
}

impl PgType {
    /// The type cdcx reads this Postgres type as, which decides its Arrow field.
    pub(crate) fn column_type(&self) -> ColumnType {
        match self {
            Self::Scalar(scalar) => scalar.column_type(),
            Self::Array { element, .. } => ColumnType::List(Box::new(element.column_type())),
        }
    }

    /// Converts values in Postgres text output format to this type's Arrow array; a value no Arrow value of the
    /// type holds is null and given to `altered`.
    pub(crate) fn convert_text(
        &self,
        values: &StringArray,
        altered: &mut dyn FnMut(Altered),
    ) -> Result<ArrayRef, ArrowError> {
        match self {
            Self::Scalar(scalar) => scalar.convert_text(values, altered),
            Self::Array { element, delimiter } => convert_arrays(element, *delimiter, values, altered),
        }
    }
}

/// Domain and array types of the source database, and the names of the types without a fixed OID.
#[derive(Debug, Default)]
pub(crate) struct TypeCatalog {
    /// name and `typtype` of every type that is not a true array
    types: HashMap<u32, (Arc<str>, char)>,
    domains: HashMap<u32, (u32, i32)>,
    arrays: HashMap<u32, (u32, u8)>,
}

/// A type: its OID, name and `typtype`.
pub(crate) type TypeRow = (u32, String, char);
/// A domain: its OID, its base type and the modifier the base type was declared with.
pub(crate) type DomainRow = (u32, u32, i32);
/// A true array type: its OID, its element type and the element type's delimiter.
pub(crate) type ArrayRow = (u32, u32, u8);

impl TypeCatalog {
    pub(crate) fn new(
        types: impl IntoIterator<Item = TypeRow>,
        domains: impl IntoIterator<Item = DomainRow>,
        arrays: impl IntoIterator<Item = ArrayRow>,
    ) -> Self {
        Self {
            types: types
                .into_iter()
                .map(|(oid, name, kind)| (oid, (Arc::from(name), kind)))
                .collect(),
            domains: domains
                .into_iter()
                .map(|(oid, base, modifier)| (oid, (base, modifier)))
                .collect(),
            arrays: arrays
                .into_iter()
                .map(|(oid, element, delimiter)| (oid, (element, delimiter)))
                .collect(),
        }
    }

    /// The column type of a column with this type OID and type modifier (`atttypmod`), or the OID of a type the
    /// catalog does not hold: one dropped since, or committed but not yet visible when the catalog was read.
    pub(crate) fn resolve(&self, oid: u32, modifier: i32) -> Result<PgType, u32> {
        self.resolve_at(oid, modifier, 0)
    }

    fn resolve_at(&self, oid: u32, modifier: i32, depth: usize) -> Result<PgType, u32> {
        let (oid, modifier) = self.base_type(oid, modifier);
        if depth < MAX_TYPE_DEPTH
            && let Some(&(element, delimiter)) = self.arrays.get(&oid)
        {
            // an array column's modifier applies to its elements
            return Ok(PgType::Array {
                element: Box::new(self.resolve_at(element, modifier, depth + 1)?),
                delimiter,
            });
        }
        if let Some(builtin) = PgScalar::builtin(oid, modifier) {
            return Ok(PgType::Scalar(builtin));
        }
        match self.types.get(&oid) {
            Some((_, 'e')) => Ok(PgType::Scalar(PgScalar::Text)),
            Some((name, _)) => Ok(PgType::Scalar(PgScalar::Opaque(Arc::clone(name)))),
            None => Err(oid),
        }
    }

    /// Follows domains down to their base type; a domain's declared modifier applies when the column has none.
    fn base_type(&self, mut oid: u32, mut modifier: i32) -> (u32, i32) {
        // bounded by the number of domains, so a malformed catalog cannot loop
        for _ in 0..=self.domains.len() {
            let Some(&(base, domain_modifier)) = self.domains.get(&oid) else {
                break;
            };
            if modifier == NO_MODIFIER {
                modifier = domain_modifier;
            }
            oid = base;
        }
        (oid, modifier)
    }
}

/// Splits every array into its elements, converts all elements at once with the element type, then rebuilds
/// the lists from their offsets. A multidimensional array, which a list of the element type does not hold, is null.
fn convert_arrays(
    element: &PgType,
    delimiter: u8,
    values: &StringArray,
    altered: &mut dyn FnMut(Altered),
) -> Result<ArrayRef, ArrowError> {
    let mut elements = StringBuilder::new();
    let mut offsets = Vec::with_capacity(values.len() + 1);
    offsets.push(0i32);
    let mut valid = BooleanBufferBuilder::new(values.len());
    let mut count = 0usize;
    for value in values.iter() {
        let mut is_valid = value.is_some();
        if let Some(text) = value {
            let split = split_array(text, delimiter, |item| {
                elements.append_option(item);
                count += 1;
            });
            match split {
                Ok(()) => {}
                Err(ArrayError::Multidimensional) => {
                    altered(Altered::MultidimensionalArray);
                    is_valid = false;
                }
                Err(ArrayError::Malformed(message)) => return Err(ArrowError::CastError(message)),
            }
        }
        valid.append(is_valid);
        let offset = i32::try_from(count)
            .map_err(|_| ArrowError::CastError(format!("{count} array elements overflow a list batch")))?;
        offsets.push(offset);
    }
    let items = element.convert_text(&elements.finish(), altered)?;
    let nulls = NullBuffer::new(valid.finish());
    let nulls = (nulls.null_count() > 0).then_some(nulls);
    let list = ListArray::try_new(
        Arc::new(element.column_type().field("item")?),
        OffsetBuffer::new(offsets.into()),
        items,
        nulls,
    )?;
    Ok(Arc::new(list))
}

/// Money text with `lc_monetary=C`: an optional minus, a dollar sign, comma-grouped digits and two decimals.
fn decode_money(values: &StringArray) -> Result<ArrayRef, ArrowError> {
    let mut builder = Int64Builder::with_capacity(values.len());
    for value in values.iter() {
        match value {
            None => builder.append_null(),
            Some(text) => builder.append_value(parse_money(text)?),
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn parse_money(text: &str) -> Result<i64, ArrowError> {
    let invalid = || ArrowError::CastError(format!("Money value {text} is not in the C locale's output format"));
    let (negative, unsigned) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let amount = unsigned.strip_prefix('$').ok_or_else(invalid)?;
    let (whole, fraction) = amount.split_once('.').ok_or_else(invalid)?;
    if fraction.len() != MONEY_SCALE as usize || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    let mut units: i128 = 0;
    for byte in whole.bytes().filter(|&b| b != b',').chain(fraction.bytes()) {
        let digit = (byte as char).to_digit(10).ok_or_else(invalid)?;
        units = units * 10 + i128::from(digit);
        if units > i128::from(i64::MAX) + 1 {
            return Err(invalid());
        }
    }
    let units = if negative { -units } else { units };
    i64::try_from(units).map_err(|_| invalid())
}

fn decode_lsns(values: &StringArray) -> Result<ArrayRef, ArrowError> {
    let mut builder = UInt64Builder::with_capacity(values.len());
    for value in values.iter() {
        match value {
            None => builder.append_null(),
            Some(text) => {
                let lsn: Lsn = text.parse().map_err(|e| ArrowError::CastError(format!("{e}")))?;
                builder.append_value(lsn.as_u64());
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn decode_intervals(values: &StringArray, altered: &mut dyn FnMut(Altered)) -> Result<ArrayRef, ArrowError> {
    let mut builder = IntervalMonthDayNanoBuilder::with_capacity(values.len());
    for value in values.iter() {
        match value {
            None => builder.append_null(),
            // Postgres 17 stores infinity as every field at its largest, and minus infinity at its smallest, which
            // no finite interval has, so the value stays exact and apart from every other
            Some("infinity") => builder.append_value(IntervalMonthDayNano::new(i32::MAX, i32::MAX, i64::MAX)),
            Some("-infinity") => builder.append_value(IntervalMonthDayNano::new(i32::MIN, i32::MIN, i64::MIN)),
            Some(text) => {
                let interval = pg_interval::Interval::from_iso(text).map_err(|e| {
                    ArrowError::CastError(format!("Interval {text} is not in ISO 8601 output format: {e:?}"))
                })?;
                // Postgres keeps months, days and microseconds apart, as Arrow's interval does; a time part past
                // about 2.5 million hours passes its nanoseconds
                match interval.microseconds.checked_mul(NANOS_PER_MICRO) {
                    Some(nanoseconds) => {
                        builder.append_value(IntervalMonthDayNano::new(interval.months, interval.days, nanoseconds));
                    }
                    None => {
                        altered(Altered::OverlongInterval);
                        builder.append_null();
                    }
                }
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

/// Decodes every value with `parse`; a value it does not read is an error naming the type and the value.
fn decode_each<T>(
    values: &StringArray,
    type_name: &str,
    parse: impl Fn(&str) -> Option<T>,
) -> Result<Vec<Option<T>>, ArrowError> {
    values
        .iter()
        .map(|value| {
            value
                .map(|text| {
                    parse(text).ok_or_else(|| {
                        ArrowError::CastError(format!(
                            "Value {text} is not a {type_name} in Postgres ISO output format"
                        ))
                    })
                })
                .transpose()
        })
        .collect()
}

/// Parses timestamps; one past Arrow's microseconds, which only the last years Postgres holds are and which means
/// what `infinity` does, is read as `latest`, as `infinity` is, and given to `altered`.
fn decode_timestamps(
    values: &StringArray,
    type_name: &str,
    latest: &str,
    altered: &mut dyn FnMut(Altered),
) -> Result<Vec<Option<i64>>, ArrowError> {
    let latest = parse_timestamp(latest)
        .ok_or_else(|| ArrowError::CastError(format!("Latest {type_name} {latest} does not parse")))?;
    values
        .iter()
        .map(|value| {
            let Some(text) = value else {
                return Ok(None);
            };
            if let Some(micros) = parse_timestamp(text) {
                return Ok(Some(micros));
            }
            if is_past_micros_range(text) {
                altered(Altered::FarTimestamp);
                return Ok(Some(latest));
            }
            Err(ArrowError::CastError(format!(
                "Value {text} is not a {type_name} in Postgres ISO output format"
            )))
        })
        .collect()
}

/// Replaces `infinity` and `-infinity` with the latest and earliest values; copies only when one occurs.
fn clamp_infinity<'a>(values: &'a StringArray, latest: &str, earliest: &str) -> Cow<'a, StringArray> {
    let is_infinite = |value: Option<&str>| matches!(value, Some("infinity" | "-infinity"));
    if !values.iter().any(is_infinite) {
        return Cow::Borrowed(values);
    }
    let clamped = values
        .iter()
        .map(|value| match value {
            Some("infinity") => Some(latest),
            Some("-infinity") => Some(earliest),
            other => other,
        })
        .collect();
    Cow::Owned(clamped)
}

fn decode_bytea(values: &StringArray) -> Result<ArrayRef, ArrowError> {
    let mut builder = BinaryBuilder::with_capacity(values.len(), values.value_data().len() / 2);
    let mut bytes = Vec::new();
    for value in values.iter() {
        match value {
            None => builder.append_null(),
            Some(text) => {
                decode_hex_bytea(text, &mut bytes)?;
                builder.append_value(&bytes);
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn decode_hex_bytea(text: &str, out: &mut Vec<u8>) -> Result<(), ArrowError> {
    let invalid = || ArrowError::CastError(format!("Bytea value {text} is not in hex output format"));
    let hex = text.strip_prefix("\\x").ok_or_else(invalid)?.as_bytes();
    decode_hex(hex, out).ok_or_else(invalid)
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{
        Date32Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, IntervalMonthDayNanoType,
        Time64MicrosecondType, TimestampMicrosecondType, UInt32Type, UInt64Type,
    };
    use arrow_array::{Array, StringArray};
    use arrow_schema::{DataType, Field, IntervalUnit, TimeUnit};

    use super::*;

    /// the modifier Postgres stores for `numeric(precision, scale)`
    fn numeric_modifier(precision: i32, scale: i32) -> i32 {
        ((precision << 16) | (scale & 0x7ff)) + 4
    }

    fn convert_with(column_type: PgScalar, values: Vec<Option<&str>>) -> arrow_array::ArrayRef {
        column_type
            .convert_text(&StringArray::from(values), &mut |_| {})
            .unwrap()
    }

    fn builtin(oid: u32, modifier: i32) -> PgScalar {
        PgScalar::builtin(oid, modifier).unwrap()
    }

    fn convert(oid: u32, values: Vec<Option<&str>>) -> arrow_array::ArrayRef {
        convert_with(builtin(oid, -1), values)
    }

    fn convert_err_with(column_type: &PgScalar, value: &str) -> String {
        column_type
            .convert_text(&StringArray::from(vec![Some(value)]), &mut |_| {})
            .unwrap_err()
            .to_string()
    }

    fn convert_err(oid: u32, value: &str) -> String {
        convert_err_with(&builtin(oid, -1), value)
    }

    #[test]
    fn maps_type_oids_to_arrow_types() {
        let expected = [
            (16, DataType::Boolean),
            (17, DataType::Binary),
            (20, DataType::Int64),
            (21, DataType::Int16),
            (23, DataType::Int32),
            (25, DataType::Utf8),
            (26, DataType::UInt32),
            (114, DataType::Utf8),
            (700, DataType::Float32),
            (701, DataType::Float64),
            (790, DataType::Int64),
            (1042, DataType::Utf8),
            (1043, DataType::Utf8),
            (1082, DataType::Date32),
            (1083, DataType::Time64(TimeUnit::Microsecond)),
            (1114, DataType::Timestamp(TimeUnit::Microsecond, None)),
            (1184, DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))),
            (1186, DataType::Interval(IntervalUnit::MonthDayNano)),
            (2950, DataType::FixedSizeBinary(16)),
            (3220, DataType::UInt64),
            (3802, DataType::Utf8),
        ];
        for (oid, data_type) in expected {
            assert_eq!(
                builtin(oid, -1).column_type().data_type().unwrap(),
                data_type,
                "oid {oid}"
            );
        }
    }

    fn extension_name(field: &Field) -> Option<&str> {
        field.extension_type_name()
    }

    #[test]
    fn tags_json_uuid_and_opaque_fields_with_arrow_extension_types() {
        assert_eq!(
            extension_name(&builtin(114, -1).column_type().field("j").unwrap()),
            Some("arrow.json")
        );
        assert_eq!(
            extension_name(&builtin(3802, -1).column_type().field("j").unwrap()),
            Some("arrow.json")
        );
        assert_eq!(
            extension_name(&builtin(2950, -1).column_type().field("u").unwrap()),
            Some("arrow.uuid")
        );
        assert_eq!(extension_name(&builtin(25, -1).column_type().field("t").unwrap()), None);
        let opaque = PgScalar::Opaque("int4range".into()).column_type().field("r").unwrap();
        assert_eq!(extension_name(&opaque), Some("arrow.opaque"));
        let metadata: serde_json::Value = serde_json::from_str(opaque.extension_type_metadata().unwrap()).unwrap();
        assert_eq!(
            metadata,
            serde_json::json!({"type_name": "int4range", "vendor_name": "PostgreSQL"})
        );
        let unconstrained = builtin(1700, -1).column_type().field("n").unwrap();
        assert_eq!(unconstrained.data_type(), &DataType::Utf8);
        assert_eq!(extension_name(&unconstrained), Some("arrow.opaque"));
    }

    #[test]
    fn converts_uuids_to_sixteen_bytes() {
        let array = convert(2950, vec![Some("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"), None]);
        let array = array.as_fixed_size_binary();
        assert_eq!(
            array.value(0),
            [
                0xa0, 0xee, 0xbc, 0x99, 0x9c, 0x0b, 0x4e, 0xf8, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd, 0x38, 0x0a, 0x11
            ]
        );
        assert!(array.is_null(1));
        assert!(convert_err(2950, "a0ee").contains("a0ee"));
    }

    #[test]
    fn maps_numeric_to_text_tagged_with_its_declared_type() {
        let cases = [
            (numeric_modifier(10, 2), "numeric(10,2)"),
            (numeric_modifier(38, 0), "numeric(38,0)"),
            (numeric_modifier(50, 5), "numeric(50,5)"),
            (numeric_modifier(5, -2), "numeric(5,-2)"),
            (-1, "numeric"),
        ];
        for (modifier, type_name) in cases {
            assert_eq!(
                builtin(1700, modifier).column_type(),
                ColumnType::Opaque {
                    vendor: VENDOR_NAME,
                    type_name: type_name.into()
                },
                "modifier {modifier}"
            );
        }
    }

    #[test]
    fn keeps_numeric_text_exactly_including_nan_and_infinity() {
        let values = vec![
            Some("12345.6789"),
            Some("NaN"),
            Some("-Infinity"),
            Some("0.33333333333333333333"),
            None,
        ];
        let array = convert(1700, values.clone());

        assert_eq!(array.as_string::<i32>().iter().collect::<Vec<_>>(), values);
    }

    #[test]
    fn converts_booleans_and_nulls() {
        let array = convert(16, vec![Some("t"), Some("f"), None]);
        let array = array.as_boolean();
        assert!(array.value(0));
        assert!(!array.value(1));
        assert!(array.is_null(2));
    }

    #[test]
    fn converts_integers() {
        assert_eq!(
            convert(21, vec![Some("-32768")]).as_primitive::<Int16Type>().value(0),
            -32768
        );
        assert_eq!(
            convert(23, vec![Some("2147483647")])
                .as_primitive::<Int32Type>()
                .value(0),
            2147483647
        );
        assert_eq!(
            convert(20, vec![Some("-9223372036854775808")])
                .as_primitive::<Int64Type>()
                .value(0),
            i64::MIN
        );
        assert_eq!(
            convert(26, vec![Some("4294967295")])
                .as_primitive::<UInt32Type>()
                .value(0),
            u32::MAX
        );
    }

    #[test]
    fn converts_money_to_minor_units() {
        let array = convert(
            790,
            vec![
                Some("$1,234.56"),
                Some("-$0.05"),
                Some("$92,233,720,368,547,758.07"),
                Some("-$92,233,720,368,547,758.08"),
                None,
            ],
        );
        let array = array.as_primitive::<Int64Type>();
        assert_eq!(&array.values()[..4], &[123_456, -5, i64::MAX, i64::MIN]);
        assert!(array.is_null(4));
        assert!(convert_err(790, "1.00").contains("1.00"));
        assert!(convert_err(790, "$1.0").contains("$1.0"));
    }

    #[test]
    fn converts_lsns_to_integers() {
        let array = convert(3220, vec![Some("16/B374D848"), None]);
        let array = array.as_primitive::<UInt64Type>();
        assert_eq!(array.value(0), 0x16_B374_D848);
        assert!(array.is_null(1));
    }

    #[test]
    fn converts_floats_with_special_values() {
        let array = convert(701, vec![Some("1.5"), Some("NaN"), Some("Infinity"), Some("-Infinity")]);
        let array = array.as_primitive::<Float64Type>();
        assert_eq!(array.value(0), 1.5);
        assert!(array.value(1).is_nan());
        assert_eq!(array.value(2), f64::INFINITY);
        assert_eq!(array.value(3), f64::NEG_INFINITY);
        assert_eq!(
            convert(700, vec![Some("0.25")]).as_primitive::<Float32Type>().value(0),
            0.25
        );
    }

    #[test]
    fn converts_text_types_verbatim() {
        let array = convert(3802, vec![Some(r#"{"a": 1}"#)]);
        assert_eq!(array.as_string::<i32>().value(0), r#"{"a": 1}"#);
    }

    #[test]
    fn converts_bytea_hex() {
        let array = convert(17, vec![Some("\\x00ff10"), Some("\\x")]);
        let array = array.as_binary::<i32>();
        assert_eq!(array.value(0), [0x00, 0xff, 0x10]);
        assert!(array.value(1).is_empty());
    }

    #[test]
    fn rejects_bytea_without_hex_prefix() {
        assert!(convert_err(17, "abc").contains("abc"));
        assert!(convert_err(17, "\\x0").contains("\\x0"));
    }

    #[test]
    fn converts_dates_and_times() {
        assert_eq!(
            convert(1082, vec![Some("2024-02-29")])
                .as_primitive::<Date32Type>()
                .value(0),
            19782
        );
        assert_eq!(
            convert(1083, vec![Some("12:34:56.123456")])
                .as_primitive::<Time64MicrosecondType>()
                .value(0),
            45_296_123_456
        );
        assert_eq!(
            convert(1114, vec![Some("2024-01-01 00:00:01.5")])
                .as_primitive::<TimestampMicrosecondType>()
                .value(0),
            1_704_067_201_500_000
        );
    }

    #[test]
    fn converts_timestamptz_in_utc() {
        let array = convert(1184, vec![Some("2024-01-01 00:00:01.5+00")]);
        assert_eq!(
            array.as_primitive::<TimestampMicrosecondType>().value(0),
            1_704_067_201_500_000
        );
    }

    #[test]
    fn clamps_infinite_dates_and_timestamps_to_the_latest_and_earliest_values() {
        let dates = convert(1082, vec![Some("infinity"), Some("-infinity"), Some("2024-02-29")]);
        let dates = dates.as_primitive::<Date32Type>();
        assert_eq!(dates.values(), &[2_932_896, -719_162, 19782]);
        let latest = 253_402_300_799_999_999;
        let earliest = -62_135_596_800_000_000;
        for oid in [1114, 1184] {
            let array = convert(oid, vec![Some("infinity"), Some("-infinity"), None]);
            let array = array.as_primitive::<TimestampMicrosecondType>();
            assert_eq!(&array.values()[..2], &[latest, earliest], "oid {oid}");
            assert!(array.is_null(2));
        }
    }

    #[test]
    fn converts_iso_intervals_to_month_day_nano() {
        let array = convert(
            1186,
            vec![Some("P1Y2M3DT4H5M6.5S"), Some("P-1DT2H"), Some("PT-0.000001S"), None],
        );
        let array = array.as_primitive::<IntervalMonthDayNanoType>();
        assert_eq!(array.value(0), IntervalMonthDayNano::new(14, 3, 14_706_500_000_000));
        assert_eq!(array.value(1), IntervalMonthDayNano::new(0, -1, 7_200_000_000_000));
        assert_eq!(array.value(2), IntervalMonthDayNano::new(0, 0, -1_000));
        assert!(array.is_null(3));
    }

    #[test]
    fn converts_infinite_intervals_to_the_fields_postgres_stores_them_as() {
        let array = convert(1186, vec![Some("infinity"), Some("-infinity")]);
        let array = array.as_primitive::<IntervalMonthDayNanoType>();
        assert_eq!(array.value(0), IntervalMonthDayNano::new(i32::MAX, i32::MAX, i64::MAX));
        assert_eq!(array.value(1), IntervalMonthDayNano::new(i32::MIN, i32::MIN, i64::MIN));
    }

    #[test]
    fn reads_an_interval_whose_time_overflows_nanoseconds_as_null() {
        let mut altered = Vec::new();
        let array = builtin(1186, -1)
            .convert_text(&StringArray::from(vec![Some("PT2600000H"), Some("PT1H")]), &mut |why| {
                altered.push(why)
            })
            .unwrap();

        assert!(array.is_null(0));
        assert!(array.is_valid(1));
        assert_eq!(altered, [Altered::OverlongInterval]);
    }

    #[test]
    fn reads_timestamps_past_arrow_s_range_as_infinity_is() {
        for (oid, latest) in [(1114, LATEST_TIMESTAMP), (1184, LATEST_TIMESTAMPTZ)] {
            let mut altered = Vec::new();
            let array = builtin(oid, -1)
                .convert_text(
                    &StringArray::from(vec![Some("294270-01-01 00:00:00+00"), Some("infinity")]),
                    &mut |why| altered.push(why),
                )
                .unwrap();
            let array = array.as_primitive::<TimestampMicrosecondType>();

            assert_eq!(array.value(0), parse_timestamp(latest).unwrap());
            assert_eq!(array.value(0), array.value(1));
            assert_eq!(altered, [Altered::FarTimestamp]);
        }
        assert!(convert_err(1114, "294270-01-01 xx").contains("294270"));
    }

    #[test]
    fn rejects_an_interval_that_is_not_iso_8601() {
        assert!(convert_err(1186, "1 day").contains("1 day"));
    }

    fn int4_array() -> PgType {
        PgType::Array {
            element: Box::new(PgType::Scalar(PgScalar::Int4)),
            delimiter: b',',
        }
    }

    #[test]
    fn converts_arrays_to_lists_of_the_element_type() {
        let column_type = int4_array();
        assert_eq!(
            column_type.column_type().field("c").unwrap().data_type().clone(),
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true)))
        );
        let values = StringArray::from(vec![Some("{1,NULL,3}"), None, Some("{}"), Some("[0:1]={7,8}")]);
        let array = column_type.convert_text(&values, &mut |_| {}).unwrap();
        let array = array.as_list::<i32>();
        assert_eq!(
            array.value(0).as_primitive::<Int32Type>().iter().collect::<Vec<_>>(),
            [Some(1), None, Some(3)]
        );
        assert!(array.is_null(1));
        assert_eq!(array.value(2).len(), 0);
        assert_eq!(array.value(3).as_primitive::<Int32Type>().values(), &[7, 8]);
    }

    #[test]
    fn converts_array_elements_with_the_element_type() {
        let err = int4_array()
            .convert_text(&StringArray::from(vec![Some("{1,x}")]), &mut |_| {})
            .unwrap_err()
            .to_string();
        assert!(err.contains('x'), "{err}");
    }

    #[test]
    fn reads_a_multidimensional_array_as_null_and_keeps_the_others() {
        let mut altered = Vec::new();
        let values = StringArray::from(vec![Some("{1,2}"), Some("{{1,2},{3,4}}"), None, Some("{5}")]);

        let array = int4_array()
            .convert_text(&values, &mut |why| altered.push(why))
            .unwrap();

        let array = array.as_list::<i32>();
        assert_eq!(array.value(0).as_primitive::<Int32Type>().values(), &[1, 2]);
        assert!(array.is_null(1) && array.is_null(2));
        assert_eq!(array.value(3).as_primitive::<Int32Type>().values(), &[5]);
        assert_eq!(altered, [Altered::MultidimensionalArray]);
    }

    fn address() -> PgType {
        PgType::Scalar(PgScalar::Opaque("address".into()))
    }

    #[test]
    fn keeps_composites_as_their_row_literal_text() {
        let field = address().column_type().field("c").unwrap();
        assert_eq!(field.data_type(), &DataType::Utf8);
        let values = StringArray::from(vec![Some(r#"("Main St, 1",12345,"{1,2}")"#), None]);
        let array = address().convert_text(&values, &mut |_| {}).unwrap();
        assert_eq!(array.as_string::<i32>().value(0), r#"("Main St, 1",12345,"{1,2}")"#);
        assert!(array.is_null(1));
    }

    #[test]
    fn resolves_arrays_domains_and_composites_from_the_catalog() {
        let money = numeric_modifier(12, 2);
        let catalog = TypeCatalog::new(
            [
                (90001, "mood".to_owned(), 'e'),
                (3904, "int4range".to_owned(), 'r'),
                (603, "box".to_owned(), 'b'),
                (90030, "address".to_owned(), 'c'),
            ],
            [
                // a domain over numeric(12, 2), a domain over that domain, a domain over int4[]
                (90010, 1700, money),
                (90011, 90010, -1),
                (90020, 1007, -1),
            ],
            [
                // an enum's array, _int4, _numeric, an array of the domain, _box and an array of the composite
                (90002, 90001, b','),
                (1007, 23, b','),
                (1231, 1700, b','),
                (90012, 90010, b','),
                (1020, 603, b';'),
                (90031, 90030, b','),
            ],
        );
        let decimal = PgType::Scalar(PgScalar::Opaque("numeric(12,2)".into()));
        let array_of = |element: PgType, delimiter: u8| PgType::Array {
            element: Box::new(element),
            delimiter,
        };
        let text = PgType::Scalar(PgScalar::Text);
        let numeric_text = PgType::Scalar(PgScalar::Opaque("numeric".into()));
        let resolve = |oid, modifier| catalog.resolve(oid, modifier).unwrap();
        assert_eq!(resolve(90001, -1), text);
        assert_eq!(resolve(90002, -1), array_of(text.clone(), b','));
        assert_eq!(resolve(1007, -1), int4_array());
        assert_eq!(resolve(1231, money), array_of(decimal.clone(), b','));
        assert_eq!(resolve(1231, -1), array_of(numeric_text, b','));
        assert_eq!(resolve(90010, -1), decimal);
        assert_eq!(resolve(90011, -1), decimal);
        assert_eq!(resolve(90012, -1), array_of(decimal.clone(), b','));
        assert_eq!(resolve(90020, -1), int4_array());
        assert_eq!(
            resolve(1020, -1),
            array_of(PgType::Scalar(PgScalar::Opaque("box".into())), b';')
        );
        assert_eq!(resolve(90030, -1), address());
        assert_eq!(resolve(90031, -1), array_of(address(), b','));
        assert_eq!(resolve(3904, -1), PgType::Scalar(PgScalar::Opaque("int4range".into())));
        assert_eq!(catalog.resolve(99999, -1), Err(99999));
    }
}
