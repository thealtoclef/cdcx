//! The Arrow type of each MySQL column type, and the decoding of its values as the binlog and a snapshot query
//! send them.
//!
//! A column's type comes from the catalog (`information_schema.COLUMNS`), which names what the binlog's minimal
//! row metadata leaves out: an enum's or a set's labels, a string's character set, a decimal's scale. The binlog
//! and a snapshot's binary protocol encode some values differently (a `TIMESTAMP` as seconds since the epoch or as
//! a UTC date and time, an `ENUM` as its index or its label, a `YEAR` as text or a number); both decode to the same
//! [`Cell`], so snapshot and change batches of a table share one Arrow schema and the same values.
//!
//! MySQL has no Arrow driver of its own, so the references are the Arrow-native readers that map it: the ADBC
//! Driver Foundry's MySQL driver (`adbc-drivers/mysql`), DuckDB's MySQL scanner (`duckdb-mysql`), Supermetal's
//! MySQL source, and Spice.ai's MySQL connector, which is DataFusion's (`datafusion-table-providers`). cdcx follows
//! what they agree on, ADBC where they differ, and DuckDB where ADBC does not map a type, unless the choice loses
//! a value or does not load.
//!
//! | MySQL | ADBC | DuckDB | Supermetal | Spice | cdcx |
//! |---|---|---|---|---|---|
//! | tinyint, tinyint unsigned | — | Int8, UInt8 | Int8, UInt8 | Int8 | Int8, UInt8 |
//! | smallint, smallint unsigned | Int16 | Int16, UInt16 | Int16, UInt16 | Int16 | Int16, UInt16 |
//! | mediumint, int (and unsigned) | Int32 | Int32, UInt32 | Int32, UInt32 | Int32 | Int32, UInt32 |
//! | bigint, bigint unsigned | Int64, UInt64 | same | same | Int64 | Int64, UInt64 |
//! | **tinyint(1)** | Boolean or an integer | Boolean by option | Boolean by option | Int8 | Int8 |
//! | year | — | Int32 | — | Int16 | Int16 |
//! | float, double | Float32, Float64 | same | same | same | Float32, Float64 |
//! | decimal(p, s) | Decimal64 (numeric) | Decimal128, Float64 past 38 digits | Decimal128, Decimal256 | Decimal128, Decimal256 | Decimal128, Decimal256 past 38 digits |
//! | date | Date32 | Date32 | — | Date32 | Date32 |
//! | datetime | Timestamp(µs) | Timestamp(µs) | — | Timestamp(µs) | Timestamp(µs) |
//! | timestamp | Timestamp(µs, zone), by query | Timestamp(µs) | — | Timestamp(µs) | Timestamp(µs, "UTC") |
//! | **time** | Time64(µs) | Utf8, or Time64 by option | — | Time64(ns) | Duration(µs) |
//! | char, varchar, text | Utf8 | Utf8 | — | Utf8 | Utf8 |
//! | enum, set | — | Utf8 | — | Dictionary, Utf8 | Utf8 (a set as its labels joined by commas) |
//! | binary, varbinary, blob | Binary | Binary | — | Binary | Binary |
//! | bit(n) | Binary | Binary, Boolean for bit(1) by option | — | UInt64 | Binary |
//! | geometry, vector | — | Binary | — | not read | Binary (geometry as MySQL's internal form: SRID, then WKB) |
//! | json | Utf8 `arrow.json` | Utf8 | — | LargeUtf8 | Utf8 `arrow.json` |
//!
//! A dash marks a type the reference does not document. The rows in bold are where cdcx differs from a
//! reference that maps the type, and why:
//! - **tinyint(1)** is MySQL's `BOOLEAN`, but a `tinyint(1)` column may hold any number from -128 to 127, and the
//!   catalog cannot tell the two apart; reading it as a Boolean would guess, so it stays the integer it is.
//! - **time** is a signed span of up to 838 hours, not a time of day, so no Time64 holds it; DuckDB reads it as
//!   text for the same reason, and cdcx as the Duration it is.
//!
//! Where the references differ, cdcx chooses: `bit(n)` as its bytes, as ADBC and DuckDB, which keeps its width;
//! `timestamp` as the UTC instant MySQL stores, as ADBC; `json` tagged `arrow.json`, as ADBC; an enum as its label,
//! as DuckDB and a Postgres enum; a decimal as a decimal of its declared precision, as Supermetal and Spice, since
//! a Float64 rounds.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, Date32Builder, DurationMicrosecondBuilder, Float32Builder, Float64Builder, Int8Builder,
    Int16Builder, Int32Builder, Int64Builder, StringBuilder, TimestampMicrosecondBuilder, UInt8Builder, UInt16Builder,
    UInt32Builder, UInt64Builder,
};
use arrow_array::{ArrayRef, StringArray};
use arrow_schema::ArrowError;
use cdcx_core::types::{TIMESTAMP_ZONE, cast_text};
use cdcx_core::{AlteredValues, ColumnType};
use encoding_rs::Encoding;
use mysql_async::Value;
use mysql_async::binlog::jsonb::{JsonContainer, JsonDom, JsonNumber, JsonScalar};
use mysql_async::binlog::value::BinlogValue;
use mysql_async::consts::ColumnType as BinlogType;

use crate::LOG_TARGET;
use crate::json_diff::JsonEdit;

const MICROS_PER_SECOND: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;

/// A MySQL column type, as the catalog names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MysqlType {
    Int {
        bytes: u8,
        unsigned: bool,
    },
    Float,
    Double,
    Decimal {
        precision: u8,
        scale: i8,
    },
    Date,
    Datetime,
    Timestamp,
    Time,
    Year,
    /// a string, in any character set: a snapshot reads it converted to UTF-8 by the server, the binlog in the
    /// character set its table map gives
    Text,
    Binary,
    /// `binary(n)`, which the binlog writes without its trailing zero bytes and a query with them
    FixedBinary(usize),
    Enum(Arc<[String]>),
    Set(Arc<[String]>),
    Bit,
    Json,
    /// a spatial type or a vector, read as its bytes
    Bytes,
}

/// Where a value comes from: the binlog and the binary protocol of a query encode some types differently.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Source {
    Binlog,
    Snapshot,
}

/// A decoded value, and why it differs from what the source wrote, when it does.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Decoded {
    /// the value; `None` is a null
    pub(crate) cell: Option<Cell>,
    pub(crate) altered: Option<Altered>,
}

impl Decoded {
    fn value(cell: Option<Cell>) -> Self {
        Self { cell, altered: None }
    }

    fn null(altered: Altered) -> Self {
        Self {
            cell: None,
            altered: Some(altered),
        }
    }
}

/// Why a value was read other than as the source wrote it. The source's data is not cdcx's to fix, so such a value
/// never fails a read: it is read as close as Arrow holds it, never as an invented value, and counted for a warning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Altered {
    /// a zero date, one with a zero month or day, or a day past its month's end, read as null
    InvalidDate,
    /// text with bytes not valid in its character set, read with U+FFFD in place of each invalid sequence
    InvalidText,
    /// text in a character set no decoder here reads, read with U+FFFD in place of each byte outside ASCII
    UndecodedCharset,
    /// a partial JSON update whose edits do not fit the before image's document, read as null
    UnappliedJsonEdits,
}

impl Altered {
    pub(crate) fn reason(self) -> &'static str {
        match self {
            Self::InvalidDate => {
                "Zero dates, dates with a zero month or day, or days past their month's end, which MySQL accepts \
                 outside strict mode and no calendar holds, were read as null"
            }
            Self::InvalidText => {
                "Text with bytes not valid in its character set was read with U+FFFD in place of each invalid \
                 sequence"
            }
            Self::UnappliedJsonEdits => {
                "Partial JSON updates whose edits did not fit the row's document before them were read as null"
            }
            Self::UndecodedCharset => {
                "Text in a character set cdcx does not decode was read with U+FFFD in place of each byte outside \
                 ASCII"
            }
        }
    }
}

/// The character set the binlog wrote a text column's values in, which its table map gives: rows written before a
/// conversion (`CONVERT TO CHARACTER SET`) carry their old one, which the catalog no longer shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Charset {
    /// one `encoding_rs` decodes; MySQL's latin1 is Windows-1252, as its documentation says
    Encoding(&'static Encoding),
    /// utf32, which no encoding of the WHATWG standard `encoding_rs` implements is
    Utf32,
    /// a character set no decoder here reads (dec8, swe7, armscii8, ...); each holds ASCII
    Ascii,
}

impl Charset {
    /// What a snapshot reads text in: the server converts it to the connection's utf8mb4
    pub(crate) const UTF_8: Self = Self::Encoding(encoding_rs::UTF_8);

    /// The character set MySQL names `name`.
    pub(crate) fn from_mysql(name: &str) -> Self {
        let encoding = match name {
            // a text column's rows written while it was binary hold whatever bytes were stored
            "utf8mb4" | "utf8mb3" | "utf8" | "ascii" | "binary" => return Self::UTF_8,
            "latin1" => encoding_rs::WINDOWS_1252,
            "latin2" => encoding_rs::ISO_8859_2,
            "latin5" => encoding_rs::WINDOWS_1254,
            "latin7" => encoding_rs::ISO_8859_13,
            "cp1250" => encoding_rs::WINDOWS_1250,
            "cp1251" => encoding_rs::WINDOWS_1251,
            "cp1256" => encoding_rs::WINDOWS_1256,
            "cp1257" => encoding_rs::WINDOWS_1257,
            "cp866" => encoding_rs::IBM866,
            "greek" => encoding_rs::ISO_8859_7,
            "hebrew" => encoding_rs::ISO_8859_8,
            "koi8r" => encoding_rs::KOI8_R,
            "koi8u" => encoding_rs::KOI8_U,
            "macroman" => encoding_rs::MACINTOSH,
            "tis620" => encoding_rs::WINDOWS_874,
            // the WHATWG Shift_JIS is Windows-31J, MySQL's cp932, a superset of its sjis
            "sjis" | "cp932" => encoding_rs::SHIFT_JIS,
            "ujis" | "eucjpms" => encoding_rs::EUC_JP,
            "euckr" => encoding_rs::EUC_KR,
            "gb2312" | "gbk" => encoding_rs::GBK,
            "gb18030" => encoding_rs::GB18030,
            "big5" => encoding_rs::BIG5,
            "ucs2" | "utf16" => encoding_rs::UTF_16BE,
            "utf16le" => encoding_rs::UTF_16LE,
            "utf32" => return Self::Utf32,
            _ => return Self::Ascii,
        };
        Self::Encoding(encoding)
    }

    /// The text of `bytes`, and why it differs from them when some could not be decoded.
    fn decode(self, bytes: &[u8]) -> (String, Option<Altered>) {
        let replaced = |text: String, altered| {
            let why = text.contains(char::REPLACEMENT_CHARACTER).then_some(altered);
            (text, why)
        };
        match self {
            Self::Encoding(encoding) => {
                let (text, had_errors) = encoding.decode_without_bom_handling(bytes);
                (text.into_owned(), had_errors.then_some(Altered::InvalidText))
            }
            Self::Utf32 => {
                let mut chunks = bytes.chunks(4);
                let text = chunks
                    .by_ref()
                    .map(|chunk| {
                        <[u8; 4]>::try_from(chunk)
                            .ok()
                            .and_then(|word| char::from_u32(u32::from_be_bytes(word)))
                            .unwrap_or(char::REPLACEMENT_CHARACTER)
                    })
                    .collect();
                replaced(text, Altered::InvalidText)
            }
            Self::Ascii => replaced(
                bytes
                    .iter()
                    .map(|&byte| {
                        if byte.is_ascii() {
                            char::from(byte)
                        } else {
                            char::REPLACEMENT_CHARACTER
                        }
                    })
                    .collect(),
                Altered::UndecodedCharset,
            ),
        }
    }
}

/// Warns once per table, column and reason of the values a read or a snapshot chunk altered, naming no value.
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

/// A value decoded from either source, ready for its column's Arrow builder.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Cell {
    Int(i64),
    UInt(u64),
    Float(f32),
    Double(f64),
    /// decimal digits, as MySQL writes them
    Decimal(String),
    /// days since the Unix epoch
    Days(i32),
    /// microseconds: since the Unix epoch for a datetime or timestamp, a signed span for a time
    Micros(i64),
    Text(String),
    Bytes(Vec<u8>),
    /// the edits of a partial JSON update, until the reader applies them to the before image's document
    JsonEdits(Vec<JsonEdit>),
}

impl Cell {
    /// The bytes the value adds to a batch.
    pub(crate) fn size(&self) -> usize {
        match self {
            Self::Decimal(text) | Self::Text(text) => text.len(),
            Self::Bytes(bytes) => bytes.len(),
            _ => 8,
        }
    }
}

/// The bytes a row's values add to a batch.
pub(crate) fn row_size(row: &[Option<Cell>]) -> usize {
    row.iter().flatten().map(Cell::size).sum()
}

/// Why a column's type cannot be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnsupportedType(pub(crate) String);

impl MysqlType {
    /// The type of a catalog column: its `DATA_TYPE`, `COLUMN_TYPE` (which carries `unsigned` and an enum's or a
    /// set's labels), character set, and a decimal's precision and scale.
    pub(crate) fn from_catalog(
        data_type: &str,
        column_type: &str,
        charset: Option<&str>,
        precision: Option<u64>,
        scale: Option<u64>,
    ) -> Result<Self, UnsupportedType> {
        let unsigned = column_type.contains("unsigned");
        let int = |bytes| Ok(Self::Int { bytes, unsigned });
        let text = || match charset {
            Some(_) => Ok(Self::Text),
            None => Ok(Self::Binary),
        };
        match data_type {
            "tinyint" => int(1),
            "smallint" => int(2),
            "mediumint" => int(3),
            "int" | "integer" => int(4),
            "bigint" => int(8),
            "float" => Ok(Self::Float),
            "double" | "real" => Ok(Self::Double),
            "decimal" | "numeric" => {
                let precision = precision.and_then(|p| u8::try_from(p).ok());
                let scale = scale.and_then(|s| i8::try_from(s).ok());
                match precision.zip(scale) {
                    Some((precision, scale)) => Ok(Self::Decimal { precision, scale }),
                    None => Err(UnsupportedType(format!("{column_type} without a precision and scale"))),
                }
            }
            "date" => Ok(Self::Date),
            "datetime" => Ok(Self::Datetime),
            "timestamp" => Ok(Self::Timestamp),
            "time" => Ok(Self::Time),
            "year" => Ok(Self::Year),
            "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" => text(),
            "binary" => Ok(Self::FixedBinary(parse_width(column_type)?)),
            "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => Ok(Self::Binary),
            "enum" => Ok(Self::Enum(parse_labels(column_type, "enum")?)),
            "set" => Ok(Self::Set(parse_labels(column_type, "set")?)),
            "bit" => Ok(Self::Bit),
            "json" => Ok(Self::Json),
            "geometry" | "point" | "linestring" | "polygon" | "multipoint" | "multilinestring" | "multipolygon"
            | "geometrycollection" | "geomcollection" | "vector" => Ok(Self::Bytes),
            other => Err(UnsupportedType(other.to_owned())),
        }
    }

    pub(crate) fn column_type(&self) -> ColumnType {
        match self {
            Self::Int { bytes, unsigned } => match (bytes, unsigned) {
                (1, false) => ColumnType::Int8,
                (1, true) => ColumnType::UInt8,
                (2, false) => ColumnType::Int16,
                (2, true) => ColumnType::UInt16,
                (3 | 4, false) => ColumnType::Int32,
                (3 | 4, true) => ColumnType::UInt32,
                (_, false) => ColumnType::Int64,
                (_, true) => ColumnType::UInt64,
            },
            Self::Year => ColumnType::Int16,
            Self::Float => ColumnType::Float32,
            Self::Double => ColumnType::Float64,
            Self::Decimal { precision, scale } => ColumnType::Decimal {
                precision: *precision,
                scale: *scale,
            },
            Self::Date => ColumnType::Date,
            Self::Datetime => ColumnType::Timestamp,
            Self::Timestamp => ColumnType::TimestampUtc,
            Self::Time => ColumnType::Duration,
            Self::Text | Self::Enum(_) | Self::Set(_) => ColumnType::Text,
            Self::Binary | Self::FixedBinary(_) | Self::Bytes | Self::Bit => ColumnType::Binary,
            Self::Json => ColumnType::Json,
        }
    }

    /// Whether values the binlog wrote as `binlog` (with its signedness and table map metadata) read as this type
    /// would: the same kind of value, no wider, of the same signedness, and a decimal of no more digits on either
    /// side of the point. A column a DDL redefined may hold other values in the rows before it.
    pub(crate) fn reads_binlog_column(&self, binlog: BinlogType, unsigned: bool, metadata: &[u8]) -> bool {
        use BinlogType as B;
        let width = match binlog {
            B::MYSQL_TYPE_TINY => 1,
            B::MYSQL_TYPE_SHORT => 2,
            B::MYSQL_TYPE_INT24 => 3,
            B::MYSQL_TYPE_LONG => 4,
            B::MYSQL_TYPE_LONGLONG => 8,
            _ => 0,
        };
        let is_string = matches!(
            binlog,
            B::MYSQL_TYPE_VARCHAR
                | B::MYSQL_TYPE_VAR_STRING
                | B::MYSQL_TYPE_STRING
                | B::MYSQL_TYPE_TINY_BLOB
                | B::MYSQL_TYPE_MEDIUM_BLOB
                | B::MYSQL_TYPE_LONG_BLOB
                | B::MYSQL_TYPE_BLOB
        );
        match self {
            Self::Int { bytes, unsigned: ours } => width > 0 && width <= *bytes && unsigned == *ours,
            Self::Decimal { precision, scale } => match (binlog, metadata) {
                (B::MYSQL_TYPE_NEWDECIMAL, [before_precision, before_scale, ..]) => {
                    let (precision, scale) = (i16::from(*precision), i16::from(*scale));
                    let (before_precision, before_scale) = (i16::from(*before_precision), i16::from(*before_scale));
                    before_scale <= scale && before_precision - before_scale <= precision - scale
                }
                _ => false,
            },
            Self::Float => binlog == B::MYSQL_TYPE_FLOAT,
            Self::Double => binlog == B::MYSQL_TYPE_DOUBLE,
            Self::Date => matches!(binlog, B::MYSQL_TYPE_DATE | B::MYSQL_TYPE_NEWDATE),
            Self::Datetime => matches!(binlog, B::MYSQL_TYPE_DATETIME | B::MYSQL_TYPE_DATETIME2),
            Self::Timestamp => matches!(binlog, B::MYSQL_TYPE_TIMESTAMP | B::MYSQL_TYPE_TIMESTAMP2),
            Self::Time => matches!(binlog, B::MYSQL_TYPE_TIME | B::MYSQL_TYPE_TIME2),
            Self::Year => binlog == B::MYSQL_TYPE_YEAR,
            Self::Text | Self::Binary | Self::FixedBinary(_) => is_string,
            Self::Enum(_) => binlog == B::MYSQL_TYPE_ENUM,
            Self::Set(_) => binlog == B::MYSQL_TYPE_SET,
            Self::Bit => binlog == B::MYSQL_TYPE_BIT,
            Self::Json => binlog == B::MYSQL_TYPE_JSON,
            Self::Bytes => matches!(binlog, B::MYSQL_TYPE_GEOMETRY | B::MYSQL_TYPE_VECTOR),
        }
    }

    /// Decodes one value as `source` encodes it; a value of an unexpected shape is an error naming it.
    pub(crate) fn decode(&self, value: Value, source: Source) -> Result<Decoded, String> {
        let unexpected = |value: &Value| format!("unexpected value {value:?} for a {self:?} column");
        let invalid_date = || Ok(Decoded::null(Altered::InvalidDate));
        let cell = match (self, value) {
            (_, Value::NULL) => return Ok(Decoded::value(None)),
            // mysql_common reads a signed 24-bit binlog value without extending its sign
            (
                Self::Int {
                    bytes: 3,
                    unsigned: false,
                },
                Value::Int(n),
            ) if source == Source::Binlog && n >= 0x80_0000 => Cell::Int(n - 0x100_0000),
            (Self::Int { .. } | Self::Year, Value::Int(n)) => Cell::Int(n),
            (Self::Int { .. }, Value::UInt(n)) => Cell::UInt(n),
            // the binlog writes a year as text, and the year 0000 as 1900, which no year column holds
            (Self::Year, Value::Bytes(text)) => match parse_ascii::<i64>(&text) {
                Some(1900) => Cell::Int(0),
                Some(year) => Cell::Int(year),
                None => return Err(unexpected(&Value::Bytes(text))),
            },
            (Self::Float, Value::Float(n)) => Cell::Float(n),
            (Self::Double, Value::Double(n)) => Cell::Double(n),
            (Self::Decimal { .. }, Value::Bytes(text)) => Cell::Decimal(into_text(text)?),
            (Self::Date, Value::Date(year, month, day, ..)) => match days_from_civil(year, month, day) {
                Some(days) => Cell::Days(days),
                None => return invalid_date(),
            },
            // a snapshot reads timestamps in the session's UTC time zone
            (Self::Datetime | Self::Timestamp, Value::Date(year, month, day, hour, minute, second, micros)) => {
                match epoch_micros(year, month, day, hour, minute, second, micros) {
                    Some(micros) => Cell::Micros(micros),
                    None => return invalid_date(),
                }
            }
            // the binlog writes a timestamp as seconds since the epoch, with the fraction after a dot, and the zero
            // timestamp as 0: MySQL's timestamps start a second after the epoch, so 0 is no instant
            (Self::Timestamp, Value::Bytes(text)) if source == Source::Binlog => match parse_epoch_seconds(&text) {
                Some(0) => return invalid_date(),
                Some(micros) => Cell::Micros(micros),
                None => return Err(unexpected(&Value::Bytes(text))),
            },
            (Self::Time, Value::Time(negative, days, hours, minutes, seconds, micros)) => {
                let total =
                    ((i64::from(days) * 24 + i64::from(hours)) * 60 + i64::from(minutes)) * 60 + i64::from(seconds);
                let span = total * MICROS_PER_SECOND + i64::from(micros);
                Cell::Micros(if negative { -span } else { span })
            }
            (Self::Text, Value::Bytes(bytes)) => return Ok(decode_text(&bytes, Charset::UTF_8)),
            (Self::FixedBinary(width), Value::Bytes(mut bytes)) if source == Source::Binlog => {
                if bytes.len() < *width {
                    bytes.resize(*width, 0);
                }
                Cell::Bytes(bytes)
            }
            (Self::Binary | Self::FixedBinary(_) | Self::Bytes, Value::Bytes(bytes)) => Cell::Bytes(bytes),
            (Self::Enum(labels), Value::Int(index)) => Cell::Text(enum_label(labels, index)?),
            (Self::Enum(_), Value::Bytes(label)) => return Ok(decode_text(&label, Charset::UTF_8)),
            // the binlog writes a set as a little-endian bit mask of its labels, a query as the labels
            (Self::Set(labels), Value::Bytes(mask)) if source == Source::Binlog => {
                Cell::Text(set_labels(labels, &mask)?)
            }
            (Self::Set(_), Value::Bytes(labels)) => return Ok(decode_text(&labels, Charset::UTF_8)),
            (Self::Bit, Value::Bytes(bytes)) => Cell::Bytes(bytes),
            (Self::Json, Value::Bytes(text)) => Cell::Text(normalize_json(&text)?),
            (_, value) => return Err(unexpected(&value)),
        };
        Ok(Decoded::value(Some(cell)))
    }

    /// Decodes a binlog value: JSON arrives in MySQL's binary form, text in `charset`, every other type as a plain
    /// value.
    pub(crate) fn decode_binlog(&self, value: BinlogValue<'_>, charset: Charset) -> Result<Decoded, String> {
        match (self, value) {
            (Self::Text, BinlogValue::Value(Value::Bytes(bytes))) => Ok(decode_text(&bytes, charset)),
            (Self::Json, BinlogValue::Jsonb(jsonb)) => {
                let dom = jsonb.parse().map_err(|e| format!("invalid binary JSON: {e}"))?;
                Ok(Decoded::value(Some(Cell::Text(json_from_dom(dom)?.to_string()))))
            }
            (_, BinlogValue::Value(value)) => self.decode(value, Source::Binlog),
            (_, BinlogValue::Jsonb(_)) => Err(format!("binary JSON for a {self:?} column")),
            (Self::Json, BinlogValue::JsonDiff(diffs)) => {
                let edits = diffs
                    .iter()
                    .map(|diff| {
                        let value = diff
                            .value()
                            .map(|value| {
                                let dom = value.clone().parse().map_err(|e| format!("invalid binary JSON: {e}"))?;
                                json_from_dom(dom)
                            })
                            .transpose()?;
                        Ok(JsonEdit::new(diff, value))
                    })
                    .collect::<Result<_, String>>()?;
                Ok(Decoded::value(Some(Cell::JsonEdits(edits))))
            }
            (_, BinlogValue::JsonDiff(_)) => Err(format!("a partial JSON update for a {self:?} column")),
        }
    }
}

/// The width of a `binary(n)` from its `COLUMN_TYPE`.
fn parse_width(column_type: &str) -> Result<usize, UnsupportedType> {
    column_type
        .strip_prefix("binary(")
        .and_then(|rest| rest.strip_suffix(')'))
        .and_then(|width| width.parse().ok())
        .ok_or_else(|| UnsupportedType(format!("{column_type}: its width cannot be read")))
}

/// The labels of an enum or a set, from its `COLUMN_TYPE`: `enum('a','it''s')`.
fn parse_labels(column_type: &str, kind: &str) -> Result<Arc<[String]>, UnsupportedType> {
    let invalid = || UnsupportedType(format!("{column_type}: its labels cannot be read"));
    let inner = column_type
        .strip_prefix(kind)
        .and_then(|rest| rest.strip_prefix('('))
        .and_then(|rest| rest.strip_suffix(')'))
        .ok_or_else(invalid)?;
    let mut labels = Vec::new();
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\'' => {
                let mut label = String::new();
                loop {
                    match chars.next().ok_or_else(invalid)? {
                        '\'' if chars.peek() == Some(&'\'') => {
                            chars.next();
                            label.push('\'');
                        }
                        '\'' => break,
                        // the catalog escapes a backslash in a label as two
                        '\\' => label.push(chars.next().ok_or_else(invalid)?),
                        other => label.push(other),
                    }
                }
                labels.push(label);
            }
            ',' => {}
            _ => return Err(invalid()),
        }
    }
    Ok(labels.into())
}

fn enum_label(labels: &[String], index: i64) -> Result<String, String> {
    match index {
        // the index MySQL stores for a value it rejected outside strict mode
        0 => Ok(String::new()),
        index => usize::try_from(index - 1)
            .ok()
            .and_then(|i| labels.get(i))
            .cloned()
            .ok_or_else(|| format!("enum index {index} past its {} labels", labels.len())),
    }
}

fn set_labels(labels: &[String], mask: &[u8]) -> Result<String, String> {
    let mut chosen = Vec::new();
    for (byte_index, byte) in mask.iter().enumerate() {
        for bit in 0..8 {
            if byte & (1 << bit) != 0 {
                let index = byte_index * 8 + bit;
                chosen.push(
                    labels
                        .get(index)
                        .map(String::as_str)
                        .ok_or_else(|| format!("set bit {index} past its {} labels", labels.len()))?,
                );
            }
        }
    }
    Ok(chosen.join(","))
}

fn decode_text(bytes: &[u8], charset: Charset) -> Decoded {
    let (text, altered) = charset.decode(bytes);
    Decoded {
        cell: Some(Cell::Text(text)),
        altered,
    }
}

fn into_text(bytes: Vec<u8>) -> Result<String, String> {
    String::from_utf8(bytes).map_err(|e| format!("text that is not UTF-8: {e}"))
}

fn parse_ascii<T: std::str::FromStr>(bytes: &[u8]) -> Option<T> {
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

/// `seconds` or `seconds.micros` since the Unix epoch, as the binlog writes a timestamp.
fn parse_epoch_seconds(text: &[u8]) -> Option<i64> {
    let text = std::str::from_utf8(text).ok()?;
    let (seconds, fraction) = text.split_once('.').unwrap_or((text, "0"));
    let micros: i64 = format!("{fraction:0<6}").get(..6)?.parse().ok()?;
    seconds
        .parse::<i64>()
        .ok()?
        .checked_mul(MICROS_PER_SECOND)?
        .checked_add(micros)
}

/// Days since the Unix epoch of a proleptic Gregorian date; `None` for MySQL's zero date, dates with a zero month
/// or day, and days past their month's end (`2020-02-31`, which `ALLOW_INVALID_DATES` stores), which are no day.
fn days_from_civil(year: u16, month: u8, day: u8) -> Option<i32> {
    let leap = year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
    let month_days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if !(1..=month_days).contains(&day) {
        return None;
    }
    // Howard Hinnant's days_from_civil
    let y = i64::from(year) - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let year_of_era = y - era * 400;
    let m = i64::from(month);
    let day_of_year = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + i64::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    // a u16 year's days fit an i32
    i32::try_from(era * 146_097 + day_of_era - 719_468).ok()
}

fn epoch_micros(year: u16, month: u8, day: u8, hour: u8, minute: u8, second: u8, micros: u32) -> Option<i64> {
    let days = i64::from(days_from_civil(year, month, day)?);
    let seconds = days * SECONDS_PER_DAY + i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second);
    Some(seconds * MICROS_PER_SECOND + i64::from(micros))
}

/// JSON text in one form, whichever source it came from: parsed and written back compactly.
fn normalize_json(text: &[u8]) -> Result<String, String> {
    serde_json::from_slice::<serde_json::Value>(text)
        .map(|json| json.to_string())
        .map_err(|e| format!("invalid JSON: {e}"))
}

/// A binary JSON document as MySQL writes it as text, which a query reads: a decimal is a number, a date or time a
/// string, any other opaque value `base64:type<n>:<data>`.
fn json_from_dom(dom: JsonDom) -> Result<serde_json::Value, String> {
    Ok(match dom {
        JsonDom::Container(JsonContainer::Array(items)) => {
            serde_json::Value::Array(items.into_iter().map(json_from_dom).collect::<Result<_, _>>()?)
        }
        JsonDom::Container(JsonContainer::Object(fields)) => serde_json::Value::Object(
            fields
                .into_iter()
                .map(|(name, value)| Ok((name, json_from_dom(value)?)))
                .collect::<Result<_, String>>()?,
        ),
        // the library writes a decimal as a string, where MySQL's text has a number
        JsonDom::Scalar(JsonScalar::Number(JsonNumber::Decimal(decimal))) => serde_json::from_str(&decimal.to_string())
            .map_err(|e| format!("invalid decimal {decimal} in binary JSON: {e}"))?,
        JsonDom::Scalar(scalar) => scalar.into(),
    })
}

/// Builds a column's Arrow array from its cells; `None` is a null.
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
    let narrow =
        |n: &dyn std::fmt::Display| ArrowError::CastError(format!("{n} does not fit a {column_type:?} column"));
    // a signed or unsigned integer cell, in the column's integer type when it fits
    macro_rules! build_int {
        ($builder:ident, $int:ty) => {{
            let mut builder = $builder::with_capacity(cells.len());
            for cell in cells {
                match cell {
                    None => builder.append_null(),
                    Some(Cell::Int(n)) => builder.append_value(<$int>::try_from(*n).map_err(|_| narrow(n))?),
                    Some(Cell::UInt(n)) => builder.append_value(<$int>::try_from(*n).map_err(|_| narrow(n))?),
                    Some(other) => return Err(wrong(other)),
                }
            }
            Arc::new(builder.finish()) as ArrayRef
        }};
    }
    let array = match column_type {
        ColumnType::Int8 => build_int!(Int8Builder, i8),
        ColumnType::Int16 => build_int!(Int16Builder, i16),
        ColumnType::Int32 => build_int!(Int32Builder, i32),
        ColumnType::Int64 => build_int!(Int64Builder, i64),
        ColumnType::UInt8 => build_int!(UInt8Builder, u8),
        ColumnType::UInt16 => build_int!(UInt16Builder, u16),
        ColumnType::UInt32 => build_int!(UInt32Builder, u32),
        ColumnType::UInt64 => build_int!(UInt64Builder, u64),
        ColumnType::Float32 => build!(Float32Builder::with_capacity(cells.len()), Cell::Float(n) => *n),
        ColumnType::Float64 => build!(Float64Builder::with_capacity(cells.len()), Cell::Double(n) => *n),
        ColumnType::Decimal { .. } => {
            let text: StringArray = cells
                .iter()
                .map(|cell| match cell {
                    None => Ok(None),
                    Some(Cell::Decimal(text)) => Ok(Some(text.as_str())),
                    Some(other) => Err(wrong(other)),
                })
                .collect::<Result<_, _>>()?;
            cast_text(&text, &column_type.data_type()?)?
        }
        ColumnType::Date => build!(Date32Builder::with_capacity(cells.len()), Cell::Days(n) => *n),
        ColumnType::Timestamp => build!(TimestampMicrosecondBuilder::with_capacity(cells.len()), Cell::Micros(n) => *n),
        ColumnType::TimestampUtc => {
            let array = build!(TimestampMicrosecondBuilder::with_capacity(cells.len()), Cell::Micros(n) => *n);
            let array = array
                .as_any()
                .downcast_ref::<arrow_array::TimestampMicrosecondArray>()
                .ok_or_else(|| ArrowError::CastError("timestamp array".to_owned()))?
                .clone()
                .with_timezone(TIMESTAMP_ZONE);
            Arc::new(array) as ArrayRef
        }
        ColumnType::Duration => build!(DurationMicrosecondBuilder::with_capacity(cells.len()), Cell::Micros(n) => *n),
        ColumnType::Text | ColumnType::Json => {
            build!(StringBuilder::with_capacity(cells.len(), 0), Cell::Text(text) => text)
        }
        ColumnType::Binary => build!(BinaryBuilder::with_capacity(cells.len(), 0), Cell::Bytes(bytes) => bytes),
        other => return Err(ArrowError::CastError(format!("no MySQL column reads as {other:?}"))),
    };
    Ok(array)
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Decimal128Type, DurationMicrosecondType};

    use super::*;

    fn catalog(data_type: &str, column_type: &str) -> MysqlType {
        MysqlType::from_catalog(data_type, column_type, Some("utf8mb4"), Some(10), Some(2)).unwrap()
    }

    #[test]
    fn maps_each_integer_to_the_arrow_integer_of_its_width_and_signedness() {
        let cases = [
            ("tinyint", "tinyint", ColumnType::Int8),
            ("tinyint", "tinyint(1)", ColumnType::Int8),
            ("tinyint", "tinyint unsigned", ColumnType::UInt8),
            ("smallint", "smallint", ColumnType::Int16),
            ("smallint", "smallint unsigned", ColumnType::UInt16),
            ("mediumint", "mediumint", ColumnType::Int32),
            ("mediumint", "mediumint unsigned", ColumnType::UInt32),
            ("int", "int", ColumnType::Int32),
            ("int", "int unsigned", ColumnType::UInt32),
            ("bigint", "bigint", ColumnType::Int64),
            ("bigint", "bigint unsigned", ColumnType::UInt64),
            ("year", "year", ColumnType::Int16),
            ("bit", "bit(4)", ColumnType::Binary),
        ];
        for (data_type, column_type, expected) in cases {
            assert_eq!(catalog(data_type, column_type).column_type(), expected, "{column_type}");
        }
    }

    #[test]
    fn decodes_a_bit_value_as_its_bytes_from_the_binlog_and_a_snapshot() {
        let bits = catalog("bit", "bit(12)");

        let binlog = bits
            .decode(Value::Bytes(vec![0x0a, 0xbc]), Source::Binlog)
            .unwrap()
            .cell;
        let snapshot = bits
            .decode(Value::Bytes(vec![0x0a, 0xbc]), Source::Snapshot)
            .unwrap()
            .cell;

        assert_eq!(binlog, Some(Cell::Bytes(vec![0x0a, 0xbc])));
        assert_eq!(snapshot, binlog);
    }

    #[test]
    fn builds_narrow_integer_columns_and_fails_on_a_value_that_does_not_fit() {
        let cells = [Some(Cell::Int(-128)), None, Some(Cell::Int(127))];
        let bytes = [Some(Cell::UInt(255)), Some(Cell::Int(0))];

        let tiny = build_array(&ColumnType::Int8, &cells).unwrap();
        let unsigned = build_array(&ColumnType::UInt8, &bytes).unwrap();
        let err = build_array(&ColumnType::UInt8, &[Some(Cell::UInt(256))]).unwrap_err();

        assert_eq!(tiny.data_type(), &arrow_schema::DataType::Int8);
        assert_eq!(tiny.null_count(), 1);
        assert_eq!(unsigned.data_type(), &arrow_schema::DataType::UInt8);
        assert!(err.to_string().contains("256"), "{err}");
    }

    #[test]
    fn reads_enum_and_set_labels_with_quotes_and_commas() {
        let labels = parse_labels("enum('a','it''s','x,y')", "enum").unwrap();

        assert_eq!(&*labels, ["a", "it's", "x,y"]);
    }

    #[test]
    fn decodes_enum_and_set_values_alike_from_the_binlog_and_a_snapshot() {
        let mood = catalog("enum", "enum('calm','busy')");
        let tags = catalog("set", "set('a','b','c')");

        assert_eq!(
            mood.decode(Value::Int(2), Source::Binlog).unwrap().cell,
            Some(Cell::Text("busy".into()))
        );
        assert_eq!(
            mood.decode(Value::Bytes(b"busy".to_vec()), Source::Snapshot)
                .unwrap()
                .cell,
            Some(Cell::Text("busy".into()))
        );
        assert_eq!(
            tags.decode(Value::Bytes(vec![0b101]), Source::Binlog).unwrap().cell,
            Some(Cell::Text("a,c".into()))
        );
        assert_eq!(
            tags.decode(Value::Bytes(b"a,c".to_vec()), Source::Snapshot)
                .unwrap()
                .cell,
            Some(Cell::Text("a,c".into()))
        );
    }

    #[test]
    fn decodes_timestamps_alike_from_epoch_seconds_and_a_utc_date() {
        let binlog = MysqlType::Timestamp
            .decode(Value::Bytes(b"86400.5".to_vec()), Source::Binlog)
            .unwrap()
            .cell;
        let snapshot = MysqlType::Timestamp
            .decode(Value::Date(1970, 1, 2, 0, 0, 0, 500_000), Source::Snapshot)
            .unwrap()
            .cell;

        assert_eq!(binlog, Some(Cell::Micros(86_400_500_000)));
        assert_eq!(binlog, snapshot);
    }

    #[test]
    fn decodes_a_time_as_a_signed_span_past_a_day() {
        let span = MysqlType::Time
            .decode(Value::Time(true, 34, 22, 59, 59, 0), Source::Binlog)
            .unwrap()
            .cell;

        assert_eq!(
            span,
            Some(Cell::Micros(-(838 * 3600 + 59 * 60 + 59) * MICROS_PER_SECOND))
        );
        let array = build_array(&ColumnType::Duration, &[span]).unwrap();
        assert_eq!(
            array.as_primitive::<DurationMicrosecondType>().value(0),
            -3_020_399_000_000
        );
    }

    #[test]
    fn sign_extends_a_negative_mediumint_from_the_binlog() {
        let medium = catalog("mediumint", "mediumint");

        assert_eq!(
            medium.decode(Value::Int(0x80_0000), Source::Binlog).unwrap().cell,
            Some(Cell::Int(-8_388_608))
        );
        assert_eq!(
            medium.decode(Value::Int(0x7F_FFFF), Source::Binlog).unwrap().cell,
            Some(Cell::Int(8_388_607))
        );
        assert_eq!(
            medium.decode(Value::Int(-8_388_608), Source::Snapshot).unwrap().cell,
            Some(Cell::Int(-8_388_608))
        );
    }

    #[test]
    fn pads_a_fixed_binary_the_binlog_trimmed_of_its_zero_bytes() {
        let raw = MysqlType::from_catalog("binary", "binary(3)", None, None, None).unwrap();

        assert_eq!(
            raw.decode(Value::Bytes(vec![0x00, 0xFF]), Source::Binlog).unwrap().cell,
            Some(Cell::Bytes(vec![0x00, 0xFF, 0x00]))
        );
        assert_eq!(
            raw.decode(Value::Bytes(vec![0x00, 0xFF, 0x00]), Source::Snapshot)
                .unwrap()
                .cell,
            Some(Cell::Bytes(vec![0x00, 0xFF, 0x00]))
        );
    }

    #[test]
    fn decodes_the_year_0000_the_binlog_writes_as_1900() {
        assert_eq!(
            MysqlType::Year
                .decode(Value::Bytes(b"1900".to_vec()), Source::Binlog)
                .unwrap()
                .cell,
            Some(Cell::Int(0))
        );
        assert_eq!(
            MysqlType::Year.decode(Value::Int(0), Source::Snapshot).unwrap().cell,
            Some(Cell::Int(0))
        );
    }

    #[test]
    fn reads_zero_partial_and_invalid_dates_as_null_never_as_a_date() {
        let invalid_dates = [
            Value::Date(0, 0, 0, 0, 0, 0, 0),
            Value::Date(2024, 0, 0, 0, 0, 0, 0),
            Value::Date(2024, 3, 0, 10, 30, 0, 0),
            Value::Date(2020, 2, 30, 0, 0, 0, 0),
            Value::Date(2023, 2, 29, 0, 0, 0, 0),
            Value::Date(2024, 4, 31, 0, 0, 0, 0),
        ];
        let columns = [
            (MysqlType::Date, Source::Binlog),
            (MysqlType::Date, Source::Snapshot),
            (MysqlType::Datetime, Source::Binlog),
            (MysqlType::Datetime, Source::Snapshot),
            (MysqlType::Timestamp, Source::Snapshot),
        ];
        let zero = Decoded {
            cell: None,
            altered: Some(Altered::InvalidDate),
        };

        for value in invalid_dates {
            for (column, source) in &columns {
                assert_eq!(
                    column.decode(value.clone(), *source).unwrap(),
                    zero,
                    "{column:?} {value:?}"
                );
            }
        }
        // the binlog writes a zero timestamp as 0 seconds; no timestamp MySQL holds is the epoch itself
        for text in [&b"0"[..], b"0.000000"] {
            assert_eq!(
                MysqlType::Timestamp
                    .decode(Value::Bytes(text.to_vec()), Source::Binlog)
                    .unwrap(),
                zero
            );
        }
    }

    #[test]
    fn decodes_valid_dates_alike_from_the_binlog_and_a_snapshot() {
        let day = Value::Date(2024, 2, 29, 0, 0, 0, 0);
        let moment = Value::Date(2024, 2, 29, 13, 45, 7, 250_000);
        let micros = (19_782 * SECONDS_PER_DAY + 13 * 3600 + 45 * 60 + 7) * MICROS_PER_SECOND + 250_000;

        for source in [Source::Binlog, Source::Snapshot] {
            assert_eq!(
                MysqlType::Date.decode(day.clone(), source).unwrap().cell,
                Some(Cell::Days(19_782))
            );
            assert_eq!(
                MysqlType::Datetime.decode(moment.clone(), source).unwrap().cell,
                Some(Cell::Micros(micros))
            );
        }
        assert_eq!(
            MysqlType::Timestamp
                .decode(
                    Value::Bytes(format!("{}.25", micros / MICROS_PER_SECOND).into_bytes()),
                    Source::Binlog
                )
                .unwrap(),
            MysqlType::Timestamp.decode(moment, Source::Snapshot).unwrap()
        );
    }

    #[test]
    fn builds_decimals_exactly() {
        let ty = catalog("decimal", "decimal(10,2)").column_type();

        let array = build_array(&ty, &[Some(Cell::Decimal("-12.50".into())), None]).unwrap();

        assert_eq!(array.as_primitive::<Decimal128Type>().value(0), -1250);
        assert!(array.is_null(1));
    }

    #[test]
    fn reads_a_string_in_any_character_set_as_text() {
        for charset in ["latin1", "sjis", "utf16", "dec8"] {
            assert_eq!(
                MysqlType::from_catalog("varchar", "varchar(10)", Some(charset), None, None),
                Ok(MysqlType::Text),
                "{charset}"
            );
        }
    }

    #[test]
    fn decodes_binlog_text_from_the_character_set_it_was_written_in() {
        let cases: [(&str, &[u8], &str); 9] = [
            ("utf8mb4", "café €".as_bytes(), "café €"),
            ("latin1", &[0x63, 0x61, 0x66, 0xE9, 0x20, 0x80], "café €"),
            ("latin2", &[0xB9], "š"),
            ("cp1251", &[0xC4, 0xE0], "Да"),
            ("sjis", &[0x93, 0xFA, 0x96, 0x7B], "日本"),
            ("gbk", &[0xD6, 0xD0], "中"),
            ("utf16", &[0x00, 0x41, 0x26, 0x3A], "A☺"),
            ("utf16le", &[0x41, 0x00], "A"),
            ("utf32", &[0x00, 0x01, 0xF6, 0x00], "😀"),
        ];

        for (charset, bytes, text) in cases {
            assert_eq!(
                MysqlType::Text
                    .decode_binlog(
                        BinlogValue::Value(Value::Bytes(bytes.to_vec())),
                        Charset::from_mysql(charset)
                    )
                    .unwrap(),
                Decoded::value(Some(Cell::Text(text.into()))),
                "{charset}"
            );
        }
    }

    #[test]
    fn replaces_invalid_text_and_counts_it_instead_of_failing() {
        let invalid = Decoded {
            cell: Some(Cell::Text("a\u{FFFD}b".into())),
            altered: Some(Altered::InvalidText),
        };

        assert_eq!(
            MysqlType::Text
                .decode_binlog(
                    BinlogValue::Value(Value::Bytes(vec![b'a', 0xFF, b'b'])),
                    Charset::from_mysql("utf8mb4")
                )
                .unwrap(),
            invalid
        );
        assert_eq!(
            MysqlType::Text
                .decode(Value::Bytes(vec![b'a', 0xFF, b'b']), Source::Snapshot)
                .unwrap(),
            invalid
        );
        assert_eq!(
            MysqlType::Text
                .decode_binlog(
                    BinlogValue::Value(Value::Bytes(vec![b'a', 0xE9, b'b'])),
                    Charset::from_mysql("dec8")
                )
                .unwrap(),
            Decoded {
                cell: Some(Cell::Text("a\u{FFFD}b".into())),
                altered: Some(Altered::UndecodedCharset),
            }
        );
        assert_eq!(
            MysqlType::Text
                .decode_binlog(
                    BinlogValue::Value(Value::Bytes(b"plain".to_vec())),
                    Charset::from_mysql("dec8")
                )
                .unwrap(),
            Decoded::value(Some(Cell::Text("plain".into())))
        );
    }

    #[test]
    fn writes_json_compactly_whichever_source_it_came_from() {
        let json = MysqlType::Json
            .decode(Value::Bytes(br#"{"a": [1, 2]}"#.to_vec()), Source::Snapshot)
            .unwrap()
            .cell;

        assert_eq!(json, Some(Cell::Text(r#"{"a":[1,2]}"#.into())));
    }
}
