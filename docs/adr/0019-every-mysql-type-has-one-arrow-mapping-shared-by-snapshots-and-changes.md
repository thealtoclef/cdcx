# Every MySQL type has one Arrow mapping shared by snapshots and changes

A MySQL value arrives two ways: in a rows event, and in a query's binary protocol result for a snapshot. Some
types are encoded differently: the binlog writes a `timestamp` as epoch seconds, a `set` as a bit mask, an `enum`
as its index, a `year` as text (`0000` as `1900`), `json` in MySQL's binary form, and a `binary(n)` without its
trailing zero bytes. Binary JSON keeps a decimal, a date, a time and any other non-JSON scalar as an opaque value,
which the decoder writes as MySQL's text does, as a snapshot reads it: a decimal as a number, a date or time as a
string, any other as `base64:type<n>:<data>`. A JSON number keeps every digit it has (`serde_json`'s
`arbitrary_precision`), so a decimal in a document is not rounded to a double. A snapshot row and a change of the same row must be equal.

## Considered Options

- Read snapshots in the text protocol and parse text; or the binary protocol, whose values arrive typed.
- Map types as the Arrow-native MySQL readers do: the ADBC Driver Foundry's MySQL driver, DuckDB's MySQL scanner,
  Supermetal and Spice.ai (DataFusion's table providers). They agree on exact integer widths that keep
  `unsigned`; they differ on `bit` (bytes, or UInt64), `time` (Time64, or text), `tinyint(1)` (Boolean, or an
  integer), `enum` (text, or a dictionary) and `json` (tagged `arrow.json`, or plain text).
- Plan snapshot chunks by arithmetic on the key's range, or by walking the key's index.

## Decision

Each column's type is read from `information_schema.COLUMNS` (`DATA_TYPE`, `COLUMN_TYPE` for `unsigned` and
labels, the character set, a decimal's precision and scale). Both sources decode into one `Cell` per type, which
builds the Arrow column:

| MySQL | Arrow |
|---|---|
| tinyint, tinyint unsigned | Int8, UInt8 (a `tinyint(1)` too) |
| smallint, smallint unsigned | Int16, UInt16 |
| mediumint, int | Int32 |
| mediumint unsigned, int unsigned | UInt32 |
| bigint, bigint unsigned | Int64, UInt64 |
| year | Int16 |
| float, double | Float32, Float64 |
| decimal(p,s) | Decimal128, or Decimal256 past 38 digits |
| date | Date32 |
| datetime | Timestamp(µs), no zone |
| timestamp | Timestamp(µs, UTC) |
| time | Duration(µs), signed and past a day |
| char, varchar, text, enum, set | Utf8 (an enum as its label, a set as its labels joined by commas) |
| binary, varbinary, blob, bit, spatial types, vector | Binary (a bit as its bytes, a geometry in MySQL's internal form: SRID, then WKB) |
| json | `arrow.json` Utf8 |

cdcx follows what the references agree on, ADBC where they differ, and DuckDB where ADBC does not map a type,
unless the choice loses a value: a `time` is a Duration, as no time of day holds its ±838 hours, and a
`tinyint(1)` stays an integer, as the catalog cannot tell MySQL's `BOOLEAN` from a column that holds any number.

Strings are read in utf8mb4, utf8mb3 and ascii; another character set fails naming the column. A zero date
(`0000-00-00`) fails naming the column, as no Arrow date holds it.

A snapshot reads the binary protocol in a session with `time_zone='+00:00'`, so a `timestamp` arrives as the UTC
instant the binlog's epoch seconds name. Chunks are planned by the core planner, walking the row identity's index
(`ORDER BY key LIMIT 1 OFFSET n`), never by arithmetic on the key's values, since most keys are not evenly spread
integers. A bound is written as a literal of its column's type: numbers bare, binary strings as hexadecimal,
anything else quoted, with a composite key's comparison spelled out (`a > x OR (a = x AND b > y)`) so MySQL
serves it from the index. A partitioned table is split along its partitions, each chunk reading
one with `FROM t PARTITION (p)`. Each page is one statement, sized by the core's adaptive page sizing; before each
page the reader checks the row identity and the chunk's partition and reads the columns again, so a column added mid-chunk, or a table rebuilt,
is followed. Its rows' `_cdc_commit_ts` is the statement's start time, read in the statement itself
(`NOW(6)`), as a Postgres snapshot row carries its page transaction's start.

## Consequences

- A snapshot row and a change of the same row have the same schema and values, tested for every type but
  `vector`.
- A page holds no lock beyond the metadata lock any read takes while it runs, and no transaction between pages.
