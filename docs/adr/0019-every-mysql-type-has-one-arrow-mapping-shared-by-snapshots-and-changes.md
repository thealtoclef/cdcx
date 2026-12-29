# Every MySQL type has one Arrow mapping shared by snapshots and changes

A MySQL value arrives two ways: in a rows event, and in a query's binary protocol result for a snapshot. Some
types are encoded differently: the binlog writes a `timestamp` as epoch seconds, a `set` as a bit mask, an `enum`
as its index, a `year` as text (`0000` as `1900`), `json` in MySQL's binary form, and a `binary(n)` without its
trailing zero bytes. Binary JSON keeps a decimal, a date, a time and any other non-JSON scalar as an opaque value,
which the decoder writes as MySQL's text does, as a snapshot reads it: a decimal as a number, a date or time as a
string, any other as `base64:type<n>:<data>`. A JSON number keeps every digit it has (`serde_json`'s
`arbitrary_precision`), so a decimal in a document is not rounded to a double. A snapshot row and a change of the same row must be equal.

Outside strict `sql_mode`, MySQL stores dates no calendar holds: the zero date `0000-00-00`, a zero datetime or
timestamp, dates with a zero month or day (`2024-00-00`, `2024-05-00`), and under `ALLOW_INVALID_DATES` days past
their month's end (`2020-02-31`). The binlog writes a zero `timestamp` as
epoch second 0. No Arrow date holds them, and destinations reject them. The source's data is not cdcx's to fix,
and the caller often cannot change it: one such row must not stop a snapshot or a read.

## Considered Options

- Read snapshots in the text protocol and parse text; or the binary protocol, whose values arrive typed.
- Map types as the Arrow-native MySQL readers do: the ADBC Driver Foundry's MySQL driver, DuckDB's MySQL scanner,
  Supermetal and Spice.ai (DataFusion's table providers). They agree on exact integer widths that keep
  `unsigned`; they differ on `bit` (bytes, or UInt64), `time` (Time64, or text), `tinyint(1)` (Boolean, or an
  integer), `enum` (text, or a dictionary) and `json` (tagged `arrow.json`, or plain text).
- Plan snapshot chunks by arithmetic on the key's range, or by walking the key's index.
- Read text in a character set other than UTF-8 as an error naming the column, or decode it: with
  `encoding_rs`, Firefox's implementation of the WHATWG encodings, or with ICU's converters, which need a C library.
- Read such a date as an error naming the column, as a sentinel date (the epoch, `0001-01-01`), as the first day
  of its month or year, as text, or as NULL with a warning. Debezium reads a date with a zero year, month or day
  as NULL in a nullable column and as the epoch in a `NOT NULL` one, and a day past its month's end as the epoch
  or as an error, by option. An error stops the pipeline on a value the caller cannot change, a sentinel or a
  first day invents a date the row never held and a destination cannot tell from a real one, and text gives one
  column two types. NULL loses the year and month a partial date holds.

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

Text in any character set is read as Utf8. A snapshot reads it as the server converts it to the connection's
utf8mb4; a change decodes its bytes from the character set its table map gives, with `encoding_rs`, which decodes
the WHATWG encodings: latin1 as Windows-1252, which MySQL's latin1 is, the other legacy single-byte and East Asian
character sets, and UTF-16; utf32 is decoded directly. Bytes not valid in their character set become U+FFFD, and
in a character set none of these decode (dec8, swe7, armscii8, ...), which each hold ASCII, every byte outside ASCII
does; such values are counted and warned of like zero dates.

A zero date, datetime or timestamp, a date with a zero month or day, and a day past its month's end are read as
NULL, in a snapshot and a change alike, in a nullable or a `NOT NULL` column, and the row is kept; a binlog `timestamp` of epoch second 0 is the zero timestamp, since MySQL's
timestamps start a second after the epoch, never `1970-01-01`. A snapshot chunk or a read warns once when it ends
for each column that held such values, with the table, the column and the count, never a value.

A partial JSON update, which `binlog_row_value_options=PARTIAL_JSON` writes as edits of the document (replace,
insert or remove at a path), is read whole: the edits are applied, in order, to the document in the row's full
before image, as a replica applies them. Edits that do not fit that document leave the value NULL, counted and
warned of like a zero date.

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
- A zero date and a SQL NULL are the same in a batch; the warning's count tells the caller how many there were.
