# Every Postgres type has one Arrow mapping, shared by snapshots and changes

Snapshots and change reads decode with one decoder, so the type mapping is cdcx's alone. It is the contract every
consumer builds on, so it should follow Arrow's standards and an established Postgres-to-Arrow mapping rather
than invent one, whatever a particular consumer supports today. Two needs pull against each other. A typed Arrow
column loads into a typed destination column. But a source can hold any type, user-defined ones included, and a
type the reader rejects stops every later read of the table.

Two Arrow-native mappings are widely used:
- Arrow's own Postgres driver, ADBC, reads Postgres's binary format. It reads every `numeric` as text, `money`
  as Int64 minor units, intervals as `MonthDayNano`, composites as structs, and `oid` as Int32. It tags json,
  uuid and unknown types with extension types, and reads unknown types as their raw binary bytes.
- DuckDB's Postgres scanner reads `numeric(p, s)` up to 38 digits as `DECIMAL(p, s)` and other numerics as a
  double, and fails on a `NaN`, `oid` as UInt32, composites as structs, enums as enums, and types it does not know as text. With
  `arrow_lossless_conversion` its Arrow export tags json `arrow.json`, uuid `arrow.uuid`, and types without an
  Arrow equivalent `arrow.opaque`.

Supermetal, a closed-source Rust CDC platform on Arrow, reads `numeric(p, s)` as a decimal and an unconstrained
`numeric` as text. supabase/etl keeps a numeric as its own value with `NaN` and infinities, and writes it as text
where a destination's decimal cannot hold it.

A `numeric(p, s)` column accepts `NaN`, and an unconstrained `numeric` also accepts `Infinity` and `-Infinity`.
Decimal128 holds none of them.

## Considered Options

- Values in Postgres's binary format (pgoutput's `binary` option, `COPY ... (FORMAT binary)`), as ADBC reads
  them, or in text format.
- Error on any type without a dedicated mapping, read it as raw bytes (ADBC), or read it as its Postgres text
  output (DuckDB).
- `numeric` always as text (ADBC), as a decimal of the declared precision and scale with a double otherwise
  (DuckDB), or as that decimal with text otherwise; a `NaN` in a decimal column as an error, or as NULL.
- `money` as Int64 minor units (ADBC) or as text (DuckDB).
- Composite columns as structs (ADBC, DuckDB) or as text (Debezium, supabase/etl, Materialize).
- Intervals as Float64 seconds, as Arrow `MonthDayNano` (ADBC, DuckDB), or as text.
- json, uuid and types without an Arrow equivalent with Arrow's canonical extension types (ADBC, DuckDB's
  lossless export), or as plain types.
- `infinity` dates and timestamps as an error, or as the latest and earliest values destinations hold.
- A value no Arrow value of its column's type holds and that has no nearest one (a multidimensional array in a list
  column, an interval past `MonthDayNano`'s nanoseconds) as an error, which stops the pipeline on data the caller
  cannot change, or as NULL with a warning.

## Decision

cdcx follows ADBC, and DuckDB where it differs from ADBC. Values arrive in text format. The session sets
`DateStyle=ISO`, `TimeZone=UTC`, `IntervalStyle=iso_8601`, `bytea_output=hex`, `extra_float_digits=3` and
`lc_monetary=C`, after the caller's connection options, so the text does not depend on server, role or caller
settings.

Binary would spare the source some formatting work and cdcx some parsing, but pgoutput still sends a type without a
binary send function as text, so every type would need both decoders. A binary `COPY` fails on such a type, so a
snapshot would cast those columns to text and no longer share the change stream's decoder. Unknown types would
arrive as internal layouts no consumer can read. On a change read the server's logical decoding outweighs the
formatting, so text stays: one decoder for every type, the same for changes and snapshots.

| Postgres | Arrow |
|---|---|
| bool | Boolean |
| int2, int4, int8 | Int16, Int32, Int64 |
| oid | UInt32 |
| float4, float8 | Float32, Float64 |
| money | Int64, in minor units |
| pg_lsn | UInt64 |
| bytea | Binary |
| date | Date32 |
| time | Time64(Microsecond) |
| timestamp | Timestamp(Microsecond) |
| timestamptz | Timestamp(Microsecond, "UTC") |
| interval | Interval(MonthDayNano) |
| a domain | its base type's mapping, with the domain's type modifier |
| an array of T | List of T's mapping |
| uuid | FixedSizeBinary(16), `arrow.uuid` |
| json, jsonb | Utf8, `arrow.json` |
| text, varchar, bpchar, name, "char", enums | Utf8 |
| numeric | Utf8 holding Postgres's text output, `arrow.opaque` with `type_name` `numeric(p,s)` as declared, or `numeric` |
| a composite | Utf8 holding Postgres's row literal, `arrow.opaque` with `type_name` the type's name |
| every other type | Utf8 holding Postgres's text output, `arrow.opaque` with `vendor_name` `PostgreSQL` and `type_name` the type's name |

cdcx differs from ADBC where ADBC's choice loses meaning or does not load:
- `oid` is unsigned in Postgres; ADBC's Int32 reads oids above 2³¹ as negative. cdcx follows DuckDB.
- Every numeric is text, as in ADBC, tagged with its declared precision and scale. A Decimal128 would reject the
  `NaN` a `numeric(p, s)` accepts, and a rejected value stops the slot for good, since the change can never be
  read differently; NULL would lose it silently. The consumer decides: it converts `numeric(p, s)` to a decimal
  of that precision and scale, exactly from the text, and fails on a `NaN` or keeps the column as text. The Arrow
  type depends only on the column's declared type, never on its values.
- A type without an Arrow equivalent keeps ADBC's `arrow.opaque` tag, but holds its text output, which
  Postgres parses back, as in DuckDB. ADBC's raw binary bytes cannot be decoded without the type's binary
  format.

Every data column is nullable. JSON keeps Postgres's text exactly. An array's element NULLs are kept, an empty
array is an empty list, and its lower bound is dropped; elements are split on the element type's delimiter (`;`
for `box`). The array literal parser is ported from supabase/etl (Apache-2.0, `etl/src/postgres/codec/text.rs`),
with attribution.

A composite is text, not a struct. Postgres lets a composite type gain and lose attributes while columns use it
(`ALTER TYPE ... ADD ATTRIBUTE ... CASCADE`), and logical decoding writes each value with the attributes the type
had when the change was written. No catalog read later describes those: a struct of the current attributes fails
on every older value, and every retry of the read fails the same way. The row literal holds every value of every
version, and the consumer parses it if it wants the fields.

Arrow has no infinity. A date or timestamp `infinity` becomes `9999-12-31 23:59:59.999999` (a date
`9999-12-31`), and `-infinity` becomes `0001-01-01 00:00:00` (a date `0001-01-01`): the range of Python's
`datetime` and of the common warehouses. Other dates and timestamps are parsed by cdcx, since Postgres writes
years before 1 as `BC` and years past 9999 with more digits, which Arrow's own parser rejects; Date32 and
microsecond timestamps hold both. A time `24:00:00`, which Postgres accepts and Time64 does not, becomes
`23:59:59.999999`. These keep what the value means as closely as Arrow holds it. A value no Arrow value of its
column's type holds and that has no nearest one is NULL, and the row is kept: the source's data is not cdcx's to
fix, and the caller often cannot change it, so it never stops a read. A multidimensional array, which any array
column accepts whatever dimensions it declares, is NULL in its list column. A read or a snapshot chunk warns once
when it ends for each column that held such values, with the table, the column and the count, never a value. Text
the server sent that is not what its type writes is an error naming the table and column. A timestamp past Arrow's
microsecond range, which only Postgres's last years are (after year 294247, up to 294276), is read as `infinity`
is, the latest timestamp destinations hold, and warned of as above: placeholders for "forever" are what land
there.

An interval is parsed from ISO 8601 by the `pg_interval` crate. Postgres keeps its months, days and
microseconds apart, and so does `MonthDayNano`, so the value is exact. An interval whose time part passes
`MonthDayNano`'s nanoseconds (about 2.5 million hours) is NULL, warned of as above. An interval `infinity`, from Postgres 17 on,
becomes every field at its largest, and `-infinity` every field at its smallest: the fields Postgres stores them
as, which no finite interval has. Money text with `lc_monetary=C` always
has two decimals, so `12.50` is 1250.

The reader loads the source's catalog once per read: type names and kinds, domains with their base types and modifiers, true array
types with their element types and delimiters. A true
array type is one whose element type names it as its array type. Every change a read returns was committed before it
started, but a transaction can commit in the WAL a moment before its catalog rows are visible to others, so a type
created just before the read can be missing from the catalog it loaded; such a column makes the reader load the
catalog again. A type still missing then was dropped after the change was
written, as when an enum is replaced by a new one: pgoutput names it in a Type message before the Relation
message, and its values are read as opaque text tagged with that name. A type pgoutput did not name is an error.

The type module documents the comparison with ADBC and DuckDB type by type.

## Consequences

- No source type stops a read. A type without a dedicated mapping is opaque text that Postgres parses back,
  tagged with its type's name.
- A consumer must understand Arrow's canonical extension types, or read their storage types.
- A consumer that wants a composite's fields parses its row literal.
- A column's declared precision and scale reach the destination in its tag, and no numeric value stops a read.
  An unconstrained `numeric` stays text, because no fixed scale holds all its values: `1::numeric / 3` has 20
  fractional digits.
- A consumer that wants decimals converts the tagged text, and decides what a `NaN` becomes.
- A change replayed after its type was dropped is opaque text, though the same change read before the drop had
  the type's own mapping.
- Changing a column's type or precision changes its Arrow type, which starts a new batch.
- A stored `9999-12-31 23:59:59.999999` cannot be told apart from `infinity`.
- A `money` consumer must know its values are in minor units.
