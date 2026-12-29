# Every Spanner type has one Arrow mapping shared by snapshots and changes

A change record writes each column's type as JSON (`{"code":"INT64"}`) and its values as JSON, with integers as
strings, bytes as base64, timestamps with nanoseconds and arrays as JSON arrays. A snapshot query gives types in its
result metadata and values as protobuf values in the same encodings. A destination must see the same column type
whichever one a row came from.

## Considered Options

- Map types as Google does, in BigQuery's federated queries of Spanner and its export to Spanner, or as the
  community ADBC driver for Spanner does; they agree but for `TIMESTAMP` (microseconds, or nanoseconds) and `UUID`
  (which BigQuery does not map, and the driver reads as text).
- Map each column from its type description, whichever the source; or map change records and snapshot results apart.
- `TIMESTAMP` as microseconds, the unit of most destinations and of cdcx's Postgres and MySQL timestamps, which
  holds every year Spanner does (1 to 9999); or as nanoseconds, Spanner's own precision, which Arrow holds only from
  1677 to 2262, so a sentinel such as `9999-12-31` would fail every read of its table.

## Decision

cdcx follows Google's mapping, and tags `UUID` with Arrow's canonical `arrow.uuid`, as a Postgres `uuid` is.
Both type descriptions are parsed into one Spanner type, which has one Arrow mapping and one decoder over the shared
value encoding:

| Spanner | Arrow |
|---|---|
| `BOOL` | `Boolean` |
| `INT64`, `ENUM` | `Int64` (an enum as its number) |
| `FLOAT32`, `FLOAT64` | `Float32`, `Float64`, with `NaN` and infinities |
| `NUMERIC` | `Decimal128(38, 9)` |
| `STRING` | `Utf8` |
| `JSON` | `Utf8` with the JSON extension type |
| `BYTES`, `PROTO` | `Binary` (a proto as its serialized message) |
| `DATE` | `Date32` |
| `TIMESTAMP` | `Timestamp(Microsecond, UTC)`, digits below a microsecond dropped |
| `UUID` | `FixedSizeBinary(16)` with the UUID extension type |
| `ARRAY<T>` | `List` of `T`'s mapping |

A type without a mapping (`STRUCT`, which no column has, a PostgreSQL-dialect annotation, or a type a later Spanner
adds) fails the read naming the table and column. A timestamp is truncated toward the past to a microsecond, as
BigQuery reads a Spanner `TIMESTAMP`. A snapshot reads the columns a change record holds: every
column but the generated ones outside the primary key, which a change stream always tracks.

## Consequences

- A snapshot batch and a change batch of one table have the same schema.
- Every Spanner timestamp reads, from year 1 to 9999; a value written with nanoseconds loses its last three digits.
- `_cdc_commit_ts` and the read's positions keep a commit's nanoseconds, which are metadata, not a column.
