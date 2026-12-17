# cdcx logs through tracing and forwards its events to Python logging

A read can pass over source events that hold no rows for it to yield, such as a MySQL `DROP PARTITION` or a change
a session logged as SQL instead of rows: the stream shows the statement, but a reader that only yields rows leaves no
trace of it. An operator also needs to see what a read did: its range, how much it yielded, how long it took, and
what it met on the way. Errors already say what failed and where, as Rust errors and as Python's `CdcxError`.

## Considered Options

- Log through `tracing`, through `log`, or not at all.
- In Python: forward records to `logging` with `pyo3-log`, with a hand-written layer, or not at all.
- Log a returned error too, or only return it.
- Structured notices returned with a read, instead of or alongside logs.

## Decision

cdcx follows the conventions of Rust libraries, of Python libraries and of PyO3 extensions.

Every engine crate emits `tracing` events and installs no subscriber: the application chooses where events go, as
with tokio, hyper or sqlx. A crate logs under one target, `cdcx.<engine>`, which is also the Python logger name.
Events carry their context as fields (the table, the position, the partition) and open no span, so Python receives
no span lifecycle records.

Levels keep their standard meaning for a library:

- An error that is returned is not logged too. The caller decides whether and how to log it; a library that logs
  and returns reports one failure twice. In Python the error is raised as `CdcxError`.
- ERROR is for an error cdcx handles itself and returns to no one, such as a connection that ends with an error its
  client only reports as closed.
- WARN is for what the caller must act on that does not fail the operation: a source event cdcx sees in the stream
  but yields nothing for, or a replication connection cdcx had to stop because it did not close in time, whose slot
  the next read may wait for.
- INFO is one event per operation and per notable step: a read or a snapshot chunk starting and ending with what
  it yielded, a snapshot planned, a source object created, a schema change, a truncate.
- DEBUG is per batch, and for cleanup details whose failure changes nothing.

No event is per row or per value. No event holds a row value, a snapshot chunk's bounds (key values, which can be
personal data), a connection string or a credential. A source event the stream never shows cannot be logged; the
crate README lists those cases, and says which of the cases it lists log a warning.

The Python extension enables `tracing`'s `log` feature, so with no tracing subscriber installed, which is always
the case inside Python, each event is also a `log` record. `pyo3-log` hands those records to Python's `logging`,
installed when the module is imported. It looks up each logger's level on every record instead of caching it, so a
`logging` configuration made after `import cdcx` applies too; cdcx logs a few records per batch, so the lookup costs
little. A read runs with the GIL released, so a record emitted on the read's runtime thread takes the GIL without
contending with the caller's thread. The package adds a `NullHandler` to the `cdcx` logger and no other handler:
the application configures where records go, and without its configuration they go nowhere.

Notices returned with a read were rejected for now: logs reach a person with no code, and a notice would reuse the
same call sites if a caller needs to act on them in code.

## Consequences

- `tracing` is a dependency of every engine crate, and `pyo3-log` of the Python extension. `tracing-subscriber` is
  a dev-dependency, which the engines' tests use to capture events. A pyo3 upgrade waits for a `pyo3-log` release
  that supports it.
- Python users see cdcx's events in their own logging, under `logging.getLogger("cdcx")`; dlt's logging receives
  them with no setup.
- A Rust application or binary sees cdcx's events once it installs a subscriber at startup, such as
  `tracing_subscriber::fmt().init()`, along with those of every other library it uses; until then they cost little
  and print nothing, as with any library that uses `tracing`.
