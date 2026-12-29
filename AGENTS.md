## Project Context
- **Purpose**: cdcx reads change data capture (CDC) streams from databases, one crate per engine, and returns them
  as Arrow record batches. It is a bounded reader only: the caller gives a start position and a stop position, and
  stores the position itself. State belongs to the caller (dlt). For every source, cdcx also reads table snapshots
  through the same decoder, so snapshot and change batches share one schema; the caller decides when to take them.
- **Tech Stack**: Rust (stable), arrow-rs, PyO3 with maturin and pyo3-arrow for the Python package. Database
  connections on the ecosystem's foundation crates.
- **Start here**: read `docs/adr/` before any work. It holds the decisions made so far and why.

## Commands You Can Use
- `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test`. The integration tests start their
  own database containers with testcontainers, so Docker must be running; when its socket is not at
  `/var/run/docker.sock` (OrbStack, colima), set `DOCKER_HOST` (for OrbStack: `unix://$HOME/.orbstack/run/docker.sock`).
- Python package: `uv venv .venv && uv pip install --python .venv maturin pyarrow pytest testcontainers
  "ruff>=0.17,<0.18" "ty>=1.4,<1.5"`, then `cd crates/cdcx-python && VIRTUAL_ENV=../../.venv
  ../../.venv/bin/maturin develop`, then `.venv/bin/python -m pytest crates/cdcx-python/tests`.
- Python lint, format and type check, from `crates/cdcx-python`: `../../.venv/bin/ruff check --fix`,
  `../../.venv/bin/ruff format`, `../../.venv/bin/ty check`.

## Design Rules
- **Bounded and stateless**: `read(start, stop)` returns the changes between two positions and ends. No state store,
  no scheduling, no background process that outlives a read. A snapshot is a bounded read of one chunk of a table.
- **Positions are values**: a position is a plain, serializable value the caller keeps, in the form its engine
  writes it. The reader never persists one.
- **No source acknowledgement beyond what the caller passed**: a Postgres slot is confirmed only up to a position
  the caller says it has stored, never up to what was merely read.
- **Minimal source impact**: the source serves production traffic; cdcx's effect on it stays as close to zero as
  possible. No lock beyond the share lock any plain read takes, and that only for a short statement or transaction:
  no long-running transaction, no held snapshot, nothing that holds back vacuum or makes DDL wait. Each query is
  bounded (one index range, one page range) and runs on one backend, never a full scan where a range does, never
  parallel query workers, never an unbounded loop of queries. The one exception is rows with nothing to range
  over (a MySQL table without a key or an index, or one value of a keyless table's index repeated in more rows than
  a page): they are read in one streamed statement, since reading them so is the only alternative to rejecting
  them. The CPU and I/O of reading the data is unavoidable; anything beyond it is a
  defect.
- **Default source configuration only**: the source database is not ours to configure. Assume each engine's
  defaults, managed services' included, and never require a server setting beyond what CDC itself needs. A richer
  setting the stream shows when it is on may be used when present, never required.
- **Stand on giants**: depend on well-maintained, widely used crates. Port code (with attribution) only when the
  upstream is unmaintained or barely used. Never write a wire protocol or parser that a sound crate provides.
- **Explicit, no fallbacks**: no "try A, else B", no auto-discovery, no defaults that change behaviour.
- **Fail loudly**: an unknown type, an unparseable DDL statement or a gap in the stream is an error naming what and
  where, never a silent skip or a guessed value. The exception is a source whose types can be added at runtime,
  such as Postgres through its extensions: it reads an unmapped type as its text output tagged `arrow.opaque`.
  A source configured so its stream carries less than a snapshot reads (some columns, some rows, some operations,
  only changed values) is a gap too: the read is rejected before it starts, naming the setting, since reading on
  would lose changes silently. A stream that carries more than a snapshot reads is read, with the extra left out.
- **Never fail on the source's data**: the rows are not ours to fix, and the caller often cannot change them, so a
  value the target type cannot hold (a MySQL zero date, text not valid in its character set) never fails a read.
  A value with a meaning keeps it as closely as Arrow holds it; one with none is NULL; never an invented value.
  The read keeps the row and warns once per table, column and reason with a count. Failing stays for what breaks
  the stream's meaning (a gap, an unparseable DDL, columns that cannot be named), where reading on would corrupt the
  destination. A remedy in docs or messages is the caller's own action (a new snapshot, a merge, a retry), never
  a change to the source's data, schema or settings. A table without a key is read too, as rows without an
  identity the caller appends.
- **Deterministic**: the same stream between the same positions yields the same batches.
- **Generic**: never name an adopting organisation, its repos or its code anywhere in the project.

## Coding Standards & Patterns
- **TDD**: write the failing test first, then the code.
- **Typing**: no `unwrap`/`expect` outside tests; errors are typed (`thiserror`) and carry context.
- **Naming**: functions are verb + object (`decode_row`, `read_changes`).
- **Messages are sentence-case**: start with a capital letter, no trailing period.
- **Comments**: lowercase, explain *why* only. No changelog comments, no block-separator comments.
- **Logging**: `tracing` events under the crate's target, `cdcx.<engine>`, which is also the Python logger name.
  An error that is returned is not logged too; ERROR is for an error cdcx handles without returning it, WARN for
  what the caller must act on that does not fail the operation, INFO per operation, DEBUG per batch or cleanup
  detail. Never per row or value. Never log a row value, a snapshot chunk's bounds, a connection string or a
  credential.
- **No test-only code in `src/`**.
- **DRY**: what every source shares lives in `cdcx-core`; one crate per engine implements its traits. Add to the core
  when a second engine needs the same behaviour.
- **Arguments are named at the call site**: a Python function with two or more parameters takes keyword-only
  parameters (`*` first); one with a single parameter stays positional. Rust has no keyword arguments: a public
  function that needs more than a connection takes an options struct with named fields, never two loose parameters
  of the same type.
- **Python is typed**: the native module ships a `.pyi` stub that matches the Rust signatures, and `ty check`
  passes on the package and the tests. Tests are typed (`-> None`, typed fixtures) and start with a module
  docstring stating what they test. Every Python module uses `from __future__ import annotations`, except stubs.

## Decisions
- A design decision is written as an ADR in `docs/adr/NNNN-<the-decision-as-a-sentence>.md` when it is implemented,
  never ahead for the whole plan. Structure: title, context in prose, `## Considered Options`, `## Decision`,
  `## Consequences`. Until the first release, an ADR is rewritten to the decision in force, with no superseded
  notes, and its number can be reused; after it, a superseded ADR gets a note at its top.
- **No ADR references outside `docs/adr/`**: never cite an ADR by number or filename in code, comments, messages or
  docs. State the constraint inline.

## Boundaries & Safety
- ✅ **Always do**: fmt, clippy and tests before finishing a task; ruff and ty when Python changed.
- ⚠️ **Ask first**: before adding a dependency, and before any change outside this folder.
- ⚠️ **Commits**: Conventional Commits subject only, no Co-Authored-By footer. An ADR ships in the same commit
  as the feat or fix that implements it. Commit or push only when asked.
- 🚫 **No unrequested infrastructure**: no CI, release or dependabot setup unless asked.
