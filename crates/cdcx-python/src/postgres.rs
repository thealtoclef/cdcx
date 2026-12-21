use cdcx::postgres::{
    DiscoveryOptions, DropSlotOptions, Lsn, PlanOptions, PostgresReader, PostgresSnapshot, PrepareOptions, ReadOptions,
    SlotHealthOptions, SnapshotOptions, current_position, discover_tables, drop_slot, plan_snapshot, prepare,
    slot_health,
};
use cdcx::{MAX_BATCH_BYTES, SnapshotPlanOptions, TableRef};
use pyo3::prelude::*;
use pyo3_arrow::PyRecordBatch;

use crate::glue::{
    ChangeItem, Chunk, ChunkArgument, DEFAULT_BATCH_ROWS, DEFAULT_CHUNK_ROWS, DiscoveredTables, change_item,
    discovered_tables, next_batch, parse_seconds, snapshot_timeouts, table_refs,
};
use crate::{AsyncRuntime, to_py_err};

/// Lists tables published by one publication, with any table-level blocker discovery found.
#[pyfunction]
#[pyo3(signature = (*, connection, publication))]
pub(crate) fn postgres_discover_tables(
    py: Python<'_>,
    connection: &str,
    publication: String,
) -> PyResult<DiscoveredTables> {
    let runtime = AsyncRuntime::new()?;
    let tables = runtime.run(py, discover_tables(connection, &DiscoveryOptions { publication }))?;
    Ok(discovered_tables(tables))
}

#[pyfunction]
#[pyo3(signature = (*, connection, slot, publication, tables))]
pub(crate) fn postgres_prepare(
    py: Python<'_>,
    connection: &str,
    slot: String,
    publication: String,
    tables: Vec<(String, String)>,
) -> PyResult<String> {
    let options = PrepareOptions {
        slot,
        publication,
        tables: table_refs(tables),
    };
    let runtime = AsyncRuntime::new()?;
    let position = runtime.run(py, prepare(connection, &options))?;
    Ok(position.to_string())
}

#[pyfunction]
#[pyo3(signature = (*, connection, slot))]
pub(crate) fn postgres_drop_slot(py: Python<'_>, connection: &str, slot: String) -> PyResult<()> {
    let options = DropSlotOptions { slot };
    let runtime = AsyncRuntime::new()?;
    runtime.run(py, drop_slot(connection, &options))
}

#[derive(IntoPyObject)]
pub(crate) struct SlotHealthInfo {
    plugin: Option<String>,
    active: bool,
    restart_lsn: Option<String>,
    confirmed_flush_lsn: Option<String>,
    wal_status: Option<String>,
    safe_wal_size: Option<i64>,
    retained_wal_bytes: Option<u64>,
    invalidation_reason: Option<String>,
}

/// Reads a slot's status and retained WAL without changing the slot.
#[pyfunction]
#[pyo3(signature = (*, connection, slot))]
pub(crate) fn postgres_slot_health(py: Python<'_>, connection: &str, slot: String) -> PyResult<Option<SlotHealthInfo>> {
    let runtime = AsyncRuntime::new()?;
    let health = runtime.run(py, slot_health(connection, &SlotHealthOptions { slot }))?;
    Ok(health.map(|h| SlotHealthInfo {
        plugin: h.plugin,
        active: h.active,
        restart_lsn: h.restart_lsn.map(|lsn| lsn.to_string()),
        confirmed_flush_lsn: h.confirmed_flush_lsn.map(|lsn| lsn.to_string()),
        wal_status: h.wal_status,
        safe_wal_size: h.safe_wal_size,
        retained_wal_bytes: h.retained_wal_bytes,
        invalidation_reason: h.invalidation_reason,
    }))
}

#[pyfunction]
pub(crate) fn postgres_current_position(py: Python<'_>, connection: &str) -> PyResult<String> {
    let runtime = AsyncRuntime::new()?;
    let position = runtime.run(py, current_position(connection))?;
    Ok(position.to_string())
}

#[pyfunction]
#[pyo3(signature = (*, connection, slot, publication, tables, start, stop, slot_wait, stored, batch_rows=DEFAULT_BATCH_ROWS, batch_bytes=MAX_BATCH_BYTES))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn postgres_read(
    py: Python<'_>,
    connection: &str,
    slot: String,
    publication: String,
    tables: Vec<(String, String)>,
    start: &str,
    stop: &str,
    slot_wait: f64,
    stored: Option<&str>,
    batch_rows: usize,
    batch_bytes: usize,
) -> PyResult<PostgresChanges> {
    let options = ReadOptions {
        slot,
        publication,
        tables: table_refs(tables),
        start: parse_lsn(start)?,
        stop: parse_lsn(stop)?,
        stored: stored.map(parse_lsn).transpose()?,
        batch_rows,
        batch_bytes,
        slot_wait: parse_seconds("Slot wait", slot_wait)?,
    };
    let runtime = AsyncRuntime::new()?;
    let reader = runtime.run(py, PostgresReader::start(connection, options))?;
    Ok(PostgresChanges {
        runtime,
        reader: Some(reader),
        position: None,
    })
}

/// The changes of one Postgres read, as `((schema, table), pyarrow.RecordBatch, position)` items.
#[pyclass(module = "cdcx.postgres")]
pub(crate) struct PostgresChanges {
    // declared before the runtime so the reader drops first, inside a live runtime
    reader: Option<PostgresReader>,
    runtime: AsyncRuntime,
    position: Option<String>,
}

#[pymethods]
impl PostgresChanges {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<ChangeItem<'py>>> {
        let position = &mut self.position;
        let next = next_batch(py, &self.runtime, &mut self.reader, |reader| {
            *position = Some(reader.position().to_string());
        })?;
        next.map(|batch| change_item(py, batch)).transpose()
    }

    /// The position to start the next read from, once this read has ended; `None` before.
    #[getter]
    fn position(&self) -> Option<String> {
        self.position.clone()
    }
}

/// Plans a table's snapshot as a list of chunks, each a dict of plain values the caller can store as JSON.
#[pyfunction]
#[pyo3(signature = (*, connection, table, position, position_wait, chunk_rows=DEFAULT_CHUNK_ROWS, lock_timeout=None, statement_timeout=None))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn postgres_plan_snapshot(
    py: Python<'_>,
    connection: &str,
    table: (String, String),
    position: &str,
    position_wait: f64,
    chunk_rows: u64,
    lock_timeout: Option<f64>,
    statement_timeout: Option<f64>,
) -> PyResult<Vec<Chunk>> {
    let options = PlanOptions {
        plan: SnapshotPlanOptions {
            table: TableRef::new(table.0, table.1),
            chunk_rows,
        },
        position: parse_lsn(position)?,
        position_wait: parse_seconds("Position wait", position_wait)?,
        timeouts: snapshot_timeouts(lock_timeout, statement_timeout)?,
    };
    let runtime = AsyncRuntime::new()?;
    let chunks = runtime.run(py, plan_snapshot(connection, &options))?;
    Ok(chunks.into_iter().map(Chunk::from).collect())
}

#[pyfunction]
#[pyo3(signature = (*, connection, chunk, position, position_wait, batch_rows=DEFAULT_BATCH_ROWS, batch_bytes=MAX_BATCH_BYTES, lock_timeout=None, statement_timeout=None))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn postgres_snapshot(
    py: Python<'_>,
    connection: &str,
    chunk: ChunkArgument,
    position: &str,
    position_wait: f64,
    batch_rows: usize,
    batch_bytes: usize,
    lock_timeout: Option<f64>,
    statement_timeout: Option<f64>,
) -> PyResult<PostgresSnapshotRows> {
    let options = SnapshotOptions {
        chunk: chunk.try_into()?,
        position: parse_lsn(position)?,
        position_wait: parse_seconds("Position wait", position_wait)?,
        timeouts: snapshot_timeouts(lock_timeout, statement_timeout)?,
        batch_rows,
        batch_bytes,
    };
    let runtime = AsyncRuntime::new()?;
    let snapshot = runtime.run(py, PostgresSnapshot::start(connection, options))?;
    Ok(PostgresSnapshotRows {
        snapshot: Some(snapshot),
        runtime,
    })
}

/// The rows of one snapshot chunk, as `pyarrow.RecordBatch` items.
#[pyclass(name = "PostgresSnapshot", module = "cdcx.postgres")]
pub(crate) struct PostgresSnapshotRows {
    // declared before the runtime so the snapshot drops first, inside a live runtime
    snapshot: Option<PostgresSnapshot>,
    runtime: AsyncRuntime,
}

#[pymethods]
impl PostgresSnapshotRows {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let next = next_batch(py, &self.runtime, &mut self.snapshot, |_| {})?;
        next.map(|batch| PyRecordBatch::new(batch.into_parts().1).into_pyarrow(py))
            .transpose()
    }
}

fn parse_lsn(text: &str) -> PyResult<Lsn> {
    text.parse().map_err(to_py_err)
}
