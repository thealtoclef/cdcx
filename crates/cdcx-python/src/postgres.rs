use std::time::Duration;

use cdcx::postgres::{
    DropSlotOptions, Lsn, PostgresReader, PostgresSnapshot, PrepareOptions, ReadOptions, SnapshotOptions,
    current_position, drop_slot, plan_snapshot, prepare,
};
use cdcx::{MAX_BATCH_BYTES, SnapshotPlanOptions, TableRef};
use pyo3::prelude::*;
use pyo3_arrow::PyRecordBatch;
use tokio::runtime::Runtime;

use crate::glue::{
    ChangeItem, Chunk, ChunkArgument, DEFAULT_BATCH_ROWS, DEFAULT_CHUNK_ROWS, change_item, next_batch, table_refs,
};
use crate::{CdcxError, new_runtime, to_py_err};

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
    let runtime = new_runtime()?;
    let position = py
        .detach(|| runtime.block_on(prepare(connection, &options)))
        .map_err(to_py_err)?;
    Ok(position.to_string())
}

#[pyfunction]
#[pyo3(signature = (*, connection, slot))]
pub(crate) fn postgres_drop_slot(py: Python<'_>, connection: &str, slot: String) -> PyResult<()> {
    let options = DropSlotOptions { slot };
    let runtime = new_runtime()?;
    py.detach(|| runtime.block_on(drop_slot(connection, &options)))
        .map_err(to_py_err)
}

#[pyfunction]
pub(crate) fn postgres_current_position(py: Python<'_>, connection: &str) -> PyResult<String> {
    let runtime = new_runtime()?;
    let position = py
        .detach(|| runtime.block_on(current_position(connection)))
        .map_err(to_py_err)?;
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
    let slot_wait = Duration::try_from_secs_f64(slot_wait)
        .map_err(|e| CdcxError::new_err(format!("Slot wait must be a non-negative number of seconds: {e}")))?;
    let options = ReadOptions {
        slot,
        publication,
        tables: table_refs(tables),
        start: parse_lsn(start)?,
        stop: parse_lsn(stop)?,
        stored: stored.map(parse_lsn).transpose()?,
        batch_rows,
        batch_bytes,
        slot_wait,
    };
    let runtime = new_runtime()?;
    let reader = py
        .detach(|| runtime.block_on(PostgresReader::start(connection, options)))
        .map_err(to_py_err)?;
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
    runtime: Runtime,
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

/// A snapshot chunk as Python returns it: a dict of plain values the caller can store as JSON.
#[pyfunction]
#[pyo3(signature = (*, connection, table, chunk_rows=DEFAULT_CHUNK_ROWS))]
pub(crate) fn postgres_plan_snapshot(
    py: Python<'_>,
    connection: &str,
    table: (String, String),
    chunk_rows: u64,
) -> PyResult<Vec<Chunk>> {
    let options = SnapshotPlanOptions {
        table: TableRef::new(table.0, table.1),
        chunk_rows,
    };
    let runtime = new_runtime()?;
    let chunks = py
        .detach(|| runtime.block_on(plan_snapshot(connection, &options)))
        .map_err(to_py_err)?;
    Ok(chunks.into_iter().map(Chunk::from).collect())
}

#[pyfunction]
#[pyo3(signature = (*, connection, chunk, batch_rows=DEFAULT_BATCH_ROWS, batch_bytes=MAX_BATCH_BYTES))]
pub(crate) fn postgres_snapshot(
    py: Python<'_>,
    connection: &str,
    chunk: ChunkArgument,
    batch_rows: usize,
    batch_bytes: usize,
) -> PyResult<PostgresSnapshotRows> {
    let options = SnapshotOptions {
        chunk: chunk.try_into()?,
        batch_rows,
        batch_bytes,
    };
    let runtime = new_runtime()?;
    let snapshot = py
        .detach(|| runtime.block_on(PostgresSnapshot::start(connection, options)))
        .map_err(to_py_err)?;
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
    runtime: Runtime,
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
