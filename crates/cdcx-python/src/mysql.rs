use cdcx::mysql::{
    DiscoveryOptions, MysqlPosition, MysqlReader, MysqlSnapshot, PositionKind, PositionOptions, ReadOptions,
    SnapshotOptions, current_position, discover_tables, plan_snapshot,
};
use cdcx::{MAX_BATCH_BYTES, SnapshotPlanOptions, TableRef};
use pyo3::prelude::*;
use pyo3_arrow::PyRecordBatch;

use crate::glue::{
    ChangeItem, Chunk, ChunkArgument, DEFAULT_BATCH_ROWS, DEFAULT_CHUNK_ROWS, DiscoveredTables, change_item,
    discovered_tables, next_batch, table_refs,
};
use crate::{AsyncRuntime, CdcxError, to_py_err};

/// Lists base tables and their missing-identity reasons without checking replication readiness.
#[pyfunction]
#[pyo3(signature = (*, connection, schema))]
pub(crate) fn mysql_discover_tables(py: Python<'_>, connection: &str, schema: String) -> PyResult<DiscoveredTables> {
    let runtime = AsyncRuntime::new()?;
    let tables = runtime.run(py, discover_tables(connection, &DiscoveryOptions { schema }))?;
    Ok(discovered_tables(tables))
}

#[pyfunction]
#[pyo3(signature = (*, connection, kind))]
pub(crate) fn mysql_current_position(py: Python<'_>, connection: &str, kind: &str) -> PyResult<String> {
    let options = PositionOptions {
        kind: parse_kind(kind)?,
    };
    let runtime = AsyncRuntime::new()?;
    let position = runtime.run(py, current_position(connection, options))?;
    Ok(position.to_string())
}

#[pyfunction]
#[pyo3(signature = (*, connection, tables, start, stop, server_id, batch_rows=DEFAULT_BATCH_ROWS, batch_bytes=MAX_BATCH_BYTES))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn mysql_read(
    py: Python<'_>,
    connection: &str,
    tables: Vec<(String, String)>,
    start: &str,
    stop: &str,
    server_id: u32,
    batch_rows: usize,
    batch_bytes: usize,
) -> PyResult<MysqlChanges> {
    let options = ReadOptions {
        tables: table_refs(tables),
        start: parse_position(start)?,
        stop: parse_position(stop)?,
        server_id,
        batch_rows,
        batch_bytes,
    };
    let runtime = AsyncRuntime::new()?;
    let reader = runtime.run(py, MysqlReader::start(connection, options))?;
    Ok(MysqlChanges {
        runtime,
        reader: Some(reader),
        position: None,
    })
}

/// The changes of one MySQL read, as `((schema, table), pyarrow.RecordBatch, position)` items.
#[pyclass(module = "cdcx.mysql")]
pub(crate) struct MysqlChanges {
    // declared before the runtime so the reader drops first, inside a live runtime
    reader: Option<MysqlReader>,
    runtime: AsyncRuntime,
    position: Option<String>,
}

#[pymethods]
impl MysqlChanges {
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
#[pyo3(signature = (*, connection, table, chunk_rows=DEFAULT_CHUNK_ROWS))]
pub(crate) fn mysql_plan_snapshot(
    py: Python<'_>,
    connection: &str,
    table: (String, String),
    chunk_rows: u64,
) -> PyResult<Vec<Chunk>> {
    let options = SnapshotPlanOptions {
        table: TableRef::new(table.0, table.1),
        chunk_rows,
    };
    let runtime = AsyncRuntime::new()?;
    let chunks = runtime.run(py, plan_snapshot(connection, &options))?;
    Ok(chunks.into_iter().map(Chunk::from).collect())
}

#[pyfunction]
#[pyo3(signature = (*, connection, chunk, batch_rows=DEFAULT_BATCH_ROWS, batch_bytes=MAX_BATCH_BYTES))]
pub(crate) fn mysql_snapshot(
    py: Python<'_>,
    connection: &str,
    chunk: ChunkArgument,
    batch_rows: usize,
    batch_bytes: usize,
) -> PyResult<MysqlSnapshotRows> {
    let options = SnapshotOptions {
        chunk: chunk.try_into()?,
        batch_rows,
        batch_bytes,
    };
    let runtime = AsyncRuntime::new()?;
    let snapshot = runtime.run(py, MysqlSnapshot::start(connection, options))?;
    Ok(MysqlSnapshotRows {
        snapshot: Some(snapshot),
        runtime,
    })
}

/// The rows of one snapshot chunk, as `pyarrow.RecordBatch` items.
#[pyclass(name = "MysqlSnapshot", module = "cdcx.mysql")]
pub(crate) struct MysqlSnapshotRows {
    // declared before the runtime so the snapshot drops first, inside a live runtime
    snapshot: Option<MysqlSnapshot>,
    runtime: AsyncRuntime,
}

#[pymethods]
impl MysqlSnapshotRows {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let next = next_batch(py, &self.runtime, &mut self.snapshot, |_| {})?;
        next.map(|batch| PyRecordBatch::new(batch.into_parts().1).into_pyarrow(py))
            .transpose()
    }
}

fn parse_kind(kind: &str) -> PyResult<PositionKind> {
    match kind {
        "file" => Ok(PositionKind::File),
        "gtid" => Ok(PositionKind::Gtid),
        other => Err(CdcxError::new_err(format!(
            "Position kind must be \"file\" or \"gtid\", got {other:?}"
        ))),
    }
}

fn parse_position(text: &str) -> PyResult<MysqlPosition> {
    text.parse().map_err(to_py_err)
}
