use cdcx::spanner::{
    Connection, Credentials, DiscoveryOptions, ReadOptions, SnapshotOptions, SpannerPosition, SpannerReader,
    SpannerSnapshot, current_position, discover_tables, plan_snapshot,
};
use cdcx::{MAX_BATCH_BYTES, SnapshotPlanOptions, TableRef};
use std::sync::Mutex;

use pyo3::prelude::*;
use pyo3::types::PyDict;
use pyo3_arrow::PyRecordBatch;

use crate::glue::{
    ChangeItem, Chunk, ChunkArgument, DEFAULT_BATCH_ROWS, DEFAULT_CHUNK_ROWS, DiscoveredTables, change_item,
    discovered_tables, next_batch, table_refs,
};
use crate::{AsyncRuntime, CdcxError, to_py_err};

/// Lists tables watched by one change stream, with any table-level blocker discovery found.
#[pyfunction]
#[pyo3(signature = (*, connection, change_stream))]
pub(crate) fn spanner_discover_tables(
    py: Python<'_>,
    connection: &Bound<'_, PyDict>,
    change_stream: String,
) -> PyResult<DiscoveredTables> {
    let connection = parse_connection(connection)?;
    let runtime = AsyncRuntime::new()?;
    let tables = runtime.run(py, discover_tables(&connection, &DiscoveryOptions { change_stream }))?;
    Ok(discovered_tables(tables))
}

#[pyfunction]
pub(crate) fn spanner_current_position(py: Python<'_>, connection: &Bound<'_, PyDict>) -> PyResult<String> {
    let connection = parse_connection(connection)?;
    let runtime = AsyncRuntime::new()?;
    let position = runtime.run(py, current_position(&connection))?;
    Ok(position.to_string())
}

#[pyfunction]
#[pyo3(signature = (*, connection, change_stream, tables, start, stop, batch_rows=DEFAULT_BATCH_ROWS, batch_bytes=MAX_BATCH_BYTES))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn spanner_read(
    py: Python<'_>,
    connection: &Bound<'_, PyDict>,
    change_stream: String,
    tables: Vec<(String, String)>,
    start: &str,
    stop: &str,
    batch_rows: usize,
    batch_bytes: usize,
) -> PyResult<SpannerChanges> {
    let connection = parse_connection(connection)?;
    let options = ReadOptions {
        change_stream,
        tables: table_refs(tables),
        start: parse_position(start)?,
        stop: parse_position(stop)?,
        batch_rows,
        batch_bytes,
    };
    let runtime = AsyncRuntime::new()?;
    let reader = runtime.run(py, SpannerReader::start(&connection, options))?;
    Ok(SpannerChanges {
        runtime,
        reader: Mutex::new(Some(reader)),
        position: None,
    })
}

/// The changes of one Spanner read, as `((schema, table), pyarrow.RecordBatch, position)` items.
#[pyclass(module = "cdcx.spanner")]
pub(crate) struct SpannerChanges {
    // declared before the runtime so the reader drops first, inside a live runtime; a pyclass is shared across
    // threads, and the reader's partition queries are only sent between them
    reader: Mutex<Option<SpannerReader>>,
    runtime: AsyncRuntime,
    position: Option<String>,
}

#[pymethods]
impl SpannerChanges {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<ChangeItem<'py>>> {
        let position = &mut self.position;
        let reader = self.reader.get_mut().map_err(to_py_err)?;
        let next = next_batch(py, &self.runtime, reader, |reader| {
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
pub(crate) fn spanner_plan_snapshot(
    py: Python<'_>,
    connection: &Bound<'_, PyDict>,
    table: (String, String),
    chunk_rows: u64,
) -> PyResult<Vec<Chunk>> {
    let connection = parse_connection(connection)?;
    let options = SnapshotPlanOptions {
        table: TableRef::new(table.0, table.1),
        chunk_rows,
    };
    let runtime = AsyncRuntime::new()?;
    let chunks = runtime.run(py, plan_snapshot(&connection, &options))?;
    Ok(chunks.into_iter().map(Chunk::from).collect())
}

#[pyfunction]
#[pyo3(signature = (*, connection, chunk, batch_rows=DEFAULT_BATCH_ROWS, batch_bytes=MAX_BATCH_BYTES, data_boost=false))]
pub(crate) fn spanner_snapshot(
    py: Python<'_>,
    connection: &Bound<'_, PyDict>,
    chunk: ChunkArgument,
    batch_rows: usize,
    batch_bytes: usize,
    data_boost: bool,
) -> PyResult<SpannerSnapshotRows> {
    let connection = parse_connection(connection)?;
    let options = SnapshotOptions {
        chunk: chunk.try_into()?,
        batch_rows,
        batch_bytes,
        data_boost,
    };
    let runtime = AsyncRuntime::new()?;
    let snapshot = runtime.run(py, SpannerSnapshot::start(&connection, options))?;
    Ok(SpannerSnapshotRows {
        snapshot: Some(snapshot),
        runtime,
    })
}

/// The rows of one snapshot chunk, as `pyarrow.RecordBatch` items.
#[pyclass(name = "SpannerSnapshot", module = "cdcx.spanner")]
pub(crate) struct SpannerSnapshotRows {
    // declared before the runtime so the snapshot drops first, inside a live runtime
    snapshot: Option<SpannerSnapshot>,
    runtime: AsyncRuntime,
}

#[pymethods]
impl SpannerSnapshotRows {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let next = next_batch(py, &self.runtime, &mut self.snapshot, |_| {})?;
        next.map(|batch| PyRecordBatch::new(batch.into_parts().1).into_pyarrow(py))
            .transpose()
    }
}

/// A connection as Python passes it: a dict of the database and how to authenticate, with exactly the keys its
/// kind of credentials takes.
fn parse_connection(connection: &Bound<'_, PyDict>) -> PyResult<Connection> {
    let text = |key: &str| -> PyResult<String> {
        connection
            .get_item(key)?
            .ok_or_else(|| CdcxError::new_err(format!("The connection has no {key:?}")))?
            .extract()
    };
    let kind = text("credentials")?;
    let (credentials, extra) = match kind.as_str() {
        "application_default" => (Credentials::ApplicationDefault, None),
        "service_account_key" => (
            Credentials::ServiceAccountKey(text("service_account_key")?),
            Some("service_account_key"),
        ),
        "emulator" => (
            Credentials::Emulator {
                host: text("emulator_host")?,
            },
            Some("emulator_host"),
        ),
        other => {
            return Err(CdcxError::new_err(format!(
                "Connection credentials must be \"application_default\", \"service_account_key\" or \"emulator\", \
                 got {other:?}"
            )));
        }
    };
    for key in connection.keys() {
        let key: String = key.extract()?;
        if key != "database" && key != "credentials" && Some(key.as_str()) != extra {
            return Err(CdcxError::new_err(format!(
                "The connection key {key:?} does not apply to {kind:?} credentials"
            )));
        }
    }
    Ok(Connection {
        database: text("database")?,
        credentials,
    })
}

fn parse_position(text: &str) -> PyResult<SpannerPosition> {
    text.parse().map_err(to_py_err)
}
