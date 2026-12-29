//! What every source's bindings share: running a read on its runtime, and the values Python passes and receives.

use std::time::Duration;

use cdcx::{
    BatchStream, ChangeBatch, ChunkSplit, DiscoveredTable, SnapshotChunk, SnapshotPartition, SnapshotTimeouts, TableRef,
};
use pyo3::prelude::*;
use pyo3_arrow::PyRecordBatch;

use crate::{AsyncRuntime, CdcxError};

/// Rows per snapshot chunk unless the caller says otherwise: a chunk is a bounded read of the source, and a
/// failed chunk is cheap to read again.
pub(crate) const DEFAULT_CHUNK_ROWS: u64 = 100_000;

/// Rows per batch unless the caller says otherwise.
pub(crate) const DEFAULT_BATCH_ROWS: usize = 10_000;

/// A duration supplied in seconds.
pub(crate) fn parse_seconds(what: &str, seconds: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(seconds)
        .map_err(|e| CdcxError::new_err(format!("{what} must be a non-negative number of seconds: {e}")))
}

pub(crate) fn snapshot_timeouts(lock: Option<f64>, statement: Option<f64>) -> PyResult<SnapshotTimeouts> {
    Ok(SnapshotTimeouts {
        lock: lock.map(|s| parse_seconds("Lock timeout", s)).transpose()?,
        statement: statement.map(|s| parse_seconds("Statement timeout", s)).transpose()?,
    })
}

/// Tables as Python passes them, `(schema, name)` pairs.
pub(crate) fn table_refs(tables: Vec<(String, String)>) -> Vec<TableRef> {
    tables
        .into_iter()
        .map(|(schema, name)| TableRef::new(schema, name))
        .collect()
}

/// Catalog entries as Python receives them: `(schema, name)` and an optional rejection reason.
pub(crate) type DiscoveredTables = Vec<((String, String), Option<String>)>;

pub(crate) fn discovered_tables(tables: Vec<DiscoveredTable>) -> DiscoveredTables {
    tables
        .into_iter()
        .map(
            |DiscoveredTable {
                 table,
                 rejection_reason,
             }| ((table.schema, table.name), rejection_reason),
        )
        .collect()
}

/// A change batch as Python receives it: the table as `(schema, name)`, the pyarrow batch and the position to
/// resume from after it.
pub(crate) type ChangeItem<'py> = ((String, String), Bound<'py, PyAny>, String);

/// The next batch of a read, with the GIL released while it waits. Once the read ended, `ended` sees it last, then
/// it is dropped, so it releases its connection.
pub(crate) fn next_batch<S>(
    py: Python<'_>,
    runtime: &AsyncRuntime,
    stream: &mut Option<S>,
    ended: impl FnOnce(&S),
) -> PyResult<Option<ChangeBatch<S::Position>>>
where
    S: BatchStream + Send,
    S::Position: Send,
    S::Error: std::fmt::Display + Send,
{
    let Some(read) = stream.as_mut() else {
        return Ok(None);
    };
    let next = runtime.run(py, read.next_batch())?;
    if next.is_none() {
        ended(read);
        *stream = None;
    }
    Ok(next)
}

pub(crate) fn change_item<P: std::fmt::Display>(py: Python<'_>, batch: ChangeBatch<P>) -> PyResult<ChangeItem<'_>> {
    let (table, batch, position) = batch.into_parts();
    let batch = PyRecordBatch::new(batch).into_pyarrow(py)?;
    Ok(((table.schema, table.name), batch, position.to_string()))
}

#[derive(IntoPyObject, FromPyObject)]
pub(crate) struct Partition {
    #[pyo3(item)]
    name: String,
    #[pyo3(item)]
    bound: String,
}

/// What a chunk's bounds range over, as a dict: `kind` is `identity`, `index`, `pages` or `table`; `index` names the
/// index of an `index` split and `storage` the storage of a `pages` one.
#[derive(IntoPyObject, FromPyObject)]
pub(crate) struct Split {
    #[pyo3(item)]
    kind: String,
    #[pyo3(item)]
    index: Option<String>,
    #[pyo3(item)]
    storage: Option<String>,
}

impl From<ChunkSplit> for Split {
    fn from(split: ChunkSplit) -> Self {
        let (kind, index, storage) = match split {
            ChunkSplit::Identity => ("identity", None, None),
            ChunkSplit::Index { name } => ("index", Some(name), None),
            ChunkSplit::Pages { storage } => ("pages", None, Some(storage)),
            ChunkSplit::Table => ("table", None, None),
        };
        Self {
            kind: kind.to_owned(),
            index,
            storage,
        }
    }
}

impl TryFrom<Split> for ChunkSplit {
    type Error = PyErr;

    fn try_from(split: Split) -> PyResult<Self> {
        match (split.kind.as_str(), split.index, split.storage) {
            ("identity", None, None) => Ok(Self::Identity),
            ("index", Some(name), None) => Ok(Self::Index { name }),
            ("pages", None, Some(storage)) => Ok(Self::Pages { storage }),
            ("table", None, None) => Ok(Self::Table),
            (kind, index, storage) => Err(CdcxError::new_err(format!(
                "Chunk split must be identity, index with its index, pages with its storage, or table, got {kind} \
                 with index {index:?} and storage {storage:?}"
            ))),
        }
    }
}

#[derive(IntoPyObject)]
pub(crate) struct Chunk {
    table: (String, String),
    partition: Option<Partition>,
    key: Vec<String>,
    key_types: Vec<String>,
    start: Option<Vec<Option<String>>>,
    end: Option<Vec<Option<String>>>,
    split: Split,
}

impl From<SnapshotChunk> for Chunk {
    fn from(chunk: SnapshotChunk) -> Self {
        Self {
            table: (chunk.table.schema, chunk.table.name),
            partition: chunk.partition.map(|partition| Partition {
                name: partition.name,
                bound: partition.bound,
            }),
            key: chunk.key,
            key_types: chunk.key_types,
            start: chunk.start,
            end: chunk.end,
            split: chunk.split.into(),
        }
    }
}

/// A snapshot chunk as Python passes it back: the table may be a list, as JSON gives it back, or a tuple.
#[derive(FromPyObject)]
pub(crate) struct ChunkArgument {
    #[pyo3(item)]
    table: Vec<String>,
    #[pyo3(item)]
    partition: Option<Partition>,
    #[pyo3(item)]
    key: Vec<String>,
    #[pyo3(item)]
    key_types: Vec<String>,
    #[pyo3(item)]
    start: Option<Vec<Option<String>>>,
    #[pyo3(item)]
    end: Option<Vec<Option<String>>>,
    #[pyo3(item)]
    split: Split,
}

impl TryFrom<ChunkArgument> for SnapshotChunk {
    type Error = PyErr;

    fn try_from(chunk: ChunkArgument) -> PyResult<Self> {
        let [schema, name]: [String; 2] = chunk.table.try_into().map_err(|table: Vec<String>| {
            CdcxError::new_err(format!(
                "Chunk table must be a schema and a name, got {} values",
                table.len()
            ))
        })?;
        Ok(Self {
            table: TableRef::new(schema, name),
            partition: chunk.partition.map(|partition| SnapshotPartition {
                name: partition.name,
                bound: partition.bound,
            }),
            key: chunk.key,
            key_types: chunk.key_types,
            start: chunk.start,
            end: chunk.end,
            split: chunk.split.try_into()?,
        })
    }
}
