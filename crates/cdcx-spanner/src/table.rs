use std::sync::Arc;

use arrow_array::builder::UInt64Builder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::Schema;
use cdcx_core::{ChangeBatch, ChangeColumnsBuilder, Error as CoreError, Operation, TableRef};

use crate::types::{Cell, SpannerType, build_array};
use crate::{Error, Result};

/// A table's columns, in their order in the table, and its primary key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Relation {
    pub(crate) columns: Vec<RelationColumn>,
    /// positions of the primary key's columns, the table's row identity
    pub(crate) key: Vec<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RelationColumn {
    pub(crate) name: String,
    pub(crate) spanner_type: SpannerType,
}

/// A row's values in table order, with the names of the columns whose value the change does not carry.
pub(crate) struct Row {
    pub(crate) cells: Vec<Option<Cell>>,
    pub(crate) unavailable: Vec<String>,
}

impl Row {
    /// A row that carries every value.
    pub(crate) fn whole(cells: Vec<Option<Cell>>) -> Self {
        Self {
            cells,
            unavailable: Vec::new(),
        }
    }
}

/// The rows of one table, buffered until they make a batch.
pub(crate) struct TableBuffer {
    table: TableRef,
    relation: Arc<Relation>,
    columns: Vec<Vec<Option<Cell>>>,
    changes: ChangeColumnsBuilder,
    positions: UInt64Builder,
    bytes: usize,
}

impl TableBuffer {
    pub(crate) fn new(table: TableRef, relation: Arc<Relation>) -> Self {
        let columns = vec![Vec::new(); relation.columns.len()];
        Self {
            table,
            relation,
            columns,
            changes: ChangeColumnsBuilder::new(),
            positions: UInt64Builder::new(),
            bytes: 0,
        }
    }

    pub(crate) fn relation(&self) -> &Arc<Relation> {
        &self.relation
    }

    /// Appends a row; `position` orders the changes of a key: the commit timestamp in nanoseconds.
    pub(crate) fn append(&mut self, operation: Operation, commit_timestamp_nanos: i64, position: u64, row: Row) {
        for (column, cell) in self.columns.iter_mut().zip(row.cells) {
            self.bytes += cell.as_ref().map_or(0, Cell::size);
            column.push(cell);
        }
        for column in &row.unavailable {
            self.changes.mark_unavailable(column);
        }
        self.changes.append(operation, commit_timestamp_nanos);
        self.positions.append_value(position);
    }

    pub(crate) fn len(&self) -> usize {
        self.changes.len()
    }

    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn finish<P>(mut self, position: P) -> Result<ChangeBatch<P>> {
        let table = self.table.clone();
        let mut fields = Vec::with_capacity(self.columns.len());
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
        for (column, cells) in self.relation.columns.iter().zip(&self.columns) {
            let column_type = column.spanner_type.column_type();
            let array = build_array(&column_type, cells).map_err(|source| {
                Error::Core(CoreError::Convert {
                    table: table.to_string(),
                    column: column.name.clone(),
                    source,
                })
            })?;
            let field = column_type.field(&column.name).map_err(|source| {
                Error::Core(CoreError::Arrow {
                    context: format!("typing column {} of table {table}", column.name),
                    source,
                })
            })?;
            fields.push(field);
            arrays.push(array);
        }
        let data = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(|source| {
            Error::Core(CoreError::Arrow {
                context: format!("building the rows of table {table}"),
                source,
            })
        })?;
        let changes = self.changes.finish(Arc::new(self.positions.finish()))?;
        Ok(ChangeBatch::try_new(
            table,
            data,
            changes,
            &self.relation.key,
            position,
        )?)
    }
}
