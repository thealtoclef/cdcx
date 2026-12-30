use std::sync::Arc;

use arrow_array::builder::UInt64Builder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::Schema;
use cdcx_core::{ChangeBatch, ChangeColumnsBuilder, Error as CoreError, Operation, TableRef};

use crate::types::{Cell, MysqlType, build_array, row_size};
use crate::{Error, Result};

/// A table's columns, in the order the binlog writes them, and its row identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Relation {
    pub(crate) table: TableRef,
    pub(crate) columns: Vec<RelationColumn>,
    /// positions of the row identity's columns: the primary key's, or the unique index's InnoDB clusters on; none
    /// for a table without one
    pub(crate) key: Vec<usize>,
    /// whether the row identity is the primary key, rather than a unique index the server uses in its place
    pub(crate) primary_key: bool,
    /// whether the table had a row identity that undoing a later DDL could not tell, so its rows carry none
    pub(crate) identity_unknown: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RelationColumn {
    pub(crate) name: String,
    pub(crate) mysql_type: MysqlType,
    /// the position of a DDL after this point that redefined the column, whose type before is then not known
    pub(crate) redefined: Option<u64>,
}

impl Relation {
    /// Whether an update yields the old row's delete: it moved the row to another row identity, or the table has
    /// none that matches the new row to the old.
    pub(crate) fn moves_row(&self, old: &[Option<Cell>], new: &[Option<Cell>]) -> bool {
        self.key.is_empty() || self.key.iter().any(|&index| old.get(index) != new.get(index))
    }
}

/// The rows of one table, buffered until they make a batch.
pub(crate) struct TableBuffer {
    /// the table as the caller requested it, which names the batch whatever name the rows were written under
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

    pub(crate) fn append(
        &mut self,
        operation: Operation,
        commit_timestamp_nanos: i64,
        position: u64,
        row: Vec<Option<Cell>>,
    ) {
        self.bytes += row_size(&row);
        for (column, cell) in self.columns.iter_mut().zip(row) {
            column.push(cell);
        }
        // a truncate's row carries no data
        if operation == Operation::Truncate {
            for column in &self.relation.columns {
                self.changes.mark_unavailable(&column.name);
            }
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
            let column_type = column.mysql_type.column_type();
            let array = build_array(&column_type, cells).map_err(|source| {
                Error::Core(CoreError::Convert {
                    table: table.to_string(),
                    column: column.name.clone(),
                    source,
                })
            })?;
            // every column is nullable, as every source's are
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
