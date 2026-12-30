use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::builder::{StringBuilder, UInt64Builder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::Schema;
use postgres_replication::protocol::{RelationBody, TupleData};

use super::Lsn;
use super::copy::split_copy_row;
use super::types::{Altered, PgScalar, PgType, TypeCatalog};
use cdcx_core::{AlteredValues, ChangeBatch, ChangeColumnsBuilder, Operation, TableRef};

use crate::{Error, Result};
use cdcx_core::Error as CoreError;

/// A table's columns as the last pgoutput Relation message described them, or as a snapshot read them from the
/// catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Relation {
    pub(crate) table: TableRef,
    columns: Vec<RelationColumn>,
    /// positions of the row identity's columns: the replica identity index's, or else the primary key's; none for a
    /// table without either. They mark the batch's identity, tell whether an update of a table logging full old rows
    /// changed the key, and end a snapshot page at the last key read
    key: Vec<usize>,
    /// values in a row the stream sends, which holds generated columns the relation leaves out when the
    /// publication publishes them
    tuple_len: usize,
    /// whether the table has a row identity the relation could not name, so its rows are read without one
    identity_unknown: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RelationColumn {
    name: String,
    column_type: PgType,
    /// where the column's value is in a row the stream sends
    position: usize,
}

impl Relation {
    /// Whether an old key lacks a value of the row identity, which no NOT NULL identity column holds: a partition
    /// whose replica identity is not its table's key logs its own key's columns under the root.
    pub(crate) fn lacks_key(&self, key: &[TupleData]) -> bool {
        self.key
            .iter()
            .any(|&index| matches!(self.value(key, index), Some(TupleData::Null)))
    }

    /// Column `index`'s value in a row the stream sends.
    fn value<'a>(&self, tuple: &'a [TupleData], index: usize) -> Option<&'a TupleData> {
        self.columns.get(index).and_then(|column| tuple.get(column.position))
    }

    pub(crate) fn table_of(body: &RelationBody) -> Result<TableRef> {
        let protocol = |message: String| Error::MalformedRelation { message };
        let schema = body
            .namespace()
            .map_err(|e| protocol(format!("invalid relation namespace: {e}")))?;
        let name = body
            .name()
            .map_err(|e| protocol(format!("invalid relation name: {e}")))?;
        Ok(TableRef::new(schema, name))
    }

    /// A table's columns as a Relation message announces them, but the `generated` ones, which a publication that
    /// publishes them sends and a snapshot does not read. A type the catalog does not hold but `dropped` names, from
    /// pgoutput's Type message, was dropped after the change was written: its values are read as text tagged with
    /// that name.
    pub(crate) fn from_body(
        table: TableRef,
        body: &RelationBody,
        catalog: &TypeCatalog,
        dropped: &HashMap<u32, Arc<str>>,
        generated: &HashSet<String>,
    ) -> Result<Self> {
        let columns = body
            .columns()
            .iter()
            .enumerate()
            .filter(|(_, column)| column.name().map_or(true, |name| !generated.contains(name)))
            .map(|(position, column)| {
                let name = column
                    .name()
                    .map_err(|e| Error::MalformedRelation {
                        message: format!("invalid column name in table {table}: {e}"),
                    })?
                    .to_owned();
                // pgoutput sends the OID as a signed integer
                let oid = column.type_id() as u32;
                let column_type = match resolve_column(catalog, &table, &name, oid, column.type_modifier()) {
                    Err(Error::UnknownType { .. }) if dropped.contains_key(&oid) => {
                        PgType::Scalar(PgScalar::Opaque(Arc::clone(&dropped[&oid])))
                    }
                    resolved => resolved?,
                };
                Ok(RelationColumn {
                    name,
                    column_type,
                    position,
                })
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            table,
            columns,
            key: Vec::new(),
            tuple_len: body.columns().len(),
            identity_unknown: false,
        })
    }

    /// The columns a Relation message flags as its replica identity's, in column order: the primary key's or the
    /// identity index's, or every column of a table that logs full old rows.
    pub(crate) fn flagged_key(body: &RelationBody) -> Result<Vec<String>> {
        body.columns()
            .iter()
            .filter(|column| column.flags() & 1 == 1)
            .map(|column| {
                column.name().map(str::to_owned).map_err(|e| Error::MalformedRelation {
                    message: format!("invalid column name: {e}"),
                })
            })
            .collect()
    }

    /// A table's columns as a snapshot reads them, with each column's type OID and type modifier.
    pub(crate) fn from_columns(
        table: TableRef,
        columns: impl IntoIterator<Item = (String, u32, i32)>,
        catalog: &TypeCatalog,
    ) -> Result<Self> {
        let columns = columns
            .into_iter()
            .enumerate()
            .map(|(position, (name, oid, modifier))| {
                let column_type = resolve_column(catalog, &table, &name, oid, modifier)?;
                Ok(RelationColumn {
                    name,
                    column_type,
                    position,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            table,
            tuple_len: columns.len(),
            identity_unknown: false,
            columns,
            key: Vec::new(),
        })
    }

    /// Sets the row identity: it marks the batch's identity, tells whether an update of a table logging full old
    /// rows changed the key, and where a snapshot page ends. `missing` is the error for a key column the relation
    /// does not have.
    pub(crate) fn with_key(mut self, key: &[String], missing: impl Fn(&TableRef, &str) -> Error) -> Result<Self> {
        self.key = key
            .iter()
            .map(|name| {
                self.columns
                    .iter()
                    .position(|column| column.name == *name)
                    .ok_or_else(|| missing(&self.table, name))
            })
            .collect::<Result<_>>()?;
        Ok(self)
    }

    /// Sets the row identity a change read takes from its Relation message or the current catalog: none when a
    /// column of it is not in the relation, as when it was renamed after the change was written, since which
    /// columns identified the row then is unknown, and rows without an identity are all kept.
    pub(crate) fn with_change_key(mut self, key: &[String]) -> Self {
        let positions: Option<Vec<usize>> = key
            .iter()
            .map(|name| self.columns.iter().position(|column| column.name == *name))
            .collect();
        self.identity_unknown = positions.is_none();
        self.key = positions.unwrap_or_default();
        self
    }

    /// Whether the table's row identity names a column the relation lacks, so its rows carry no identity.
    pub(crate) fn identity_unknown(&self) -> bool {
        self.identity_unknown
    }

    /// Whether an update of a table logging full old rows yields the old row's delete: it moved the row to another
    /// row identity, or the table has none that matches the new row to the old. An unchanged TOAST value is not a
    /// change.
    pub(crate) fn moves_row(&self, old: &[TupleData], new: &[TupleData]) -> bool {
        self.key.is_empty()
            || self
                .key
                .iter()
                .any(|&index| match (self.value(old, index), self.value(new, index)) {
                    (_, Some(TupleData::UnchangedToast)) => false,
                    (Some(TupleData::Null), Some(TupleData::Null)) => false,
                    (Some(TupleData::Text(old)), Some(TupleData::Text(new))) => old != new,
                    _ => true,
                })
    }

    /// How many values a row of the stream holds: every column the Relation message lists, the generated ones a
    /// publication publishes included, which the batches leave out.
    pub(crate) fn tuple_len(&self) -> usize {
        self.tuple_len
    }
}

fn resolve_column(catalog: &TypeCatalog, table: &TableRef, column: &str, oid: u32, modifier: i32) -> Result<PgType> {
    catalog.resolve(oid, modifier).map_err(|type_oid| Error::UnknownType {
        table: table.to_string(),
        column: column.to_owned(),
        type_oid,
    })
}

/// Rows of one table, kept as Postgres text (pgoutput or `COPY`) until the batch is finished.
pub(crate) struct TableBuffer {
    relation: Arc<Relation>,
    values: Vec<StringBuilder>,
    changes: ChangeColumnsBuilder,
    positions: UInt64Builder,
    bytes: usize,
}

/// A row's values as the stream sends them.
#[derive(Clone, Copy)]
pub(crate) enum Tuple<'a> {
    /// a whole row
    Row(&'a [TupleData]),
    /// the old row identity of an update or a delete under a default or index replica identity: a NULL beside the
    /// key is a value the change does not carry, while a partition that logs full rows under its root sends the
    /// rest of the old row too
    Key(&'a [TupleData]),
}

/// A row change as it arrives in the stream.
pub(crate) struct RowChange<'a> {
    pub(crate) operation: Operation,
    pub(crate) tuple: Tuple<'a>,
    /// the old row, when the table logs full rows, to fill unchanged TOAST values from
    pub(crate) old_tuple: Option<&'a [TupleData]>,
    pub(crate) commit_timestamp_nanos: i64,
    pub(crate) lsn: u64,
}

impl TableBuffer {
    pub(crate) fn new(relation: Arc<Relation>) -> Self {
        let values = relation.columns.iter().map(|_| StringBuilder::new()).collect();
        Self {
            relation,
            values,
            changes: ChangeColumnsBuilder::new(),
            positions: UInt64Builder::new(),
            bytes: 0,
        }
    }

    pub(crate) fn relation(&self) -> &Arc<Relation> {
        &self.relation
    }

    pub(crate) fn len(&self) -> usize {
        self.changes.len()
    }

    /// Bytes of value text buffered.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn append(&mut self, change: RowChange<'_>) -> Result<()> {
        let columns = &self.relation.columns;
        let protocol = |message: String| Error::Protocol {
            lsn: Lsn::from(change.lsn).to_string(),
            message,
        };
        let (tuple, key_only) = match change.tuple {
            Tuple::Row(tuple) => (tuple, false),
            Tuple::Key(tuple) => (tuple, true),
        };
        if tuple.len() != self.relation.tuple_len {
            return Err(protocol(format!(
                "row of table {} has {} values for {} columns",
                self.relation.table,
                tuple.len(),
                self.relation.tuple_len
            )));
        }
        // a truncate's row carries no data
        let truncate = change.operation == Operation::Truncate;
        // a row identity column is NOT NULL; the reader passes over an old key without one before it gets here
        if !truncate
            && let Some(&index) = self
                .relation
                .key
                .iter()
                .find(|&&index| matches!(self.relation.value(tuple, index), Some(TupleData::Null)))
        {
            return Err(Error::IdentityNull {
                table: self.relation.table.to_string(),
                column: columns[index].name.clone(),
                lsn: Lsn::from(change.lsn).to_string(),
            });
        }
        for (index, column) in columns.iter().enumerate() {
            let value = match &tuple[column.position] {
                _ if truncate => {
                    self.changes.mark_unavailable(&column.name);
                    &TupleData::Null
                }
                TupleData::Null if key_only => {
                    self.changes.mark_unavailable(&column.name);
                    &TupleData::Null
                }
                TupleData::UnchangedToast => match change.old_tuple.and_then(|old| self.relation.value(old, index)) {
                    Some(old @ TupleData::Text(_)) => old,
                    _ => {
                        self.changes.mark_unavailable(&column.name);
                        &TupleData::Null
                    }
                },
                value => value,
            };
            let builder = &mut self.values[index];
            match value {
                TupleData::Null | TupleData::UnchangedToast => builder.append_null(),
                TupleData::Text(bytes) => {
                    let text = std::str::from_utf8(bytes).map_err(|e| {
                        protocol(format!(
                            "value of column {} of table {} is not UTF-8: {e}",
                            column.name, self.relation.table
                        ))
                    })?;
                    builder.append_value(text);
                    self.bytes += text.len();
                }
                TupleData::Binary(_) => {
                    return Err(protocol(format!(
                        "column {} of table {} arrived in binary format, which cdcx does not request",
                        column.name, self.relation.table
                    )));
                }
            }
        }
        self.changes.append(change.operation, change.commit_timestamp_nanos);
        self.positions.append_value(change.lsn);
        Ok(())
    }

    /// Appends one row of `COPY ... TO STDOUT` text, which has no unchanged TOAST values, and sets `key` to its
    /// row identity values, in key order.
    pub(crate) fn append_copy_row(
        &mut self,
        operation: Operation,
        commit_timestamp_nanos: i64,
        lsn: u64,
        row: &[u8],
        buffer: &mut String,
        key: &mut Vec<Option<String>>,
    ) -> Result<()> {
        let mut index = 0;
        let values = &mut self.values;
        let key_columns = &self.relation.key;
        key.resize(key_columns.len(), None);
        let mut bytes = 0;
        split_copy_row(row, values.len(), buffer, |value| {
            if let Some(builder) = values.get_mut(index) {
                bytes += value.map_or(0, str::len);
                builder.append_option(value);
            }
            if let Some(slot) = key_columns.iter().position(|&column| column == index) {
                key[slot] = value.map(str::to_owned);
            }
            index += 1;
        })
        .map_err(|message| Error::MalformedSnapshotRow {
            table: self.relation.table.to_string(),
            message,
        })?;
        self.bytes += bytes;
        self.changes.append(operation, commit_timestamp_nanos);
        self.positions.append_value(lsn);
        Ok(())
    }

    /// The batch of the buffered rows; values read as null because no Arrow value holds them are counted in
    /// `altered`.
    pub(crate) fn finish<P>(mut self, position: P, altered: &mut AlteredValues) -> Result<ChangeBatch<P>> {
        let table = self.relation.table.clone();
        let mut fields = Vec::with_capacity(self.values.len());
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.values.len());
        for (column, builder) in self.relation.columns.iter().zip(&mut self.values) {
            let mut count = |why: Altered| altered.count(&table, &column.name, why.reason());
            let array = column
                .column_type
                .convert_text(&builder.finish(), &mut count)
                .map_err(|source| {
                    Error::Core(CoreError::Convert {
                        table: table.to_string(),
                        column: column.name.clone(),
                        source,
                    })
                })?;
            // every column is nullable: a change may not carry a value, such as a delete that carries only the key
            let field = column.column_type.column_type().field(&column.name).map_err(|source| {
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

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn text(value: &str) -> TupleData {
        TupleData::Text(Bytes::copy_from_slice(value.as_bytes()))
    }

    #[test]
    fn sees_a_key_change_only_in_the_primary_key_columns() {
        let catalog = TypeCatalog::new([], [], []);
        let columns = [("label".to_owned(), 25, -1), ("id".to_owned(), 23, -1)];
        let relation = Relation::from_columns(TableRef::new("public", "t"), columns, &catalog)
            .unwrap()
            .with_key(&["id".to_owned()], |_, column| panic!("{column}"))
            .unwrap();

        assert!(!relation.moves_row(&[text("a"), text("1")], &[text("b"), text("1")]));
        assert!(relation.moves_row(&[text("a"), text("1")], &[text("a"), text("2")]));
        assert!(!relation.moves_row(&[text("a"), text("1")], &[text("a"), TupleData::UnchangedToast]));
    }

    #[test]
    fn moves_every_updated_row_of_a_table_without_a_row_identity() {
        let catalog = TypeCatalog::new([], [], []);
        let columns = [("label".to_owned(), 25, -1)];
        let relation = Relation::from_columns(TableRef::new("public", "t"), columns, &catalog).unwrap();

        assert!(relation.moves_row(&[text("a")], &[text("a")]));
    }

    #[test]
    fn fails_on_a_primary_key_column_missing_from_the_relation() {
        let catalog = TypeCatalog::new([], [], []);
        let relation =
            Relation::from_columns(TableRef::new("public", "t"), [("id".to_owned(), 23, -1)], &catalog).unwrap();

        let err = relation
            .with_key(&["gone".to_owned()], |table, column| Error::SnapshotKeyColumn {
                table: table.to_string(),
                column: column.to_owned(),
            })
            .unwrap_err()
            .to_string();

        assert!(err.contains("gone") && err.contains("public.t"), "{err}");
    }
}
