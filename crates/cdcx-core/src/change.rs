use std::fmt;
use std::sync::Arc;

use arrow_array::builder::{ArrayBuilder, ListBuilder, StringBuilder, TimestampNanosecondBuilder};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, FieldRef, Schema, TimeUnit};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

pub const RESERVED_COLUMN_PREFIX: &str = "_cdc_";
pub const OPERATION_COLUMN: &str = "_cdc_op";
pub const COMMIT_TIMESTAMP_COLUMN: &str = "_cdc_commit_ts";
pub const POSITION_COLUMN: &str = "_cdc_position";
/// The columns whose value a change does not carry, NULL in its row: a value its source did not send, such as a
/// Postgres TOAST value an update left alone, or a column besides the key of a delete that carries only the key.
/// A truncate's row carries no data, so it lists every column. A NULL value of a column not listed is a NULL the row
/// holds.
pub const UNAVAILABLE_COLUMN: &str = "_cdc_unavailable";
/// The field metadata key that marks a data column as part of the table's row identity, with the value `true`:
/// the columns a caller merges the table's rows on.
pub const IDENTITY_METADATA: &str = "cdcx.identity";

const UTC: &str = "UTC";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Operation {
    Insert,
    Update,
    Delete,
    /// every row of the table was removed; the row carries no data
    Truncate,
    /// the row as a snapshot read it
    Snapshot,
}

impl Operation {
    pub fn as_str(self) -> &'static str {
        match self {
            Operation::Insert => "insert",
            Operation::Update => "update",
            Operation::Delete => "delete",
            Operation::Truncate => "truncate",
            Operation::Snapshot => "snapshot",
        }
    }
}

/// A table as the source names it: the Postgres schema, the MySQL database or the Spanner named schema
/// (empty for the default schema), and the table name.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TableRef {
    pub schema: String,
    pub name: String,
}

impl TableRef {
    pub fn new(schema: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            schema: schema.into(),
            name: name.into(),
        }
    }
}

impl fmt::Display for TableRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.schema.is_empty() {
            write!(f, "{}", self.name)
        } else {
            write!(f, "{}.{}", self.schema, self.name)
        }
    }
}

/// Accumulates the per-row operation, commit timestamp and unavailable columns of a batch.
#[derive(Debug, Default)]
pub struct ChangeColumnsBuilder {
    operations: StringBuilder,
    commit_timestamps: TimestampNanosecondBuilder,
    unavailable: ListBuilder<StringBuilder>,
}

impl ChangeColumnsBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Marks a column of the row being appended as one the change does not carry; `append` ends the row.
    pub fn mark_unavailable(&mut self, column: &str) {
        self.unavailable.values().append_value(column);
    }

    /// Appends one row. The commit timestamp is in nanoseconds since the Unix epoch, because Spanner
    /// commit timestamps carry nanoseconds.
    pub fn append(&mut self, operation: Operation, commit_timestamp_nanos: i64) {
        self.operations.append_value(operation.as_str());
        self.commit_timestamps.append_value(commit_timestamp_nanos);
        self.unavailable.append(true);
    }

    pub fn len(&self) -> usize {
        self.operations.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Finishes the metadata columns with the per-row positions, whose Arrow type each engine chooses.
    pub fn finish(mut self, positions: ArrayRef) -> Result<ChangeColumns> {
        let expected = self.len();
        if positions.len() != expected {
            return Err(Error::RowCountMismatch {
                context: format!("column {POSITION_COLUMN}"),
                expected,
                actual: positions.len(),
            });
        }
        let commit_timestamps = self.commit_timestamps.finish().with_timezone(UTC);
        Ok(ChangeColumns {
            operations: Arc::new(self.operations.finish()),
            commit_timestamps: Arc::new(commit_timestamps),
            positions,
            unavailable: Arc::new(self.unavailable.finish()),
        })
    }
}

/// The metadata columns of a batch: operation, commit timestamp, position and unavailable columns of each row.
#[derive(Debug, Clone)]
pub struct ChangeColumns {
    operations: ArrayRef,
    commit_timestamps: ArrayRef,
    positions: ArrayRef,
    unavailable: ArrayRef,
}

impl ChangeColumns {
    pub fn len(&self) -> usize {
        self.operations.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn into_fields_and_columns(self) -> Vec<(FieldRef, ArrayRef)> {
        let position_type = self.positions.data_type().clone();
        vec![
            (
                Arc::new(Field::new(OPERATION_COLUMN, DataType::Utf8, false)),
                self.operations,
            ),
            (
                Arc::new(Field::new(
                    COMMIT_TIMESTAMP_COLUMN,
                    DataType::Timestamp(TimeUnit::Nanosecond, Some(UTC.into())),
                    false,
                )),
                self.commit_timestamps,
            ),
            (
                Arc::new(Field::new(POSITION_COLUMN, position_type, false)),
                self.positions,
            ),
            (
                Arc::new(Field::new(
                    UNAVAILABLE_COLUMN,
                    DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                    false,
                )),
                self.unavailable,
            ),
        ]
    }
}

/// The data columns a batch's schema marks as its row identity, in their order in the batch.
pub fn identity_columns(schema: &Schema) -> Vec<&str> {
    schema
        .fields()
        .iter()
        .filter(|field| {
            field
                .metadata()
                .get(IDENTITY_METADATA)
                .is_some_and(|value| value == "true")
        })
        .map(|field| field.name().as_str())
        .collect()
}

/// The changes of one table, as one Arrow record batch, and the position a read resumes from after it.
#[derive(Debug, Clone)]
pub struct ChangeBatch<P> {
    table: TableRef,
    batch: RecordBatch,
    position: P,
}

impl<P> ChangeBatch<P> {
    /// Appends the metadata columns after the data columns, and marks the row identity's columns, `identity` as
    /// positions among the data columns, in their field metadata.
    pub fn try_new(
        table: TableRef,
        data: RecordBatch,
        changes: ChangeColumns,
        identity: &[usize],
        position: P,
    ) -> Result<Self> {
        if data.num_rows() != changes.len() {
            return Err(Error::RowCountMismatch {
                context: format!("change batch of table {table}"),
                expected: data.num_rows(),
                actual: changes.len(),
            });
        }
        let schema = data.schema();
        if let Some(field) = schema
            .fields()
            .iter()
            .find(|f| f.name().starts_with(RESERVED_COLUMN_PREFIX))
        {
            return Err(Error::ReservedColumnName {
                table: table.to_string(),
                column: field.name().clone(),
            });
        }

        if identity.is_empty() {
            return Err(Error::NoRowIdentity {
                table: table.to_string(),
                identity: "row identity columns".to_owned(),
            });
        }
        let mut fields: Vec<FieldRef> = schema.fields().iter().cloned().collect();
        for &column in identity {
            let field = fields.get_mut(column).ok_or_else(|| Error::IdentityColumnMissing {
                table: table.to_string(),
                column,
                columns: schema.fields().len(),
            })?;
            let mut metadata = field.metadata().clone();
            metadata.insert(IDENTITY_METADATA.to_owned(), "true".to_owned());
            *field = Arc::new(field.as_ref().clone().with_metadata(metadata));
        }
        let mut columns: Vec<ArrayRef> = data.columns().to_vec();
        for (field, column) in changes.into_fields_and_columns() {
            fields.push(field);
            columns.push(column);
        }
        let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
        let batch = RecordBatch::try_new(schema, columns).map_err(|source| Error::Arrow {
            context: format!("building the change batch of table {table}"),
            source,
        })?;
        Ok(Self { table, batch, position })
    }

    pub fn table(&self) -> &TableRef {
        &self.table
    }

    pub fn batch(&self) -> &RecordBatch {
        &self.batch
    }

    pub fn position(&self) -> &P {
        &self.position
    }

    pub fn into_parts(self) -> (TableRef, RecordBatch, P) {
        (self.table, self.batch, self.position)
    }
}
