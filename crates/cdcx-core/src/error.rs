use arrow_schema::ArrowError;

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Errors every source can raise: invalid options, a read that failed earlier, a table, key or partition that
/// changed since planning or since the read began, an unexpected answer from the source, and Arrow conversion.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Row count mismatch in {context}: expected {expected} rows, got {actual}")]
    RowCountMismatch {
        context: String,
        expected: usize,
        actual: usize,
    },

    #[error("Column `{column}` of table {table} uses the prefix reserved for cdcx metadata columns")]
    ReservedColumnName { table: String, column: String },

    #[error(
        "Table {table} was dropped and recreated, or renamed and replaced, since the changes being read: relation \
         {relation} is announced under its name but is not the table requested; take a new snapshot of it"
    )]
    TableReplaced { table: String, relation: u64 },

    #[error("Read failed earlier and cannot continue; start a new read from the last stored position")]
    ReadFailed,

    #[error(
        "Stored position {stored} is after the start position {start}: confirming it would let the source discard \
         changes this read has not returned"
    )]
    StoredAhead { stored: String, start: String },

    #[error("Snapshot chunk read failed earlier and cannot continue; read the chunk again")]
    SnapshotFailed,

    #[error("Read range is invalid: start {start} is after stop {stop}, or cannot be compared to it")]
    InvalidRange { start: String, stop: String },

    #[error("Batch size must be at least one row, got {batch_rows}")]
    InvalidBatchRows { batch_rows: usize },

    #[error("Batch size must be between one byte and {max} bytes, got {batch_bytes}")]
    InvalidBatchBytes { batch_bytes: usize, max: usize },

    #[error("Snapshot chunk size must be at least one row")]
    InvalidChunkRows,

    #[error("Snapshot {kind} timeout must be between {min:?} and {max:?}, got {timeout:?}")]
    InvalidSnapshotTimeout {
        kind: &'static str,
        timeout: std::time::Duration,
        min: std::time::Duration,
        max: std::time::Duration,
    },

    /// `identity` names what the table lacks, as its source defines a row identity
    #[error("Table {table} has no {identity}, which its source said it splits the table's snapshot by")]
    NoRowIdentity { table: String, identity: String },

    #[error("Row identity of table {table} names column {column}, past its {columns} columns")]
    IdentityColumnMissing {
        table: String,
        column: usize,
        columns: usize,
    },

    #[error("Snapshot chunk bound of table {table} holds NULL in key column {column}, which is never NULL")]
    NullKeyBound { table: String, column: String },

    #[error("Snapshot chunk bound of table {table} is {bound}, which is not one page number")]
    InvalidPageBound { table: String, bound: String },

    #[error(
        "Snapshot chunk of table {table} was planned on ({planned}), but the table now splits by ({current}); plan \
         its snapshot again"
    )]
    SnapshotKeyChanged {
        table: String,
        planned: String,
        current: String,
    },

    #[error(
        "Partition {partition} of table {table} is not one of the table's partitions, so the rows it held were \
         dropped, moved or are another table's; take a new snapshot of the table"
    )]
    SnapshotPartitionMissing { table: String, partition: String },

    #[error(
        "Partition {partition} of table {table} had bound `{planned}` when the snapshot was planned and has \
         `{current}` now, so rows may have moved between partitions; take a new snapshot of the table"
    )]
    SnapshotPartitionChanged {
        table: String,
        partition: String,
        planned: String,
        current: String,
    },

    #[error("Query `{query}` returned an unexpected result: {message}")]
    UnexpectedResult { query: String, message: String },

    #[error("Cannot convert column {column} of table {table}: {source}")]
    Convert {
        table: String,
        column: String,
        #[source]
        source: ArrowError,
    },

    #[error("Arrow error while {context}: {source}")]
    Arrow {
        context: String,
        #[source]
        source: ArrowError,
    },

    #[error("Change of relation {relation} at {position} arrived before the relation's definition")]
    UnannouncedRelation { relation: u64, position: String },
}
