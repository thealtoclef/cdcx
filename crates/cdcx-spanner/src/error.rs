pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Core(#[from] cdcx_core::Error),

    #[error("Invalid Spanner position {text}: {message}")]
    InvalidPosition { text: String, message: String },

    #[error("Invalid Spanner connection: {message}")]
    Connection { message: String },

    #[error("Spanner failed {context}: {source}")]
    Spanner {
        context: String,
        #[source]
        source: google_cloud_spanner::Error,
    },

    #[error("Database {database} uses the {dialect} dialect; cdcx reads GoogleSQL databases")]
    Dialect { database: String, dialect: String },

    #[error("Change stream {name} does not exist")]
    ChangeStreamNotFound { name: String },

    #[error("Change stream {name} does not record every change cdcx reads: {message}")]
    ChangeStreamOptions { name: String, message: String },

    #[error("Table {table} does not exist")]
    TableNotFound { table: String },

    #[error(
        "Primary key column {column} of table {table} is generated, and change records leave generated columns out, \
         so neither its changes nor its snapshot carry the table's row identity"
    )]
    KeyGenerated { table: String, column: String },

    #[error(
        "Stop position {stop} is past the database's current time {current}: a read ends only at a time the \
         database has reached; read the stop position from the database"
    )]
    StopAhead { stop: String, current: String },

    #[error("Column {column} of table {table} has a type cdcx does not read: {message}")]
    UnsupportedType {
        table: String,
        column: String,
        message: String,
    },

    #[error("Cannot read column {column} of table {table} at {position}: {message}")]
    Decode {
        table: String,
        column: String,
        position: String,
        message: String,
    },

    #[error("Malformed change stream record of partition {partition}: {message}")]
    Record { partition: String, message: String },

    #[error("Malformed change of table {table} committed at {commit}: {message}")]
    Change {
        table: String,
        commit: String,
        message: String,
    },

    #[error(
        "Partition {partition} of the change stream sent nothing for {seconds} s, though it sends a heartbeat every \
         few seconds; the query is stuck"
    )]
    PartitionSilent { partition: String, seconds: u64 },

    #[error("Partitions {partitions} of the change stream wait for parent partitions that were never announced")]
    OrphanPartitions { partitions: String },

    #[error("Key column {column} of table {table} is of type {sql_type}, which a snapshot cannot split by: {reason}")]
    UnsplittableKey {
        table: String,
        column: String,
        sql_type: String,
        reason: String,
    },

    #[error("Snapshot bound {value} of key column {column} is not a value of the column's type")]
    InvalidBound { column: String, value: String },
}
