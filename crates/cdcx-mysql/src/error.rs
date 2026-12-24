pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Core(#[from] cdcx_core::Error),

    #[error("Invalid MySQL position {text}: {message}")]
    InvalidPosition { text: String, message: String },

    #[error("Invalid MySQL connection string: {message}")]
    ConnectionString { message: String },

    #[error("MySQL failed {context}: {source}")]
    Mysql {
        context: String,
        #[source]
        source: mysql_async::Error,
    },

    #[error("Server setting {setting} is `{value}`, but cdcx needs `{expected}`: {why}")]
    ServerSetting {
        setting: String,
        value: String,
        expected: String,
        why: String,
    },

    #[error("MySQL server version {version} is not supported: cdcx needs {minimum} or later")]
    UnsupportedServer { version: String, minimum: String },

    #[error(
        "Start position {start} and stop position {stop} are of different kinds; a read takes two file positions or two GTID sets"
    )]
    PositionKinds { start: String, stop: String },

    #[error("Start and stop file positions have different server UUIDs ({start_uuid} and {stop_uuid})")]
    FileRangeServers { start_uuid: String, stop_uuid: String },

    #[error(
        "MySQL server UUID {actual} does not match expected UUID {expected}: binlog file coordinates are server-local"
    )]
    ServerUuidMismatch { expected: String, actual: String },

    #[error("Start position {start} is past the available binlog data ending at {end}")]
    StartAhead { start: String, end: String },

    #[error(
        "Stop position {stop} is past the server's current binlog position {current}: a read ends only at a \
         position the server has written; read the stop position from the server"
    )]
    StopAhead { stop: String, current: String },

    #[error(
        "Start position {start} is no longer in the binlog, which the server purged (it holds {available}): the \
         changes after it are gone; take a new snapshot"
    )]
    StartPurged { start: String, available: String },

    #[error(
        "Start position {start} names transactions the server never executed, {missing}: the position comes from \
         another history, such as a primary before a failover to a replica that lagged behind it; take a new \
         snapshot, or remove those transactions from the position to accept that their changes are lost"
    )]
    StartNotExecuted { start: String, missing: String },

    #[error("Table {table} does not exist")]
    TableNotFound { table: String },

    #[error("Cannot determine the row identity of {schema}.{table}: key column metadata is not visible")]
    IdentityMetadataHidden { schema: String, table: String },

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

    #[error("Table {table} in the binlog does not match its definition: {message}")]
    SchemaMismatch { table: String, message: String },

    #[error(
        "Table {table} cannot be read before the DDL at binlog position {position}: {reason}; take a new \
         snapshot of the table and read its changes from that position"
    )]
    ColumnsUnknown {
        table: String,
        reason: String,
        position: String,
    },

    #[error("Cannot read the DDL at binlog position {position}: {message}")]
    Ddl { position: String, message: String },

    #[error(
        "A DDL statement at binlog position {position} was written while the read loaded the catalog, so the catalog \
         may or may not include it; read again"
    )]
    CatalogRaced { position: String },

    #[error(
        "Table {table} was dropped at binlog position {position}, after the read's start, so rows read before then \
         belong to a table that no longer exists; take a new snapshot and read from the position it started at"
    )]
    TableDropped { table: String, position: String },

    #[error(
        "XA transaction {xid}, started at binlog position {position}, brings the rows of the requested tables that \
         the read holds for XA transactions until they commit past batch_bytes ({batch_bytes}); raise batch_bytes"
    )]
    XaTooLarge {
        xid: String,
        position: String,
        batch_bytes: usize,
    },

    #[error(
        "XA COMMIT of transaction {xid} at binlog position {position} commits a transaction prepared before the \
         read's start, and the binlog no longer holds the prepare, nor its rows; take a new snapshot"
    )]
    XaPrepareMissing { xid: String, position: String },

    #[error(
        "XA transaction {xid}, prepared at binlog position {position}, has no GTID, so a position by GTID set cannot \
         hold the read back before it until it commits; read by file position"
    )]
    XaWithoutGtid { xid: String, position: String },

    #[error("Snapshot bound {value} of key column {column} is not a value of the column's type")]
    InvalidBound { column: String, value: String },

    #[error("Malformed binlog at position {position}: {message}")]
    Protocol { position: String, message: String },

    #[error("Binlog stream sent nothing for {seconds} s after position {position}; the connection is gone")]
    StreamSilent { seconds: u64, position: String },
}
