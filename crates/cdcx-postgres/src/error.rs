pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Errors of Postgres reads and snapshots; those every source can raise are `Error::Core`.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Core(#[from] cdcx_core::Error),

    #[error("Postgres error while {context}: {}", describe_postgres_error(.source))]
    Postgres {
        context: String,
        #[source]
        source: tokio_postgres::Error,
    },

    #[error("Invalid Postgres connection string: {}", describe_postgres_error(.source))]
    PostgresConfig {
        #[source]
        source: tokio_postgres::Error,
    },

    #[error("Replication slot {slot} does not exist")]
    SlotNotFound { slot: String },

    #[error("Publication {publication} does not exist; the owner of its tables creates it")]
    PublicationNotFound { publication: String },

    #[error("Replication slot {slot} is {found}, not a logical slot of the pgoutput plugin")]
    SlotPlugin { slot: String, found: String },

    #[error(
        "Publication {publication} lists columns for table {table}; cdcx reads every column, so its publication must \
         publish them all"
    )]
    PublicationColumnList { table: String, publication: String },

    #[error(
        "Publication {publication} filters rows of table {table}; a snapshot reads every row, so its publication \
         must publish them all"
    )]
    PublicationRowFilter { table: String, publication: String },

    #[error("Publication {publication} does not publish {operations}; a read must see every change of its tables")]
    PublicationOperations { publication: String, operations: String },

    #[error(
        "Publication {publication} publishes generated columns, which a snapshot does not read; create it without \
         publish_generated_columns"
    )]
    PublicationGeneratedColumns { publication: String },

    #[error(
        "Table {table} has replica identity index {index}, which is not its primary key: an update or a delete would \
         not carry the primary key it is merged on"
    )]
    ReplicaIdentityIndex { table: String, index: String },

    #[error(
        "Row identity column {column} of table {table} is not in its Relation message at {lsn}: the key changed after \
         this point of the stream"
    )]
    RelationKey { table: String, column: String, lsn: String },

    #[error(
        "Row identity column {column} of table {table} is NULL in a change at {lsn}: the change carries another key, \
         as a partition whose replica identity differs from its partitioned table's logs; give every partition the \
         table's replica identity, then take a new snapshot of the table and read its changes from after that position"
    )]
    IdentityNull { table: String, column: String, lsn: String },

    #[error(
        "Relation message of table {table} at {lsn} flags no row identity column: the table had no primary key nor \
         replica identity index when its changes there were written; take a new snapshot of the table and read its \
         changes from after that position"
    )]
    RelationWithoutIdentity { table: String, lsn: String },

    #[error(
        "Replication slot {slot} confirmed {confirmed}, past the start position {start}: the changes in between are no \
         longer available"
    )]
    PositionGap {
        slot: String,
        confirmed: String,
        start: String,
    },

    #[error(
        "Replication slot {slot} was invalidated{}: the source removed changes it no longer kept; drop it, prepare \
         it again and take a new snapshot",
        reason.as_ref().map(|reason| format!(" ({reason})")).unwrap_or_default()
    )]
    SlotInvalidated { slot: String, reason: Option<String> },

    #[error(
        "Start position {start} is past the source's current WAL position {current}: the source is not the one the \
         position was read from, such as a primary promoted after a failover"
    )]
    StartAhead { start: String, current: String },

    #[error(
        "Hot standby replayed up to {reached}, short of position {position}, after {waited_ms} ms: a snapshot reads a \
         state that holds every change before the position its changes are read from, which a standby reaches as it \
         replays its primary's WAL, and a standby of another primary never does; read again once the standby catches \
         up, or allow a longer position_wait"
    )]
    PositionNotReached {
        position: String,
        reached: String,
        waited_ms: u128,
    },

    #[error(
        "Position {position} is past the WAL the primary has flushed, {flushed}: the position is another \
         server's; a snapshot reads the primary its changes are read from, or a hot standby of it"
    )]
    PositionAhead { position: String, flushed: String },

    #[error(
        "The primary has synchronous_standby_names set and a flushed commit may not be visible to its snapshots; \
         plan and read snapshots on a physical hot standby that has replayed the start position"
    )]
    SnapshotRequiresStandby,

    #[error(
        "Server is a hot standby that reports no WAL replay position, so a snapshot cannot tell whether it holds \
         every change before position {position}; read the snapshot from the primary or a streaming standby"
    )]
    ReplayPositionUnknown { position: String },

    #[error(
        "Stop position {stop} is past the source's current WAL position {current}: a read ends only at a position \
         the source has written; read the stop position from the source"
    )]
    StopAhead { stop: String, current: String },

    #[error("Replication slot {slot} is in use by process {pid}; it was not released within {waited_ms} ms")]
    SlotInUse { slot: String, pid: String, waited_ms: u128 },

    #[error("Standby status task stopped: {message}")]
    StatusTask { message: String },

    #[error(
        "Relation {table} has kind `{kind}`, which a snapshot cannot read; only tables and their partitions hold rows"
    )]
    UnsupportedRelation { table: String, kind: String },

    #[error("Invalid TLS settings: {message}")]
    TlsConfig { message: String },

    #[error("Table {table} does not exist; a renamed table is read under its new name")]
    TableNotFound { table: String },

    #[error("Table {table} is not in publication {publication}")]
    TableNotPublished { table: String, publication: String },

    #[error("Column {column} of table {table} has type OID {type_oid}, which the type catalog does not hold")]
    UnknownType {
        table: String,
        column: String,
        type_oid: u32,
    },

    #[error("Replication stream protocol error at {lsn}: {message}")]
    Protocol { lsn: String, message: String },

    #[error("Malformed Relation message: {message}")]
    MalformedRelation { message: String },

    #[error(
        "Row identity column {column} of table {table} is generated: a snapshot reads the columns pgoutput sends, \
         which leave it out, and pages by the key"
    )]
    SnapshotKeyColumn { table: String, column: String },

    #[error(
        "Table {table} was dropped and created again during the snapshot of a chunk, so its batches so far hold \
         another table's rows; take a new snapshot of it"
    )]
    SnapshotTableReplaced { table: String },

    #[error(
        "The definition of table {table} changed while a snapshot page was read, so its rows may not match the \
         columns they were decoded with; read the chunk again"
    )]
    SnapshotDefinitionChanged { table: String },

    #[error("Malformed COPY row in a snapshot of table {table}: {message}")]
    MalformedSnapshotRow { table: String, message: String },

    #[error("System clock is out of range: {message}")]
    Clock { message: String },

    #[error("Replication stream ended before reaching stop position {stop}")]
    StreamEnded { stop: String },

    #[error(
        "Replication stream sent nothing for {seconds} seconds after {position}, though asked for a reply every \
         second: the connection is dead"
    )]
    StreamSilent { seconds: u64, position: String },

    #[error("Invalid Postgres LSN `{text}`: expected two hexadecimal numbers separated by `/`")]
    InvalidLsn { text: String },
}

/// tokio-postgres displays a server error as `db error`; the server's message and code are what say what failed
fn describe_postgres_error(err: &tokio_postgres::Error) -> String {
    match err.as_db_error() {
        Some(db) => format!("{db} (SQLSTATE {})", db.code().code()),
        None => match std::error::Error::source(err) {
            Some(source) => format!("{err}: {source}"),
            None => err.to_string(),
        },
    }
}
