use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{BufMut, Bytes, BytesMut};
use futures_util::future::OptionFuture;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use postgres_replication::protocol::{
    LogicalReplicationMessage, RelationBody, ReplicaIdentity, ReplicationMessage, TupleData,
};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_postgres::config::ReplicationMode;
use tokio_postgres::{Client, Config, CopyBothDuplex};

use super::Lsn;
use super::session::{
    CLOSE_TIMEOUT, GeneratedColumns, Polled, Relation as CatalogRelation, check_publication, check_slot_plugin,
    connect, disconnect, parse_config, poll_until, query_lsn, quote_identifier, quote_literal, read_generated_columns,
    read_identity, read_table_oids, read_type_catalog, simple_query,
};
use super::table::{Relation, RowChange, TableBuffer, Tuple};
use super::types::TypeCatalog;
use cdcx_core::{
    AlteredValues, BatchSize, BatchStream, ChangeBatch, Failure, Operation, ReadTally, RelationMap, TableRef,
};

use crate::{Error, LOG_TARGET, Result};
use cdcx_core::Error as CoreError;

/// Microseconds between the Unix epoch and the Postgres epoch (2000-01-01).
const POSTGRES_EPOCH_OFFSET_MICROS: i64 = 946_684_800_000_000;
/// How often the status task reports the stored position and asks for the server's WAL position, which ends an
/// idle read; well inside the default `wal_sender_timeout` of 60 seconds.
const STATUS_INTERVAL: Duration = Duration::from_secs(1);
/// How long the stream may stay silent before the read fails: the status task asks for a reply every
/// `STATUS_INTERVAL`, so a live server answers well within it, and only a dead connection stays silent this long.
/// It matches the server's default `wal_sender_timeout`, after which the server gives up on a silent reader too.
const INACTIVITY_TIMEOUT: Duration = Duration::from_secs(60);
const STANDBY_STATUS_UPDATE_TAG: u8 = b'r';

type ReplicationSink = SplitSink<CopyBothDuplex<Bytes>, Bytes>;
type ReplicationSource = SplitStream<CopyBothDuplex<Bytes>>;

/// What to read from a Postgres replication slot.
#[derive(Debug, Clone)]
pub struct ReadOptions {
    /// a logical replication slot using the pgoutput plugin, as `prepare` makes it
    pub slot: String,
    /// the publication that lists `tables`, created by the owner of the tables
    pub publication: String,
    pub tables: Vec<TableRef>,
    /// resume position: transactions that committed before it are not read again
    pub start: Lsn,
    /// the read ends once every transaction that committed before it was read
    pub stop: Lsn,
    /// the position the caller has stored; the slot is confirmed up to it and never further
    pub stored: Option<Lsn>,
    /// rows buffered across tables before the reader yields batches
    pub batch_rows: usize,
    /// value bytes buffered across tables before the reader yields batches, at most `MAX_BATCH_BYTES`
    pub batch_bytes: usize,
    /// how long to wait for the slot when another session still holds it
    pub slot_wait: Duration,
}

/// The primary's flushed WAL position for a bounded change read.
pub async fn current_position(connection: &str) -> Result<Lsn> {
    let config = parse_config(connection)?;
    let (client, task) = connect(&config).await?;
    let result = query_lsn(&client, "SELECT pg_current_wal_flush_lsn()::text").await;
    disconnect(client, task).await;
    result
}

/// The replication slot to inspect.
#[derive(Debug, Clone)]
pub struct SlotHealthOptions {
    pub slot: String,
}

/// The server's current view of a slot and the WAL it retains.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotHealth {
    /// Logical decoding plugin, if this is a logical slot.
    pub plugin: Option<String>,
    pub active: bool,
    pub restart_lsn: Option<Lsn>,
    pub confirmed_flush_lsn: Option<Lsn>,
    pub wal_status: Option<String>,
    /// The server's remaining WAL budget before the slot risks being lost; may be negative.
    pub safe_wal_size: Option<i64>,
    /// Bytes between the restart LSN and the current WAL position, if both are known.
    pub retained_wal_bytes: Option<u64>,
    pub invalidation_reason: Option<String>,
}

/// Inspects the slot without acquiring it or acknowledging WAL. A missing slot returns `None`.
pub async fn slot_health(connection: &str, options: &SlotHealthOptions) -> Result<Option<SlotHealth>> {
    let config = parse_config(connection)?;
    let (client, task) = connect(&config).await?;
    let result = read_slot_health(&client, &options.slot).await;
    disconnect(client, task).await;
    result
}

/// `invalidation_reason` was added in Postgres 17. Looking it up in the row as JSON also works on older servers.
fn slot_query(slot: &str, columns: &str) -> String {
    format!(
        "SELECT {columns}, to_jsonb(s) ->> 'invalidation_reason' FROM pg_replication_slots s WHERE slot_name = {}",
        quote_literal(slot)
    )
}

async fn read_slot_health(client: &Client, slot: &str) -> Result<Option<SlotHealth>> {
    let query = slot_query(
        slot,
        "plugin, active::text, restart_lsn::text, confirmed_flush_lsn::text, wal_status, \
         safe_wal_size::text, \
         (CASE WHEN pg_is_in_recovery() THEN greatest(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn()) \
         ELSE pg_current_wal_lsn() END)::text",
    );
    let Some(row) = simple_query(client, &query).await?.into_iter().next() else {
        return Ok(None);
    };
    let unexpected = |message: &str| CoreError::UnexpectedResult {
        query: query.clone(),
        message: message.to_owned(),
    };
    let [
        plugin,
        Some(active),
        restart,
        confirmed,
        wal_status,
        safe,
        current,
        invalidation_reason,
    ] = <[Option<String>; 8]>::try_from(row).map_err(|_| unexpected("expected eight slot health columns"))?
    else {
        return Err(unexpected("expected slot activity status").into());
    };
    let active = active.parse().map_err(|_| unexpected("invalid slot activity status"))?;
    let restart_lsn: Option<Lsn> = restart.as_deref().map(str::parse).transpose()?;
    let confirmed_flush_lsn = confirmed.as_deref().map(str::parse).transpose()?;
    let safe_wal_size = safe
        .as_deref()
        .map(str::parse)
        .transpose()
        .map_err(|_| unexpected("invalid safe WAL size"))?;
    let current_lsn: Option<Lsn> = current.as_deref().map(str::parse).transpose()?;
    let retained_wal_bytes = restart_lsn
        .zip(current_lsn)
        .map(|(restart, current)| current.as_u64().saturating_sub(restart.as_u64()));
    Ok(Some(SlotHealth {
        plugin,
        active,
        restart_lsn,
        confirmed_flush_lsn,
        wal_status,
        safe_wal_size,
        retained_wal_bytes,
        invalidation_reason,
    }))
}

/// Checks the slot and the publication, and reads the requested tables' OIDs and the type catalog, on a plain
/// connection that closes after.
/// What a read checks and reads of the source before it starts.
struct Source {
    oids: HashMap<u64, TableRef>,
    catalog: TypeCatalog,
    generated: HashMap<TableRef, GeneratedColumns>,
    generated_published: bool,
}

async fn check_source(config: &Config, options: &ReadOptions) -> Result<Source> {
    let (client, task) = connect(config).await?;
    let checked = async {
        check_slot(&client, options).await?;
        // a start past the end of the WAL would skip the changes the source writes until it gets there
        let current = query_lsn(&client, "SELECT pg_current_wal_lsn()::text").await?;
        if options.start > current {
            return Err(Error::StartAhead {
                start: options.start.to_string(),
                current: current.to_string(),
            });
        }
        // the stream reaches a stop past the end of the WAL only once the source writes up to it, which on an idle
        // source never happens, so the read would never end
        if options.stop > current {
            return Err(Error::StopAhead {
                stop: options.stop.to_string(),
                current: current.to_string(),
            });
        }
        let oids = read_table_oids(&client, &options.tables).await?;
        let generated_published = check_publication(&client, &options.publication, &options.tables).await?;
        // every change a read returns was written before it started, so the catalog now names every generated
        // column a change can hold but one dropped or renamed since
        let mut generated = HashMap::with_capacity(options.tables.len());
        for table in &options.tables {
            generated.insert(table.clone(), read_generated_columns(&client, table).await?);
        }
        Ok(Source {
            oids,
            catalog: read_type_catalog(&client).await?,
            generated,
            generated_published,
        })
    }
    .await;
    disconnect(client, task).await;
    checked
}

async fn start_stream(client: &Client, options: &ReadOptions) -> Result<CopyBothDuplex<Bytes>> {
    let query = format!(
        r#"START_REPLICATION SLOT {} LOGICAL {} ("proto_version" '1', "publication_names" {})"#,
        quote_identifier(&options.slot),
        options.start,
        quote_literal(&quote_identifier(&options.publication)),
    );
    client
        .copy_both_simple::<Bytes>(&query)
        .await
        .map_err(|source| Error::Postgres {
            context: format!("starting replication from slot {}", options.slot),
            source,
        })
}

/// One table's buffered rows, and the position a read resumes from to read them all again.
struct Buffered {
    resume: Lsn,
    rows: TableBuffer,
}

/// Reads the changes of a Postgres replication slot between two positions as Arrow batches.
pub struct PostgresReader {
    stream: Option<ReplicationSource>,
    /// the replication connection's task, until the read closed it
    connection: Option<JoinHandle<()>>,
    status: Option<JoinHandle<Result<()>>>,
    options: ReadOptions,
    /// a plain connection's settings, for reading the current catalog
    config: Config,
    /// the plain connection the current catalog is read on, opened when a Relation message first needs it
    catalog_session: Option<(Client, JoinHandle<()>)>,
    catalog: TypeCatalog,
    /// whether the catalog was read again for a type the one read at the start lacked
    catalog_reread: bool,
    /// each requested table's generated columns, which the read leaves out, as a snapshot does
    generated: HashMap<TableRef, GeneratedColumns>,
    /// whether the publication publishes generated columns, so they are in the rows
    generated_published: bool,
    /// the types pgoutput announced by name before a Relation message that uses them
    types: HashMap<u32, Arc<str>>,
    relations: RelationMap<Relation>,
    buffers: BTreeMap<TableRef, Buffered>,
    buffered_rows: usize,
    buffered_bytes: usize,
    pending: VecDeque<ChangeBatch<Lsn>>,
    transaction: Option<Transaction>,
    position: Lsn,
    stopping: bool,
    failure: Failure,
    /// what the read yielded, for the summary logged when it ends
    tally: ReadTally,
    /// values read as null because no Arrow value holds them, for one warning per table, column and reason at the end
    altered: AlteredValues,
    /// per table, the deletes and key changes whose old key lacked the table's key, which the read passed over
    unkeyed: BTreeMap<TableRef, u64>,
    /// rows of each table read without a row identity, since the identity names a column its rows then lacked
    unidentified: BTreeMap<TableRef, u64>,
}

#[derive(Debug, Clone, Copy)]
struct Transaction {
    commit_timestamp_nanos: i64,
}

impl PostgresReader {
    /// Checks the slot and publication, reads the type catalog, then starts streaming from `options.start`.
    pub async fn start(connection: &str, options: ReadOptions) -> Result<Self> {
        if options.start > options.stop {
            return Err(Error::Core(CoreError::InvalidRange {
                start: options.start.to_string(),
                stop: options.stop.to_string(),
            }));
        }
        if let Some(stored) = options.stored.filter(|&stored| stored > options.start) {
            return Err(Error::Core(CoreError::StoredAhead {
                stored: stored.to_string(),
                start: options.start.to_string(),
            }));
        }
        BatchSize {
            rows: options.batch_rows,
            bytes: options.batch_bytes,
        }
        .check()?;
        let config = parse_config(connection)?;
        let Source {
            oids,
            catalog,
            generated,
            generated_published,
        } = check_source(&config, &options).await?;
        // the replication connection runs nothing but the stream: a query that opens a published table there would
        // leave its current definition cached in the walsender, which decoding would then apply to older rows
        let mut replication = config.clone();
        replication.replication_mode(ReplicationMode::Logical);
        let (client, task) = connect(&replication).await?;
        let stream = match start_stream(&client, &options).await {
            Ok(stream) => stream,
            Err(err) => {
                disconnect(client, task).await;
                return Err(err);
            }
        };
        let stored = options.stored.map_or(0, Lsn::as_u64);
        let (mut sink, stream) = stream.split();
        // the first status goes out before any reading, so even the shortest read confirms the stored position
        let status = match encode_status(stored) {
            Ok(status) => status,
            Err(err) => {
                disconnect(client, task).await;
                return Err(err);
            }
        };
        if let Err(source) = sink.send(status).await {
            disconnect(client, task).await;
            return Err(Error::Postgres {
                context: "sending standby status".to_owned(),
                source,
            });
        }
        tracing::info!(
            target: LOG_TARGET,
            slot = %options.slot,
            publication = %options.publication,
            start = %options.start,
            stop = %options.stop,
            tables = options.tables.len(),
            "Read started"
        );
        Ok(Self {
            stream: Some(stream),
            connection: Some(task),
            status: Some(tokio::spawn(send_status(sink, stored))),
            config,
            catalog_session: None,
            catalog,
            catalog_reread: false,
            generated,
            generated_published,
            types: HashMap::new(),
            position: options.start,
            options,
            relations: RelationMap::new(oids),
            buffers: BTreeMap::new(),
            buffered_rows: 0,
            buffered_bytes: 0,
            pending: VecDeque::new(),
            transaction: None,
            stopping: false,
            failure: Failure::default(),
            tally: ReadTally::start(),
            altered: AlteredValues::default(),
            unkeyed: BTreeMap::new(),
            unidentified: BTreeMap::new(),
        })
    }

    /// The position to resume from: every transaction that committed before it was yielded.
    pub fn position(&self) -> Lsn {
        self.position
    }

    /// The plain connection to read the current catalog on, opened once and kept until the read ends, rather than
    /// one connection for each Relation message.
    async fn catalog_client(&mut self) -> Result<&Client> {
        let (client, _) = match self.catalog_session {
            Some(ref session) => session,
            None => self.catalog_session.insert(connect(&self.config).await?),
        };
        Ok(client)
    }

    /// The row identity's columns a Relation message stands for: under a default or index identity, the columns it
    /// flags, none for a table that had no primary key when the change was written. A table that logs full old rows
    /// flags every column and one that logs none flags none, so its identity is read from the current catalog. A
    /// table without one is read as rows without an identity.
    async fn read_relation_key(&mut self, body: &RelationBody) -> Result<Vec<String>> {
        Ok(match body.replica_identity() {
            ReplicaIdentity::Default | ReplicaIdentity::Index => Relation::flagged_key(body)?,
            ReplicaIdentity::Full | ReplicaIdentity::Nothing => {
                read_identity(self.catalog_client().await?, &CatalogRelation::Oid(body.rel_id()))
                    .await?
                    .into_iter()
                    .map(|(name, _)| name)
                    .collect()
            }
        })
    }

    /// Releases the connections of a read that failed.
    fn release(&mut self) {
        if let Some((_, task)) = self.catalog_session.take() {
            task.abort();
        }
        self.stream = None;
        if let Some(status) = self.status.take() {
            status.abort();
        }
        if let Some(connection) = self.connection.take() {
            connection.abort();
        }
    }

    async fn read_next_batch(&mut self) -> Result<Option<ChangeBatch<Lsn>>> {
        loop {
            if let Some(batch) = self.pending.pop_front() {
                return Ok(Some(batch));
            }
            if self.stopping {
                // cleared once closed, so a call cancelled while closing closes again, and a later call returns
                // `None` without ending the read again
                self.close().await;
                self.stopping = false;
                cdcx_core::warn_altered!(LOG_TARGET, self.altered);
                for (table, count) in &self.unkeyed {
                    tracing::warn!(
                        target: LOG_TARGET,
                        %table,
                        changes = count,
                        "Deletes or key changes from a partition whose replica identity is not its table's key \
                         carried no key of the table, so they were not read; take a new snapshot of the table to \
                         remove the rows they deleted"
                    );
                }
                for (table, count) in &self.unidentified {
                    tracing::warn!(
                        target: LOG_TARGET,
                        %table,
                        rows = count,
                        "Changes written before the table's row identity named a column they lack, as one renamed or \
                         added to the key since, were read without a row identity, as which columns identified a row \
                         then is unknown; append them, or take a new snapshot of the table"
                    );
                }
                tracing::info!(
                    target: LOG_TARGET,
                    slot = %self.options.slot,
                    position = %self.position,
                    batches = self.tally.batches(),
                    rows = self.tally.rows(),
                    bytes = self.tally.bytes(),
                    elapsed_ms = self.tally.elapsed().as_millis(),
                    "Read ended"
                );
                return Ok(None);
            }
            let Some(stream) = self.stream.as_mut() else {
                return Ok(None);
            };
            let message = tokio::select! {
                message = tokio::time::timeout(INACTIVITY_TIMEOUT, stream.next()) => {
                    message.map_err(|_| Error::StreamSilent {
                        seconds: INACTIVITY_TIMEOUT.as_secs(),
                        position: self.position.to_string(),
                    })?
                }
                Some(result) = OptionFuture::from(self.status.as_mut()) => {
                    self.status = None;
                    return Err(match result {
                        Ok(Err(err)) => err,
                        Ok(Ok(())) => Error::StatusTask { message: "ended before the read".to_owned() },
                        Err(join) => Error::StatusTask { message: join.to_string() },
                    });
                }
            };
            let bytes = match message {
                None => {
                    return Err(Error::StreamEnded {
                        stop: self.options.stop.to_string(),
                    });
                }
                Some(Err(source)) => {
                    return Err(Error::Postgres {
                        context: "reading the replication stream".to_owned(),
                        source,
                    });
                }
                Some(Ok(bytes)) => bytes,
            };
            match decode_message(&bytes, self.position)? {
                ReplicationMessage::PrimaryKeepAlive(keepalive) => {
                    // the server has sent every transaction that committed before the WAL position it reports
                    if self.transaction.is_none() && Lsn::from(keepalive.wal_end()) >= self.options.stop {
                        self.stop()?;
                    }
                }
                ReplicationMessage::XLogData(data) => {
                    let lsn = data.wal_start();
                    self.handle_message(lsn, data.into_data()).await?;
                }
                _ => {
                    return Err(Error::Protocol {
                        lsn: self.position.to_string(),
                        message: "unknown replication message".to_owned(),
                    });
                }
            }
        }
    }

    async fn handle_message(&mut self, lsn: u64, message: LogicalReplicationMessage) -> Result<()> {
        match message {
            LogicalReplicationMessage::Begin(begin) => {
                // a transaction that commits at or after stop belongs to the next read
                if Lsn::from(begin.final_lsn()) >= self.options.stop {
                    return self.stop();
                }
                let commit_timestamp_nanos =
                    convert_postgres_micros_to_unix_nanos(begin.timestamp()).ok_or_else(|| Error::Protocol {
                        lsn: Lsn::from(lsn).to_string(),
                        message: "commit timestamp out of range".to_owned(),
                    })?;
                self.transaction = Some(Transaction { commit_timestamp_nanos });
            }
            LogicalReplicationMessage::Commit(commit) => {
                self.transaction = None;
                self.position = Lsn::from(commit.end_lsn());
            }
            LogicalReplicationMessage::Relation(body) => {
                let announced = Relation::table_of(&body)?;
                let Some(table) = self.relations.resolve(u64::from(body.rel_id()), &announced)? else {
                    return Ok(());
                };
                let generated = self.generated.get(&table).cloned().unwrap_or_default();
                let left_out = match self.generated_published {
                    true => generated.names,
                    false => HashSet::new(),
                };
                let relation = match Relation::from_body(
                    table.clone(),
                    &body,
                    &self.catalog,
                    &HashMap::new(),
                    &left_out,
                ) {
                    // a type committed a moment before the read started can be missing from the catalog read at its
                    // start, as a commit is in the WAL before it is visible; one that is not in the current catalog
                    // either was dropped since the change was written. every change of the read was committed before
                    // it started, so one catalog read after the start holds every type the read can meet
                    Err(Error::UnknownType { .. }) => {
                        if !self.catalog_reread {
                            tracing::debug!(target: LOG_TARGET, %table, "Reading the type catalog again for a type it lacked");
                            self.catalog = read_type_catalog(self.catalog_client().await?).await?;
                            self.catalog_reread = true;
                        }
                        Relation::from_body(table.clone(), &body, &self.catalog, &self.types, &left_out)?
                    }
                    resolved => resolved?,
                };
                // a key holding a generated column is logged without it, only part of the key
                let key = match generated.keyed {
                    true => Vec::new(),
                    false => self.read_relation_key(&body).await?,
                };
                let relation = Arc::new(relation.with_change_key(&key));
                // a changed table definition starts a new batch with the new schema
                if self
                    .buffers
                    .get(&table)
                    .is_some_and(|buffered| **buffered.rows.relation() != *relation)
                {
                    tracing::info!(
                        target: LOG_TARGET,
                        %table,
                        lsn = %Lsn::from(lsn),
                        "Table definition changed, starting a new batch"
                    );
                    self.flush_table(&table)?;
                }
                self.relations.announce(u64::from(body.rel_id()), relation);
            }
            LogicalReplicationMessage::Insert(insert) => {
                self.append(
                    insert.rel_id(),
                    lsn,
                    Operation::Insert,
                    Tuple::Row(insert.tuple().tuple_data()),
                    None,
                )?;
            }
            LogicalReplicationMessage::Update(update) => {
                let old = update.old_tuple().map(|old| old.tuple_data());
                // a changed key arrives as the old key, or as the old row when the table logs full rows: the old
                // row is gone
                let moved = match (update.key_tuple(), old) {
                    (Some(key), _) => Some(Tuple::Key(key.tuple_data())),
                    (None, Some(old)) => self
                        .relations
                        .get(u64::from(update.rel_id()), Lsn::from(lsn))?
                        .filter(|relation| relation.moves_row(old, update.new_tuple().tuple_data()))
                        .map(|_| Tuple::Row(old)),
                    (None, None) => None,
                };
                if let Some(moved) = moved {
                    self.append(update.rel_id(), lsn, Operation::Delete, moved, None)?;
                }
                self.append(
                    update.rel_id(),
                    lsn,
                    Operation::Update,
                    Tuple::Row(update.new_tuple().tuple_data()),
                    old,
                )?;
            }
            LogicalReplicationMessage::Delete(delete) => {
                let tuple = match (delete.key_tuple(), delete.old_tuple()) {
                    (Some(key), _) => Tuple::Key(key.tuple_data()),
                    (None, Some(old)) => Tuple::Row(old.tuple_data()),
                    (None, None) => {
                        return Err(Error::Protocol {
                            lsn: Lsn::from(lsn).to_string(),
                            message: "delete without key or old row".to_owned(),
                        });
                    }
                };
                self.append(delete.rel_id(), lsn, Operation::Delete, tuple, None)?;
            }
            LogicalReplicationMessage::Truncate(truncate) => {
                for rel_id in truncate.rel_ids() {
                    let Some(relation) = self.relations.get(u64::from(*rel_id), Lsn::from(lsn))? else {
                        continue;
                    };
                    tracing::info!(target: LOG_TARGET, table = %relation.table, lsn = %Lsn::from(lsn), "Read a truncate");
                    let nulls: Vec<TupleData> = (0..relation.tuple_len()).map(|_| TupleData::Null).collect();
                    self.append(*rel_id, lsn, Operation::Truncate, Tuple::Row(&nulls), None)?;
                }
            }
            LogicalReplicationMessage::Type(body) => {
                let name = |part: std::io::Result<&str>| {
                    part.map(str::to_owned).map_err(|e| Error::Protocol {
                        lsn: Lsn::from(lsn).to_string(),
                        message: format!("invalid type name in a Type message: {e}"),
                    })
                };
                // the bare name, as the catalog names the types it holds
                self.types.insert(body.id(), name(body.name())?.into());
            }
            LogicalReplicationMessage::Origin(_) => {}
            _ => {
                return Err(Error::Protocol {
                    lsn: Lsn::from(lsn).to_string(),
                    message: "unexpected pgoutput message for protocol version 1".to_owned(),
                });
            }
        }
        Ok(())
    }

    fn append(
        &mut self,
        rel_id: u32,
        lsn: u64,
        operation: Operation,
        tuple: Tuple<'_>,
        old_tuple: Option<&[TupleData]>,
    ) -> Result<()> {
        let Some(relation) = self.relations.get(u64::from(rel_id), Lsn::from(lsn))? else {
            return Ok(());
        };
        let transaction = self.transaction.ok_or_else(|| Error::Protocol {
            lsn: Lsn::from(lsn).to_string(),
            message: "row change outside a transaction".to_owned(),
        })?;
        // a partition whose replica identity is not its table's key logs its own key's columns under the root, so
        // the table's key columns are NULL: no row of the table can be named, and the stream holds nothing more
        if let Tuple::Key(key) = tuple
            && relation.lacks_key(key)
        {
            *self.unkeyed.entry(relation.table.clone()).or_default() += 1;
            return Ok(());
        }
        if relation.identity_unknown() && operation != Operation::Truncate {
            *self.unidentified.entry(relation.table.clone()).or_default() += 1;
        }
        let position = self.position;
        let buffer = &mut self
            .buffers
            .entry(relation.table.clone())
            .or_insert_with(|| Buffered {
                resume: position,
                rows: TableBuffer::new(Arc::clone(&relation)),
            })
            .rows;
        let bytes_before = buffer.bytes();
        buffer.append(RowChange {
            operation,
            tuple,
            old_tuple,
            commit_timestamp_nanos: transaction.commit_timestamp_nanos,
            lsn,
        })?;
        self.buffered_rows += 1;
        self.buffered_bytes += buffer.bytes() - bytes_before;
        if self.buffered_rows >= self.options.batch_rows || self.buffered_bytes >= self.options.batch_bytes {
            self.flush_all()?;
        }
        Ok(())
    }

    /// Yields one table's rows; the other tables keep theirs, so the batch resumes no later than they do.
    fn flush_table(&mut self, table: &TableRef) -> Result<()> {
        if let Some(buffered) = self.buffers.remove(table) {
            self.buffered_rows -= buffered.rows.len();
            self.buffered_bytes -= buffered.rows.bytes();
            let resume = self
                .buffers
                .values()
                .map(|other| other.resume)
                .fold(self.position, Lsn::min);
            self.pending.push_back(buffered.rows.finish(resume, &mut self.altered)?);
        }
        Ok(())
    }

    /// Yields every table's rows, in table order. A batch's position is where a read resumes without losing a row
    /// of the batches after it: the earliest position a later batch's rows resume from, or the current position
    /// for the last.
    fn flush_all(&mut self) -> Result<()> {
        let buffered: Vec<Buffered> = std::mem::take(&mut self.buffers).into_values().collect();
        let mut resume = self.position;
        let mut batches = Vec::with_capacity(buffered.len());
        for buffered in buffered.into_iter().rev() {
            batches.push(buffered.rows.finish(resume, &mut self.altered)?);
            resume = resume.min(buffered.resume);
        }
        self.pending.extend(batches.into_iter().rev());
        self.buffered_rows = 0;
        self.buffered_bytes = 0;
        Ok(())
    }

    /// Ends the read at the stop position: what is buffered is yielded, then the connection closes.
    fn stop(&mut self) -> Result<()> {
        self.position = self.position.max(self.options.stop);
        self.transaction = None;
        self.stopping = true;
        self.flush_all()
    }

    /// Closes the replication connection and waits until it is closed, so the slot is free for the next read.
    async fn close(&mut self) {
        // dropping both halves of the stream ends copy-both; with the client gone too, the connection terminates
        if let Some(status) = self.status.take() {
            status.abort();
            let _ = status.await;
        }
        self.stream = None;
        if let Some(mut connection) = self.connection.take()
            && tokio::time::timeout(CLOSE_TIMEOUT, &mut connection).await.is_err()
        {
            // the slot stays active until the server sees the socket close, so the next read may wait for it
            tracing::warn!(
                target: LOG_TARGET,
                slot = %self.options.slot,
                timeout_ms = CLOSE_TIMEOUT.as_millis(),
                "Replication connection did not close in time, stopping it"
            );
            connection.abort();
        }
        if let Some((client, task)) = self.catalog_session.take() {
            disconnect(client, task).await;
        }
    }
}

impl BatchStream for PostgresReader {
    type Position = Lsn;
    type Error = Error;

    /// The next batch, or `None` once the read reached its stop position. After an error the read is over: every
    /// later call fails too, since rows buffered with the failed one are gone.
    async fn next_batch(&mut self) -> Result<Option<ChangeBatch<Lsn>>> {
        self.failure.check(|| CoreError::ReadFailed)?;
        let next = self.read_next_batch().await;
        if self.failure.record(&next) {
            self.release();
        }
        if let Ok(Some(batch)) = &next {
            self.tally.count(batch);
            tracing::debug!(
                target: LOG_TARGET,
                table = %batch.table(),
                rows = batch.batch().num_rows(),
                position = %batch.position(),
                "Yielded a batch"
            );
        }
        next
    }
}

impl Drop for PostgresReader {
    fn drop(&mut self) {
        if let Some((_, task)) = &self.catalog_session {
            task.abort();
        }
        if let Some(status) = &self.status {
            status.abort();
        }
        if let Some(connection) = &self.connection {
            connection.abort();
        }
    }
}

/// Reports the stored position (an invalid, zero position confirms nothing) and asks for a reply, every
/// interval after the first status, for as long as the read lasts.
async fn send_status(mut sink: ReplicationSink, stored: u64) -> Result<()> {
    let mut timer = tokio::time::interval_at(Instant::now() + STATUS_INTERVAL, STATUS_INTERVAL);
    timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        timer.tick().await;
        sink.send(encode_status(stored)?)
            .await
            .map_err(|source| Error::Postgres {
                context: "sending standby status".to_owned(),
                source,
            })?;
    }
}

/// A standby status update: written, flushed and applied positions, the client's clock and a request to reply.
fn encode_status(stored: u64) -> Result<Bytes> {
    let mut buf = BytesMut::with_capacity(34);
    buf.put_u8(STANDBY_STATUS_UPDATE_TAG);
    buf.put_u64(stored);
    buf.put_u64(stored);
    buf.put_u64(stored);
    buf.put_i64(convert_clock_to_postgres_micros(SystemTime::now())?);
    // a reply makes the server report its WAL position, which ends a read over idle tables
    buf.put_u8(1);
    Ok(buf.freeze())
}

fn decode_message(bytes: &Bytes, position: Lsn) -> Result<ReplicationMessage<LogicalReplicationMessage>> {
    let protocol = |message: String| Error::Protocol {
        lsn: position.to_string(),
        message,
    };
    match ReplicationMessage::parse(bytes).map_err(|e| protocol(format!("undecodable replication message: {e}")))? {
        ReplicationMessage::XLogData(body) => {
            let body = body
                .map_data(|data| LogicalReplicationMessage::parse(&data))
                .map_err(|e| protocol(format!("undecodable pgoutput message: {e}")))?;
            Ok(ReplicationMessage::XLogData(body))
        }
        ReplicationMessage::PrimaryKeepAlive(body) => Ok(ReplicationMessage::PrimaryKeepAlive(body)),
        _ => Err(protocol("unknown replication message".to_owned())),
    }
}

async fn check_slot(client: &Client, options: &ReadOptions) -> Result<()> {
    // `wal_status` is `lost` for a slot invalidated for any cause.
    let query = slot_query(
        &options.slot,
        "plugin, confirmed_flush_lsn::text, active_pid::text, wal_status",
    );
    let confirmed = poll_until(
        options.slot_wait,
        || async {
            let rows = simple_query(client, &query).await?;
            let row = rows.into_iter().next().ok_or_else(|| Error::SlotNotFound {
                slot: options.slot.clone(),
            })?;
            let mut row = row.into_iter();
            check_slot_plugin(&options.slot, row.next().flatten().as_deref())?;
            let confirmed = row.next().flatten();
            let active = row.next().flatten();
            if row.next().flatten().as_deref() == Some("lost") {
                return Err(Error::SlotInvalidated {
                    slot: options.slot.clone(),
                    reason: row.next().flatten(),
                });
            }
            // a previous session releases the slot only once it has exited
            Ok(match active {
                None => Polled::Done(confirmed),
                Some(pid) => Polled::Waiting(pid),
            })
        },
        |pid| {
            tracing::info!(
                target: LOG_TARGET,
                slot = %options.slot,
                %pid,
                slot_wait_ms = options.slot_wait.as_millis(),
                "Waiting for another session to release the slot"
            );
        },
        |pid, waited| Error::SlotInUse {
            slot: options.slot.clone(),
            pid,
            waited_ms: waited.as_millis(),
        },
    )
    .await?;
    // a slot that has not confirmed anything yet streams from wherever it was created
    if let Some(confirmed) = confirmed {
        let confirmed: Lsn = confirmed.parse()?;
        if confirmed > options.start {
            return Err(Error::PositionGap {
                slot: options.slot.clone(),
                confirmed: confirmed.to_string(),
                start: options.start.to_string(),
            });
        }
    }
    Ok(())
}

fn convert_postgres_micros_to_unix_nanos(micros: i64) -> Option<i64> {
    micros.checked_add(POSTGRES_EPOCH_OFFSET_MICROS)?.checked_mul(1_000)
}

/// A clock reading in microseconds since the Postgres epoch, as a standby status reports it.
fn convert_clock_to_postgres_micros(now: SystemTime) -> Result<i64> {
    let since_unix = now
        .duration_since(UNIX_EPOCH)
        .map_err(|e| Error::Clock { message: e.to_string() })?;
    let unix_micros = i64::try_from(since_unix.as_micros()).map_err(|e| Error::Clock { message: e.to_string() })?;
    Ok(unix_micros - POSTGRES_EPOCH_OFFSET_MICROS)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn converts_the_clock_to_the_postgres_epoch_and_fails_before_the_unix_epoch() {
        assert_eq!(
            convert_clock_to_postgres_micros(UNIX_EPOCH).unwrap(),
            -POSTGRES_EPOCH_OFFSET_MICROS
        );
        let err = convert_clock_to_postgres_micros(UNIX_EPOCH - Duration::from_secs(1)).unwrap_err();
        assert!(err.to_string().starts_with("System clock is out of range"), "{err}");
    }
}
