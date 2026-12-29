use std::collections::{BTreeMap, HashMap, VecDeque};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cdcx_core::{BatchSize, BatchStream, ChangeBatch, Error as CoreError, Failure, Operation, ReadTally, TableRef};
use futures_util::stream::{self, SelectAll, Stream, StreamExt};
use google_cloud_spanner::client::DatabaseClient;
use google_cloud_spanner::result::ResultSet;
use google_cloud_spanner::statement::Statement;
use google_cloud_spanner::types::{self, Type};
use serde_json::{Map, Value as Json};

use crate::catalog::{check_change_stream, check_dialect, read_columns, read_key};
use crate::lineage::{Lineage, Token, describe};
use crate::record::{ChangeRecord, DataChange, RecordColumn, decode_change_record};
use crate::session::{Connection, connect, read_current_time};
use crate::table::{Relation, RelationColumn, Row, TableBuffer};
use crate::types::SpannerType;
use crate::{Error, LOG_TARGET, Result, SpannerPosition};

/// How often an idle partition sends a heartbeat, which tells the read that it holds no change up to then.
const HEARTBEAT_MILLIS: i64 = 5_000;
/// How long a partition may send nothing, not even a heartbeat, before the read fails.
const SILENCE_TIMEOUT: Duration = Duration::from_secs(60);

/// What to read from a change stream.
#[derive(Debug, Clone)]
pub struct ReadOptions {
    /// the change stream, which must record whole rows (`value_capture_type` `NEW_ROW` or
    /// `NEW_ROW_AND_OLD_VALUES`) of every requested table
    pub change_stream: String,
    /// the tables to read, each as its named schema (empty for the default one) and name
    pub tables: Vec<TableRef>,
    /// the changes committed after it are read
    pub start: SpannerPosition,
    /// the read ends once every change committed at or before it was read
    pub stop: SpannerPosition,
    /// rows buffered across tables before the reader yields batches
    pub batch_rows: usize,
    /// value bytes buffered across tables before the reader yields batches, at most `MAX_BATCH_BYTES`
    pub batch_bytes: usize,
}

/// The database's current time: a read that stops there reads every transaction committed before the call.
pub async fn current_position(connection: &Connection) -> Result<SpannerPosition> {
    let client = connect(connection).await?;
    read_current_time(&client).await
}

enum Event {
    Record(ChangeRecord),
    End,
    Failed(Error),
}

type PartitionStream = Pin<Box<dyn Stream<Item = (Token, Event)> + Send>>;

/// The order changes are yielded in: by commit timestamp, then by transaction, table and record, which orders the
/// changes of every key as they were committed and the rest the same way on every read.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ChangeKey {
    commit: SpannerPosition,
    transaction: String,
    table: String,
    record_sequence: String,
    partition: Token,
}

struct Buffered {
    /// the position a read resumes from to read this buffer's first row again
    resume: SpannerPosition,
    rows: TableBuffer,
}

/// Reads the changes of a Spanner change stream between two commit timestamps as Arrow batches.
///
/// Every partition of the stream is queried up to the stop, each child partition once all its parents ended, as
/// the change stream's lineage asks. Changes are yielded in commit timestamp order across partitions: a change is
/// held until every partition has sent everything up to its commit timestamp, which a heartbeat tells for an idle
/// one. The streams are polled only while the caller asks for a batch, so nothing runs between batches.
pub struct SpannerReader {
    client: DatabaseClient,
    options: ReadOptions,
    /// the requested tables, by the name change records give them
    requested: HashMap<String, TableRef>,
    lineage: Lineage,
    streams: SelectAll<PartitionStream>,
    /// received changes of requested tables, held until every partition has passed their commit timestamp
    received: BTreeMap<ChangeKey, DataChange>,
    /// each table's last relation, with the column types of the record it came from
    relations: HashMap<TableRef, (Vec<RecordColumn>, Arc<Relation>)>,
    buffers: BTreeMap<TableRef, Buffered>,
    buffered_rows: usize,
    buffered_bytes: usize,
    pending: VecDeque<ChangeBatch<SpannerPosition>>,
    /// where the read resumes: every change committed at or before it was buffered
    position: SpannerPosition,
    stopping: bool,
    failure: Failure,
    /// what the read yielded, for the summary logged when it ends
    tally: ReadTally,
    /// whether the read logged its end, which it reaches once though later calls return `None` again
    ended: bool,
}

impl SpannerReader {
    /// Checks the database, the change stream and the requested tables, then queries the stream's root partition
    /// from `options.start`.
    pub async fn start(connection: &Connection, options: ReadOptions) -> Result<Self> {
        if options.start > options.stop {
            return Err(Error::Core(CoreError::InvalidRange {
                start: options.start.to_string(),
                stop: options.stop.to_string(),
            }));
        }
        BatchSize {
            rows: options.batch_rows,
            bytes: options.batch_bytes,
        }
        .check()?;
        check_stream_name(&options.change_stream)?;
        let client = connect(connection).await?;
        check_dialect(&client, &connection.database).await?;
        check_change_stream(&client, &options.change_stream, &options.tables).await?;
        for table in &options.tables {
            read_columns(&client, table).await?;
            read_key(&client, table).await?;
        }
        let current = read_current_time(&client).await?;
        if options.stop > current {
            return Err(Error::StopAhead {
                stop: options.stop.to_string(),
                current: current.to_string(),
            });
        }
        let requested = options
            .tables
            .iter()
            .map(|table| (table.to_string(), table.clone()))
            .collect();
        let mut reader = Self {
            client,
            requested,
            lineage: Lineage::new(options.start, options.stop),
            streams: SelectAll::new(),
            received: BTreeMap::new(),
            relations: HashMap::new(),
            buffers: BTreeMap::new(),
            buffered_rows: 0,
            buffered_bytes: 0,
            pending: VecDeque::new(),
            position: options.start,
            stopping: false,
            failure: Failure::default(),
            tally: ReadTally::start(),
            ended: false,
            options,
        };
        tracing::info!(
            target: LOG_TARGET,
            change_stream = %reader.options.change_stream,
            start = %reader.options.start,
            stop = %reader.options.stop,
            tables = reader.options.tables.len(),
            "Read started"
        );
        reader.open_ready()?;
        Ok(reader)
    }

    /// Once the read ended, the position the next read starts from: its stop. Before, it is where buffering has
    /// reached, ahead of what was yielded; a batch's own position is the one to resume from.
    pub fn position(&self) -> SpannerPosition {
        self.position
    }

    /// Queries each partition whose parents have all ended, from its start to the read's stop.
    fn open_ready(&mut self) -> Result<()> {
        for (token, start) in self.lineage.start_ready() {
            let statement = Statement::builder(format!(
                "SELECT ChangeRecord FROM READ_{}(start_timestamp => @start, end_timestamp => @stop, \
                 partition_token => @token, heartbeat_milliseconds => @heartbeat)",
                self.options.change_stream
            ))
            .add_typed_param("start", start.to_rfc3339()?, types::timestamp())
            .add_typed_param("stop", self.options.stop.to_rfc3339()?, types::timestamp())
            .add_typed_param("token", token.clone(), types::string())
            .add_typed_param("heartbeat", HEARTBEAT_MILLIS, types::int64())
            .build();
            tracing::debug!(target: LOG_TARGET, partition = %describe(&token), %start, "Querying a partition");
            self.streams
                .push(query_partition(self.client.clone(), statement, token));
        }
        Ok(())
    }

    async fn read_next_batch(&mut self) -> Result<Option<ChangeBatch<SpannerPosition>>> {
        // the time between batches, while the caller holds one, is not silence
        let resumed = Instant::now();
        loop {
            if let Some(batch) = self.pending.pop_front() {
                return Ok(Some(batch));
            }
            if self.stopping {
                self.streams = SelectAll::new();
                return Ok(None);
            }
            self.release()?;
            if !self.pending.is_empty() {
                continue;
            }
            if self.lineage.all_ended() {
                self.stop()?;
                continue;
            }
            self.lineage.check_orphans()?;
            self.lineage.check_silence(resumed, SILENCE_TIMEOUT)?;
            match tokio::time::timeout(SILENCE_TIMEOUT, self.streams.next()).await {
                Err(_) => self.lineage.check_silence(resumed, SILENCE_TIMEOUT)?,
                Ok(Some((token, event))) => self.handle(token, event)?,
                Ok(None) => self.lineage.check_orphans()?,
            }
        }
    }

    fn handle(&mut self, token: Token, event: Event) -> Result<()> {
        let record = match event {
            Event::Failed(err) => return Err(err),
            Event::End => return self.end(&token),
            Event::Record(record) => record,
        };
        let start = self.options.start;
        let mut through = start.before();
        for change in record.data {
            // more changes of the same commit timestamp may follow
            through = through.max(change.commit.before());
            if change.commit <= start || !self.requested.contains_key(&change.table_name) {
                continue;
            }
            let key = ChangeKey {
                commit: change.commit,
                transaction: change.server_transaction_id.clone(),
                table: change.table_name.clone(),
                record_sequence: change.record_sequence.clone(),
                partition: token.clone(),
            };
            self.received.insert(key, change);
        }
        for heartbeat in record.heartbeats {
            through = through.max(heartbeat);
        }
        self.lineage.receive(&token, through)?;
        for children in record.children {
            // the partition sent everything before its children start; they send the rest
            self.lineage.receive(&token, children.start.before())?;
            tracing::debug!(
                target: LOG_TARGET,
                partition = %describe(&token),
                children = children.partitions.len(),
                start = %children.start,
                "A partition announced its children"
            );
            self.lineage.announce(&token, children.start, children.partitions)?;
        }
        Ok(())
    }

    /// Ends a partition and queries the partitions whose parents have all ended.
    fn end(&mut self, token: &Token) -> Result<()> {
        tracing::debug!(target: LOG_TARGET, partition = %describe(token), "A partition ended");
        self.lineage.end(token)?;
        self.open_ready()
    }

    /// Buffers the changes every partition has passed, in commit order.
    fn release(&mut self) -> Result<()> {
        let passed = self.lineage.passed();
        let mut last = None;
        while let Some(entry) = self.received.first_entry() {
            if entry.key().commit > passed {
                break;
            }
            let (key, change) = entry.remove_entry();
            // the changes of every earlier commit timestamp are buffered
            if let Some(previous) = last
                && key.commit > previous
            {
                self.position = self.position.max(previous);
                self.flush_if_full()?;
            }
            self.append_change(change)?;
            last = Some(key.commit);
        }
        if let Some(last) = last {
            self.position = self.position.max(last);
            self.flush_if_full()?;
        }
        Ok(())
    }

    fn append_change(&mut self, change: DataChange) -> Result<()> {
        let table = self
            .requested
            .get(&change.table_name)
            .cloned()
            .ok_or_else(|| self.malformed(&change, "a change of a table the read did not request".to_owned()))?;
        let relation = self.relation(&table, &change)?;
        let operation = match change.mod_type.as_str() {
            "INSERT" => Operation::Insert,
            "UPDATE" => Operation::Update,
            "DELETE" => Operation::Delete,
            other => return Err(self.malformed(&change, format!("unknown mod type {other}"))),
        };
        let nanos = change.commit.nanos();
        let commit_nanos =
            i64::try_from(nanos).map_err(|_| self.malformed(&change, "a commit timestamp past 2262".to_owned()))?;
        let position =
            u64::try_from(nanos).map_err(|_| self.malformed(&change, "a commit timestamp before 1970".to_owned()))?;
        for row in &change.mods {
            // nothing matches an update of a table without a key column to the row it changed, so it yields the
            // old row's delete, with the old values the stream records
            if operation == Operation::Update && relation.key.is_empty() {
                let old = self.decode_row(
                    &table,
                    &relation,
                    &change,
                    Operation::Delete,
                    &row.keys,
                    &row.old_values,
                )?;
                self.append(&table, &relation, Operation::Delete, commit_nanos, position, old)?;
            }
            let values = match operation {
                Operation::Delete => &row.old_values,
                _ => &row.new_values,
            };
            let row = self.decode_row(&table, &relation, &change, operation, &row.keys, values)?;
            self.append(&table, &relation, operation, commit_nanos, position, row)?;
        }
        Ok(())
    }

    /// The table's columns at the change: the change record's own column types, in table order.
    fn relation(&mut self, table: &TableRef, change: &DataChange) -> Result<Arc<Relation>> {
        // most records repeat the last ones' column types, which are parsed once
        if let Some((columns, relation)) = self.relations.get(table)
            && *columns == change.column_types
        {
            return Ok(Arc::clone(relation));
        }
        let mut columns = change.column_types.clone();
        columns.sort_by_key(|column| column.ordinal_position);
        let relation = Relation {
            key: columns
                .iter()
                .enumerate()
                .filter_map(|(index, column)| column.is_primary_key.then_some(index))
                .collect(),
            columns: columns
                .into_iter()
                .map(|column| {
                    Ok(RelationColumn {
                        spanner_type: SpannerType::from_record_type(&column.spanner_type).map_err(|message| {
                            Error::UnsupportedType {
                                table: table.to_string(),
                                column: column.name.clone(),
                                message,
                            }
                        })?,
                        name: column.name,
                    })
                })
                .collect::<Result<_>>()?,
        };
        let relation = match self.relations.get(table) {
            Some((_, known)) if **known == relation => Arc::clone(known),
            Some(_) => {
                tracing::info!(
                    target: LOG_TARGET,
                    %table,
                    commit = %change.commit,
                    "Table definition changed, starting a new batch"
                );
                Arc::new(relation)
            }
            None => Arc::new(relation),
        };
        self.relations
            .insert(table.clone(), (change.column_types.clone(), Arc::clone(&relation)));
        Ok(relation)
    }

    /// A row's cells in the relation's column order. An insert or update holds every column, as the stream records
    /// whole rows; a delete holds its key, and its other columns when the stream records old values.
    fn decode_row(
        &self,
        table: &TableRef,
        relation: &Relation,
        change: &DataChange,
        operation: Operation,
        keys: &Map<String, Json>,
        values: &Map<String, Json>,
    ) -> Result<Row> {
        if let Some(name) = keys
            .keys()
            .chain(values.keys())
            .find(|name| !relation.columns.iter().any(|column| &column.name == *name))
        {
            return Err(self.malformed(change, format!("a value of column {name}, which its column types lack")));
        }
        let mut unavailable = Vec::new();
        let cells = relation
            .columns
            .iter()
            .map(|column| {
                let value = match keys.get(&column.name).or_else(|| values.get(&column.name)) {
                    Some(value) => value,
                    // a stream that records no old values sends only a delete's key
                    None if operation == Operation::Delete => {
                        unavailable.push(column.name.clone());
                        return Ok(None);
                    }
                    None => {
                        return Err(self.malformed(
                            change,
                            format!("a row without column {}, which a whole row holds", column.name),
                        ));
                    }
                };
                column.spanner_type.decode(value).map_err(|message| Error::Decode {
                    table: table.to_string(),
                    column: column.name.clone(),
                    position: format!("the change committed at {}", change.commit),
                    message,
                })
            })
            .collect::<Result<_>>()?;
        Ok(Row { cells, unavailable })
    }

    fn append(
        &mut self,
        table: &TableRef,
        relation: &Arc<Relation>,
        operation: Operation,
        commit_nanos: i64,
        position: u64,
        row: Row,
    ) -> Result<()> {
        // a changed table definition starts a new batch with the new schema
        if self
            .buffers
            .get(table)
            .is_some_and(|buffered| buffered.rows.relation() != relation)
        {
            self.flush_table(table)?;
        }
        let resume = self.position;
        let buffer = &mut self
            .buffers
            .entry(table.clone())
            .or_insert_with(|| Buffered {
                resume,
                rows: TableBuffer::new(table.clone(), Arc::clone(relation)),
            })
            .rows;
        let bytes_before = buffer.bytes();
        buffer.append(operation, commit_nanos, position, row);
        self.buffered_bytes += buffer.bytes() - bytes_before;
        self.buffered_rows += 1;
        Ok(())
    }

    /// Yields the buffered rows once they reach a batch's size. It runs only between commit timestamps, when every
    /// change up to the position is buffered, so a commit's changes are never split across flushes, and one commit
    /// larger than a batch makes one larger flush. A flush yields one batch per table: the last resumes after every
    /// row yielded, and an earlier one may resume before its own rows, which a merge on the primary key absorbs.
    fn flush_if_full(&mut self) -> Result<()> {
        match self.buffered_rows >= self.options.batch_rows || self.buffered_bytes >= self.options.batch_bytes {
            true => self.flush_all(),
            false => Ok(()),
        }
    }

    /// Yields one table's rows; its position is the earliest a still buffered table's rows resume from.
    fn flush_table(&mut self, table: &TableRef) -> Result<()> {
        if let Some(buffered) = self.buffers.remove(table) {
            self.buffered_rows -= buffered.rows.len();
            self.buffered_bytes -= buffered.rows.bytes();
            let resume = self
                .buffers
                .values()
                .map(|other| other.resume)
                .fold(self.position, SpannerPosition::min);
            self.pending.push_back(buffered.rows.finish(resume)?);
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
            batches.push(buffered.rows.finish(resume)?);
            resume = resume.min(buffered.resume);
        }
        self.pending.extend(batches.into_iter().rev());
        self.buffered_rows = 0;
        self.buffered_bytes = 0;
        Ok(())
    }

    /// Ends the read at the stop: every partition ended, so every change up to it was buffered.
    fn stop(&mut self) -> Result<()> {
        self.position = self.options.stop;
        self.stopping = true;
        self.flush_all()
    }

    fn malformed(&self, change: &DataChange, message: String) -> Error {
        Error::Change {
            table: change.table_name.clone(),
            commit: change.commit.to_string(),
            message,
        }
    }
}

impl BatchStream for SpannerReader {
    type Position = SpannerPosition;
    type Error = Error;

    /// The next batch, or `None` once the read reached its stop position. After an error the read is over: every
    /// later call fails too, since rows buffered with the failed one are gone.
    async fn next_batch(&mut self) -> Result<Option<ChangeBatch<SpannerPosition>>> {
        self.failure.check(|| CoreError::ReadFailed)?;
        let next = self.read_next_batch().await;
        if self.failure.record(&next) {
            self.streams = SelectAll::new();
        }
        match &next {
            Ok(Some(batch)) => {
                self.tally.count(batch);
                tracing::debug!(
                    target: LOG_TARGET,
                    table = %batch.table(),
                    rows = batch.batch().num_rows(),
                    position = %batch.position(),
                    "Yielded a batch"
                );
            }
            Ok(None) if !self.ended => {
                self.ended = true;
                tracing::info!(
                    target: LOG_TARGET,
                    change_stream = %self.options.change_stream,
                    position = %self.position,
                    batches = self.tally.batches(),
                    rows = self.tally.rows(),
                    bytes = self.tally.bytes(),
                    elapsed_ms = self.tally.elapsed().as_millis(),
                    "Read ended"
                );
            }
            _ => {}
        }
        next
    }
}

/// The rows of one partition's query, each decoded into a record, then its end.
fn query_partition(client: DatabaseClient, statement: Statement, token: Token) -> PartitionStream {
    enum Step {
        Query(Box<(DatabaseClient, Statement)>),
        Rows(Box<ResultSet>, Type),
        Done,
    }
    let partition = describe(&token);
    Box::pin(stream::unfold(
        Step::Query(Box::new((client, statement))),
        move |step| {
            let token = token.clone();
            let partition = partition.clone();
            async move {
                let failed = |context: &str, source| {
                    Event::Failed(Error::Spanner {
                        context: format!("{context} partition {partition} of the change stream"),
                        source,
                    })
                };
                let (mut rows, record_type) = match step {
                    Step::Done => return None,
                    Step::Rows(rows, record_type) => (rows, record_type),
                    Step::Query(query) => match query.0.single_use().build().execute_query(query.1).await {
                        Err(source) => return Some(((token, failed("querying", source)), Step::Done)),
                        Ok(rows) => match rows.metadata().column_types().first().cloned() {
                            Some(record_type) => (Box::new(rows), record_type),
                            None => {
                                let event = Event::Failed(Error::Record {
                                    partition,
                                    message: "the query returned no ChangeRecord column".to_owned(),
                                });
                                return Some(((token, event), Step::Done));
                            }
                        },
                    },
                };
                match rows.next().await {
                    None => Some(((token, Event::End), Step::Done)),
                    Some(Err(source)) => Some(((token, failed("reading", source)), Step::Done)),
                    Some(Ok(row)) => {
                        let decoded = row
                            .raw_values()
                            .first()
                            .ok_or_else(|| "a row without its ChangeRecord".to_owned())
                            .and_then(|value| decode_change_record(value, &record_type));
                        match decoded {
                            Ok(record) => Some(((token, Event::Record(record)), Step::Rows(rows, record_type))),
                            Err(message) => {
                                let event = Event::Failed(Error::Record { partition, message });
                                Some(((token, event), Step::Done))
                            }
                        }
                    }
                }
            }
        },
    ))
}

/// The change stream's name is part of its read function's name, so it is checked to be a plain identifier.
fn check_stream_name(name: &str) -> Result<()> {
    let mut chars = name.chars();
    let valid = chars.next().is_some_and(|first| first.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    match valid {
        true => Ok(()),
        false => Err(Error::ChangeStreamNotFound { name: name.to_owned() }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_plain_change_stream_names() {
        assert!(check_stream_name("orders_stream").is_ok());
        assert!(check_stream_name("s; DROP TABLE t").is_err());
        assert!(check_stream_name("").is_err());
    }
}
