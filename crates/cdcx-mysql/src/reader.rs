use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use cdcx_core::{BatchSize, BatchStream, ChangeBatch, Error as CoreError, Failure, Operation, ReadTally, TableRef};
use futures_util::StreamExt;
use mysql_async::binlog::events::{
    AnonymousGtidEvent, BinlogEventHeader, Event, EventData, GtidEvent, OptionalMetaExtractor, RowsEventData,
    TableMapEvent,
};
use mysql_async::binlog::row::BinlogRow;
use mysql_async::{BinlogStream, BinlogStreamRequest};
use mysql_common::collations::{Collation, CollationId};

use crate::ddl::{ColumnChange, Ddl, is_statement_change, parse_ddl};
use crate::history::{TableHistory, TableState};
use crate::position::{BinlogFile, MysqlPosition, PositionKind, gtid_of};
use crate::session::{
    check_server, check_start_available, connect, disconnect, parse_opts, read_position, read_relations, read_status,
};
use crate::table::{Relation, TableBuffer};
use crate::types::{Cell, MysqlType, row_size};
use crate::xa::read_xa_prepare;
use crate::{Error, LOG_TARGET, Result};

/// How long the binlog stream may stay silent before the read fails. A read ends at the end of the binlog, which
/// the server reports at once, so only a dead connection stays silent this long.
const INACTIVITY_TIMEOUT: Duration = Duration::from_secs(60);
const NANOS_PER_MICRO: i64 = 1_000;

/// What to read from the binlog.
#[derive(Debug, Clone)]
pub struct ReadOptions {
    /// the tables to read, each as its database and name
    pub tables: Vec<TableRef>,
    /// resume position: transactions before it are not read again
    pub start: MysqlPosition,
    /// the read ends once every transaction before it was read; the same kind as `start`
    pub stop: MysqlPosition,
    /// the replica id the read registers with: unique among the server's replicas and the reads running at once,
    /// and not the server's own
    pub server_id: u32,
    /// rows buffered across tables before the reader yields batches
    pub batch_rows: usize,
    /// value bytes buffered across tables before the reader yields batches, at most `MAX_BATCH_BYTES`
    pub batch_bytes: usize,
}

/// Which position `current_position` returns.
#[derive(Debug, Clone, Copy)]
pub struct PositionOptions {
    pub kind: PositionKind,
}

/// The server's current end of the binlog, of the kind asked for: a read that stops there reads every transaction
/// committed before the call.
pub async fn current_position(connection: &str, options: PositionOptions) -> Result<MysqlPosition> {
    let kind = options.kind;
    let opts = parse_opts(connection)?;
    let mut conn = connect(&opts).await?;
    let position = match check_server(&mut conn, kind).await {
        Ok(()) => read_position(&mut conn, kind).await,
        Err(err) => Err(err),
    };
    disconnect(conn).await;
    position
}

/// Reads the changes in a MySQL binlog between two positions as Arrow batches.
pub struct MysqlReader {
    stream: Option<BinlogStream>,
    options: ReadOptions,
    /// each requested table's name and columns through the read
    histories: Vec<TableHistory>,
    /// the binlog position of each DDL the histories undo, to name it in an error
    ddl_positions: HashMap<u64, BinlogFile>,
    /// the requested table each binlog table id maps, with its columns then, or `None` for a table the read skips
    table_ids: HashMap<u64, Option<(TableRef, Arc<Relation>)>>,
    /// whether the transaction began with a `BEGIN` or `XA START` query, which an XID event, a `COMMIT` or
    /// `ROLLBACK` query, or an XA prepare ends; a DDL statement is a transaction of its own, without either
    in_begin: bool,
    /// the rows of the XA transaction the read is in, held until its prepare event says whether it committed
    xa: Option<XaRows>,
    buffers: BTreeMap<TableRef, Buffered>,
    buffered_rows: usize,
    buffered_bytes: usize,
    pending: VecDeque<ChangeBatch<MysqlPosition>>,
    transaction: Option<Transaction>,
    /// the binlog file the stream is in
    file: String,
    /// where the read resumes: after the last transaction it read
    position: MysqlPosition,
    /// how many transactions the read committed, which orders resume positions within the read
    commits: u64,
    stopping: bool,
    failure: Failure,
    /// what the read yielded, for the summary logged when it ends
    tally: ReadTally,
    /// row changes written as SQL statements, whose rows the read cannot see: how many, and where the first was
    statement_changes: (u64, Option<String>),
}

struct Buffered {
    /// the position a read resumes from to read this buffer's first row again, and its commit count
    resume: (u64, MysqlPosition),
    rows: TableBuffer,
}

/// The rows of requested tables an XA transaction changed, held in binlog order until its prepare event.
struct XaRows {
    /// where the transaction's `XA START` is, to name it before its prepare event names its XID
    started: String,
    /// each requested table the transaction changed, with its columns then, in the order of its first row
    tables: Vec<(TableRef, Arc<Relation>)>,
    rows: Vec<HeldRow>,
    /// the memory the held rows take, values and their bookkeeping
    bytes: usize,
    /// the first table of a transaction whose rows passed `batch_bytes`: it holds them no more, and fails at its
    /// prepare event, as too large when it committed in one phase, as two-phase otherwise
    overflowed: Option<TableRef>,
}

struct HeldRow {
    /// the row's table, as an index into the transaction's tables
    table: usize,
    operation: Operation,
    position: u64,
    row: Vec<Option<Cell>>,
}

#[derive(Debug, Clone)]
struct Transaction {
    commit_timestamp_nanos: i64,
    gtid: Option<((String, String), u64)>,
}

impl MysqlReader {
    /// Checks the server, the positions and the requested tables, reads the tables' columns from the catalog, streams
    /// the binlog once for the DDL to undo, then streams it from `options.start` for rows.
    pub async fn start(connection: &str, options: ReadOptions) -> Result<Self> {
        if options.start.kind() != options.stop.kind() {
            return Err(Error::PositionKinds {
                start: options.start.to_string(),
                stop: options.stop.to_string(),
            });
        }
        // a GTID range is checked on the server, after the start: a start from another history fails naming what it
        // holds that the server never had, not as out of order with a stop read from the server
        if options.start.kind() == PositionKind::File {
            check_range(&options)?;
        }
        BatchSize {
            rows: options.batch_rows,
            bytes: options.batch_bytes,
        }
        .check()?;
        let opts = parse_opts(connection)?;
        let mut conn = connect(&opts).await?;
        let checked = check_source(&mut conn, &options).await;
        disconnect(conn).await;
        let catalog = checked?;

        let ddl = scan_ddl(&opts, &options, &catalog.after).await?;
        // a DDL the server wrote while the catalog was read may or may not show in it, so it cannot be undone
        if let Some((_, position, _)) = ddl.iter().find(|(at, ..)| *at > catalog.before_key) {
            return Err(Error::CatalogRaced {
                position: position.to_string(),
            });
        }
        let undone: Vec<(u64, Ddl)> = ddl.iter().map(|(at, _, statement)| (*at, statement.clone())).collect();
        let histories: Vec<TableHistory> = catalog
            .relations
            .into_values()
            .map(|relation| TableHistory::new(relation, &undone))
            .collect();
        let ddl_positions: HashMap<u64, BinlogFile> = ddl.into_iter().map(|(at, position, _)| (at, position)).collect();
        // the destination holds the dropped table's rows, which no change will remove
        if let Some((history, at)) = histories
            .iter()
            .find_map(|history| history.dropped().map(|at| (history, at)))
        {
            let position = ddl_positions.get(&at).ok_or_else(|| Error::Protocol {
                position: at.to_string(),
                message: "a DDL without its binlog position".to_owned(),
            })?;
            return Err(Error::TableDropped {
                table: history.requested.to_string(),
                position: MysqlPosition::File(position.clone()).to_string(),
            });
        }

        let (stream, file) = open_stream(&opts, options.server_id, &options.start).await?;
        tracing::info!(
            target: LOG_TARGET,
            start = %options.start,
            stop = %options.stop,
            tables = options.tables.len(),
            ddl = ddl_positions.len(),
            "Read started"
        );
        Ok(Self {
            stream: Some(stream),
            position: options.start.clone(),
            options,
            histories,
            ddl_positions,
            table_ids: HashMap::new(),
            in_begin: false,
            xa: None,
            buffers: BTreeMap::new(),
            buffered_rows: 0,
            buffered_bytes: 0,
            pending: VecDeque::new(),
            transaction: None,
            file,
            commits: 0,
            stopping: false,
            failure: Failure::default(),
            tally: ReadTally::start(),
            statement_changes: (0, None),
        })
    }

    /// The position to resume from: every transaction before it was yielded.
    pub fn position(&self) -> MysqlPosition {
        self.position.clone()
    }

    async fn read_next_batch(&mut self) -> Result<Option<ChangeBatch<MysqlPosition>>> {
        loop {
            if let Some(batch) = self.pending.pop_front() {
                return Ok(Some(batch));
            }
            if self.stopping {
                // the stream is closed after, so a later call returns `None` without ending the read again
                self.stopping = false;
                self.close().await;
                self.log_end();
                return Ok(None);
            }
            let Some(stream) = self.stream.as_mut() else {
                return Ok(None);
            };
            let event = tokio::time::timeout(INACTIVITY_TIMEOUT, stream.next())
                .await
                .map_err(|_| Error::StreamSilent {
                    seconds: INACTIVITY_TIMEOUT.as_secs(),
                    position: self.position.to_string(),
                })?;
            match event {
                // the server ends a non-blocking stream at the end of the binlog, which is at or past the stop
                None => self.stop()?,
                Some(event) => {
                    let event = event.map_err(|source| Error::Mysql {
                        context: format!("reading the binlog after {}", self.position),
                        source,
                    })?;
                    self.handle_event(&event)?;
                }
            }
        }
    }

    fn handle_event(&mut self, event: &Event) -> Result<()> {
        let header = event.header();
        let data = event
            .read_data()
            .map_err(|source| self.protocol(header.log_pos(), source.to_string()))?;
        let Some(data) = data else {
            return Ok(());
        };
        match data {
            EventData::RotateEvent(rotate) => {
                self.file = rotate.name().into_owned();
            }
            // a tagged GTID event decodes as a GTID event too; only an anonymous one carries no GTID
            EventData::GtidEvent(gtid) => self.begin_transaction(&header, &gtid, Some(gtid_of(&gtid)))?,
            EventData::AnonymousGtidEvent(AnonymousGtidEvent(gtid)) => {
                self.begin_transaction(&header, &gtid, None)?;
            }
            EventData::XidEvent(_) => self.commit(header.log_pos()),
            EventData::QueryEvent(query) => {
                let sql = query.query();
                let upper = sql.trim_start().to_ascii_uppercase();
                if sql.eq_ignore_ascii_case("BEGIN") {
                    self.in_begin = true;
                } else if upper.starts_with("XA START") {
                    self.in_begin = true;
                    self.xa = Some(XaRows {
                        started: self.begin_of(&header).to_string(),
                        tables: Vec::new(),
                        rows: Vec::new(),
                        bytes: 0,
                        overflowed: None,
                    });
                } else if upper.starts_with("XA END") {
                    // the transaction ends at its prepare event
                } else if sql.eq_ignore_ascii_case("COMMIT") || sql.eq_ignore_ascii_case("ROLLBACK") {
                    // a transaction of a non-transactional engine ends with a COMMIT query instead of an XID event,
                    // or with a ROLLBACK, after which its non-transactional changes stay
                    self.commit(header.log_pos());
                } else {
                    let begin = self.begin_of(&header);
                    let statements = parse_ddl(&sql, &query.schema()).map_err(|message| Error::Ddl {
                        position: begin.to_string(),
                        message,
                    })?;
                    for statement in statements {
                        match statement {
                            Ddl::Truncate(table) => self.truncate(&table, &begin, header.log_pos())?,
                            Ddl::Alter { table, changes } => self.warn_rows_bypassed(&table, &changes, &begin)?,
                            _ => {}
                        }
                    }
                    if is_statement_change(&sql) {
                        self.count_statement_change(&begin);
                    }
                    if !self.in_begin {
                        self.commit(header.log_pos());
                    }
                }
            }
            // a `LOAD DATA` a session logged as SQL, with the file's contents in the events before it
            EventData::ExecuteLoadQueryEvent(_) => {
                let begin = self.begin_of(&header);
                self.count_statement_change(&begin);
                if !self.in_begin {
                    self.commit(header.log_pos());
                }
            }
            EventData::TableMapEvent(table_map) => {
                let begin = self.begin_of(&header);
                self.map_table(&table_map, &begin, header.log_pos())?
            }
            EventData::RowsEvent(rows) => self.append_rows(header.log_pos(), &rows)?,
            EventData::XaPrepareLogEvent(body) => self.prepare_xa(&header, &body)?,
            _ => {}
        }
        Ok(())
    }

    /// Starts the transaction a GTID event opens, or ends the read at it when it is past the stop.
    fn begin_transaction(
        &mut self,
        header: &BinlogEventHeader,
        event: &GtidEvent,
        gtid: Option<((String, String), u64)>,
    ) -> Result<()> {
        let begin = self.begin_of(header);
        if self.reached_stop(&begin, gtid.as_ref()) {
            return self.stop();
        }
        let micros = i64::try_from(event.immediate_commit_timestamp())
            .map_err(|_| self.protocol(header.log_pos(), "commit timestamp out of range".to_owned()))?;
        self.transaction = Some(Transaction {
            commit_timestamp_nanos: micros.saturating_mul(NANOS_PER_MICRO),
            gtid,
        });
        Ok(())
    }

    /// Whether a transaction starting at `begin`, with `gtid`, is past the stop.
    fn reached_stop(&self, begin: &BinlogFile, gtid: Option<&((String, String), u64)>) -> bool {
        match &self.options.stop {
            MysqlPosition::File(stop) => begin.partial_cmp(stop).is_some_and(|order| order.is_ge()),
            MysqlPosition::Gtid(stop) => gtid.is_some_and(|(source, number)| !stop.contains(source, *number)),
        }
    }

    /// Where an event begins in the binlog.
    fn begin_of(&self, header: &BinlogEventHeader) -> BinlogFile {
        BinlogFile {
            file: self.file.clone(),
            offset: u64::from(header.log_pos()).saturating_sub(u64::from(header.event_size())),
        }
    }

    /// Ends an XA transaction at its prepare event. One that committed in one phase commits its rows here, as an
    /// XID event would. A two-phase one is only prepared: a later statement decides it, maybe past the stop, so its
    /// rows of a requested table fail the read, while one of other tables ends here, its decision a statement of
    /// its own.
    fn prepare_xa(&mut self, header: &BinlogEventHeader, body: &[u8]) -> Result<()> {
        let prepare = read_xa_prepare(body).map_err(|message| self.protocol(header.log_pos(), message))?;
        let xa = self
            .xa
            .take()
            .ok_or_else(|| self.protocol(header.log_pos(), "an XA prepare event without its XA START".to_owned()))?;
        let changed = xa
            .overflowed
            .clone()
            .or_else(|| xa.tables.first().map(|(table, _)| table.clone()));
        if let Some(table) = changed
            && !prepare.one_phase
        {
            return Err(Error::XaTwoPhase {
                table: table.to_string(),
                xid: prepare.xid,
                position: self.begin_of(header).to_string(),
            });
        }
        if xa.overflowed.is_some() {
            return Err(Error::XaTooLarge {
                xid: prepare.xid,
                position: xa.started,
                batch_bytes: self.options.batch_bytes,
            });
        }
        let commit_timestamp_nanos = self
            .transaction
            .as_ref()
            .map(|transaction| transaction.commit_timestamp_nanos)
            .ok_or_else(|| self.protocol(header.log_pos(), "an XA prepare event outside a transaction".to_owned()))?;
        for held in xa.rows {
            let (table, relation) = &xa.tables[held.table];
            self.append(
                table,
                relation,
                held.operation,
                commit_timestamp_nanos,
                held.position,
                held.row,
            )?;
        }
        self.commit(header.log_pos());
        Ok(())
    }

    fn commit(&mut self, log_pos: u32) {
        self.in_begin = false;
        self.xa = None;
        let Some(transaction) = self.transaction.take() else {
            return;
        };
        self.commits += 1;
        match &mut self.position {
            MysqlPosition::File(position) => {
                *position = BinlogFile {
                    file: self.file.clone(),
                    offset: u64::from(log_pos),
                }
            }
            MysqlPosition::Gtid(set) => {
                if let Some((source, number)) = transaction.gtid {
                    set.insert(source, number);
                }
            }
        }
    }

    /// The requested table a binlog table name is at `begin`, with its columns then: the table whose name was that
    /// then. A table whose columns then cannot be told fails the read.
    fn resolve(&self, name: &TableRef, begin: &BinlogFile) -> Result<Option<(TableRef, Arc<Relation>)>> {
        let at = begin.as_u64()?;
        for history in &self.histories {
            match history.at(at) {
                TableState::Present(relation) if relation.table == *name => {
                    return Ok(Some((history.requested.clone(), Arc::clone(relation))));
                }
                TableState::Unknown {
                    name: then,
                    reason,
                    position,
                } if then == name => {
                    return Err(Error::ColumnsUnknown {
                        table: history.requested.to_string(),
                        reason: reason.clone(),
                        position: self
                            .ddl_positions
                            .get(position)
                            .map_or_else(|| position.to_string(), ToString::to_string),
                    });
                }
                _ => {}
            }
        }
        Ok(None)
    }

    fn map_table(&mut self, table_map: &TableMapEvent<'_>, begin: &BinlogFile, log_pos: u32) -> Result<()> {
        let name = TableRef::new(table_map.database_name(), table_map.table_name());
        let resolved = self.resolve(&name, begin)?;
        if let Some((table, relation)) = &resolved {
            check_table_map(table, relation, table_map)?;
            check_redefined_columns(relation, table_map).map_err(|failure| match failure {
                RedefinedFailure::Unreadable { reason, position } => Error::ColumnsUnknown {
                    table: table.to_string(),
                    reason,
                    position: self
                        .ddl_positions
                        .get(&position)
                        .map_or_else(|| position.to_string(), ToString::to_string),
                },
                RedefinedFailure::Metadata(message) => self.protocol(log_pos, message),
            })?;
            check_charsets(relation, table_map).map_err(|failure| match failure {
                CharsetFailure::Unreadable { column, charset } => Error::Decode {
                    table: table.to_string(),
                    column,
                    position: format!("binlog position {}", self.at(log_pos)),
                    message: format!(
                        "its values were written in character set {charset}; cdcx reads utf8mb4, utf8mb3 and ascii, and binary values that hold UTF-8, so \
                         take a new snapshot of the table and read its changes from after its conversion"
                    ),
                },
                CharsetFailure::Metadata(message) => self.protocol(log_pos, message),
            })?;
        }
        self.table_ids.insert(table_map.table_id(), resolved);
        Ok(())
    }

    /// Warns of an `ALTER TABLE` that adds or removes rows of a requested table without writing them, such as a
    /// `DROP PARTITION`, or an `EXCHANGE PARTITION` with a requested table: the read yields nothing for it, so the
    /// destination keeps rows the table no longer holds.
    fn warn_rows_bypassed(&self, name: &TableRef, changes: &[ColumnChange], begin: &BinlogFile) -> Result<()> {
        // the tables as they were before the statement, which may rename the table too
        let before = begin.as_u64()?.saturating_sub(1);
        for change in changes {
            let ColumnChange::RowsBypassed { operation, exchanged } = change else {
                continue;
            };
            for table in std::iter::once(name)
                .chain(exchanged)
                .filter_map(|name| self.requested_at(name, before))
            {
                tracing::warn!(
                    target: LOG_TARGET,
                    %table,
                    position = %begin,
                    %operation,
                    "Rows left or entered the table without binlog rows, so the read yields none for them; take a \
                     new snapshot of the table"
                );
            }
        }
        Ok(())
    }

    /// The requested table that existed under `name` at `position`, whether or not its columns then can be told: a
    /// statement that moves rows, not columns, does not need them.
    fn requested_at(&self, name: &TableRef, position: u64) -> Option<&TableRef> {
        self.histories.iter().find_map(|history| match history.at(position) {
            TableState::Present(relation) if relation.table == *name => Some(&history.requested),
            TableState::Unknown { name: then, .. } if then == name => Some(&history.requested),
            _ => None,
        })
    }

    /// Counts a row change written as SQL, whose rows the read cannot yield, for the warning at the read's end.
    fn count_statement_change(&mut self, begin: &BinlogFile) {
        let (count, first) = &mut self.statement_changes;
        *count += 1;
        first.get_or_insert_with(|| begin.to_string());
    }

    /// Logs the read's summary, and warns once of the row changes written as SQL statements it passed over.
    fn log_end(&self) {
        let (count, first) = &self.statement_changes;
        if let Some(first) = first {
            tracing::warn!(
                target: LOG_TARGET,
                statements = count,
                first = %first,
                "Row changes were logged as SQL statements by a session with binlog_format STATEMENT or MIXED, so \
                 their rows are not in the binlog; keep every session in ROW format and take a new snapshot of the \
                 tables they changed"
            );
        }
        tracing::info!(
            target: LOG_TARGET,
            position = %self.position,
            batches = self.tally.batches(),
            rows = self.tally.rows(),
            bytes = self.tally.bytes(),
            elapsed_ms = self.tally.elapsed().as_millis(),
            "Read ended"
        );
    }

    /// A truncate of a requested table, as a row without data.
    fn truncate(&mut self, name: &TableRef, begin: &BinlogFile, log_pos: u32) -> Result<()> {
        let Some((table, relation)) = self.resolve(name, begin)? else {
            return Ok(());
        };
        tracing::info!(target: LOG_TARGET, %table, position = %begin, "Read a truncate");
        let transaction = self
            .transaction
            .clone()
            .ok_or_else(|| self.protocol(log_pos, "truncate outside a transaction".to_owned()))?;
        let row = vec![None; relation.columns.len()];
        let position = self.row_position(log_pos)?;
        self.append(
            &table,
            &relation,
            Operation::Truncate,
            transaction.commit_timestamp_nanos,
            position,
            row,
        )
    }

    fn append_rows(&mut self, log_pos: u32, rows: &RowsEventData<'_>) -> Result<()> {
        let Some((table, relation)) = self.table_ids.get(&rows.table_id()).cloned().ok_or_else(|| {
            self.protocol(
                log_pos,
                format!("rows of table id {} before its table map", rows.table_id()),
            )
        })?
        else {
            return Ok(());
        };
        let transaction = self
            .transaction
            .clone()
            .ok_or_else(|| self.protocol(log_pos, "row change outside a transaction".to_owned()))?;
        let table_map = self
            .stream
            .as_ref()
            .and_then(|stream| stream.get_tme(rows.table_id()))
            .ok_or_else(|| self.protocol(log_pos, "no table map for the rows".to_owned()))?
            .clone();
        let row_position = self.row_position(log_pos)?;
        let mut changes = Vec::new();
        for row in rows.rows(&table_map) {
            let (before, after) = row.map_err(|source| self.protocol(log_pos, source.to_string()))?;
            let before = before
                .map(|row| self.decode_row(&table, &relation, row, log_pos))
                .transpose()?;
            let after = after
                .map(|row| self.decode_row(&table, &relation, row, log_pos))
                .transpose()?;
            match (before, after) {
                (None, Some(after)) => changes.push((Operation::Insert, after)),
                (Some(before), None) => changes.push((Operation::Delete, before)),
                (Some(before), Some(after)) => {
                    // a changed key moves the row: the old key is gone
                    if relation.changes_key(&before, &after) {
                        changes.push((Operation::Delete, before));
                    }
                    changes.push((Operation::Update, after));
                }
                (None, None) => {}
            }
        }
        if let Some(xa) = &mut self.xa {
            hold_xa_rows(xa, &table, &relation, row_position, changes, self.options.batch_bytes);
            return Ok(());
        }
        for (operation, row) in changes {
            self.append(
                &table,
                &relation,
                operation,
                transaction.commit_timestamp_nanos,
                row_position,
                row,
            )?;
        }
        Ok(())
    }

    /// A row's position: the binlog file's sequence number above the offset where the event that holds it ends (its
    /// header's `log_pos`).
    fn row_position(&self, log_pos: u32) -> Result<u64> {
        BinlogFile {
            file: self.file.clone(),
            offset: u64::from(log_pos),
        }
        .as_u64()
    }

    fn decode_row(
        &self,
        table: &TableRef,
        relation: &Relation,
        mut row: BinlogRow,
        log_pos: u32,
    ) -> Result<Vec<Option<Cell>>> {
        relation
            .columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                let value = row.take(index).ok_or_else(|| {
                    self.protocol(log_pos, format!("column {} missing from the row image", column.name))
                })?;
                column.mysql_type.decode_binlog(value).map_err(|message| Error::Decode {
                    table: table.to_string(),
                    column: column.name.clone(),
                    position: format!("binlog position {}", self.at(log_pos)),
                    message,
                })
            })
            .collect()
    }

    fn append(
        &mut self,
        table: &TableRef,
        relation: &Arc<Relation>,
        operation: Operation,
        commit_timestamp_nanos: i64,
        position: u64,
        row: Vec<Option<Cell>>,
    ) -> Result<()> {
        // a changed table definition starts a new batch with the new schema
        if self
            .buffers
            .get(table)
            .is_some_and(|buffered| buffered.rows.relation() != relation)
        {
            self.flush_table(table)?;
        }
        let resume = (self.commits, self.position.clone());
        let buffer = &mut self
            .buffers
            .entry(table.clone())
            .or_insert_with(|| Buffered {
                resume,
                rows: TableBuffer::new(table.clone(), Arc::clone(relation)),
            })
            .rows;
        let bytes_before = buffer.bytes();
        buffer.append(operation, commit_timestamp_nanos, position, row);
        self.buffered_bytes += buffer.bytes() - bytes_before;
        self.buffered_rows += 1;
        if self.buffered_rows >= self.options.batch_rows || self.buffered_bytes >= self.options.batch_bytes {
            self.flush_all()?;
        }
        Ok(())
    }

    /// Yields one table's rows; its position is the earliest a still buffered table's rows resume from.
    fn flush_table(&mut self, table: &TableRef) -> Result<()> {
        if let Some(buffered) = self.buffers.remove(table) {
            self.buffered_rows -= buffered.rows.len();
            self.buffered_bytes -= buffered.rows.bytes();
            let resume = self
                .buffers
                .values()
                .map(|other| &other.resume)
                .fold((self.commits, &self.position), |earliest, (commits, position)| {
                    match *commits < earliest.0 {
                        true => (*commits, position),
                        false => earliest,
                    }
                })
                .1
                .clone();
            self.pending.push_back(buffered.rows.finish(resume)?);
        }
        Ok(())
    }

    /// Yields every table's rows, in table order. A batch's position is where a read resumes without losing a row
    /// of the batches after it: the earliest position a later batch's rows resume from, or the current position
    /// for the last.
    fn flush_all(&mut self) -> Result<()> {
        let buffered: Vec<Buffered> = std::mem::take(&mut self.buffers).into_values().collect();
        let mut resume = (self.commits, self.position.clone());
        let mut batches = Vec::with_capacity(buffered.len());
        for buffered in buffered.into_iter().rev() {
            batches.push(buffered.rows.finish(resume.1.clone())?);
            if buffered.resume.0 < resume.0 {
                resume = buffered.resume;
            }
        }
        self.pending.extend(batches.into_iter().rev());
        self.buffered_rows = 0;
        self.buffered_bytes = 0;
        Ok(())
    }

    /// Ends the read at the stop position: what is buffered is yielded, then the connection closes.
    fn stop(&mut self) -> Result<()> {
        self.position = self.options.stop.clone();
        self.transaction = None;
        self.stopping = true;
        self.flush_all()
    }

    async fn close(&mut self) {
        if let Some(stream) = self.stream.take() {
            // a failed goodbye leaves nothing behind: the server ends the dump when the socket closes
            if let Err(error) = stream.close().await {
                tracing::debug!(target: LOG_TARGET, %error, "Binlog stream goodbye failed");
            }
        }
    }

    fn at(&self, log_pos: u32) -> String {
        format!("{}:{log_pos}", self.file)
    }

    fn protocol(&self, log_pos: u32, message: String) -> Error {
        Error::Protocol {
            position: self.at(log_pos),
            message,
        }
    }
}

impl BatchStream for MysqlReader {
    type Position = MysqlPosition;
    type Error = Error;

    /// The next batch, or `None` once the read reached its stop position. After an error the read is over: every
    /// later call fails too, since rows buffered with the failed one are gone.
    async fn next_batch(&mut self) -> Result<Option<ChangeBatch<MysqlPosition>>> {
        self.failure.check(|| CoreError::ReadFailed)?;
        let next = self.read_next_batch().await;
        if self.failure.record(&next) {
            self.stream = None;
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

/// The requested tables' columns from the catalog, and the server's end of the binlog just before and just after
/// it was read.
struct Catalog {
    relations: HashMap<TableRef, Arc<Relation>>,
    /// the end of the binlog before the catalog read, as a number: every DDL up to it shows in the catalog
    before_key: u64,
    /// the end of the binlog after the catalog read: no DDL after it shows in the catalog
    after: BinlogFile,
}

/// Checks the server, the positions and the requested tables, and reads the tables' columns.
async fn check_source(conn: &mut mysql_async::Conn, options: &ReadOptions) -> Result<Catalog> {
    let kind = options.start.kind();
    check_server(conn, kind).await?;
    let (before, executed) = read_status(conn).await?;
    if let MysqlPosition::Gtid(start) = &options.start {
        // MySQL's dump checks only the transactions of the server itself, and streams past the others
        let missing = start.difference(&executed);
        if !missing.is_empty() {
            return Err(Error::StartNotExecuted {
                start: options.start.to_string(),
                missing: missing.to_string(),
            });
        }
        check_range(options)?;
    }
    check_start_available(conn, &options.start).await?;
    let relations = read_relations(conn, &options.tables).await?;
    let (after, set) = read_status(conn).await?;
    let current = match kind {
        PositionKind::File => MysqlPosition::File(after.clone()),
        PositionKind::Gtid => MysqlPosition::Gtid(set),
    };
    // the stream reaches a stop past the end of the binlog only once the server writes up to it
    if options.stop.partial_cmp(&current).is_none_or(|order| order.is_gt()) {
        return Err(Error::StopAhead {
            stop: options.stop.to_string(),
            current: current.to_string(),
        });
    }
    Ok(Catalog {
        relations,
        before_key: before.as_u64()?,
        after,
    })
}

/// Fails unless the start is at or before the stop.
fn check_range(options: &ReadOptions) -> Result<()> {
    match options.start.partial_cmp(&options.stop) {
        Some(order) if order.is_le() => Ok(()),
        _ => Err(Error::Core(CoreError::InvalidRange {
            start: options.start.to_string(),
            stop: options.stop.to_string(),
        })),
    }
}

/// Streams the binlog from `start`, without blocking at its end.
async fn open_stream(
    opts: &mysql_async::Opts,
    server_id: u32,
    start: &MysqlPosition,
) -> Result<(BinlogStream, String)> {
    let conn = connect(opts).await?;
    let request = BinlogStreamRequest::new(server_id).with_non_blocking();
    let (request, file) = match start {
        MysqlPosition::File(start) => (
            request.with_filename(start.file.as_bytes()).with_pos(start.offset),
            start.file.clone(),
        ),
        MysqlPosition::Gtid(start) => (request.with_gtid().with_gtid_set(start.to_sids()?), String::new()),
    };
    let stream = conn.get_binlog_stream(request).await.map_err(|source| Error::Mysql {
        context: "requesting the binlog stream".to_owned(),
        source,
    })?;
    Ok((stream, file))
}

/// Holds an XA transaction's rows until its prepare event. Past `batch_bytes`, which caps what a read holds as it
/// caps a batch, the transaction drops them and holds no more: it cannot be read, whether it committed or not.
fn hold_xa_rows(
    xa: &mut XaRows,
    table: &TableRef,
    relation: &Arc<Relation>,
    position: u64,
    changes: Vec<(Operation, Vec<Option<Cell>>)>,
    batch_bytes: usize,
) {
    if xa.overflowed.is_some() {
        return;
    }
    let index = match xa.tables.iter().position(|(held, _)| held == table) {
        Some(index) => index,
        None => {
            xa.tables.push((table.clone(), Arc::clone(relation)));
            xa.tables.len() - 1
        }
    };
    for (operation, row) in changes {
        xa.bytes += size_of::<HeldRow>() + row.capacity() * size_of::<Option<Cell>>() + row_size(&row);
        xa.rows.push(HeldRow {
            table: index,
            operation,
            position,
            row,
        });
    }
    if xa.bytes > batch_bytes {
        xa.overflowed = Some(table.clone());
        xa.tables = Vec::new();
        xa.rows = Vec::new();
    }
}

/// Where a binlog file's first event begins, after its 4-byte magic number.
const FILE_START: u64 = 4;

/// A table DDL statement, with its position as a number and in the binlog.
type PositionedDdl = (u64, BinlogFile, Ddl);

/// The table DDL from the read's start to `end`. The read names a row's columns by undoing, from the catalog, the
/// DDL after it, so it needs every DDL before it decodes the first row: the binlog is streamed once for them,
/// reading no row.
///
/// A GTID start may hold transactions written after ones it lacks, as a start with a gap does. The dump skips
/// them, and with them any DDL they hold that rows the read yields precede, so each region the dump skipped after
/// the first transaction it sent is read again by file position, for its DDL only.
async fn scan_ddl(opts: &mysql_async::Opts, options: &ReadOptions, end: &BinlogFile) -> Result<Vec<PositionedDdl>> {
    let end_key = end.as_u64()?;
    let scan = scan_stream(opts, options.server_id, &options.start, end_key).await?;
    let mut ddl = scan.ddl;
    for (from, to) in scan.skipped {
        let to_key = to.as_u64()?.min(end_key);
        if from.as_u64()? < to_key {
            ddl.extend(
                scan_stream(opts, options.server_id, &MysqlPosition::File(from), to_key)
                    .await?
                    .ddl,
            );
        }
    }
    ddl.sort_by_key(|(at, ..)| *at);
    Ok(ddl)
}

/// What one pass over the binlog for DDL found.
struct DdlScan {
    ddl: Vec<PositionedDdl>,
    /// the regions of the binlog a GTID dump skipped after the first transaction it sent, from the end of the last
    /// event it sent to where it resumed, within one file
    skipped: Vec<(BinlogFile, BinlogFile)>,
}

/// Streams the binlog from `start` up to `end_key` for its table DDL, and the regions a GTID dump skipped.
async fn scan_stream(opts: &mysql_async::Opts, server_id: u32, start: &MysqlPosition, end_key: u64) -> Result<DdlScan> {
    let (mut stream, mut file) = open_stream(opts, server_id, start).await?;
    let mut scan = DdlScan {
        ddl: Vec::new(),
        skipped: Vec::new(),
    };
    // where the scan reached, to name in an error: the end of the last event it read
    let mut reached = start.to_string();
    // the end of the last event sent in the current file, once the dump sent a transaction: a dump by GTID set
    // sends a heartbeat where it resumes after skipping transactions the set holds
    let mut sent_end: Option<u64> = None;
    let scanned = async {
        while let Some(event) = tokio::time::timeout(INACTIVITY_TIMEOUT, stream.next())
            .await
            .map_err(|_| Error::StreamSilent {
                seconds: INACTIVITY_TIMEOUT.as_secs(),
                position: reached.clone(),
            })?
        {
            let event = event.map_err(|source| Error::Mysql {
                context: "reading the binlog for DDL".to_owned(),
                source,
            })?;
            let header = event.header();
            let log_pos = u64::from(header.log_pos());
            let begin = BinlogFile {
                file: file.clone(),
                offset: log_pos.saturating_sub(u64::from(header.event_size())),
            };
            // the rotate and format description that open a stream or a file carry no position
            if log_pos == 0 {
                if let Ok(Some(EventData::RotateEvent(rotate))) = event.read_data() {
                    file = rotate.name().into_owned();
                    sent_end = sent_end.map(|_| FILE_START);
                }
                continue;
            }
            reached = format!("{file}:{log_pos}");
            let data = event.read_data().map_err(|source| Error::Protocol {
                position: begin.to_string(),
                message: source.to_string(),
            })?;
            // a heartbeat names where the dump resumes; another event begins where it resumes
            let resumed = match data {
                Some(EventData::HeartbeatEvent) => log_pos,
                _ => begin.offset,
            };
            if let Some(end) = sent_end
                && end < resumed
            {
                let at = |offset| BinlogFile {
                    file: file.clone(),
                    offset,
                };
                scan.skipped.push((at(end), at(resumed)));
            }
            if matches!(data, Some(EventData::HeartbeatEvent)) {
                sent_end = sent_end.map(|end| end.max(log_pos));
                continue;
            }
            if begin.as_u64()? >= end_key {
                break;
            }
            match data {
                Some(EventData::RotateEvent(rotate)) => {
                    file = rotate.name().into_owned();
                    sent_end = sent_end.map(|_| FILE_START);
                    continue;
                }
                Some(EventData::GtidEvent(_) | EventData::AnonymousGtidEvent(_)) if sent_end.is_none() => {
                    sent_end = Some(log_pos);
                }
                Some(EventData::QueryEvent(query)) => {
                    let statements = parse_ddl(&query.query(), &query.schema()).map_err(|message| Error::Ddl {
                        position: begin.to_string(),
                        message,
                    })?;
                    let at = begin.as_u64()?;
                    scan.ddl.extend(
                        statements
                            .into_iter()
                            .filter(|statement| !matches!(statement, Ddl::Truncate(_)))
                            .map(|statement| (at, begin.clone(), statement)),
                    );
                }
                _ => {}
            }
            sent_end = sent_end.map(|_| log_pos);
        }
        Ok(())
    }
    .await;
    // a failed goodbye leaves nothing behind: the server ends the dump when the socket closes
    if let Err(error) = stream.close().await {
        tracing::debug!(target: LOG_TARGET, %error, "Binlog stream goodbye failed");
    }
    scanned.map(|()| scan)
}

/// Why a table map's character sets cannot be read as text.
enum CharsetFailure {
    Unreadable { column: String, charset: String },
    Metadata(String),
}

/// Checks the character set the binlog gives for each text column's values: rows written before a conversion (`CONVERT
/// TO CHARACTER SET`) carry their old encoding, which the catalog no longer shows, and a latin1 value can be valid
/// UTF-8 for another text.
fn check_charsets(relation: &Relation, table_map: &TableMapEvent<'_>) -> std::result::Result<(), CharsetFailure> {
    let metadata = |e: std::io::Error| CharsetFailure::Metadata(format!("table map metadata: {e}"));
    let extractor = OptionalMetaExtractor::new(table_map.iter_optional_meta()).map_err(metadata)?;
    // in the order of the character columns, as mysql_common's row decoding takes them
    let mut charsets = extractor.iter_charset();
    for (index, column) in relation.columns.iter().enumerate() {
        let column_type = table_map
            .get_column_type(index)
            .map_err(|e| CharsetFailure::Metadata(format!("column {}: {e}", column.name)))?;
        if !column_type.is_some_and(|column_type| column_type.is_character_type()) {
            continue;
        }
        let id = charsets
            .next()
            .transpose()
            .map_err(metadata)?
            .ok_or_else(|| CharsetFailure::Metadata(format!("no character set for column {}", column.name)))?;
        if column.mysql_type != MysqlType::Text {
            continue;
        }
        let charset = Collation::from(CollationId::from(id)).charset;
        // binary values decode as UTF-8 or fail, as a conversion from binary to text checks them
        if !matches!(charset, "utf8mb4" | "utf8mb3" | "utf8" | "ascii" | "binary") {
            return Err(CharsetFailure::Unreadable {
                column: column.name.clone(),
                charset: if charset.is_empty() {
                    format!("of collation {id}")
                } else {
                    charset.to_owned()
                },
            });
        }
    }
    Ok(())
}

enum RedefinedFailure {
    /// a column's values before the DDL at `position` that redefined it are of a type its definition after does
    /// not read
    Unreadable {
        reason: String,
        position: u64,
    },
    Metadata(String),
}

/// Checks the type the binlog gives for each column a later DDL redefined (`MODIFY`, `CHANGE`): its values may be
/// of a type the column's later definition reads wrongly, or not at all.
fn check_redefined_columns(
    relation: &Relation,
    table_map: &TableMapEvent<'_>,
) -> std::result::Result<(), RedefinedFailure> {
    if relation.columns.iter().all(|column| column.redefined.is_none()) {
        return Ok(());
    }
    let metadata = |e: std::io::Error| RedefinedFailure::Metadata(format!("table map metadata: {e}"));
    let extractor = OptionalMetaExtractor::new(table_map.iter_optional_meta()).map_err(metadata)?;
    // in the order of the numeric columns, as mysql_common's row decoding takes them
    let mut signedness = extractor.iter_signedness();
    for (index, column) in relation.columns.iter().enumerate() {
        let binlog = table_map
            .get_column_type(index)
            .map_err(|e| RedefinedFailure::Metadata(format!("column {}: {e}", column.name)))?
            .ok_or_else(|| RedefinedFailure::Metadata(format!("no type for column {}", column.name)))?;
        let unsigned = binlog.is_numeric_type() && signedness.next().unwrap_or_default();
        let Some(position) = column.redefined else {
            continue;
        };
        let column_metadata = table_map.get_column_metadata(index).unwrap_or_default();
        if !column.mysql_type.reads_binlog_column(binlog, unsigned, column_metadata) {
            let sign = if unsigned { " unsigned" } else { "" };
            return Err(RedefinedFailure::Unreadable {
                reason: format!(
                    "column {} was redefined, and the binlog holds its values before as {binlog:?}{sign}, which \
                     its definition after, {:?}, does not read",
                    column.name, column.mysql_type
                ),
                position,
            });
        }
    }
    Ok(())
}

/// A table map whose columns do not match the definition the read derived for its position means a change the
/// read did not see: naming its values would put them under the wrong columns.
fn check_table_map(table: &TableRef, relation: &Relation, table_map: &TableMapEvent<'_>) -> Result<()> {
    let count = usize::try_from(table_map.columns_count()).unwrap_or(usize::MAX);
    if count != relation.columns.len() {
        return Err(Error::SchemaMismatch {
            table: table.to_string(),
            message: format!(
                "the binlog has {count} columns where its definition then has {}",
                relation.columns.len()
            ),
        });
    }
    Ok(())
}
