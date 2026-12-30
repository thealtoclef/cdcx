use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use cdcx_core::{
    AlteredValues, BatchSize, BatchStream, ChangeBatch, Error as CoreError, Failure, Operation, ReadTally, TableRef,
};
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
use crate::json_diff::apply_json_edits;
use crate::position::{BinlogFile, FilePosition, Gtid, GtidSet, MysqlPosition, PositionKind, gtid_of};
use crate::session::{
    check_replica, check_server, check_server_uuid, check_start_available, connect, disconnect, parse_opts,
    read_binlog_ends, read_position, read_relations, read_server_uuid, read_status,
};
use crate::table::{Relation, TableBuffer};
use crate::types::{Altered, Cell, Charset, row_size};
use crate::xa::{
    TransactionAt, XaEvent, XaStatement, XaStep, match_commits, read_xa_prepare, read_xa_statement, take_prepares,
};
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
    /// where the read begins, a position a read returned or one read from the server: it yields the transactions
    /// after it, or not in it for a GTID set, and reads from before it an XA transaction prepared before it and
    /// committed after it
    pub start: MysqlPosition,
    /// the read ends once every transaction before it was read; the same kind as `start`
    pub stop: MysqlPosition,
    /// Require a replica server to log the changes it applies from its source.
    pub replica: bool,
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
    /// Require a replica server to log the changes it applies from its source.
    pub replica: bool,
}

/// The server's current end of the binlog, of the kind asked for: a read that stops there reads every transaction
/// committed before the call.
pub async fn current_position(connection: &str, options: PositionOptions) -> Result<MysqlPosition> {
    let kind = options.kind;
    let opts = parse_opts(connection)?;
    let mut conn = connect(&opts).await?;
    let position = match check_server(&mut conn, kind, options.replica).await {
        Ok(()) => read_position(&mut conn, kind).await,
        Err(err) => Err(err),
    };
    disconnect(conn).await;
    position
}

/// The checkpoint and server to validate with `binlog_health`.
#[derive(Debug, Clone)]
pub struct BinlogHealthOptions {
    pub position: MysqlPosition,
    /// Require a replica server to log the changes it applies from its source.
    pub replica: bool,
}

/// A validated checkpoint's distance from the end of the binlog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BinlogHealth {
    /// Estimated remaining bytes for a file position, or `None` for a GTID set.
    pub backlog_bytes: Option<u64>,
}

/// Validates a checkpoint against the server's binlog metadata without streaming any events.
pub async fn binlog_health(connection: &str, options: &BinlogHealthOptions) -> Result<BinlogHealth> {
    let opts = parse_opts(connection)?;
    let mut conn = connect(&opts).await?;
    let checked = async {
        let start = &options.position;
        check_server(&mut conn, start.kind(), options.replica).await?;
        match start {
            MysqlPosition::File(position) => {
                let actual_uuid = read_server_uuid(&mut conn).await?;
                check_server_uuid(&position.server_uuid, &actual_uuid)?;
            }
            MysqlPosition::Gtid(set) => {
                let (_, executed) = read_status(&mut conn).await?;
                check_executed(set, &executed)?;
            }
        }
        let backlog_bytes = check_start_available(&mut conn, start, true).await?;
        Ok(BinlogHealth { backlog_bytes })
    }
    .await;
    disconnect(conn).await;
    checked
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
    table_ids: HashMap<u64, Option<MappedTable>>,
    /// whether the transaction began with a `BEGIN` or `XA START` query, which an XID event, a `COMMIT` or
    /// `ROLLBACK` query, or an XA prepare ends; a DDL statement is a transaction of its own, without either
    in_begin: bool,
    /// the rows of the XA transaction the read is in, held until its prepare event: committed there in one phase,
    /// kept as prepared otherwise
    xa: Option<XaRows>,
    /// the two-phase XA transactions prepared and not yet decided, in binlog order
    prepared: Vec<Prepared>,
    /// the memory the rows of `prepared` take
    prepared_bytes: usize,
    buffers: BTreeMap<TableRef, Buffered>,
    buffered_rows: usize,
    buffered_bytes: usize,
    pending: VecDeque<ChangeBatch<MysqlPosition>>,
    transaction: Option<Transaction>,
    /// the binlog file the stream is in
    file: String,
    /// after the last transaction the read finished; the read resumes there, or before an undecided XA prepare
    position: MysqlPosition,
    /// how many transactions the read committed, which orders resume positions within the read
    commits: u64,
    stopping: bool,
    failure: Failure,
    /// what the read yielded, for the summary logged when it ends
    tally: ReadTally,
    /// row changes written as SQL statements, whose rows the read cannot see: how many, and where the first was
    statement_changes: (u64, Option<String>),
    /// values read other than as the source wrote them, for one warning per table, column and reason at the end
    altered: AlteredValues,
    /// rows of each table read without a row identity, since undoing a later DDL could not tell the one it had
    unidentified: BTreeMap<TableRef, u64>,
}

/// Rebuilds each JSON value of an after image that a partial update wrote as edits, from the before image's
/// document; edits that do not fit it leave the value null, counted as altered.
fn apply_partial_json(before: Option<&DecodedRow>, after: &mut DecodedRow) {
    for (index, cell) in after.cells.iter_mut().enumerate() {
        let Some(Cell::JsonEdits(edits)) = cell else {
            continue;
        };
        let document = match before.and_then(|before| before.cells.get(index)) {
            Some(Some(Cell::Text(document))) => apply_json_edits(document, edits).ok(),
            _ => None,
        };
        if document.is_none() {
            after.altered.push((index, Altered::UnappliedJsonEdits));
        }
        *cell = document.map(Cell::Text);
    }
}

/// A requested table a table map announced, with the character set of each column's values in its rows.
#[derive(Clone)]
struct MappedTable {
    table: TableRef,
    relation: Arc<Relation>,
    charsets: Arc<[Charset]>,
}

/// A row image's cells, and the columns whose value was read other than as written, with why.
struct DecodedRow {
    cells: Vec<Option<Cell>>,
    altered: Vec<(usize, Altered)>,
}

struct Buffered {
    /// the position a read resumes from to read this buffer's first row again, and its commit count
    resume: (u64, MysqlPosition),
    rows: TableBuffer,
}

/// The rows of requested tables an XA transaction changed, held in binlog order until it commits: at its prepare
/// event when it commits in one phase, at its `XA COMMIT` otherwise.
struct XaRows {
    xid: String,
    /// where the transaction's `XA START` is
    started: String,
    /// each requested table the transaction changed, with its columns then, in the order of its first row
    tables: Vec<(TableRef, Arc<Relation>)>,
    rows: Vec<HeldRow>,
    /// the memory the held rows take, values and their bookkeeping
    bytes: usize,
}

/// A two-phase XA transaction the read saw prepared and not yet decided.
struct Prepared {
    rows: XaRows,
    /// where its prepare's transaction begins, which a read by file position resumes from to read it again, and
    /// its GTID, which a position by GTID set leaves out so the next read receives it again
    at: TransactionAt,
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
    /// where its GTID event begins
    begin: BinlogFile,
    commit_timestamp_nanos: i64,
    gtid: Option<Gtid>,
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
        if let (MysqlPosition::File(start), MysqlPosition::File(stop)) = (&options.start, &options.stop) {
            if start.server_uuid != stop.server_uuid {
                return Err(Error::FileRangeServers {
                    start_uuid: start.server_uuid.clone(),
                    stop_uuid: stop.server_uuid.clone(),
                });
            }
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
        let source = BinlogSource {
            opts: &opts,
            server_id: options.server_id,
            server_uuid: &catalog.server_uuid,
            replica: options.replica,
        };

        // a start covers every XA transaction prepared before it and committed after it: a start the read did not
        // return, such as one read from the server while a transaction was prepared, is moved before such prepares
        let mut start = options.start.clone();
        let ddl = loop {
            let scanned = scan_ddl(&source, &start, &catalog.after).await?;
            if scanned.prepares.is_empty() && scanned.lone_commits.is_empty() {
                break scanned.ddl;
            }
            let prepares = locate_prepares(&source, &start, &scanned).await?;
            let count = prepares.len();
            start = cover_prepares(&start, prepares)?;
            tracing::info!(
                target: LOG_TARGET,
                from = %start,
                prepares = count,
                "Reading from before XA transactions prepared before the start and committed after it"
            );
        };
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
                position: source.file_position(position.clone()).to_string(),
            });
        }

        let (stream, file) = source.open_stream(&start).await?;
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
            position: start,
            options,
            histories,
            ddl_positions,
            table_ids: HashMap::new(),
            in_begin: false,
            xa: None,
            prepared: Vec::new(),
            prepared_bytes: 0,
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
            altered: AlteredValues::default(),
            unidentified: BTreeMap::new(),
        })
    }

    /// The position to resume from: a read from it yields every row this one has not. While an XA transaction is
    /// prepared and not yet decided it is before the prepare, so a read from it receives the transaction again.
    pub fn position(&self) -> MysqlPosition {
        self.resume()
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
                let xa = read_xa_statement(&sql);
                if sql.eq_ignore_ascii_case("BEGIN") {
                    self.in_begin = true;
                } else if let Some((statement, xid)) = xa {
                    self.handle_xa_statement(&header, statement, xid)?;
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
    fn begin_transaction(&mut self, header: &BinlogEventHeader, event: &GtidEvent, gtid: Option<Gtid>) -> Result<()> {
        let begin = self.begin_of(header);
        if self.reached_stop(&begin, gtid.as_ref()) {
            return self.stop();
        }
        let micros = i64::try_from(event.immediate_commit_timestamp())
            .map_err(|_| self.protocol(header.log_pos(), "commit timestamp out of range".to_owned()))?;
        self.transaction = Some(Transaction {
            begin,
            commit_timestamp_nanos: micros.saturating_mul(NANOS_PER_MICRO),
            gtid,
        });
        Ok(())
    }

    /// Whether a transaction starting at `begin`, with `gtid`, is past the stop.
    fn reached_stop(&self, begin: &BinlogFile, gtid: Option<&Gtid>) -> bool {
        match &self.options.stop {
            MysqlPosition::File(stop) => begin.partial_cmp(&stop.file).is_some_and(|order| order.is_ge()),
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

    /// Opens an XA transaction at its `XA START`, or decides a prepared one at its `XA COMMIT` or `XA ROLLBACK`,
    /// each a transaction of its own.
    fn handle_xa_statement(&mut self, header: &BinlogEventHeader, statement: XaStatement, xid: String) -> Result<()> {
        match statement {
            XaStatement::Start => {
                self.in_begin = true;
                self.xa = Some(XaRows {
                    xid,
                    started: self.begin_of(header).to_string(),
                    tables: Vec::new(),
                    rows: Vec::new(),
                    bytes: 0,
                });
                return Ok(());
            }
            XaStatement::Commit => {
                // a start covers every transaction prepared before it and committed after it, so the read saw the
                // prepare
                let index = self
                    .prepared
                    .iter()
                    .position(|prepared| prepared.rows.xid == xid)
                    .ok_or_else(|| Error::XaPrepareMissing {
                        xid: xid.clone(),
                        position: self.begin_of(header).to_string(),
                    })?;
                // the position covers the prepare until the commit ends: a batch flushed among its rows resumes
                // before it
                let rows = std::mem::take(&mut self.prepared[index].rows.rows);
                let tables = self.prepared[index].rows.tables.clone();
                self.commit_xa_rows(header, &tables, rows)?;
                self.forget_prepared(index);
            }
            XaStatement::Rollback => {
                // a rollback of a transaction prepared before the start drops rows the read never held
                if let Some(index) = self.prepared.iter().position(|prepared| prepared.rows.xid == xid) {
                    self.forget_prepared(index);
                }
            }
        }
        self.commit(header.log_pos());
        Ok(())
    }

    /// Ends an XA transaction at its prepare event. One that committed in one phase commits its rows here, as an
    /// XID event would. A two-phase one is only prepared: its rows wait for its `XA COMMIT`, maybe in a later read,
    /// and until it is decided the read's position covers its prepare. One of other tables is held too, so a
    /// position never passes a prepare whose commit a later read would meet without it.
    fn prepare_xa(&mut self, header: &BinlogEventHeader, body: &[u8]) -> Result<()> {
        let prepare = read_xa_prepare(body).map_err(|message| self.protocol(header.log_pos(), message))?;
        let xa = self
            .xa
            .take()
            .ok_or_else(|| self.protocol(header.log_pos(), "an XA prepare event without its XA START".to_owned()))?;
        if xa.xid != prepare.xid {
            return Err(self.protocol(
                header.log_pos(),
                format!("an XA prepare event of {} in transaction {}", prepare.xid, xa.xid),
            ));
        }
        if prepare.one_phase {
            self.commit_xa_rows(header, &xa.tables, xa.rows)?;
        } else {
            if self.prepared.iter().any(|prepared| prepared.rows.xid == xa.xid) {
                return Err(self.protocol(header.log_pos(), format!("XA transaction {} prepared twice", xa.xid)));
            }
            let transaction = self.transaction.as_ref().ok_or_else(|| {
                self.protocol(header.log_pos(), "an XA prepare event outside a transaction".to_owned())
            })?;
            if self.position.kind() == PositionKind::Gtid && transaction.gtid.is_none() {
                return Err(Error::XaWithoutGtid {
                    xid: xa.xid,
                    position: transaction.begin.to_string(),
                });
            }
            self.prepared_bytes += xa.bytes;
            self.prepared.push(Prepared {
                at: (transaction.begin.clone(), transaction.gtid.clone()),
                rows: xa,
            });
        }
        self.commit(header.log_pos());
        Ok(())
    }

    /// Yields an XA transaction's rows as committed by the transaction now ending: its prepare event in one phase,
    /// its `XA COMMIT` otherwise. They keep the positions they were written at, before rows of other transactions
    /// the read already yielded: the prepared transaction held its rows' locks until its commit, so no row of
    /// those changed the same keys.
    fn commit_xa_rows(
        &mut self,
        header: &BinlogEventHeader,
        tables: &[(TableRef, Arc<Relation>)],
        rows: Vec<HeldRow>,
    ) -> Result<()> {
        let commit_timestamp_nanos = self
            .transaction
            .as_ref()
            .map(|transaction| transaction.commit_timestamp_nanos)
            .ok_or_else(|| self.protocol(header.log_pos(), "an XA commit outside a transaction".to_owned()))?;
        for held in rows {
            let (table, relation) = tables
                .get(held.table)
                .cloned()
                .ok_or_else(|| self.protocol(header.log_pos(), "an XA row of no table".to_owned()))?;
            self.append(
                &table,
                &relation,
                held.operation,
                commit_timestamp_nanos,
                held.position,
                held.row,
            )?;
        }
        Ok(())
    }

    /// The position a read resumes from: after the last transaction the read finished, and before every XA
    /// transaction prepared and not yet decided, so the next read receives it again. By GTID set it leaves out
    /// each one's prepare; by file position it goes back to the earliest, and the next read reads again the
    /// transactions after it.
    fn resume(&self) -> MysqlPosition {
        // each prepare is before the position, as its transaction ended, and has a GTID when the read is by GTID set
        cover(&self.position, self.prepared.iter().map(|prepared| &prepared.at))
    }

    /// Forgets a prepared transaction once it is decided.
    fn forget_prepared(&mut self, index: usize) {
        let prepared = self.prepared.remove(index);
        self.prepared_bytes -= prepared.rows.bytes;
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
                if position.file.file != self.file {
                    position.file.file.clone_from(&self.file);
                }
                position.file.offset = u64::from(log_pos);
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
        }
        let mapped = match resolved {
            Some((table, relation)) => {
                let charsets =
                    read_charsets(&relation, table_map).map_err(|message| self.protocol(log_pos, message))?;
                Some(MappedTable {
                    table,
                    relation,
                    charsets,
                })
            }
            None => None,
        };
        self.table_ids.insert(table_map.table_id(), mapped);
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
                 their rows are not in the binlog; take a new snapshot of the tables they changed"
            );
        }
        cdcx_core::warn_altered!(LOG_TARGET, self.altered);
        for (table, count) in &self.unidentified {
            tracing::warn!(
                target: LOG_TARGET,
                %table,
                rows = count,
                "Rows written before a DDL that changed the table's row identity were read without a row identity, \
                 as which columns identified a row then is unknown; append them, or take a new snapshot of the table"
            );
        }
        tracing::info!(
            target: LOG_TARGET,
            position = %self.resume(),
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
        let Some(MappedTable {
            table,
            relation,
            charsets,
        }) = self.table_ids.get(&rows.table_id()).cloned().ok_or_else(|| {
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
                .map(|row| self.decode_row(&table, &relation, &charsets, row, log_pos))
                .transpose()?;
            let mut after = after
                .map(|row| self.decode_row(&table, &relation, &charsets, row, log_pos))
                .transpose()?;
            if let Some(after) = &mut after {
                apply_partial_json(before.as_ref(), after);
            }
            // each row image the change yields counts its altered values: an update's after image, and its before
            // image too when it moves the row, and a delete's before image
            let mut yielded = Vec::with_capacity(2);
            match (before, after) {
                (None, Some(after)) => yielded.push((Operation::Insert, after)),
                (Some(before), None) => yielded.push((Operation::Delete, before)),
                (Some(before), Some(after)) => {
                    // a changed key moves the row: the old key is gone; without a key, the old row is gone
                    if relation.moves_row(&before.cells, &after.cells) {
                        yielded.push((Operation::Delete, before));
                    }
                    yielded.push((Operation::Update, after));
                }
                (None, None) => {}
            }
            for (operation, row) in yielded {
                for &(index, why) in &row.altered {
                    self.altered.count(&table, &relation.columns[index].name, why.reason());
                }
                changes.push((operation, row.cells));
            }
        }
        if let Some(xa) = &mut self.xa {
            hold_xa_rows(
                xa,
                self.prepared_bytes,
                &table,
                &relation,
                row_position,
                changes,
                self.options.batch_bytes,
            )?;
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
        charsets: &[Charset],
        mut row: BinlogRow,
        log_pos: u32,
    ) -> Result<DecodedRow> {
        let mut decoded = DecodedRow {
            cells: Vec::with_capacity(relation.columns.len()),
            altered: Vec::new(),
        };
        for (index, column) in relation.columns.iter().enumerate() {
            let value = row
                .take(index)
                .ok_or_else(|| self.protocol(log_pos, format!("column {} missing from the row image", column.name)))?;
            let charset = charsets.get(index).copied().unwrap_or(Charset::UTF_8);
            let value = column
                .mysql_type
                .decode_binlog(value, charset)
                .map_err(|message| Error::Decode {
                    table: table.to_string(),
                    column: column.name.clone(),
                    position: format!("binlog position {}", self.at(log_pos)),
                    message,
                })?;
            if let Some(why) = value.altered {
                decoded.altered.push((index, why));
            }
            decoded.cells.push(value.cell);
        }
        Ok(decoded)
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
        if relation.identity_unknown && operation != Operation::Truncate {
            *self.unidentified.entry(table.clone()).or_default() += 1;
        }
        // a changed table definition starts a new batch with the new schema
        if self
            .buffers
            .get(table)
            .is_some_and(|buffered| buffered.rows.relation() != relation)
        {
            self.flush_table(table)?;
        }
        let resume = (self.commits, self.resume());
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
            let current = self.resume();
            let resume = self
                .buffers
                .values()
                .map(|other| &other.resume)
                .fold((self.commits, &current), |earliest, (commits, position)| {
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
        let mut resume = (self.commits, self.resume());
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
    server_uuid: String,
}

/// Checks the server, the positions and the requested tables, and reads the tables' columns.
async fn check_source(conn: &mut mysql_async::Conn, options: &ReadOptions) -> Result<Catalog> {
    check_server(conn, options.start.kind(), options.replica).await?;
    let server_uuid = read_server_uuid(conn).await?;
    if let MysqlPosition::File(start) = &options.start {
        check_server_uuid(&start.server_uuid, &server_uuid)?;
    }
    let (before, executed) = read_status(conn).await?;
    if let MysqlPosition::Gtid(start) = &options.start {
        check_executed(start, &executed)?;
        check_range(options)?;
    }
    check_start_available(conn, &options.start, false).await?;
    let relations = read_relations(conn, &options.tables).await?;
    let (after, set) = read_status(conn).await?;
    // the stream reaches a stop past the end of the binlog only once the server writes up to it
    let current = match &options.stop {
        MysqlPosition::File(stop) if stop.file.partial_cmp(&after).is_none_or(|order| order.is_gt()) => {
            Some(format!("file:{server_uuid}:{after}"))
        }
        MysqlPosition::Gtid(stop) if stop.partial_cmp(&set).is_none_or(|order| order.is_gt()) => {
            Some(format!("gtid:{set}"))
        }
        _ => None,
    };
    if let Some(current) = current {
        return Err(Error::StopAhead {
            stop: options.stop.to_string(),
            current,
        });
    }
    Ok(Catalog {
        relations,
        before_key: before.as_u64()?,
        after,
        server_uuid,
    })
}

/// MySQL's GTID dump checks only transactions of the server itself, and streams past the others.
fn check_executed(start: &GtidSet, executed: &GtidSet) -> Result<()> {
    let missing = start.difference(executed);
    if missing.is_empty() {
        Ok(())
    } else {
        Err(Error::StartNotExecuted {
            start: format!("gtid:{start}"),
            missing: missing.to_string(),
        })
    }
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

/// The connections for one read must agree with the catalog on the binlog coordinate space, including when a
/// GTID read uses native file offsets for DDL and XA lookups.
struct BinlogSource<'a> {
    opts: &'a mysql_async::Opts,
    server_id: u32,
    server_uuid: &'a str,
    replica: bool,
}

impl BinlogSource<'_> {
    fn file_position(&self, file: BinlogFile) -> MysqlPosition {
        MysqlPosition::File(FilePosition {
            file,
            server_uuid: self.server_uuid.to_owned(),
        })
    }

    async fn connect(&self) -> Result<mysql_async::Conn> {
        let mut conn = connect(self.opts).await?;
        let checked = async {
            let actual = read_server_uuid(&mut conn).await?;
            check_server_uuid(self.server_uuid, &actual)?;
            check_replica(&mut conn, self.replica).await
        }
        .await;
        if let Err(err) = checked {
            disconnect(conn).await;
            return Err(err);
        }
        Ok(conn)
    }

    /// Streams the binlog from `start`, without blocking at its end.
    async fn open_stream(&self, start: &MysqlPosition) -> Result<(BinlogStream, String)> {
        let conn = self.connect().await?;
        let request = BinlogStreamRequest::new(self.server_id).with_non_blocking();
        let (request, file) = match start {
            MysqlPosition::File(start) => (
                request
                    .with_filename(start.file.file.as_bytes())
                    .with_pos(start.file.offset),
                start.file.file.clone(),
            ),
            MysqlPosition::Gtid(start) => (request.with_gtid().with_gtid_set(start.to_sids()?), String::new()),
        };
        let stream = conn.get_binlog_stream(request).await.map_err(|source| Error::Mysql {
            context: "requesting the binlog stream".to_owned(),
            source,
        })?;
        Ok((stream, file))
    }
}

/// Holds an XA transaction's rows until it commits. `batch_bytes` caps what a read holds as it caps a batch: past
/// it, counting the rows held for transactions prepared and not yet decided, the read fails.
fn hold_xa_rows(
    xa: &mut XaRows,
    held_elsewhere: usize,
    table: &TableRef,
    relation: &Arc<Relation>,
    position: u64,
    changes: Vec<(Operation, Vec<Option<Cell>>)>,
    batch_bytes: usize,
) -> Result<()> {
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
    if xa.bytes + held_elsewhere > batch_bytes {
        return Err(Error::XaTooLarge {
            xid: xa.xid.clone(),
            position: xa.started.clone(),
            batch_bytes,
        });
    }
    Ok(())
}

/// Where a binlog file's first event begins, after its 4-byte magic number.
const FILE_START: u64 = 4;

/// A table DDL statement, with its position as a number and in the binlog.
type PositionedDdl = (u64, BinlogFile, Ddl);

/// What the read's pass over the binlog for DDL found.
struct ScannedDdl {
    ddl: Vec<PositionedDdl>,
    /// the prepares, in regions a GTID dump skipped, of `XA COMMIT`s the read receives, by XID
    prepares: Vec<(String, TransactionAt)>,
    /// each `XA COMMIT` whose prepare is before everything the pass saw, with where the commit begins
    lone_commits: Vec<(String, BinlogFile)>,
    /// where the first transaction the dump sent begins
    first_sent: Option<BinlogFile>,
}

/// The table DDL from `start` to `end`. The read names a row's columns by undoing, from the catalog, the DDL after
/// it, so it needs every DDL before it decodes the first row: the binlog is streamed once for them, reading no row.
///
/// A GTID start may hold transactions written after ones it lacks, as a start with a gap does. The dump skips
/// them, and with them any DDL they hold that rows the read yields precede, so each region the dump skipped after
/// the first transaction it sent is read again by file position, for its DDL only.
async fn scan_ddl(source: &BinlogSource<'_>, start: &MysqlPosition, end: &BinlogFile) -> Result<ScannedDdl> {
    let end_key = end.as_u64()?;
    let scan = scan_stream(source, start, end_key, true).await?;
    let mut ddl = scan.ddl;
    let mut skipped_xa = Vec::new();
    for (from, to) in scan.skipped {
        let to_key = to.as_u64()?.min(end_key);
        if from.as_u64()? < to_key {
            let region = scan_stream(source, &source.file_position(from), to_key, true).await?;
            ddl.extend(region.ddl);
            skipped_xa.extend(region.xa);
        }
    }
    ddl.sort_by_key(|(at, ..)| *at);
    let uncovered = match_commits(&scan.xa, &skipped_xa)?;
    Ok(ScannedDdl {
        ddl,
        prepares: uncovered.prepares,
        lone_commits: uncovered.lone,
        first_sent: scan.first_sent,
    })
}

/// Where the transaction of each `XA COMMIT` the read receives without its prepare was prepared: in a region the
/// dump skipped, or before the first transaction the read receives, in the binlog files before it, nearest first.
/// A prepare the binlog no longer holds fails the read.
async fn locate_prepares(
    source: &BinlogSource<'_>,
    start: &MysqlPosition,
    scanned: &ScannedDdl,
) -> Result<Vec<(String, TransactionAt)>> {
    let mut found = scanned.prepares.clone();
    let mut wanted = scanned.lone_commits.clone();
    let Some(first) = wanted.first().cloned() else {
        return Ok(found);
    };
    let missing = |(xid, commit): &(String, BinlogFile)| Error::XaPrepareMissing {
        xid: xid.clone(),
        position: commit.to_string(),
    };
    let anchor = match start {
        MysqlPosition::File(start) => start.file.clone(),
        MysqlPosition::Gtid(_) => scanned.first_sent.clone().ok_or_else(|| Error::Protocol {
            position: first.1.to_string(),
            message: "an XA COMMIT the dump sent before any transaction".to_owned(),
        })?,
    };
    let mut conn = source.connect().await?;
    let files = read_binlog_ends(&mut conn).await;
    disconnect(conn).await;
    let files = files?;
    // the server purged the file since the read checked its start
    let last = files
        .iter()
        .position(|end| end.file == anchor.file)
        .ok_or_else(|| missing(&first))?;
    for index in (0..=last).rev() {
        let bound = match files.get(index + 1) {
            Some(next) if index < last => BinlogFile {
                file: next.file.clone(),
                offset: 0,
            },
            _ => anchor.clone(),
        };
        let region_start = source.file_position(BinlogFile {
            file: files[index].file.clone(),
            offset: FILE_START,
        });
        let region = scan_stream(source, &region_start, bound.as_u64()?, false).await?;
        take_prepares(&region.xa, &mut wanted, &mut found)?;
        if wanted.is_empty() {
            break;
        }
    }
    match wanted.first() {
        Some(commit) => Err(missing(commit)),
        None => Ok(found),
    }
}

/// A start before `start` that covers each prepare, all before it: by file position where the earliest begins, by
/// GTID set `start` without their GTIDs.
fn cover_prepares(start: &MysqlPosition, prepares: Vec<(String, TransactionAt)>) -> Result<MysqlPosition> {
    let mut ordered = prepares
        .into_iter()
        .map(|(xid, at)| Ok((at.0.as_u64()?, xid, at)))
        .collect::<Result<Vec<_>>>()?;
    ordered.sort_by_key(|(key, ..)| *key);
    if start.kind() == PositionKind::Gtid
        && let Some((_, xid, (begin, _))) = ordered.iter().find(|(.., (_, gtid))| gtid.is_none())
    {
        return Err(Error::XaWithoutGtid {
            xid: xid.clone(),
            position: begin.to_string(),
        });
    }
    let covered = cover(start, ordered.iter().map(|(.., at)| at));
    match covered.partial_cmp(start) {
        Some(order) if order.is_lt() => Ok(covered),
        _ => Err(Error::Protocol {
            position: start.to_string(),
            message: "an XA transaction committed after the start was not prepared before it".to_owned(),
        }),
    }
}

/// `position` held back before each prepare, given in binlog order and each before it: by file position to where
/// the first begins, by GTID set without their GTIDs.
fn cover<'a>(position: &MysqlPosition, prepares: impl IntoIterator<Item = &'a TransactionAt>) -> MysqlPosition {
    let mut prepares = prepares.into_iter().peekable();
    let Some((first, _)) = prepares.peek().copied() else {
        return position.clone();
    };
    match position {
        MysqlPosition::File(position) => MysqlPosition::File(FilePosition {
            file: first.clone(),
            server_uuid: position.server_uuid.clone(),
        }),
        MysqlPosition::Gtid(set) => {
            let mut held = GtidSet::default();
            for (source, number) in prepares.filter_map(|(_, gtid)| gtid.clone()) {
                held.insert(source, number);
            }
            MysqlPosition::Gtid(set.difference(&held))
        }
    }
}

/// What one pass over the binlog found.
struct DdlScan {
    ddl: Vec<PositionedDdl>,
    /// the regions of the binlog a GTID dump skipped after the first transaction it sent, from the end of the last
    /// event it sent to where it resumed, within one file
    skipped: Vec<(BinlogFile, BinlogFile)>,
    first_sent: Option<BinlogFile>,
    /// the two-phase prepares and the XA decisions the pass saw, in binlog order
    xa: Vec<XaEvent>,
}

/// Streams the binlog from `start` up to `end_key` for its table DDL when `collect_ddl`, its XA transactions, and
/// the regions a GTID dump skipped.
async fn scan_stream(
    source: &BinlogSource<'_>,
    start: &MysqlPosition,
    end_key: u64,
    collect_ddl: bool,
) -> Result<DdlScan> {
    let (mut stream, mut file) = source.open_stream(start).await?;
    let mut scan = DdlScan {
        ddl: Vec::new(),
        skipped: Vec::new(),
        first_sent: None,
        xa: Vec::new(),
    };
    // where the scan reached, to name in an error: the end of the last event it read
    let mut reached = start.to_string();
    // the end of the last event sent in the current file, once the dump sent a transaction: a dump by GTID set
    // sends a heartbeat where it resumes after skipping transactions the set holds
    let mut sent_end: Option<u64> = None;
    // the transaction the stream is in
    let mut transaction: Option<TransactionAt> = None;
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
            let protocol = |message: String| Error::Protocol {
                position: begin.to_string(),
                message,
            };
            let data = event.read_data().map_err(|source| protocol(source.to_string()))?;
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
                Some(EventData::GtidEvent(gtid)) => {
                    scan.first_sent.get_or_insert_with(|| begin.clone());
                    transaction = Some((begin.clone(), Some(gtid_of(&gtid))));
                }
                Some(EventData::AnonymousGtidEvent(_)) => {
                    scan.first_sent.get_or_insert_with(|| begin.clone());
                    transaction = Some((begin.clone(), None));
                }
                Some(EventData::XaPrepareLogEvent(body)) => {
                    let prepare = read_xa_prepare(&body).map_err(protocol)?;
                    if !prepare.one_phase {
                        let at = transaction
                            .clone()
                            .ok_or_else(|| protocol("an XA prepare event outside a transaction".to_owned()))?;
                        scan.xa.push(XaEvent {
                            xid: prepare.xid,
                            step: XaStep::Prepare,
                            at,
                        });
                    }
                }
                Some(EventData::QueryEvent(query)) => {
                    let sql = query.query();
                    match read_xa_statement(&sql) {
                        Some((statement @ (XaStatement::Commit | XaStatement::Rollback), xid)) => {
                            let at = transaction
                                .clone()
                                .ok_or_else(|| protocol(format!("XA decision of {xid} outside a transaction")))?;
                            let step = match statement {
                                XaStatement::Commit => XaStep::Commit,
                                _ => XaStep::Rollback,
                            };
                            scan.xa.push(XaEvent { xid, step, at });
                        }
                        Some((XaStatement::Start, _)) => {}
                        None if collect_ddl => {
                            let statements = parse_ddl(&sql, &query.schema()).map_err(|message| Error::Ddl {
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
                        None => {}
                    }
                }
                _ => {}
            }
            if sent_end.is_none() && scan.first_sent.is_some() {
                sent_end = Some(log_pos);
            } else {
                sent_end = sent_end.map(|_| log_pos);
            }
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

/// The character set of each column's values in a table map's rows, UTF-8 for a column that is not text: rows
/// written before a conversion (`CONVERT TO CHARACTER SET`) carry their old one, which the catalog no longer shows.
fn read_charsets(relation: &Relation, table_map: &TableMapEvent<'_>) -> std::result::Result<Arc<[Charset]>, String> {
    let metadata = |e: std::io::Error| format!("table map metadata: {e}");
    let extractor = OptionalMetaExtractor::new(table_map.iter_optional_meta()).map_err(metadata)?;
    // in the order of the character columns, as mysql_common's row decoding takes them
    let mut ids = extractor.iter_charset();
    let mut charsets = Vec::with_capacity(relation.columns.len());
    for (index, column) in relation.columns.iter().enumerate() {
        let column_type = table_map
            .get_column_type(index)
            .map_err(|e| format!("column {}: {e}", column.name))?;
        if !column_type.is_some_and(|column_type| column_type.is_character_type()) {
            charsets.push(Charset::UTF_8);
            continue;
        }
        let id = ids
            .next()
            .transpose()
            .map_err(metadata)?
            .ok_or_else(|| format!("no character set for column {}", column.name))?;
        charsets.push(Charset::from_mysql(Collation::from(CollationId::from(id)).charset));
    }
    Ok(charsets.into())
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
