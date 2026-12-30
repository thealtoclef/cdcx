use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use cdcx_core::{
    AlteredValues, BatchSize, BatchStream, ChangeBatch, ChunkSplit, Error as CoreError, Failure, KeyColumn, Operation,
    Page, PageCount, ReadTally, SnapshotChunk, SnapshotPartition, SnapshotPlanOptions, SnapshotSource,
    SnapshotTimeouts, SplitBasis, TableRef, check_chunk_partition, check_chunk_split, require_key_values,
    size_next_page,
};
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Row, Value};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::session::{
    connect, disconnect, parse_opts, query_drop, query_rows, quote_identifier, quote_literal, quote_table_name,
    read_table, required, text, unexpected,
};
use crate::table::{Relation, TableBuffer};
use crate::types::{Cell, Source};
use crate::{Error, LOG_TARGET, Result};

/// A snapshot row's position: before every change.
const SNAPSHOT_POSITION: u64 = 0;
/// The page statement's start time, in microseconds since the Unix epoch.
const SNAPSHOT_TIME: &str = "CAST(UNIX_TIMESTAMP(NOW(6)) * 1000000 AS SIGNED)";
const NANOS_PER_MICRO: i64 = 1_000;
/// Rows a streamed chunk's statement reads ahead of the batch being built: enough to keep the server sending
/// while a batch is decoded, few enough that memory stays bounded whatever the chunk's size.
const STREAM_ROWS_AHEAD: usize = 1_024;

/// How to split a MySQL table's snapshot.
#[derive(Debug, Clone)]
pub struct PlanOptions {
    pub plan: SnapshotPlanOptions,
    pub timeouts: SnapshotTimeouts,
}

/// How to read one chunk of a table's snapshot.
#[derive(Debug, Clone)]
pub struct SnapshotOptions {
    pub chunk: SnapshotChunk,
    pub timeouts: SnapshotTimeouts,
    /// rows per batch
    pub batch_rows: usize,
    /// value bytes per batch, at most `MAX_BATCH_BYTES`
    pub batch_bytes: usize,
}

/// Splits a table's snapshot into chunks of about `chunk_rows` rows each, by ranges of its row identity. It steps
/// through the key's index one chunk at a time, so each planning query reads at most `chunk_rows` index entries.
/// A partitioned table is split along its partitions, each chunk reading one. The first chunk of the table, or of
/// each partition, is open at its start and the last at its end, so rows with keys added after planning are still
/// read. A table without a row identity is split by ranges of its first B-tree index's leading column, each holding
/// every row of the values in it, or, with no such index, is one chunk per partition.
pub async fn plan_snapshot(connection: &str, options: &PlanOptions) -> Result<Vec<SnapshotChunk>> {
    let mut conn = connect_snapshot(connection, options.timeouts).await?;
    let planned = cdcx_core::plan_snapshot(&mut Planner { conn: &mut conn }, &options.plan).await;
    disconnect(conn).await;
    // the bounds stay out of the log, since key values can be personal data
    if let Ok(chunks) = &planned {
        tracing::info!(
            target: LOG_TARGET,
            table = %options.plan.table,
            chunks = chunks.len(),
            partitions = cdcx_core::count_partitions(chunks),
            chunk_rows = options.plan.chunk_rows,
            "Planned a snapshot"
        );
    }
    planned
}

async fn connect_snapshot(connection: &str, timeouts: SnapshotTimeouts) -> Result<Conn> {
    let lock = timeouts
        .lock
        .map(|d| check_timeout("lock", d, Duration::from_secs(31_536_000)))
        .transpose()?
        .map(|d| d.as_nanos().div_ceil(1_000_000_000));
    let statement = statement_millis(timeouts)?;
    let opts = parse_opts(connection)?;
    let mut conn = connect(&opts).await?;
    let query = match (lock, statement) {
        (Some(lock), Some(statement)) => {
            format!("SET SESSION lock_wait_timeout = {lock}, SESSION max_execution_time = {statement}")
        }
        (Some(lock), None) => format!("SET SESSION lock_wait_timeout = {lock}"),
        (None, Some(statement)) => format!("SET SESSION max_execution_time = {statement}"),
        (None, None) => return Ok(conn),
    };
    if let Err(error) = query_drop(&mut conn, &query).await {
        disconnect(conn).await;
        return Err(error);
    }
    Ok(conn)
}

/// The statement timeout in MySQL's milliseconds, rounded up.
fn statement_millis(timeouts: SnapshotTimeouts) -> Result<Option<u128>> {
    Ok(timeouts
        .statement
        .map(|d| check_timeout("statement", d, Duration::from_millis(u64::from(u32::MAX))))
        .transpose()?
        .map(|d| d.as_nanos().div_ceil(1_000_000)))
}

fn check_timeout(kind: &'static str, timeout: Duration, max: Duration) -> Result<Duration> {
    if timeout.is_zero() || timeout > max {
        return Err(CoreError::InvalidSnapshotTimeout {
            kind,
            timeout,
            min: Duration::from_nanos(1),
            max,
        }
        .into());
    }
    Ok(timeout)
}

struct Planner<'a> {
    conn: &'a mut Conn,
}

impl SnapshotSource for Planner<'_> {
    type Error = Error;

    async fn read_split(&mut self, table: &TableRef) -> Result<SplitBasis> {
        Ok(read_table(self.conn, table).await?.1)
    }

    async fn read_partitions(&mut self, table: &TableRef) -> Result<Vec<SnapshotPartition>> {
        read_partitions(self.conn, table).await
    }

    async fn read_bound(
        &mut self,
        table: &TableRef,
        partition: Option<&str>,
        key: &[KeyColumn],
        start: Option<&[Option<String>]>,
        rows: u64,
        distinct: bool,
    ) -> Result<Option<Vec<Option<String>>>> {
        let names: Vec<String> = key.iter().map(|column| column.name.clone()).collect();
        let start = require_key_values(table, &names, start)?;
        let start = start.as_deref();
        // whether the bound fell on the start's value, or on NULL, compared by the server in the column's collation,
        // where values that differ as text can be equal
        let repeats = match (distinct, start, key.first()) {
            (true, Some(start), Some(column)) => format!(
                ", {} <=> {}",
                quote_identifier(&column.name),
                build_literal(column, &start[0])?
            ),
            (true, None, Some(column)) => format!(", {} IS NULL", quote_identifier(&column.name)),
            _ => String::new(),
        };
        let query = format!(
            "SELECT {}{repeats} FROM {}{} ORDER BY {} LIMIT 1 OFFSET {rows}",
            build_key_texts(key),
            build_from(table, partition),
            build_range_filter(key, start.map(|start| (start, Bound::AtOrAfter)), None)?,
            build_key_order(key),
        );
        let rows = query_rows(self.conn, &query).await?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        if !repeats.is_empty() && required(row, key.len(), &query)? == "1" {
            // the chunk holds every row of that value, so it ends before the next one
            let next = match start {
                Some(start) => build_range_filter(key, Some((start, Bound::After)), None)?,
                None => format!(" WHERE {} IS NOT NULL", build_key_order(key)),
            };
            let query = format!(
                "SELECT {} FROM {}{next} ORDER BY {} LIMIT 1",
                build_key_texts(key),
                build_from(table, partition),
                build_key_order(key),
            );
            let rows = query_rows(self.conn, &query).await?;
            return rows
                .first()
                .map(|row| read_key_texts(row, key.len(), &query))
                .transpose();
        }
        read_key_texts(row, key.len(), &query).map(Some)
    }

    async fn read_pages(&mut self, table: &TableRef, _: Option<&str>) -> Result<PageCount> {
        Err(unexpected(
            "planning a snapshot",
            format!("a split of table {table} by its pages, which MySQL never splits a table by"),
        ))
    }
}

/// The key's values in text form, from the first `columns` columns of a row.
fn read_key_texts(row: &Row, columns: usize, query: &str) -> Result<Vec<Option<String>>> {
    (0..columns)
        .map(|index| required(row, index, query).map(Some))
        .collect()
}

/// The table, or one partition of it, which holds its own index of the row identity.
fn build_from(table: &TableRef, partition: Option<&str>) -> String {
    match partition {
        Some(partition) => format!(
            "{} PARTITION ({})",
            quote_table_name(table),
            quote_identifier(partition)
        ),
        None => quote_table_name(table),
    }
}

/// The table's partitions in their order, each with the bound that says which rows it holds; none for a table
/// that is not partitioned. Subpartitions are read with their partition.
async fn read_partitions(conn: &mut Conn, table: &TableRef) -> Result<Vec<SnapshotPartition>> {
    let query = format!(
        "SELECT PARTITION_NAME, PARTITION_METHOD, PARTITION_EXPRESSION, PARTITION_DESCRIPTION \
         FROM information_schema.PARTITIONS WHERE TABLE_SCHEMA = {} AND TABLE_NAME = {} \
         AND PARTITION_NAME IS NOT NULL AND (SUBPARTITION_ORDINAL_POSITION IS NULL OR SUBPARTITION_ORDINAL_POSITION = 1) \
         ORDER BY PARTITION_ORDINAL_POSITION",
        quote_literal(&table.schema),
        quote_literal(&table.name)
    );
    let partitions = query_rows(conn, &query)
        .await?
        .iter()
        .map(|row| {
            Ok(CatalogPartition {
                name: required(row, 0, &query)?,
                method: required(row, 1, &query)?,
                expression: text(row, 2, &query)?.unwrap_or_default(),
                description: text(row, 3, &query)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(describe_partitions(&partitions))
}

/// A partition as the catalog lists it.
struct CatalogPartition {
    name: String,
    method: String,
    expression: String,
    /// the values a range partition holds keys below, or a list partition holds; none for hash and key
    description: Option<String>,
}

/// Each partition's bound: everything that decides which rows it holds. A range partition holds the keys from the
/// previous partition's upper bound to its own, so a split of the partition below changes it too; a hash or key
/// partition holds the rows that hash to its place among all partitions, so a change of their number changes it.
fn describe_partitions(partitions: &[CatalogPartition]) -> Vec<SnapshotPartition> {
    let count = partitions.len();
    partitions
        .iter()
        .enumerate()
        .map(|(index, partition)| {
            let method = format!("{} ({})", partition.method, partition.expression);
            let values = partition.description.as_deref().unwrap_or_default();
            let bound = match partition.method.as_str() {
                "RANGE" | "RANGE COLUMNS" => match index.checked_sub(1).map(|below| &partitions[below].description) {
                    Some(Some(lower)) => format!("{method} VALUES FROM ({lower}) LESS THAN ({values})"),
                    _ => format!("{method} VALUES LESS THAN ({values})"),
                },
                "LIST" | "LIST COLUMNS" => format!("{method} VALUES IN ({values})"),
                _ => format!("{method} PARTITION {} OF {count}", index + 1),
            };
            SnapshotPartition {
                name: partition.name.clone(),
                bound,
            }
        })
        .collect()
}

/// How a key's text form is written: hexadecimal for binary strings, whose bytes need not be text, and MySQL's
/// own text for every other type.
fn is_binary(sql_type: &str) -> bool {
    ["binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"]
        .iter()
        .any(|kind| sql_type == *kind || sql_type.starts_with(&format!("{kind}(")))
}

fn is_number(sql_type: &str) -> bool {
    [
        "tinyint",
        "smallint",
        "mediumint",
        "int",
        "bigint",
        "decimal",
        "numeric",
        "year",
    ]
    .iter()
    .any(|kind| {
        sql_type == *kind || sql_type.starts_with(&format!("{kind}(")) || sql_type.starts_with(&format!("{kind} "))
    })
}

/// The key's columns in their text form.
fn build_key_texts(key: &[KeyColumn]) -> String {
    key.iter()
        .map(|column| {
            let name = quote_identifier(&column.name);
            match is_binary(&column.sql_type) {
                true => format!("HEX({name})"),
                false => format!("CAST({name} AS CHAR)"),
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn build_key_order(key: &[KeyColumn]) -> String {
    key.iter()
        .map(|column| quote_identifier(&column.name))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A key value in text form as a literal of its column's type. Numbers are written bare, never compared as text or
/// as a double; binary strings as hexadecimal; anything else as a string MySQL converts to the column's type.
fn build_literal(column: &KeyColumn, value: &str) -> Result<String> {
    let invalid = || Error::InvalidBound {
        column: column.name.clone(),
        value: value.to_owned(),
    };
    if is_number(&column.sql_type) {
        let digits = value.strip_prefix('-').unwrap_or(value);
        let valid = !digits.is_empty()
            && digits.chars().all(|c| c.is_ascii_digit() || c == '.')
            && digits.chars().filter(|&c| c == '.').count() <= 1;
        return match valid {
            true => Ok(value.to_owned()),
            false => Err(invalid()),
        };
    }
    if is_binary(&column.sql_type) {
        return match value.len().is_multiple_of(2) && value.chars().all(|c| c.is_ascii_hexdigit()) {
            true => Ok(format!("X'{value}'")),
            false => Err(invalid()),
        };
    }
    Ok(quote_literal(value))
}

#[derive(Debug, Clone, Copy)]
enum Bound {
    AtOrAfter,
    After,
    Before,
}

/// `WHERE` rows whose key is in a range, as comparisons of the key's columns in key order spelled out: MySQL
/// serves them from the row identity's index, which InnoDB clusters the table on.
fn build_range_filter(key: &[KeyColumn], lower: Option<(&[String], Bound)>, end: Option<&[String]>) -> Result<String> {
    let predicates = [lower, end.map(|end| (end, Bound::Before))]
        .into_iter()
        .flatten()
        .map(|(values, bound)| build_key_comparison(key, values, bound))
        .collect::<Result<Vec<_>>>()?;
    Ok(match predicates.is_empty() {
        true => String::new(),
        false => format!(" WHERE {}", predicates.join(" AND ")),
    })
}

/// The key compared to `values` in key order: `(a, b) > (x, y)` as `a > x OR (a = x AND b > y)`.
fn build_key_comparison(key: &[KeyColumn], values: &[String], bound: Bound) -> Result<String> {
    if values.len() != key.len() {
        return Err(Error::Core(CoreError::UnexpectedResult {
            query: String::new(),
            message: format!("a bound of {} values for a key of {} columns", values.len(), key.len()),
        }));
    }
    let literals = key
        .iter()
        .zip(values)
        .map(|(column, value)| build_literal(column, value))
        .collect::<Result<Vec<_>>>()?;
    let last = key.len() - 1;
    let terms: Vec<String> = (0..key.len())
        .map(|index| {
            let mut parts: Vec<String> = (0..index)
                .map(|earlier| format!("{} = {}", quote_identifier(&key[earlier].name), literals[earlier]))
                .collect();
            let operator = match (bound, index == last) {
                (Bound::AtOrAfter, true) => ">=",
                (Bound::AtOrAfter | Bound::After, _) => ">",
                (Bound::Before, _) => "<",
            };
            parts.push(format!(
                "{} {operator} {}",
                quote_identifier(&key[index].name),
                literals[index]
            ));
            format!("({})", parts.join(" AND "))
        })
        .collect();
    Ok(format!("({})", terms.join(" OR ")))
}

/// Reads one chunk of a table's snapshot as Arrow batches, through the same decoding as the change reader. Each
/// page is one statement of its own, which takes no lock beyond the metadata lock any read takes while it runs. A
/// chunk of a table without a row identity has no key to page by, so it is read in one statement whose rows stream
/// in as batches; the caller's pace sets how long it runs, so the statement timeout does not bound it.
pub struct MysqlSnapshot {
    conn: Option<Conn>,
    /// the statement streaming a value group or a whole table, on the task that holds the connection meanwhile
    stream: Option<Streaming>,
    /// a chunk without a row identity: where its next page starts; `None` once it was read
    cursor: Option<Lower>,
    /// batches of the last page of a chunk without a row identity, which can hold more values than one batch
    queued: VecDeque<ChangeBatch<()>>,
    /// what sets the statement timeout back after a streamed statement, which runs without it
    restore_timeout: String,
    chunk: SnapshotChunk,
    relation: Option<Arc<Relation>>,
    /// the chunk's bounds, which a MySQL key never holds NULL in
    start: Option<Vec<String>>,
    end: Option<Vec<String>>,
    /// key of the last row read, in text form; the next page starts after it
    after: Option<Vec<String>>,
    page_rows: usize,
    limits: BatchSize,
    failure: Failure,
    /// what the chunk yielded, for the summary logged when it ends
    tally: ReadTally,
    /// values read other than as the source wrote them, for one warning per column and reason when it ends
    altered: AlteredValues,
}

impl MysqlSnapshot {
    /// Checks that the table still splits as the chunk was planned and has its partition bound, then reads nothing
    /// until the first batch.
    pub async fn start(connection: &str, options: SnapshotOptions) -> Result<Self> {
        let limits = BatchSize {
            rows: options.batch_rows,
            bytes: options.batch_bytes,
        };
        limits.check()?;
        let chunk = &options.chunk;
        let start = require_key_values(&chunk.table, &chunk.key, chunk.start.as_deref())?;
        let end = require_key_values(&chunk.table, &chunk.key, chunk.end.as_deref())?;
        let cursor = match (&chunk.split, start.as_deref()) {
            (ChunkSplit::Identity, _) => None,
            (_, Some([start])) => Some(Lower::AtOrAfter(start.clone())),
            (_, _) => Some(Lower::Nulls),
        };
        let restore_timeout = match statement_millis(options.timeouts)? {
            Some(millis) => format!("SET SESSION max_execution_time = {millis}"),
            None => "SET SESSION max_execution_time = DEFAULT".to_owned(),
        };
        let mut conn = connect_snapshot(connection, options.timeouts).await?;
        let checked = async {
            // timestamps are read as UTC dates and times, as the binlog's are instants
            query_drop(&mut conn, "SET time_zone = '+00:00'").await?;
            check_chunk_split(&options.chunk, &read_table(&mut conn, &options.chunk.table).await?.1)?;
            check_chunk_partition(&options.chunk, &read_partitions(&mut conn, &options.chunk.table).await?)?;
            Ok::<(), Error>(())
        }
        .await;
        if let Err(err) = checked {
            disconnect(conn).await;
            return Err(err);
        }
        tracing::info!(
            target: LOG_TARGET,
            table = %options.chunk.table,
            partition = options.chunk.partition.as_ref().map(|partition| partition.name.as_str()),
            "Snapshot chunk started"
        );
        Ok(Self {
            conn: Some(conn),
            stream: None,
            cursor,
            queued: VecDeque::new(),
            restore_timeout,
            chunk: options.chunk,
            relation: None,
            start,
            end,
            after: None,
            page_rows: limits.rows,
            limits,
            failure: Failure::default(),
            tally: ReadTally::start(),
            altered: AlteredValues::default(),
        })
    }

    async fn read_next_batch(&mut self) -> Result<Option<ChangeBatch<()>>> {
        if self.chunk.split != ChunkSplit::Identity {
            return self.read_unkeyed_batch().await;
        }
        let Some(mut conn) = self.conn.take() else {
            return Ok(None);
        };
        let page = self.read_page(&mut conn).await;
        self.conn = Some(conn);
        match page? {
            Some((buffer, exhausted)) => {
                if exhausted {
                    self.close().await;
                }
                let batch = buffer.finish(())?;
                self.tally.count(&batch);
                tracing::debug!(
                    target: LOG_TARGET,
                    table = %self.chunk.table,
                    rows = batch.batch().num_rows(),
                    "Yielded a batch"
                );
                if exhausted {
                    self.log_end();
                }
                Ok(Some(batch))
            }
            None => {
                self.close().await;
                self.log_end();
                Ok(None)
            }
        }
    }

    fn log_end(&self) {
        cdcx_core::warn_altered!(LOG_TARGET, self.altered);
        tracing::info!(
            target: LOG_TARGET,
            table = %self.chunk.table,
            partition = self.chunk.partition.as_ref().map(|partition| partition.name.as_str()),
            batches = self.tally.batches(),
            rows = self.tally.rows(),
            bytes = self.tally.bytes(),
            elapsed_ms = self.tally.elapsed().as_millis(),
            "Snapshot chunk ended"
        );
    }

    /// Reads the next page: the batch, and whether the chunk has no rows after it.
    async fn read_page(&mut self, conn: &mut Conn) -> Result<Option<(TableBuffer, bool)>> {
        let table = self.chunk.table.clone();
        let (relation, split) = read_table(conn, &table).await?;
        check_chunk_split(&self.chunk, &split)?;
        check_chunk_partition(&self.chunk, &read_partitions(conn, &table).await?)?;
        let key = self.chunk.key_columns();
        let relation = Arc::new(relation);
        // a changed definition starts a batch of its own, as it does for changes
        let relation = match &self.relation {
            Some(previous) if **previous == *relation => Arc::clone(previous),
            _ => {
                self.relation = Some(Arc::clone(&relation));
                relation
            }
        };
        let limit = self.page_rows;
        let lower = match &self.after {
            Some(after) => Some((after.as_slice(), Bound::After)),
            None => self.start.as_deref().map(|start| (start, Bound::AtOrAfter)),
        };
        let columns = relation
            .columns
            .iter()
            .map(|column| quote_identifier(&column.name))
            .collect::<Vec<_>>()
            .join(", ");
        let query = format!(
            "SELECT {columns}, {}, {SNAPSHOT_TIME} FROM {}{} ORDER BY {} LIMIT {limit}",
            build_key_texts(&key),
            build_from(
                &table,
                self.chunk.partition.as_ref().map(|partition| partition.name.as_str())
            ),
            build_range_filter(&key, lower, self.end.as_deref())?,
            build_key_order(&key),
        );
        // the binary protocol, so values arrive typed as the binlog's do
        let rows: Vec<mysql_async::Row> = conn.exec(query.as_str(), ()).await.map_err(|source| Error::Mysql {
            context: format!("reading a snapshot page of table {table}"),
            source,
        })?;
        // checked again after the read: a statement that moved rows out of the partition between the check above
        // and the read committed before the read began, and shows here
        check_chunk_partition(&self.chunk, &read_partitions(conn, &table).await?)?;
        // every row of the page carries the statement's one start time, its commit time as a snapshot row
        let time_column = relation.columns.len() + key.len();
        let commit_timestamp_nanos = match rows.first() {
            Some(row) => read_commit_time(row, time_column, &query)?,
            None => 0,
        };
        let mut buffer = TableBuffer::new(table.clone(), Arc::clone(&relation));
        let mut last = None;
        let mut full = false;
        for row in &rows {
            if full {
                break;
            }
            let cells = decode_snapshot_row(&relation, row, &table, &mut self.altered)?;
            buffer.append(Operation::Snapshot, commit_timestamp_nanos, SNAPSHOT_POSITION, cells);
            let offset = relation.columns.len();
            last = Some(
                (0..key.len())
                    .map(|index| required(row, offset + index, &query))
                    .collect::<Result<Vec<String>>>()?,
            );
            full = buffer.bytes() >= self.limits.bytes;
        }
        if buffer.len() == 0 {
            return Ok(None);
        }
        self.after = last;
        self.page_rows = size_next_page(
            Page {
                rows: buffer.len(),
                bytes: buffer.bytes(),
                full,
                limit,
            },
            self.limits,
        );
        if self.page_rows != limit {
            tracing::debug!(
                target: LOG_TARGET,
                table = %self.chunk.table,
                from = limit,
                to = self.page_rows,
                "Resized the snapshot page"
            );
        }
        let exhausted = !full && rows.len() < limit;
        Ok(Some((buffer, exhausted)))
    }

    /// The next batch of a chunk without a row identity: one queued from the last page, the next of a streamed
    /// statement, or the first of the next page.
    async fn read_unkeyed_batch(&mut self) -> Result<Option<ChangeBatch<()>>> {
        loop {
            if let Some(batch) = self.queued.pop_front() {
                return Ok(Some(self.count_batch(batch)));
            }
            if self.stream.is_some() {
                match self.read_stream_batch().await? {
                    Some(batch) => return Ok(Some(self.count_batch(batch))),
                    None => continue,
                }
            }
            let Some(mut conn) = self.conn.take() else {
                return Ok(None);
            };
            if self.cursor.is_none() {
                disconnect(conn).await;
                self.log_end();
                return Ok(None);
            }
            let streamed = match self.read_unkeyed_page(&mut conn).await {
                Ok(Some(query)) => query_drop(&mut conn, "SET SESSION max_execution_time = 0")
                    .await
                    .map(|()| query),
                Ok(None) => {
                    self.conn = Some(conn);
                    continue;
                }
                Err(error) => Err(error),
            };
            match streamed {
                Ok(query) => {
                    let (sender, rows) = mpsc::channel(STREAM_ROWS_AHEAD);
                    let task = tokio::spawn(stream_rows(conn, query, self.chunk.clone(), sender));
                    self.stream = Some(Streaming { rows, task });
                }
                Err(error) => {
                    self.conn = Some(conn);
                    return Err(error);
                }
            }
        }
    }

    fn count_batch(&mut self, batch: ChangeBatch<()>) -> ChangeBatch<()> {
        self.tally.count(&batch);
        tracing::debug!(
            target: LOG_TARGET,
            table = %self.chunk.table,
            rows = batch.batch().num_rows(),
            "Yielded a batch"
        );
        batch
    }

    /// Reads the next page of a chunk without a row identity into batches, or the statement to stream when the
    /// rest is one group of equal values larger than a page, or the whole table without an index.
    ///
    /// A page holds whole groups of equal values, so the next starts at a value no row read had: a query of the
    /// index alone finds the value one page ahead, compared by the server in the column's collation, where values
    /// that differ as text can be equal, and the page reads the values before it. When every row up to it holds
    /// one value, that group is streamed alone.
    async fn read_unkeyed_page(&mut self, conn: &mut Conn) -> Result<Option<String>> {
        let table = self.chunk.table.clone();
        let (relation, split) = read_table(conn, &table).await?;
        check_chunk_split(&self.chunk, &split)?;
        check_chunk_partition(&self.chunk, &read_partitions(conn, &table).await?)?;
        let relation = Arc::new(relation);
        let relation = match &self.relation {
            Some(previous) if **previous == *relation => Arc::clone(previous),
            _ => {
                self.relation = Some(Arc::clone(&relation));
                relation
            }
        };
        let columns = relation
            .columns
            .iter()
            .map(|column| quote_identifier(&column.name))
            .collect::<Vec<_>>()
            .join(", ");
        let from = build_from(
            &table,
            self.chunk.partition.as_ref().map(|partition| partition.name.as_str()),
        );
        let (ChunkSplit::Index { name }, Some(column), Some(lower)) =
            (&self.chunk.split, self.chunk.key_columns().pop(), self.cursor.clone())
        else {
            self.cursor = None;
            return Ok(Some(format!("SELECT {columns}, {SNAPSHOT_TIME} FROM {from}")));
        };
        let from = format!("{from} FORCE INDEX ({})", quote_identifier(name));
        let order = quote_identifier(&column.name);
        let end = self.end.as_ref().and_then(|end| end.first()).map(String::as_str);
        let cut_query = format!(
            "SELECT {}, {order} IS NULL FROM {from}{} ORDER BY {order} LIMIT 1 OFFSET {}",
            build_key_texts(std::slice::from_ref(&column)),
            build_group_filter(&column, &lower, None, end)?,
            self.limits.rows,
        );
        let cut = query_rows(conn, &cut_query).await?;
        let cut = match cut.first() {
            None => None,
            Some(row) if required(row, 1, &cut_query)? == "1" => {
                // more NULLs than a page holds
                self.cursor = Some(Lower::NotNull);
                return Ok(Some(format!(
                    "SELECT {columns}, {SNAPSHOT_TIME} FROM {from} WHERE {order} IS NULL"
                )));
            }
            Some(row) => Some(required(row, 0, &cut_query)?),
        };
        let query = format!(
            "SELECT {columns}, {SNAPSHOT_TIME} FROM {from}{} ORDER BY {order}",
            build_group_filter(&column, &lower, cut.as_deref(), end)?,
        );
        let rows: Vec<Row> = conn.exec(query.as_str(), ()).await.map_err(|source| Error::Mysql {
            context: format!("reading a snapshot page of table {table}"),
            source,
        })?;
        check_chunk_partition(&self.chunk, &read_partitions(conn, &table).await?)?;
        match cut {
            Some(cut) if rows.is_empty() => {
                // one value holds every row up to the cut
                let group = format!(
                    "SELECT {columns}, {SNAPSHOT_TIME} FROM {from} WHERE {order} = {}",
                    build_literal(&column, &cut)?
                );
                self.cursor = Some(Lower::After(cut));
                return Ok(Some(group));
            }
            Some(cut) => self.cursor = Some(Lower::AtOrAfter(cut)),
            None => self.cursor = None,
        }
        self.queue_rows(&relation, &rows, &query)?;
        Ok(None)
    }

    /// Queues a page's rows as batches of at most `batch_rows` rows and about `batch_bytes` of values.
    fn queue_rows(&mut self, relation: &Arc<Relation>, rows: &[Row], query: &str) -> Result<()> {
        let table = self.chunk.table.clone();
        let time_column = relation.columns.len();
        let mut buffer = TableBuffer::new(table.clone(), Arc::clone(relation));
        for row in rows {
            let commit = read_commit_time(row, time_column, query)?;
            let cells = decode_snapshot_row(relation, row, &table, &mut self.altered)?;
            buffer.append(Operation::Snapshot, commit, SNAPSHOT_POSITION, cells);
            if buffer.len() >= self.limits.rows || buffer.bytes() >= self.limits.bytes {
                let full = std::mem::replace(&mut buffer, TableBuffer::new(table.clone(), Arc::clone(relation)));
                self.queued.push_back(full.finish(())?);
            }
        }
        if buffer.len() > 0 {
            self.queued.push_back(buffer.finish(())?);
        }
        Ok(())
    }

    /// The next batch of the streamed statement, or `None` once it ended, with its connection back and its
    /// statement timeout restored.
    async fn read_stream_batch(&mut self) -> Result<Option<ChangeBatch<()>>> {
        let (Some(stream), Some(relation)) = (&mut self.stream, &self.relation) else {
            return Ok(None);
        };
        let table = self.chunk.table.clone();
        let mut buffer = TableBuffer::new(table.clone(), Arc::clone(relation));
        let time_column = relation.columns.len();
        let mut ended = false;
        while buffer.len() < self.limits.rows && buffer.bytes() < self.limits.bytes {
            let row = match stream.rows.recv().await {
                Some(Ok(Some(row))) => row,
                Some(Ok(None)) => {
                    ended = true;
                    break;
                }
                Some(Err(error)) => return Err(error),
                None => {
                    return Err(unexpected(
                        "streaming a snapshot chunk",
                        format!("the rows of table {table} ended before the statement did"),
                    ));
                }
            };
            let commit = read_commit_time(&row, time_column, "a snapshot chunk")?;
            let cells = decode_snapshot_row(relation, &row, &table, &mut self.altered)?;
            buffer.append(Operation::Snapshot, commit, SNAPSHOT_POSITION, cells);
        }
        if ended && let Some(stream) = self.stream.take() {
            let conn = stream.task.await.ok().flatten().ok_or_else(|| {
                unexpected(
                    "streaming a snapshot chunk",
                    format!("the connection reading table {table} did not come back"),
                )
            })?;
            self.conn = Some(conn);
            if let Some(conn) = self.conn.as_mut() {
                query_drop(conn, &self.restore_timeout).await?;
            }
        }
        match buffer.len() {
            0 => Ok(None),
            _ => Ok(Some(buffer.finish(())?)),
        }
    }

    async fn close(&mut self) {
        if let Some(conn) = self.conn.take() {
            disconnect(conn).await;
        }
    }
}

/// A statement streaming on its own task, which holds the connection until the statement ends.
struct Streaming {
    /// each row, then `None` at the statement's end
    rows: mpsc::Receiver<Result<Option<Row>>>,
    /// the connection, back once the statement ended
    task: JoinHandle<Option<Conn>>,
}

/// Where the next page of a chunk without a row identity starts, along its index's leading column.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Lower {
    /// the chunk open at its start: the NULLs, then the lowest value
    Nulls,
    /// the values from this one
    AtOrAfter(String),
    /// the values after this one
    After(String),
    /// every value, the NULLs already read
    NotNull,
}

/// `WHERE` rows of an index's leading column from `lower` to before `cut` and the chunk's `end`.
fn build_group_filter(column: &KeyColumn, lower: &Lower, cut: Option<&str>, end: Option<&str>) -> Result<String> {
    let name = quote_identifier(&column.name);
    let mut predicates = match lower {
        Lower::Nulls => Vec::new(),
        Lower::AtOrAfter(value) => vec![format!("{name} >= {}", build_literal(column, value)?)],
        Lower::After(value) => vec![format!("{name} > {}", build_literal(column, value)?)],
        Lower::NotNull => vec![format!("{name} IS NOT NULL")],
    };
    let below = [cut, end]
        .into_iter()
        .flatten()
        .map(|value| Ok(format!("{name} < {}", build_literal(column, value)?)))
        .collect::<Result<Vec<_>>>()?;
    match (lower, below.is_empty()) {
        (_, true) => {}
        (Lower::Nulls, false) => predicates.push(format!("({} OR {name} IS NULL)", below.join(" AND "))),
        (_, false) => predicates.extend(below),
    }
    Ok(match predicates.is_empty() {
        true => String::new(),
        false => format!(" WHERE {}", predicates.join(" AND ")),
    })
}

/// Reads a streamed statement on the connection, sending each row, then `None` once the partition is checked
/// again after it, and gives the connection back; or sends the error that ended it. A dropped receiver ends it:
/// the connection is closed without reading the statement's remaining rows, which ends the statement on the server.
async fn stream_rows(
    mut conn: Conn,
    query: String,
    chunk: SnapshotChunk,
    sender: mpsc::Sender<Result<Option<Row>>>,
) -> Option<Conn> {
    let streamed = async {
        let failed = |source| Error::Mysql {
            context: format!("reading a snapshot chunk of table {}", chunk.table),
            source,
        };
        let mut result = conn.exec_iter(query.as_str(), ()).await.map_err(failed)?;
        while let Some(row) = result.next().await.map_err(failed)? {
            if sender.send(Ok(Some(row))).await.is_err() {
                return Ok(false);
            }
        }
        drop(result);
        check_chunk_partition(&chunk, &read_partitions(&mut conn, &chunk.table).await?)?;
        Ok::<bool, Error>(true)
    }
    .await;
    match streamed {
        Ok(true) => {
            let _ = sender.send(Ok(None)).await;
            Some(conn)
        }
        Ok(false) => None,
        Err(error) => {
            let _ = sender.send(Err(error)).await;
            None
        }
    }
}

/// A snapshot row's values, decoded as the change reader decodes them, counting those read other than as written.
fn decode_snapshot_row(
    relation: &Relation,
    row: &Row,
    table: &TableRef,
    altered: &mut AlteredValues,
) -> Result<Vec<Option<Cell>>> {
    let mut cells = Vec::with_capacity(relation.columns.len());
    for (index, column) in relation.columns.iter().enumerate() {
        let value = row.as_ref(index).cloned().unwrap_or(Value::NULL);
        let value = column
            .mysql_type
            .decode(value, Source::Snapshot)
            .map_err(|message| Error::Decode {
                table: table.to_string(),
                column: column.name.clone(),
                position: "a snapshot".to_owned(),
                message,
            })?;
        if let Some(why) = value.altered {
            altered.count(table, &column.name, why.reason());
        }
        cells.push(value.cell);
    }
    Ok(cells)
}

/// The statement's start time a row carries in column `index`, in nanoseconds since the Unix epoch.
fn read_commit_time(row: &Row, index: usize, query: &str) -> Result<i64> {
    Ok(required(row, index, query)?
        .parse::<i64>()
        .map_err(|_| unexpected(query, format!("column {index} is not a time in microseconds")))?
        .saturating_mul(NANOS_PER_MICRO))
}

impl BatchStream for MysqlSnapshot {
    type Position = ();
    type Error = Error;

    /// The next batch of at most `batch_rows` rows, ended early once it holds `batch_bytes` of values, or `None`
    /// once the chunk was read. After an error the read is over: every later call fails too.
    async fn next_batch(&mut self) -> Result<Option<ChangeBatch<()>>> {
        self.failure.check(|| CoreError::SnapshotFailed)?;
        let next = self.read_next_batch().await;
        if self.failure.record(&next) {
            self.conn = None;
            self.stream = None;
            self.queued.clear();
        }
        next
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> Vec<KeyColumn> {
        vec![
            KeyColumn {
                name: "tenant".to_owned(),
                sql_type: "bigint unsigned".to_owned(),
            },
            KeyColumn {
                name: "code".to_owned(),
                sql_type: "varbinary(16)".to_owned(),
            },
        ]
    }

    #[test]
    fn spells_out_a_key_comparison_with_typed_literals() {
        let values = ["7".to_owned(), "00FF".to_owned()];

        let filter = build_range_filter(&key(), Some((&values, Bound::AtOrAfter)), None).unwrap();

        assert_eq!(
            filter,
            " WHERE ((`tenant` > 7) OR (`tenant` = 7 AND `code` >= X'00FF'))"
        );
    }

    #[test]
    fn rejects_a_bound_that_is_not_a_literal_of_its_type() {
        let values = ["7 OR 1=1".to_owned(), "00".to_owned()];

        assert!(build_range_filter(&key(), None, Some(&values)).is_err());
    }

    fn catalog(name: &str, method: &str, description: Option<&str>) -> CatalogPartition {
        CatalogPartition {
            name: name.to_owned(),
            method: method.to_owned(),
            expression: "`region`".to_owned(),
            description: description.map(str::to_owned),
        }
    }

    #[test]
    fn bounds_a_list_partition_by_its_values_and_a_range_one_by_the_partition_below() {
        let list = describe_partitions(&[catalog("eu", "LIST COLUMNS", Some("'de','fr'"))]);
        let range = describe_partitions(&[
            catalog("a", "RANGE COLUMNS", Some("'m'")),
            catalog("b", "RANGE COLUMNS", Some("MAXVALUE")),
        ]);

        assert_eq!(list[0].bound, "LIST COLUMNS (`region`) VALUES IN ('de','fr')");
        assert_eq!(
            range[1].bound,
            "RANGE COLUMNS (`region`) VALUES FROM ('m') LESS THAN (MAXVALUE)"
        );
    }

    #[test]
    fn reads_a_partition_through_a_quoted_name() {
        let table = TableRef::new("test", "t");

        assert_eq!(build_from(&table, Some("p`1")), "`test`.`t` PARTITION (`p``1`)");
        assert_eq!(build_from(&table, None), "`test`.`t`");
    }

    #[test]
    fn bounds_a_page_of_index_values_below_its_cut_and_the_chunk_s_end_with_nulls_in_the_open_chunk() {
        let column = KeyColumn {
            name: "grp".to_owned(),
            sql_type: "int".to_owned(),
        };

        assert_eq!(
            build_group_filter(&column, &Lower::Nulls, Some("5"), Some("9")).unwrap(),
            " WHERE (`grp` < 5 AND `grp` < 9 OR `grp` IS NULL)"
        );
        assert_eq!(build_group_filter(&column, &Lower::Nulls, None, None).unwrap(), "");
        assert_eq!(
            build_group_filter(&column, &Lower::AtOrAfter("5".to_owned()), None, Some("9")).unwrap(),
            " WHERE `grp` >= 5 AND `grp` < 9"
        );
        assert_eq!(
            build_group_filter(&column, &Lower::After("5".to_owned()), Some("7"), None).unwrap(),
            " WHERE `grp` > 5 AND `grp` < 7"
        );
        assert_eq!(
            build_group_filter(&column, &Lower::NotNull, None, None).unwrap(),
            " WHERE `grp` IS NOT NULL"
        );
    }

    #[test]
    fn quotes_a_string_bound() {
        let column = KeyColumn {
            name: "id".to_owned(),
            sql_type: "char(36)".to_owned(),
        };

        assert_eq!(build_literal(&column, "it's").unwrap(), "'it''s'");
    }
}
