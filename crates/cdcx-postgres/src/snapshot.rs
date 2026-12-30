use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use tokio::task::JoinHandle;
use tokio_postgres::Client;

use super::session::{
    Relation as CatalogRelation, connect, disconnect, parse_config, query_value, quote_identifier, quote_literal,
    quote_table_name, read_identity, read_rows, read_type_catalog, simple_query, wait_for_position,
};
use super::table::{Relation, TableBuffer};
use cdcx_core::{
    AlteredValues, BatchSize, BatchStream, ChangeBatch, ChunkSplit, Error as CoreError, Failure, KeyColumn, Operation,
    Page, PageCount, ReadTally, SnapshotChunk, SnapshotPartition, SnapshotPlanOptions, SnapshotSource,
    SnapshotTimeouts, SplitBasis, TableRef, check_chunk_partition, check_chunk_split, require_key_values,
    require_page_bound, size_next_page,
};

use crate::{Error, LOG_TARGET, Lsn, Result};

/// `_cdc_position` of a snapshot row: before every change, so a change row for the same key sorts after it.
const SNAPSHOT_POSITION: u64 = 0;
/// The page transaction's start time, in microseconds since the Unix epoch.
const SNAPSHOT_TIME_QUERY: &str = "SELECT (EXTRACT(EPOCH FROM now()) * 1000000)::int8::text";
/// Pages spread across a table whose rows planning counts, to size chunks of pages: a bounded read of 256 KiB at the
/// default block size.
const SAMPLED_PAGES: u64 = 32;
/// The bytes of a page at the default block size, which caps a range of pages at a batch's bytes of them.
const PAGE_BYTES: u64 = 8192;

/// A table's snapshot to plan.
#[derive(Debug, Clone)]
pub struct PlanOptions {
    /// the table and its rows per chunk
    pub plan: SnapshotPlanOptions,
    /// the position the table's change reads start from: the plan reads the server's state at or after it, so a
    /// partition created before it has its chunks; the primary's, or a position a hot standby of it reaches
    pub position: Lsn,
    /// how long to wait for the server to reach `position`, as a hot standby does by replaying its primary's WAL
    pub position_wait: Duration,
    /// per-lock and per-statement limits for snapshot work after the position wait; `None` preserves the setting
    pub timeouts: SnapshotTimeouts,
}

/// What to read in a snapshot chunk.
#[derive(Debug, Clone)]
pub struct SnapshotOptions {
    pub chunk: SnapshotChunk,
    /// the position the table's change reads start from: the chunk reads the server's state at or after it, so no
    /// change before it is missing from both
    pub position: Lsn,
    /// how long to wait for the server to reach `position`, as a hot standby does by replaying its primary's WAL
    pub position_wait: Duration,
    /// per-lock and per-statement limits for snapshot work after the position wait; `None` preserves the setting
    pub timeouts: SnapshotTimeouts,
    /// rows per batch
    pub batch_rows: usize,
    /// value bytes per batch, at most `MAX_BATCH_BYTES`
    pub batch_bytes: usize,
}

/// A table as a snapshot reads it: how to name it in a query and how it splits, by its row identity's columns and
/// types, or, without one, by its pages.
struct KeyedTable {
    /// the table's OID, which tells it from a table created again under its name
    oid: String,
    from: String,
    split: SplitBasis,
}

/// Leaf partitions of a table, as qualified names already quoted where needed (`quote_ident`), with their bounds: the tables that hold
/// its rows. Nested partitioned tables hold none themselves; a table that is not partitioned has no leaves. A
/// leaf's bound changes only by detaching it, which also takes its rows out of the table.
const LEAF_PARTITIONS_QUERY: &str = "SELECT quote_ident(n.nspname) || '.' || quote_ident(c.relname), \
     c.relkind::text, c.oid::text, pg_get_expr(c.relpartbound, c.oid) FROM pg_partition_tree({oid}::oid) t JOIN pg_class c ON c.oid = t.relid \
     JOIN pg_namespace n ON n.oid = c.relnamespace WHERE t.isleaf AND t.level > 0";

/// A leaf partition: its qualified name, its bound and its OID.
struct Leaf {
    partition: SnapshotPartition,
    oid: String,
}

/// The table's leaf partitions in name order; a leaf that is not a table, such as a foreign table, is an error.
async fn read_leaves(client: &Client, table: &TableRef, oid: &str, name: Option<&str>) -> Result<Vec<Leaf>> {
    let mut query = LEAF_PARTITIONS_QUERY.replace("{oid}", &quote_literal(oid));
    if let Some(name) = name {
        query.push_str(&format!(
            " AND quote_ident(n.nspname) || '.' || quote_ident(c.relname) = {}",
            quote_literal(name)
        ));
    }
    query.push_str(" ORDER BY 1");
    let leaves = read_rows(client, &query, |row| match row {
        [Some(name), Some(kind), Some(oid), Some(bound)] => {
            Some((name.clone(), kind.clone(), oid.clone(), bound.clone()))
        }
        _ => None,
    })
    .await?;
    leaves
        .into_iter()
        .map(|(name, kind, oid, bound)| match kind.as_str() {
            "r" => Ok(Leaf {
                partition: SnapshotPartition { name, bound },
                oid,
            }),
            other => Err(Error::UnsupportedRelation {
                table: format!("{name}, a partition of {table},"),
                kind: other.to_owned(),
            }),
        })
        .collect()
}

/// A leaf partition of the table by name, matched against the catalog's names, never parsed as SQL; one that is no
/// longer a leaf of the table is an error.
async fn read_leaf(client: &Client, table: &TableRef, oid: &str, name: &str) -> Result<Leaf> {
    read_leaves(client, table, oid, Some(name))
        .await?
        .pop()
        .ok_or_else(|| partition_missing(table, name))
}

/// The error for a chunk's partition that is no longer the one it was planned on.
fn partition_missing(table: &TableRef, name: &str) -> Error {
    Error::Core(CoreError::SnapshotPartitionMissing {
        table: table.to_string(),
        partition: name.to_owned(),
    })
}

/// The leaf partition a chunk reads, which still holds the rows it held when the chunk was planned.
async fn read_chunk_leaf(
    client: &Client,
    chunk: &SnapshotChunk,
    partition: &SnapshotPartition,
    oid: &str,
) -> Result<Leaf> {
    let leaf = read_leaf(client, &chunk.table, oid, &partition.name).await?;
    check_chunk_partition(chunk, std::slice::from_ref(&leaf.partition))?;
    Ok(leaf)
}

/// Splits a table's snapshot into chunks of about `chunk_rows` rows each, by ranges of its row identity. It steps
/// through the key's index one chunk at a time, so each planning query reads at most `chunk_rows` index entries.
/// A partitioned table is split along its leaf partitions, each chunk reading one leaf. The first chunk of the
/// table, or of each leaf, is open at its start and the last at its end, so rows with keys added after planning
/// are still read. A table without a row identity is split by ranges of its pages, sized by the rows on pages
/// sampled across it; its last chunk is open at its end, so pages added after planning are still read.
///
/// The server is the primary without synchronous replication, or a hot standby that has replayed up to `position`.
pub async fn plan_snapshot(connection: &str, options: &PlanOptions) -> Result<Vec<SnapshotChunk>> {
    let (client, task) =
        snapshot_session(connection, options.position, options.position_wait, options.timeouts).await?;
    let plan = async {
        let table = read_keyed_table(&client, &options.plan.table).await?;
        let mut ranges = KeyRanges {
            client: &client,
            table,
            leaves: Vec::new(),
        };
        cdcx_core::plan_snapshot(&mut ranges, &options.plan).await
    }
    .await;
    disconnect(client, task).await;
    if let Ok(chunks) = &plan {
        log_plan(&options.plan, chunks);
    }
    plan
}

/// Opens a dedicated snapshot session. The new limits do not apply to the replay-position check.
async fn snapshot_session(
    connection: &str,
    position: Lsn,
    position_wait: Duration,
    timeouts: SnapshotTimeouts,
) -> Result<(Client, JoinHandle<()>)> {
    let lock = timeout_ms("lock", timeouts.lock)?;
    let statement = timeout_ms("statement", timeouts.statement)?;
    let config = parse_config(connection)?;
    let (client, task) = connect(&config).await?;
    let ready = async {
        wait_for_position(&client, position, position_wait).await?;
        for (setting, millis) in [("lock_timeout", lock), ("statement_timeout", statement)] {
            if let Some(millis) = millis {
                simple_query(&client, &format!("SET {setting} = {millis}")).await?;
            }
        }
        Ok::<_, Error>(())
    }
    .await;
    match ready {
        Ok(()) => Ok((client, task)),
        Err(error) => {
            disconnect(client, task).await;
            Err(error)
        }
    }
}

fn timeout_ms(kind: &'static str, timeout: Option<Duration>) -> Result<Option<i32>> {
    let Some(timeout) = timeout else {
        return Ok(None);
    };
    let min = Duration::from_nanos(1);
    let max = Duration::from_millis(i32::MAX as u64);
    if timeout < min || timeout > max {
        return Err(CoreError::InvalidSnapshotTimeout {
            kind,
            timeout,
            min,
            max,
        }
        .into());
    }
    Ok(Some(timeout.as_nanos().div_ceil(1_000_000) as i32))
}

/// Logs a plan's size; its bounds stay out of the log, since key values can be personal data.
fn log_plan(options: &SnapshotPlanOptions, chunks: &[SnapshotChunk]) {
    tracing::info!(
        target: LOG_TARGET,
        table = %options.table,
        chunks = chunks.len(),
        partitions = cdcx_core::count_partitions(chunks),
        chunk_rows = options.chunk_rows,
        "Planned a snapshot"
    );
}

/// Answers the planning queries of one table on one connection.
struct KeyRanges<'a> {
    client: &'a Client,
    table: KeyedTable,
    /// the leaf partitions as read once for the plan, so each bound query needs no catalog query of its own
    leaves: Vec<Leaf>,
}

impl SnapshotSource for KeyRanges<'_> {
    type Error = Error;

    async fn read_split(&mut self, _: &TableRef) -> Result<SplitBasis> {
        read_chunk_basis(self.client, &self.table, None).await
    }

    async fn read_partitions(&mut self, table: &TableRef) -> Result<Vec<SnapshotPartition>> {
        self.leaves = read_leaves(self.client, table, &self.table.oid, None).await?;
        Ok(self.leaves.iter().map(|leaf| leaf.partition.clone()).collect())
    }

    async fn read_bound(
        &mut self,
        table: &TableRef,
        partition: Option<&str>,
        key: &[KeyColumn],
        start: Option<&[Option<String>]>,
        rows: u64,
    ) -> Result<Option<Vec<Option<String>>>> {
        let names: Vec<String> = key.iter().map(|column| column.name.clone()).collect();
        let start = require_key_values(table, &names, start)?;
        let start = start.as_deref();
        let query = match partition {
            Some(partition) => {
                let leaf = self
                    .leaves
                    .iter()
                    .find(|leaf| leaf.partition.name == partition)
                    .ok_or_else(|| partition_missing(table, partition))?;
                build_next_bound_query(&self.table.on_leaf(leaf), start, rows)
            }
            None => build_next_bound_query(&self.table, start, rows),
        };
        simple_query(self.client, &query)
            .await?
            .into_iter()
            .next()
            .map(|row| row.into_iter().collect::<Option<Vec<String>>>())
            .map(|values| {
                values
                    .map(|values| values.into_iter().map(Some).collect())
                    .ok_or_else(|| {
                        Error::from(CoreError::UnexpectedResult {
                            query: query.clone(),
                            message: "a row identity value is NULL".to_owned(),
                        })
                    })
            })
            .transpose()
    }

    async fn read_pages(&mut self, table: &TableRef, partition: Option<&str>) -> Result<PageCount> {
        let (oid, from) = match partition {
            Some(partition) => {
                let leaf = self
                    .leaves
                    .iter()
                    .find(|leaf| leaf.partition.name == partition)
                    .ok_or_else(|| partition_missing(table, partition))?;
                (leaf.oid.clone(), self.table.on_leaf(leaf).from)
            }
            None => (self.table.oid.clone(), self.table.from.clone()),
        };
        let pages = read_page_count(self.client, &oid).await?;
        let query = build_sample_query(&from, pages);
        let sampled_rows = parse_number(&query, &query_value(self.client, &query).await?)?;
        Ok(PageCount {
            pages,
            sampled_pages: pages.min(SAMPLED_PAGES),
            sampled_rows,
            storage: read_storage(self.client, &oid).await?,
        })
    }
}

/// The live rows on `SAMPLED_PAGES` single pages spread evenly across a table or leaf of `pages` pages, or on every
/// page of a smaller one, each counted by a TID range scan that reads only its page. Pages spread across the table
/// size its chunks by all of it: its first pages alone can be empty, as in a queue whose oldest rows were deleted.
fn build_sample_query(from: &str, pages: u64) -> String {
    let count = |start: u64, end: u64| {
        format!("(SELECT count(*) FROM {from} WHERE ctid >= '({start},0)'::tid AND ctid < '({end},0)'::tid)")
    };
    let counts = match pages <= SAMPLED_PAGES {
        true => vec![count(0, pages)],
        false => (0..SAMPLED_PAGES)
            .map(|index| {
                let page = index * pages / SAMPLED_PAGES;
                count(page, page + 1)
            })
            .collect(),
    };
    format!("SELECT ({})::text", counts.join(" + "))
}

/// The pages a table or leaf holds now, by the size of its main fork.
async fn read_page_count(client: &Client, oid: &str) -> Result<u64> {
    let query = format!(
        "SELECT (pg_relation_size({}::oid::regclass) / current_setting('block_size')::int8)::text",
        quote_literal(oid)
    );
    parse_number(&query, &query_value(client, &query).await?)
}

fn parse_number(query: &str, text: &str) -> Result<u64> {
    text.parse().map_err(|e| {
        Error::Core(CoreError::UnexpectedResult {
            query: query.to_owned(),
            message: format!("{text}: {e}"),
        })
    })
}

/// The storage of a table's or a leaf's rows: its file, none for a partitioned table, whose leaves hold its rows. A
/// rewrite (`VACUUM FULL`, `CLUSTER`, `TRUNCATE`, a column type change) moves the rows to a new file, on other pages
/// than a plan of the old one named. Another leaf added, dropped or rewritten leaves it as it was.
async fn read_storage(client: &Client, oid: &str) -> Result<String> {
    let query = format!(
        "SELECT coalesce(pg_relation_filenode({}::oid)::text, '')",
        quote_literal(oid)
    );
    query_value(client, &query).await
}

/// What a chunk splits by now. A chunk of pages records the storage of what it reads, the leaf's own for a leaf's
/// chunk, so a change to another leaf leaves it valid; planning records the same.
async fn read_chunk_basis(client: &Client, table: &KeyedTable, leaf_oid: Option<&str>) -> Result<SplitBasis> {
    Ok(match &table.split {
        SplitBasis::Pages { .. } => SplitBasis::Pages {
            storage: read_storage(client, leaf_oid.unwrap_or(&table.oid)).await?,
        },
        split => split.clone(),
    })
}

/// The key `chunk_rows` rows after `start` in key order, which ends the chunk that begins at `start`.
fn build_next_bound_query(table: &KeyedTable, start: Option<&[String]>, chunk_rows: u64) -> String {
    let key = table.split.key();
    let order: Vec<String> = key.iter().map(|column| quote_identifier(&column.name)).collect();
    let as_text = key
        .iter()
        .enumerate()
        // an output named like the key column would make ORDER BY sort by its text
        .map(|(index, column)| format!("{}::text AS bound_{index}", quote_identifier(&column.name)))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "SELECT {as_text} FROM {}{} ORDER BY {} OFFSET {chunk_rows} LIMIT 1",
        table.from,
        build_key_filter(key, start, None),
        order.join(", "),
    )
}

/// A `WHERE` clause keeping keys from `start`, inclusive, to `end`, exclusive, compared as rows so the primary
/// key's index serves it.
fn build_key_filter(key: &[KeyColumn], start: Option<&[String]>, end: Option<&[String]>) -> String {
    build_range_filter(key, start.map(|start| (start, ">=")), end)
}

/// The `COPY` of one page of a chunk: the `limit` rows after `after`, or from the chunk's `start` for the first
/// page, up to its `end`, in key order, so the row identity's index serves the range and the order.
fn build_page_copy(
    table: &KeyedTable,
    columns: &[(String, u32, i32)],
    start: Option<&[String]>,
    after: Option<&[String]>,
    end: Option<&[String]>,
    limit: usize,
) -> String {
    let select_list = columns
        .iter()
        .map(|(name, _, _)| quote_identifier(name))
        .collect::<Vec<_>>()
        .join(", ");
    let lower = match after {
        Some(after) => Some((after, ">")),
        None => start.map(|start| (start, ">=")),
    };
    let key = table.split.key();
    let order: Vec<String> = key.iter().map(|column| quote_identifier(&column.name)).collect();
    format!(
        "COPY (SELECT {select_list} FROM {}{} ORDER BY {} LIMIT {limit}) TO STDOUT",
        table.from,
        build_range_filter(key, lower, end),
        order.join(", "),
    )
}

/// The `COPY` of the rows on pages `from` to before `to`, which a TID range scan reads without touching any other.
fn build_pages_copy(table: &KeyedTable, columns: &[(String, u32, i32)], from: u64, to: u64) -> String {
    let select_list = columns
        .iter()
        .map(|(name, _, _)| quote_identifier(name))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "COPY (SELECT {select_list} FROM {} WHERE ctid >= '({from},0)'::tid AND ctid < '({to},0)'::tid) TO STDOUT",
        table.from
    )
}

fn build_range_filter(key: &[KeyColumn], lower: Option<(&[String], &str)>, end: Option<&[String]>) -> String {
    let columns = build_key_list(key);
    let predicates: Vec<String> = [lower, end.map(|end| (end, "<"))]
        .into_iter()
        .flatten()
        .map(|(values, operator)| format!("{columns} {operator} {}", build_key_values(key, values)))
        .collect();
    match predicates.is_empty() {
        true => String::new(),
        false => format!(" WHERE {}", predicates.join(" AND ")),
    }
}

fn build_key_list(key: &[KeyColumn]) -> String {
    let names: Vec<String> = key.iter().map(|column| quote_identifier(&column.name)).collect();
    format!("({})", names.join(", "))
}

fn build_key_values(key: &[KeyColumn], values: &[String]) -> String {
    let values: Vec<String> = key
        .iter()
        .zip(values)
        .map(|(column, value)| format!("{}::{}", quote_literal(value), column.sql_type))
        .collect();
    format!("({})", values.join(", "))
}

/// The table's relation kind and how it splits: by its row identity, or by the pages of its storage; a snapshot
/// reads tables and partitioned tables.
async fn read_keyed_table(client: &Client, table: &TableRef) -> Result<KeyedTable> {
    let qualified = quote_table_name(table);
    let query = format!(
        "SELECT oid::text, relkind::text FROM pg_class WHERE oid = {}::regclass",
        quote_literal(&qualified)
    );
    let (oid, kind) = match simple_query(client, &query).await?.as_slice() {
        [row] => match row.as_slice() {
            [Some(oid), Some(kind)] => (oid.clone(), kind.clone()),
            _ => return Err(unexpected(&query)),
        },
        _ => return Err(unexpected(&query)),
    };
    // a plain table's inheritance children are tables of their own; a partitioned table's partitions hold its rows
    let from = match kind.as_str() {
        "r" => format!("ONLY {qualified}"),
        "p" => qualified.clone(),
        other => {
            return Err(Error::UnsupportedRelation {
                table: table.to_string(),
                kind: other.to_owned(),
            });
        }
    };
    let key: Vec<KeyColumn> = read_identity(client, &CatalogRelation::Named(table))
        .await?
        .into_iter()
        .map(|(name, sql_type)| KeyColumn { name, sql_type })
        .collect();
    let split = match key.is_empty() {
        false => SplitBasis::Identity(key),
        // each chunk records the storage of what it reads, the table or a leaf, which `read_chunk_basis` fills in
        true => SplitBasis::Pages { storage: String::new() },
    };
    Ok(KeyedTable { oid, from, split })
}

impl KeyedTable {
    /// Whether the table is partitioned, which a snapshot reads through its leaves.
    fn is_partitioned(&self) -> bool {
        !self.from.starts_with("ONLY ")
    }

    /// The table read through one of its leaf partitions, which holds its own index of the row identity, as a
    /// unique index of a partitioned table is one on each partition.
    fn on_leaf(&self, leaf: &Leaf) -> Self {
        Self {
            oid: self.oid.clone(),
            from: format!("ONLY {}", leaf.partition.name),
            split: self.split.clone(),
        }
    }
}

fn unexpected(query: &str) -> Error {
    Error::Core(CoreError::UnexpectedResult {
        query: query.to_owned(),
        message: "expected one row of two values".to_owned(),
    })
}

/// Reads one snapshot chunk as Arrow batches, with the same columns and types as change reads of its table.
///
/// Each batch is one short read-only transaction over the next page of the chunk's key range, read in full before
/// the batch is returned, so nothing is held between batches: no transaction, no snapshot, no lock. Each batch is a
/// consistent read of its own rows at its own time, and a definition changed between batches is read anew. A chunk
/// of pages is read the same way, a range of pages at a time, sized to about one batch's rows by the ranges read
/// before; a row an update moves to another page while the chunk is read can be read twice or not at all, and its
/// change is in the stream either way.
pub struct PostgresSnapshot {
    client: Option<Client>,
    connection: Option<JoinHandle<()>>,
    chunk: SnapshotChunk,
    /// the OID of the table when the read started; every page checks the table still has it
    oid: String,
    /// the OID of the chunk's partition when the read started; every page checks it is still that partition
    leaf_oid: Option<String>,
    columns: Vec<(String, u32, i32)>,
    relation: Option<Arc<Relation>>,
    /// the chunk's bounds, which a Postgres key never holds NULL in
    start: Option<Vec<String>>,
    end: Option<Vec<String>>,
    /// key of the last row read; the next page starts after it
    after: Option<Vec<String>>,
    /// a chunk of pages: the next page to read, the page it stops before and the pages its next statement reads
    pages: Option<PageCursor>,
    /// the chunk of a partitioned table planned without leaves: the leaves it has when the chunk starts, each with
    /// its storage and pages then, read one after another, the one being read first
    open_leaves: VecDeque<OpenLeaf>,
    /// batches of the last range of pages read, which can hold more rows than one batch
    queued: VecDeque<ChangeBatch<()>>,
    /// rows the next page asks for: `batch_rows`, or fewer after a page whose values reached `batch_bytes`
    page_rows: usize,
    batch_rows: usize,
    batch_bytes: usize,
    buffer: String,
    failure: Failure,
    /// what the chunk yielded, for the summary logged when it ends
    tally: ReadTally,
    /// values read as null because no Arrow value holds them, for one warning per column and reason when it ends
    altered: AlteredValues,
}

/// A leaf the chunk of a partitioned table planned without leaves reads, as it was when the chunk started: rows on
/// pages added since are changes after the position, as for any chunk of pages.
struct OpenLeaf {
    leaf: Leaf,
    storage: String,
    pages: u64,
}

/// Where a chunk of pages is read to.
struct PageCursor {
    next: u64,
    stop: u64,
    step: u64,
}

impl PostgresSnapshot {
    /// Waits for the server to reach the position changes are read from, checks that the table still splits as the
    /// chunk was planned, then reads nothing until the first batch. The last chunk of pages stops at the pages the
    /// table has when it starts: a row written later is a change after the position.
    pub async fn start(connection: &str, options: SnapshotOptions) -> Result<Self> {
        BatchSize {
            rows: options.batch_rows,
            bytes: options.batch_bytes,
        }
        .check()?;
        let chunk = &options.chunk;
        let paged = matches!(chunk.split, ChunkSplit::Pages { .. });
        let (start, end, page_bounds) = match paged {
            false => (
                require_key_values(&chunk.table, &chunk.key, chunk.start.as_deref())?,
                require_key_values(&chunk.table, &chunk.key, chunk.end.as_deref())?,
                None,
            ),
            true => (
                None,
                None,
                Some((
                    require_page_bound(&chunk.table, chunk.start.as_deref())?,
                    require_page_bound(&chunk.table, chunk.end.as_deref())?,
                )),
            ),
        };
        let (client, task) =
            snapshot_session(connection, options.position, options.position_wait, options.timeouts).await?;
        let checked = async {
            let table = read_keyed_table(&client, &options.chunk.table).await?;
            let leaf_oid = match &options.chunk.partition {
                Some(partition) => Some(
                    read_chunk_leaf(&client, &options.chunk, partition, &table.oid)
                        .await?
                        .oid,
                ),
                None => None,
            };
            check_chunk_split(
                &options.chunk,
                &read_chunk_basis(&client, &table, leaf_oid.as_deref()).await?,
            )?;
            // a partitioned table planned without leaves held no rows, and its one chunk reads the leaves it has
            // now, as a leaf attached since holds rows no change carries
            let mut open_leaves = VecDeque::new();
            if page_bounds.is_some() && leaf_oid.is_none() && table.is_partitioned() {
                for leaf in read_leaves(&client, &options.chunk.table, &table.oid, None).await? {
                    let storage = read_storage(&client, &leaf.oid).await?;
                    let pages = read_page_count(&client, &leaf.oid).await?;
                    open_leaves.push_back(OpenLeaf { leaf, storage, pages });
                }
            }
            let pages = match page_bounds {
                Some((start, end)) => Some(PageCursor {
                    next: start.unwrap_or(0),
                    stop: match (end, open_leaves.front(), &leaf_oid) {
                        (Some(end), _, _) => end,
                        (None, Some(open), _) => open.pages,
                        (None, None, Some(oid)) => read_page_count(&client, oid).await?,
                        (None, None, None) => read_page_count(&client, &table.oid).await?,
                    },
                    step: 1,
                }),
                None => None,
            };
            Ok::<_, Error>((table.oid, leaf_oid, pages, open_leaves))
        }
        .await;
        let (oid, leaf_oid, pages, open_leaves) = match checked {
            Ok(checked) => checked,
            Err(err) => {
                disconnect(client, task).await;
                return Err(err);
            }
        };
        tracing::info!(
            target: LOG_TARGET,
            table = %options.chunk.table,
            partition = options.chunk.partition.as_ref().map(|partition| partition.name.as_str()),
            "Snapshot chunk started"
        );
        Ok(Self {
            client: Some(client),
            connection: Some(task),
            chunk: options.chunk,
            oid,
            leaf_oid,
            columns: Vec::new(),
            relation: None,
            start,
            end,
            after: None,
            pages,
            open_leaves,
            queued: VecDeque::new(),
            page_rows: options.batch_rows,
            batch_rows: options.batch_rows,
            batch_bytes: options.batch_bytes,
            buffer: String::new(),
            failure: Failure::default(),
            tally: ReadTally::start(),
            altered: AlteredValues::default(),
        })
    }

    async fn read_next_batch(&mut self) -> Result<Option<ChangeBatch<()>>> {
        if self.pages.is_some() {
            return self.read_pages_batch().await;
        }
        let Some(client) = self.client.take() else {
            return Ok(None);
        };
        let page = async {
            simple_query(&client, "BEGIN READ ONLY").await?;
            let page = self.read_page(&client).await?;
            simple_query(&client, "COMMIT").await?;
            Ok::<_, Error>(page)
        }
        .await;
        self.client = Some(client);
        match page? {
            Some((buffer, exhausted)) => {
                if exhausted {
                    self.close().await;
                }
                let batch = buffer.finish((), &mut self.altered)?;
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

    /// The table as the page reads it, and its columns: checked to still be the table, row identity and partition
    /// the chunk was read from so far.
    async fn read_definition(&self, client: &Client) -> Result<(KeyedTable, Vec<(String, u32, i32)>)> {
        let table = read_keyed_table(client, &self.chunk.table).await?;
        // a table created again under the name holds other rows; going on would mix them into this chunk
        if table.oid != self.oid {
            return Err(Error::SnapshotTableReplaced {
                table: self.chunk.table.to_string(),
            });
        }
        let table = match &self.chunk.partition {
            Some(partition) => {
                let leaf = read_chunk_leaf(client, &self.chunk, partition, &table.oid).await?;
                // a partition detached, or dropped and created again, since the read started holds other rows
                // than the chunk read so far
                if Some(&leaf.oid) != self.leaf_oid.as_ref() {
                    return Err(partition_missing(&self.chunk.table, &partition.name));
                }
                let split = read_chunk_basis(client, &table, Some(&leaf.oid)).await?;
                check_chunk_split(&self.chunk, &split)?;
                KeyedTable {
                    split,
                    ..table.on_leaf(&leaf)
                }
            }
            None => {
                let split = read_chunk_basis(client, &table, None).await?;
                check_chunk_split(&self.chunk, &split)?;
                match self.open_leaves.front() {
                    Some(OpenLeaf {
                        leaf: open, storage, ..
                    }) => {
                        let leaf = read_leaf(client, &self.chunk.table, &table.oid, &open.partition.name).await?;
                        // a leaf detached, dropped or rewritten since the chunk started holds other rows, or the
                        // same rows on other pages, than the ranges read so far
                        if leaf.oid != open.oid {
                            return Err(partition_missing(&self.chunk.table, &open.partition.name));
                        }
                        let current = read_storage(client, &leaf.oid).await?;
                        if current != *storage {
                            return Err(Error::Core(CoreError::SnapshotKeyChanged {
                                table: self.chunk.table.to_string(),
                                planned: format!("pages of storage {storage} of partition {}", open.partition.name),
                                current: format!("pages of storage {current}"),
                            }));
                        }
                        KeyedTable {
                            split: SplitBasis::Pages { storage: current },
                            ..table.on_leaf(&leaf)
                        }
                    }
                    None => KeyedTable { split, ..table },
                }
            }
        };
        let columns = read_columns(client, &self.chunk.table).await?;
        Ok((table, columns))
    }

    /// Reads the next page inside the open transaction: the batch, and whether the chunk has no rows after it.
    ///
    /// The page takes no lock of its own, only the share lock its `COPY` takes, as any read does, until the
    /// transaction ends. The definition is read before the `COPY` and again after it, under that lock, and a DDL
    /// that committed between the two fails the page, as its rows may not match the columns it was decoded with.
    async fn read_page(&mut self, client: &Client) -> Result<Option<(TableBuffer, bool)>> {
        let (table, columns) = self.read_definition(client).await?;
        let relation = self.read_relation(client, &table, columns).await?;
        let commit_timestamp_nanos = read_snapshot_time(client).await?;
        let limit = self.page_rows;
        let copy = build_page_copy(
            &table,
            &self.columns,
            self.start.as_deref(),
            self.after.as_deref(),
            self.end.as_deref(),
            limit,
        );
        let mut rows = Box::pin(client.copy_out_simple(&copy).await.map_err(|source| Error::Postgres {
            context: format!("copying a snapshot page of table {}", self.chunk.table),
            source,
        })?);
        let mut buffer = TableBuffer::new(relation);
        let mut key = Vec::new();
        let mut last = None;
        let mut read = 0;
        let mut full = false;
        // the whole page is read before the transaction ends; rows past `batch_bytes` are left for the next page
        while let Some(row) = rows.next().await {
            let row = row.map_err(|source| Error::Postgres {
                context: format!("copying a snapshot page of table {}", self.chunk.table),
                source,
            })?;
            read += 1;
            if full {
                continue;
            }
            buffer.append_copy_row(
                Operation::Snapshot,
                commit_timestamp_nanos,
                SNAPSHOT_POSITION,
                &row,
                &mut self.buffer,
                &mut key,
            )?;
            last = Some(std::mem::take(&mut key));
            full = buffer.bytes() >= self.batch_bytes;
        }
        drop(rows);
        // the second definition read checks the row identity and the storage against the chunk itself
        let (after, columns_after) = self.read_definition(client).await?;
        if after.from != table.from || columns_after != self.columns {
            return Err(Error::SnapshotDefinitionChanged {
                table: self.chunk.table.to_string(),
            });
        }
        if buffer.len() == 0 {
            return Ok(None);
        }
        self.after = Some(
            last.unwrap_or_default()
                .into_iter()
                .collect::<Option<Vec<String>>>()
                .ok_or_else(|| Error::MalformedSnapshotRow {
                    table: self.chunk.table.to_string(),
                    message: "a row identity value is NULL".to_owned(),
                })?,
        );
        self.page_rows = size_next_page(
            Page {
                rows: buffer.len(),
                bytes: buffer.bytes(),
                full,
                limit,
            },
            BatchSize {
                rows: self.batch_rows,
                bytes: self.batch_bytes,
            },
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
        let exhausted = !full && read < limit;
        Ok(Some((buffer, exhausted)))
    }

    /// The relation the page decodes its rows with: the one read before, while the columns are the same.
    async fn read_relation(
        &mut self,
        client: &Client,
        table: &KeyedTable,
        columns: Vec<(String, u32, i32)>,
    ) -> Result<Arc<Relation>> {
        if let Some(relation) = &self.relation
            && columns == self.columns
        {
            return Ok(Arc::clone(relation));
        }
        let catalog = read_type_catalog(client).await?;
        let key: Vec<String> = table.split.key().iter().map(|column| column.name.clone()).collect();
        let relation = Relation::from_columns(self.chunk.table.clone(), columns.clone(), &catalog)?.with_key(
            &key,
            |table, column| Error::SnapshotKeyColumn {
                table: table.to_string(),
                column: column.to_owned(),
            },
        )?;
        self.columns = columns;
        let relation = Arc::new(relation);
        self.relation = Some(Arc::clone(&relation));
        Ok(relation)
    }

    /// The next batch of a chunk of pages: one queued from the last range read, or the first of the next range.
    async fn read_pages_batch(&mut self) -> Result<Option<ChangeBatch<()>>> {
        loop {
            if let Some(batch) = self.queued.pop_front() {
                self.tally.count(&batch);
                tracing::debug!(
                    target: LOG_TARGET,
                    table = %self.chunk.table,
                    rows = batch.batch().num_rows(),
                    "Yielded a batch"
                );
                return Ok(Some(batch));
            }
            let Some(client) = self.client.take() else {
                return Ok(None);
            };
            let read = self.pages.as_ref().is_none_or(|pages| pages.next >= pages.stop);
            if read && self.open_leaves.len() > 1 {
                // the next leaf, to the pages it had when the chunk started
                self.open_leaves.pop_front();
                let stop = self.open_leaves.front().map_or(0, |open| open.pages);
                self.client = Some(client);
                self.pages = Some(PageCursor { next: 0, stop, step: 1 });
                continue;
            }
            if read {
                self.client = Some(client);
                self.close().await;
                self.log_end();
                return Ok(None);
            }
            let range = async {
                simple_query(&client, "BEGIN READ ONLY").await?;
                self.read_pages(&client).await?;
                simple_query(&client, "COMMIT").await?;
                Ok::<_, Error>(())
            }
            .await;
            self.client = Some(client);
            range?;
        }
    }

    /// Reads the next range of pages inside the open transaction into batches, then sizes the next range to about
    /// one batch by the rows and bytes this one held, doubling it past pages that held none.
    async fn read_pages(&mut self, client: &Client) -> Result<()> {
        let (table, columns) = self.read_definition(client).await?;
        let relation = self.read_relation(client, &table, columns).await?;
        let commit_timestamp_nanos = read_snapshot_time(client).await?;
        let Some(PageCursor { next, stop, step }) = self.pages.as_ref().map(|p| PageCursor { ..*p }) else {
            return Ok(());
        };
        let to = next.saturating_add(step).min(stop);
        let copy = build_pages_copy(&table, &self.columns, next, to);
        let mut rows = Box::pin(client.copy_out_simple(&copy).await.map_err(|source| Error::Postgres {
            context: format!("copying a snapshot page range of table {}", self.chunk.table),
            source,
        })?);
        let mut buffer = TableBuffer::new(Arc::clone(&relation));
        let mut key = Vec::new();
        let (mut read, mut bytes) = (0u64, 0u64);
        while let Some(row) = rows.next().await {
            let row = row.map_err(|source| Error::Postgres {
                context: format!("copying a snapshot page range of table {}", self.chunk.table),
                source,
            })?;
            buffer.append_copy_row(
                Operation::Snapshot,
                commit_timestamp_nanos,
                SNAPSHOT_POSITION,
                &row,
                &mut self.buffer,
                &mut key,
            )?;
            read += 1;
            if buffer.len() >= self.batch_rows || buffer.bytes() >= self.batch_bytes {
                bytes += buffer.bytes() as u64;
                let full = std::mem::replace(&mut buffer, TableBuffer::new(Arc::clone(&relation)));
                self.queued.push_back(full.finish((), &mut self.altered)?);
            }
        }
        drop(rows);
        // the second definition read checks the row identity and the storage against the chunk itself
        let (after, columns_after) = self.read_definition(client).await?;
        if after.from != table.from || columns_after != self.columns {
            self.queued.clear();
            return Err(Error::SnapshotDefinitionChanged {
                table: self.chunk.table.to_string(),
            });
        }
        if buffer.len() > 0 {
            bytes += buffer.bytes() as u64;
            self.queued.push_back(buffer.finish((), &mut self.altered)?);
        }
        let step = size_next_step(
            PageRange {
                step,
                pages: to - next,
                read,
                bytes,
            },
            self.batch_rows,
            self.batch_bytes,
        );
        self.pages = Some(PageCursor { next: to, stop, step });
        Ok(())
    }

    /// Ends the session, which the server sees end at once.
    async fn close(&mut self) {
        if let (Some(client), Some(task)) = (self.client.take(), self.connection.take()) {
            disconnect(client, task).await;
        }
    }
}

impl BatchStream for PostgresSnapshot {
    type Position = ();
    type Error = Error;

    /// The next batch of at most `batch_rows` rows, ended early once it holds `batch_bytes` of values, or `None`
    /// once the chunk was read. After an error the read is over: every later call fails too.
    async fn next_batch(&mut self) -> Result<Option<ChangeBatch<()>>> {
        self.failure.check(|| CoreError::SnapshotFailed)?;
        let next = self.read_next_batch().await;
        if self.failure.record(&next) {
            self.queued.clear();
            // dropping the client in a failed transaction ends the session, which rolls it back
            self.close().await;
        }
        next
    }
}

impl Drop for PostgresSnapshot {
    fn drop(&mut self) {
        if let Some(task) = &self.connection {
            task.abort();
        }
    }
}

/// The page transaction's start time, which every row of the page carries as its commit time.
async fn read_snapshot_time(client: &Client) -> Result<i64> {
    let micros_text = query_value(client, SNAPSHOT_TIME_QUERY).await?;
    let micros: i64 = micros_text.parse().map_err(|e| {
        Error::Core(CoreError::UnexpectedResult {
            query: SNAPSHOT_TIME_QUERY.to_owned(),
            message: format!("{micros_text}: {e}"),
        })
    })?;
    micros.checked_mul(1_000).ok_or_else(|| {
        Error::Core(CoreError::UnexpectedResult {
            query: SNAPSHOT_TIME_QUERY.to_owned(),
            message: format!("{micros} microseconds overflow nanoseconds"),
        })
    })
}

/// The columns pgoutput sends for a publication without column lists, in its order: every column that is not
/// dropped and not generated, with its type OID and type modifier.
async fn read_columns(client: &Client, table: &TableRef) -> Result<Vec<(String, u32, i32)>> {
    let query = format!(
        "SELECT a.attname, a.atttypid::text, a.atttypmod::text FROM pg_attribute a \
         WHERE a.attrelid = {}::regclass AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' \
         ORDER BY a.attnum",
        quote_literal(&quote_table_name(table))
    );
    read_rows(client, &query, |row| match row {
        [Some(name), Some(oid), Some(modifier)] => Some((name.clone(), oid.parse().ok()?, modifier.parse().ok()?)),
        _ => None,
    })
    .await
}

/// A range of pages just read: the pages it was sized to, the pages it held, and its rows and their bytes.
struct PageRange {
    step: u64,
    pages: u64,
    read: u64,
    bytes: u64,
}

/// The pages of the next range: about one batch by the rows and bytes of the range read, doubled past one that held
/// none. A range's rows are queued until it ends, so it never covers more pages than a batch's bytes fill, however
/// sparse the ranges before it: a dense range after a long empty run stays about one batch, not millions of rows.
fn size_next_step(range: PageRange, batch_rows: usize, batch_bytes: usize) -> u64 {
    let PageRange {
        step,
        pages,
        read,
        bytes,
    } = range;
    let next = match read {
        0 => step.saturating_mul(2),
        _ => {
            let by_rows = (batch_rows as u64).saturating_mul(pages) / read;
            let by_bytes = (batch_bytes as u64)
                .saturating_mul(pages)
                .checked_div(bytes)
                .unwrap_or(by_rows);
            by_rows.min(by_bytes)
        }
    };
    next.clamp(1, (batch_bytes as u64 / PAGE_BYTES).max(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn samples_single_pages_spread_across_a_table_or_every_page_of_a_small_one() {
        let large = build_sample_query("t", 3200);
        assert_eq!(large.matches("count(*)").count(), 32);
        assert!(large.contains("ctid >= '(0,0)'::tid AND ctid < '(1,0)'::tid"));
        assert!(large.contains("ctid >= '(3100,0)'::tid AND ctid < '(3101,0)'::tid"));
        assert_eq!(
            build_sample_query("t", 5),
            "SELECT ((SELECT count(*) FROM t WHERE ctid >= '(0,0)'::tid AND ctid < '(5,0)'::tid))::text"
        );
    }

    #[test]
    fn sizes_a_page_range_to_one_batch_and_never_past_its_bytes_of_pages() {
        let range = |step, pages, read, bytes| {
            size_next_step(
                PageRange {
                    step,
                    pages,
                    read,
                    bytes,
                },
                1000,
                256 * 8192,
            )
        };
        // 10 rows a page: one batch of 1,000 rows is 100 pages
        assert_eq!(range(50, 50, 500, 1000), 100);
        // empty pages double the range, up to the 256 pages a batch's bytes fill, however long they run
        assert_eq!(range(16, 16, 0, 0), 32);
        assert_eq!(range(200, 200, 0, 0), 256);
        // a sparse range never grows past them either
        assert_eq!(range(256, 256, 1, 10), 256);
        assert_eq!(range(1, 1, 5000, 1 << 30), 1);
    }

    fn key() -> Vec<KeyColumn> {
        vec![
            KeyColumn {
                name: "tenant".to_owned(),
                sql_type: "integer".to_owned(),
            },
            KeyColumn {
                name: "Order".to_owned(),
                sql_type: "character varying(20)".to_owned(),
            },
        ]
    }

    #[test]
    fn filters_a_chunk_by_row_comparisons_of_its_typed_key_bounds() {
        let start = ["1".to_owned(), "a'b".to_owned()];
        let end = ["2".to_owned(), "c".to_owned()];

        assert_eq!(build_key_filter(&key(), None, None), "");
        assert_eq!(
            build_key_filter(&key(), Some(&start), Some(&end)),
            " WHERE (\"tenant\", \"Order\") >= ('1'::integer, 'a''b'::character varying(20)) \
             AND (\"tenant\", \"Order\") < ('2'::integer, 'c'::character varying(20))"
        );
        assert_eq!(
            build_key_filter(&key(), None, Some(&end)),
            " WHERE (\"tenant\", \"Order\") < ('2'::integer, 'c'::character varying(20))"
        );
    }

    #[test]
    fn pages_after_the_last_key_read_within_the_chunk() {
        let table = KeyedTable {
            oid: "16384".to_owned(),
            from: "ONLY \"public\".\"t\"".to_owned(),
            split: SplitBasis::Identity(key()),
        };
        let columns = [("tenant".to_owned(), 23, -1), ("Order".to_owned(), 1043, 24)];
        let start = ["1".to_owned(), "a".to_owned()];
        let after = ["1".to_owned(), "m".to_owned()];
        let end = ["2".to_owned(), "c".to_owned()];

        assert_eq!(
            build_page_copy(&table, &columns, Some(&start), None, Some(&end), 10),
            "COPY (SELECT \"tenant\", \"Order\" FROM ONLY \"public\".\"t\" \
             WHERE (\"tenant\", \"Order\") >= ('1'::integer, 'a'::character varying(20)) \
             AND (\"tenant\", \"Order\") < ('2'::integer, 'c'::character varying(20)) \
             ORDER BY \"tenant\", \"Order\" LIMIT 10) TO STDOUT"
        );
        assert_eq!(
            build_page_copy(&table, &columns, Some(&start), Some(&after), None, 10),
            "COPY (SELECT \"tenant\", \"Order\" FROM ONLY \"public\".\"t\" \
             WHERE (\"tenant\", \"Order\") > ('1'::integer, 'm'::character varying(20)) \
             ORDER BY \"tenant\", \"Order\" LIMIT 10) TO STDOUT"
        );
    }

    #[test]
    fn copies_a_range_of_pages_by_their_tuple_ids() {
        let table = KeyedTable {
            oid: "16384".to_owned(),
            from: "ONLY \"public\".\"t\"".to_owned(),
            split: SplitBasis::Pages {
                storage: "16384".to_owned(),
            },
        };

        assert_eq!(
            build_pages_copy(&table, &[("id".to_owned(), 23, -1)], 4, 8),
            "COPY (SELECT \"id\" FROM ONLY \"public\".\"t\" WHERE ctid >= '(4,0)'::tid AND ctid < '(8,0)'::tid) \
             TO STDOUT"
        );
    }

    #[test]
    fn steps_to_the_next_bound_in_key_order() {
        let table = KeyedTable {
            oid: "16384".to_owned(),
            from: "ONLY \"public\".\"t\"".to_owned(),
            split: SplitBasis::Identity(key()),
        };

        assert_eq!(
            build_next_bound_query(&table, Some(&["1".to_owned(), "x".to_owned()]), 500),
            "SELECT \"tenant\"::text AS bound_0, \"Order\"::text AS bound_1 FROM ONLY \"public\".\"t\" \
             WHERE (\"tenant\", \"Order\") >= ('1'::integer, 'x'::character varying(20)) \
             ORDER BY \"tenant\", \"Order\" OFFSET 500 LIMIT 1"
        );
    }
}
