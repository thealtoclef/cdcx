use std::collections::VecDeque;
use std::sync::Arc;

use cdcx_core::{
    BatchSize, BatchStream, ChangeBatch, Error as CoreError, Failure, KeyColumn, Operation, PageCount, ReadTally,
    SnapshotChunk, SnapshotPartition, SnapshotPlanOptions, SnapshotSource, SplitBasis, TableRef, check_chunk_split,
};
use google_cloud_spanner::batch::Partition;
use google_cloud_spanner::client::DatabaseClient;
use google_cloud_spanner::model::PartitionOptions;
use google_cloud_spanner::result::ResultSet;
use google_cloud_spanner::statement::{Statement, StatementBuilder};
use google_cloud_spanner::transaction::TimestampBound;
use google_cloud_spanner::types::Type;
use google_cloud_spanner::value::Value;

use crate::catalog::{KeyType, key_text, parse_key_type, read_columns, read_key};
use crate::session::{connect, query_rows, quote_identifier, unexpected};
use crate::table::{Relation, RelationColumn, Row, TableBuffer};
use crate::types::{Cell, SpannerType};
use crate::{Error, LOG_TARGET, Result, SpannerPosition};

/// A snapshot row's position: before every change.
const SNAPSHOT_POSITION: u64 = 0;

/// How to read one chunk of a table's snapshot.
#[derive(Debug, Clone)]
pub struct SnapshotOptions {
    pub chunk: SnapshotChunk,
    /// rows per batch
    pub batch_rows: usize,
    /// value bytes per batch, at most `MAX_BATCH_BYTES`
    pub batch_bytes: usize,
    /// whether the chunk is read on Spanner Data Boost, compute apart from the instance's, which needs the
    /// `spanner.databases.useDataBoost` permission and is billed apart
    pub data_boost: bool,
}

/// Splits a table's snapshot into chunks of about `chunk_rows` rows each, by ranges of its primary key. It steps
/// through the key one chunk at a time, so each planning query reads at most `chunk_rows + 1` keys. The first chunk is
/// open at its start and the last at its end, so rows with keys added after planning are still read. A table declared
/// with `PRIMARY KEY ()` holds one row at most, so it is one chunk.
pub async fn plan_snapshot(
    connection: &crate::Connection,
    options: &SnapshotPlanOptions,
) -> Result<Vec<SnapshotChunk>> {
    let client = connect(connection).await?;
    let chunks = cdcx_core::plan_snapshot(&mut Planner { client }, options).await?;
    // the bounds stay out of the log, since key values can be personal data
    tracing::info!(
        target: LOG_TARGET,
        table = %options.table,
        chunks = chunks.len(),
        chunk_rows = options.chunk_rows,
        "Planned a snapshot"
    );
    Ok(chunks)
}

struct Planner {
    client: DatabaseClient,
}

impl SnapshotSource for Planner {
    type Error = Error;

    async fn read_split(&mut self, table: &TableRef) -> Result<SplitBasis> {
        let key = read_key(&self.client, table).await?;
        for column in &key {
            parse_key_type(table, column)?;
        }
        Ok(split_by(key))
    }

    async fn read_partitions(&mut self, _table: &TableRef) -> Result<Vec<SnapshotPartition>> {
        // Spanner splits a table by key ranges of its own, which a query never names
        Ok(Vec::new())
    }

    async fn read_bound(
        &mut self,
        table: &TableRef,
        _partition: Option<&str>,
        key: &[KeyColumn],
        start: Option<&[Option<String>]>,
        rows: u64,
        _: bool,
    ) -> Result<Option<Vec<Option<String>>>> {
        let key = KeyTypes::parse(table, key)?;
        let mut filter = RangeFilter::default();
        if let Some(start) = start {
            filter.add(&key, start, Bound::AtOrAfter)?;
        }
        let sql = format!(
            "SELECT {} FROM {}{} ORDER BY {} LIMIT 1 OFFSET {rows}",
            key.list(),
            quote_table_name(table),
            filter.clause(),
            key.order(),
        );
        let context = format!("planning a snapshot of table {table}");
        let rows = query_rows(&self.client, filter.bind(Statement::builder(sql)), &context).await?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        row.raw_values()
            .iter()
            .map(|value| match value.is_null() {
                true => Ok(None),
                false => key_text(value)
                    .map(Some)
                    .ok_or_else(|| unexpected(&context, "a key value that is neither text nor a bool")),
            })
            .collect::<Result<_>>()
            .map(Some)
    }

    async fn read_pages(&mut self, table: &TableRef, _: Option<&str>) -> Result<PageCount> {
        Err(unexpected(
            &format!("planning a snapshot of table {table}"),
            "a split by pages, which Spanner never splits a table by",
        ))
    }
}

/// How a table's snapshot splits: by its primary key, or, declared with `PRIMARY KEY ()`, as a whole.
fn split_by(key: Vec<KeyColumn>) -> SplitBasis {
    match key.is_empty() {
        true => SplitBasis::Table,
        false => SplitBasis::Identity(key),
    }
}

/// A table's name as a query writes it: its named schema, if it has one, a dot and its name.
fn quote_table_name(table: &TableRef) -> String {
    match table.schema.is_empty() {
        true => quote_identifier(&table.name),
        false => format!("{}.{}", quote_identifier(&table.schema), quote_identifier(&table.name)),
    }
}

struct KeyTypes {
    columns: Vec<KeyType>,
}

impl KeyTypes {
    fn parse(table: &TableRef, key: &[KeyColumn]) -> Result<Self> {
        let columns = key
            .iter()
            .map(|column| parse_key_type(table, column))
            .collect::<Result<_>>()?;
        Ok(Self { columns })
    }

    /// The key's columns, in key order.
    fn list(&self) -> String {
        self.columns
            .iter()
            .map(|column| quote_identifier(&column.name))
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// The order of the primary key's index, which a query that follows it reads without sorting.
    fn order(&self) -> String {
        self.columns
            .iter()
            .map(|column| match column.descending {
                true => format!("{} DESC", quote_identifier(&column.name)),
                false => quote_identifier(&column.name),
            })
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// Where a range's bound puts the keys it holds, in the order of the key's index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Bound {
    AtOrAfter,
    After,
    Before,
    Equal,
}

/// `WHERE` rows whose key is in a range, as comparisons of the key's columns in key order spelled out, with the
/// bounds as typed query parameters: Spanner serves them from the primary key's index, which orders an ascending
/// column from NULL up and a descending one down to NULL. A bound's NULL value compares in that order too.
#[derive(Default)]
struct RangeFilter {
    predicates: Vec<String>,
    params: Vec<(String, Value, google_cloud_spanner::types::Type)>,
}

impl RangeFilter {
    /// The key compared to `values` in index order: after `(x, y)` as `a after x OR (a = x AND b after y)`.
    fn add(&mut self, key: &KeyTypes, values: &[Option<String>], bound: Bound) -> Result<()> {
        if values.len() != key.columns.len() {
            return Err(unexpected(
                "bounding a snapshot range",
                format!(
                    "a bound of {} values for a key of {} columns",
                    values.len(),
                    key.columns.len()
                ),
            ));
        }
        let names = key
            .columns
            .iter()
            .zip(values)
            .map(|(column, value)| match value {
                Some(value) => self.bind_value(column, value).map(Some),
                None if column.nullable => Ok(None),
                None => Err(Error::InvalidBound {
                    column: column.name.clone(),
                    value: "NULL".to_owned(),
                }),
            })
            .collect::<Result<Vec<_>>>()?;
        let last = key.columns.len() - 1;
        let terms: Vec<String> = (0..key.columns.len())
            .map(|index| {
                let mut parts: Vec<String> = (0..index)
                    .map(|earlier| compare(&key.columns[earlier], names[earlier].as_deref(), Bound::Equal))
                    .collect();
                let column_bound = match (bound, index == last) {
                    (Bound::AtOrAfter, false) => Bound::After,
                    (bound, _) => bound,
                };
                parts.push(compare(&key.columns[index], names[index].as_deref(), column_bound));
                format!("({})", parts.join(" AND "))
            })
            .collect();
        self.predicates.push(format!("({})", terms.join(" OR ")));
        Ok(())
    }

    /// Adds a bound's value as a parameter of its column's type, and returns the parameter's name.
    fn bind_value(&mut self, column: &KeyType, text: &str) -> Result<String> {
        let invalid = || Error::InvalidBound {
            column: column.name.clone(),
            value: text.to_owned(),
        };
        let parameter_type = column.spanner_type.parameter_type().ok_or_else(invalid)?;
        let value = match column.spanner_type {
            SpannerType::Bool => Value::from(text.parse::<bool>().map_err(|_| invalid())?),
            SpannerType::Int64 => Value::from(text.parse::<i64>().map_err(|_| invalid())?),
            _ => Value::from(text.to_owned()),
        };
        let name = format!("b{}", self.params.len());
        self.params.push((name.clone(), value, parameter_type));
        Ok(format!("@{name}"))
    }

    fn clause(&self) -> String {
        match self.predicates.is_empty() {
            true => String::new(),
            false => format!(" WHERE {}", self.predicates.join(" AND ")),
        }
    }

    fn bind(&self, mut statement: StatementBuilder) -> Statement {
        for (name, value, parameter_type) in &self.params {
            statement = statement.add_typed_param(name.as_str(), value.clone(), parameter_type.clone());
        }
        statement.build()
    }
}

/// A column compared to a parameter, or to NULL when the bound's value is NULL, in the order of the key's index,
/// where NULL is first for an ascending column and last for a descending one.
fn compare(column: &KeyType, parameter: Option<&str>, bound: Bound) -> String {
    let name = quote_identifier(&column.name);
    let Some(parameter) = parameter else {
        return match (bound, column.descending) {
            (Bound::Equal, _) | (Bound::AtOrAfter, true) => format!("{name} IS NULL"),
            (Bound::After, false) | (Bound::Before, true) => format!("{name} IS NOT NULL"),
            (Bound::AtOrAfter, false) => "TRUE".to_owned(),
            (Bound::After, true) | (Bound::Before, false) => "FALSE".to_owned(),
        };
    };
    let or_null = |comparison: String| match column.nullable {
        true => format!("({comparison} OR {name} IS NULL)"),
        false => comparison,
    };
    match (bound, column.descending) {
        (Bound::Equal, _) => format!("{name} = {parameter}"),
        (Bound::After, false) => format!("{name} > {parameter}"),
        (Bound::AtOrAfter, false) => format!("{name} >= {parameter}"),
        (Bound::Before, false) => or_null(format!("{name} < {parameter}")),
        (Bound::After, true) => or_null(format!("{name} < {parameter}")),
        (Bound::AtOrAfter, true) => or_null(format!("{name} <= {parameter}")),
        (Bound::Before, true) => format!("{name} > {parameter}"),
    }
}

/// Reads one chunk of a table's snapshot as Arrow batches, through the same decoding as the change reader.
///
/// The chunk is one strong batch read-only transaction: its key range is one partitioned query, which Spanner
/// splits into partitions that all read at the transaction's timestamp, so the chunk is one consistent snapshot.
/// The partitions are executed one after another, on Data Boost when the options ask, each streamed into batches;
/// a read-only transaction takes no lock, and the partitions are dropped with the read.
pub struct SpannerSnapshot {
    client: DatabaseClient,
    chunk: SnapshotChunk,
    limits: BatchSize,
    data_boost: bool,
    read: Option<ChunkRead>,
    done: bool,
    failure: Failure,
    /// what the chunk yielded, for the summary logged when it ends
    tally: ReadTally,
    /// whether the chunk logged its end, which it reaches once though later calls return `None` again
    ended: bool,
}

/// A chunk being read: its partitions not yet executed, and the rows of the one being read.
struct ChunkRead {
    columns: Vec<String>,
    /// positions of the primary key's columns among `columns`
    key: Vec<usize>,
    /// the transaction's read timestamp, each row's commit time as a snapshot row
    read_at: i64,
    partitions: VecDeque<Partition>,
    /// the partition being read, untyped when its result carried no column types
    current: Option<(Box<ResultSet>, Option<Arc<Relation>>)>,
    relation: Option<Arc<Relation>>,
}

impl SpannerSnapshot {
    /// Checks that the table still splits as the chunk was planned, then reads nothing until the first batch.
    pub async fn start(connection: &crate::Connection, options: SnapshotOptions) -> Result<Self> {
        let limits = BatchSize {
            rows: options.batch_rows,
            bytes: options.batch_bytes,
        };
        limits.check()?;
        let client = connect(connection).await?;
        check_chunk_split(
            &options.chunk,
            &split_by(read_key(&client, &options.chunk.table).await?),
        )?;
        tracing::info!(
            target: LOG_TARGET,
            table = %options.chunk.table,
            data_boost = options.data_boost,
            "Snapshot chunk started"
        );
        Ok(Self {
            client,
            chunk: options.chunk,
            limits,
            data_boost: options.data_boost,
            read: None,
            done: false,
            failure: Failure::default(),
            tally: ReadTally::start(),
            ended: false,
        })
    }

    /// Partitions the chunk's query in a new strong batch read-only transaction.
    async fn partition(&self) -> Result<ChunkRead> {
        let table = &self.chunk.table;
        let key_columns = read_key(&self.client, table).await?;
        check_chunk_split(&self.chunk, &split_by(key_columns.clone()))?;
        let key = KeyTypes::parse(table, &key_columns)?;
        let columns = read_columns(&self.client, table).await?;
        let key_positions = key_columns
            .iter()
            .map(|column| {
                columns.iter().position(|name| *name == column.name).ok_or_else(|| {
                    unexpected(
                        &format!("reading the columns of table {table}"),
                        format!("no primary key column {}", column.name),
                    )
                })
            })
            .collect::<Result<_>>()?;
        let mut filter = RangeFilter::default();
        if let Some(start) = &self.chunk.start {
            filter.add(&key, start, Bound::AtOrAfter)?;
        }
        if let Some(end) = &self.chunk.end {
            filter.add(&key, end, Bound::Before)?;
        }
        let names = columns
            .iter()
            .map(|column| quote_identifier(column))
            .collect::<Vec<_>>()
            .join(", ");
        // no ORDER BY or LIMIT, which a partitioned query cannot have
        let sql = format!("SELECT {names} FROM {}{}", quote_table_name(table), filter.clause());
        let context = format!("partitioning a snapshot chunk of table {table}");
        let spanner_error = |source| Error::Spanner {
            context: context.clone(),
            source,
        };
        let transaction = self
            .client
            .batch_read_only_transaction()
            .set_timestamp_bound(TimestampBound::strong())
            .build()
            .await
            .map_err(spanner_error)?;
        let partitions = transaction
            .partition_query(filter.bind(Statement::builder(sql)), PartitionOptions::default())
            .await
            .map_err(spanner_error)?;
        let read_at = transaction
            .read_timestamp()
            .ok_or_else(|| unexpected(&context, "the transaction has no read timestamp"))?;
        let read_at = i64::try_from(SpannerPosition::from(read_at).nanos())
            .map_err(|_| unexpected(&context, "a read timestamp past 2262"))?;
        tracing::debug!(
            target: LOG_TARGET,
            table = %table,
            partitions = partitions.len(),
            "Partitioned the snapshot chunk's query"
        );
        Ok(ChunkRead {
            columns,
            key: key_positions,
            read_at,
            partitions: partitions.into(),
            current: None,
            relation: None,
        })
    }

    async fn read_next_batch(&mut self) -> Result<Option<ChangeBatch<()>>> {
        if self.done {
            return Ok(None);
        }
        let mut read = match self.read.take() {
            Some(read) => read,
            None => self.partition().await?,
        };
        let batch = self.fill_batch(&mut read).await;
        self.read = Some(read);
        match batch? {
            Some(buffer) => buffer.finish(()).map(Some),
            None => {
                self.done = true;
                self.read = None;
                Ok(None)
            }
        }
    }

    /// Reads rows until a batch is full or every partition was read.
    async fn fill_batch(&self, read: &mut ChunkRead) -> Result<Option<TableBuffer>> {
        let table = &self.chunk.table;
        let context = format!("reading a snapshot chunk of table {table}");
        let mut buffer: Option<TableBuffer> = None;
        loop {
            if buffer
                .as_ref()
                .is_some_and(|buffer| buffer.len() >= self.limits.rows || buffer.bytes() >= self.limits.bytes)
            {
                return Ok(buffer);
            }
            let (rows, relation) = match &mut read.current {
                Some(current) => current,
                None => {
                    let Some(partition) = read.partitions.pop_front() else {
                        return Ok(buffer);
                    };
                    let rows = partition
                        .set_data_boost(self.data_boost)
                        .execute(&self.client)
                        .await
                        .map_err(|source| Error::Spanner {
                            context: context.clone(),
                            source,
                        })?;
                    let relation = self.relation(read, &rows)?;
                    read.current.insert((Box::new(rows), relation))
                }
            };
            let Some(row) = rows.next().await else {
                read.current = None;
                continue;
            };
            let row = row.map_err(|source| Error::Spanner {
                context: context.clone(),
                source,
            })?;
            let Some(relation) = relation else {
                return Err(unexpected(&context, "a row in a partition without column types"));
            };
            let values = row.raw_values();
            if values.len() != relation.columns.len() {
                return Err(unexpected(&context, format!("a row of {} columns", values.len())));
            }
            let cells = relation
                .columns
                .iter()
                .zip(values)
                .map(|(column, value)| {
                    column.spanner_type.decode(value).map_err(|message| Error::Decode {
                        table: table.to_string(),
                        column: column.name.clone(),
                        position: "a snapshot".to_owned(),
                        message,
                    })
                })
                .collect::<Result<Vec<Option<Cell>>>>()?;
            buffer
                .get_or_insert_with(|| TableBuffer::new(table.clone(), Arc::clone(relation)))
                .append(Operation::Snapshot, read.read_at, SNAPSHOT_POSITION, Row::whole(cells));
        }
    }

    /// The columns of a partition's rows, typed by its result's metadata; every typed partition of one query
    /// has the same.
    fn relation(&self, read: &mut ChunkRead, rows: &ResultSet) -> Result<Option<Arc<Relation>>> {
        let table = &self.chunk.table;
        let Some(relation) = type_partition(table, &read.columns, &read.key, rows.metadata().column_types())? else {
            return Ok(None);
        };
        match &read.relation {
            Some(known) if **known == relation => Ok(Some(Arc::clone(known))),
            Some(_) => Err(unexpected(
                &format!("reading a snapshot chunk of table {table}"),
                "partitions of one query typed its columns differently",
            )),
            None => Ok(Some(Arc::clone(read.relation.insert(Arc::new(relation))))),
        }
    }
}

/// The relation of a partition's rows, or `None` when its result has no column types: Spanner sends none for a
/// partition that holds no rows.
fn type_partition(table: &TableRef, columns: &[String], key: &[usize], types: &[Type]) -> Result<Option<Relation>> {
    if types.is_empty() {
        return Ok(None);
    }
    if types.len() != columns.len() {
        return Err(unexpected(
            &format!("reading a snapshot chunk of table {table}"),
            format!("{} column types for {} columns", types.len(), columns.len()),
        ));
    }
    let columns = columns
        .iter()
        .zip(types)
        .map(|(column, query_type)| {
            Ok(RelationColumn {
                name: column.clone(),
                spanner_type: SpannerType::from_query_type(query_type).map_err(|message| Error::UnsupportedType {
                    table: table.to_string(),
                    column: column.clone(),
                    message,
                })?,
            })
        })
        .collect::<Result<_>>()?;
    Ok(Some(Relation {
        columns,
        key: key.to_vec(),
    }))
}

impl BatchStream for SpannerSnapshot {
    type Position = ();
    type Error = Error;

    /// The next batch of at most `batch_rows` rows, ended early once it holds `batch_bytes` of values, or `None`
    /// once the chunk was read. After an error the read is over: every later call fails too.
    async fn next_batch(&mut self) -> Result<Option<ChangeBatch<()>>> {
        self.failure.check(|| CoreError::SnapshotFailed)?;
        let next = self.read_next_batch().await;
        if self.failure.record(&next) {
            self.read = None;
        }
        match &next {
            Ok(Some(batch)) => {
                self.tally.count(batch);
                tracing::debug!(
                    target: LOG_TARGET,
                    table = %self.chunk.table,
                    rows = batch.batch().num_rows(),
                    "Yielded a batch"
                );
            }
            Ok(None) if !self.ended => {
                self.ended = true;
                tracing::info!(
                    target: LOG_TARGET,
                    table = %self.chunk.table,
                    batches = self.tally.batches(),
                    rows = self.tally.rows(),
                    bytes = self.tally.bytes(),
                    elapsed_ms = self.tally.elapsed().as_millis(),
                    "Snapshot chunk ended"
                );
            }
            _ => {}
        }
        next
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> KeyTypes {
        KeyTypes {
            columns: vec![
                KeyType {
                    name: "tenant".to_owned(),
                    spanner_type: SpannerType::Int64,
                    nullable: false,
                    descending: false,
                },
                KeyType {
                    name: "code".to_owned(),
                    spanner_type: SpannerType::String,
                    nullable: true,
                    descending: false,
                },
            ],
        }
    }

    fn values(values: &[&str]) -> Vec<Option<String>> {
        values.iter().map(|value| Some((*value).to_owned())).collect()
    }

    fn with_null(values: &[Option<&str>]) -> Vec<Option<String>> {
        values.iter().map(|value| value.map(str::to_owned)).collect()
    }

    #[test]
    fn spells_out_a_key_comparison_with_typed_parameters() {
        let mut filter = RangeFilter::default();

        filter.add(&key(), &values(&["7", "a"]), Bound::AtOrAfter).unwrap();

        assert_eq!(
            filter.clause(),
            " WHERE ((`tenant` > @b0) OR (`tenant` = @b0 AND `code` >= @b1))"
        );
        assert_eq!(filter.params.len(), 2);
    }

    #[test]
    fn keeps_null_keys_below_an_upper_bound() {
        let mut filter = RangeFilter::default();

        filter.add(&key(), &values(&["9", "m"]), Bound::Before).unwrap();

        assert_eq!(
            filter.clause(),
            " WHERE ((`tenant` < @b0) OR (`tenant` = @b0 AND (`code` < @b1 OR `code` IS NULL)))"
        );
    }

    #[test]
    fn follows_a_descending_column_down_to_null() {
        let mut key = key();
        key.columns[1].descending = true;
        let mut filter = RangeFilter::default();

        filter.add(&key, &values(&["7", "m"]), Bound::AtOrAfter).unwrap();
        filter.add(&key, &values(&["9", "c"]), Bound::Before).unwrap();

        assert_eq!(
            filter.clause(),
            " WHERE ((`tenant` > @b0) OR (`tenant` = @b0 AND (`code` <= @b1 OR `code` IS NULL))) AND \
             ((`tenant` < @b2) OR (`tenant` = @b2 AND `code` > @b3))"
        );
        assert_eq!(key.order(), "`tenant`, `code` DESC");
    }

    #[test]
    fn compares_an_ascending_column_to_a_null_bound_in_index_order() {
        let mut filter = RangeFilter::default();

        filter
            .add(&key(), &with_null(&[Some("7"), None]), Bound::AtOrAfter)
            .unwrap();
        filter
            .add(&key(), &with_null(&[Some("9"), None]), Bound::Before)
            .unwrap();

        assert_eq!(
            filter.clause(),
            " WHERE ((`tenant` > @b0) OR (`tenant` = @b0 AND TRUE)) AND \
             ((`tenant` < @b1) OR (`tenant` = @b1 AND FALSE))"
        );
        assert_eq!(filter.params.len(), 2);
    }

    #[test]
    fn compares_a_descending_column_to_a_null_bound_in_index_order() {
        let mut key = key();
        key.columns[1].descending = true;
        let mut filter = RangeFilter::default();

        filter
            .add(&key, &with_null(&[Some("7"), None]), Bound::AtOrAfter)
            .unwrap();
        filter.add(&key, &with_null(&[Some("9"), None]), Bound::Before).unwrap();

        assert_eq!(
            filter.clause(),
            " WHERE ((`tenant` > @b0) OR (`tenant` = @b0 AND `code` IS NULL)) AND \
             ((`tenant` < @b1) OR (`tenant` = @b1 AND `code` IS NOT NULL))"
        );
    }

    #[test]
    fn compares_a_leading_null_bound_as_equal_and_after() {
        let mut key = key();
        key.columns.reverse();
        let mut filter = RangeFilter::default();

        filter
            .add(&key, &with_null(&[None, Some("7")]), Bound::AtOrAfter)
            .unwrap();

        assert_eq!(
            filter.clause(),
            " WHERE ((`code` IS NOT NULL) OR (`code` IS NULL AND `tenant` >= @b0))"
        );
    }

    #[test]
    fn rejects_a_null_bound_on_a_column_that_is_never_null() {
        let mut filter = RangeFilter::default();

        let err = filter
            .add(&key(), &with_null(&[None, Some("a")]), Bound::Before)
            .unwrap_err()
            .to_string();

        assert!(err.contains("tenant") && err.contains("NULL"), "{err}");
    }

    #[test]
    fn rejects_a_bound_that_is_not_a_value_of_its_type() {
        let mut filter = RangeFilter::default();

        assert!(filter.add(&key(), &values(&["7 OR TRUE", "a"]), Bound::Before).is_err());
    }

    #[test]
    fn quotes_a_table_in_a_named_schema() {
        assert_eq!(quote_table_name(&TableRef::new("sales", "orders")), "`sales`.`orders`");
        assert_eq!(quote_table_name(&TableRef::new("", "orders")), "`orders`");
    }

    fn columns() -> Vec<String> {
        vec!["id".to_owned(), "label".to_owned()]
    }

    #[test]
    fn types_a_partition_by_its_result_metadata() {
        let types = [
            google_cloud_spanner::types::int64(),
            google_cloud_spanner::types::string(),
        ];

        let relation = type_partition(&TableRef::new("", "snap"), &columns(), &[0], &types).unwrap();

        let relation = relation.unwrap();
        assert_eq!(relation.columns[0].name, "id");
        assert_eq!(relation.columns[0].spanner_type, SpannerType::Int64);
        assert_eq!(relation.columns[1].spanner_type, SpannerType::String);
    }

    #[test]
    fn leaves_a_partition_without_column_types_untyped() {
        let relation = type_partition(&TableRef::new("", "snap"), &columns(), &[0], &[]).unwrap();

        assert!(relation.is_none());
    }

    #[test]
    fn fails_on_a_partition_typing_fewer_columns_than_it_selects() {
        let types = [google_cloud_spanner::types::int64()];

        let err = type_partition(&TableRef::new("", "snap"), &columns(), &[0], &types)
            .unwrap_err()
            .to_string();

        assert!(
            err.contains("snap") && err.contains("1 column types for 2 columns"),
            "{err}"
        );
    }
}
