//! Snapshots by row identity ranges, the same way for every source.
//!
//! A snapshot is split into chunks by ranges of the table's row identity: its primary key, or the unique index its
//! source uses in its place, its key for short. A table without one is split by what its source offers instead
//! ([`SplitBasis`]): ranges of an index's leading column, ranges of its pages, or, with nothing to split it by,
//! one statement over the whole table. Planning steps through the key's index
//! one chunk at a time, so each query reads at most one chunk's index entries, and each chunk is read later in
//! its own short transaction: nothing is held on the source between queries. A chunk is a plain value; the caller
//! reads chunks in any order, on any number of connections, keeps which are done, and merges rows on the primary
//! key, where a change read after the snapshot wins.
//!
//! A source implements [`SnapshotSource`]: how to read a table's key, its partitions, and the key a chunk's
//! worth of rows further on. It reads a chunk itself, after [`check_chunk_key`].

use std::future::Future;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::{BatchSize, Error, TableRef};

/// A part of a table's snapshot: the rows whose row identity is in a range. A plain, serializable value: the
/// caller reads chunks in any order, on any number of connections, and keeps which are done.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SnapshotChunk {
    pub table: TableRef,
    /// the partition the chunk reads, as it was when the chunk was planned; `None` for a table that is not
    /// partitioned
    pub partition: Option<SnapshotPartition>,
    /// the row identity's columns, in key order, as they were when the chunk was planned
    pub key: Vec<String>,
    /// the key columns' types as the source describes them (Spanner adds ` NOT NULL` and ` DESC`); bounds are read
    /// as values of them
    pub key_types: Vec<String>,
    /// first key read, each value in the source's text form or `None` for NULL, which only a Spanner key column
    /// can hold; `None` reads from the lowest key
    pub start: Option<Vec<Option<String>>>,
    /// key the read stops before, in the same form; `None` reads to the highest key, including keys added since
    /// planning
    pub end: Option<Vec<Option<String>>>,
    /// what `key`, `start` and `end` range over
    pub split: ChunkSplit,
}

impl SnapshotChunk {
    /// The columns the chunk's bounds range over, with their types.
    pub fn key_columns(&self) -> Vec<KeyColumn> {
        self.key
            .iter()
            .zip(&self.key_types)
            .map(|(name, sql_type)| KeyColumn {
                name: name.clone(),
                sql_type: sql_type.clone(),
            })
            .collect()
    }
}

/// What a chunk's bounds range over.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChunkSplit {
    /// the row identity's columns, which `key` names
    Identity,
    /// the leading column of the index `name`, which `key` names, in a table without a row identity: its values
    /// repeat, so a bound is a value whose rows all belong to the chunk it starts, and the chunk open at its start
    /// reads the column's NULLs too
    Index { name: String },
    /// the pages of a table without a row identity, as page numbers, while its storage is `storage`: a table
    /// rewritten since (`VACUUM FULL`, `CLUSTER`) holds its rows on other pages
    Pages { storage: String },
    /// nothing: a table with neither a row identity nor anything to split it by is read in one statement
    Table,
}

/// How a table's snapshot is split, as its source answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SplitBasis {
    /// ranges of the row identity's columns, in key order
    Identity(Vec<KeyColumn>),
    /// ranges of the leading column of an index that does not identify a row
    Index { name: String, column: KeyColumn },
    /// ranges of the table's pages, while its storage is `storage`
    Pages { storage: String },
    /// the whole table, or partition, in one statement
    Table,
}

impl SplitBasis {
    /// What chunks planned on this basis range over.
    fn chunk_split(&self) -> ChunkSplit {
        match self {
            Self::Identity(_) => ChunkSplit::Identity,
            Self::Index { name, .. } => ChunkSplit::Index { name: name.clone() },
            Self::Pages { storage } => ChunkSplit::Pages {
                storage: storage.clone(),
            },
            Self::Table => ChunkSplit::Table,
        }
    }

    /// The columns chunks planned on this basis bound.
    pub fn key(&self) -> &[KeyColumn] {
        match self {
            Self::Identity(key) => key,
            Self::Index { column, .. } => std::slice::from_ref(column),
            Self::Pages { .. } | Self::Table => &[],
        }
    }
}

/// How many pages a table or partition holds, and how many rows a count of its first pages found, which sizes its
/// chunks of pages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageCount {
    pub pages: u64,
    pub sampled_pages: u64,
    pub sampled_rows: u64,
}

/// A partition of a table: one of the parts that already split its rows, which a snapshot splits apart.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SnapshotPartition {
    /// the partition's name, as the source names it in a query
    pub name: String,
    /// which of the table's rows the partition holds, as the source describes it; a statement that moves rows
    /// between partitions changes it
    pub bound: String,
}

/// How to split a table's snapshot.
#[derive(Debug, Clone)]
pub struct SnapshotPlanOptions {
    pub table: TableRef,
    /// rows per chunk, counted when planning
    pub chunk_rows: u64,
}

/// Per-lock and per-statement timeouts for snapshot planning and page reads.
/// `None` leaves the session setting unchanged. An explicit timeout must be positive.
#[derive(Debug, Clone, Copy, Default)]
pub struct SnapshotTimeouts {
    pub lock: Option<Duration>,
    pub statement: Option<Duration>,
}

/// A column of a table's row identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyColumn {
    pub name: String,
    /// the column's type as the source describes it; a key value in text form is read as a value of it
    pub sql_type: String,
}

/// What a source answers to plan a snapshot.
pub trait SnapshotSource {
    type Error: From<Error>;

    /// How the table's rows are split: by its row identity's columns, in key order, or, for a table without one,
    /// by what its source offers.
    fn read_split(&mut self, table: &TableRef) -> impl Future<Output = Result<SplitBasis, Self::Error>> + Send;

    /// The partitions that hold the table's rows, each read apart; none for a table that is not partitioned.
    fn read_partitions(
        &mut self,
        table: &TableRef,
    ) -> impl Future<Output = Result<Vec<SnapshotPartition>, Self::Error>> + Send;

    /// The key `rows` rows after `start` in key order, `start` included, each value in text form or `None` for
    /// NULL, within `partition` when the table has partitions; `None` when fewer remain. When `distinct`, the key
    /// is an index's leading column whose values repeat, and the bound is greater than `start`: the first value
    /// after the one `rows` rows on, when that one is `start` itself.
    fn read_bound(
        &mut self,
        table: &TableRef,
        partition: Option<&str>,
        key: &[KeyColumn],
        start: Option<&[Option<String>]>,
        rows: u64,
        distinct: bool,
    ) -> impl Future<Output = Result<Option<Vec<Option<String>>>, Self::Error>> + Send;

    /// The pages of the table, or of `partition`, for a source that splits a table without a row identity by its
    /// pages.
    fn read_pages(
        &mut self,
        table: &TableRef,
        partition: Option<&str>,
    ) -> impl Future<Output = Result<PageCount, Self::Error>> + Send;
}

/// Splits a table's snapshot into chunks of about `chunk_rows` rows each. A partitioned table's partitions already
/// split its rows, so each is split apart, and each chunk reads one partition. The first chunk of a table or a
/// partition is open at its start and the last at its end, so rows with keys added after planning are still read;
/// a partition added after planning holds only rows written after it, which a change read from before planning
/// yields.
pub async fn plan_snapshot<S: SnapshotSource>(
    source: &mut S,
    options: &SnapshotPlanOptions,
) -> Result<Vec<SnapshotChunk>, S::Error> {
    if options.chunk_rows == 0 {
        return Err(Error::InvalidChunkRows.into());
    }
    let basis = source.read_split(&options.table).await?;
    if let SplitBasis::Identity(key) = &basis
        && key.is_empty()
    {
        return Err(Error::NoRowIdentity {
            table: options.table.to_string(),
            identity: "row identity columns".to_owned(),
        }
        .into());
    }
    let partitions = source.read_partitions(&options.table).await?;
    let partitions: Vec<Option<SnapshotPartition>> = match partitions.is_empty() {
        true => vec![None],
        false => partitions.into_iter().map(Some).collect(),
    };
    let key = basis.key();
    let chunk = |partition: &Option<SnapshotPartition>, start, end| SnapshotChunk {
        table: options.table.clone(),
        partition: partition.clone(),
        key: key.iter().map(|column| column.name.clone()).collect(),
        key_types: key.iter().map(|column| column.sql_type.clone()).collect(),
        start,
        end,
        split: basis.chunk_split(),
    };
    let mut chunks = Vec::new();
    for partition in &partitions {
        let partition_name = partition.as_ref().map(|partition| partition.name.as_str());
        match &basis {
            SplitBasis::Table => chunks.push(chunk(partition, None, None)),
            SplitBasis::Pages { .. } => {
                let count = source.read_pages(&options.table, partition_name).await?;
                // rows per page from the sampled pages, at least one page per chunk
                let per_chunk = (u128::from(options.chunk_rows) * u128::from(count.sampled_pages.max(1))
                    / u128::from(count.sampled_rows.max(1)))
                .clamp(1, u128::from(u64::MAX));
                let per_chunk = u64::try_from(per_chunk).unwrap_or(u64::MAX);
                let mut start = 0u64;
                loop {
                    let end = start.saturating_add(per_chunk);
                    // the last chunk is open, so pages added since planning are read
                    let done = end >= count.pages;
                    chunks.push(chunk(
                        partition,
                        (start > 0).then(|| vec![Some(start.to_string())]),
                        (!done).then(|| vec![Some(end.to_string())]),
                    ));
                    if done {
                        break;
                    }
                    start = end;
                }
            }
            SplitBasis::Identity(_) | SplitBasis::Index { .. } => {
                let distinct = matches!(basis, SplitBasis::Index { .. });
                let mut start: Option<Vec<Option<String>>> = None;
                loop {
                    let end = source
                        .read_bound(
                            &options.table,
                            partition_name,
                            key,
                            start.as_deref(),
                            options.chunk_rows,
                            distinct,
                        )
                        .await?;
                    let done = end.is_none();
                    chunks.push(chunk(partition, start.take(), end.clone()));
                    if done {
                        break;
                    }
                    start = end;
                }
            }
        }
    }
    Ok(chunks)
}

/// How many partitions a plan's chunks read; none for a table that is not partitioned.
pub fn count_partitions(chunks: &[SnapshotChunk]) -> usize {
    chunks
        .iter()
        .filter_map(|chunk| chunk.partition.as_ref().map(|partition| &partition.name))
        .collect::<std::collections::BTreeSet<_>>()
        .len()
}

/// A bound's values in text form, for a source whose row identity columns are never NULL: a NULL in a bound the
/// caller passed is an error naming the column.
pub fn require_key_values(
    table: &TableRef,
    key: &[String],
    bound: Option<&[Option<String>]>,
) -> Result<Option<Vec<String>>, Error> {
    let Some(bound) = bound else {
        return Ok(None);
    };
    bound
        .iter()
        .zip(key)
        .map(|(value, column)| {
            value.clone().ok_or_else(|| Error::NullKeyBound {
                table: table.to_string(),
                column: column.clone(),
            })
        })
        .collect::<Result<_, _>>()
        .map(Some)
}

/// A bound of a chunk of pages: the page number it holds, as planning wrote it.
pub fn require_page_bound(table: &TableRef, bound: Option<&[Option<String>]>) -> Result<Option<u64>, Error> {
    let Some(bound) = bound else {
        return Ok(None);
    };
    match bound {
        [Some(page)] => page.parse().map(Some).ok(),
        _ => None,
    }
    .ok_or_else(|| Error::InvalidPageBound {
        table: table.to_string(),
        bound: format!("{bound:?}"),
    })
}

/// A chunk's bounds hold only for what it was planned on: a key whose columns or types changed since, another
/// index, a table rewritten onto other pages, or a table that gained or lost its row identity, is an error, never a
/// read of the wrong range.
pub fn check_chunk_split(chunk: &SnapshotChunk, current: &SplitBasis) -> Result<(), Error> {
    let describe = |split: &ChunkSplit, key: Vec<String>| match split {
        ChunkSplit::Identity => key.join(", "),
        ChunkSplit::Index { name } => format!("index {name} on {}", key.join(", ")),
        ChunkSplit::Pages { storage } => format!("pages of storage {storage}"),
        ChunkSplit::Table => "the whole table".to_owned(),
    };
    let columns = |key: &[KeyColumn]| -> Vec<String> {
        key.iter()
            .map(|column| format!("{} {}", column.name, column.sql_type))
            .collect()
    };
    let current = describe(&current.chunk_split(), columns(current.key()));
    let planned_key: Vec<String> = chunk
        .key
        .iter()
        .zip(&chunk.key_types)
        .map(|(name, sql_type)| format!("{name} {sql_type}"))
        .collect();
    let planned = describe(&chunk.split, planned_key);
    if current != planned || chunk.key.len() != chunk.key_types.len() {
        return Err(Error::SnapshotKeyChanged {
            table: chunk.table.to_string(),
            planned,
            current,
        });
    }
    Ok(())
}

/// A chunk of a partition holds only while the partition holds the rows it held when the chunk was planned: one
/// dropped, or whose bound changed, is an error, never a read that misses rows moved to another partition. `current`
/// holds the table's partitions now, or at least the chunk's. A chunk of a table planned before it was partitioned
/// still reads its key range from the whole table.
pub fn check_chunk_partition(chunk: &SnapshotChunk, current: &[SnapshotPartition]) -> Result<(), Error> {
    let Some(planned) = &chunk.partition else {
        return Ok(());
    };
    match current.iter().find(|partition| partition.name == planned.name) {
        None => Err(Error::SnapshotPartitionMissing {
            table: chunk.table.to_string(),
            partition: planned.name.clone(),
        }),
        Some(partition) if partition.bound != planned.bound => Err(Error::SnapshotPartitionChanged {
            table: chunk.table.to_string(),
            partition: planned.name.clone(),
            planned: planned.bound.clone(),
            current: partition.bound.clone(),
        }),
        Some(_) => Ok(()),
    }
}

/// What a page read kept: its rows and their bytes, whether `batch_bytes` cut it short, and the rows it asked for.
#[derive(Debug, Clone, Copy)]
pub struct Page {
    pub rows: usize,
    pub bytes: usize,
    pub full: bool,
    pub limit: usize,
}

/// The rows the next page asks for. A page cut short by `batch_bytes` copied rows only to drop them, so the next
/// asks for the rows that fit; one that fits asks for as many rows of its average width as fit, up to
/// `batch_rows`. Doubling instead would copy and drop rows again whenever row widths vary.
pub fn size_next_page(page: Page, limits: BatchSize) -> usize {
    if page.full {
        return page.rows.max(1);
    }
    if page.rows < page.limit || page.bytes == 0 {
        return limits.rows;
    }
    let fitting = limits.bytes as u128 * page.rows as u128 / page.bytes as u128;
    usize::try_from(fitting).unwrap_or(usize::MAX).clamp(1, limits.rows)
}

#[cfg(test)]
mod tests {

    use super::*;

    /// a source whose table holds the keys 1 to `rows`
    struct Keys {
        rows: u64,
        key: Vec<KeyColumn>,
        /// what a table without a row identity splits by; `None` splits by `key`
        keyless: Option<SplitBasis>,
        /// whether each bound read asked for distinct values
        distinct: Vec<bool>,
        /// partitions that each hold the keys 1 to `rows`; none for a table that is not partitioned
        partitions: Vec<SnapshotPartition>,
    }

    impl Keys {
        fn new(rows: u64) -> Self {
            Self {
                rows,
                key: vec![KeyColumn {
                    name: "id".to_owned(),
                    sql_type: "integer".to_owned(),
                }],
                partitions: Vec::new(),
                keyless: None,
                distinct: Vec::new(),
            }
        }
    }

    impl SnapshotSource for Keys {
        type Error = Error;

        async fn read_split(&mut self, _: &TableRef) -> Result<SplitBasis, Error> {
            Ok(self
                .keyless
                .clone()
                .unwrap_or_else(|| SplitBasis::Identity(self.key.clone())))
        }

        async fn read_partitions(&mut self, _: &TableRef) -> Result<Vec<SnapshotPartition>, Error> {
            Ok(self.partitions.clone())
        }

        async fn read_bound(
            &mut self,
            _: &TableRef,
            partition: Option<&str>,
            _: &[KeyColumn],
            start: Option<&[Option<String>]>,
            rows: u64,
            distinct: bool,
        ) -> Result<Option<Vec<Option<String>>>, Error> {
            assert_eq!(partition.is_some(), !self.partitions.is_empty());
            self.distinct.push(distinct);
            let start: u64 = start.map_or(1, |start| start[0].as_deref().unwrap().parse().unwrap());

            let bound = start + rows;
            Ok((bound <= self.rows).then(|| vec![Some(bound.to_string())]))
        }

        /// `rows` rows, two to a page, of which the first four pages were counted
        async fn read_pages(&mut self, _: &TableRef, _: Option<&str>) -> Result<PageCount, Error> {
            Ok(PageCount {
                pages: self.rows.div_ceil(2),
                sampled_pages: 4,
                sampled_rows: 8,
            })
        }
    }

    fn plan(source: &mut Keys, chunk_rows: u64) -> Result<Vec<SnapshotChunk>, Error> {
        let options = SnapshotPlanOptions {
            table: TableRef::new("public", "t"),
            chunk_rows,
        };
        let mut future = std::pin::pin!(plan_snapshot(source, &options));
        let waker = std::task::Waker::noop();
        match future.as_mut().poll(&mut std::task::Context::from_waker(waker)) {
            std::task::Poll::Ready(plan) => plan,
            std::task::Poll::Pending => panic!("the test source never waits"),
        }
    }

    fn bounds(chunks: &[SnapshotChunk]) -> Vec<(Option<String>, Option<String>)> {
        chunks
            .iter()
            .map(|chunk| {
                (
                    chunk.start.as_ref().and_then(|start| start[0].clone()),
                    chunk.end.as_ref().and_then(|end| end[0].clone()),
                )
            })
            .collect()
    }

    #[test]
    fn takes_the_values_of_a_bound_and_rejects_a_null_one() {
        let table = TableRef::new("public", "t");
        let key = ["id".to_owned(), "code".to_owned()];

        let values = require_key_values(&table, &key, Some(&[Some("1".to_owned()), Some("a".to_owned())])).unwrap();
        let err = require_key_values(&table, &key, Some(&[Some("1".to_owned()), None]))
            .unwrap_err()
            .to_string();

        assert_eq!(values, Some(vec!["1".to_owned(), "a".to_owned()]));
        assert_eq!(require_key_values(&table, &key, None).unwrap(), None);
        assert!(err.contains("public.t") && err.contains("code"), "{err}");
    }

    #[test]
    fn plans_chunks_open_at_both_ends() {
        let chunks = plan(&mut Keys::new(5), 2).unwrap();

        assert_eq!(
            bounds(&chunks),
            [
                (None, Some("3".to_owned())),
                (Some("3".to_owned()), Some("5".to_owned())),
                (Some("5".to_owned()), None)
            ]
        );
        assert!(
            chunks
                .iter()
                .all(|chunk| chunk.key == ["id"] && chunk.key_types == ["integer"])
        );
    }

    #[test]
    fn plans_the_chunks_of_each_partition_apart() {
        let mut source = Keys::new(3);
        source.partitions = vec![partition("p0", "< 10"), partition("p1", "< 20")];

        let chunks = plan(&mut source, 2).unwrap();

        let partitions: Vec<Option<&str>> = chunks
            .iter()
            .map(|chunk| chunk.partition.as_ref().map(|partition| partition.name.as_str()))
            .collect();
        assert_eq!(partitions, [Some("p0"), Some("p0"), Some("p1"), Some("p1")]);
        assert_eq!(
            bounds(&chunks),
            [
                (None, Some("3".to_owned())),
                (Some("3".to_owned()), None),
                (None, Some("3".to_owned())),
                (Some("3".to_owned()), None)
            ]
        );
    }

    fn partition(name: &str, bound: &str) -> SnapshotPartition {
        SnapshotPartition {
            name: name.to_owned(),
            bound: bound.to_owned(),
        }
    }

    #[test]
    fn fails_on_a_chunk_whose_partition_was_dropped_or_changed_its_bound() {
        let mut source = Keys::new(5);
        source.partitions = vec![partition("p0", "< 10")];
        let chunk = plan(&mut source, 10).unwrap().remove(0);

        let dropped = check_chunk_partition(&chunk, &[partition("p1", "< 10")]).unwrap_err();
        let changed = check_chunk_partition(&chunk, &[partition("p0", "< 5")])
            .unwrap_err()
            .to_string();

        assert!(check_chunk_partition(&chunk, &[partition("p1", "< 20"), partition("p0", "< 10")]).is_ok());
        assert!(matches!(dropped, Error::SnapshotPartitionMissing { .. }));
        assert!(
            changed.contains("p0") && changed.contains("< 10") && changed.contains("< 5"),
            "{changed}"
        );
    }

    #[test]
    fn reads_a_chunk_planned_before_its_table_was_partitioned() {
        let chunk = plan(&mut Keys::new(5), 10).unwrap().remove(0);

        assert!(check_chunk_partition(&chunk, &[partition("p0", "< 10")]).is_ok());
    }

    #[test]
    fn plans_one_chunk_for_an_empty_table_and_rejects_zero_rows() {
        assert_eq!(bounds(&plan(&mut Keys::new(0), 10).unwrap()), [(None, None)]);
        assert!(matches!(plan(&mut Keys::new(5), 0), Err(Error::InvalidChunkRows)));
    }

    #[test]
    fn plans_ranges_of_an_index_s_distinct_values_for_a_table_without_a_row_identity() {
        let mut source = Keys::new(5);
        source.keyless = Some(SplitBasis::Index {
            name: "by_day".to_owned(),
            column: KeyColumn {
                name: "day".to_owned(),
                sql_type: "date".to_owned(),
            },
        });

        let chunks = plan(&mut source, 2).unwrap();

        assert_eq!(bounds(&chunks).len(), 3);
        assert!(source.distinct.iter().all(|&distinct| distinct));
        assert!(chunks.iter().all(|chunk| chunk.key == ["day"]
            && chunk.split
                == ChunkSplit::Index {
                    name: "by_day".to_owned()
                }));
    }

    #[test]
    fn plans_ranges_of_pages_sized_by_the_rows_counted_on_the_first_pages() {
        let mut source = Keys::new(10);
        source.keyless = Some(SplitBasis::Pages {
            storage: "16384".to_owned(),
        });

        let chunks = plan(&mut source, 4).unwrap();

        // ten rows on five pages, two to a page: four rows are two pages, and the last chunk is open
        assert_eq!(
            bounds(&chunks),
            [
                (None, Some("2".to_owned())),
                (Some("2".to_owned()), Some("4".to_owned())),
                (Some("4".to_owned()), None)
            ]
        );
        assert!(chunks.iter().all(|chunk| chunk.key.is_empty()));
    }

    #[test]
    fn plans_one_chunk_per_partition_for_a_table_with_nothing_to_split_it_by() {
        let mut source = Keys::new(5);
        source.keyless = Some(SplitBasis::Table);
        source.partitions = vec![partition("p0", "VALUES LESS THAN (10)"), partition("p1", "MAXVALUE")];

        let chunks = plan(&mut source, 2).unwrap();

        assert_eq!(bounds(&chunks), [(None, None), (None, None)]);
        assert!(chunks.iter().all(|chunk| chunk.split == ChunkSplit::Table));
    }

    #[test]
    fn fails_on_a_row_identity_without_columns() {
        let mut source = Keys::new(5);
        source.key.clear();

        assert!(matches!(plan(&mut source, 2), Err(Error::NoRowIdentity { .. })));
    }

    #[test]
    fn fails_on_a_chunk_planned_on_another_key_or_split() {
        let chunk = plan(&mut Keys::new(5), 10).unwrap().remove(0);
        let bigint = SplitBasis::Identity(vec![KeyColumn {
            name: "id".to_owned(),
            sql_type: "bigint".to_owned(),
        }]);

        let err = check_chunk_split(&chunk, &bigint).unwrap_err().to_string();
        let rewritten = check_chunk_split(
            &SnapshotChunk {
                split: ChunkSplit::Pages {
                    storage: "1".to_owned(),
                },
                key: Vec::new(),
                key_types: Vec::new(),
                ..chunk.clone()
            },
            &SplitBasis::Pages {
                storage: "2".to_owned(),
            },
        );

        assert!(check_chunk_split(&chunk, &SplitBasis::Identity(Keys::new(0).key)).is_ok());
        assert_eq!(chunk.key_columns(), Keys::new(0).key);
        assert!(err.contains("id integer") && err.contains("id bigint"), "{err}");
        assert!(rewritten.is_err());
        assert!(check_chunk_split(&chunk, &SplitBasis::Table).is_err());
    }

    #[test]
    fn reads_a_page_bound_as_one_page_number() {
        let table = TableRef::new("public", "t");

        assert_eq!(
            require_page_bound(&table, Some(&[Some("12".to_owned())])).unwrap(),
            Some(12)
        );
        assert_eq!(require_page_bound(&table, None).unwrap(), None);
        assert!(require_page_bound(&table, Some(&[Some("x".to_owned())])).is_err());
        assert!(require_page_bound(&table, Some(&[None])).is_err());
    }

    /// Pages through rows of the given widths, as a snapshot does; the rows copied and the rows kept.
    fn page_through(widths: &[usize], limits: BatchSize) -> (usize, usize) {
        let (mut next, mut copied, mut page_rows) = (0, 0, limits.rows);
        while next < widths.len() {
            let limit = page_rows;
            let page = &widths[next..(next + limit).min(widths.len())];
            let (mut rows, mut bytes) = (0, 0);
            for width in page {
                rows += 1;
                bytes += width;
                if bytes >= limits.bytes {
                    break;
                }
            }
            copied += page.len();
            next += rows;
            let full = bytes >= limits.bytes;
            page_rows = size_next_page(
                Page {
                    rows,
                    bytes,
                    full,
                    limit,
                },
                limits,
            );
        }
        (copied, widths.len())
    }

    #[test]
    fn sizes_pages_to_the_rows_that_fit_so_few_copied_rows_are_dropped() {
        let limits = BatchSize {
            rows: 10_000,
            bytes: 100_000,
        };
        // widths that vary from row to row, the case doubling copies and drops rows on
        let widths: Vec<usize> = (0..200_000).map(|i| 100 + (i * 7919) % 900).collect();

        let (copied, kept) = page_through(&widths, limits);

        // the first page, sized by `batch_rows` alone, may drop most of what it copied
        let dropped = copied - kept;
        assert!(dropped < limits.rows + kept / 20, "copied {copied} rows to keep {kept}");
    }

    #[test]
    fn grows_pages_back_to_batch_rows_once_rows_narrow() {
        let limits = BatchSize {
            rows: 1_000,
            bytes: 10_000,
        };
        let wide = Page {
            rows: 10,
            bytes: 10_000,
            full: true,
            limit: 1_000,
        };
        let narrow = Page {
            rows: 10,
            bytes: 10,
            full: false,
            limit: 10,
        };

        assert_eq!(size_next_page(wide, limits), 10);
        assert_eq!(size_next_page(narrow, limits), 1_000);
    }
}
