use std::collections::BTreeMap;
use std::future::Future;
use std::time::{Duration, Instant};

use crate::{ChangeBatch, Error, Operation, Result, TableRef};

/// The most value bytes a batch buffers. Arrow's `Utf8`, `Binary` and `List` columns address their values with
/// 32-bit offsets, so a column holds less than 2 GiB; a batch flushed once it reaches 1 GiB stays below that limit
/// as long as one value stays below 1 GiB, which holds for Postgres (1 GB) and MySQL (`max_allowed_packet`).
pub const MAX_BATCH_BYTES: usize = 1 << 30;

/// The limits a read flushes a batch at, named so a call cannot swap them.
#[derive(Debug, Clone, Copy)]
pub struct BatchSize {
    pub rows: usize,
    pub bytes: usize,
}

impl BatchSize {
    /// A batch holds at least one row, and between one byte and `MAX_BATCH_BYTES` of values.
    pub fn check(&self) -> Result<()> {
        if self.rows == 0 {
            return Err(Error::InvalidBatchRows { batch_rows: self.rows });
        }
        if self.bytes == 0 || self.bytes > MAX_BATCH_BYTES {
            return Err(Error::InvalidBatchBytes {
                batch_bytes: self.bytes,
                max: MAX_BATCH_BYTES,
            });
        }
        Ok(())
    }
}

/// A bounded read that yields Arrow batches until it ends: a change read up to its stop position, or a snapshot
/// chunk. After an error it stays failed: a later batch would follow rows the failure lost.
pub trait BatchStream {
    /// the position each batch ends at; `()` for a snapshot, whose rows precede every change
    type Position;
    type Error;

    /// The next batch, or `None` once the read reached its end.
    fn next_batch(
        &mut self,
    ) -> impl Future<Output = std::result::Result<Option<ChangeBatch<Self::Position>>, Self::Error>> + Send;
}

/// Keeps a read failed once one of its steps failed, so it cannot go on past what the failure lost.
#[derive(Debug, Default)]
pub struct Failure {
    failed: bool,
}

impl Failure {
    /// Fails with `failed` if an earlier step failed.
    pub fn check<E>(&self, failed: impl FnOnce() -> E) -> std::result::Result<(), E> {
        match self.failed {
            true => Err(failed()),
            false => Ok(()),
        }
    }

    /// Records the outcome of a step; true if it failed, so the caller releases what the read held.
    pub fn record<T, E>(&mut self, outcome: &std::result::Result<T, E>) -> bool {
        self.failed |= outcome.is_err();
        outcome.is_err()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checks_batch_sizes() {
        assert!(BatchSize { rows: 1, bytes: 1 }.check().is_ok());
        assert!(
            BatchSize {
                rows: 1,
                bytes: MAX_BATCH_BYTES
            }
            .check()
            .is_ok()
        );
        assert!(matches!(
            BatchSize { rows: 0, bytes: 1 }.check(),
            Err(Error::InvalidBatchRows { .. })
        ));
        assert!(matches!(
            BatchSize { rows: 1, bytes: 0 }.check(),
            Err(Error::InvalidBatchBytes { .. })
        ));
        assert!(matches!(
            BatchSize {
                rows: 1,
                bytes: MAX_BATCH_BYTES + 1
            }
            .check(),
            Err(Error::InvalidBatchBytes { .. })
        ));
    }

    #[test]
    fn stays_failed_after_a_failed_step() {
        let mut failure = Failure::default();

        assert!(!failure.record(&Ok::<(), ()>(())));
        assert!(failure.check(|| "failed").is_ok());
        assert!(failure.record(&Err::<(), ()>(())));
        assert!(!failure.record(&Ok::<(), ()>(())));
        assert_eq!(failure.check(|| "failed"), Err("failed"));
    }

    #[test]
    fn counts_rows_without_an_identity_per_table_but_no_truncate() {
        let mut unidentified = UnidentifiedRows::default();
        let orders = TableRef::new("shop", "orders");

        unidentified.count(&orders, Operation::Delete);
        unidentified.count(&orders, Operation::Update);
        unidentified.count(&orders, Operation::Truncate);

        assert_eq!(unidentified.iter().collect::<Vec<_>>(), [(&orders, 2)]);
    }

    #[test]
    fn counts_altered_values_once_per_table_column_and_reason() {
        let mut altered = AlteredValues::default();

        let orders = TableRef::new("shop", "orders");
        altered.count(&orders, "due", "zero date");
        altered.count(&orders, "due", "zero date");
        altered.count(&orders, "note", "invalid text");

        assert_eq!(
            altered.iter().collect::<Vec<_>>(),
            vec![
                AlteredColumn {
                    table: &orders,
                    column: "due",
                    reason: "zero date",
                    count: 2
                },
                AlteredColumn {
                    table: &orders,
                    column: "note",
                    reason: "invalid text",
                    count: 1
                },
            ]
        );
    }
}

/// What a read or a snapshot chunk yielded, counted as its batches are taken, for the summary its engine logs when
/// it ends.
#[derive(Debug)]
pub struct ReadTally {
    started: Instant,
    batches: u64,
    rows: u64,
    bytes: u64,
}

impl ReadTally {
    /// A tally whose clock starts now.
    pub fn start() -> Self {
        Self {
            started: Instant::now(),
            batches: 0,
            rows: 0,
            bytes: 0,
        }
    }

    /// Counts a batch the read yields.
    pub fn count<P>(&mut self, batch: &ChangeBatch<P>) {
        self.batches += 1;
        self.rows += batch.batch().num_rows() as u64;
        self.bytes += batch.batch().get_array_memory_size() as u64;
    }

    pub fn batches(&self) -> u64 {
        self.batches
    }

    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// The Arrow memory the yielded batches held.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }
}

/// Values a read could not keep as the source wrote them, such as a MySQL zero date that no calendar holds,
/// counted per table, column and reason, so the read warns once for each when it ends, never once per row. The
/// source's data is not cdcx's to fix, so such a value never fails a read.
#[derive(Debug, Default)]
pub struct AlteredValues {
    /// counts by table, column and reason; a value counted again for one of them allocates nothing
    counts: BTreeMap<TableRef, BTreeMap<String, BTreeMap<&'static str, u64>>>,
}

impl AlteredValues {
    /// Counts one value of `column` of `table` read other than as written, for `reason`.
    pub fn count(&mut self, table: &TableRef, column: &str, reason: &'static str) {
        let columns = match self.counts.get_mut(table) {
            Some(columns) => columns,
            None => self.counts.entry(table.clone()).or_default(),
        };
        let reasons = match columns.get_mut(column) {
            Some(reasons) => reasons,
            None => columns.entry(column.to_owned()).or_default(),
        };
        *reasons.entry(reason).or_default() += 1;
    }

    /// Each table, column and reason counted, with its count, in that order.
    pub fn iter(&self) -> impl Iterator<Item = AlteredColumn<'_>> {
        self.counts.iter().flat_map(|(table, columns)| {
            columns.iter().flat_map(move |(column, reasons)| {
                reasons.iter().map(move |(&reason, &count)| AlteredColumn {
                    table,
                    column,
                    reason,
                    count,
                })
            })
        })
    }
}

/// Warns once per table, column and reason of the values an [`AlteredValues`] counted, naming no value, under
/// the engine's target: `tracing` takes a target only as a constant, so this expands in each engine.
#[macro_export]
macro_rules! warn_altered {
    ($target:expr, $altered:expr) => {
        for column in $altered.iter() {
            ::tracing::warn!(
                target: $target,
                table = %column.table,
                column = %column.column,
                count = column.count,
                "{}",
                column.reason
            );
        }
    };
}

/// Rows of each table a read yielded without a row identity because the identity they were written under cannot be
/// told, such as before a change of the key the read cannot undo, for one warning per table when it ends: a caller
/// merging the table on its key must append them.
#[derive(Debug, Default)]
pub struct UnidentifiedRows {
    counts: BTreeMap<TableRef, u64>,
}

impl UnidentifiedRows {
    /// Counts one row of `table` yielded without its identity; a truncate holds no row, so it is not counted.
    pub fn count(&mut self, table: &TableRef, operation: Operation) {
        if operation == Operation::Truncate {
            return;
        }
        match self.counts.get_mut(table) {
            Some(count) => *count += 1,
            None => {
                self.counts.insert(table.clone(), 1);
            }
        }
    }

    /// Each table counted, with its rows, in table order.
    pub fn iter(&self) -> impl Iterator<Item = (&TableRef, u64)> {
        self.counts.iter().map(|(table, &rows)| (table, rows))
    }
}

/// Warns once per table of the rows an [`UnidentifiedRows`] counted, under the engine's target.
#[macro_export]
macro_rules! warn_unidentified {
    ($target:expr, $unidentified:expr) => {
        for (table, rows) in $unidentified.iter() {
            ::tracing::warn!(
                target: $target,
                %table,
                rows,
                "Rows written before a change of the table's row identity that the read cannot undo were read \
                 without a row identity, as which columns identified a row then is unknown; append them, or take \
                 a new snapshot of the table"
            );
        }
    };
}

/// The values of one column a read altered for one reason.
#[derive(Debug, PartialEq, Eq)]
pub struct AlteredColumn<'a> {
    pub table: &'a TableRef,
    pub column: &'a str,
    pub reason: &'static str,
    pub count: u64,
}
