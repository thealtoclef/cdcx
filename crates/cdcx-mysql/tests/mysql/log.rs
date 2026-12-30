use std::io::Write;
use std::sync::{Arc, Mutex, Once};

use cdcx_mysql::PositionKind;
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::filter::LevelFilter;

use crate::fixture::Fixture;

/// The events logged on this thread while the guard lives, as text; a current-thread test runtime runs the read
/// on this thread.
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Captured {
    fn start() -> (Self, DefaultGuard) {
        // tracing caches whether a callsite is enabled across threads; with no global subscriber, another test's
        // thread can cache a callsite as disabled while this thread's subscriber is not yet set, and its events
        // are then lost here. a global subscriber that discards events keeps every callsite enabled
        static GLOBAL: Once = Once::new();
        GLOBAL.call_once(|| {
            let discard = tracing_subscriber::fmt()
                .with_max_level(LevelFilter::DEBUG)
                .with_writer(std::io::sink)
                .finish();
            tracing::subscriber::set_global_default(discard).unwrap();
        });
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let writer = Arc::clone(&buffer);
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(LevelFilter::DEBUG)
            .with_ansi(false)
            .with_writer(move || Sink(Arc::clone(&writer)))
            .finish();
        (Self(buffer), tracing::subscriber::set_default(subscriber))
    }

    fn lines(&self) -> Vec<String> {
        String::from_utf8(self.0.lock().unwrap().clone())
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn warnings(&self) -> Vec<String> {
        self.lines()
            .into_iter()
            .filter(|line| line.contains(" WARN "))
            .collect()
    }
}

struct Sink(Arc<Mutex<Vec<u8>>>);

impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn logs_a_read_and_its_batches_without_row_values() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, label varchar(20))"]).await;
    let start = f.position(PositionKind::File).await;
    f.execute("INSERT INTO items VALUES (1, 'secret-label')").await;
    let stop = f.position(PositionKind::File).await;
    let (captured, _guard) = Captured::start();

    f.read_all(f.options(&["items"], start, stop)).await;

    let lines = captured.lines();
    let started = lines.iter().filter(|line| line.contains("Read started")).count();
    let ended: Vec<&String> = lines.iter().filter(|line| line.contains("Read ended")).collect();
    assert_eq!(started, 1, "{lines:#?}");
    assert!(
        matches!(ended.as_slice(), [line] if line.contains("cdcx.mysql") && line.contains("rows=1")),
        "{lines:#?}"
    );
    assert!(lines.iter().any(|line| line.contains("Yielded a batch")), "{lines:#?}");
    assert!(!lines.iter().any(|line| line.contains("secret-label")), "{lines:#?}");
}

#[tokio::test]
async fn warns_of_partition_operations_that_move_rows_of_a_requested_table_without_binlog_rows() {
    let partitioned = "(id int PRIMARY KEY) PARTITION BY RANGE (id) \
         (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20), PARTITION p2 VALUES LESS THAN (30))";
    let f = Fixture::new(&[
        &format!("CREATE TABLE items {partitioned}"),
        &format!("CREATE TABLE other {partitioned}"),
    ])
    .await;
    let start = f.position(PositionKind::File).await;
    f.execute("INSERT INTO items VALUES (1), (11), (21)").await;
    f.execute("ALTER TABLE items DROP PARTITION p0").await;
    f.execute("ALTER TABLE items TRUNCATE PARTITION p1").await;
    f.execute("ALTER TABLE items REORGANIZE PARTITION p2 INTO (PARTITION p2 VALUES LESS THAN (40))")
        .await;
    f.execute("ALTER TABLE other DROP PARTITION p0").await;
    let stop = f.position(PositionKind::File).await;
    let (captured, _guard) = Captured::start();

    f.read_all(f.options(&["items"], start, stop)).await;

    let warnings = captured.warnings();
    assert_eq!(warnings.len(), 2, "{warnings:#?}");
    assert!(
        warnings[0].contains("table=test.items") && warnings[0].contains("operation=DROP PARTITION p0"),
        "{warnings:#?}"
    );
    assert!(warnings[1].contains("operation=TRUNCATE PARTITION p1"), "{warnings:#?}");
}

#[tokio::test]
async fn warns_of_a_requested_table_a_partition_is_exchanged_with() {
    let f = Fixture::new(&[
        "CREATE TABLE items (id int PRIMARY KEY) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10))",
        "CREATE TABLE archive (id int PRIMARY KEY)",
    ])
    .await;
    let start = f.position(PositionKind::File).await;
    f.execute("INSERT INTO items VALUES (1)").await;
    f.execute("ALTER TABLE items EXCHANGE PARTITION p0 WITH TABLE archive")
        .await;
    let stop = f.position(PositionKind::File).await;
    let (captured, _guard) = Captured::start();

    f.read_all(f.options(&["archive"], start, stop)).await;

    let warnings = captured.warnings();
    assert_eq!(warnings.len(), 1, "{warnings:#?}");
    assert!(
        warnings[0].contains("table=test.archive") && warnings[0].contains("operation=EXCHANGE PARTITION p0"),
        "{warnings:#?}"
    );
}

#[tokio::test]
async fn warns_once_of_row_changes_written_as_statements() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    let start = f.position(PositionKind::File).await;
    f.execute(
        "SET SESSION binlog_format = 'STATEMENT'; INSERT INTO items VALUES (1); \
         WITH old AS (SELECT 1 AS id) DELETE items FROM items JOIN old USING (id); \
         SELECT 2 INTO OUTFILE '/var/lib/mysql-files/items.txt'; \
         LOAD DATA INFILE '/var/lib/mysql-files/items.txt' INTO TABLE items; \
         SET SESSION binlog_format = 'ROW'",
    )
    .await;
    f.execute("INSERT INTO items VALUES (3)").await;
    let stop = f.position(PositionKind::File).await;
    let (captured, _guard) = Captured::start();

    f.read_all(f.options(&["items"], start, stop)).await;

    let warnings = captured.warnings();
    assert!(
        matches!(warnings.as_slice(), [line] if line.contains("statements=3") && line.contains("binlog_format")),
        "{warnings:#?}"
    );
}

#[tokio::test]
async fn warns_once_per_column_of_zero_dates_read_as_null_without_their_values() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, day date, at datetime)"]).await;
    let start = f.position(PositionKind::File).await;
    f.execute(
        "SET SESSION sql_mode = ''; INSERT INTO items VALUES \
         (1, '0000-00-00', '2024-01-01 00:00:00'), (2, '2024-07-00', '0000-00-00 00:00:00'), \
         (3, '0000-00-00', '2024-01-01 00:00:00')",
    )
    .await;
    let stop = f.position(PositionKind::File).await;
    let (captured, _guard) = Captured::start();

    f.read_all(f.options(&["items"], start, stop)).await;
    f.snapshot("items", 1).await;

    let warnings = captured.warnings();
    let zero = |column: &str, count: u32| {
        warnings
            .iter()
            .filter(|line| {
                line.contains("table=test.items")
                    && line.contains(&format!("column={column} "))
                    && line.contains(&format!("count={count}"))
                    && line.contains("Zero dates")
            })
            .count()
    };
    // once for the read, once for the snapshot's one chunk
    assert_eq!(
        (zero("day", 3), zero("at", 1), warnings.len()),
        (2, 2, 4),
        "{warnings:#?}"
    );
    assert!(!warnings.iter().any(|line| line.contains("2024-07")), "{warnings:#?}");
}

#[tokio::test]
async fn warns_of_zero_dates_in_the_old_row_an_update_of_a_table_without_a_key_deletes() {
    let f = Fixture::new(&["CREATE TABLE heap_items (id int, day date)"]).await;
    f.execute("SET SESSION sql_mode = ''; INSERT INTO heap_items VALUES (1, '0000-00-00')")
        .await;
    let start = f.position(PositionKind::File).await;
    f.execute("UPDATE heap_items SET day = '2024-01-01' WHERE id = 1").await;
    let stop = f.position(PositionKind::File).await;
    let (captured, _guard) = Captured::start();

    f.read_all(f.options(&["heap_items"], start, stop)).await;

    // the update yields the old row's delete, whose zero date was read as null
    let warnings = captured.warnings();
    assert!(
        matches!(warnings.as_slice(), [line] if line.contains("column=day ") && line.contains("count=1")
            && line.contains("Zero dates")),
        "{warnings:#?}"
    );
}

#[tokio::test]
async fn warns_once_of_rows_read_without_an_identity_since_the_identity_changed() {
    let f = Fixture::new(&["CREATE TABLE swapped_key (id int PRIMARY KEY, code int NOT NULL)"]).await;
    let start = f.position(PositionKind::File).await;
    f.execute("INSERT INTO swapped_key VALUES (1, 10)").await;
    f.execute("UPDATE swapped_key SET code = 11").await;
    f.execute("ALTER TABLE swapped_key DROP PRIMARY KEY, ADD PRIMARY KEY (code)")
        .await;
    f.execute("INSERT INTO swapped_key VALUES (2, 20)").await;
    let stop = f.position(PositionKind::File).await;
    let (captured, _guard) = Captured::start();

    f.read_all(f.options(&["swapped_key"], start, stop)).await;

    // the insert, and the update's delete and new row, written before the key changed
    let warnings = captured.warnings();
    assert!(
        matches!(warnings.as_slice(), [line] if line.contains("table=test.swapped_key") && line.contains("rows=3")
            && line.contains("without a row identity")),
        "{warnings:#?}"
    );
}

#[tokio::test]
async fn warns_of_no_rows_without_an_identity_for_a_table_that_never_had_one() {
    let f = Fixture::new(&["CREATE TABLE plain_heap (id int, note varchar(10), KEY by_id (id))"]).await;
    let start = f.position(PositionKind::File).await;
    f.execute("INSERT INTO plain_heap VALUES (1, 'a')").await;
    f.execute("DROP INDEX by_id ON plain_heap").await;
    f.execute("ALTER TABLE plain_heap MODIFY note varchar(20)").await;
    let stop = f.position(PositionKind::File).await;
    let (captured, _guard) = Captured::start();

    f.read_all(f.options(&["plain_heap"], start, stop)).await;

    assert_eq!(captured.warnings(), Vec::<String>::new());
}

#[tokio::test]
async fn warns_of_rows_read_without_the_primary_key_a_later_ddl_dropped() {
    let f = Fixture::new(&["CREATE TABLE dropped_key (id int PRIMARY KEY, code int)"]).await;
    let start = f.position(PositionKind::File).await;
    f.execute("INSERT INTO dropped_key VALUES (1, 10)").await;
    f.execute("ALTER TABLE dropped_key DROP PRIMARY KEY").await;
    let stop = f.position(PositionKind::File).await;
    let (captured, _guard) = Captured::start();

    f.read_all(f.options(&["dropped_key"], start, stop)).await;

    let warnings = captured.warnings();
    assert!(
        matches!(warnings.as_slice(), [line] if line.contains("table=test.dropped_key") && line.contains("rows=1")),
        "{warnings:#?}"
    );
}
