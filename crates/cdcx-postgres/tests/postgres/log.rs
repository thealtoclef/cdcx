use std::io::Write;
use std::sync::{Arc, Mutex, Once};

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
async fn logs_a_read_and_a_snapshot_chunk_without_row_values() {
    let f = Fixture::new("logged", &["CREATE TABLE logged (id int PRIMARY KEY, label text)"]).await;
    f.publish(&["logged"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO logged VALUES (1, 'secret-label')").await;
    let stop = f.position().await;
    let (captured, _guard) = Captured::start();

    f.read_all(f.options(&["logged"], start, stop)).await;
    f.snapshot("logged", 10).await;

    let lines = captured.lines();
    let count = |text: &str| lines.iter().filter(|line| line.contains(text)).count();
    assert_eq!(count("Read started"), 1, "{lines:#?}");
    assert!(
        lines
            .iter()
            .any(|line| line.contains("Read ended") && line.contains("cdcx.postgres") && line.contains("rows=1")),
        "{lines:#?}"
    );
    assert_eq!(count("Planned a snapshot"), 1, "{lines:#?}");
    assert_eq!(count("Snapshot chunk started"), 1, "{lines:#?}");
    assert!(
        lines
            .iter()
            .any(|line| line.contains("Snapshot chunk ended") && line.contains("rows=1")),
        "{lines:#?}"
    );
    assert_eq!(count("secret-label"), 0, "{lines:#?}");
}

#[tokio::test]
async fn warns_once_per_column_of_values_read_as_null_without_their_values() {
    let f = Fixture::new("shaped", &["CREATE TABLE shaped (id int PRIMARY KEY, cells int[])"]).await;
    f.publish(&["shaped"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO shaped VALUES (1, '{{1,2},{3,4}}'), (2, '{{98765,2}}'), (3, '{5}')")
        .await;
    let stop = f.position().await;
    let (captured, _guard) = Captured::start();

    f.read_all(f.options(&["shaped"], start, stop)).await;
    f.snapshot("shaped", 1).await;

    let warnings: Vec<String> = captured
        .lines()
        .into_iter()
        .filter(|line| line.contains(" WARN "))
        .collect();
    let multidimensional = warnings
        .iter()
        .filter(|line| {
            line.contains("table=public.shaped")
                && line.contains("column=cells")
                && line.contains("count=2")
                && line.contains("Multidimensional arrays")
        })
        .count();
    // once for the read, once for the snapshot's one chunk
    assert_eq!((multidimensional, warnings.len()), (2, 2), "{warnings:#?}");
    assert!(!warnings.iter().any(|line| line.contains("98765")), "{warnings:#?}");
}

#[tokio::test]
async fn warns_once_per_table_of_changes_from_a_partition_that_carried_no_key_of_the_table() {
    let f = Fixture::new(
        "keyless_part",
        &[
            "CREATE TABLE keyless_part (id int, region text, code int NOT NULL, PRIMARY KEY (id, region)) \
             PARTITION BY LIST (region)",
            "CREATE TABLE keyless_part_eu PARTITION OF keyless_part FOR VALUES IN ('eu')",
            "CREATE UNIQUE INDEX keyless_part_eu_code ON keyless_part_eu (code)",
            "ALTER TABLE keyless_part_eu REPLICA IDENTITY USING INDEX keyless_part_eu_code",
            "CREATE PUBLICATION pub_keyless_part FOR TABLE keyless_part WITH (publish_via_partition_root = true)",
            "SELECT pg_create_logical_replication_slot('slot_keyless_part', 'pgoutput')",
            "INSERT INTO keyless_part VALUES (1, 'eu', 7), (2, 'eu', 8)",
        ],
    )
    .await;
    let start = f.position().await;
    f.execute("DELETE FROM keyless_part WHERE id = 1").await;
    f.execute("UPDATE keyless_part SET code = 80 WHERE id = 2").await;
    let stop = f.position().await;
    let (captured, _guard) = Captured::start();

    f.read_all(f.options(&["keyless_part"], start, stop)).await;

    let warnings: Vec<String> = captured
        .lines()
        .into_iter()
        .filter(|line| line.contains(" WARN "))
        .collect();
    assert!(
        matches!(warnings.as_slice(), [line] if line.contains("table=public.keyless_part") && line.contains("changes=2")),
        "{warnings:#?}"
    );
}

#[tokio::test]
async fn warns_once_of_changes_read_without_an_identity_since_its_column_was_renamed() {
    let f = Fixture::new(
        "renamed_key",
        &[
            "CREATE TABLE renamed_key (id int PRIMARY KEY, label text)",
            "ALTER TABLE renamed_key REPLICA IDENTITY FULL",
            "INSERT INTO renamed_key VALUES (1, 'a'), (2, 'a')",
        ],
    )
    .await;
    f.publish(&["renamed_key"]).await;
    let start = f.position().await;
    f.execute("UPDATE renamed_key SET label = 'b'").await;
    f.execute("ALTER TABLE renamed_key RENAME COLUMN id TO order_id").await;
    let stop = f.position().await;
    let (captured, _guard) = Captured::start();

    f.read_all(f.options(&["renamed_key"], start, stop)).await;

    // a caller merging the table must know these rows carry no key to merge on
    let warnings: Vec<String> = captured
        .lines()
        .into_iter()
        .filter(|line| line.contains(" WARN "))
        .collect();
    assert!(
        matches!(warnings.as_slice(), [line] if line.contains("table=public.renamed_key")
            && line.contains("rows=4") && line.contains("without a row identity")),
        "{warnings:#?}"
    );
}

#[tokio::test]
async fn counts_no_truncate_among_the_rows_read_without_an_identity() {
    let f = Fixture::new(
        "renamed_truncated",
        &[
            "CREATE TABLE renamed_truncated (id int PRIMARY KEY, label text)",
            "ALTER TABLE renamed_truncated REPLICA IDENTITY FULL",
            "INSERT INTO renamed_truncated VALUES (1, 'a')",
        ],
    )
    .await;
    f.publish(&["renamed_truncated"]).await;
    let start = f.position().await;
    f.execute("UPDATE renamed_truncated SET label = 'b'").await;
    f.execute("TRUNCATE renamed_truncated").await;
    f.execute("ALTER TABLE renamed_truncated RENAME COLUMN id TO order_id")
        .await;
    let stop = f.position().await;
    let (captured, _guard) = Captured::start();

    f.read_all(f.options(&["renamed_truncated"], start, stop)).await;

    // the update's delete and new row, not the truncate
    let warnings: Vec<String> = captured
        .lines()
        .into_iter()
        .filter(|line| line.contains(" WARN "))
        .collect();
    assert!(
        matches!(warnings.as_slice(), [line] if line.contains("rows=2")),
        "{warnings:#?}"
    );
}
