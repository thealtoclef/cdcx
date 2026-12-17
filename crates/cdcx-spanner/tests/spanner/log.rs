use std::io::Write;
use std::sync::{Arc, Mutex, Once};

use tracing::subscriber::DefaultGuard;
use tracing_subscriber::filter::LevelFilter;

use crate::fixture::{Fixture, STREAM_DDL};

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
    let f = Fixture::new(&[
        "CREATE TABLE items (id INT64 NOT NULL, label STRING(MAX)) PRIMARY KEY (id)",
        STREAM_DDL,
    ])
    .await;
    let start = f.position().await;
    f.execute(&["INSERT INTO items (id, label) VALUES (1, 'secret-label')"])
        .await;
    let stop = f.position().await;
    let (captured, _guard) = Captured::start();

    f.read_all(f.options(&["items"], start, stop)).await;
    f.snapshot("items", 10).await;

    let lines = captured.lines();
    let count = |text: &str| lines.iter().filter(|line| line.contains(text)).count();
    assert_eq!(count("Read started"), 1, "{lines:#?}");
    assert!(
        lines
            .iter()
            .any(|line| line.contains("Read ended") && line.contains("cdcx.spanner") && line.contains("rows=1")),
        "{lines:#?}"
    );
    assert!(count("Querying a partition") >= 1, "{lines:#?}");
    assert_eq!(count("Planned a snapshot"), 1, "{lines:#?}");
    assert!(
        lines
            .iter()
            .any(|line| line.contains("Snapshot chunk ended") && line.contains("rows=1")),
        "{lines:#?}"
    );
    assert_eq!(count("secret-label"), 0, "{lines:#?}");
}
