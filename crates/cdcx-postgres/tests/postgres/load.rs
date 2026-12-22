//! the load a source takes while cdcx reads a snapshot and the changes after it

use std::time::{Duration, Instant};

use cdcx_core::MAX_BATCH_BYTES;
use cdcx_postgres::{Lsn, SlotHealthOptions, slot_health};
use tokio::sync::{Mutex, Notify};
use tokio::time::{sleep, timeout};
use tokio_postgres::NoTls;

use crate::fixture::{Fixture, all, rows};

/// the rows the big table holds
const ROWS: i64 = 20_000;
/// the rows an insert statement writes
const BATCH: i64 = 1_000;
/// the bytes a row's body holds, so the snapshot reads a table of real size
const BODY: i64 = 4_000;
/// the pace the writer keeps, one row per interval
const INTERVAL: Duration = Duration::from_millis(10);
/// the rows a snapshot chunk holds: small enough that the snapshot takes seconds, so the writer's latencies
/// have a window to speak for
const CHUNK_ROWS: u64 = 500;
/// the rows a batch holds
const BATCH_ROWS: usize = 500;

/// Bounds the active load run, including the first commit, stop sample, and writer shutdown.
const LOAD_TIMEOUT: Duration = Duration::from_secs(120);

/// Inserts one row per transaction, at the pace of `INTERVAL`, and records each statement's latency.
async fn write(
    connection: &str,
    last_committed: &Mutex<i64>,
    first_commit: &Notify,
    stop_writer: &Notify,
) -> Vec<Duration> {
    let (client, driver) = tokio_postgres::connect(connection, NoTls)
        .await
        .expect("connect load writer");
    let inserts = async move {
        let mut latencies = Vec::new();
        loop {
            let mut committed = last_committed.lock().await;
            let id = *committed + 1;
            let started = Instant::now();
            // autocommit makes the statement a transaction of its own
            client.execute("INSERT INTO writes VALUES ($1)", &[&id]).await?;
            let latency = started.elapsed();
            *committed = id;
            drop(committed);
            latencies.push(latency);
            if id == 1 {
                first_commit.notify_one();
            }
            tokio::select! {
                biased;
                _ = stop_writer.notified() => break,
                _ = sleep(INTERVAL.saturating_sub(started.elapsed())) => {}
            }
        }
        drop(client);
        Ok::<_, tokio_postgres::Error>(latencies)
    };
    let (latencies, ()) = tokio::try_join!(inserts, driver).expect("run load writer");
    latencies
}

/// The bytes the slot keeps in the WAL, which grows with every write the reader does not confirm.
async fn retained_wal(f: &Fixture) -> u64 {
    let health = slot_health(&f.connection, &SlotHealthOptions { slot: f.slot() })
        .await
        .unwrap()
        .unwrap();
    health.retained_wal_bytes.unwrap_or(0)
}

/// The position a read starts from: at or after the slot's restart LSN, or the server refuses the read.
async fn start_position(f: &Fixture) -> Lsn {
    let health = slot_health(&f.connection, &SlotHealthOptions { slot: f.slot() })
        .await
        .unwrap()
        .unwrap();
    let restart = health.restart_lsn.unwrap();
    for _ in 0..100 {
        let position = f.position().await;
        if position >= restart {
            return position;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the server did not flush the WAL up to the slot's restart LSN");
}

/// The number of an `id=N` row.
fn number(row: &str) -> i64 {
    row.trim_start_matches("id=").parse().unwrap()
}

/// The report of one run: the writer's statement latencies, the reads' wall times and the slot's WAL growth.
fn report(
    latencies: &mut [Duration],
    snapshot_seconds: f64,
    changes_seconds: f64,
    window_seconds: f64,
    retained_before: u64,
    retained_after: u64,
) {
    latencies.sort_unstable();
    let len = latencies.len();
    let (p50, p99, max) = (latencies[len / 2], latencies[len * 99 / 100], latencies[len - 1]);
    println!(
        "postgres load fixture: rows={ROWS} writes={} writer_p50_ms={:.2} writer_p99_ms={:.2} writer_max_ms={:.2} \
         snapshot_s={snapshot_seconds:.2} changes_s={changes_seconds:.2} window_s={window_seconds:.2} \
         retained_wal_bytes={retained_before}->{retained_after}",
        latencies.len(),
        p50.as_secs_f64() * 1000.0,
        p99.as_secs_f64() * 1000.0,
        max.as_secs_f64() * 1000.0,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_a_snapshot_and_the_changes_after_it_while_the_source_is_written_to() {
    let f = Fixture::new(
        "load",
        &[
            "CREATE TABLE big (id int PRIMARY KEY, body text)",
            "CREATE TABLE writes (id bigint PRIMARY KEY)",
        ],
    )
    .await;
    for batch in 0..(ROWS / BATCH) {
        let offset = batch * BATCH;
        f.execute(&format!(
            "INSERT INTO big SELECT i + {offset}, repeat('x', {BODY}) FROM generate_series(1, {BATCH}) i"
        ))
        .await;
    }
    f.publish(&["big", "writes"]).await;

    let retained_before = retained_wal(&f).await;
    let start = start_position(&f).await;
    let last_committed = Mutex::new(0);
    let first_commit = Notify::new();
    let stop_writer = Notify::new();
    let writer = write(&f.connection, &last_committed, &first_commit, &stop_writer);
    let read = async {
        first_commit.notified().await;
        let snapshot_started = Instant::now();
        let chunks = f.plan("big", CHUNK_ROWS).await;
        let mut snapshot = Vec::new();
        for chunk in chunks {
            snapshot.extend(f.read_chunk(chunk, BATCH_ROWS, MAX_BATCH_BYTES).await);
        }
        let snapshot_seconds = snapshot_started.elapsed().as_secs_f64();

        // Sample the position between transactions, then let the writer run during the change read.
        let (stop, stop_id) = {
            let committed = last_committed.lock().await;
            (f.position().await, *committed)
        };
        let changes_started = Instant::now();
        let (changes, _) = f.read_all(f.options(&["writes"], start, stop)).await;
        let changes_seconds = changes_started.elapsed().as_secs_f64();
        stop_writer.notify_one();
        (snapshot, snapshot_seconds, changes, changes_seconds, stop_id)
    };

    let window_started = Instant::now();
    let (mut latencies, (snapshot, snapshot_seconds, changes, changes_seconds, stop_id)) =
        timeout(LOAD_TIMEOUT, async { tokio::join!(writer, read) })
            .await
            .expect("load run did not finish");
    let window_seconds = window_started.elapsed().as_secs_f64();

    let mut snapshotted: Vec<i64> = snapshot
        .iter()
        .flat_map(|batch| rows(batch.batch(), &["id"]))
        .map(|row| number(&row))
        .collect();
    snapshotted.sort_unstable();
    assert_eq!(snapshotted, (1..=ROWS).collect::<Vec<_>>());

    let written = all(&changes, &["id"]);
    assert_eq!(
        written.len(),
        stop_id as usize,
        "the change read ends at the stop position"
    );
    for (row, expected) in written.iter().zip(1..=stop_id) {
        assert_eq!(
            number(row),
            expected,
            "the change read holds each committed ID in order"
        );
    }

    let retained_after = retained_wal(&f).await;
    report(
        &mut latencies,
        snapshot_seconds,
        changes_seconds,
        window_seconds,
        retained_before,
        retained_after,
    );
}
