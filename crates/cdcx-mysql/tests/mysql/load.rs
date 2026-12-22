//! the load a source takes while cdcx reads a snapshot and the changes after it

use std::time::{Duration, Instant};

use cdcx_core::MAX_BATCH_BYTES;
use cdcx_mysql::{BinlogHealthOptions, PositionKind, binlog_health};
use mysql_async::prelude::Queryable;
use tokio::sync::{Mutex, Notify};
use tokio::time::{sleep, timeout};

use crate::fixture::{Fixture, all, insert_series, rows};

/// the rows the big table holds
const ROWS: u32 = 20_000;
/// the rows an insert statement writes
const BATCH: u32 = 1_000;
/// the bytes a row's body holds, so the snapshot reads a table of real size
const BODY: u32 = 4_000;
/// the pace the writer keeps, one row per interval
const INTERVAL: Duration = Duration::from_millis(10);
/// the rows a snapshot chunk holds: small enough that the snapshot takes seconds, so the writer's latencies
/// have a window to speak for
const CHUNK_ROWS: u64 = 50;
/// the rows a batch holds
const BATCH_ROWS: usize = 50;

/// Bounds the active load run, including the first commit, stop sample, and writer shutdown.
const LOAD_TIMEOUT: Duration = Duration::from_secs(120);

/// Inserts one row per transaction, at the pace of `INTERVAL`, and records each statement's latency.
async fn write(
    connection: &str,
    last_committed: &Mutex<i64>,
    first_commit: &Notify,
    stop_writer: &Notify,
) -> Vec<Duration> {
    let opts = mysql_async::Opts::from_url(connection).unwrap();
    let mut conn = mysql_async::Conn::new(opts).await.expect("connect load writer");
    let mut latencies = Vec::new();
    loop {
        let mut committed = last_committed.lock().await;
        let id = *committed + 1;
        let started = Instant::now();
        // autocommit makes the statement a transaction of its own
        conn.exec_drop("INSERT INTO writes VALUES (?)", (id,))
            .await
            .expect("insert load row");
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
    conn.disconnect().await.expect("disconnect load writer");
    latencies
}

/// The bytes the server's binlog holds, as the sizes of its files.
async fn binlog_bytes(connection: &str) -> u64 {
    let opts = mysql_async::Opts::from_url(connection).unwrap();
    let mut conn = mysql_async::Conn::new(opts).await.unwrap();
    let rows: Vec<mysql_async::Row> = conn.query("SHOW BINARY LOGS").await.unwrap();
    let total = rows.iter().filter_map(|row| row.get::<u64, _>(1)).sum();
    conn.disconnect().await.unwrap();
    total
}

/// The number of an `id=N` row.
fn number(row: &str) -> i64 {
    row.trim_start_matches("id=").parse().unwrap()
}

/// The report of one run: the writer's statement latencies, the reads' wall times and the binlog's growth.
fn report(
    latencies: &mut [Duration],
    snapshot_seconds: f64,
    changes_seconds: f64,
    window_seconds: f64,
    binlog_bytes: u64,
) {
    latencies.sort_unstable();
    let len = latencies.len();
    let (p50, p99, max) = (latencies[len / 2], latencies[len * 99 / 100], latencies[len - 1]);
    println!(
        "mysql load fixture: rows={ROWS} writes={} writer_p50_ms={:.2} writer_p99_ms={:.2} writer_max_ms={:.2} \
         snapshot_s={snapshot_seconds:.2} changes_s={changes_seconds:.2} window_s={window_seconds:.2} \
         binlog_bytes={binlog_bytes}",
        latencies.len(),
        p50.as_secs_f64() * 1000.0,
        p99.as_secs_f64() * 1000.0,
        max.as_secs_f64() * 1000.0,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_a_snapshot_and_the_changes_after_it_while_the_source_is_written_to() {
    let f = Fixture::new(&[
        "CREATE TABLE big (id int PRIMARY KEY, body text)",
        "CREATE TABLE writes (id bigint PRIMARY KEY)",
    ])
    .await;
    for batch in 0..(ROWS / BATCH) {
        let offset = batch * BATCH;
        f.execute(&insert_series(
            "big",
            BATCH,
            &format!("i + {offset}, REPEAT('x', {BODY})"),
        ))
        .await;
    }

    let binlog_before = binlog_bytes(&f.connection).await;
    let start = f.position(PositionKind::File).await;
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
            (f.position(PositionKind::File).await, *committed)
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
    assert_eq!(snapshotted, (1..=ROWS as i64).collect::<Vec<_>>());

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

    let binlog_after = binlog_bytes(&f.connection).await;
    report(
        &mut latencies,
        snapshot_seconds,
        changes_seconds,
        window_seconds,
        binlog_after.saturating_sub(binlog_before),
    );
}

#[tokio::test]
async fn measures_end_to_end_reads_with_a_larger_ddl_history_backlog() {
    let f = Fixture::new(&[
        "CREATE TABLE history (id int PRIMARY KEY, label text)",
        "CREATE TABLE backlog (id int PRIMARY KEY, body text)",
    ])
    .await;
    let start = f.position(PositionKind::File).await;
    f.execute("INSERT INTO history VALUES (1, 'old')").await;
    let stop = f.position(PositionKind::File).await;

    f.execute("ALTER TABLE history RENAME COLUMN label TO title").await;
    let options = f.options(&["history"], start.clone(), stop);
    let health = BinlogHealthOptions {
        position: start,
        replica: false,
    };
    let backlog_bytes = || async {
        binlog_health(&f.connection, &health)
            .await
            .unwrap()
            .backlog_bytes
            .unwrap()
    };
    let short_bytes = backlog_bytes().await;
    let measure = || async {
        let mut durations = [Duration::ZERO; 3];
        for duration in &mut durations {
            let started = Instant::now();
            let (batches, _) = f.read_all(options.clone()).await;
            *duration = started.elapsed();
            assert_eq!(all(&batches, &["id", "label"]), ["id=1 label=old"]);
            assert!(
                batches
                    .iter()
                    .all(|batch| batch.batch().column_by_name("title").is_none())
            );
        }
        durations.sort_unstable();
        durations[1]
    };
    let short = measure().await;
    for offset in [0, BATCH] {
        f.execute(&insert_series(
            "backlog",
            BATCH,
            &format!("i + {offset}, REPEAT('x', {BODY})"),
        ))
        .await;
    }
    let long_bytes = backlog_bytes().await;
    assert!(
        long_bytes > short_bytes,
        "the catalog backlog must grow: {short_bytes} -> {long_bytes} bytes"
    );
    let long = measure().await;
    println!(
        "mysql DDL history fixture (end-to-end median of 3 reads, fixed delivery window): \
         catalog backlog {short_bytes} bytes, {:.2} ms; {long_bytes} bytes, {:.2} ms",
        short.as_secs_f64() * 1000.0,
        long.as_secs_f64() * 1000.0,
    );
}
