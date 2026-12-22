//! snapshots read from a hot standby of the server changes are read from
use std::time::{Duration, Instant};

use cdcx_core::{BatchStream, MAX_BATCH_BYTES, SnapshotPlanOptions, TableRef};
use cdcx_postgres::{Lsn, PlanOptions, PostgresSnapshot, SnapshotOptions, plan_snapshot};

use crate::fixture::{Fixture, Standby, all, rows};

#[tokio::test]
async fn reads_a_snapshot_on_a_standby_whatever_its_default_isolation() {
    let f = Fixture::new(
        "isolation",
        &[
            "CREATE TABLE isolation (id int PRIMARY KEY, label text)",
            "INSERT INTO isolation VALUES (1, 'a'), (2, 'b')",
            // a hot standby runs no serializable transaction
            "ALTER DATABASE postgres SET default_transaction_isolation = 'serializable'",
        ],
    )
    .await;
    let standby = f.start_standby().await;
    let position = f.position().await;
    standby.wait_for(position).await;

    let batches = standby.snapshot("isolation", position).await;

    let all: Vec<String> = batches.iter().flat_map(|b| rows(b.batch(), &["id", "label"])).collect();
    assert_eq!(all, ["id=1 label=a", "id=2 label=b"]);
}

/// Plans a table's snapshot on `connection`, waiting up to `wait` for the server to reach `position`.
async fn plan(
    connection: &str,
    table: &str,
    position: Lsn,
    wait: Duration,
) -> cdcx_postgres::Result<Vec<cdcx_core::SnapshotChunk>> {
    let options = PlanOptions {
        plan: SnapshotPlanOptions {
            table: TableRef::new("public", table),
            chunk_rows: 1000,
        },
        position,
        position_wait: wait,
        timeouts: Default::default(),
    };
    plan_snapshot(connection, &options).await
}

/// Resumes the standby's replay after a moment, as a standby catching up with its primary does.
fn resume_soon(standby: &Standby) {
    let connection = standby.connection.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let (client, task) = tokio_postgres::connect(&connection, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(task);
        client.batch_execute("SELECT pg_wal_replay_resume()").await.unwrap();
    });
}

#[tokio::test]
async fn plans_and_reads_a_snapshot_on_a_standby_only_once_it_replays_up_to_the_position_changes_start_from() {
    let f = Fixture::new(
        "replica",
        &[
            "CREATE TABLE replica (id int, region text, label text, PRIMARY KEY (id, region)) PARTITION BY LIST (region)",
            "CREATE TABLE replica_eu PARTITION OF replica FOR VALUES IN ('eu')",
            "INSERT INTO replica VALUES (1, 'eu', 'a')",
            "CREATE PUBLICATION pub_replica FOR TABLE replica WITH (publish_via_partition_root = true)",
        ],
    )
    .await;
    let standby = f.start_standby().await;
    standby.wait_for(f.position().await).await;
    standby.execute("SELECT pg_wal_replay_pause()").await;
    // written while the standby replays nothing: a partition a plan from before would leave out, with its rows
    f.execute("CREATE TABLE replica_us PARTITION OF replica FOR VALUES IN ('us')")
        .await;
    f.execute("INSERT INTO replica VALUES (2, 'us', 'b')").await;
    f.execute("SELECT pg_create_logical_replication_slot('slot_replica', 'pgoutput')")
        .await;
    let position = f.position().await;

    let behind = plan(&standby.connection, "replica", position, Duration::ZERO)
        .await
        .unwrap_err()
        .to_string();
    assert!(behind.contains(&position.to_string()), "{behind}");

    resume_soon(&standby);
    let chunks = plan(&standby.connection, "replica", position, Duration::from_secs(30))
        .await
        .unwrap();
    let mut snapshot = Vec::new();
    for chunk in chunks {
        snapshot.extend(standby.read_chunk(chunk, position).await);
    }
    f.execute("INSERT INTO replica VALUES (3, 'us', 'c')").await;
    let stop = f.position().await;
    let (changes, _) = f.read_all(f.options(&["replica"], position, stop)).await;

    assert_eq!(all(&snapshot, &["id", "label"]), ["id=1 label=a", "id=2 label=b"]);
    assert_eq!(
        all(&changes, &["id", "label", "_cdc_op"]),
        ["id=3 label=c _cdc_op=insert"]
    );
}

#[tokio::test]
async fn fails_a_chunk_read_on_a_server_short_of_the_position() {
    let f = Fixture::new(
        "short",
        &[
            "CREATE TABLE short (id int PRIMARY KEY)",
            "INSERT INTO short VALUES (1)",
        ],
    )
    .await;
    let standby = f.start_standby().await;
    let planned = f.position().await;
    standby.wait_for(planned).await;
    let [chunk] = <[_; 1]>::try_from(
        plan(&standby.connection, "short", planned, Duration::ZERO)
            .await
            .unwrap(),
    )
    .unwrap();
    standby.execute("SELECT pg_wal_replay_pause()").await;
    f.execute("INSERT INTO short VALUES (2)").await;
    let position = f.position().await;
    let options = |chunk, position_wait| SnapshotOptions {
        chunk,
        position,
        position_wait,
        timeouts: cdcx_core::SnapshotTimeouts {
            lock: None,
            statement: Some(Duration::from_millis(200)),
        },
        batch_rows: 1000,
        batch_bytes: MAX_BATCH_BYTES,
    };

    let behind = PostgresSnapshot::start(&standby.connection, options(chunk.clone(), Duration::from_millis(300)))
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(behind.contains(&position.to_string()), "{behind}");
    // a position the primary itself has not written is another server's
    let ahead = Lsn::from(position.as_u64() + (1 << 40));
    let started = Instant::now();
    let elsewhere = plan(&f.connection, "short", ahead, Duration::from_secs(30))
        .await
        .unwrap_err()
        .to_string();
    assert!(elsewhere.contains(&ahead.to_string()), "{elsewhere}");
    // a primary never writes another server's position by waiting
    assert!(started.elapsed() < Duration::from_secs(5), "{elsewhere}");

    resume_soon(&standby);
    let mut snapshot = PostgresSnapshot::start(&standby.connection, options(chunk, Duration::from_secs(30)))
        .await
        .unwrap();
    let mut ids = Vec::new();
    while let Some(batch) = snapshot.next_batch().await.unwrap() {
        ids.extend(rows(batch.batch(), &["id"]));
    }
    assert_eq!(ids, ["id=1", "id=2"]);
}

#[tokio::test]
async fn reads_on_a_standby_a_commit_its_primary_still_waits_on_a_synchronous_standby_for() {
    let f = Fixture::new(
        "sync",
        &[
            "CREATE TABLE sync (id int PRIMARY KEY)",
            "INSERT INTO sync VALUES (1)",
            // the fixture's own commits do not wait for the synchronous standby that never comes
            "SET synchronous_commit = local",
            "ALTER SYSTEM SET synchronous_standby_names = 'absent'",
            "SELECT pg_reload_conf()",
        ],
    )
    .await;
    let standby = f.start_standby().await;
    // a commit waiting for its synchronous standby is flushed, yet still running to every snapshot on the primary
    let connection = f.connection.clone();
    tokio::spawn(async move {
        let (client, task) = tokio_postgres::connect(&connection, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(task);
        // fails once the test ends and its container goes
        let _ = client.batch_execute("INSERT INTO sync VALUES (2)").await;
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        while f
            .client
            .query("SELECT 1 FROM pg_stat_activity WHERE wait_event = 'SyncRep'", &[])
            .await
            .unwrap()
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("A commit should wait for the absent synchronous standby");
    let position = tokio::time::timeout(Duration::from_secs(10), f.position())
        .await
        .expect("Reading the flushed position must not wait for the absent standby");
    assert!(matches!(
        plan(&f.connection, "sync", position, Duration::ZERO).await,
        Err(cdcx_postgres::Error::SnapshotRequiresStandby)
    ));

    // a standby makes a commit visible as it replays it, even if the primary is still waiting
    let chunks = plan(&standby.connection, "sync", position, Duration::from_secs(30))
        .await
        .unwrap();
    let mut snapshot = Vec::new();
    for chunk in chunks {
        snapshot.extend(standby.read_chunk(chunk, position).await);
    }

    assert_eq!(all(&snapshot, &["id"]), ["id=1", "id=2"]);
}
