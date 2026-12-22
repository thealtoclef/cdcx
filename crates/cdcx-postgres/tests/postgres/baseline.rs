//! the baseline a primary takes while a commit waits for a synchronous standby

use std::time::Duration;

use cdcx_core::{MAX_BATCH_BYTES, SnapshotPlanOptions, TableRef};
use cdcx_postgres::{Error, PlanOptions, PostgresSnapshot, SnapshotOptions, current_position, plan_snapshot};
use tokio::time::timeout;
use tokio_postgres::NoTls;

use crate::fixture::{Fixture, Standby};

/// the name the primary waits for
const STANDBY: &str = "standby1";
const DEADLINE: Duration = Duration::from_secs(10);

#[tokio::test]
async fn snapshots_require_a_standby_when_the_primary_waits_for_synchronous_replication() {
    let f = Fixture::new("baseline", &["CREATE TABLE items (id int PRIMARY KEY, label text)"]).await;
    f.publish(&["items"]).await;
    let chunk = plan_snapshot(
        &f.connection,
        &PlanOptions {
            plan: SnapshotPlanOptions {
                table: TableRef::new("public", "items"),
                chunk_rows: 10,
            },
            position: f.position().await,
            position_wait: Duration::ZERO,
            timeouts: Default::default(),
        },
    )
    .await
    .unwrap()
    .remove(0);
    let standby = f.start_standby().await;
    name_the_standby(&standby).await;
    f.execute(&format!("ALTER SYSTEM SET synchronous_standby_names = '{STANDBY}'"))
        .await;
    f.execute("SELECT pg_reload_conf()").await;
    wait_for_the_sync_standby(&f).await;

    // the standby stops applying, so a commit that waits for it to apply waits here
    standby.execute("SELECT pg_wal_replay_pause()").await;
    wait_for_the_paused_replay(&standby).await;
    let (client, task) = tokio_postgres::connect(&f.connection, NoTls).await.unwrap();
    tokio::spawn(task);
    let blocked = tokio::spawn(async move {
        client
            .batch_execute("SET synchronous_commit = 'remote_apply'; INSERT INTO items VALUES (1, 'one')")
            .await
    });
    wait_for_a_waiting_commit(&f).await;

    // the CDC boundary includes the flushed commit even while primary snapshots cannot see it
    let position = timeout(DEADLINE, current_position(&f.connection))
        .await
        .expect("Reading the flushed position must not wait for standby replay")
        .unwrap();
    let visible: i64 = f
        .client
        .query_one("SELECT count(*) FROM items", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(visible, 0, "the waiting commit is not visible yet");

    let plan = PlanOptions {
        plan: SnapshotPlanOptions {
            table: TableRef::new("public", "items"),
            chunk_rows: 10,
        },
        position,
        position_wait: Duration::ZERO,
        timeouts: Default::default(),
    };
    assert!(matches!(
        plan_snapshot(&f.connection, &plan).await,
        Err(Error::SnapshotRequiresStandby)
    ));
    assert!(matches!(
        PostgresSnapshot::start(
            &f.connection,
            SnapshotOptions {
                chunk,
                position,
                position_wait: Duration::ZERO,
                batch_rows: 10,
                batch_bytes: MAX_BATCH_BYTES,
                timeouts: Default::default(),
            },
        )
        .await,
        Err(Error::SnapshotRequiresStandby)
    ));

    standby.execute("SELECT pg_wal_replay_resume()").await;
    timeout(DEADLINE, blocked)
        .await
        .expect("The synchronous commit must finish after replay resumes")
        .unwrap()
        .unwrap();
    standby.wait_for(position).await;
    let baseline = standby.snapshot("items", position).await;
    assert_eq!(crate::fixture::all(&baseline, &["id"]), ["id=1"]);

    timeout(DEADLINE, f.execute("INSERT INTO items VALUES (2, 'two')"))
        .await
        .expect("The synchronous standby must acknowledge the next commit");
    let stop = timeout(DEADLINE, current_position(&f.connection))
        .await
        .expect("Reading the flushed position must not wait for standby replay")
        .unwrap();
    let (changes, _) = f.read_all(f.options(&["items"], position, stop)).await;
    assert_eq!(crate::fixture::all(&changes, &["id"]), ["id=2"]);
}

#[tokio::test]
async fn delivers_a_transaction_that_was_open_at_the_checkpoint() {
    let f = Fixture::new(
        "open_txn",
        &[
            "CREATE TABLE items (id int PRIMARY KEY, label text)",
            "CREATE TABLE unrelated (id int PRIMARY KEY)",
        ],
    )
    .await;
    f.publish(&["items"]).await;

    // a transaction that writes its row and stays open
    let (client, task) = tokio_postgres::connect(&f.connection, NoTls).await.unwrap();
    tokio::spawn(task);
    client
        .batch_execute("BEGIN; INSERT INTO items VALUES (1, 'one')")
        .await
        .unwrap();

    // committing on another connection flushes the open transaction's row WAL before the checkpoint
    f.execute("SET synchronous_commit = local; INSERT INTO unrelated VALUES (1)")
        .await;
    let start = f.position().await;

    // the transaction commits after the position was taken
    client.batch_execute("COMMIT").await.unwrap();
    let stop = current_position(&f.connection).await.unwrap();

    let (batches, _) = crate::fixture::read_all_from(&f.connection, f.options(&["items"], start, stop)).await;
    let rows: usize = batches.iter().map(|batch| batch.batch().num_rows()).sum();
    assert_eq!(
        rows, 1,
        "a row written before the checkpoint must be delivered when its transaction commits after it"
    );
}

/// Names the standby, so the primary can wait for it as a synchronous standby.
async fn name_the_standby(standby: &Standby) {
    let conninfo: String = standby
        .client
        .query_one("SHOW primary_conninfo", &[])
        .await
        .unwrap()
        .get(0);
    let kept = conninfo
        .split_whitespace()
        .filter(|part| !part.starts_with("application_name="))
        .collect::<Vec<_>>()
        .join(" ");
    standby
        .execute(&format!(
            "ALTER SYSTEM SET primary_conninfo = '{kept} application_name={STANDBY}'"
        ))
        .await;
    standby.execute("SELECT pg_reload_conf()").await;
}

/// Waits until the primary holds the standby as its synchronous standby.
async fn wait_for_the_sync_standby(f: &Fixture) {
    for _ in 0..200 {
        let state = f
            .client
            .query_opt(
                "SELECT sync_state FROM pg_stat_replication WHERE application_name = $1",
                &[&STANDBY],
            )
            .await
            .unwrap()
            .map(|row| row.get::<_, String>(0))
            .unwrap_or_default();
        if state == "sync" {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the standby did not become the synchronous standby");
}

/// Waits until the standby's replayer has actually paused.
async fn wait_for_the_paused_replay(standby: &Standby) {
    for _ in 0..200 {
        let state: String = standby
            .client
            .query_one("SELECT pg_get_wal_replay_pause_state()", &[])
            .await
            .unwrap()
            .get(0);
        if state == "paused" {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the standby did not pause its replay");
}

/// Waits until a backend waits for the synchronous standby.
async fn wait_for_a_waiting_commit(f: &Fixture) {
    for _ in 0..200 {
        let waiting: i64 = f
            .client
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep'",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        if waiting > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let replication = f
        .client
        .query(
            "SELECT application_name, sync_state, sent_lsn::text, flush_lsn::text, replay_lsn::text \
             FROM pg_stat_replication",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|row| {
            format!(
                "{} {} sent={} flush={} replay={}",
                row.get::<_, String>(0),
                row.get::<_, String>(1),
                row.get::<_, String>(2),
                row.get::<_, String>(3),
                row.get::<_, String>(4),
            )
        })
        .collect::<Vec<_>>()
        .join("; ");
    let activity = f
        .client
        .query(
            "SELECT state, coalesce(wait_event_type, '-'), coalesce(wait_event, '-'), left(query, 40) \
             FROM pg_stat_activity WHERE backend_type = 'client backend'",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|row| {
            format!(
                "{} {}/{} {}",
                row.get::<_, String>(0),
                row.get::<_, String>(1),
                row.get::<_, String>(2),
                row.get::<_, String>(3),
            )
        })
        .collect::<Vec<_>>()
        .join("; ");
    panic!("no commit waited for the synchronous standby: replication: {replication}; activity: {activity}");
}
