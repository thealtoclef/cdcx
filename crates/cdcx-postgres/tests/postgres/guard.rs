use cdcx_core::BatchStream;
use cdcx_postgres::{Lsn, PostgresReader, SlotHealthOptions, slot_health};

use crate::fixture::{Fixture, rows};

#[tokio::test]
async fn reads_a_table_renamed_after_the_read_started_under_its_requested_name() {
    let f = Fixture::new("renamed", &["CREATE TABLE renamed (id int PRIMARY KEY)"]).await;
    f.publish(&["renamed"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO renamed VALUES (1), (2)").await;
    let stop = f.position().await;
    let mut reader = PostgresReader::start(&f.connection, f.options(&["renamed"], start, stop))
        .await
        .unwrap();
    f.execute("ALTER TABLE renamed RENAME TO renamed_later").await;

    let mut batches = Vec::new();
    while let Some(batch) = reader.next_batch().await.unwrap() {
        batches.push(batch);
    }

    assert!(batches.iter().all(|b| b.table().name == "renamed"));
    let ids: Vec<String> = batches.iter().flat_map(|b| rows(b.batch(), &["id"])).collect();
    assert_eq!(ids, ["id=1", "id=2"]);
}

#[tokio::test]
async fn reads_the_changes_a_table_had_under_its_old_name_after_a_rename_between_reads() {
    let f = Fixture::new("before_rename", &["CREATE TABLE before_rename (id int PRIMARY KEY)"]).await;
    f.publish(&["before_rename"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO before_rename VALUES (1)").await;
    f.execute("ALTER TABLE before_rename RENAME TO after_rename").await;
    f.execute("INSERT INTO after_rename VALUES (2)").await;
    let stop = f.position().await;

    let old_name = f.read_err(f.options(&["before_rename"], start, stop)).await;
    let (batches, _) = f.read_all(f.options(&["after_rename"], start, stop)).await;

    assert!(old_name.contains("public.before_rename"), "{old_name}");
    assert!(batches.iter().all(|b| b.table().name == "after_rename"));
    let ids: Vec<String> = batches.iter().flat_map(|b| rows(b.batch(), &["id"])).collect();
    assert_eq!(ids, ["id=1", "id=2"]);
}

#[tokio::test]
async fn fails_on_changes_of_a_dropped_table_recreated_under_the_requested_name() {
    let f = Fixture::new("recreated", &["CREATE TABLE recreated (id int PRIMARY KEY)"]).await;
    f.publish(&["recreated"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO recreated VALUES (1)").await;
    f.execute("DROP TABLE recreated; CREATE TABLE recreated (id int PRIMARY KEY)")
        .await;
    f.execute("ALTER PUBLICATION pub_recreated ADD TABLE recreated").await;
    f.execute("INSERT INTO recreated VALUES (2)").await;
    let stop = f.position().await;

    let err = f.read_err(f.options(&["recreated"], start, stop)).await;

    assert!(err.contains("public.recreated") && err.contains("recreated"), "{err}");
    assert!(err.contains("snapshot"), "{err}");
}

#[tokio::test]
async fn stays_failed_after_an_error_instead_of_ending_cleanly() {
    let f = Fixture::new(
        "broken",
        &[
            "CREATE TABLE broken (id int PRIMARY KEY)",
            "CREATE TABLE intact (id int PRIMARY KEY)",
        ],
    )
    .await;
    f.publish(&["broken", "intact"]).await;
    let start = f.position().await;
    f.execute("BEGIN; INSERT INTO broken VALUES (1); INSERT INTO intact VALUES (1); COMMIT")
        .await;
    // the dropped table's rows cannot be told from the new one's
    f.execute("DROP TABLE broken; CREATE TABLE broken (id int PRIMARY KEY)")
        .await;
    f.execute("ALTER PUBLICATION pub_broken ADD TABLE broken").await;
    f.execute("INSERT INTO broken VALUES (2)").await;
    let stop = f.position().await;
    let mut reader = PostgresReader::start(&f.connection, f.options(&["broken", "intact"], start, stop))
        .await
        .unwrap();

    let first = reader.next_batch().await;
    let second = reader.next_batch().await;

    assert!(first.is_err(), "{first:?}");
    let err = second.unwrap_err().to_string();
    assert!(err.contains("failed"), "{err}");
}

#[tokio::test]
async fn skips_changes_and_truncates_of_tables_not_requested() {
    let f = Fixture::new(
        "wanted",
        &[
            "CREATE TABLE wanted (id int PRIMARY KEY)",
            "CREATE TABLE unwanted (id int PRIMARY KEY)",
        ],
    )
    .await;
    f.publish(&["wanted", "unwanted"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO unwanted VALUES (1); INSERT INTO wanted VALUES (1)")
        .await;
    f.execute("UPDATE unwanted SET id = 2; UPDATE wanted SET id = 3").await;
    f.execute("TRUNCATE wanted, unwanted").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["wanted"], start, stop)).await;

    assert!(batches.iter().all(|b| b.table().name == "wanted"));
    let all: Vec<String> = batches
        .iter()
        .flat_map(|b| rows(b.batch(), &["id", "_cdc_op"]))
        .collect();
    assert_eq!(
        all,
        [
            "id=1 _cdc_op=insert",
            "id=1 _cdc_op=delete",
            "id=3 _cdc_op=update",
            "id=NULL _cdc_op=truncate"
        ]
    );
}

#[tokio::test]
async fn rejects_a_start_after_the_stop() {
    let f = Fixture::new("reversed", &["CREATE TABLE reversed (id int PRIMARY KEY)"]).await;
    f.publish(&["reversed"]).await;
    let stop = f.position().await;
    let start = Lsn::from(stop.as_u64() + 1);

    let err = f.read_err(f.options(&["reversed"], start, stop)).await;

    assert!(err.contains("after"), "{err}");
}

#[tokio::test]
async fn rejects_a_stored_position_after_the_start() {
    let f = Fixture::new("stored_ahead", &["CREATE TABLE stored_ahead (id int PRIMARY KEY)"]).await;
    f.publish(&["stored_ahead"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO stored_ahead VALUES (1)").await;
    let stop = f.position().await;
    let mut options = f.options(&["stored_ahead"], start, stop);
    options.stored = Some(stop);

    let err = f.read_err(options).await;

    assert!(
        err.contains("Stored position") && err.contains(&start.to_string()),
        "{err}"
    );
    assert!(f.confirmed_flush().await <= start);
}

#[tokio::test]
async fn fails_on_a_missing_slot() {
    let f = Fixture::new("no_slot", &["CREATE TABLE no_slot (id int PRIMARY KEY)"]).await;
    f.execute("CREATE PUBLICATION pub_no_slot FOR TABLE no_slot").await;
    let position = f.position().await;

    let err = f.read_err(f.options(&["no_slot"], position, position)).await;

    assert!(err.contains("slot_no_slot") && err.contains("does not exist"), "{err}");
}

#[tokio::test]
async fn fails_on_a_start_past_the_end_of_the_wal() {
    let f = Fixture::new("ahead", &["CREATE TABLE ahead (id int PRIMARY KEY)"]).await;
    f.publish(&["ahead"]).await;
    let start = Lsn::from(f.position().await.as_u64() + (1 << 30));

    let err = f.read_err(f.options(&["ahead"], start, start)).await;

    assert!(err.contains(&start.to_string()) && err.contains("failover"), "{err}");
}

#[tokio::test]
async fn fails_on_a_stop_past_the_end_of_the_wal() {
    // on an idle source the stream would never reach it, and the read would never end
    let f = Fixture::new("stop_ahead", &["CREATE TABLE stop_ahead (id int PRIMARY KEY)"]).await;
    f.publish(&["stop_ahead"]).await;
    let start = f.position().await;
    let stop = Lsn::from(start.as_u64() + (1 << 30));

    let err = f.read_err(f.options(&["stop_ahead"], start, stop)).await;

    assert!(
        err.contains(&stop.to_string()) && err.contains("Stop position"),
        "{err}"
    );
}

#[tokio::test]
async fn probes_live_and_missing_slots_without_confirming_wal() {
    let f = Fixture::new("slot_health", &["CREATE TABLE slot_health (id int PRIMARY KEY)"]).await;
    f.publish(&["slot_health"]).await;
    let options = SlotHealthOptions { slot: f.slot() };
    let confirmed = f.confirmed_flush().await;
    f.execute("INSERT INTO slot_health VALUES (1)").await;
    let stop = f.position().await;
    assert!(stop > confirmed);

    let health = slot_health(&f.connection, &options).await.unwrap().unwrap();
    assert!(!health.active);
    assert_eq!(health.plugin.as_deref(), Some("pgoutput"));
    assert_eq!(health.confirmed_flush_lsn, Some(confirmed));
    assert!(health.restart_lsn.is_some_and(|restart| restart <= confirmed));
    assert!(health.retained_wal_bytes.is_some_and(|bytes| bytes > 0));
    assert_eq!(health.invalidation_reason, None);

    let reader = PostgresReader::start(&f.connection, f.options(&["slot_health"], confirmed, stop))
        .await
        .unwrap();
    let active = slot_health(&f.connection, &options).await.unwrap().unwrap();
    assert!(active.active);
    assert_eq!(active.confirmed_flush_lsn, Some(confirmed));
    assert_eq!(f.confirmed_flush().await, confirmed);
    drop(reader);

    let missing = SlotHealthOptions {
        slot: "missing_slot".to_owned(),
    };
    assert!(slot_health(&f.connection, &missing).await.unwrap().is_none());
}

#[tokio::test]
async fn fails_on_an_invalidated_slot() {
    let f = Fixture::new("lost", &["CREATE TABLE lost (id int PRIMARY KEY)"]).await;
    f.publish(&["lost"]).await;
    let start = f.position().await;
    f.execute("ALTER SYSTEM SET max_slot_wal_keep_size = '1MB'").await;
    f.execute("SELECT pg_reload_conf()").await;
    for _ in 0..3 {
        f.execute(
            "INSERT INTO lost SELECT g FROM generate_series(1, 20000) g ON CONFLICT DO NOTHING; DELETE FROM lost",
        )
        .await;
        f.execute("SELECT pg_switch_wal()").await;
        f.execute("CHECKPOINT").await;
    }
    let stop = f.position().await;

    let err = f.read_err(f.options(&["lost"], start, stop)).await;

    assert!(err.contains("slot_lost") && err.contains("invalidated"), "{err}");
    let options = SlotHealthOptions { slot: f.slot() };
    let health = slot_health(&f.connection, &options).await.unwrap().unwrap();
    assert!(!health.active);
    assert_eq!(health.wal_status.as_deref(), Some("lost"));
    assert_eq!(health.safe_wal_size, None);
    // Postgres names the cause from 17 on; before, only that the slot is lost
    if f.server_version().await >= 170_000 {
        assert!(err.contains("wal_removed"), "{err}");
        assert_eq!(health.invalidation_reason.as_deref(), Some("wal_removed"));
    }
}
