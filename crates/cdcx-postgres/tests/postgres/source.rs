use cdcx_core::TableRef;
use cdcx_postgres::{DropSlotOptions, PrepareOptions, drop_slot, prepare};

use crate::fixture::{Fixture, all, rows};

fn prepare_options(f: &Fixture, tables: &[&str]) -> PrepareOptions {
    PrepareOptions {
        slot: f.slot(),
        publication: f.publication(),
        tables: tables.iter().map(|t| TableRef::new("public", *t)).collect(),
    }
}

#[tokio::test]
async fn creates_a_missing_slot_and_reads_from_its_start() {
    let f = Fixture::new(
        "fresh",
        &[
            "CREATE TABLE fresh (id int PRIMARY KEY)",
            "CREATE PUBLICATION pub_fresh FOR TABLE fresh",
        ],
    )
    .await;

    let start = prepare(&f.connection, &prepare_options(&f, &["fresh"])).await.unwrap();
    f.execute("INSERT INTO fresh VALUES (1)").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["fresh"], start, stop)).await;
    assert_eq!(rows(batches[0].batch(), &["id"]), ["id=1"]);
}

#[tokio::test]
async fn fails_on_a_missing_publication_without_creating_anything() {
    let f = Fixture::new("unpublished", &["CREATE TABLE unpublished (id int PRIMARY KEY)"]).await;

    let err = prepare(&f.connection, &prepare_options(&f, &["unpublished"]))
        .await
        .unwrap_err()
        .to_string();

    assert!(
        err.contains("pub_unpublished") && err.contains("does not exist"),
        "{err}"
    );
    let created: i64 = f
        .client
        .query_one(
            "SELECT (SELECT count(*) FROM pg_publication) + (SELECT count(*) FROM pg_replication_slots)",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(created, 0);
}

#[tokio::test]
async fn uses_an_existing_publication_and_slot_as_they_are() {
    let f = Fixture::new("existing", &["CREATE TABLE existing (id int PRIMARY KEY)"]).await;
    f.publish(&["existing"]).await;
    let confirmed: String = f
        .client
        .query_one(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = 'slot_existing'",
            &[],
        )
        .await
        .unwrap()
        .get(0);

    let start = prepare(&f.connection, &prepare_options(&f, &["existing"]))
        .await
        .unwrap();

    assert_eq!(start.to_string(), confirmed);
    let via_root: bool = f
        .client
        .query_one(
            "SELECT pubviaroot FROM pg_publication WHERE pubname = 'pub_existing'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(!via_root);
}

#[tokio::test]
async fn fails_when_an_existing_publication_lacks_a_table() {
    let f = Fixture::new(
        "lacking",
        &[
            "CREATE TABLE lacking (id int PRIMARY KEY)",
            "CREATE TABLE other (id int PRIMARY KEY)",
        ],
    )
    .await;
    f.execute("CREATE PUBLICATION pub_lacking FOR TABLE other").await;

    let err = prepare(&f.connection, &prepare_options(&f, &["lacking"]))
        .await
        .unwrap_err()
        .to_string();

    assert!(err.contains("public.lacking") && err.contains("pub_lacking"), "{err}");
}

#[tokio::test]
async fn fails_on_an_existing_slot_of_another_plugin() {
    let f = Fixture::new(
        "plugin",
        &[
            "CREATE TABLE plugin (id int PRIMARY KEY)",
            "CREATE PUBLICATION pub_plugin FOR TABLE plugin",
        ],
    )
    .await;
    f.execute("SELECT pg_create_logical_replication_slot('slot_plugin', 'test_decoding')")
        .await;

    let err = prepare(&f.connection, &prepare_options(&f, &["plugin"]))
        .await
        .unwrap_err()
        .to_string();

    assert!(err.contains("slot_plugin") && err.contains("test_decoding"), "{err}");
}

#[tokio::test]
async fn drops_a_slot_and_fails_on_a_missing_one() {
    let f = Fixture::new("dropped", &["CREATE TABLE dropped (id int PRIMARY KEY)"]).await;
    f.publish(&["dropped"]).await;
    let options = DropSlotOptions { slot: f.slot() };

    drop_slot(&f.connection, &options).await.unwrap();

    let remaining: i64 = f
        .client
        .query_one("SELECT count(*) FROM pg_replication_slots", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(remaining, 0);
    let err = drop_slot(&f.connection, &options).await.unwrap_err().to_string();
    assert!(err.contains("slot_dropped"), "{err}");
}

#[tokio::test]
async fn fails_on_an_existing_physical_slot() {
    let f = Fixture::new(
        "physical",
        &[
            "CREATE TABLE physical (id int PRIMARY KEY)",
            "CREATE PUBLICATION pub_physical FOR TABLE physical",
        ],
    )
    .await;
    f.execute("SELECT pg_create_physical_replication_slot('slot_physical')")
        .await;

    let err = prepare(&f.connection, &prepare_options(&f, &["physical"]))
        .await
        .unwrap_err()
        .to_string();

    assert!(err.contains("slot_physical") && err.contains("physical"), "{err}");
}

#[tokio::test]
async fn fails_on_a_publication_that_lists_columns() {
    let f = Fixture::new(
        "column_list",
        &[
            "CREATE TABLE column_list (id int PRIMARY KEY, secret text)",
            "CREATE PUBLICATION pub_column_list FOR TABLE column_list (id)",
        ],
    )
    .await;

    let err = prepare(&f.connection, &prepare_options(&f, &["column_list"]))
        .await
        .unwrap_err()
        .to_string();

    assert!(
        err.contains("public.column_list") && err.contains("lists columns"),
        "{err}"
    );
}

#[tokio::test]
async fn fails_on_a_publication_with_a_row_filter() {
    let f = Fixture::new(
        "row_filter",
        &[
            "CREATE TABLE row_filter (id int PRIMARY KEY)",
            "CREATE PUBLICATION pub_row_filter FOR TABLE row_filter WHERE (id > 10)",
        ],
    )
    .await;

    let err = prepare(&f.connection, &prepare_options(&f, &["row_filter"]))
        .await
        .unwrap_err()
        .to_string();

    assert!(
        err.contains("public.row_filter") && err.contains("filters rows"),
        "{err}"
    );
}

#[tokio::test]
async fn fails_on_a_publication_that_skips_operations() {
    let f = Fixture::new(
        "skipping",
        &[
            "CREATE TABLE skipping (id int PRIMARY KEY)",
            "CREATE PUBLICATION pub_skipping FOR TABLE skipping WITH (publish = 'insert, update')",
        ],
    )
    .await;

    let err = prepare(&f.connection, &prepare_options(&f, &["skipping"]))
        .await
        .unwrap_err()
        .to_string();

    assert!(
        err.contains("pub_skipping") && err.contains("delete, truncate"),
        "{err}"
    );
}

#[tokio::test]
async fn reads_a_publication_that_publishes_generated_columns_without_them_as_a_snapshot_does() {
    let f = Fixture::new(
        "generated",
        &["CREATE TABLE generated (id int PRIMARY KEY, twice int GENERATED ALWAYS AS (id * 2) STORED, label text)"],
    )
    .await;
    // publications publish generated columns from Postgres 18 on
    if f.server_version().await < 180_000 {
        return;
    }
    f.execute("CREATE PUBLICATION pub_generated FOR TABLE generated WITH (publish_generated_columns = stored)")
        .await;
    prepare(&f.connection, &prepare_options(&f, &["generated"]))
        .await
        .unwrap();
    let start = f.position().await;
    f.execute("INSERT INTO generated (id, label) VALUES (1, 'a')").await;
    f.execute("UPDATE generated SET id = 2, label = 'b'").await;
    f.execute("DELETE FROM generated").await;
    f.execute("INSERT INTO generated (id, label) VALUES (3, 'c')").await;
    f.execute("TRUNCATE generated").await;
    f.execute("INSERT INTO generated (id, label) VALUES (4, 'd')").await;
    let stop = f.position().await;

    let (changes, _) = f.read_all(f.options(&["generated"], start, stop)).await;
    let snapshot = f.snapshot("generated", 10).await;

    assert_eq!(
        all(&changes, &["id", "label", "_cdc_op"]),
        [
            "id=1 label=a _cdc_op=insert",
            "id=1 label=NULL _cdc_op=delete",
            "id=2 label=b _cdc_op=update",
            "id=2 label=NULL _cdc_op=delete",
            "id=3 label=c _cdc_op=insert",
            "id=NULL label=NULL _cdc_op=truncate",
            "id=4 label=d _cdc_op=insert",
        ]
    );
    for batch in &changes {
        assert_eq!(
            batch.batch().schema().fields()[..2],
            snapshot[0].batch().schema().fields()[..2]
        );
        assert!(batch.batch().column_by_name("twice").is_none());
    }
}
