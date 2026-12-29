use cdcx_core::{BatchStream, ChunkSplit};
use cdcx_postgres::PostgresReader;

use crate::fixture::{Fixture, all, identity, rows};

#[tokio::test]
async fn reads_whole_old_rows_when_a_full_identity_update_changes_the_key_and_a_delete_removes_it() {
    let f = Fixture::new(
        "full_key",
        &[
            "CREATE TABLE full_key (id int PRIMARY KEY, label text, big text)",
            "ALTER TABLE full_key REPLICA IDENTITY FULL",
        ],
    )
    .await;
    f.publish(&["full_key"]).await;
    f.execute(
        "INSERT INTO full_key VALUES (1, 'a', (SELECT string_agg(md5(i::text), '') FROM generate_series(1, 4000) i))",
    )
    .await;
    let start = f.position().await;
    f.execute("UPDATE full_key SET id = 2 WHERE id = 1").await;
    f.execute("UPDATE full_key SET label = 'b' WHERE id = 2").await;
    f.execute("DELETE FROM full_key WHERE id = 2").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["full_key"], start, stop)).await;

    let all: Vec<String> = batches
        .iter()
        .flat_map(|b| rows(b.batch(), &["id", "label", "_cdc_op", "_cdc_unavailable"]))
        .collect();
    assert_eq!(
        all,
        [
            "id=1 label=a _cdc_op=delete _cdc_unavailable=[]",
            "id=2 label=a _cdc_op=update _cdc_unavailable=[]",
            "id=2 label=b _cdc_op=update _cdc_unavailable=[]",
            "id=2 label=b _cdc_op=delete _cdc_unavailable=[]",
        ]
    );
    assert!(batches.iter().all(|batch| identity(batch.batch()) == ["id"]));
    let bigs: Vec<String> = batches.iter().flat_map(|b| rows(b.batch(), &["big"])).collect();
    assert!(
        bigs.iter().all(|big| big.len() == "big=".len() + 128000),
        "{:?}",
        bigs.iter().map(String::len).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn lists_an_unchanged_toast_value_that_a_default_identity_key_change_does_not_carry() {
    let f = Fixture::new(
        "default_key",
        &["CREATE TABLE default_key (id int PRIMARY KEY, big text)"],
    )
    .await;
    f.publish(&["default_key"]).await;
    f.execute(
        "INSERT INTO default_key VALUES (1, (SELECT string_agg(md5(i::text), '') FROM generate_series(1, 4000) i))",
    )
    .await;
    let start = f.position().await;
    f.execute("UPDATE default_key SET id = 2 WHERE id = 1").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["default_key"], start, stop)).await;

    let all: Vec<String> = batches
        .iter()
        .flat_map(|b| rows(b.batch(), &["id", "_cdc_op", "_cdc_unavailable"]))
        .collect();
    assert_eq!(
        all,
        [
            "id=1 _cdc_op=delete _cdc_unavailable=[big]",
            "id=2 _cdc_op=update _cdc_unavailable=[big]",
        ]
    );
    assert!(batches.iter().all(|batch| identity(batch.batch()) == ["id"]));
}

#[tokio::test]
async fn reads_a_table_without_a_primary_key_by_its_replica_identity_index() {
    let f = Fixture::new(
        "by_identity",
        &[
            "CREATE TABLE by_identity (label text, code int NOT NULL, part int NOT NULL)",
            "CREATE UNIQUE INDEX by_identity_code ON by_identity (part, code)",
            "ALTER TABLE by_identity REPLICA IDENTITY USING INDEX by_identity_code",
            "INSERT INTO by_identity VALUES ('a', 1, 1), ('b', 2, 1)",
        ],
    )
    .await;
    f.publish(&["by_identity"]).await;
    let chunks = f.plan("by_identity", 1).await;
    let snapshot = f.snapshot("by_identity", 10).await;
    let start = f.position().await;
    f.execute("UPDATE by_identity SET code = 3 WHERE code = 1").await;
    f.execute("UPDATE by_identity SET label = 'c' WHERE code = 2").await;
    f.execute("DELETE FROM by_identity WHERE code = 2").await;
    let stop = f.position().await;

    let (changes, _) = f.read_all(f.options(&["by_identity"], start, stop)).await;

    assert_eq!(chunks.len(), 2, "{chunks:?}");
    assert!(chunks.iter().all(|chunk| chunk.key == ["part", "code"]), "{chunks:?}");
    assert!(snapshot.iter().all(|batch| identity(batch.batch()) == ["code", "part"]));
    assert!(changes.iter().all(|batch| identity(batch.batch()) == ["code", "part"]));
    // a changed identity arrives as the old key: the old row is gone
    let all: Vec<String> = changes
        .iter()
        .flat_map(|b| rows(b.batch(), &["code", "label", "_cdc_op", "_cdc_unavailable"]))
        .collect();
    assert_eq!(
        all,
        [
            "code=1 label=NULL _cdc_op=delete _cdc_unavailable=[label]",
            "code=3 label=a _cdc_op=update _cdc_unavailable=[]",
            "code=2 label=c _cdc_op=update _cdc_unavailable=[]",
            "code=2 label=NULL _cdc_op=delete _cdc_unavailable=[label]",
        ]
    );
}

#[tokio::test]
async fn leaves_the_included_columns_of_a_covering_primary_key_out_of_the_row_identity() {
    let f = Fixture::new(
        "covering",
        &[
            "CREATE TABLE covering (id int, label text, PRIMARY KEY (id) INCLUDE (label))",
            "INSERT INTO covering VALUES (1, 'a'), (2, 'b')",
        ],
    )
    .await;
    f.publish(&["covering"]).await;
    let chunks = f.plan("covering", 1).await;
    let snapshot = f.snapshot("covering", 10).await;
    let start = f.position().await;
    f.execute("UPDATE covering SET label = 'c' WHERE id = 1").await;
    let stop = f.position().await;

    let (changes, _) = f.read_all(f.options(&["covering"], start, stop)).await;

    assert!(chunks.iter().all(|chunk| chunk.key == ["id"]), "{chunks:?}");
    assert!(snapshot.iter().all(|batch| identity(batch.batch()) == ["id"]));
    assert!(changes.iter().all(|batch| identity(batch.batch()) == ["id"]));
}

#[tokio::test]
async fn reads_changes_written_while_a_table_had_no_primary_key_without_an_identity() {
    let f = Fixture::new("unkeyed", &["CREATE TABLE unkeyed (id int PRIMARY KEY, label text)"]).await;
    f.publish(&["unkeyed"]).await;
    let start = f.position().await;
    f.execute("ALTER TABLE unkeyed DROP CONSTRAINT unkeyed_pkey; INSERT INTO unkeyed VALUES (1, 'a')")
        .await;
    f.execute("ALTER TABLE unkeyed ADD PRIMARY KEY (id)").await;
    f.execute("INSERT INTO unkeyed VALUES (2, 'b')").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["unkeyed"], start, stop)).await;

    assert_eq!(
        batches.iter().map(|batch| identity(batch.batch())).collect::<Vec<_>>(),
        [Vec::<String>::new(), vec!["id".to_owned()]]
    );
    assert_eq!(all(&batches, &["id", "label"]), ["id=1 label=a", "id=2 label=b"]);
}

#[tokio::test]
async fn reads_a_table_without_a_primary_key_as_rows_without_an_identity() {
    // a full identity logs the old row an update or a delete removes; a default one, only inserts
    let f = Fixture::new(
        "keyless",
        &[
            "CREATE TABLE keyless (id int, label text)",
            "ALTER TABLE keyless REPLICA IDENTITY FULL",
            "CREATE TABLE keyless_default (id int)",
            "INSERT INTO keyless VALUES (0, 'old')",
        ],
    )
    .await;
    f.publish(&["keyless", "keyless_default"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO keyless VALUES (1, 'a'), (1, 'a')").await;
    f.execute("UPDATE keyless SET label = 'b' WHERE id = 0").await;
    f.execute("DELETE FROM keyless WHERE id = 1").await;
    f.execute("INSERT INTO keyless_default VALUES (7)").await;
    let stop = f.position().await;

    let (changes, _) = f
        .read_all(f.options(&["keyless", "keyless_default"], start, stop))
        .await;
    let snapshot = f.snapshot("keyless", 10).await;

    assert!(changes.iter().all(|batch| identity(batch.batch()).is_empty()));
    // nothing matches an update to the row it changed, so it yields the old row's delete
    assert_eq!(
        all(&changes, &["id", "_cdc_op"]),
        [
            "id=1 _cdc_op=insert",
            "id=1 _cdc_op=insert",
            "id=0 _cdc_op=delete",
            "id=0 _cdc_op=update",
            "id=1 _cdc_op=delete",
            "id=1 _cdc_op=delete",
            "id=7 _cdc_op=insert",
        ]
    );
    assert_eq!(all(&snapshot, &["id", "label"]), ["id=0 label=b"]);
    assert!(snapshot.iter().all(|batch| identity(batch.batch()).is_empty()));
}

#[tokio::test]
async fn reads_a_table_whose_primary_key_holds_a_generated_column_without_an_identity() {
    // pgoutput leaves a generated column out of a row, a key's included, so the key it logs is only part of it
    let f = Fixture::new(
        "generated_key",
        &[
            "CREATE TABLE generated_key (part int, code int NOT NULL, label text, \
             twice int GENERATED ALWAYS AS (code * 2) STORED, PRIMARY KEY (part, twice))",
            "INSERT INTO generated_key (part, code, label) VALUES (1, 1, 'a'), (1, 2, 'b')",
        ],
    )
    .await;
    f.publish(&["generated_key"]).await;
    let chunks = f.plan("generated_key", 1).await;
    let snapshot = f.snapshot("generated_key", 10).await;
    // Postgres 18 refuses an update or a delete of such a table unless its publication publishes generated
    // columns; before 18 it logs the key without them
    let logs_partial_keys = f.server_version().await < 180_000;
    let start = f.position().await;
    f.execute("INSERT INTO generated_key (part, code, label) VALUES (2, 1, 'd')")
        .await;
    if logs_partial_keys {
        f.execute("UPDATE generated_key SET label = 'c' WHERE part = 1 AND code = 1")
            .await;
        f.execute("UPDATE generated_key SET code = 3 WHERE code = 2").await;
    }
    let stop = f.position().await;

    let (changes, _) = f.read_all(f.options(&["generated_key"], start, stop)).await;

    assert!(
        chunks
            .iter()
            .all(|chunk| chunk.key.is_empty() && matches!(chunk.split, ChunkSplit::Pages { .. })),
        "{chunks:?}"
    );
    assert_eq!(all(&snapshot, &["part", "code", "label"]).len(), 2);
    assert!(snapshot.iter().all(|batch| identity(batch.batch()).is_empty()));
    assert!(changes.iter().all(|batch| identity(batch.batch()).is_empty()));
    let mut expected = vec!["part=2 code=1 label=d _cdc_op=insert"];
    if logs_partial_keys {
        expected.extend([
            "part=1 code=1 label=c _cdc_op=update",
            "part=1 code=NULL label=NULL _cdc_op=delete",
            "part=1 code=3 label=b _cdc_op=update",
        ]);
    }
    assert_eq!(all(&changes, &["part", "code", "label", "_cdc_op"]), expected);
}

#[tokio::test]
async fn reads_a_full_identity_table_whose_primary_key_was_dropped_after_the_read_started_without_an_identity() {
    let f = Fixture::new(
        "key_dropped",
        &[
            "CREATE TABLE key_dropped (id int PRIMARY KEY, label text)",
            "ALTER TABLE key_dropped REPLICA IDENTITY FULL",
        ],
    )
    .await;
    f.publish(&["key_dropped"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO key_dropped VALUES (1, 'a')").await;
    let stop = f.position().await;
    let mut reader = PostgresReader::start(&f.connection, f.options(&["key_dropped"], start, stop))
        .await
        .unwrap();
    f.execute("ALTER TABLE key_dropped DROP CONSTRAINT key_dropped_pkey")
        .await;

    let batch = reader.next_batch().await.unwrap().unwrap();

    assert!(identity(batch.batch()).is_empty());
    assert_eq!(rows(batch.batch(), &["id"]), ["id=1"]);
}

#[tokio::test]
async fn reads_a_table_by_its_replica_identity_index_where_it_is_not_the_primary_key() {
    // the index is what an update or a delete logs of the old row, so it identifies the row in both reads
    let f = Fixture::new(
        "by_index",
        &[
            "CREATE TABLE by_index (id int PRIMARY KEY, code int NOT NULL)",
            "CREATE UNIQUE INDEX by_index_code ON by_index (code)",
            "ALTER TABLE by_index REPLICA IDENTITY USING INDEX by_index_code",
            "INSERT INTO by_index VALUES (1, 10)",
        ],
    )
    .await;
    f.publish(&["by_index"]).await;
    let chunks = f.plan("by_index", 1).await;
    let start = f.position().await;
    f.execute("UPDATE by_index SET code = 11").await;
    let stop = f.position().await;

    let (changes, _) = f.read_all(f.options(&["by_index"], start, stop)).await;

    assert!(chunks.iter().all(|chunk| chunk.key == ["code"]), "{chunks:?}");
    assert!(changes.iter().all(|batch| identity(batch.batch()) == ["code"]));
    assert_eq!(
        all(&changes, &["code", "_cdc_op"]),
        ["code=10 _cdc_op=delete", "code=11 _cdc_op=update"]
    );
}

#[tokio::test]
async fn reads_a_replica_identity_index_on_the_primary_key() {
    let f = Fixture::new(
        "by_key_index",
        &[
            "CREATE TABLE by_key_index (id int PRIMARY KEY, label text)",
            "ALTER TABLE by_key_index REPLICA IDENTITY USING INDEX by_key_index_pkey",
        ],
    )
    .await;
    f.publish(&["by_key_index"]).await;
    f.execute("INSERT INTO by_key_index VALUES (1, 'a')").await;
    let start = f.position().await;
    f.execute("UPDATE by_key_index SET id = 2").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["by_key_index"], start, stop)).await;

    let all: Vec<String> = batches
        .iter()
        .flat_map(|b| rows(b.batch(), &["id", "_cdc_op"]))
        .collect();
    assert_eq!(all, ["id=1 _cdc_op=delete", "id=2 _cdc_op=update"]);
    assert!(batches.iter().all(|batch| identity(batch.batch()) == ["id"]));
}

#[tokio::test]
async fn reads_changes_of_a_full_identity_table_before_its_key_column_was_renamed_without_an_identity() {
    let f = Fixture::new(
        "full_renamed",
        &[
            "CREATE TABLE full_renamed (id int PRIMARY KEY, label text)",
            "ALTER TABLE full_renamed REPLICA IDENTITY FULL",
            "INSERT INTO full_renamed VALUES (1, 'a')",
        ],
    )
    .await;
    f.publish(&["full_renamed"]).await;
    let start = f.position().await;
    f.execute("UPDATE full_renamed SET label = 'b' WHERE id = 1").await;
    f.execute("ALTER TABLE full_renamed RENAME COLUMN id TO order_id").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["full_renamed"], start, stop)).await;

    // the stream's rows name the key `id`, the catalog `order_id`: which columns identified the row then is unknown,
    // and a guessed key could miss a key change
    assert!(batches.iter().all(|batch| identity(batch.batch()).is_empty()));
    assert_eq!(
        all(&batches, &["id", "label", "_cdc_op"]),
        ["id=1 label=a _cdc_op=delete", "id=1 label=b _cdc_op=update"]
    );
}

#[tokio::test]
async fn passes_over_old_keys_without_the_row_identity_from_a_partition_with_another_replica_identity() {
    let f = Fixture::new(
        "split_identity",
        &[
            "CREATE TABLE split_identity (id int, region text, code int NOT NULL, PRIMARY KEY (id, region)) \
             PARTITION BY LIST (region)",
            "CREATE TABLE split_identity_eu PARTITION OF split_identity FOR VALUES IN ('eu')",
            "CREATE TABLE split_identity_us PARTITION OF split_identity FOR VALUES IN ('us')",
            "CREATE UNIQUE INDEX split_identity_eu_code ON split_identity_eu (code)",
            "ALTER TABLE split_identity_eu REPLICA IDENTITY USING INDEX split_identity_eu_code",
            "CREATE PUBLICATION pub_split_identity FOR TABLE split_identity WITH (publish_via_partition_root = true)",
            "SELECT pg_create_logical_replication_slot('slot_split_identity', 'pgoutput')",
            "INSERT INTO split_identity VALUES (1, 'eu', 7), (2, 'eu', 8), (3, 'us', 9)",
        ],
    )
    .await;
    let start = f.position().await;
    f.execute("DELETE FROM split_identity WHERE id = 1").await;
    f.execute("UPDATE split_identity SET code = 80 WHERE id = 2").await;
    f.execute("DELETE FROM split_identity WHERE id = 3").await;
    f.execute("INSERT INTO split_identity VALUES (4, 'eu', 10)").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["split_identity"], start, stop)).await;

    // the eu delete and the old key of the eu update carry only `code`; the rest is read
    let read: Vec<String> = batches
        .iter()
        .flat_map(|b| rows(b.batch(), &["_cdc_op", "id", "region", "code"]))
        .collect();
    assert_eq!(
        read,
        [
            "_cdc_op=update id=2 region=eu code=80",
            "_cdc_op=delete id=3 region=us code=NULL",
            "_cdc_op=insert id=4 region=eu code=10",
        ]
    );
}

#[tokio::test]
async fn keeps_the_values_an_old_key_from_a_partition_logging_full_rows_carries() {
    let f = Fixture::new(
        "full_leaf",
        &[
            "CREATE TABLE full_leaf (id int, region text, label text, PRIMARY KEY (id, region)) \
             PARTITION BY LIST (region)",
            "CREATE TABLE full_leaf_eu PARTITION OF full_leaf FOR VALUES IN ('eu')",
            "ALTER TABLE full_leaf_eu REPLICA IDENTITY FULL",
            "CREATE PUBLICATION pub_full_leaf FOR TABLE full_leaf WITH (publish_via_partition_root = true)",
            "SELECT pg_create_logical_replication_slot('slot_full_leaf', 'pgoutput')",
            "INSERT INTO full_leaf VALUES (1, 'eu', 'a'), (2, 'eu', NULL)",
        ],
    )
    .await;
    let start = f.position().await;
    f.execute("DELETE FROM full_leaf WHERE id IN (1, 2)").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["full_leaf"], start, stop)).await;

    // a NULL beside the key of an old key tuple is no value: it cannot be told from one the key leaves out
    assert_eq!(
        batches
            .iter()
            .flat_map(|b| rows(b.batch(), &["id", "label", "_cdc_op", "_cdc_unavailable"]))
            .collect::<Vec<_>>(),
        [
            "id=1 label=a _cdc_op=delete _cdc_unavailable=[]",
            "id=2 label=NULL _cdc_op=delete _cdc_unavailable=[label]",
        ]
    );
}
