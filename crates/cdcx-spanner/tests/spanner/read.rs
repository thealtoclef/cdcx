use std::collections::BTreeSet;

use cdcx_core::ChangeBatch;
use cdcx_spanner::SpannerPosition;

use crate::fixture::{Fixture, STREAM_DDL, all, identity, rows};

const ITEMS: &str = "CREATE TABLE items (id INT64 NOT NULL, label STRING(MAX)) PRIMARY KEY (id)";

#[tokio::test]
async fn reads_inserts_updates_and_deletes_between_two_timestamps() {
    let f = Fixture::new(&[ITEMS, STREAM_DDL]).await;
    let start = f.position().await;
    f.execute(&["INSERT INTO items (id, label) VALUES (1, 'one'), (2, 'two')"])
        .await;
    f.execute(&["UPDATE items SET label = 'uno' WHERE id = 1"]).await;
    f.execute(&["DELETE FROM items WHERE id = 2"]).await;
    f.execute(&["INSERT INTO items (id, label) VALUES (3, NULL)"]).await;
    f.execute(&["DELETE FROM items WHERE id = 3"]).await;
    let stop = f.position().await;

    let (batches, position) = f.read_all(f.options(&["items"], start, stop)).await;

    assert_eq!(
        all(&batches, &["_cdc_op", "id", "label", "_cdc_unavailable"]),
        [
            "_cdc_op=insert id=1 label=one _cdc_unavailable=[]",
            "_cdc_op=insert id=2 label=two _cdc_unavailable=[]",
            "_cdc_op=update id=1 label=uno _cdc_unavailable=[]",
            "_cdc_op=delete id=2 label=two _cdc_unavailable=[]",
            "_cdc_op=insert id=3 label=NULL _cdc_unavailable=[]",
            // the deleted row's NULL is a value the record holds
            "_cdc_op=delete id=3 label=NULL _cdc_unavailable=[]",
        ]
    );
    assert!(batches.iter().all(|batch| identity(batch.batch()) == ["id"]));
    assert_eq!(position, stop);
}

#[tokio::test]
async fn reads_a_delete_as_its_key_when_the_stream_records_no_old_values() {
    let f = Fixture::new(&[
        ITEMS,
        "CREATE CHANGE STREAM changes FOR items OPTIONS (value_capture_type = 'NEW_ROW')",
    ])
    .await;
    f.execute(&["INSERT INTO items (id, label) VALUES (1, 'one')"]).await;
    let start = f.position().await;
    f.execute(&["DELETE FROM items WHERE id = 1"]).await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;

    assert_eq!(
        all(&batches, &["_cdc_op", "id", "label", "_cdc_unavailable"]),
        ["_cdc_op=delete id=1 label=NULL _cdc_unavailable=[label]"]
    );
}

#[tokio::test]
async fn reads_each_change_once_across_reads_that_meet_at_a_position() {
    let f = Fixture::new(&[ITEMS, STREAM_DDL]).await;
    let start = f.position().await;
    f.execute(&["INSERT INTO items (id, label) VALUES (1, 'one')"]).await;
    f.execute(&["INSERT INTO items (id, label) VALUES (2, 'two')"]).await;
    let (first, middle) = f.read_all(f.options(&["items"], start, f.position().await)).await;
    f.execute(&["INSERT INTO items (id, label) VALUES (3, 'three')"]).await;
    let stop = f.position().await;

    let (second, _) = f.read_all(f.options(&["items"], middle, stop)).await;

    assert_eq!(all(&first, &["id"]), ["id=1", "id=2"]);
    assert_eq!(all(&second, &["id"]), ["id=3"]);
}

#[tokio::test]
async fn starts_after_the_commit_at_the_start_and_stops_with_the_commit_at_the_stop() {
    let f = Fixture::new(&[ITEMS, STREAM_DDL]).await;
    let start = f.position().await;
    f.execute(&["INSERT INTO items (id, label) VALUES (1, 'one')"]).await;
    f.execute(&["INSERT INTO items (id, label) VALUES (2, 'two')"]).await;
    let stop = f.position().await;
    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;
    let commits = commit_positions(&batches);

    let (from_first, _) = f.read_all(f.options(&["items"], commits[0], stop)).await;
    let (to_first, _) = f.read_all(f.options(&["items"], start, commits[0])).await;

    assert_eq!(all(&from_first, &["id"]), ["id=2"]);
    assert_eq!(all(&to_first, &["id"]), ["id=1"]);
}

#[tokio::test]
async fn reads_only_the_requested_tables_in_batches_that_resume_where_they_end() {
    let f = Fixture::new(&[
        "CREATE TABLE a (id INT64 NOT NULL) PRIMARY KEY (id)",
        "CREATE TABLE b (id INT64 NOT NULL) PRIMARY KEY (id)",
        "CREATE TABLE c (id INT64 NOT NULL) PRIMARY KEY (id)",
        STREAM_DDL,
    ])
    .await;
    let start = f.position().await;
    for id in 1..=5 {
        f.execute(&[
            &format!("INSERT INTO a (id) VALUES ({id})"),
            &format!("INSERT INTO b (id) VALUES ({id})"),
            &format!("INSERT INTO c (id) VALUES ({id})"),
        ])
        .await;
    }
    let stop = f.position().await;
    let mut options = f.options(&["a", "b"], start, stop);
    options.batch_rows = 2;

    let (batches, _) = f.read_all(options).await;

    assert!(batches.iter().all(|b| b.batch().num_rows() <= 2));
    let tables: BTreeSet<_> = batches.iter().map(|b| b.table().name.clone()).collect();
    assert_eq!(tables.into_iter().collect::<Vec<_>>(), ["a", "b"]);
    for table in ["a", "b"] {
        let ids: Vec<String> = batches
            .iter()
            .filter(|b| b.table().name == table)
            .flat_map(|b| rows(b.batch(), &["id"]))
            .collect();
        assert_eq!(ids, ["id=1", "id=2", "id=3", "id=4", "id=5"], "{table}");
    }
    // a batch's position resumes a read with nothing skipped; when it is past every row yielded so far, as the last
    // batch of those yielded together is, with nothing read twice
    let mut expected = table_rows(&batches);
    expected.sort();
    let mut exact = 0;
    for (index, batch) in batches.iter().enumerate() {
        let mut resumed = table_rows(&batches[..=index]);
        resumed.extend(table_rows(
            &f.read_all(f.options(&["a", "b"], *batch.position(), stop)).await.0,
        ));
        resumed.sort();
        let yielded = commit_positions(&batches[..=index]);
        if yielded.iter().all(|commit| commit <= batch.position()) {
            exact += 1;
            assert_eq!(resumed, expected, "resumed from batch {index}");
        } else {
            let mut deduplicated = resumed.clone();
            deduplicated.dedup();
            assert_eq!(deduplicated, expected, "resumed from batch {index}");
        }
    }
    assert!(exact >= 2, "{exact} batches resume exactly");
}

#[tokio::test]
async fn cuts_batches_between_commits_so_a_batch_resumes_after_its_own_rows() {
    let f = Fixture::new(&[ITEMS, STREAM_DDL]).await;
    let start = f.position().await;
    for id in 1..=5 {
        f.execute(&[&format!("INSERT INTO items (id, label) VALUES ({id}, 'x')")])
            .await;
    }
    let stop = f.position().await;
    let mut options = f.options(&["items"], start, stop);
    options.batch_rows = 2;

    let (batches, _) = f.read_all(options).await;

    assert_eq!(
        batches.iter().map(|b| b.batch().num_rows()).collect::<Vec<_>>(),
        [2, 2, 1]
    );
    for (index, batch) in batches.iter().enumerate() {
        assert!(
            commit_positions(std::slice::from_ref(batch))
                .iter()
                .all(|commit| commit <= batch.position()),
            "batch {index} resumes before its own rows"
        );
        let (rest, _) = f.read_all(f.options(&["items"], *batch.position(), stop)).await;
        assert_eq!(
            all(&rest, &["id"]),
            all(&batches[index + 1..], &["id"]),
            "resumed from batch {index}"
        );
    }
}

#[tokio::test]
async fn yields_the_same_batches_on_every_read() {
    let f = Fixture::new(&[
        "CREATE TABLE a (id INT64 NOT NULL) PRIMARY KEY (id)",
        "CREATE TABLE b (id INT64 NOT NULL) PRIMARY KEY (id)",
        STREAM_DDL,
    ])
    .await;
    let start = f.position().await;
    for id in 1..=4 {
        f.execute(&[
            &format!("INSERT INTO b (id) VALUES ({id})"),
            &format!("INSERT INTO a (id) VALUES ({id})"),
        ])
        .await;
    }
    let stop = f.position().await;
    let mut options = f.options(&["a", "b"], start, stop);
    options.batch_rows = 3;

    let (first, _) = f.read_all(options.clone()).await;
    let (second, _) = f.read_all(options).await;

    let describe = |batches: &[ChangeBatch<SpannerPosition>]| -> Vec<String> {
        batches
            .iter()
            .map(|b| format!("{} {} {:?}", b.table(), b.position(), rows(b.batch(), &["id"])))
            .collect()
    };
    assert_eq!(describe(&first), describe(&second));
}

#[tokio::test]
async fn starts_a_new_batch_when_a_table_changes_its_columns() {
    let f = Fixture::new(&[ITEMS, STREAM_DDL]).await;
    let start = f.position().await;
    f.execute(&["INSERT INTO items (id, label) VALUES (1, 'one')"]).await;
    f.alter(&["ALTER TABLE items ADD COLUMN size INT64"]).await;
    f.execute(&["INSERT INTO items (id, label, size) VALUES (2, 'two', 7)"])
        .await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;

    assert_eq!(batches.len(), 2);
    assert_eq!(rows(batches[0].batch(), &["id", "label"]), ["id=1 label=one"]);
    assert!(batches[0].batch().column_by_name("size").is_none());
    assert_eq!(
        rows(batches[1].batch(), &["id", "label", "size"]),
        ["id=2 label=two size=7"]
    );
}

#[tokio::test]
async fn reads_a_table_in_a_named_schema() {
    let f = Fixture::new(&[
        "CREATE SCHEMA sales",
        "CREATE TABLE sales.orders (id INT64 NOT NULL, total NUMERIC) PRIMARY KEY (id)",
        "CREATE TABLE orders (id INT64 NOT NULL) PRIMARY KEY (id)",
        STREAM_DDL,
    ])
    .await;
    let start = f.position().await;
    f.execute(&[
        "INSERT INTO sales.orders (id, total) VALUES (1, NUMERIC '9.5')",
        "INSERT INTO orders (id) VALUES (2)",
    ])
    .await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["sales.orders"], start, stop)).await;

    assert_eq!(all(&batches, &["id", "total"]), ["id=1 total=9.500000000"]);
    assert_eq!(batches[0].table().to_string(), "sales.orders");
}

#[tokio::test]
async fn reads_many_changes_of_one_transaction_in_commit_order() {
    let f = Fixture::new(&[ITEMS, STREAM_DDL]).await;
    let start = f.position().await;
    f.execute(&[
        "INSERT INTO items (id, label) VALUES (1, 'one')",
        "UPDATE items SET label = 'uno' WHERE id = 1",
        "INSERT INTO items (id, label) VALUES (2, 'two')",
    ])
    .await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;
    let commits: BTreeSet<_> = commit_positions(&batches).into_iter().collect();

    assert_eq!(commits.len(), 1);
    let changes: BTreeSet<String> = all(&batches, &["_cdc_op", "id", "label"]).into_iter().collect();
    assert_eq!(
        changes,
        BTreeSet::from([
            "_cdc_op=insert id=1 label=uno".to_owned(),
            "_cdc_op=insert id=2 label=two".to_owned()
        ])
    );
}

#[tokio::test]
async fn rejects_a_change_stream_whose_updates_hold_only_the_changed_columns() {
    let f = Fixture::new(&[ITEMS, "CREATE CHANGE STREAM changes FOR ALL"]).await;
    let position = f.position().await;

    let err = f.read_err(f.options(&["items"], position, position)).await;

    assert!(err.contains("OLD_AND_NEW_VALUES") && err.contains("NEW_ROW"), "{err}");
}

#[tokio::test]
async fn rejects_a_change_stream_that_does_not_watch_every_column_of_a_table() {
    let f = Fixture::new(&[
        ITEMS,
        "CREATE TABLE other (id INT64 NOT NULL) PRIMARY KEY (id)",
        "CREATE CHANGE STREAM changes FOR other, items(label) OPTIONS (value_capture_type = 'NEW_ROW')",
    ])
    .await;
    let position = f.position().await;

    let err = f.read_err(f.options(&["items"], position, position)).await;
    let unwatched = f.read_err(f.options(&["missing"], position, position)).await;

    assert!(err.contains("some columns of table items"), "{err}");
    assert!(unwatched.contains("does not watch table missing"), "{unwatched}");
}

#[tokio::test]
async fn rejects_a_missing_change_stream_a_missing_table_and_a_stop_ahead_of_the_database() {
    let f = Fixture::new(&[ITEMS, STREAM_DDL]).await;
    let position = f.position().await;
    let mut missing_stream = f.options(&["items"], position, position);
    missing_stream.change_stream = "nothing".to_owned();
    let ahead: SpannerPosition = "2999-01-01T00:00:00Z".parse().unwrap();

    let stream = f.read_err(missing_stream).await;
    let table = f.read_err(f.options(&["missing"], position, position)).await;
    let stop = f.read_err(f.options(&["items"], position, ahead)).await;

    assert!(stream.contains("nothing"), "{stream}");
    assert!(table.contains("missing"), "{table}");
    assert!(stop.contains("2999"), "{stop}");
}

/// The commit timestamps of the rows, in order.
fn commit_positions(batches: &[ChangeBatch<SpannerPosition>]) -> Vec<SpannerPosition> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::UInt64Type;
    batches
        .iter()
        .flat_map(|b| {
            b.batch()
                .column_by_name("_cdc_position")
                .unwrap()
                .as_primitive::<UInt64Type>()
                .values()
                .to_vec()
        })
        .map(|nanos| {
            let timestamp = google_cloud_wkt::Timestamp::new(
                i64::try_from(nanos / 1_000_000_000).unwrap(),
                i32::try_from(nanos % 1_000_000_000).unwrap(),
            );
            SpannerPosition::from(timestamp.unwrap())
        })
        .collect()
}

fn table_rows(batches: &[ChangeBatch<SpannerPosition>]) -> Vec<String> {
    batches
        .iter()
        .flat_map(|b| {
            rows(b.batch(), &["id"])
                .into_iter()
                .map(|id| format!("{} {id}", b.table().name))
        })
        .collect()
}
