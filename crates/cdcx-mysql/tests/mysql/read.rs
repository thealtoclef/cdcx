use cdcx_mysql::{MysqlPosition, PositionKind};

use crate::fixture::{Fixture, all};

#[tokio::test]
async fn reads_inserts_updates_and_deletes_between_two_file_positions() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, label varchar(20))"]).await;
    let start = f.position(PositionKind::File).await;
    f.execute("INSERT INTO items VALUES (1, 'one'), (2, 'two')").await;
    f.execute("UPDATE items SET label = 'uno' WHERE id = 1").await;
    f.execute("DELETE FROM items WHERE id = 2").await;
    let stop = f.position(PositionKind::File).await;

    let (batches, position) = f.read_all(f.options(&["items"], start, stop.clone())).await;

    assert_eq!(
        all(&batches, &["_cdc_op", "id", "label"]),
        [
            "_cdc_op=insert id=1 label=one",
            "_cdc_op=insert id=2 label=two",
            "_cdc_op=update id=1 label=uno",
            "_cdc_op=delete id=2 label=two",
        ]
    );
    assert!(matches!(position, MysqlPosition::File(_)));
    assert_eq!(position, stop);
}

#[tokio::test]
async fn reads_a_key_change_as_a_delete_then_an_update() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, label varchar(20))"]).await;
    f.execute("INSERT INTO items VALUES (1, 'one')").await;
    let start = f.position(PositionKind::File).await;
    f.execute("UPDATE items SET id = 7 WHERE id = 1").await;
    let stop = f.position(PositionKind::File).await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;

    assert_eq!(
        all(&batches, &["_cdc_op", "id", "label"]),
        ["_cdc_op=delete id=1 label=one", "_cdc_op=update id=7 label=one"]
    );
}

#[tokio::test]
async fn reads_only_the_requested_tables_in_batches_that_resume_where_they_end() {
    let f = Fixture::new(&[
        "CREATE TABLE a (id int PRIMARY KEY)",
        "CREATE TABLE b (id int PRIMARY KEY)",
        "CREATE TABLE c (id int PRIMARY KEY)",
    ])
    .await;
    let start = f.position(PositionKind::File).await;
    for id in 1..=5 {
        f.execute(&format!(
            "INSERT INTO a VALUES ({id}); INSERT INTO b VALUES ({id}); INSERT INTO c VALUES ({id})"
        ))
        .await;
    }
    let stop = f.position(PositionKind::File).await;
    let mut options = f.options(&["a", "b"], start, stop.clone());
    options.batch_rows = 2;

    let (batches, _) = f.read_all(options).await;

    assert!(batches.iter().all(|b| b.batch().num_rows() <= 2));
    let tables: std::collections::BTreeSet<_> = batches.iter().map(|b| b.table().name.clone()).collect();
    assert_eq!(tables.into_iter().collect::<Vec<_>>(), ["a", "b"]);
    for table in ["a", "b"] {
        let ids: Vec<String> = batches
            .iter()
            .filter(|b| b.table().name == table)
            .flat_map(|b| crate::fixture::rows(b.batch(), &["id"]))
            .collect();
        assert_eq!(ids, ["id=1", "id=2", "id=3", "id=4", "id=5"], "{table}");
    }
    // a batch's position resumes a read with nothing skipped
    let (rest, _) = f
        .read_all(f.options(&["a", "b"], batches[1].position().clone(), stop))
        .await;
    let rows = |batches: &[cdcx_core::ChangeBatch<MysqlPosition>]| -> std::collections::BTreeSet<String> {
        batches
            .iter()
            .flat_map(|b| {
                crate::fixture::rows(b.batch(), &["id"])
                    .into_iter()
                    .map(|id| format!("{} {id}", b.table().name))
            })
            .collect()
    };
    let mut resumed = rows(&batches[..2]);
    resumed.extend(rows(&rest));
    assert_eq!(resumed, rows(&batches));
    assert_eq!(resumed.len(), 10);
}

#[tokio::test]
async fn reads_through_xa_transactions_of_other_tables_and_fails_on_one_of_a_requested_table() {
    let f = Fixture::new(&[
        "CREATE TABLE items (id int PRIMARY KEY)",
        "CREATE TABLE other (id int PRIMARY KEY)",
    ])
    .await;
    let start = f.position(PositionKind::File).await;
    f.execute("XA START 'one'; INSERT INTO other VALUES (1); XA END 'one'; XA PREPARE 'one'; XA COMMIT 'one'")
        .await;
    f.execute("INSERT INTO items VALUES (1)").await;
    let middle = f.position(PositionKind::File).await;
    f.execute("XA START 'two'; INSERT INTO items VALUES (2); XA END 'two'; XA PREPARE 'two'; XA ROLLBACK 'two'")
        .await;
    let stop = f.position(PositionKind::File).await;

    let (batches, _) = f.read_all(f.options(&["items"], start.clone(), middle)).await;
    let err = f.read_err(f.options(&["items"], start, stop)).await;

    assert_eq!(all(&batches, &["id"]), ["id=1"]);
    assert!(err.contains("test.items") && err.contains("XA"), "{err}");
}

#[tokio::test]
async fn reads_across_binlog_files_and_resumes_in_the_next() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    let start = f.position(PositionKind::File).await;
    f.execute("INSERT INTO items VALUES (1)").await;
    f.execute("FLUSH BINARY LOGS").await;
    f.execute("INSERT INTO items VALUES (2)").await;
    let middle = f.position(PositionKind::File).await;
    f.execute("INSERT INTO items VALUES (3)").await;
    let stop = f.position(PositionKind::File).await;

    let (first, position) = f.read_all(f.options(&["items"], start, middle.clone())).await;
    let (second, _) = f.read_all(f.options(&["items"], position.clone(), stop)).await;

    assert_ne!(
        crate::fixture::DATABASE,
        "",
        "{position} and {middle} are in the second file"
    );
    assert_eq!(position, middle);
    assert_eq!(all(&first, &["id"]), ["id=1", "id=2"]);
    assert_eq!(all(&second, &["id"]), ["id=3"]);
}

#[tokio::test]
async fn resumes_a_large_transaction_from_a_batch_inside_it_without_losing_rows() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    let start = f.position(PositionKind::File).await;
    f.execute(&crate::fixture::insert_series("items", 10, "i")).await;
    let stop = f.position(PositionKind::File).await;
    let mut options = f.options(&["items"], start, stop.clone());
    options.batch_rows = 3;

    let (batches, _) = f.read_all(options).await;
    let (rest, _) = f
        .read_all(f.options(&["items"], batches[1].position().clone(), stop))
        .await;

    assert!(batches.len() >= 4, "{}", batches.len());
    let mut resumed: Vec<String> = all(&batches[..2], &["id"]);
    resumed.extend(all(&rest, &["id"]));
    resumed.sort();
    resumed.dedup();
    assert_eq!(resumed.len(), 10);
}

#[tokio::test]
async fn reads_a_transaction_with_a_savepoint_rolled_back_as_its_committed_rows() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, label varchar(10))"]).await;
    f.execute("INSERT INTO items VALUES (1, 'one')").await;
    let start = f.position(PositionKind::File).await;
    f.execute(
        "START TRANSACTION; UPDATE items SET id = 2 WHERE id = 1; SAVEPOINT s1; \
         INSERT INTO items VALUES (9, 'gone'); ROLLBACK TO SAVEPOINT s1; \
         UPDATE items SET label = 'two' WHERE id = 2; COMMIT",
    )
    .await;
    let stop = f.position(PositionKind::File).await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;

    assert_eq!(
        all(&batches, &["_cdc_op", "id", "label"]),
        [
            "_cdc_op=delete id=1 label=one",
            "_cdc_op=update id=2 label=one",
            "_cdc_op=update id=2 label=two"
        ]
    );
}

#[tokio::test]
async fn ends_a_transaction_the_binlog_closes_with_a_rollback() {
    // a transaction that mixes engines is refused while GTID consistency is enforced
    let flags = ["--gtid-mode=OFF", "--enforce-gtid-consistency=OFF"];
    let f = Fixture::with_flags(
        &flags,
        &[
            "CREATE TABLE items (id int PRIMARY KEY)",
            "CREATE TABLE other (id int PRIMARY KEY)",
            "CREATE TABLE logs (id int PRIMARY KEY) ENGINE=MyISAM",
        ],
    )
    .await;
    let start = f.position(PositionKind::File).await;
    // a session in statement format logs the transaction, which a rollback cannot undo on MyISAM, with a ROLLBACK
    f.execute(
        "SET SESSION binlog_format = 'STATEMENT'; BEGIN; INSERT INTO other VALUES (1); \
         INSERT INTO logs VALUES (1); ROLLBACK; SET SESSION binlog_format = 'ROW'",
    )
    .await;
    let rolled_back = f.position(PositionKind::File).await;
    f.execute("TRUNCATE TABLE items").await;
    let stop = f.position(PositionKind::File).await;

    let mut options = f.options(&["items"], start, stop);
    options.batch_rows = 1;

    let (batches, _) = f.read_all(options).await;

    assert_eq!(all(&batches, &["_cdc_op"]), ["_cdc_op=truncate"]);
    assert_eq!(batches[0].position(), &rolled_back);
}
