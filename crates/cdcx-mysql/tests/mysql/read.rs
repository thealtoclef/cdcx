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
async fn reads_zero_dates_in_changes_as_null_without_ending_the_read() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, day date, at datetime, ts timestamp NULL)"]).await;
    let start = f.position(PositionKind::File).await;
    f.execute(
        "SET SESSION sql_mode = ''; INSERT INTO items VALUES \
         (1, '0000-00-00', '0000-00-00 00:00:00', '0000-00-00 00:00:00'), \
         (2, '2024-05-00', '2024-00-00 10:00:00', '2024-05-01 10:00:00'); \
         UPDATE items SET day = '2024-05-01' WHERE id = 1; \
         DELETE FROM items WHERE id = 2; \
         SET SESSION sql_mode = 'ALLOW_INVALID_DATES'; \
         INSERT INTO items VALUES (3, '2021-04-31', '2021-02-29 08:00:00', NULL)",
    )
    .await;
    let stop = f.position(PositionKind::File).await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;

    assert_eq!(
        all(&batches, &["_cdc_op", "id", "day", "at", "ts"]),
        [
            "_cdc_op=insert id=1 day=NULL at=NULL ts=NULL",
            "_cdc_op=insert id=2 day=NULL at=NULL ts=2024-05-01T10:00:00",
            "_cdc_op=update id=1 day=2024-05-01 at=NULL ts=NULL",
            "_cdc_op=delete id=2 day=NULL at=NULL ts=2024-05-01T10:00:00",
            "_cdc_op=insert id=3 day=NULL at=NULL ts=NULL",
        ]
    );
}

#[tokio::test]
async fn rebuilds_partial_json_updates_from_the_document_before_them() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, doc json, note varchar(10))"]).await;
    let start = f.position(PositionKind::File).await;
    f.execute(
        r#"INSERT INTO items VALUES (1, '{"a": 1, "list": [1, 2, 3], "nested": {"k": "x"}, "gone": true}', 'n')"#,
    )
    .await;
    f.execute(
        "SET SESSION binlog_row_value_options = 'PARTIAL_JSON'; \
         UPDATE items SET doc = JSON_REPLACE(doc, '$.a', 'abc', '$.nested.k', 'y') WHERE id = 1; \
         UPDATE items SET doc = JSON_REMOVE(doc, '$.list[1]', '$.gone'), note = 'm' WHERE id = 1; \
         UPDATE items SET doc = JSON_SET(doc, '$.added', 2, '$.list[5]', 9) WHERE id = 1",
    )
    .await;
    let stop = f.position(PositionKind::File).await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;
    let snapshot = f.snapshot("items", 10).await;

    let changes = all(&batches, &["_cdc_op", "doc", "note"]);
    assert_eq!(
        changes[1..],
        [
            r#"_cdc_op=update doc={"a":"abc","gone":true,"list":[1,2,3],"nested":{"k":"y"}} note=n"#,
            r#"_cdc_op=update doc={"a":"abc","list":[1,3],"nested":{"k":"y"}} note=m"#,
            r#"_cdc_op=update doc={"a":"abc","added":2,"list":[1,3,9],"nested":{"k":"y"}} note=m"#,
        ]
    );
    assert_eq!(
        crate::fixture::rows(snapshot[0].batch(), &["doc"]),
        [r#"doc={"a":"abc","added":2,"list":[1,3,9],"nested":{"k":"y"}}"#]
    );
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
async fn reads_across_binlog_files_and_resumes_from_a_serialized_checkpoint() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    let start = f.position(PositionKind::File).await;
    f.execute("INSERT INTO items VALUES (1)").await;
    f.execute("FLUSH BINARY LOGS").await;
    f.execute("INSERT INTO items VALUES (2)").await;
    let middle = f.position(PositionKind::File).await;
    f.execute("INSERT INTO items VALUES (3)").await;
    let stop = f.position(PositionKind::File).await;

    let (first, position) = f.read_all(f.options(&["items"], start, middle.clone())).await;
    let MysqlPosition::File(file) = &position else {
        unreachable!()
    };
    let uuid = f.query_column("SELECT @@GLOBAL.server_uuid").await;
    let saved = serde_json::to_string(&position).unwrap();
    assert_eq!(saved, format!("\"file:{}:{}\"", uuid[0], file.file));
    let reopened: MysqlPosition = serde_json::from_str(&saved).unwrap();
    let (second, _) = f.read_all(f.options(&["items"], reopened, stop)).await;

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

    assert_eq!(
        all(&batches, &["_cdc_op", "_cdc_unavailable"]),
        ["_cdc_op=truncate _cdc_unavailable=[id]"]
    );
    assert_eq!(batches[0].position(), &rolled_back);
}
