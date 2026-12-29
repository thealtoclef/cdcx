use cdcx_mysql::PositionKind::File;

use crate::fixture::{Fixture, all, rows};

#[tokio::test]
async fn reads_rows_written_before_an_added_and_a_renamed_column_under_the_columns_they_had() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, label varchar(20))"]).await;
    let start = f.position(File).await;
    f.execute("INSERT INTO items VALUES (1, 'one')").await;
    f.execute("ALTER TABLE items ADD COLUMN size int").await;
    f.execute("INSERT INTO items VALUES (2, 'two', 20)").await;
    f.execute("ALTER TABLE items RENAME COLUMN label TO title").await;
    f.execute("INSERT INTO items VALUES (3, 'three', 30)").await;
    let stop = f.position(File).await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;

    // each definition starts a batch of its own, whose schema carries it
    assert_eq!(batches.len(), 3);
    assert_eq!(rows(batches[0].batch(), &["id", "label"]), ["id=1 label=one"]);
    assert_eq!(
        rows(batches[1].batch(), &["id", "label", "size"]),
        ["id=2 label=two size=20"]
    );
    assert_eq!(
        rows(batches[2].batch(), &["id", "title", "size"]),
        ["id=3 title=three size=30"]
    );
}

#[tokio::test]
async fn names_columns_as_they_were_when_the_ddl_came_after_the_stop() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, label varchar(20))"]).await;
    let start = f.position(File).await;
    f.execute("INSERT INTO items VALUES (1, 'one')").await;
    let stop = f.position(File).await;
    f.execute("ALTER TABLE items RENAME COLUMN label TO title, ADD COLUMN size int FIRST")
        .await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;

    assert_eq!(all(&batches, &["id", "label"]), ["id=1 label=one"]);
}

#[tokio::test]
async fn reads_a_table_renamed_since_under_its_current_name() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    let start = f.position(File).await;
    f.execute("INSERT INTO items VALUES (1)").await;
    f.execute("RENAME TABLE items TO goods").await;
    f.execute("INSERT INTO goods VALUES (2)").await;
    let stop = f.position(File).await;

    let (batches, _) = f.read_all(f.options(&["goods"], start, stop)).await;

    assert!(batches.iter().all(|b| b.table().name == "goods"));
    assert_eq!(all(&batches, &["id"]), ["id=1", "id=2"]);
}

#[tokio::test]
async fn reads_a_table_swapped_in_by_an_online_schema_change() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, label varchar(20))"]).await;
    let start = f.position(File).await;
    f.execute("INSERT INTO items VALUES (1, 'one')").await;
    // the steps of gh-ost: a copy with the new definition, the rows copied, then a swap of names
    f.execute("CREATE TABLE _items_gho LIKE items").await;
    f.execute("ALTER TABLE _items_gho ADD COLUMN size int").await;
    f.execute("INSERT INTO _items_gho (id, label) SELECT id, label FROM items")
        .await;
    f.execute("RENAME TABLE items TO _items_del, _items_gho TO items").await;
    f.execute("INSERT INTO items VALUES (2, 'two', 20)").await;
    let stop = f.position(File).await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;

    // the table now named items is the copy: its rows are the copied ones and those written after the swap; the
    // original's rows belong to the table now named _items_del
    assert_eq!(
        all(&batches, &["_cdc_op", "id", "label", "size"]),
        [
            "_cdc_op=insert id=1 label=one size=NULL",
            "_cdc_op=insert id=2 label=two size=20"
        ]
    );
}

#[tokio::test]
async fn fails_naming_the_ddl_before_which_columns_cannot_be_named() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, old int, label varchar(20))"]).await;
    let start = f.position(File).await;
    f.execute("INSERT INTO items VALUES (1, 7, 'one')").await;
    f.execute("ALTER TABLE items DROP COLUMN old").await;
    let stop = f.position(File).await;

    let err = f.read_err(f.options(&["items"], start, stop)).await;

    assert!(
        err.contains("test.items") && err.contains("old") && err.contains("snapshot"),
        "{err}"
    );
}

#[tokio::test]
async fn reads_a_truncate_as_a_row_without_data() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    let start = f.position(File).await;
    f.execute("INSERT INTO items VALUES (1)").await;
    f.execute("TRUNCATE TABLE items").await;
    f.execute("INSERT INTO items VALUES (2)").await;
    let stop = f.position(File).await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;

    assert_eq!(
        all(&batches, &["_cdc_op", "id"]),
        ["_cdc_op=insert id=1", "_cdc_op=truncate id=NULL", "_cdc_op=insert id=2"]
    );
}

#[tokio::test]
async fn fails_a_read_across_a_drop_and_create_of_a_requested_table() {
    let f = Fixture::new(&[
        "CREATE TABLE items (id int PRIMARY KEY)",
        "INSERT INTO items VALUES (1)",
    ])
    .await;
    let start = f.position(File).await;
    f.execute("DROP TABLE items").await;
    f.execute("CREATE TABLE items (id int PRIMARY KEY)").await;
    f.execute("INSERT INTO items VALUES (2)").await;
    let stop = f.position(File).await;

    let err = f.read_err(f.options(&["items"], start, stop)).await;

    assert!(
        err.contains("test.items") && err.contains("dropped") && err.contains("snapshot"),
        "{err}"
    );
}

#[tokio::test]
async fn reads_rows_written_before_a_column_changed_type_with_their_values() {
    let f =
        Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, n int, label varchar(5), tags set('a','b'))"]).await;
    let start = f.position(File).await;
    f.execute("INSERT INTO items VALUES (1, -7, 'abc', ''), (2, 2147483647, 'xyz', 'a,b')")
        .await;
    f.execute("ALTER TABLE items MODIFY n bigint, MODIFY label varchar(20), ADD COLUMN c int AFTER id")
        .await;
    f.execute("INSERT INTO items VALUES (3, 30, 9223372036854775807, 'longer text', 'b')")
        .await;
    let stop = f.position(File).await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;

    assert_eq!(
        all(&batches, &["id", "n", "label", "tags"]),
        [
            "id=1 n=-7 label=abc tags=",
            "id=2 n=2147483647 label=xyz tags=a,b",
            "id=3 n=9223372036854775807 label=longer text tags=b"
        ]
    );
}

#[tokio::test]
async fn fails_on_rows_written_before_a_column_was_redefined_as_another_kind_of_type() {
    for (definition, value, modify) in [
        ("n int", "-5", "MODIFY n int unsigned"),
        ("n int unsigned", "4294967295", "MODIFY n bigint"),
        ("n int", "7", "MODIFY n varchar(20)"),
        ("n enum('sad','happy')", "'happy'", "MODIFY n varchar(20)"),
        ("n decimal(10, 3)", "1.125", "MODIFY n decimal(10, 2)"),
    ] {
        let f = Fixture::new(&[&format!("CREATE TABLE items (id int PRIMARY KEY, {definition})")]).await;
        let start = f.position(File).await;
        // the row is gone before the DDL, which would refuse its value, but its row images stay in the binlog
        f.execute(&format!("INSERT INTO items VALUES (1, {value}); DELETE FROM items"))
            .await;
        f.execute(&format!("ALTER TABLE items {modify}")).await;
        let stop = f.position(File).await;

        let err = f.read_err(f.options(&["items"], start, stop)).await;

        assert!(
            err.contains("test.items") && err.contains("column n") && err.contains("snapshot"),
            "{modify}: {err}"
        );
    }
}

#[tokio::test]
async fn reads_a_table_through_create_table_if_not_exists_of_its_own_name() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    let start = f.position(File).await;
    f.execute("INSERT INTO items VALUES (1)").await;
    // an idempotent migration: the table exists, so the statement creates nothing, but the binlog logs it
    f.execute("CREATE TABLE IF NOT EXISTS items (id int PRIMARY KEY, other int)")
        .await;
    f.execute("INSERT INTO items VALUES (2)").await;
    let stop = f.position(File).await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;

    assert_eq!(all(&batches, &["id"]), ["id=1", "id=2"]);
}

#[tokio::test]
async fn fails_on_rows_written_before_an_enum_was_redefined() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, mood enum('sad','happy'))"]).await;
    let start = f.position(File).await;
    f.execute("INSERT INTO items VALUES (1, 'happy')").await;
    f.execute("ALTER TABLE items CHANGE mood feeling enum('happy','sad','calm')")
        .await;
    let stop = f.position(File).await;

    let err = f.read_err(f.options(&["items"], start, stop)).await;

    assert!(
        err.contains("test.items") && err.contains("feeling") && err.contains("snapshot"),
        "{err}"
    );
}

#[tokio::test]
async fn reads_rows_written_before_a_conversion_from_utf8mb3_to_utf8mb4() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, label varchar(10)) CHARACTER SET utf8mb3"]).await;
    let start = f.position(File).await;
    f.execute("INSERT INTO items VALUES (1, 'café')").await;
    f.execute("ALTER TABLE items CONVERT TO CHARACTER SET utf8mb4").await;
    f.execute("INSERT INTO items VALUES (2, '🙂')").await;
    let stop = f.position(File).await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;

    assert_eq!(all(&batches, &["id", "label"]), ["id=1 label=café", "id=2 label=🙂"]);
}

#[tokio::test]
async fn reads_rows_written_in_latin1_before_a_conversion_to_utf8mb4() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, label varchar(10)) CHARACTER SET latin1"]).await;
    let start = f.position(File).await;
    // its latin1 bytes are also valid UTF-8, for another text: only the character set the binlog gives tells
    f.execute("INSERT INTO items VALUES (1, 'Ã©')").await;
    f.execute("ALTER TABLE items CONVERT TO CHARACTER SET utf8mb4").await;
    f.execute("INSERT INTO items VALUES (2, 'é')").await;
    let stop = f.position(File).await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;

    assert_eq!(all(&batches, &["id", "label"]), ["id=1 label=Ã©", "id=2 label=é"]);
}

#[tokio::test]
async fn reads_text_in_legacy_character_sets_alike_from_a_snapshot_and_a_change() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, \
         western varchar(10) CHARACTER SET latin1, cyrillic varchar(10) CHARACTER SET cp1251, \
         japanese varchar(10) CHARACTER SET sjis, chinese varchar(10) CHARACTER SET gbk, \
         wide varchar(10) CHARACTER SET utf16, widest varchar(10) CHARACTER SET utf32)"])
    .await;
    let start = f.position(File).await;
    f.execute("INSERT INTO items VALUES (1, 'café €', 'Да', '日本', '中文', 'A☺', '😀')")
        .await;
    let stop = f.position(File).await;
    let columns = ["id", "western", "cyrillic", "japanese", "chinese", "wide", "widest"];

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;
    let snapshot = f.snapshot("items", 10).await;

    let expected = ["id=1 western=café € cyrillic=Да japanese=日本 chinese=中文 wide=A☺ widest=😀"];
    assert_eq!(all(&batches, &columns), expected);
    assert_eq!(rows(snapshot[0].batch(), &columns), expected);
}

#[tokio::test]
async fn reads_a_partitioned_table_across_partition_maintenance() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, label varchar(10)) \
         PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))"])
    .await;
    let start = f.position(File).await;
    f.execute("INSERT INTO items VALUES (1, 'one'), (11, 'eleven')").await;
    f.execute("ALTER TABLE items ADD PARTITION (PARTITION p2 VALUES LESS THAN (30))")
        .await;
    f.execute("ALTER TABLE items REORGANIZE PARTITION p0, p1 INTO (PARTITION p01 VALUES LESS THAN (20))")
        .await;
    f.execute("INSERT INTO items VALUES (21, 'twenty-one')").await;
    // partition options after another operation, without a comma
    f.execute("ALTER TABLE items ENGINE=InnoDB PARTITION BY HASH(id) PARTITIONS 2")
        .await;
    f.execute("INSERT INTO items VALUES (22, 'twenty-two')").await;
    f.execute("ALTER TABLE items REMOVE PARTITIONING").await;
    f.execute("INSERT INTO items VALUES (31, 'thirty-one')").await;
    let stop = f.position(File).await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;

    assert_eq!(
        all(&batches, &["id", "label"]),
        [
            "id=1 label=one",
            "id=11 label=eleven",
            "id=21 label=twenty-one",
            "id=22 label=twenty-two",
            "id=31 label=thirty-one"
        ]
    );
}

#[tokio::test]
async fn fails_when_the_binlog_has_columns_a_change_it_did_not_log_added() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, label varchar(20))"]).await;
    let start = f.position(File).await;
    f.execute("INSERT INTO items VALUES (1, 'one')").await;
    // a change kept out of the binlog leaves the earlier rows a column short of the catalog
    f.execute("SET sql_log_bin = 0; ALTER TABLE items ADD COLUMN size int")
        .await;
    let stop = f.position(File).await;

    let err = f.read_err(f.options(&["items"], start, stop)).await;

    assert!(
        err.contains("test.items") && err.contains("2 columns") && err.contains("3"),
        "{err}"
    );
}
