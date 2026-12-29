//! a table's row identity: its primary key, or the unique index InnoDB clusters a table without one on

use cdcx_mysql::PositionKind;

use crate::fixture::{Fixture, all, identity, rows};

#[tokio::test]
async fn reads_a_table_without_a_primary_key_by_the_unique_index_innodb_clusters_it_on() {
    // a unique index on a nullable column, on a column prefix or on an expression cannot identify a row
    let f = Fixture::new(&[
        "CREATE TABLE no_pk (x int, y int NOT NULL, z varchar(40) NOT NULL, w int NOT NULL, label text, \
         KEY plain (w), UNIQUE KEY nullable (x), UNIQUE KEY prefix (z(10)), UNIQUE KEY by_expression ((w + 1)), \
         UNIQUE KEY first (y, w), UNIQUE KEY second (w))",
        "INSERT INTO no_pk VALUES (1, 1, 'a', 10, 'a'), (2, 2, 'b', 20, 'b')",
    ])
    .await;
    let clustered = f
        .query_column(
            "SELECT i.NAME FROM information_schema.INNODB_INDEXES i JOIN information_schema.INNODB_TABLES t \
             ON t.TABLE_ID = i.TABLE_ID WHERE t.NAME = 'test/no_pk' AND i.TYPE & 1",
        )
        .await;
    let chunks = f.plan("no_pk", 1).await;
    let snapshot = f.snapshot("no_pk", 10).await;
    let start = f.position(PositionKind::File).await;
    f.execute("UPDATE no_pk SET y = 3 WHERE y = 1").await;
    f.execute("UPDATE no_pk SET label = 'c' WHERE y = 2").await;
    f.execute("DELETE FROM no_pk WHERE y = 2").await;
    let stop = f.position(PositionKind::File).await;

    let (changes, _) = f.read_all(f.options(&["no_pk"], start, stop)).await;

    assert_eq!(clustered, ["first"]);
    assert!(chunks.iter().all(|chunk| chunk.key == ["y", "w"]), "{chunks:?}");
    assert_eq!(chunks.len(), 2, "{chunks:?}");
    assert!(snapshot.iter().all(|batch| identity(batch.batch()) == ["y", "w"]));
    assert!(changes.iter().all(|batch| identity(batch.batch()) == ["y", "w"]));
    // a changed identity moves the row: the old one is gone
    assert_eq!(
        all(&changes, &["y", "label", "_cdc_op"]),
        [
            "y=1 label=a _cdc_op=delete",
            "y=3 label=a _cdc_op=update",
            "y=2 label=c _cdc_op=update",
            "y=2 label=c _cdc_op=delete",
        ]
    );
}

#[tokio::test]
async fn reads_a_table_by_the_invisible_primary_key_mysql_generated_for_it() {
    let f = Fixture::new(&["SET sql_generate_invisible_primary_key = ON; CREATE TABLE gipk (label text)"]).await;
    f.execute("INSERT INTO gipk VALUES ('a')").await;
    let snapshot = f.snapshot("gipk", 10).await;
    let start = f.position(PositionKind::File).await;
    f.execute("INSERT INTO gipk VALUES ('b')").await;
    let stop = f.position(PositionKind::File).await;

    let (changes, _) = f.read_all(f.options(&["gipk"], start, stop)).await;

    assert_eq!(identity(snapshot[0].batch()), ["my_row_id"]);
    assert_eq!(
        rows(snapshot[0].batch(), &["my_row_id", "label"]),
        ["my_row_id=1 label=a"]
    );
    assert_eq!(identity(changes[0].batch()), ["my_row_id"]);
    assert_eq!(all(&changes, &["my_row_id", "label"]), ["my_row_id=2 label=b"]);
}

#[tokio::test]
async fn reads_a_primary_key_on_a_column_prefix_and_skips_a_unique_index_on_a_virtual_column() {
    let f = Fixture::new(&[
        "CREATE TABLE prefixed (code varchar(64) NOT NULL, other int NOT NULL, PRIMARY KEY (code(16)), \
         UNIQUE KEY u (other))",
        "INSERT INTO prefixed VALUES ('a', 1)",
        "CREATE TABLE computed (a int NOT NULL, c int AS (a + 1) VIRTUAL NOT NULL, b int NOT NULL, \
         UNIQUE KEY uc (c), UNIQUE KEY ub (b))",
        "INSERT INTO computed (a, b) VALUES (1, 2)",
    ])
    .await;
    let clustered = f
        .query_column(
            "SELECT i.NAME FROM information_schema.INNODB_INDEXES i JOIN information_schema.INNODB_TABLES t \
             ON t.TABLE_ID = i.TABLE_ID WHERE t.NAME = 'test/computed' AND i.TYPE & 1",
        )
        .await;

    let prefixed = f.snapshot("prefixed", 10).await;
    let computed = f.snapshot("computed", 10).await;

    assert_eq!(identity(prefixed[0].batch()), ["code"]);
    assert_eq!(clustered, ["ub"]);
    assert_eq!(identity(computed[0].batch()), ["b"]);
}

#[tokio::test]
async fn reads_rows_written_before_a_change_of_the_row_identity_without_one_and_reads_across_other_index_changes() {
    let f = Fixture::new(&[
        "CREATE TABLE swapped (id int PRIMARY KEY, code int NOT NULL)",
        "CREATE TABLE indexed (id int PRIMARY KEY, x int, KEY kx (x))",
    ])
    .await;
    let start = f.position(PositionKind::File).await;
    f.execute("INSERT INTO swapped VALUES (1, 10)").await;
    f.execute("UPDATE swapped SET code = 11").await;
    f.execute("ALTER TABLE swapped DROP PRIMARY KEY, ADD PRIMARY KEY (code)")
        .await;
    f.execute("INSERT INTO swapped VALUES (2, 20)").await;
    f.execute("INSERT INTO indexed VALUES (1, 1)").await;
    f.execute("DROP INDEX kx ON indexed").await;
    f.execute("INSERT INTO indexed VALUES (2, 2)").await;
    let stop = f.position(PositionKind::File).await;

    let (swapped, _) = f.read_all(f.options(&["swapped"], start.clone(), stop.clone())).await;
    let (indexed, _) = f.read_all(f.options(&["indexed"], start, stop)).await;

    // which columns identified a row before the primary key changed is unknown, so those rows carry none, and an
    // update yields the old row's delete
    assert_eq!(
        swapped.iter().map(|batch| identity(batch.batch())).collect::<Vec<_>>(),
        [Vec::<String>::new(), vec!["code".to_owned()]]
    );
    assert_eq!(
        all(&swapped, &["id", "code", "_cdc_op"]),
        [
            "id=1 code=10 _cdc_op=insert",
            "id=1 code=10 _cdc_op=delete",
            "id=1 code=11 _cdc_op=update",
            "id=2 code=20 _cdc_op=insert",
        ]
    );
    assert_eq!(all(&indexed, &["id"]), ["id=1", "id=2"]);
    assert!(indexed.iter().all(|batch| identity(batch.batch()) == ["id"]));
}

#[tokio::test]
async fn reads_a_table_whose_unique_indexes_cannot_identify_a_row_as_rows_without_an_identity() {
    let f = Fixture::new(&[
        "CREATE TABLE keyless (x int, z varchar(40) NOT NULL, KEY plain (z), UNIQUE KEY nullable (x), \
         UNIQUE KEY prefix (z(10)))",
        "INSERT INTO keyless VALUES (1, 'a'), (NULL, 'b')",
    ])
    .await;
    let start = f.position(PositionKind::File).await;
    f.execute("INSERT INTO keyless VALUES (NULL, 'c')").await;
    f.execute("UPDATE keyless SET z = 'd' WHERE z = 'c'").await;
    f.execute("DELETE FROM keyless WHERE z = 'a'").await;
    let stop = f.position(PositionKind::File).await;

    let (changes, _) = f.read_all(f.options(&["keyless"], start, stop)).await;
    let snapshot = f.snapshot("keyless", 10).await;

    assert!(changes.iter().all(|batch| identity(batch.batch()).is_empty()));
    // nothing matches an update to the row it changed, so it yields the old row's delete
    assert_eq!(
        all(&changes, &["x", "z", "_cdc_op"]),
        [
            "x=NULL z=c _cdc_op=insert",
            "x=NULL z=c _cdc_op=delete",
            "x=NULL z=d _cdc_op=update",
            "x=1 z=a _cdc_op=delete",
        ]
    );
    let mut rows: Vec<String> = snapshot
        .iter()
        .flat_map(|batch| rows(batch.batch(), &["x", "z"]))
        .collect();
    rows.sort();
    assert_eq!(rows, ["x=NULL z=b", "x=NULL z=d"]);
    assert!(snapshot.iter().all(|batch| identity(batch.batch()).is_empty()));
}
