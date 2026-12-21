//! a table's row identity: its primary key, or the unique index InnoDB clusters a table without one on

use cdcx_core::{SnapshotPlanOptions, TableRef};
use cdcx_mysql::{PlanOptions, PositionKind, plan_snapshot};

use crate::fixture::{DATABASE, Fixture, all, identity, rows};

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
async fn fails_on_rows_written_before_a_change_of_the_row_identity_and_reads_across_other_index_changes() {
    let f = Fixture::new(&[
        "CREATE TABLE swapped (id int PRIMARY KEY, code int NOT NULL)",
        "CREATE TABLE indexed (id int PRIMARY KEY, x int, KEY kx (x))",
    ])
    .await;
    let start = f.position(PositionKind::File).await;
    f.execute("INSERT INTO swapped VALUES (1, 10)").await;
    f.execute("ALTER TABLE swapped DROP PRIMARY KEY, ADD PRIMARY KEY (code)")
        .await;
    f.execute("INSERT INTO indexed VALUES (1, 1)").await;
    f.execute("DROP INDEX kx ON indexed").await;
    f.execute("INSERT INTO indexed VALUES (2, 2)").await;
    let stop = f.position(PositionKind::File).await;

    let err = f.read_err(f.options(&["swapped"], start.clone(), stop.clone())).await;
    let (indexed, _) = f.read_all(f.options(&["indexed"], start, stop)).await;

    assert!(
        err.contains("test.swapped") && err.contains("primary key was added or dropped"),
        "{err}"
    );
    assert_eq!(all(&indexed, &["id"]), ["id=1", "id=2"]);
    assert!(indexed.iter().all(|batch| identity(batch.batch()) == ["id"]));
}

#[tokio::test]
async fn fails_on_a_table_whose_unique_indexes_cannot_identify_a_row() {
    let f = Fixture::new(&[
        "CREATE TABLE keyless (x int, z varchar(40) NOT NULL, KEY plain (z), UNIQUE KEY nullable (x), \
         UNIQUE KEY prefix (z(10)))",
    ])
    .await;
    let start = f.position(PositionKind::File).await;

    let read = f.read_err(f.options(&["keyless"], start.clone(), start)).await;
    let options = PlanOptions {
        plan: SnapshotPlanOptions {
            table: TableRef::new(DATABASE, "keyless"),
            chunk_rows: 10,
        },
        timeouts: Default::default(),
    };
    let plan = plan_snapshot(&f.connection, &options).await.unwrap_err().to_string();

    for err in [read, plan] {
        assert!(
            err.contains("test.keyless") && err.contains("no primary key") && err.contains("unique index"),
            "{err}"
        );
    }
}
