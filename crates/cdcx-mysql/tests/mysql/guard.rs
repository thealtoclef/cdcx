use cdcx_mysql::{BinlogFile, MysqlPosition, PositionKind};

use crate::fixture::Fixture;

const GTID_ON: &[&str] = &["--gtid-mode=ON", "--enforce-gtid-consistency=ON"];

/// a server uuid no test server has
const FOREIGN: &str = "3e11fa47-71ca-11e1-9e33-c80aa9429562";

#[tokio::test]
async fn reads_between_two_gtid_sets_and_ends_at_the_stop() {
    let f = Fixture::with_flags(GTID_ON, &["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    let start = f.position(PositionKind::Gtid).await;
    f.execute("INSERT INTO items VALUES (1)").await;
    f.execute("INSERT INTO items VALUES (2)").await;
    let stop = f.position(PositionKind::Gtid).await;
    f.execute("INSERT INTO items VALUES (3)").await;

    let (batches, position) = f.read_all(f.options(&["items"], start, stop.clone())).await;

    assert_eq!(crate::fixture::all(&batches, &["id"]), ["id=1", "id=2"]);
    assert_eq!(position, stop);
}

#[tokio::test]
async fn reads_tagged_gtid_transactions_up_to_the_stop_and_resumes_after_them() {
    let f = Fixture::with_flags(GTID_ON, &["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    let start = f.position(PositionKind::Gtid).await;
    f.execute("SET gtid_next = 'AUTOMATIC:batch'; INSERT INTO items VALUES (1); INSERT INTO items VALUES (2)")
        .await;
    let stop = f.position(PositionKind::Gtid).await;
    f.execute("SET gtid_next = 'AUTOMATIC:batch'; INSERT INTO items VALUES (3)")
        .await;

    let (batches, position) = f.read_all(f.options(&["items"], start, stop.clone())).await;

    assert_eq!(crate::fixture::all(&batches, &["id"]), ["id=1", "id=2"]);
    assert_eq!(position, stop);
}

#[tokio::test]
async fn fails_a_start_naming_transactions_the_server_never_executed() {
    let f = Fixture::with_flags(GTID_ON, &["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    f.execute("INSERT INTO items VALUES (1)").await;
    let stop = f.position(PositionKind::Gtid).await;
    // a position from another history, as from a primary before a failover to a replica that lagged behind it
    let start: MysqlPosition = format!("{stop},{FOREIGN}:1-5").parse().unwrap();

    let err = f.read_err(f.options(&["items"], start, stop)).await;

    assert!(
        err.contains("never executed") && err.contains(&format!("{FOREIGN}:1-5")),
        "{err}"
    );
}

#[tokio::test]
async fn reads_the_transactions_a_start_with_a_gap_has_not_read() {
    let f = Fixture::with_flags(GTID_ON, &["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    f.execute("INSERT INTO items VALUES (1)").await;
    f.execute("INSERT INTO items VALUES (2)").await;
    let stop = f.position(PositionKind::Gtid).await;
    // the start leaves out the first insert
    let start = leave_out(&stop, 1);

    let (batches, position) = f.read_all(f.options(&["items"], start, stop.clone())).await;

    assert_eq!(crate::fixture::all(&batches, &["id"]), ["id=1"]);
    assert_eq!(position, stop);
}

#[tokio::test]
async fn names_the_columns_of_a_gap_transaction_by_the_ddl_the_start_already_holds_after_it() {
    let f = Fixture::with_flags(GTID_ON, &["CREATE TABLE items (id int PRIMARY KEY, label text)"]).await;
    f.execute("INSERT INTO items VALUES (1, 'a')").await;
    f.execute("ALTER TABLE items RENAME COLUMN label TO title").await;
    let stop = f.position(PositionKind::Gtid).await;
    // the start holds the rename but not the insert before it
    let start = leave_out(&stop, 1);

    let (batches, position) = f.read_all(f.options(&["items"], start, stop.clone())).await;

    assert_eq!(crate::fixture::all(&batches, &["id", "label"]), ["id=1 label=a"]);
    assert_eq!(position, stop);
}

#[tokio::test]
async fn reads_the_ddl_a_start_holds_in_a_later_binlog_file_than_its_gap() {
    let f = Fixture::with_flags(GTID_ON, &["CREATE TABLE items (id int PRIMARY KEY, label text)"]).await;
    f.execute("INSERT INTO items VALUES (1, 'a')").await;
    f.execute("FLUSH BINARY LOGS").await;
    f.execute("INSERT INTO items VALUES (2, 'b')").await;
    f.execute("ALTER TABLE items RENAME COLUMN label TO title").await;
    let stop = f.position(PositionKind::Gtid).await;
    // the start holds the second insert and the rename, in the next file, but not the first insert
    let start = leave_out(&stop, 2);

    let (batches, position) = f.read_all(f.options(&["items"], start, stop.clone())).await;

    assert_eq!(crate::fixture::all(&batches, &["id", "label"]), ["id=1 label=a"]);
    assert_eq!(position, stop);
}

/// The server's set, `uuid:1-n` from a server that wrote it alone, without transaction `n - back`.
fn leave_out(set: &MysqlPosition, back: u64) -> MysqlPosition {
    let (uuid, interval) = set
        .to_string()
        .rsplit_once(':')
        .map(|(a, b)| (a.to_owned(), b.to_owned()))
        .unwrap();
    let last: u64 = interval.split_once('-').unwrap().1.parse().unwrap();
    let gap = last - back;
    let after = match gap == last {
        true => String::new(),
        false => format!(":{}-{last}", gap + 1),
    };
    format!("{uuid}:1-{}{after}", gap - 1).parse().unwrap()
}

#[tokio::test]
async fn fails_a_gtid_read_on_a_server_without_gtids() {
    let f = Fixture::with_flags(&["--gtid-mode=OFF"], &["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    let start: MysqlPosition = "gtid:".parse().unwrap();

    let err = f.read_err(f.options(&["items"], start.clone(), start)).await;

    assert!(err.contains("gtid_mode") && err.contains("OFF"), "{err}");
}

#[tokio::test]
async fn rejects_positions_of_different_kinds_or_out_of_order() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    let file = f.position(PositionKind::File).await;
    let gtid: MysqlPosition = "gtid:".parse().unwrap();
    f.execute("INSERT INTO items VALUES (1)").await;
    let later = f.position(PositionKind::File).await;

    let kinds = f.read_err(f.options(&["items"], file.clone(), gtid)).await;
    let order = f.read_err(f.options(&["items"], later, file)).await;

    assert!(kinds.contains("different kinds"), "{kinds}");
    assert!(order.contains("after") || order.contains("range"), "{order}");
}

#[tokio::test]
async fn fails_a_stop_past_the_servers_binlog() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    let start = f.position(PositionKind::File).await;
    let MysqlPosition::File(BinlogFile { file, offset }) = start.clone() else {
        unreachable!()
    };
    let stop = MysqlPosition::File(BinlogFile {
        file,
        offset: offset + 1_000_000,
    });

    let err = f.read_err(f.options(&["items"], start, stop)).await;

    assert!(err.contains("past the server's current binlog position"), "{err}");
}

#[tokio::test]
async fn fails_a_start_the_server_purged() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    let start = f.position(PositionKind::File).await;
    f.execute("FLUSH BINARY LOGS").await;
    let stop = f.position(PositionKind::File).await;
    let MysqlPosition::File(BinlogFile { file, .. }) = &stop else {
        unreachable!()
    };
    f.execute(&format!("PURGE BINARY LOGS TO '{file}'")).await;

    let err = f.read_err(f.options(&["items"], start, stop)).await;

    assert!(err.contains("no longer in the binlog"), "{err}");
}

#[tokio::test]
async fn fails_on_a_server_writing_minimal_row_images() {
    let f = Fixture::with_flags(
        &["--binlog-row-image=MINIMAL"],
        &["CREATE TABLE items (id int PRIMARY KEY)"],
    )
    .await;
    let start: MysqlPosition = "file:binlog.000002:4".parse().unwrap();

    let err = f.read_err(f.options(&["items"], start.clone(), start)).await;

    assert!(err.contains("binlog_row_image") && err.contains("MINIMAL"), "{err}");
}

#[tokio::test]
async fn fails_on_a_missing_table_or_one_without_a_primary_key() {
    let f = Fixture::new(&["CREATE TABLE keyless (id int)"]).await;
    let start = f.position(PositionKind::File).await;

    let missing = f.read_err(f.options(&["missing"], start.clone(), start.clone())).await;
    let keyless = f.read_err(f.options(&["keyless"], start.clone(), start)).await;

    assert!(missing.contains("test.missing"), "{missing}");
    assert!(
        keyless.contains("test.keyless") && keyless.contains("primary key"),
        "{keyless}"
    );
}

#[tokio::test]
async fn reads_nothing_between_equal_positions_and_ends_where_it_started() {
    let f = Fixture::with_flags(GTID_ON, &["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    f.execute("INSERT INTO items VALUES (1)").await;

    for kind in [PositionKind::File, PositionKind::Gtid] {
        let at = f.position(kind).await;
        let (batches, position) = f.read_all(f.options(&["items"], at.clone(), at.clone())).await;

        assert!(batches.is_empty(), "{kind:?}: {} batches", batches.len());
        assert_eq!(position, at, "{kind:?}");
    }
}

#[tokio::test]
async fn reads_by_gtid_set_across_ddl_under_the_columns_each_row_had() {
    let f = Fixture::with_flags(GTID_ON, &["CREATE TABLE items (id int PRIMARY KEY, label varchar(20))"]).await;
    let start = f.position(PositionKind::Gtid).await;
    f.execute("INSERT INTO items VALUES (1, 'one')").await;
    f.execute("ALTER TABLE items ADD COLUMN size int AFTER id").await;
    f.execute("INSERT INTO items VALUES (2, 20, 'two')").await;
    let stop = f.position(PositionKind::Gtid).await;

    let (batches, position) = f.read_all(f.options(&["items"], start, stop.clone())).await;

    assert_eq!(
        crate::fixture::all(&batches, &["id", "label"]),
        ["id=1 label=one", "id=2 label=two"]
    );
    assert_eq!(crate::fixture::rows(batches[1].batch(), &["size"]), ["size=20"]);
    assert_eq!(position, stop);
}
