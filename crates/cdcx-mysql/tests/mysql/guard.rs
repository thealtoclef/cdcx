use cdcx_mysql::{
    BinlogHealthOptions, Error, MysqlPosition, PositionKind, PositionOptions, binlog_health, current_position,
};
use mysql_async::prelude::Queryable;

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
    // GTID tags arrived in 8.3, so an older server never writes one
    if f.server_version().await < (8, 3, 0) {
        return;
    }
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
    let MysqlPosition::File(mut stop) = start.clone() else {
        unreachable!()
    };
    stop.file.offset += 1_000_000;
    let stop = MysqlPosition::File(stop);

    let err = f.read_err(f.options(&["items"], start, stop)).await;

    assert!(err.contains("past the server's current binlog position"), "{err}");
}

#[tokio::test]
async fn fails_a_start_the_server_purged() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    let start = f.position(PositionKind::File).await;
    f.execute("FLUSH BINARY LOGS").await;
    let stop = f.position(PositionKind::File).await;
    let MysqlPosition::File(file) = &stop else {
        unreachable!()
    };
    f.execute(&format!("PURGE BINARY LOGS TO '{}'", file.file.file)).await;

    let err = f.read_err(f.options(&["items"], start, stop)).await;

    assert!(err.contains("no longer in the binlog"), "{err}");
}

#[tokio::test]
async fn rejects_a_foreign_file_checkpoint_even_with_identical_file_coordinates() {
    let ddl = ["CREATE TABLE items (id int PRIMARY KEY)"];
    let (local, foreign) = tokio::join!(Fixture::new(&ddl), Fixture::new(&ddl));
    let current = local.position(PositionKind::File).await;
    let MysqlPosition::File(local_file) = &current else {
        unreachable!()
    };
    let MysqlPosition::File(mut foreign_file) = foreign.position(PositionKind::File).await else {
        unreachable!()
    };
    assert_ne!(foreign_file.server_uuid, local_file.server_uuid);
    // Make the foreign checkpoint indistinguishable from the local one if a read ignores the UUID.
    foreign_file.file.clone_from(&local_file.file);
    let foreign_checkpoint = MysqlPosition::File(foreign_file.clone());

    for stop in [current.clone(), foreign_checkpoint.clone()] {
        let error = local
            .read_err(local.options(&["items"], foreign_checkpoint.clone(), stop))
            .await;
        assert!(
            error.contains(&local_file.server_uuid) && error.contains(&foreign_file.server_uuid),
            "{error}"
        );
    }

    let err = binlog_health(
        &local.connection,
        &BinlogHealthOptions {
            position: foreign_checkpoint,
            replica: false,
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::ServerUuidMismatch { .. }), "{err}");
}

#[tokio::test]
async fn rejects_a_configured_replica_that_does_not_log_applied_changes() {
    let f = Fixture::with_flags(
        &["--log-replica-updates=OFF"],
        &["CREATE TABLE items (id int PRIMARY KEY)"],
    )
    .await;
    let at = f.position(PositionKind::File).await;
    let mut options = f.options(&["items"], at.clone(), at.clone());
    options.replica = true;
    let error = f.read_err(options).await;
    assert!(error.contains("log_replica_updates"), "{error}");

    let err = current_position(
        &f.connection,
        PositionOptions {
            kind: PositionKind::File,
            replica: true,
        },
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&err, Error::ServerSetting { setting, .. } if setting == "log_replica_updates"),
        "{err}"
    );

    let err = binlog_health(
        &f.connection,
        &BinlogHealthOptions {
            position: at,
            replica: true,
        },
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&err, Error::ServerSetting { setting, .. } if setting == "log_replica_updates"),
        "{err}"
    );
    assert_eq!(
        f.query_column("SELECT IF(@@GLOBAL.log_replica_updates, 'ON', 'OFF')")
            .await,
        ["OFF"]
    );
}

#[tokio::test]
async fn fails_a_file_checkpoint_after_the_binlog_was_reset_on_the_same_server() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    f.execute("FLUSH BINARY LOGS").await;
    let start = f.position(PositionKind::File).await;
    let MysqlPosition::File(saved) = &start else {
        unreachable!()
    };
    f.execute("INSERT INTO items VALUES (1)").await;
    let stop = f.position(PositionKind::File).await;
    f.reset_binlog().await;
    let opts = mysql_async::Opts::from_url(&f.connection).unwrap();
    let mut conn = mysql_async::Conn::new(opts).await.unwrap();
    let files: Vec<String> = conn
        .query_map("SHOW BINARY LOGS", |row: mysql_async::Row| row.get(0).unwrap())
        .await
        .unwrap();
    conn.disconnect().await.unwrap();
    assert!(
        !files.contains(&saved.file.file),
        "the saved file still exists: {files:?}"
    );

    let error = f.read_err(f.options(&["items"], start, stop)).await;

    assert!(error.contains("past the available binlog data"), "{error}");
}

#[tokio::test]
async fn rejects_a_reset_gtid_checkpoint_until_its_gtid_is_reissued_to_a_different_transaction() {
    let f = Fixture::with_flags(GTID_ON, &["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    // both inserts are the first transaction after a reset
    f.reset_binlog().await;
    f.execute("INSERT INTO items VALUES (1)").await;
    let saved = f.position(PositionKind::Gtid).await;
    f.reset_binlog().await;
    let probe = BinlogHealthOptions {
        position: saved.clone(),
        replica: false,
    };
    let err = binlog_health(&f.connection, &probe).await.unwrap_err();
    assert!(matches!(err, Error::StartNotExecuted { .. }), "{err}");

    f.execute("INSERT INTO items VALUES (2)").await;
    assert_eq!(f.position(PositionKind::Gtid).await, saved);
    f.execute("INSERT INTO items VALUES (3)").await;
    let stop = f.position(PositionKind::Gtid).await;

    // the saved GTID now names the transaction inserting id=2, so resuming from it skips that row
    let (batches, position) = f.read_all(f.options(&["items"], saved, stop.clone())).await;
    assert_eq!(crate::fixture::all(&batches, &["id"]), ["id=3"]);
    assert_eq!(position, stop);
}

#[tokio::test]
async fn reads_the_events_of_a_file_the_server_recreated_after_a_reset() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    // the server numbers its files from the first one again after a reset, so the checkpoint sits in the
    // file the next reset recreates
    f.reset_binlog().await;
    let start = f.position(PositionKind::File).await;
    f.execute("INSERT INTO items VALUES (1)").await;
    let stop = f.position(PositionKind::File).await;
    f.reset_binlog().await;
    // the recreated file grows past the checkpoint's end, so the saved coordinates name another event
    let values = (2..200).map(|id| format!("({id})")).collect::<Vec<_>>().join(",");
    f.execute(&format!("INSERT INTO items VALUES {values}")).await;

    let (batches, _) = f.read_all(f.options(&["items"], start, stop)).await;

    // the read yields the recreated file's events, not the ones the checkpoint named: the server's uuid
    // cannot tell a reset from a rotation, so a caller that reset the binlog has to snapshot again
    let ids = crate::fixture::all(&batches, &["id"]);
    assert!(!ids.is_empty(), "the read yields the recreated file's rows");
    assert!(
        ids.iter().all(|id| id != "id=1"),
        "the row written before the reset is not in the recreated file: {ids:?}"
    );
}

#[tokio::test]
async fn measures_file_backlog_across_rotations_and_rejects_unavailable_offsets() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    let start = f.position(PositionKind::File).await;
    let MysqlPosition::File(file) = &start else {
        unreachable!()
    };
    let mut probe = BinlogHealthOptions {
        position: start.clone(),
        replica: false,
    };
    assert_eq!(
        binlog_health(&f.connection, &probe).await.unwrap().backlog_bytes,
        Some(0)
    );

    f.execute("INSERT INTO items VALUES (1); FLUSH BINARY LOGS; INSERT INTO items VALUES (2)")
        .await;
    let MysqlPosition::File(end) = f.position(PositionKind::File).await else {
        unreachable!()
    };
    assert_ne!(file.file.file, end.file.file);
    let old_size = f.binlog_size(&file.file.file).await;
    let expected = old_size - file.file.offset + end.file.offset;
    assert_eq!(
        binlog_health(&f.connection, &probe).await.unwrap().backlog_bytes,
        Some(expected)
    );

    let mut ahead = file.clone();
    ahead.file.offset = old_size + 1;
    probe.position = MysqlPosition::File(ahead);
    let err = binlog_health(&f.connection, &probe).await.unwrap_err();
    assert!(matches!(err, Error::StartAhead { .. }), "{err}");

    f.execute(&format!("PURGE BINARY LOGS TO '{}'", end.file.file)).await;
    probe.position = start;
    let err = binlog_health(&f.connection, &probe).await.unwrap_err();
    assert!(matches!(err, Error::StartPurged { .. }), "{err}");
}

#[tokio::test]
async fn validates_gtid_health_without_claiming_a_byte_backlog() {
    let f = Fixture::with_flags(GTID_ON, &["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    let start = f.position(PositionKind::Gtid).await;
    let mut probe = BinlogHealthOptions {
        position: start.clone(),
        replica: false,
    };
    f.execute("INSERT INTO items VALUES (1)").await;
    let executed = f.position(PositionKind::Gtid).await;
    assert_eq!(binlog_health(&f.connection, &probe).await.unwrap().backlog_bytes, None);

    probe.position = format!("{executed},{FOREIGN}:1").parse().unwrap();
    let err = binlog_health(&f.connection, &probe).await.unwrap_err();
    assert!(matches!(err, Error::StartNotExecuted { .. }), "{err}");

    f.execute("FLUSH BINARY LOGS").await;
    let MysqlPosition::File(file) = f.position(PositionKind::File).await else {
        unreachable!()
    };
    f.execute(&format!("PURGE BINARY LOGS TO '{}'", file.file.file)).await;
    probe.position = start;
    let err = binlog_health(&f.connection, &probe).await.unwrap_err();
    assert!(matches!(err, Error::StartPurged { .. }), "{err}");
    probe.position = executed;
    assert_eq!(binlog_health(&f.connection, &probe).await.unwrap().backlog_bytes, None);
}

#[tokio::test]
async fn fails_on_a_server_writing_minimal_row_images() {
    let f = Fixture::with_flags(
        &["--binlog-row-image=MINIMAL"],
        &["CREATE TABLE items (id int PRIMARY KEY)"],
    )
    .await;
    let uuid = f.query_column("SELECT @@GLOBAL.server_uuid").await;
    let start: MysqlPosition = format!("file:{}:binlog.000002:4", uuid[0]).parse().unwrap();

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
