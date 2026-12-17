use cdcx_mysql::{BinlogFile, MysqlPosition, PositionKind};

use crate::fixture::{Fixture, all};

const GTID_ON: &[&str] = &["--gtid-mode=ON", "--enforce-gtid-consistency=ON"];

#[tokio::test]
async fn reads_a_two_phase_xa_transaction_at_its_commit_and_drops_a_rolled_back_one() {
    let f = Fixture::with_flags(
        GTID_ON,
        &[
            "CREATE TABLE items (id int PRIMARY KEY)",
            "CREATE TABLE other (id int PRIMARY KEY)",
        ],
    )
    .await;
    for kind in [PositionKind::File, PositionKind::Gtid] {
        f.execute("DELETE FROM items").await;
        let start = f.position(kind).await;
        f.execute("INSERT INTO items VALUES (1)").await;
        f.execute("XA START 'a'; INSERT INTO items VALUES (2); XA END 'a'; XA PREPARE 'a'")
            .await;
        f.execute("INSERT INTO items VALUES (3)").await;
        f.execute("XA COMMIT 'a'").await;
        f.execute("XA START 'b'; INSERT INTO items VALUES (4); XA END 'b'; XA PREPARE 'b'; XA ROLLBACK 'b'")
            .await;
        f.execute("XA START 'c'; INSERT INTO other VALUES (1); XA END 'c'; XA PREPARE 'c'; XA COMMIT 'c'")
            .await;
        f.execute("INSERT INTO items VALUES (5)").await;
        let stop = f.position(kind).await;

        let (batches, position) = f.read_all(f.options(&["items"], start, stop.clone())).await;

        assert_eq!(all(&batches, &["id"]), ["id=1", "id=3", "id=2", "id=5"], "{kind:?}");
        assert_eq!(position, stop, "{kind:?}");
        f.execute("DELETE FROM other").await;
    }
}

#[tokio::test]
async fn resumes_before_an_undecided_prepare_and_reads_its_rows_at_the_commit_in_the_next_read() {
    let f = Fixture::with_flags(GTID_ON, &["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    for (kind, again) in [(PositionKind::File, vec!["id=3"]), (PositionKind::Gtid, vec![])] {
        f.execute("DELETE FROM items").await;
        let start = f.position(kind).await;
        f.execute("INSERT INTO items VALUES (1)").await;
        f.execute("XA START 'a'; INSERT INTO items VALUES (2); XA END 'a'; XA PREPARE 'a'")
            .await;
        f.execute("INSERT INTO items VALUES (3)").await;
        let first_stop = f.position(kind).await;
        f.execute("XA COMMIT 'a'").await;
        f.execute("INSERT INTO items VALUES (4)").await;
        let stop = f.position(kind).await;

        let (first, resume) = f.read_all(f.options(&["items"], start, first_stop.clone())).await;
        let (second, position) = f.read_all(f.options(&["items"], resume.clone(), stop.clone())).await;

        assert_eq!(all(&first, &["id"]), ["id=1", "id=3"], "{kind:?}");
        assert!(resume < first_stop, "{kind:?}: {resume} is not before {first_stop}");
        // by file position the read resumes at the prepare and reads again what followed it; by GTID set it reads
        // only the prepare again
        let mut expected = again.clone();
        expected.extend(["id=2", "id=4"]);
        assert_eq!(all(&second, &["id"]), expected, "{kind:?}");
        assert_eq!(position, stop, "{kind:?}");
    }
}

#[tokio::test]
async fn resumes_before_the_prepare_from_a_batch_flushed_among_the_rows_its_commit_yields() {
    let f = Fixture::with_flags(GTID_ON, &["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    for kind in [PositionKind::File, PositionKind::Gtid] {
        f.execute("DELETE FROM items").await;
        let start = f.position(kind).await;
        f.execute("XA START 'a'; INSERT INTO items VALUES (1), (2); XA END 'a'; XA PREPARE 'a'")
            .await;
        f.execute("XA COMMIT 'a'").await;
        let stop = f.position(kind).await;
        let mut options = f.options(&["items"], start.clone(), stop.clone());
        options.batch_rows = 1;

        let (batches, position) = f.read_all(options).await;
        let positions: Vec<&MysqlPosition> = batches.iter().map(|batch| batch.position()).collect();

        assert_eq!(all(&batches, &["id"]), ["id=1", "id=2"], "{kind:?}");
        // the commit is not over until its last row, so a read from either batch receives the prepare again
        assert_eq!(positions, [&start; 2], "{kind:?}");
        assert_eq!(position, stop, "{kind:?}");
    }
}

#[tokio::test]
async fn drops_an_undecided_prepare_that_the_next_read_sees_rolled_back() {
    let f = Fixture::with_flags(GTID_ON, &["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    for kind in [PositionKind::File, PositionKind::Gtid] {
        f.execute("DELETE FROM items").await;
        let start = f.position(kind).await;
        f.execute("XA START 'a'; INSERT INTO items VALUES (2); XA END 'a'; XA PREPARE 'a'")
            .await;
        let first_stop = f.position(kind).await;
        f.execute("XA ROLLBACK 'a'").await;
        f.execute("INSERT INTO items VALUES (3)").await;
        let stop = f.position(kind).await;

        let (first, resume) = f.read_all(f.options(&["items"], start, first_stop)).await;
        let (second, position) = f.read_all(f.options(&["items"], resume, stop.clone())).await;

        assert!(first.is_empty(), "{kind:?}");
        assert_eq!(all(&second, &["id"]), ["id=3"], "{kind:?}");
        assert_eq!(position, stop, "{kind:?}");
    }
}

#[tokio::test]
async fn reads_a_commit_whose_prepare_is_before_a_start_taken_while_it_was_undecided() {
    let f = Fixture::with_flags(GTID_ON, &["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    for (kind, again) in [(PositionKind::File, vec!["id=9"]), (PositionKind::Gtid, vec![])] {
        f.execute("DELETE FROM items").await;
        f.execute("XA START 'a'; INSERT INTO items VALUES (2); XA END 'a'; XA PREPARE 'a'")
            .await;
        f.execute("INSERT INTO items VALUES (9)").await;
        // a start read from the server while the transaction is prepared, as before a snapshot
        let start = f.position(kind).await;
        f.execute("XA COMMIT 'a'").await;
        f.execute("INSERT INTO items VALUES (3)").await;
        let stop = f.position(kind).await;

        let (batches, position) = f.read_all(f.options(&["items"], start, stop.clone())).await;

        let mut expected = again.clone();
        expected.extend(["id=2", "id=3"]);
        assert_eq!(all(&batches, &["id"]), expected, "{kind:?}");
        assert_eq!(position, stop, "{kind:?}");
    }
}

#[tokio::test]
async fn fails_on_a_commit_whose_prepare_before_the_start_the_server_purged() {
    let f = Fixture::with_flags(GTID_ON, &["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    f.execute("XA START 'a'; INSERT INTO items VALUES (2); XA END 'a'; XA PREPARE 'a'")
        .await;
    f.execute("FLUSH BINARY LOGS").await;
    let start = f.position(PositionKind::File).await;
    let MysqlPosition::File(BinlogFile { file, .. }) = &start else {
        unreachable!()
    };
    f.execute(&format!("PURGE BINARY LOGS TO '{file}'")).await;
    f.execute("XA COMMIT 'a'").await;
    let stop = f.position(PositionKind::File).await;

    let err = f.read_err(f.options(&["items"], start, stop)).await;

    assert!(err.contains("X'61',X'',1") && err.contains("prepare"), "{err}");
}

#[tokio::test]
async fn fails_when_the_rows_held_for_undecided_xa_transactions_pass_batch_bytes() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, label text)"]).await;
    let start = f.position(PositionKind::File).await;
    f.execute("XA START 'a'; INSERT INTO items VALUES (1, REPEAT('x', 600)); XA END 'a'; XA PREPARE 'a'")
        .await;
    f.execute("XA START 'b'; INSERT INTO items VALUES (2, REPEAT('y', 600)); XA END 'b'; XA PREPARE 'b'")
        .await;
    f.execute("XA COMMIT 'a'; XA COMMIT 'b'").await;
    let stop = f.position(PositionKind::File).await;
    let mut options = f.options(&["items"], start, stop);
    options.batch_bytes = 1000;

    let err = f.read_err(options).await;

    assert!(err.contains("X'62',X'',1") && err.contains("batch_bytes"), "{err}");
}

#[tokio::test]
async fn reads_one_phase_xa_transactions_of_a_requested_table_in_order_and_resumes_after_them() {
    let f = Fixture::with_flags(GTID_ON, &["CREATE TABLE items (id int PRIMARY KEY, label text)"]).await;
    for kind in [PositionKind::File, PositionKind::Gtid] {
        f.execute("DELETE FROM items").await;
        let start = f.position(kind).await;
        f.execute("INSERT INTO items VALUES (1, 'a')").await;
        let before = f.position(kind).await;
        f.execute(
            "XA START 'one'; INSERT INTO items VALUES (2, 'b'), (3, 'c'); UPDATE items SET label = 'd' WHERE id = 1; \
             XA END 'one'; XA COMMIT 'one' ONE PHASE",
        )
        .await;
        let middle = f.position(kind).await;
        f.execute("INSERT INTO items VALUES (4, 'e')").await;
        let stop = f.position(kind).await;
        let mut options = f.options(&["items"], start, stop.clone());
        options.batch_rows = 1;

        let (batches, position) = f.read_all(options).await;
        let positions: Vec<&MysqlPosition> = batches.iter().map(|batch| batch.position()).collect();

        assert_eq!(
            all(&batches, &["id", "label", "_cdc_op"]),
            [
                "id=1 label=a _cdc_op=insert",
                "id=2 label=b _cdc_op=insert",
                "id=3 label=c _cdc_op=insert",
                "id=1 label=d _cdc_op=update",
                "id=4 label=e _cdc_op=insert",
            ],
            "{kind:?}"
        );
        // a batch resumes from before the transaction it holds rows of, so the XA transaction is read again whole
        assert_eq!(positions[1..4], [&before; 3], "{kind:?}");
        assert_eq!(positions[4], &middle, "{kind:?}");
        assert_eq!(position, stop, "{kind:?}");
    }
}

#[tokio::test]
async fn fails_on_a_one_phase_xa_transaction_holding_more_than_batch_bytes_of_a_requested_table() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY, label text)"]).await;
    let start = f.position(PositionKind::File).await;
    f.execute(
        "XA START 'big'; INSERT INTO items VALUES (1, REPEAT('x', 600)), (2, REPEAT('y', 600)); XA END 'big'; \
         XA COMMIT 'big' ONE PHASE",
    )
    .await;
    let stop = f.position(PositionKind::File).await;
    let mut options = f.options(&["items"], start, stop);
    options.batch_bytes = 1000;

    let err = f.read_err(options).await;

    assert!(err.contains("XA transaction") && err.contains("batch_bytes"), "{err}");
}

#[tokio::test]
async fn fails_on_an_xa_prepare_event_without_its_xa_start() {
    let f = Fixture::new(&["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    f.execute("XA START 'one'; INSERT INTO items VALUES (1); XA END 'one'; XA COMMIT 'one' ONE PHASE")
        .await;
    let stop = f.position(PositionKind::File).await;
    let MysqlPosition::File(BinlogFile { file, .. }) = &stop else {
        unreachable!()
    };
    let (offset, _) = f
        .binlog_events(file)
        .await
        .into_iter()
        .find(|(_, info)| info.starts_with("XA END"))
        .unwrap();
    // a start inside the transaction, as no position cdcx returns is
    let start = MysqlPosition::File(BinlogFile {
        file: file.clone(),
        offset,
    });

    let err = f.read_err(f.options(&["items"], start, stop)).await;

    assert!(err.contains("XA prepare event without its XA START"), "{err}");
}
