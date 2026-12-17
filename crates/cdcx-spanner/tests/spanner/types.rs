use crate::fixture::{Fixture, STREAM_DDL, all};

const TYPED: &str = "CREATE TABLE typed (id INT64 NOT NULL, flag BOOL, small FLOAT32, real FLOAT64, amount NUMERIC, \
                     label STRING(MAX), doc JSON, raw BYTES(MAX), day DATE, stamp TIMESTAMP, uid UUID, \
                     counts ARRAY<INT64>, tags ARRAY<STRING(MAX)>, doubled INT64 AS (id * 2) STORED) PRIMARY KEY (id)";
const COLUMNS: [&str; 13] = [
    "id", "flag", "small", "real", "amount", "label", "doc", "raw", "day", "stamp", "uid", "counts", "tags",
];
const ROW: &str = "INSERT INTO typed (id, flag, small, real, amount, label, doc, raw, day, stamp, uid, counts, tags) \
                   VALUES (1, true, 1.5, -2.25, NUMERIC '12345.000000001', 'héllo', JSON '{\"k\": [1, 2]}', \
                   b'\\x00\\xff', DATE '2024-02-29', TIMESTAMP '2024-01-02T03:04:05.123456789Z', \
                   CAST('0193e43c-27a1-7c1e-9b2b-1f5a6b7c8d9e' AS UUID), [1, 2, 3], ['a', 'b'])";
const EXPECTED: &str = "id=1 flag=true small=1.5 real=-2.25 amount=12345.000000001 label=héllo doc={\"k\":[1,2]} \
                        raw=00ff day=2024-02-29 stamp=2024-01-02T03:04:05.123456 \
                        uid=0193e43c27a17c1e9b2b1f5a6b7c8d9e counts=[1, 2, 3] tags=[a, b]";

#[tokio::test]
async fn reads_every_type_the_same_from_changes_and_from_a_snapshot() {
    let f = Fixture::new(&[TYPED, STREAM_DDL]).await;
    let start = f.position().await;
    f.execute(&[ROW]).await;
    let stop = f.position().await;

    let (changes, _) = f.read_all(f.options(&["typed"], start, stop)).await;
    let snapshot = f.snapshot("typed", 100).await;

    assert_eq!(all(&changes, &COLUMNS), [EXPECTED]);
    assert_eq!(all(&snapshot, &COLUMNS), [EXPECTED]);
    assert_eq!(changes[0].batch().schema(), snapshot[0].batch().schema());
    // a generated column is not in the change records, so neither is it in the snapshot
    assert!(snapshot[0].batch().column_by_name("doubled").is_none());
}

#[tokio::test]
async fn reads_nulls_and_float_specials() {
    let f = Fixture::new(&[TYPED, STREAM_DDL]).await;
    let start = f.position().await;
    f.execute(&[
        "INSERT INTO typed (id, real, small) VALUES (1, CAST('NaN' AS FLOAT64), CAST('-inf' AS FLOAT32))",
        "INSERT INTO typed (id, real, counts, tags) VALUES (2, CAST('inf' AS FLOAT64), [], [])",
    ])
    .await;
    let stop = f.position().await;

    let (changes, _) = f.read_all(f.options(&["typed"], start, stop)).await;
    let snapshot = f.snapshot("typed", 100).await;

    let expected = [
        "id=1 flag=NULL small=-inf real=NaN amount=NULL label=NULL doc=NULL raw=NULL day=NULL stamp=NULL uid=NULL \
         counts=NULL tags=NULL",
        "id=2 flag=NULL small=NULL real=inf amount=NULL label=NULL doc=NULL raw=NULL day=NULL stamp=NULL uid=NULL \
         counts=[] tags=[]",
    ];
    assert_eq!(all(&changes, &COLUMNS), expected);
    // a partitioned query returns its rows in no set order
    let mut snapshot = all(&snapshot, &COLUMNS);
    snapshot.sort();
    assert_eq!(snapshot, expected);
}

#[tokio::test]
async fn reads_null_array_elements_in_a_snapshot() {
    // the emulator writes a NULL array element into a change record as the string "NULL", so only the snapshot
    // reads one here
    let f = Fixture::new(&[TYPED]).await;
    f.execute(&["INSERT INTO typed (id, counts, tags) VALUES (1, [1, NULL], [NULL, 'b'])"])
        .await;

    let snapshot = f.snapshot("typed", 100).await;

    assert_eq!(all(&snapshot, &["counts", "tags"]), ["counts=[1, ] tags=[, b]"]);
}
