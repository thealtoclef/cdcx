use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, TimestampNanosecondType, UInt64Type};
use cdcx_core::{
    BatchStream, COMMIT_TIMESTAMP_COLUMN, MAX_BATCH_BYTES, OPERATION_COLUMN, POSITION_COLUMN, SnapshotPlanOptions,
};
use cdcx_spanner::{SnapshotOptions, SpannerSnapshot, plan_snapshot};

use crate::fixture::{Fixture, STREAM_DDL, identity, rows, table_ref};

fn ids(batches: &[cdcx_core::ChangeBatch<()>]) -> Vec<i64> {
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            b.batch()
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// `INSERT INTO <table> (<columns>) <select over i = 1..=n>`.
fn insert_series(table: &str, columns: &str, n: i64, select: &str) -> String {
    format!("INSERT INTO {table} ({columns}) SELECT {select} FROM UNNEST(GENERATE_ARRAY(1, {n})) AS i")
}

#[tokio::test]
async fn reads_the_rows_of_a_table_in_batches() {
    let f = Fixture::new(&["CREATE TABLE snap (id INT64 NOT NULL, label STRING(MAX)) PRIMARY KEY (id)"]).await;
    f.execute(&[&insert_series(
        "snap",
        "id, label",
        5,
        "i, CONCAT('row ', CAST(i AS STRING))",
    )])
    .await;

    let batches = f.snapshot("snap", 2).await;

    assert_eq!(
        batches.iter().map(|b| b.batch().num_rows()).collect::<Vec<_>>(),
        [2, 2, 1]
    );
    // a partitioned query returns its rows in no set order
    let mut read: Vec<String> = batches
        .iter()
        .flat_map(|b| rows(b.batch(), &["id", "label", OPERATION_COLUMN]))
        .collect();
    read.sort();
    let expected: Vec<String> = (1..=5)
        .map(|i| format!("id={i} label=row {i} _cdc_op=snapshot"))
        .collect();
    assert_eq!(read, expected);
    let batch = batches[0].batch();
    let positions = batch
        .column_by_name(POSITION_COLUMN)
        .unwrap()
        .as_primitive::<UInt64Type>();
    assert!(positions.values().iter().all(|&p| p == 0));
    // a snapshot row's commit time is the read timestamp of its chunk's transaction
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;
    let read_at = batch
        .column_by_name(COMMIT_TIMESTAMP_COLUMN)
        .unwrap()
        .as_primitive::<TimestampNanosecondType>();
    assert!(
        read_at.values().iter().all(|&at| (now - at).abs() < 60_000_000_000),
        "{read_at:?}"
    );
}

#[tokio::test]
async fn ends_a_batch_once_it_holds_batch_bytes_of_values() {
    let f = Fixture::new(&["CREATE TABLE snap (id INT64 NOT NULL, body STRING(MAX)) PRIMARY KEY (id)"]).await;
    f.execute(&[&insert_series("snap", "id, body", 5, "i, REPEAT('x', 1000)")])
        .await;

    let [chunk] = f.plan("snap", 1_000_000).await.try_into().unwrap();
    let batches = f.read_chunk(chunk, 100, 2000).await;

    assert_eq!(
        batches.iter().map(|b| b.batch().num_rows()).collect::<Vec<_>>(),
        [2, 2, 1]
    );
}

#[tokio::test]
async fn plans_chunks_of_a_composite_key_that_cover_every_row_once() {
    let f = Fixture::new(&[
        "CREATE TABLE snap (tenant STRING(10) NOT NULL, id INT64 NOT NULL, day DATE) PRIMARY KEY (tenant, id)",
    ])
    .await;
    f.execute(&[
        &insert_series("snap", "tenant, id, day", 7, "'a', i, DATE '2024-01-01'"),
        &insert_series("snap", "tenant, id, day", 6, "'b', i + 100, DATE '2024-01-02'"),
    ])
    .await;

    let chunks = f.plan("snap", 4).await;
    let mut batches = Vec::new();
    for chunk in chunks.clone() {
        batches.extend(f.read_chunk(chunk, 3, MAX_BATCH_BYTES).await);
    }

    assert_eq!(chunks.len(), 4);
    assert_eq!(chunks[0].key_types, ["STRING(10) NOT NULL", "INT64 NOT NULL"]);
    assert_eq!(chunks[1].start, Some(vec![Some("a".to_owned()), Some("5".to_owned())]));
    let expected: Vec<i64> = (1..=7).chain(101..=106).collect();
    assert_eq!(ids(&batches), expected);
    assert!(batches.iter().all(|batch| identity(batch.batch()) == ["tenant", "id"]));
}

#[tokio::test]
async fn plans_bounds_on_null_keys_and_reads_each_row_once() {
    let f = Fixture::new(&["CREATE TABLE snap (id INT64 NOT NULL, part STRING(MAX)) PRIMARY KEY (part, id)"]).await;
    f.execute(&[
        &insert_series("snap", "id, part", 3, "i, NULL"),
        &insert_series("snap", "id, part", 3, "i + 10, 'x'"),
    ])
    .await;

    let chunks = f.plan("snap", 1).await;
    let mut batches = Vec::new();
    for chunk in chunks.clone() {
        batches.extend(f.read_chunk(chunk, 10, MAX_BATCH_BYTES).await);
    }

    assert_eq!(chunks.len(), 6);
    assert_eq!(chunks[1].start, Some(vec![None, Some("2".to_owned())]));
    assert_eq!(chunks[3].start, Some(vec![Some("x".to_owned()), Some("11".to_owned())]));
    assert_eq!(ids(&batches), [1, 2, 3, 11, 12, 13]);
}

#[tokio::test]
async fn reads_a_descending_key_in_its_index_order_once() {
    let f = Fixture::new(&[
        "CREATE TABLE snap (tenant STRING(10) NOT NULL, id INT64 NOT NULL, part STRING(10)) \
         PRIMARY KEY (tenant, id DESC, part DESC)",
    ])
    .await;
    f.execute(&[
        &insert_series("snap", "tenant, id, part", 7, "'a', i, IF(MOD(i, 2) = 0, NULL, 'x')"),
        &insert_series("snap", "tenant, id, part", 6, "'b', i + 100, 'y'"),
        "INSERT INTO snap (tenant, id, part) VALUES ('a', 3, NULL)",
    ])
    .await;

    let chunks = f.plan("snap", 4).await;
    let mut batches = Vec::new();
    for chunk in chunks.clone() {
        batches.extend(f.read_chunk(chunk, 2, MAX_BATCH_BYTES).await);
    }

    assert_eq!(chunks[0].key_types[1], "INT64 NOT NULL DESC");
    assert_eq!(
        chunks[1].start,
        Some(vec![Some("a".to_owned()), Some("3".to_owned()), Some("x".to_owned())])
    );
    // a partitioned query returns its rows in no set order, so each row is counted once
    let mut read: Vec<String> = batches
        .iter()
        .flat_map(|b| rows(b.batch(), &["tenant", "id", "part"]))
        .collect();
    read.sort();
    let mut expected: Vec<String> = (1..=7)
        .rev()
        .flat_map(|i| {
            let part = if i % 2 == 0 { "NULL" } else { "x" };
            let mut rows = vec![format!("tenant=a id={i} part={part}")];
            if i == 3 {
                rows.push("tenant=a id=3 part=NULL".to_owned());
            }
            rows
        })
        .collect();
    expected.extend((101..=106).rev().map(|i| format!("tenant=b id={i} part=y")));
    expected.sort();
    assert_eq!(read, expected);
}

#[tokio::test]
async fn reads_a_chunk_on_data_boost() {
    let f = Fixture::new(&["CREATE TABLE snap (id INT64 NOT NULL) PRIMARY KEY (id)"]).await;
    f.execute(&[&insert_series("snap", "id", 3, "i")]).await;
    let [chunk] = f.plan("snap", 10).await.try_into().unwrap();
    let options = SnapshotOptions {
        chunk,
        batch_rows: 10,
        batch_bytes: MAX_BATCH_BYTES,
        data_boost: true,
    };

    let mut snapshot = SpannerSnapshot::start(&f.connection, options).await.unwrap();
    let mut batches = Vec::new();
    while let Some(batch) = snapshot.next_batch().await.unwrap() {
        batches.push(batch);
    }

    assert_eq!(ids(&batches), [1, 2, 3]);
}

#[tokio::test]
async fn refuses_a_table_without_a_key_column_or_with_a_generated_one() {
    let f = Fixture::new(&[
        "CREATE TABLE single (v STRING(MAX)) PRIMARY KEY ()",
        "CREATE TABLE sharded (id INT64 NOT NULL, shard INT64 AS (MOD(id, 4)) STORED) PRIMARY KEY (shard, id)",
        STREAM_DDL,
    ])
    .await;
    let position = f.position().await;

    for (table, expected) in [("single", "PRIMARY KEY ()"), ("sharded", "shard")] {
        let options = SnapshotPlanOptions {
            table: table_ref(table),
            chunk_rows: 10,
        };
        let plan = plan_snapshot(&f.connection, &options).await.unwrap_err().to_string();
        let read = f.read_err(f.options(&[table], position, position)).await;
        for err in [plan, read] {
            assert!(err.contains(table) && err.contains(expected), "{err}");
        }
    }
}

#[tokio::test]
async fn refuses_to_plan_a_table_by_a_float_key() {
    let f = Fixture::new(&["CREATE TABLE snap (score FLOAT64 NOT NULL) PRIMARY KEY (score)"]).await;
    let options = SnapshotPlanOptions {
        table: table_ref("snap"),
        chunk_rows: 10,
    };

    let err = plan_snapshot(&f.connection, &options).await.unwrap_err().to_string();

    assert!(err.contains("score") && err.contains("NaN"), "{err}");
}

#[tokio::test]
async fn fails_when_the_key_changed_since_planning() {
    let f = Fixture::new(&["CREATE TABLE snap (id INT64 NOT NULL) PRIMARY KEY (id)"]).await;
    let [mut chunk] = f.plan("snap", 10).await.try_into().unwrap();
    chunk.key_types = vec!["STRING(MAX) NOT NULL".to_owned()];
    let options = SnapshotOptions {
        chunk,
        batch_rows: 10,
        batch_bytes: MAX_BATCH_BYTES,
        data_boost: false,
    };

    let err = SpannerSnapshot::start(&f.connection, options)
        .await
        .err()
        .unwrap()
        .to_string();

    assert!(err.contains("snap"), "{err}");
}

#[tokio::test]
async fn reads_a_table_in_a_named_schema() {
    let f = Fixture::new(&[
        "CREATE SCHEMA sales",
        "CREATE TABLE sales.orders (id INT64 NOT NULL) PRIMARY KEY (id)",
    ])
    .await;
    f.execute(&["INSERT INTO sales.orders (id) VALUES (1), (2)"]).await;

    let batches = f.snapshot("sales.orders", 10).await;

    assert_eq!(ids(&batches), [1, 2]);
    assert_eq!(batches[0].table().to_string(), "sales.orders");
}
