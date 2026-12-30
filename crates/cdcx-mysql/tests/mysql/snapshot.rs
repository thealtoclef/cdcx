use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, TimestampNanosecondType, UInt64Type};
use cdcx_core::{
    BatchStream, COMMIT_TIMESTAMP_COLUMN, ChunkSplit, MAX_BATCH_BYTES, OPERATION_COLUMN, POSITION_COLUMN,
    SnapshotChunk, SnapshotPlanOptions, TableRef,
};
use cdcx_mysql::{MysqlSnapshot, PlanOptions, PositionKind, SnapshotOptions, plan_snapshot};
use mysql_async::prelude::Queryable;
use std::time::Duration;

use crate::fixture::{DATABASE, Fixture, identity, insert_series, rows};

fn ids(batches: &[cdcx_core::ChangeBatch<()>]) -> Vec<i32> {
    let mut ids: Vec<i32> = batches
        .iter()
        .flat_map(|b| {
            b.batch()
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int32Type>()
                .values()
                .to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

#[tokio::test]
async fn bounds_snapshot_planning_and_page_lock_waits() {
    let f = Fixture::new(&[
        "CREATE TABLE locked_snap (id int PRIMARY KEY)",
        "INSERT INTO locked_snap VALUES (1), (2), (3)",
    ])
    .await;
    let timeouts = cdcx_core::SnapshotTimeouts {
        lock: Some(Duration::from_secs(1)),
        statement: Some(Duration::from_secs(4)),
    };
    let plan = PlanOptions {
        plan: SnapshotPlanOptions {
            table: TableRef::new(DATABASE, "locked_snap"),
            chunk_rows: 100,
        },
        timeouts,
    };
    let chunk = plan_snapshot(&f.connection, &plan).await.unwrap().remove(0);
    let options = SnapshotOptions {
        chunk,
        batch_rows: 1,
        batch_bytes: MAX_BATCH_BYTES,
        timeouts,
    };
    let mut snapshot = MysqlSnapshot::start(&f.connection, options.clone()).await.unwrap();
    let first = snapshot.next_batch().await.unwrap().unwrap();
    assert_eq!(ids(&[first]), [1]);

    let opts = mysql_async::Opts::from_url(&f.connection).unwrap();
    let mut writer = mysql_async::Conn::new(opts).await.unwrap();
    writer.query_drop("LOCK TABLES locked_snap WRITE").await.unwrap();
    let (plan_error, page_error) = tokio::time::timeout(Duration::from_secs(4), async {
        tokio::join!(plan_snapshot(&f.connection, &plan), snapshot.next_batch())
    })
    .await
    .expect("Snapshot queries should time out without the writer releasing the lock");
    for error in [plan_error.err().unwrap(), page_error.err().unwrap()] {
        assert!(
            matches!(error, cdcx_mysql::Error::Mysql { source: mysql_async::Error::Server(e), .. } if e.code == 1205)
        );
    }
    writer.query_drop("UNLOCK TABLES").await.unwrap();
    writer.disconnect().await.unwrap();

    let chunks = plan_snapshot(&f.connection, &plan).await.unwrap();
    assert_eq!(chunks.len(), 1);
    let mut snapshot = MysqlSnapshot::start(&f.connection, options).await.unwrap();
    let mut batches = Vec::new();
    while let Some(batch) = snapshot.next_batch().await.unwrap() {
        batches.push(batch);
    }
    assert_eq!(ids(&batches), [1, 2, 3]);
}

#[tokio::test]
async fn reads_the_rows_of_a_table_in_batches() {
    let f = Fixture::new(&[
        "CREATE TABLE snap (id int PRIMARY KEY, label text)",
        &insert_series("snap", 5, "i, CONCAT('row ', i)"),
    ])
    .await;

    let batches = f.snapshot("snap", 2).await;

    assert_eq!(
        batches.iter().map(|b| b.batch().num_rows()).collect::<Vec<_>>(),
        [2, 2, 1]
    );
    let batch = batches[0].batch();
    assert_eq!(
        rows(batch, &["id", "label", OPERATION_COLUMN]),
        ["id=1 label=row 1 _cdc_op=snapshot", "id=2 label=row 2 _cdc_op=snapshot"]
    );
    let positions = batch
        .column_by_name(POSITION_COLUMN)
        .unwrap()
        .as_primitive::<UInt64Type>();
    assert!(positions.values().iter().all(|&p| p == 0));
    // a snapshot row's commit time is when its page was read, as close to now as the server's clock is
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
    assert_eq!(batches[0].table(), &TableRef::new(DATABASE, "snap"));
}

#[tokio::test]
async fn ends_a_batch_once_it_holds_batch_bytes_of_values() {
    let f = Fixture::new(&[
        "CREATE TABLE snap_bytes (id int PRIMARY KEY, body text)",
        &insert_series("snap_bytes", 5, "i, REPEAT('x', 1000)"),
    ])
    .await;

    let [chunk] = f.plan("snap_bytes", 1_000_000).await.try_into().unwrap();
    let batches = f.read_chunk(chunk, 100, 2000).await;

    assert_eq!(
        batches.iter().map(|b| b.batch().num_rows()).collect::<Vec<_>>(),
        [2, 2, 1]
    );
}

#[tokio::test]
async fn reads_an_empty_table_as_no_batches() {
    let f = Fixture::new(&["CREATE TABLE nothing (id int PRIMARY KEY)"]).await;

    assert!(f.snapshot("nothing", 10).await.is_empty());
}

#[tokio::test]
async fn fails_to_plan_a_missing_table() {
    let f = Fixture::new(&[]).await;
    let options = PlanOptions {
        plan: SnapshotPlanOptions {
            table: TableRef::new(DATABASE, "missing"),
            chunk_rows: 10,
        },
        timeouts: Default::default(),
    };

    let err = plan_snapshot(&f.connection, &options).await.unwrap_err().to_string();

    assert!(err.contains("test.missing"), "{err}");
}

#[tokio::test]
async fn reads_a_table_without_a_row_identity_in_one_statement_whatever_its_indexes() {
    // an index that does not identify a row splits nothing: MySQL gives a row no address to range over
    let f = Fixture::new(&[
        "CREATE TABLE heap (id int, grp varchar(8), KEY by_grp (grp))",
        &insert_series(
            "heap",
            1000,
            "i, CASE WHEN i % 10 = 0 THEN NULL ELSE CONCAT('g', i % 7) END",
        ),
        "INSERT INTO heap VALUES (1, 'g1')",
    ])
    .await;

    let chunks = f.plan("heap", 100).await;
    let batches = f.read_chunk(chunks[0].clone(), 7, MAX_BATCH_BYTES).await;

    assert_eq!(chunks.len(), 1);
    assert!(
        chunks[0].key.is_empty() && chunks[0].split == ChunkSplit::Table,
        "{chunks:?}"
    );
    assert_eq!(ids(&batches), [1].into_iter().chain(1..=1000).collect::<Vec<_>>());
    assert!(batches.iter().all(|batch| batch.batch().num_rows() <= 7));
    assert!(batches.iter().all(|batch| identity(batch.batch()).is_empty()));
}

#[tokio::test]
async fn streams_a_table_without_a_row_identity_for_a_slow_caller_and_ends_its_statement_once_dropped() {
    let f = Fixture::new(&[
        "CREATE TABLE big_heap (id int, body text)",
        &insert_series("big_heap", 1000, "i, REPEAT('x', 1000)"),
    ])
    .await;
    for _ in 0..6 {
        f.execute("INSERT INTO big_heap SELECT id, body FROM big_heap").await;
    }
    let fetched = async || -> u64 {
        f.query_column(
            "SELECT COUNT_FETCH FROM performance_schema.table_io_waits_summary_by_table \
             WHERE OBJECT_SCHEMA = 'test' AND OBJECT_NAME = 'big_heap'",
        )
        .await[0]
            .parse()
            .unwrap()
    };
    let before = fetched().await;
    let [chunk] = f.plan("big_heap", 1000).await.try_into().unwrap();
    let options = SnapshotOptions {
        chunk,
        timeouts: Default::default(),
        batch_rows: 10,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let mut snapshot = MysqlSnapshot::start(&f.connection, options).await.unwrap();
    snapshot.next_batch().await.unwrap().unwrap();

    // a caller may take longer between batches than the server's default minute to send the next rows
    let session = "SELECT v.VARIABLE_VALUE FROM performance_schema.variables_by_thread v \
         JOIN performance_schema.threads t USING (THREAD_ID) \
         WHERE v.VARIABLE_NAME = 'net_write_timeout' AND t.PROCESSLIST_INFO LIKE '%big_heap%' \
         AND t.PROCESSLIST_INFO NOT LIKE '%variables_by_thread%'";
    assert_eq!(f.query_column(session).await, ["3600"]);

    drop(snapshot);
    let running = "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE INFO LIKE '%big_heap%' \
         AND INFO NOT LIKE '%PROCESSLIST%'";
    tokio::time::timeout(Duration::from_secs(10), async {
        while f.query_column(running).await != ["0"] {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("The dropped chunk's statement should end");
    // the statement ended where the caller stopped, not after reading the rest of the table's 64,000 rows
    let read = fetched().await - before;
    assert!(read < 32_000, "{read}");
}

#[tokio::test]
async fn reads_a_table_without_a_row_identity_or_an_index_in_one_statement_per_partition() {
    let f = Fixture::new(&[
        "CREATE TABLE bare (id int, body text)",
        &insert_series("bare", 1000, "i, REPEAT('x', 100)"),
        "CREATE TABLE bare_parts (id int) PARTITION BY HASH (id) PARTITIONS 3",
        &insert_series("bare_parts", 30, "i"),
    ])
    .await;

    let bare = f.plan("bare", 10).await;
    let parts = f.plan("bare_parts", 10).await;
    let batches = f.read_chunk(bare[0].clone(), 64, MAX_BATCH_BYTES).await;
    let mut part_batches = Vec::new();
    for chunk in parts.clone() {
        part_batches.extend(f.read_chunk(chunk, 64, MAX_BATCH_BYTES).await);
    }

    assert_eq!(bare.len(), 1);
    assert_eq!(bare[0].split, ChunkSplit::Table);
    assert_eq!(parts.len(), 3);
    assert_eq!(batches.len(), 16);
    assert_eq!(ids(&batches), (1..=1000).collect::<Vec<_>>());
    assert_eq!(ids(&part_batches), (1..=30).collect::<Vec<_>>());
}

#[tokio::test]
async fn reads_every_row_exactly_once_across_key_range_chunks() {
    let f = Fixture::new(&[
        "CREATE TABLE chunked (id int PRIMARY KEY, body text)",
        &insert_series("chunked", 1000, "i, CONCAT('row ', i)"),
    ])
    .await;

    let chunks = f.plan("chunked", 150).await;
    assert_eq!(chunks.len(), 7, "{chunks:?}");
    assert_eq!(chunks[0].start, None);
    assert_eq!(chunks[0].end, Some(vec![Some("151".to_owned())]));
    assert_eq!(chunks[1].start, Some(vec![Some("151".to_owned())]));
    assert_eq!(chunks[6].end, None);
    // keys added after planning, below the first bound and above the last, land in the open chunks
    f.execute(&insert_series("chunked", 200, "i + 1000, 'late'")).await;
    f.execute("INSERT INTO chunked VALUES (-5, 'early')").await;
    let mut batches = Vec::new();
    for chunk in chunks.into_iter().rev() {
        batches.extend(f.read_chunk(chunk, 100, MAX_BATCH_BYTES).await);
    }

    assert_eq!(ids(&batches), [-5].into_iter().chain(1..=1200).collect::<Vec<_>>());
}

#[tokio::test]
async fn reads_every_row_once_across_chunks_of_composite_string_binary_and_datetime_keys() {
    let f = Fixture::new(&[
        "CREATE TABLE odd_keys (`La``bel` varchar(10), code varbinary(4), at datetime(6), id int UNIQUE NOT NULL, \
         PRIMARY KEY (`La``bel`, code, at))",
        &insert_series(
            "odd_keys",
            50,
            "CASE WHEN i % 3 = 0 THEN 'b''x' WHEN i % 3 = 1 THEN 'A ä' ELSE 'a\\\\' END, \
             UNHEX(LPAD(HEX(i % 4), 4, '0')), TIMESTAMP '2024-01-01 00:00:00.123456' + INTERVAL i * 3601 SECOND, i",
        ),
    ])
    .await;

    let chunks = f.plan("odd_keys", 7).await;

    assert_eq!(chunks.len(), 8);
    assert_eq!(chunks[0].key, ["La`bel", "code", "at"]);
    let mut batches = Vec::new();
    for chunk in chunks {
        batches.extend(f.read_chunk(chunk, 3, MAX_BATCH_BYTES).await);
    }
    assert_eq!(ids(&batches), (1..=50).collect::<Vec<_>>());
}

#[tokio::test]
async fn plans_exact_multiples_and_single_row_chunks() {
    let f = Fixture::new(&[
        "CREATE TABLE exact (id int PRIMARY KEY)",
        &insert_series("exact", 6, "i"),
    ])
    .await;

    let threes = f.plan("exact", 3).await;
    let ones = f.plan("exact", 1).await;

    assert_eq!(threes.len(), 2);
    assert_eq!(threes[0].end, Some(vec![Some("4".to_owned())]));
    assert_eq!(threes[1].end, None);
    assert_eq!(ones.len(), 6);
    for chunks in [threes, ones] {
        let mut batches = Vec::new();
        for chunk in chunks {
            batches.extend(f.read_chunk(chunk, 1000, MAX_BATCH_BYTES).await);
        }
        assert_eq!(ids(&batches), (1..=6).collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn fails_to_read_a_chunk_once_the_primary_key_changed() {
    let f = Fixture::new(&["CREATE TABLE rekeyed (id int PRIMARY KEY, code int NOT NULL)"]).await;
    let [chunk] = f.plan("rekeyed", 1000).await.try_into().unwrap();
    f.execute("ALTER TABLE rekeyed DROP PRIMARY KEY, ADD PRIMARY KEY (code)")
        .await;

    let options = SnapshotOptions {
        chunk,
        timeouts: Default::default(),
        batch_rows: 10,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let err = MysqlSnapshot::start(&f.connection, options)
        .await
        .err()
        .unwrap()
        .to_string();

    assert!(err.contains("code") && err.contains("id"), "{err}");
}

#[tokio::test]
async fn snapshot_and_change_batches_share_schema_and_values_for_every_type() {
    let f = Fixture::new(&[
        "CREATE TABLE every_type (id int PRIMARY KEY, tiny tinyint, utiny tinyint unsigned, small smallint, \
         usmall smallint unsigned, medium mediumint, umedium mediumint unsigned, plain int, uplain int unsigned, \
         big bigint, ubig bigint unsigned, f float, d double, amount decimal(10, 3), wide decimal(50, 5), \
         day date, at datetime(6), at_tz timestamp(6) NULL, span time(6), yr year, code char(3), label varchar(10), \
         body text, raw binary(3), vraw varbinary(10), blobby blob, mood enum('sad', 'happy'), \
         tags set('a', 'b', 'c'), bits bit(4), doc json, shape geometry)",
    ])
    .await;
    let start = f.position(PositionKind::File).await;
    f.execute(
        "INSERT INTO every_type VALUES (1, -128, 255, -32768, 65535, -8388608, 16777215, -2147483648, 4294967295, \
         -9223372036854775808, 18446744073709551615, 0.5, 0.1, -1234567.125, \
         123456789012345678901234567890123456789012345.12345, '2024-02-29', '2024-02-29 12:34:56.5', \
         '2024-02-29 12:34:56.000001', '-838:59:59.000000', 2155, 'ab', 'xyz', 'long text', X'00FF', X'00', \
         X'DEADBEEF', 'happy', 'a,c', b'1010', '{\"b\": 1, \"a\": [1, 2.5, null]}', ST_GeomFromText('POINT(1 2)')), \
         (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, \
         NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    )
    .await;
    let stop = f.position(PositionKind::File).await;

    let (changes, _) = f.read_all(f.options(&["every_type"], start, stop)).await;
    let snapshot = f.snapshot("every_type", 100).await;

    let (changes, snapshot) = (changes[0].batch(), snapshot[0].batch());
    assert_eq!(changes.schema(), snapshot.schema());
    let types: Vec<String> = ["tiny", "utiny", "small", "usmall", "medium", "umedium", "yr", "bits"]
        .iter()
        .map(|name| changes.schema().field_with_name(name).unwrap().data_type().to_string())
        .collect();
    assert_eq!(
        types,
        ["Int8", "UInt8", "Int16", "UInt16", "Int32", "UInt32", "Int16", "Binary"]
    );
    let data_columns: Vec<String> = changes
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .filter(|name| !name.starts_with("_cdc_"))
        .collect();
    let data_columns: Vec<&str> = data_columns.iter().map(String::as_str).collect();
    assert_eq!(rows(snapshot, &data_columns), rows(changes, &data_columns));
    assert_eq!(
        rows(
            changes,
            &[
                "utiny", "ubig", "wide", "at", "at_tz", "span", "yr", "raw", "tags", "bits", "doc"
            ]
        )[0],
        "utiny=255 ubig=18446744073709551615 wide=123456789012345678901234567890123456789012345.12345 \
         at=2024-02-29T12:34:56.500 at_tz=2024-02-29T12:34:56.000001 span=-PT3020399S \
         yr=2155 raw=00ff00 tags=a,c bits=0a doc={\"a\":[1,2.5,null],\"b\":1}"
    );
}

#[tokio::test]
async fn reads_json_holding_decimals_dates_times_and_bytes_alike_from_snapshots_and_changes() {
    let f = Fixture::new(&["CREATE TABLE json_opaque (id int PRIMARY KEY, doc json)"]).await;
    let start = f.position(PositionKind::File).await;
    // these values are kept in binary JSON as opaque values, not as JSON numbers or strings
    f.execute(
        "INSERT INTO json_opaque VALUES (1, JSON_OBJECT('price', 9.99, \
         'exact', CAST(1234567890.123456789 AS DECIMAL(20, 9)), 'day', CAST('2024-02-29' AS DATE), \
         'at', CAST('2024-02-29 12:34:56.5' AS DATETIME(6)), 'span', CAST('-12:00:01' AS TIME), \
         'raw', CAST(X'00FF' AS BINARY), 'double', 1e20, 'small', 0.1e0, 'third', 1e0 / 3))",
    )
    .await;
    let stop = f.position(PositionKind::File).await;

    let (changes, _) = f.read_all(f.options(&["json_opaque"], start, stop)).await;
    let snapshot = f.snapshot("json_opaque", 100).await;

    let doc = rows(snapshot[0].batch(), &["doc"]);
    assert_eq!(rows(changes[0].batch(), &["doc"]), doc);
    assert_eq!(
        doc,
        [
            "doc={\"at\":\"2024-02-29 12:34:56.500000\",\"day\":\"2024-02-29\",\"double\":1e+20,\
         \"exact\":1234567890.123456789,\"price\":9.99,\"raw\":\"base64:type15:AP8=\",\"small\":0.1,\
         \"span\":\"-12:00:01.000000\",\"third\":0.3333333333333333}"
        ]
    );
}

#[tokio::test]
async fn holds_no_transaction_between_batches_and_follows_a_table_rebuilt_mid_chunk() {
    let f = Fixture::new(&[
        "CREATE TABLE snap_short (id int PRIMARY KEY, label text)",
        &insert_series("snap_short", 5, "i, CONCAT('row ', i)"),
    ])
    .await;
    let [chunk] = f.plan("snap_short", 1000).await.try_into().unwrap();
    let options = SnapshotOptions {
        chunk,
        timeouts: Default::default(),
        batch_rows: 2,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let mut snapshot = MysqlSnapshot::start(&f.connection, options).await.unwrap();
    let first = snapshot.next_batch().await.unwrap().unwrap();

    // a held metadata lock would make the ALTER wait past its timeout
    f.execute(
        "SET SESSION lock_wait_timeout = 2; ALTER TABLE snap_short ADD COLUMN extra int DEFAULT 7, ALGORITHM=COPY; \
         DELETE FROM snap_short WHERE id = 4; INSERT INTO snap_short VALUES (6, 'late', 8)",
    )
    .await;
    let mut batches = vec![first];
    while let Some(batch) = snapshot.next_batch().await.unwrap() {
        batches.push(batch);
    }

    assert_eq!(
        rows(batches[0].batch(), &["id", "label"]),
        ["id=1 label=row 1", "id=2 label=row 2"]
    );
    let later: Vec<String> = batches[1..]
        .iter()
        .flat_map(|b| rows(b.batch(), &["id", "label", "extra"]))
        .collect();
    assert_eq!(
        later,
        [
            "id=3 label=row 3 extra=7",
            "id=5 label=row 5 extra=7",
            "id=6 label=late extra=8"
        ]
    );
}

#[tokio::test]
async fn reads_zero_and_invalid_dates_as_null_and_keeps_their_rows() {
    let f = Fixture::new(&[
        "CREATE TABLE snap_zero (id int PRIMARY KEY, day date, at datetime(3), ts timestamp NULL)",
        "SET SESSION sql_mode = ''; INSERT INTO snap_zero VALUES \
         (1, '2024-02-29', '2024-02-29 10:00:00.500', '2024-02-29 10:00:00'), \
         (2, '0000-00-00', '0000-00-00 00:00:00', '0000-00-00 00:00:00'), \
         (3, '2024-00-00', '2024-03-00 08:00:00', NULL), \
         (4, '1999-12-31', '1999-12-31 23:59:59.999', '1999-12-31 23:59:59')",
        "SET SESSION sql_mode = 'ALLOW_INVALID_DATES'; \
         INSERT INTO snap_zero VALUES (5, '2020-02-31', '2023-02-29 12:00:00', NULL)",
    ])
    .await;

    let batches = f.snapshot("snap_zero", 2).await;

    let read: Vec<String> = batches
        .iter()
        .flat_map(|b| rows(b.batch(), &["id", "day", "at", "ts"]))
        .collect();
    assert_eq!(
        read,
        [
            "id=1 day=2024-02-29 at=2024-02-29T10:00:00.500 ts=2024-02-29T10:00:00",
            "id=2 day=NULL at=NULL ts=NULL",
            "id=3 day=NULL at=NULL ts=NULL",
            "id=4 day=1999-12-31 at=1999-12-31T23:59:59.999 ts=1999-12-31T23:59:59",
            "id=5 day=NULL at=NULL ts=NULL",
        ]
    );
}

#[tokio::test]
async fn stays_failed_after_an_error_instead_of_ending_cleanly() {
    let f = Fixture::new(&[
        "CREATE TABLE snap_broken (id int PRIMARY KEY)",
        "INSERT INTO snap_broken VALUES (1)",
    ])
    .await;
    let [chunk] = f.plan("snap_broken", 1000).await.try_into().unwrap();
    let options = SnapshotOptions {
        chunk,
        timeouts: Default::default(),
        batch_rows: 10,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let mut snapshot = MysqlSnapshot::start(&f.connection, options).await.unwrap();
    f.execute("DROP TABLE snap_broken").await;

    let first = snapshot.next_batch().await.unwrap_err().to_string();
    let second = snapshot.next_batch().await.unwrap_err().to_string();

    assert!(first.contains("snap_broken"), "{first}");
    assert!(second.contains("failed"), "{second}");
}

fn partition_names(chunks: &[SnapshotChunk]) -> Vec<Option<&str>> {
    chunks
        .iter()
        .map(|chunk| chunk.partition.as_ref().map(|partition| partition.name.as_str()))
        .collect()
}

fn chunk_of(chunks: &[SnapshotChunk], name: &str) -> SnapshotChunk {
    let [chunk] = chunks
        .iter()
        .filter(|chunk| chunk.partition.as_ref().is_some_and(|partition| partition.name == name))
        .cloned()
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    chunk
}

async fn start_err(f: &Fixture, chunk: SnapshotChunk) -> String {
    let options = SnapshotOptions {
        chunk,
        timeouts: Default::default(),
        batch_rows: 10,
        batch_bytes: MAX_BATCH_BYTES,
    };
    MysqlSnapshot::start(&f.connection, options)
        .await
        .err()
        .unwrap()
        .to_string()
}

#[tokio::test]
async fn fails_a_chunk_whose_bound_holds_null() {
    let f = Fixture::new(&["CREATE TABLE flat (id int PRIMARY KEY)"]).await;
    let [mut chunk] = f.plan("flat", 1000).await.try_into().unwrap();
    chunk.end = Some(vec![None]);

    let err = start_err(&f, chunk).await;

    assert!(
        err.contains("flat") && err.contains("id") && err.contains("NULL"),
        "{err}"
    );
}

#[tokio::test]
async fn reads_a_partitioned_table_one_partition_at_a_time() {
    let f = Fixture::new(&[
        "CREATE TABLE ranged (id int PRIMARY KEY, label varchar(10)) PARTITION BY RANGE (id) \
         (PARTITION p0 VALUES LESS THAN (10), PARTITION `p 1` VALUES LESS THAN (20), \
         PARTITION pmax VALUES LESS THAN MAXVALUE)",
        &insert_series("ranged", 25, "i, CONCAT('row ', i)"),
    ])
    .await;

    let chunks = f.plan("ranged", 4).await;

    // each partition is split apart by its own primary key index
    assert_eq!(
        partition_names(&chunks),
        [
            Some("p0"),
            Some("p0"),
            Some("p0"),
            Some("p 1"),
            Some("p 1"),
            Some("p 1"),
            Some("pmax"),
            Some("pmax")
        ]
    );
    assert_eq!(chunks[1].start, Some(vec![Some("5".to_owned())]));
    assert_eq!(chunks[3].start, None);
    let bounds: Vec<&str> = chunks
        .iter()
        .map(|chunk| chunk.partition.as_ref().unwrap().bound.as_str())
        .collect();
    assert_eq!(bounds[0], "RANGE (`id`) VALUES LESS THAN (10)");
    assert_eq!(bounds[3], "RANGE (`id`) VALUES FROM (10) LESS THAN (20)");
    assert_eq!(bounds[7], "RANGE (`id`) VALUES FROM (20) LESS THAN (MAXVALUE)");
    let mut batches = Vec::new();
    for chunk in chunks.into_iter().rev() {
        batches.extend(f.read_chunk(chunk, 3, MAX_BATCH_BYTES).await);
    }
    assert!(batches.iter().all(|b| b.table() == &TableRef::new(DATABASE, "ranged")));
    assert_eq!(ids(&batches), (1..=25).collect::<Vec<_>>());
}

#[tokio::test]
async fn reads_every_row_once_across_key_partitions_with_subpartitions() {
    let f = Fixture::new(&[
        "CREATE TABLE hashed (id int, part int, PRIMARY KEY (id, part)) PARTITION BY KEY (id) PARTITIONS 3",
        &insert_series("hashed", 50, "i, i % 4"),
        "CREATE TABLE nested (id int, region int, PRIMARY KEY (id, region)) PARTITION BY RANGE (region) \
         SUBPARTITION BY HASH (id) SUBPARTITIONS 2 \
         (PARTITION r0 VALUES LESS THAN (2), PARTITION r1 VALUES LESS THAN MAXVALUE)",
        &insert_series("nested", 50, "i, i % 4"),
    ])
    .await;

    let hashed = f.plan("hashed", 1000).await;
    let nested = f.plan("nested", 1000).await;

    assert_eq!(partition_names(&hashed), [Some("p0"), Some("p1"), Some("p2")]);
    assert_eq!(
        hashed[1].partition.as_ref().unwrap().bound,
        "KEY (`id`) PARTITION 2 OF 3"
    );
    // a partition is read whole, with every subpartition of it
    assert_eq!(partition_names(&nested), [Some("r0"), Some("r1")]);
    for chunks in [hashed, nested] {
        let mut batches = Vec::new();
        for chunk in chunks {
            batches.extend(f.read_chunk(chunk, 7, MAX_BATCH_BYTES).await);
        }
        assert_eq!(ids(&batches), (1..=50).collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn reads_a_chunk_whose_partition_kept_its_rows_while_another_was_added() {
    let f = Fixture::new(&[
        "CREATE TABLE growing (id int PRIMARY KEY) PARTITION BY RANGE (id) \
         (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))",
        "INSERT INTO growing VALUES (1), (11)",
    ])
    .await;
    let chunks = f.plan("growing", 1000).await;
    f.execute("ALTER TABLE growing ADD PARTITION (PARTITION p2 VALUES LESS THAN (30))")
        .await;

    let batches = f.read_chunk(chunk_of(&chunks, "p1"), 10, MAX_BATCH_BYTES).await;

    assert_eq!(ids(&batches), [11]);
}

#[tokio::test]
async fn fails_a_chunk_whose_partition_lost_rows_to_another_since_planning() {
    let f = Fixture::new(&[
        "CREATE TABLE split (id int PRIMARY KEY) PARTITION BY RANGE (id) \
         (PARTITION p0 VALUES LESS THAN (10), PARTITION pmax VALUES LESS THAN MAXVALUE)",
        "INSERT INTO split VALUES (1), (15), (25)",
        "CREATE TABLE spread (id int PRIMARY KEY) PARTITION BY HASH (id) PARTITIONS 2",
        "INSERT INTO spread VALUES (1), (2), (3)",
    ])
    .await;
    let split = f.plan("split", 1000).await;
    let spread = f.plan("spread", 1000).await;
    // both move rows between partitions without a row event: 15 to p1, and every row by its new hash
    f.execute(
        "ALTER TABLE split REORGANIZE PARTITION pmax INTO \
         (PARTITION p1 VALUES LESS THAN (20), PARTITION pmax VALUES LESS THAN MAXVALUE)",
    )
    .await;
    f.execute("ALTER TABLE spread ADD PARTITION PARTITIONS 1").await;

    let reorganized = start_err(&f, chunk_of(&split, "pmax")).await;
    let rehashed = start_err(&f, chunk_of(&spread, "p0")).await;

    assert_eq!(
        ids(&f.read_chunk(chunk_of(&split, "p0"), 10, MAX_BATCH_BYTES).await),
        [1]
    );
    assert!(
        reorganized.contains("test.split") && reorganized.contains("pmax") && reorganized.contains("FROM (20)"),
        "{reorganized}"
    );
    assert!(
        rehashed.contains("test.spread") && rehashed.contains("OF 2") && rehashed.contains("OF 3"),
        "{rehashed}"
    );
}

#[tokio::test]
async fn fails_a_chunk_whose_partition_was_dropped_between_batches() {
    let f = Fixture::new(&[
        "CREATE TABLE dropping (id int PRIMARY KEY) PARTITION BY RANGE (id) \
         (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))",
        "INSERT INTO dropping VALUES (1), (2), (3), (11)",
    ])
    .await;
    let chunks = f.plan("dropping", 1000).await;
    let options = SnapshotOptions {
        chunk: chunk_of(&chunks, "p0"),
        timeouts: Default::default(),
        batch_rows: 2,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let mut snapshot = MysqlSnapshot::start(&f.connection, options).await.unwrap();
    snapshot.next_batch().await.unwrap().unwrap();
    f.execute("ALTER TABLE dropping DROP PARTITION p0").await;

    let err = snapshot.next_batch().await.unwrap_err().to_string();

    assert!(
        err.contains("test.dropping") && err.contains("p0") && err.contains("snapshot"),
        "{err}"
    );
}
