use cdcx_core::BatchStream;
use std::time::Duration;

use std::sync::Arc;

use arrow_schema::{DataType, Field, IntervalUnit, TimeUnit};
use cdcx_core::TableRef;
use cdcx_postgres::PostgresReader;

use crate::fixture::{Fixture, read_all_from, rows};

#[tokio::test]
async fn reads_inserts_updates_and_deletes_with_default_replica_identity() {
    let f = Fixture::new(
        "basic",
        &["CREATE TABLE basic (id int PRIMARY KEY, name text NOT NULL, score numeric)"],
    )
    .await;
    f.publish(&["basic"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO basic VALUES (1, 'a', 1.5), (2, 'b', NULL)")
        .await;
    f.execute("UPDATE basic SET name = 'c' WHERE id = 1").await;
    f.execute("DELETE FROM basic WHERE id = 2").await;
    let stop = f.position().await;

    let (batches, end) = f.read_all(f.options(&["basic"], start, stop)).await;

    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert_eq!(batch.table(), &TableRef::new("public", "basic"));
    assert_eq!(
        rows(batch.batch(), &["id", "name", "score", "_cdc_op", "_cdc_unavailable"]),
        [
            "id=1 name=a score=1.5 _cdc_op=insert _cdc_unavailable=[]",
            "id=2 name=b score=NULL _cdc_op=insert _cdc_unavailable=[]",
            "id=1 name=c score=1.5 _cdc_op=update _cdc_unavailable=[]",
            // default replica identity: a delete carries only the key, so its NULL score is no value
            "id=2 name=NULL score=NULL _cdc_op=delete _cdc_unavailable=[name, score]",
        ]
    );
    let schema = batch.batch().schema();
    assert_eq!(schema.field_with_name("score").unwrap().data_type(), &DataType::Utf8);
    assert_eq!(
        schema.field_with_name("_cdc_commit_ts").unwrap().data_type(),
        &DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
    );
    assert_eq!(
        schema.field_with_name("_cdc_position").unwrap().data_type(),
        &DataType::UInt64
    );

    let positions = rows(batch.batch(), &["_cdc_position"]);
    let mut sorted = positions.clone();
    sorted.sort_by_key(|p| p.trim_start_matches("_cdc_position=").parse::<u64>().unwrap());
    assert_eq!(positions, sorted, "row positions follow the stream");
    assert!(*batch.position() > start);
    assert!(end >= stop);
}

#[tokio::test]
async fn reads_only_up_to_stop_and_resumes_from_the_position() {
    let f = Fixture::new("bounded", &["CREATE TABLE bounded (id int PRIMARY KEY)"]).await;
    f.publish(&["bounded"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO bounded VALUES (1)").await;
    f.execute("INSERT INTO bounded VALUES (2)").await;
    let stop = f.position().await;
    f.execute("INSERT INTO bounded VALUES (3)").await;
    let later = f.position().await;

    let (first, end) = f.read_all(f.options(&["bounded"], start, stop)).await;
    let ids: Vec<String> = first.iter().flat_map(|b| rows(b.batch(), &["id"])).collect();
    assert_eq!(ids, ["id=1", "id=2"]);
    assert_eq!(end, stop);

    let (second, _) = f.read_all(f.options(&["bounded"], end, later)).await;
    let ids: Vec<String> = second.iter().flat_map(|b| rows(b.batch(), &["id"])).collect();
    assert_eq!(ids, ["id=3"]);
}

#[tokio::test]
async fn ends_at_stop_when_no_published_table_changed() {
    let f = Fixture::new(
        "idle",
        &[
            "CREATE TABLE idle (id int PRIMARY KEY)",
            "CREATE TABLE idle_other (id int PRIMARY KEY)",
        ],
    )
    .await;
    f.publish(&["idle"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO idle_other VALUES (1)").await;
    let stop = f.position().await;

    let (batches, end) = f.read_all(f.options(&["idle"], start, stop)).await;

    assert!(batches.is_empty());
    assert_eq!(end, stop, "the position moves past changes of other tables");
}

#[tokio::test]
async fn splits_a_key_change_into_a_delete_and_an_update() {
    let f = Fixture::new("rekey", &["CREATE TABLE rekey (id int PRIMARY KEY, name text)"]).await;
    f.execute("INSERT INTO rekey VALUES (1, 'a')").await;
    f.publish(&["rekey"]).await;
    let start = f.position().await;
    f.execute("UPDATE rekey SET id = 2 WHERE id = 1").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["rekey"], start, stop)).await;

    assert_eq!(
        rows(batches[0].batch(), &["id", "name", "_cdc_op", "_cdc_unavailable"]),
        [
            "id=1 name=NULL _cdc_op=delete _cdc_unavailable=[name]",
            "id=2 name=a _cdc_op=update _cdc_unavailable=[]"
        ]
    );
}

#[tokio::test]
async fn marks_unchanged_toast_values_instead_of_nulling_them() {
    let f = Fixture::new(
        "toast",
        &[
            "CREATE TABLE toast (id int PRIMARY KEY, n int, big text)",
            "ALTER TABLE toast ALTER COLUMN big SET STORAGE EXTERNAL",
        ],
    )
    .await;
    f.publish(&["toast"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO toast VALUES (1, 0, repeat('x', 10000))").await;
    f.execute("UPDATE toast SET n = 1 WHERE id = 1").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["toast"], start, stop)).await;

    let batch = batches[0].batch();
    assert_eq!(
        rows(batch, &["n", "_cdc_unavailable"]),
        ["n=0 _cdc_unavailable=[]", "n=1 _cdc_unavailable=[big]"]
    );
    assert!(!batch.column_by_name("big").unwrap().is_null(0));
    assert!(batch.column_by_name("big").unwrap().is_null(1));
}

#[tokio::test]
async fn splits_batches_at_batch_bytes() {
    let f = Fixture::new(
        "split_bytes",
        &["CREATE TABLE split_bytes (id int PRIMARY KEY, body text)"],
    )
    .await;
    f.publish(&["split_bytes"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO split_bytes SELECT i, repeat('x', 1000) FROM generate_series(1, 5) i")
        .await;
    let stop = f.position().await;
    let mut options = f.options(&["split_bytes"], start, stop);
    options.batch_bytes = 2000;

    let (batches, _) = f.read_all(options).await;

    let sizes: Vec<usize> = batches.iter().map(|b| b.batch().num_rows()).collect();
    assert_eq!(sizes, [2, 2, 1]);
}

#[tokio::test]
async fn rejects_batch_bytes_outside_the_arrow_offset_limit() {
    let f = Fixture::new("bad_bytes", &["CREATE TABLE bad_bytes (id int PRIMARY KEY)"]).await;
    f.publish(&["bad_bytes"]).await;
    let start = f.position().await;
    let mut options = f.options(&["bad_bytes"], start, start);
    options.batch_bytes = cdcx_core::MAX_BATCH_BYTES + 1;

    let err = f.read_err(options).await;

    assert!(err.contains("Batch size must be between one byte"), "{err}");
}

#[tokio::test]
async fn splits_batches_at_batch_rows_and_keeps_order() {
    let f = Fixture::new("split", &["CREATE TABLE split (id int PRIMARY KEY)"]).await;
    f.publish(&["split"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO split SELECT generate_series(1, 5)").await;
    f.execute("INSERT INTO split VALUES (6)").await;
    let stop = f.position().await;
    let mut options = f.options(&["split"], start, stop);
    options.batch_rows = 2;

    let (batches, end) = f.read_all(options).await;

    let ids: Vec<String> = batches.iter().flat_map(|b| rows(b.batch(), &["id"])).collect();
    assert_eq!(ids, ["id=1", "id=2", "id=3", "id=4", "id=5", "id=6"]);
    let sizes: Vec<usize> = batches.iter().map(|b| b.batch().num_rows()).collect();
    assert_eq!(sizes, [2, 2, 2]);
    // a batch ending inside a transaction resumes from the commit before it, so that transaction is read again
    assert_eq!(*batches[0].position(), start);
    assert_eq!(*batches[1].position(), start);
    assert!(
        *batches[2].position() > start,
        "the first transaction committed before the last batch"
    );
    assert!(
        *batches[2].position() < stop,
        "the second transaction is inside the last batch"
    );
    assert_eq!(end, stop);
}

#[tokio::test]
async fn maps_column_types() {
    let f = Fixture::new(
        "types",
        &[
            "CREATE TABLE types (id bigint PRIMARY KEY, flag boolean, small smallint, real_v real, \
             double_v double precision, bytes bytea, day date, at_time time, at timestamp, \
             at_tz timestamptz, uid uuid, doc jsonb, code char(3), label varchar(10))",
        ],
    )
    .await;
    f.publish(&["types"]).await;
    let start = f.position().await;
    f.execute(
        "INSERT INTO types VALUES (1, true, -3, 0.5, 'NaN', '\\x00ff', \
         '2024-02-29', '12:34:56.5', '2024-01-01 00:00:01.25', '2024-01-01 07:00:00+07', \
         'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '{\"a\": 1}', 'ab', 'xyz')",
    )
    .await;
    let stop = f.position().await;

    // session settings in the connection string must not change how values are read
    let connection = format!(
        "{} options='-c TimeZone=Asia/Ho_Chi_Minh -c DateStyle=German'",
        f.connection
    );
    let (batches, _) = read_all_from(&connection, f.options(&["types"], start, stop)).await;

    assert_eq!(
        rows(
            batches[0].batch(),
            &[
                "flag", "small", "real_v", "double_v", "bytes", "day", "at_time", "at", "at_tz", "uid", "doc", "code",
                "label"
            ]
        ),
        [
            "flag=true small=-3 real_v=0.5 double_v=NaN bytes=00ff day=2024-02-29 at_time=12:34:56.500 \
          at=2024-01-01T00:00:01.250 at_tz=2024-01-01T00:00:00 uid=a0eebc999c0b4ef8bb6d6bb9bd380a11 \
          doc={\"a\": 1} code=ab  label=xyz"
        ]
    );
}

#[tokio::test]
async fn reads_types_without_a_mapping_and_numerics_as_text_tagged_with_their_declared_type() {
    let f = Fixture::new(
        "text_types",
        &[
            "CREATE DOMAIN price AS numeric(12, 2)",
            "CREATE TABLE text_types (id int PRIMARY KEY, span int4range, cash money, free numeric, \
             amount numeric(10, 3), cost price)",
        ],
    )
    .await;
    f.publish(&["text_types"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO text_types VALUES (1, '[1,5)', 12.5, 1::numeric / 3, 1.5, 7.25)")
        .await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["text_types"], start, stop)).await;

    let batch = batches[0].batch();
    let schema = batch.schema();
    let type_of = |name: &str| schema.field_with_name(name).unwrap().data_type().clone();
    assert_eq!(type_of("span"), DataType::Utf8);
    assert_eq!(type_of("cash"), DataType::Int64);
    assert_eq!(type_of("free"), DataType::Utf8);
    assert_eq!(type_of("amount"), DataType::Utf8);
    assert_eq!(type_of("cost"), DataType::Utf8);
    let extension_of = |name: &str| {
        let field = schema.field_with_name(name).unwrap();
        (
            field.extension_type_name().map(str::to_owned),
            field.extension_type_metadata().map(str::to_owned),
        )
    };
    assert_eq!(
        extension_of("span"),
        (
            Some("arrow.opaque".to_owned()),
            Some(r#"{"type_name":"int4range","vendor_name":"PostgreSQL"}"#.to_owned())
        )
    );
    let opaque = |type_name: &str| {
        (
            Some("arrow.opaque".to_owned()),
            Some(format!(r#"{{"type_name":"{type_name}","vendor_name":"PostgreSQL"}}"#)),
        )
    };
    assert_eq!(extension_of("amount"), opaque("numeric(10,3)"));
    assert_eq!(extension_of("cost"), opaque("numeric(12,2)"));
    assert_eq!(extension_of("free"), opaque("numeric"));
    assert_eq!(
        rows(batch, &["span", "cash", "free", "amount", "cost"]),
        ["span=[1,5) cash=1250 free=0.33333333333333333333 amount=1.500 cost=7.25"]
    );
}

#[tokio::test]
async fn yields_a_truncate_row_in_stream_order() {
    let f = Fixture::new("trunc", &["CREATE TABLE trunc (id int PRIMARY KEY, name text)"]).await;
    f.publish(&["trunc"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO trunc VALUES (1, 'a')").await;
    f.execute("TRUNCATE trunc").await;
    f.execute("INSERT INTO trunc VALUES (2, 'b')").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["trunc"], start, stop)).await;

    assert_eq!(
        rows(batches[0].batch(), &["id", "name", "_cdc_op", "_cdc_unavailable"]),
        [
            "id=1 name=a _cdc_op=insert _cdc_unavailable=[]",
            "id=NULL name=NULL _cdc_op=truncate _cdc_unavailable=[id, name]",
            "id=2 name=b _cdc_op=insert _cdc_unavailable=[]"
        ]
    );
}

#[tokio::test]
async fn fails_on_a_table_outside_the_publication() {
    let f = Fixture::new(
        "outside",
        &[
            "CREATE TABLE outside (id int PRIMARY KEY)",
            "CREATE TABLE outside_missing (id int PRIMARY KEY)",
        ],
    )
    .await;
    f.publish(&["outside"]).await;
    let start = f.position().await;

    let err = f
        .read_err(f.options(&["outside", "outside_missing"], start, start))
        .await;

    assert!(
        err.contains("public.outside_missing") && err.contains("pub_outside"),
        "{err}"
    );
}

#[tokio::test]
async fn fails_when_the_slot_confirmed_past_the_start() {
    let f = Fixture::new("gap", &["CREATE TABLE gap (id int PRIMARY KEY)"]).await;
    f.publish(&["gap"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO gap VALUES (1)").await;
    let stop = f.position().await;
    f.execute(&format!("SELECT pg_replication_slot_advance('{}', '{stop}')", f.slot()))
        .await;

    let err = f.read_err(f.options(&["gap"], start, stop)).await;

    assert!(err.contains("slot_gap") && err.contains(&start.to_string()), "{err}");
}

#[tokio::test]
async fn confirms_the_slot_only_up_to_the_stored_position() {
    let f = Fixture::new("ack", &["CREATE TABLE ack (id int PRIMARY KEY)"]).await;
    f.publish(&["ack"]).await;
    let created = f.confirmed_flush().await;
    let start = f.position().await;
    f.execute("INSERT INTO ack VALUES (1)").await;
    let middle = f.position().await;
    f.execute("INSERT INTO ack VALUES (2)").await;
    let stop = f.position().await;

    f.read_all(f.options(&["ack"], start, stop)).await;
    assert_eq!(f.confirmed_flush().await, created, "nothing stored, nothing confirmed");

    // the caller stored `middle` and resumes from it
    let mut options = f.options(&["ack"], middle, stop);
    options.stored = Some(middle);
    let (batches, _) = f.read_all(options).await;
    assert_eq!(f.confirmed_flush().await, middle);
    assert_eq!(batches.iter().map(|b| b.batch().num_rows()).sum::<usize>(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn keeps_the_connection_while_the_caller_holds_a_batch() {
    let f = Fixture::new("held", &["CREATE TABLE held (id int PRIMARY KEY)"]).await;
    f.execute("ALTER SYSTEM SET wal_sender_timeout = '2s'").await;
    f.execute("SELECT pg_reload_conf()").await;
    f.publish(&["held"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO held VALUES (1)").await;
    f.execute("INSERT INTO held VALUES (2)").await;
    let stop = f.position().await;
    let mut options = f.options(&["held"], start, stop);
    options.batch_rows = 1;

    let mut reader = PostgresReader::start(&f.connection, options).await.unwrap();
    let first = reader.next_batch().await.unwrap().unwrap();
    // the caller works on the batch for longer than the server waits for a reply
    std::thread::sleep(Duration::from_secs(5));
    assert!(
        f.slot_active().await,
        "the server ended the session while the caller held a batch"
    );
    let second = reader.next_batch().await.unwrap().unwrap();

    assert_eq!(rows(first.batch(), &["id"]), ["id=1"]);
    assert_eq!(rows(second.batch(), &["id"]), ["id=2"]);
    assert!(reader.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn returns_none_on_every_call_after_the_read_ended() {
    let f = Fixture::new("ended", &["CREATE TABLE ended (id int PRIMARY KEY)"]).await;
    f.publish(&["ended"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO ended VALUES (1)").await;
    let stop = f.position().await;

    let mut reader = PostgresReader::start(&f.connection, f.options(&["ended"], start, stop))
        .await
        .unwrap();
    while reader.next_batch().await.unwrap().is_some() {}

    assert!(reader.next_batch().await.unwrap().is_none());
    assert!(reader.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn waits_for_a_slot_held_by_another_session() {
    let f = Fixture::new("busy", &["CREATE TABLE busy (id int PRIMARY KEY)"]).await;
    f.publish(&["busy"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO busy VALUES (1)").await;
    let stop = f.position().await;
    let holder = PostgresReader::start(&f.connection, f.options(&["busy"], start, stop))
        .await
        .unwrap();

    let mut options = f.options(&["busy"], start, stop);
    options.slot_wait = Duration::from_millis(300);
    let err = f.read_err(options).await;
    assert!(err.contains("slot_busy") && err.contains("in use by process"), "{err}");

    let release = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        drop(holder);
    };
    let mut options = f.options(&["busy"], start, stop);
    options.slot_wait = Duration::from_secs(10);
    let ((batches, _), ()) = tokio::join!(f.read_all(options), release);
    assert_eq!(rows(batches[0].batch(), &["id"]), ["id=1"]);
}

#[tokio::test]
async fn maps_enums_arrays_and_intervals() {
    let f = Fixture::new(
        "rich",
        &[
            "CREATE TYPE mood AS ENUM ('sad', 'happy')",
            "CREATE TABLE rich (id int PRIMARY KEY, feeling mood, feelings mood[], numbers int[], words text[], \
             span interval, spans interval[])",
        ],
    )
    .await;
    f.publish(&["rich"]).await;
    let start = f.position().await;
    f.execute(
        "INSERT INTO rich VALUES (1, 'happy', '{sad,happy}', '{1,NULL,3}', '{\"a,b\",\"NULL\",NULL,\"\"}', \
         '1 year 2 mons 3 days 04:05:06.5', '{\"-1 days +02:00:00\"}'), (2, NULL, '{}', '[0:1]={7,8}', NULL, \
         '-00:00:00.25', NULL)",
    )
    .await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["rich"], start, stop)).await;

    let batch = batches[0].batch();
    let schema = batch.schema();
    assert_eq!(schema.field_with_name("feeling").unwrap().data_type(), &DataType::Utf8);
    assert_eq!(
        schema.field_with_name("numbers").unwrap().data_type(),
        &DataType::List(Arc::new(Field::new("item", DataType::Int32, true)))
    );
    assert_eq!(
        schema.field_with_name("span").unwrap().data_type(),
        &DataType::Interval(IntervalUnit::MonthDayNano)
    );
    assert_eq!(
        rows(batch, &["feeling", "feelings", "numbers", "words", "span", "spans"]),
        [
"feeling=happy feelings=[sad, happy] numbers=[1, , 3] words=[a,b, NULL, , ] span=14 mons 3 days 4 hours 5 mins 6.500000000 secs \
                 spans=[-1 days 2 hours]".to_owned(),
            "feeling=NULL feelings=[] numbers=[7, 8] words=NULL span=-0.250000000 secs spans=NULL".to_owned(),
        ]
    );
}

#[tokio::test]
async fn reads_values_no_arrow_value_holds_as_null_in_changes_and_snapshots() {
    let f = Fixture::new(
        "matrix",
        &["CREATE TABLE matrix (id int PRIMARY KEY, cells int[], span interval)"],
    )
    .await;
    f.publish(&["matrix"]).await;
    let start = f.position().await;
    f.execute(
        "INSERT INTO matrix VALUES (1, '{{1,2},{3,4}}', '1 hour'), (2, '{5,6}', '2600000 hours'), \
         (3, '{7}', '2 hours')",
    )
    .await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["matrix"], start, stop)).await;
    let snapshot = f.snapshot("matrix", 10).await;

    let expected = [
        "id=1 cells=NULL span=1 hours",
        "id=2 cells=[5, 6] span=NULL",
        "id=3 cells=[7] span=2 hours",
    ];
    let changes: Vec<String> = batches
        .iter()
        .flat_map(|b| rows(b.batch(), &["id", "cells", "span"]))
        .collect();
    let snapshot: Vec<String> = snapshot
        .iter()
        .flat_map(|b| rows(b.batch(), &["id", "cells", "span"]))
        .collect();
    assert_eq!(changes, expected);
    assert_eq!(snapshot, expected);
}

#[tokio::test]
async fn reads_a_partitioned_table_through_its_root_or_its_partitions() {
    let f = Fixture::new(
        "parted",
        &[
            "CREATE TABLE parted (id int, region text, PRIMARY KEY (id, region)) PARTITION BY LIST (region)",
            "CREATE TABLE parted_eu PARTITION OF parted FOR VALUES IN ('eu')",
            "CREATE TABLE parted_us PARTITION OF parted FOR VALUES IN ('us')",
            "CREATE PUBLICATION pub_parted FOR TABLE parted WITH (publish_via_partition_root = true)",
            "CREATE PUBLICATION pub_parted_leaves FOR TABLE parted",
            "SELECT pg_create_logical_replication_slot('slot_parted', 'pgoutput')",
            "SELECT pg_create_logical_replication_slot('slot_parted_leaves', 'pgoutput')",
        ],
    )
    .await;
    let start = f.position().await;
    f.execute("INSERT INTO parted VALUES (1, 'eu'), (2, 'us')").await;
    let stop = f.position().await;

    let (root, _) = f.read_all(f.options(&["parted"], start, stop)).await;
    assert_eq!(root.len(), 1);
    assert_eq!(
        rows(root[0].batch(), &["id", "region"]),
        ["id=1 region=eu", "id=2 region=us"]
    );
    let snapshot = f.snapshot("parted", 10).await;
    assert!(snapshot.iter().all(|b| b.batch().schema() == root[0].batch().schema()));
    let snapshot_rows: Vec<_> = snapshot
        .iter()
        .flat_map(|b| rows(b.batch(), &["id", "region"]))
        .collect();
    assert_eq!(snapshot_rows, ["id=1 region=eu", "id=2 region=us"]);

    let mut leaves = f.options(&["parted_eu", "parted_us"], start, stop);
    leaves.slot = "slot_parted_leaves".to_owned();
    leaves.publication = "pub_parted_leaves".to_owned();
    let (batches, _) = f.read_all(leaves.clone()).await;
    let tables: Vec<String> = batches.iter().map(|b| b.table().to_string()).collect();
    assert_eq!(tables, ["public.parted_eu", "public.parted_us"]);

    // without publish_via_partition_root the root's changes arrive under its partitions' names
    leaves.tables = vec![TableRef::new("public", "parted")];
    let err = f.read_err(leaves).await;
    assert!(err.contains("public.parted is not in publication"), "{err}");
}

#[tokio::test]
async fn maps_boolean_arrays() {
    let f = Fixture::new("bools", &["CREATE TABLE bools (id int PRIMARY KEY, flags bool[])"]).await;
    f.publish(&["bools"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO bools VALUES (1, '{t,f,NULL}'), (2, '{}'), (3, NULL)")
        .await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["bools"], start, stop)).await;

    let batch = batches[0].batch();
    assert_eq!(
        batch.schema().field_with_name("flags").unwrap().data_type(),
        &DataType::List(Arc::new(Field::new("item", DataType::Boolean, true)))
    );
    assert_eq!(
        rows(batch, &["id", "flags"]),
        ["id=1 flags=[true, false, ]", "id=2 flags=[]", "id=3 flags=NULL"]
    );
}

#[tokio::test]
async fn reads_tables_of_the_same_name_in_two_schemas_apart() {
    let f = Fixture::new(
        "twins",
        &[
            "CREATE SCHEMA east",
            "CREATE SCHEMA west",
            "CREATE TABLE east.items (id int PRIMARY KEY, label text)",
            "CREATE TABLE west.items (id bigint PRIMARY KEY, weight real)",
        ],
    )
    .await;
    f.publish(&["east.items", "west.items"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO east.items VALUES (1, 'one'); INSERT INTO west.items VALUES (2, 2.5)")
        .await;
    let stop = f.position().await;
    let mut options = f.options(&[], start, stop);
    options.tables = vec![TableRef::new("east", "items"), TableRef::new("west", "items")];

    let (batches, _) = f.read_all(options).await;

    let of = |schema: &str| -> Vec<String> {
        batches
            .iter()
            .filter(|batch| batch.table() == &TableRef::new(schema, "items"))
            .flat_map(|batch| rows(batch.batch(), &["id"]))
            .collect()
    };
    assert_eq!(of("east"), ["id=1"]);
    assert_eq!(of("west"), ["id=2"]);
    let east = batches
        .iter()
        .find(|batch| batch.table() == &TableRef::new("east", "items"))
        .unwrap();
    let west = batches
        .iter()
        .find(|batch| batch.table() == &TableRef::new("west", "items"))
        .unwrap();
    assert!(east.batch().schema().field_with_name("label").is_ok());
    assert!(west.batch().schema().field_with_name("weight").is_ok());
}
