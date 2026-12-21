//! edge cases other change data capture tools got wrong, each read through cdcx and checked against the source

use std::collections::BTreeMap;
use std::time::Duration;

use arrow_array::RecordBatch;
use cdcx_core::{ChangeBatch, SnapshotChunk, SnapshotPlanOptions};
use cdcx_postgres::Lsn;

use crate::fixture::{Fixture, all, rows};

#[tokio::test]
async fn chains_reads_over_interleaved_transactions_without_loss_or_repeats() {
    let f = Fixture::new("interleaved", &["CREATE TABLE interleaved (id int PRIMARY KEY)"]).await;
    f.publish(&["interleaved"]).await;
    let start = f.position().await;
    let (early, early_task) = tokio_postgres::connect(&f.connection, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(early_task);
    early
        .batch_execute("BEGIN; INSERT INTO interleaved VALUES (1)")
        .await
        .unwrap();
    f.execute("INSERT INTO interleaved VALUES (2)").await;
    let middle = f.position().await;
    early
        .batch_execute("INSERT INTO interleaved VALUES (3); COMMIT")
        .await
        .unwrap();
    f.execute("INSERT INTO interleaved VALUES (4)").await;
    let stop = f.position().await;

    let (first, resume) = f.read_all(f.options(&["interleaved"], start, middle)).await;
    let (second, _) = f.read_all(f.options(&["interleaved"], resume, stop)).await;

    assert_eq!(all(&first, &["id"]), ["id=2"]);
    assert_eq!(all(&second, &["id"]), ["id=1", "id=3", "id=4"]);
}

#[tokio::test]
async fn reads_rows_of_a_multi_row_copy_and_leaves_out_rolled_back_work() {
    let f = Fixture::new("copied", &["CREATE TABLE copied (id int PRIMARY KEY)"]).await;
    f.publish(&["copied"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO copied SELECT g FROM generate_series(1, 3) g")
        .await;
    f.execute(
        "BEGIN; INSERT INTO copied VALUES (10); SAVEPOINT s; INSERT INTO copied VALUES (11); \
         ROLLBACK TO SAVEPOINT s; INSERT INTO copied VALUES (12); COMMIT",
    )
    .await;
    f.execute("BEGIN; INSERT INTO copied VALUES (20); ROLLBACK").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["copied"], start, stop)).await;

    assert_eq!(all(&batches, &["id"]), ["id=1", "id=2", "id=3", "id=10", "id=12"]);
}

#[tokio::test]
async fn reads_a_prepared_transaction_once_committed_and_never_a_rolled_back_one() {
    let f = Fixture::new("prepared", &["CREATE TABLE prepared (id int PRIMARY KEY)"]).await;
    f.publish(&["prepared"]).await;
    let start = f.position().await;
    f.execute("BEGIN; INSERT INTO prepared VALUES (1); PREPARE TRANSACTION 'kept'")
        .await;
    f.execute("BEGIN; INSERT INTO prepared VALUES (2); PREPARE TRANSACTION 'dropped'")
        .await;
    f.execute("INSERT INTO prepared VALUES (3)").await;
    f.execute("ROLLBACK PREPARED 'dropped'").await;
    f.execute("COMMIT PREPARED 'kept'").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["prepared"], start, stop)).await;

    assert_eq!(all(&batches, &["id"]), ["id=3", "id=1"]);
}

#[tokio::test]
async fn reads_a_truncate_of_several_tables_inside_a_transaction_in_order() {
    let f = Fixture::new(
        "parent_rows",
        &[
            "CREATE TABLE parent_rows (id int PRIMARY KEY)",
            "CREATE TABLE child_rows (id int PRIMARY KEY, parent int REFERENCES parent_rows)",
        ],
    )
    .await;
    f.publish(&["parent_rows", "child_rows"]).await;
    f.execute("INSERT INTO parent_rows VALUES (1); INSERT INTO child_rows VALUES (1, 1)")
        .await;
    let start = f.position().await;
    f.execute(
        "BEGIN; INSERT INTO parent_rows VALUES (2); TRUNCATE parent_rows CASCADE; \
         INSERT INTO parent_rows VALUES (3); COMMIT",
    )
    .await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["parent_rows", "child_rows"], start, stop)).await;

    let parent: Vec<String> = batches
        .iter()
        .filter(|b| b.table().name == "parent_rows")
        .flat_map(|b| rows(b.batch(), &["id", "_cdc_op"]))
        .collect();
    let child: Vec<String> = batches
        .iter()
        .filter(|b| b.table().name == "child_rows")
        .flat_map(|b| rows(b.batch(), &["_cdc_op"]))
        .collect();
    assert_eq!(
        parent,
        ["id=2 _cdc_op=insert", "id=NULL _cdc_op=truncate", "id=3 _cdc_op=insert"]
    );
    assert_eq!(child, ["_cdc_op=truncate"]);
}

#[tokio::test]
async fn reads_the_same_text_whatever_the_database_and_role_settings() {
    let f = Fixture::new(
        "settings",
        &["CREATE TABLE settings (id int PRIMARY KEY, f float8, d timestamptz, b bytea, i interval, m money)"],
    )
    .await;
    f.publish(&["settings"]).await;
    for setting in [
        "extra_float_digits = 0",
        "DateStyle = 'SQL, DMY'",
        "TimeZone = 'Asia/Ho_Chi_Minh'",
        "bytea_output = 'escape'",
        "IntervalStyle = 'sql_standard'",
        "lc_monetary = 'en_US.utf8'",
    ] {
        f.execute(&format!("ALTER DATABASE postgres SET {setting}")).await;
        f.execute(&format!("ALTER ROLE postgres SET {setting}")).await;
    }
    let start = f.position().await;
    f.execute("INSERT INTO settings VALUES (1, 0.1, '2024-03-05 06:07:08.5+00', '\\x00ff', '1 day 2 hours', 12.34)")
        .await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["settings"], start, stop)).await;
    let snapshot = f.snapshot("settings", 10).await;

    let columns = ["f", "d", "b", "i", "m"];
    let expected = ["f=0.1 d=2024-03-05T06:07:08.500 b=00ff i=1 days 2 hours m=1234"];
    assert_eq!(all(&batches, &columns), expected);
    assert_eq!(rows(snapshot[0].batch(), &columns), expected);
}

#[tokio::test]
async fn reads_special_characters_and_identifiers_alike_in_changes_and_snapshots() {
    let f = Fixture::new(
        "odd",
        &[
            r#"CREATE SCHEMA "Odd Schema.ü""#,
            r#"CREATE TABLE "Odd Schema.ü"."odd ""table"", ü" ("key, ""k""" text PRIMARY KEY, "väl ue" text, tags text[])"#,
            r#"CREATE PUBLICATION pub_odd FOR TABLE "Odd Schema.ü"."odd ""table"", ü""#,
            "SELECT pg_create_logical_replication_slot('slot_odd', 'pgoutput')",
        ],
    )
    .await;
    let table = cdcx_core::TableRef::new("Odd Schema.ü", r#"odd "table", ü"#);
    let start = f.position().await;
    f.execute(
        r#"INSERT INTO "Odd Schema.ü"."odd ""table"", ü" VALUES
           (E'tab\there', E'line\nbreak\\back', ARRAY[E'a,b', E'q"uote', NULL, 'NULL', E'\\', '']),
           ('ünï 🦀', '', '{}')"#,
    )
    .await;
    let stop = f.position().await;
    let mut options = f.options(&[], start, stop);
    options.tables = vec![table.clone()];

    let (batches, _) = f.read_all(options).await;
    let plan = cdcx_postgres::plan_snapshot(
        &f.connection,
        &cdcx_postgres::PlanOptions {
            plan: SnapshotPlanOptions {
                table: table.clone(),
                chunk_rows: 1,
            },
            position: f.position().await,
            position_wait: Duration::ZERO,
            timeouts: Default::default(),
        },
    )
    .await
    .unwrap();
    let mut snapshot = Vec::new();
    for chunk in plan {
        snapshot.extend(f.read_chunk(chunk, 10, cdcx_core::MAX_BATCH_BYTES).await);
    }

    let columns = [r#"key, "k""#, "väl ue", "tags"];
    let changed = all(&batches, &columns);
    let snapshotted: Vec<String> = snapshot.iter().flat_map(|b| rows(b.batch(), &columns)).collect();
    assert_eq!(changed.len(), 2, "{changed:?}");
    assert!(
        changed[0].contains("tab\there") && changed[0].contains("line\nbreak\\back"),
        "{changed:?}"
    );
    assert!(changed[0].contains(r#"[a,b, q"uote, , NULL, \, ]"#), "{changed:?}");
    let mut sorted = changed.clone();
    sorted.sort();
    assert_eq!(snapshotted, sorted);
}

#[tokio::test]
async fn reads_infinite_ancient_and_far_future_dates_alike_in_changes_and_snapshots() {
    let f = Fixture::new(
        "dates",
        &["CREATE TABLE dates (id int PRIMARY KEY, d date, t timestamp, z timestamptz, c time)"],
    )
    .await;
    f.publish(&["dates"]).await;
    let start = f.position().await;
    f.execute(
        "INSERT INTO dates VALUES (1, 'infinity', '-infinity', 'infinity', '24:00:00'), \
         (2, '0044-03-15 BC', '0001-01-01 00:00:00 BC', '4714-11-24 00:00:00+00 BC', '00:00:00'), \
         (3, '10000-01-01', '10000-01-01 00:00:00.5', '200000-12-31 00:00:00+00', NULL)",
    )
    .await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["dates"], start, stop)).await;
    let snapshot = f.snapshot("dates", 10).await;

    let columns = ["id", "d", "t", "z", "c"];
    let expected = [
        "id=1 d=9999-12-31 t=0001-01-01T00:00:00 z=9999-12-31T23:59:59.999999 c=23:59:59.999999",
        "id=2 d=-0043-03-15 t=0000-01-01T00:00:00 z=-4713-11-24T00:00:00 c=00:00:00",
        "id=3 d=+10000-01-01 t=+10000-01-01T00:00:00.500 z=+200000-12-31T00:00:00 c=NULL",
    ];
    assert_eq!(all(&batches, &columns), expected);
    assert_eq!(rows(snapshot[0].batch(), &columns), expected);
}

#[tokio::test]
async fn reads_infinite_intervals_alike_in_changes_and_snapshots() {
    let f = Fixture::new("spans", &["CREATE TABLE spans (id int PRIMARY KEY, i interval)"]).await;
    // Postgres writes an infinite interval from 17 on
    if f.server_version().await < 170_000 {
        return;
    }
    f.publish(&["spans"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO spans VALUES (1, 'infinity'), (2, '-infinity'), (3, '1 day')")
        .await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["spans"], start, stop)).await;
    let snapshot = f.snapshot("spans", 10).await;

    let expected = [
        "id=1 i=2147483647 mons 2147483647 days 2562047 hours 47 mins 16.854775807 secs",
        "id=2 i=-2147483648 mons -2147483648 days -2562047 hours -47 mins -16.854775808 secs",
        "id=3 i=1 days",
    ];
    assert_eq!(all(&batches, &["id", "i"]), expected);
    assert_eq!(rows(snapshot[0].batch(), &["id", "i"]), expected);
}

#[tokio::test]
async fn reads_nan_and_infinite_numerics_exactly() {
    let f = Fixture::new(
        "nan_value",
        &["CREATE TABLE nan_value (id int PRIMARY KEY, n numeric(6, 2), free numeric)"],
    )
    .await;
    f.publish(&["nan_value"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO nan_value VALUES (1, 'NaN', 'Infinity'), (2, '-1234.50', '-Infinity')")
        .await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["nan_value"], start, stop)).await;

    assert_eq!(
        all(&batches, &["n", "free"]),
        ["n=NaN free=Infinity", "n=-1234.50 free=-Infinity"]
    );
}

#[tokio::test]
async fn plans_and_reads_every_row_of_a_numeric_key_holding_nan_and_infinity() {
    let f = Fixture::new("nan_key", &["CREATE TABLE nan_key (id numeric PRIMARY KEY)"]).await;
    f.execute("INSERT INTO nan_key VALUES ('-Infinity'), (-1.5), (0), (2.25), ('Infinity'), ('NaN')")
        .await;

    let plan: Vec<SnapshotChunk> = f.plan("nan_key", 2).await;
    let mut ids = Vec::new();
    for chunk in plan {
        for batch in f.read_chunk(chunk, 10, cdcx_core::MAX_BATCH_BYTES).await {
            ids.extend(rows(batch.batch(), &["id"]));
        }
    }

    assert_eq!(
        ids,
        ["id=-Infinity", "id=-1.5", "id=0", "id=2.25", "id=Infinity", "id=NaN"]
    );
}

#[tokio::test]
async fn reads_a_column_whose_enum_was_replaced_between_the_start_and_stop_positions() {
    let f = Fixture::new(
        "moods",
        &[
            "CREATE TYPE mood AS ENUM ('calm', 'busy')",
            "CREATE TABLE moods (id int PRIMARY KEY, m mood)",
        ],
    )
    .await;
    f.publish(&["moods"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO moods VALUES (1, 'busy')").await;
    f.execute(
        "ALTER TYPE mood RENAME TO mood_old; CREATE TYPE mood AS ENUM ('calm', 'busy', 'idle'); \
         ALTER TABLE moods ALTER COLUMN m TYPE mood USING m::text::mood; DROP TYPE mood_old",
    )
    .await;
    f.execute("INSERT INTO moods VALUES (2, 'idle')").await;
    f.execute("ALTER TYPE mood ADD VALUE 'gone'").await;
    f.execute("INSERT INTO moods VALUES (3, 'gone')").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["moods"], start, stop)).await;

    assert_eq!(
        all(&batches, &["id", "m"]),
        ["id=1 m=busy", "id=2 m=idle", "id=3 m=gone"]
    );
}

#[tokio::test]
async fn reads_a_column_of_an_enum_dropped_before_the_read_as_text_tagged_with_the_name_it_had() {
    let f = Fixture::new(
        "moods_replayed",
        &[
            "CREATE TYPE mood_replayed AS ENUM ('calm', 'busy')",
            "CREATE TABLE moods_replayed (id int PRIMARY KEY, m mood_replayed, ms mood_replayed[])",
        ],
    )
    .await;
    f.publish(&["moods_replayed"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO moods_replayed VALUES (1, 'busy', '{calm,busy}')")
        .await;
    f.execute(
        "ALTER TYPE mood_replayed RENAME TO mood_dropped; \
         CREATE TYPE mood_replayed AS ENUM ('calm', 'busy', 'idle'); \
         ALTER TABLE moods_replayed ALTER COLUMN m TYPE mood_replayed USING m::text::mood_replayed, \
         ALTER COLUMN ms TYPE mood_replayed[] USING ms::text[]::mood_replayed[]; DROP TYPE mood_dropped",
    )
    .await;
    f.execute("INSERT INTO moods_replayed VALUES (2, 'idle', '{idle}')")
        .await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["moods_replayed"], start, stop)).await;

    assert_eq!(
        all(&batches, &["id", "m", "ms"]),
        ["id=1 m=busy ms={calm,busy}", "id=2 m=idle ms=[idle]"]
    );
    let dropped = batches[0].batch().schema();
    let tag = |name: &str| {
        dropped
            .field_with_name(name)
            .unwrap()
            .metadata()
            .get("ARROW:extension:metadata")
            .cloned()
    };
    assert!(tag("m").unwrap().contains("\"mood_replayed\""), "{:?}", tag("m"));
    assert!(tag("ms").unwrap().contains("\"_mood_replayed\""), "{:?}", tag("ms"));
}

#[tokio::test]
async fn resumes_a_large_transaction_split_across_batches_from_the_commit_before_it() {
    let f = Fixture::new("large", &["CREATE TABLE large (id int PRIMARY KEY, pad text)"]).await;
    f.publish(&["large"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO large VALUES (0, 'before')").await;
    let before = f.position().await;
    f.execute("INSERT INTO large SELECT g, repeat('x', 100) FROM generate_series(1, 200000) g")
        .await;
    let stop = f.position().await;
    let mut options = f.options(&["large"], start, stop);
    options.batch_rows = 10_000;

    let (batches, end) = f.read_all(options).await;

    let counts: usize = batches.iter().map(|b| b.batch().num_rows()).sum();
    assert_eq!(counts, 200_001);
    assert!(batches.len() > 20);
    // every batch inside the large transaction resumes from the commit before it, so a resume repeats, never skips
    assert!(
        batches[1..batches.len() - 1].iter().all(|b| *b.position() <= before),
        "{before}"
    );
    assert!(end >= stop);
}

#[tokio::test]
async fn moves_a_row_across_partitions_as_a_delete_and_an_insert_under_the_root() {
    let f = Fixture::new(
        "moved",
        &[
            "CREATE TABLE moved (id int, region text, PRIMARY KEY (id, region)) PARTITION BY LIST (region)",
            "CREATE TABLE moved_eu PARTITION OF moved FOR VALUES IN ('eu')",
            "CREATE TABLE moved_us PARTITION OF moved FOR VALUES IN ('us')",
            "CREATE PUBLICATION pub_moved FOR TABLE moved WITH (publish_via_partition_root = true)",
            "SELECT pg_create_logical_replication_slot('slot_moved', 'pgoutput')",
        ],
    )
    .await;
    f.execute("INSERT INTO moved VALUES (1, 'eu')").await;
    let start = f.position().await;
    f.execute("UPDATE moved SET region = 'us' WHERE id = 1").await;
    f.execute("ALTER TABLE moved ADD COLUMN note text").await;
    f.execute("UPDATE moved SET note = 'n' WHERE id = 1").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["moved"], start, stop)).await;

    assert_eq!(
        all(&batches, &["id", "region", "_cdc_op"]),
        [
            "id=1 region=eu _cdc_op=delete",
            "id=1 region=us _cdc_op=insert",
            "id=1 region=us _cdc_op=update"
        ]
    );
    assert_eq!(rows(batches.last().unwrap().batch(), &["note"]), ["note=n"]);
}

#[tokio::test]
async fn reads_composite_values_written_before_their_type_gained_and_lost_attributes() {
    let f = Fixture::new(
        "shapes",
        &[
            "CREATE TYPE shape AS (w int, h int)",
            "CREATE TABLE shapes (id int PRIMARY KEY, s shape)",
        ],
    )
    .await;
    f.publish(&["shapes"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO shapes VALUES (1, ROW(2, 3))").await;
    f.execute("ALTER TYPE shape ADD ATTRIBUTE d int CASCADE").await;
    f.execute("INSERT INTO shapes VALUES (2, ROW(4, 5, 6))").await;
    f.execute("ALTER TYPE shape DROP ATTRIBUTE w CASCADE").await;
    f.execute("INSERT INTO shapes VALUES (3, ROW(7, 8))").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["shapes"], start, stop)).await;

    // each value is the row literal of the type as it was when the change was written
    assert_eq!(
        all(&batches, &["id", "s"]),
        ["id=1 s=(2,3)", "id=2 s=(4,5,6)", "id=3 s=(7,8)"]
    );
    let schema = batches[0].batch().schema();
    let tag = schema
        .field_with_name("s")
        .unwrap()
        .metadata()
        .get("ARROW:extension:metadata")
        .cloned();
    assert!(
        tag.as_deref().unwrap_or_default().contains("\"type_name\":\"shape\""),
        "{tag:?}"
    );
}

/// Pins what logical decoding cannot show, so the known gaps stay documented facts: rows moved by attaching or
/// detaching a partition, and a truncate of one partition under `publish_via_partition_root`, arrive as nothing.
#[tokio::test]
async fn sees_no_change_for_a_partition_attached_detached_or_truncated_alone() {
    let f = Fixture::new(
        "blind",
        &[
            "CREATE TABLE blind (id int, region text, PRIMARY KEY (id, region)) PARTITION BY LIST (region)",
            "CREATE TABLE blind_eu PARTITION OF blind FOR VALUES IN ('eu')",
            "CREATE TABLE blind_us PARTITION OF blind FOR VALUES IN ('us')",
            "CREATE TABLE blind_asia (id int, region text, PRIMARY KEY (id, region))",
            "INSERT INTO blind_asia VALUES (3, 'asia')",
            "CREATE PUBLICATION pub_blind FOR TABLE blind WITH (publish_via_partition_root = true)",
            "SELECT pg_create_logical_replication_slot('slot_blind', 'pgoutput')",
        ],
    )
    .await;
    f.execute("INSERT INTO blind VALUES (1, 'eu'), (2, 'us')").await;
    let start = f.position().await;
    f.execute("ALTER TABLE blind ATTACH PARTITION blind_asia FOR VALUES IN ('asia')")
        .await;
    f.execute("ALTER TABLE blind DETACH PARTITION blind_us").await;
    f.execute("TRUNCATE blind_eu").await;
    f.execute("INSERT INTO blind VALUES (4, 'asia')").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["blind"], start, stop)).await;

    // the table now holds 3 and 4; the stream says only that 4 was inserted
    assert_eq!(all(&batches, &["id", "_cdc_op"]), ["id=4 _cdc_op=insert"]);
}

/// Applies batches the way a caller merges on the primary key `id`: a change replaces the row, keeping the values
/// of unchanged columns; a delete removes it; a truncate empties the table.
fn merge<'a>(target: &mut BTreeMap<String, String>, batches: impl IntoIterator<Item = &'a RecordBatch>) {
    for batch in batches {
        for row in rows(batch, &["id", "label", "_cdc_op"]) {
            let mut fields = row.splitn(3, ' ');
            let id = fields.next().unwrap().to_owned();
            let label = fields.next().unwrap().to_owned();
            match fields.next().unwrap() {
                "_cdc_op=delete" => {
                    target.remove(&id);
                }
                "_cdc_op=truncate" => target.clear(),
                _ => {
                    target.insert(id, label);
                }
            }
        }
    }
}

#[tokio::test]
async fn converges_on_the_source_when_rows_change_and_move_between_snapshot_chunks() {
    let f = Fixture::new(
        "converge",
        &[
            "CREATE TABLE converge (id int PRIMARY KEY, label text)",
            "INSERT INTO converge SELECT g, 'seed-' || g FROM generate_series(1, 100) g",
        ],
    )
    .await;
    f.publish(&["converge"]).await;
    let start = f.confirmed_flush().await;
    let plan = f.plan("converge", 20).await;
    let between_chunks = [
        // a key from a chunk not read yet moves into one already read, and back out of the first one
        "UPDATE converge SET id = -1 WHERE id = 90; UPDATE converge SET id = 195 WHERE id = 3",
        "DELETE FROM converge WHERE id BETWEEN 40 AND 45; INSERT INTO converge VALUES (500, 'late')",
        "UPDATE converge SET label = 'changed-' || id WHERE id % 7 = 0; UPDATE converge SET id = 1000 WHERE id = 60",
        "INSERT INTO converge VALUES (41, 'back'); DELETE FROM converge WHERE id = -1",
        "UPDATE converge SET id = id + 1000 WHERE id BETWEEN 80 AND 85",
        "UPDATE converge SET label = NULL WHERE id = 99",
    ];
    let mut snapshot = Vec::new();
    for (chunk, sql) in plan.into_iter().zip(between_chunks) {
        snapshot.extend(f.read_chunk(chunk, 7, cdcx_core::MAX_BATCH_BYTES).await);
        f.execute(sql).await;
    }
    let stop = f.position().await;

    let (changes, _) = f.read_all(f.options(&["converge"], start, stop)).await;

    let mut merged = BTreeMap::new();
    merge(&mut merged, snapshot.iter().map(ChangeBatch::batch));
    merge(&mut merged, changes.iter().map(ChangeBatch::batch));
    let source: BTreeMap<String, String> = f
        .client
        .query("SELECT id, label FROM converge", &[])
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            let id: i32 = row.get(0);
            let label: Option<String> = row.get(1);
            (
                format!("id={id}"),
                format!("label={}", label.as_deref().unwrap_or("NULL")),
            )
        })
        .collect();
    assert_eq!(merged, source);
}

#[tokio::test]
async fn resumes_from_any_batch_position_without_losing_rows_of_later_batches() {
    let f = Fixture::new(
        "first_table",
        &[
            "CREATE TABLE first_table (id int PRIMARY KEY)",
            "CREATE TABLE second_table (id int PRIMARY KEY)",
        ],
    )
    .await;
    f.publish(&["first_table", "second_table"]).await;
    let start = f.position().await;
    f.execute("BEGIN; INSERT INTO first_table VALUES (1); INSERT INTO second_table VALUES (1); COMMIT")
        .await;
    f.execute("INSERT INTO first_table VALUES (2)").await;
    f.execute("BEGIN; INSERT INTO second_table VALUES (2); INSERT INTO first_table VALUES (3); COMMIT")
        .await;
    f.execute("ALTER TABLE first_table ADD COLUMN note text").await;
    f.execute("INSERT INTO second_table VALUES (3); INSERT INTO first_table VALUES (4, 'n')")
        .await;
    let stop = f.position().await;
    let mut options = f.options(&["first_table", "second_table"], start, stop);
    options.batch_rows = 3;

    let (batches, _) = f.read_all(options.clone()).await;

    let label = |batch: &ChangeBatch<Lsn>| -> Vec<String> {
        rows(batch.batch(), &["id"])
            .into_iter()
            .map(|row| format!("{} {row}", batch.table().name))
            .collect()
    };
    assert!(batches.len() > 2);
    for (index, batch) in batches.iter().enumerate() {
        // a caller that stored this batch's position and lost every later batch reads them again from it
        let mut resumed = options.clone();
        resumed.start = *batch.position();
        let (replayed, _) = f.read_all(resumed).await;
        let replayed: Vec<String> = replayed.iter().flat_map(label).collect();
        for later in &batches[index + 1..] {
            for row in label(later) {
                assert!(
                    replayed.contains(&row),
                    "batch {index} at {}: {row} lost",
                    batch.position()
                );
            }
        }
    }
}
