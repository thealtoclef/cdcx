use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, UInt64Type};
use cdcx_core::{
    BatchStream, ChunkSplit, MAX_BATCH_BYTES, OPERATION_COLUMN, POSITION_COLUMN, SnapshotChunk, SnapshotPartition,
    SnapshotPlanOptions, SnapshotTimeouts, TableRef,
};
use cdcx_postgres::{PlanOptions, PostgresSnapshot, SnapshotOptions, plan_snapshot};

use crate::fixture::{Fixture, identity, rows};

#[tokio::test]
async fn a_blocked_plan_uses_postgres_statement_timeout_and_can_be_restarted() {
    let f = Fixture::new(
        "blocked_plan",
        &[
            "CREATE TABLE blocked_plan (id int PRIMARY KEY)",
            "INSERT INTO blocked_plan VALUES (1), (2)",
        ],
    )
    .await;
    let options = PlanOptions {
        plan: SnapshotPlanOptions {
            table: TableRef::new("public", "blocked_plan"),
            chunk_rows: 1,
        },
        position: f.position().await,
        position_wait: Duration::from_secs(30),
        timeouts: SnapshotTimeouts {
            lock: None,
            statement: Some(Duration::from_millis(500)),
        },
    };

    f.execute("BEGIN; LOCK TABLE blocked_plan IN ACCESS EXCLUSIVE MODE")
        .await;
    let error = tokio::time::timeout(Duration::from_secs(5), plan_snapshot(&f.connection, &options))
        .await
        .expect("Postgres did not enforce the statement timeout")
        .unwrap_err();
    assert_pg_timeout(error, tokio_postgres::error::SqlState::QUERY_CANCELED);
    f.execute("ROLLBACK").await;

    let chunks = plan_snapshot(&f.connection, &options).await.unwrap();
    assert_eq!(chunks[0].end, Some(vec![Some("2".to_owned())]));
}

#[tokio::test]
async fn rejects_explicit_timeouts_outside_the_postgres_range() {
    let f = Fixture::new("timeout_range", &["CREATE TABLE timeout_range (id int PRIMARY KEY)"]).await;
    let mut options = PlanOptions {
        plan: SnapshotPlanOptions {
            table: TableRef::new("public", "timeout_range"),
            chunk_rows: 10,
        },
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts::default(),
    };
    let max = Duration::from_millis(i32::MAX as u64);
    for timeout in [Duration::ZERO, max + Duration::from_nanos(1)] {
        options.timeouts.statement = Some(timeout);
        let error = plan_snapshot(&f.connection, &options).await.unwrap_err();
        assert!(matches!(
            error,
            cdcx_postgres::Error::Core(cdcx_core::Error::InvalidSnapshotTimeout {
                kind: "statement",
                timeout: rejected,
                ..
            }) if rejected == timeout
        ));
    }
}

#[tokio::test]
async fn a_blocked_page_uses_postgres_lock_timeout_and_can_be_restarted() {
    let f = Fixture::new(
        "blocked_page",
        &[
            "CREATE TABLE blocked_page (id int PRIMARY KEY)",
            "INSERT INTO blocked_page VALUES (1), (2)",
        ],
    )
    .await;
    let [chunk] = f.plan("blocked_page", 1000).await.try_into().unwrap();
    let options = SnapshotOptions {
        chunk,
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts {
            lock: Some(Duration::from_nanos(1)),
            statement: None,
        },
        batch_rows: 10,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let mut snapshot = PostgresSnapshot::start(&f.connection, options.clone()).await.unwrap();

    f.execute("BEGIN; LOCK TABLE blocked_page IN ACCESS EXCLUSIVE MODE")
        .await;
    let error = tokio::time::timeout(Duration::from_secs(5), snapshot.next_batch())
        .await
        .expect("Postgres did not enforce the lock timeout")
        .unwrap_err();
    assert_pg_timeout(error, tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE);
    assert!(matches!(
        snapshot.next_batch().await,
        Err(cdcx_postgres::Error::Core(cdcx_core::Error::SnapshotFailed))
    ));
    let open: i64 = f
        .client
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
             AND pid <> pg_backend_pid() AND xact_start IS NOT NULL",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(open, 0, "failed page left a transaction open");
    f.execute("ROLLBACK").await;

    let mut restarted = PostgresSnapshot::start(&f.connection, options).await.unwrap();
    let batch = restarted.next_batch().await.unwrap().unwrap();
    assert_eq!(rows(batch.batch(), &["id"]), ["id=1", "id=2"]);
    assert!(restarted.next_batch().await.unwrap().is_none());
}

fn assert_pg_timeout(error: cdcx_postgres::Error, expected: tokio_postgres::error::SqlState) {
    let cdcx_postgres::Error::Postgres { source, .. } = error else {
        panic!("expected a Postgres timeout, got {error}");
    };
    assert_eq!(source.code(), Some(&expected), "{source}");
}

#[tokio::test]
async fn reads_the_rows_of_a_table_in_batches_without_generated_or_dropped_columns() {
    let f = Fixture::new(
        "snap",
        &[
            "CREATE TABLE snap (id int PRIMARY KEY, gone int, label text, twice int GENERATED ALWAYS AS (id * 2) STORED)",
            "ALTER TABLE snap DROP COLUMN gone",
            "INSERT INTO snap (id, label) SELECT i, 'row ' || i FROM generate_series(1, 5) i",
        ],
    )
    .await;

    let batches = f.snapshot("snap", 2).await;

    assert_eq!(
        batches.iter().map(|b| b.batch().num_rows()).collect::<Vec<_>>(),
        [2, 2, 1]
    );
    let batch = batches[0].batch();
    let names: Vec<_> = batch.schema().fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(
        names,
        [
            "id",
            "label",
            "_cdc_op",
            "_cdc_commit_ts",
            "_cdc_position",
            "_cdc_unavailable"
        ]
    );
    assert_eq!(
        rows(batch, &["id", "label", OPERATION_COLUMN, "_cdc_unavailable"]),
        [
            "id=1 label=row 1 _cdc_op=snapshot _cdc_unavailable=[]",
            "id=2 label=row 2 _cdc_op=snapshot _cdc_unavailable=[]"
        ]
    );
    let positions = batch
        .column_by_name(POSITION_COLUMN)
        .unwrap()
        .as_primitive::<UInt64Type>();
    assert!(positions.values().iter().all(|&p| p == 0));
    assert_eq!(batches[0].table(), &TableRef::new("public", "snap"));
}

#[tokio::test]
async fn ends_a_batch_once_it_holds_batch_bytes_of_values() {
    let f = Fixture::new(
        "snap_bytes",
        &[
            "CREATE TABLE snap_bytes (id int PRIMARY KEY, body text)",
            "INSERT INTO snap_bytes SELECT i, repeat('x', 1000) FROM generate_series(1, 5) i",
        ],
    )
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
    let f = Fixture::new("empty", &["CREATE TABLE empty (id int PRIMARY KEY)"]).await;

    assert!(f.snapshot("empty", 10).await.is_empty());
}

#[tokio::test]
async fn fails_to_plan_a_missing_table() {
    let f = Fixture::new("missing", &[]).await;
    let options = PlanOptions {
        plan: SnapshotPlanOptions {
            table: TableRef::new("public", "nope"),
            chunk_rows: 1000,
        },
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts::default(),
    };

    let err = plan_snapshot(&f.connection, &options).await.unwrap_err().to_string();

    assert!(err.contains("nope") && err.contains("does not exist"), "{err}");
}

#[tokio::test]
async fn fails_to_plan_a_view() {
    let f = Fixture::new(
        "view",
        &[
            "CREATE TABLE base (id int PRIMARY KEY)",
            "CREATE VIEW v AS SELECT * FROM base",
        ],
    )
    .await;

    let options = PlanOptions {
        plan: SnapshotPlanOptions {
            table: TableRef::new("public", "v"),
            chunk_rows: 1000,
        },
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts::default(),
    };
    let err = plan_snapshot(&f.connection, &options).await.unwrap_err().to_string();

    assert!(err.contains("public.v") && err.contains("kind `v`"), "{err}");
}

#[tokio::test]
async fn rejects_a_zero_chunk_size() {
    let f = Fixture::new("zero_chunk", &["CREATE TABLE zero_chunk (id int PRIMARY KEY)"]).await;
    let options = PlanOptions {
        plan: SnapshotPlanOptions {
            table: TableRef::new("public", "zero_chunk"),
            chunk_rows: 0,
        },
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts::default(),
    };

    let err = plan_snapshot(&f.connection, &options).await.unwrap_err().to_string();

    assert!(err.contains("at least one row"), "{err}");
}

#[tokio::test]
async fn reads_every_row_once_across_page_range_chunks_of_a_table_without_a_primary_key() {
    let f = Fixture::new(
        "heap",
        &[
            "CREATE TABLE heap (id int, body text)",
            "INSERT INTO heap SELECT i, repeat('x', 100) FROM generate_series(1, 5000) i",
            "INSERT INTO heap VALUES (1, 'again')",
        ],
    )
    .await;

    let chunks = f.plan("heap", 500).await;
    // rows on pages added after planning land in the open last chunk
    f.execute("INSERT INTO heap SELECT i, 'late' FROM generate_series(5001, 6000) i")
        .await;
    let mut batches = Vec::new();
    for chunk in chunks.iter().rev().cloned() {
        batches.extend(f.read_chunk(chunk, 100, MAX_BATCH_BYTES).await);
    }

    assert!(chunks.len() >= 5, "{chunks:?}");
    assert!(
        chunks
            .iter()
            .all(|chunk| chunk.key.is_empty() && matches!(chunk.split, ChunkSplit::Pages { .. }))
    );
    assert_eq!(chunks[0].start, None);
    assert_eq!(chunks.last().unwrap().end, None);
    assert_eq!(ids(&batches), [1].into_iter().chain(1..=6000).collect::<Vec<_>>());
    assert!(batches.iter().all(|batch| batch.batch().num_rows() <= 100));
    assert!(batches.iter().all(|batch| identity(batch.batch()).is_empty()));
}

#[tokio::test]
async fn reads_each_leaf_of_a_partitioned_table_without_a_primary_key_by_its_pages() {
    let f = Fixture::new(
        "heap_parts",
        &[
            "CREATE TABLE heap_parts (id int, region text) PARTITION BY LIST (region)",
            "CREATE TABLE heap_parts_eu PARTITION OF heap_parts FOR VALUES IN ('eu')",
            "CREATE TABLE heap_parts_us PARTITION OF heap_parts FOR VALUES IN ('us')",
            "INSERT INTO heap_parts SELECT i, CASE WHEN i % 2 = 0 THEN 'eu' ELSE 'us' END \
             FROM generate_series(1, 2000) i",
        ],
    )
    .await;

    let chunks = f.plan("heap_parts", 300).await;
    let mut batches = Vec::new();
    for chunk in chunks.clone() {
        batches.extend(f.read_chunk(chunk, 1000, MAX_BATCH_BYTES).await);
    }

    assert_eq!(cdcx_core::count_partitions(&chunks), 2);
    assert!(chunks.len() > 2, "{chunks:?}");
    assert_eq!(ids(&batches), (1..=2000).collect::<Vec<_>>());
}

#[tokio::test]
async fn plans_page_range_chunks_by_rows_sampled_across_the_table_not_its_head() {
    // a queue whose oldest rows were deleted: its first pages hold no live row until vacuum reclaims them
    let f = Fixture::new(
        "queue",
        &[
            "CREATE TABLE queue (id int, body text) WITH (autovacuum_enabled = false)",
            "INSERT INTO queue SELECT i, repeat('x', 100) FROM generate_series(1, 20000) i",
            "DELETE FROM queue WHERE id <= 10000",
        ],
    )
    .await;

    let chunks = f.plan("queue", 1000).await;

    // ten thousand live rows in chunks of about a thousand
    assert!(chunks.len() >= 5, "{chunks:?}");
}

#[tokio::test]
async fn reads_a_leaf_s_page_range_chunks_while_another_leaf_is_added_or_rewritten() {
    let f = Fixture::new(
        "leaves",
        &[
            "CREATE TABLE leaves (id int, region text) PARTITION BY LIST (region)",
            "CREATE TABLE leaves_eu PARTITION OF leaves FOR VALUES IN ('eu')",
            "CREATE TABLE leaves_us PARTITION OF leaves FOR VALUES IN ('us')",
            "INSERT INTO leaves SELECT i, CASE WHEN i % 2 = 0 THEN 'eu' ELSE 'us' END FROM generate_series(1, 200) i",
        ],
    )
    .await;
    let chunks = f.plan("leaves", 1000).await;
    f.execute("CREATE TABLE leaves_ap PARTITION OF leaves FOR VALUES IN ('ap')")
        .await;
    f.execute("VACUUM FULL leaves_us").await;

    let chunk = |name: &str| {
        chunks
            .iter()
            .find(|chunk| chunk.partition.as_ref().is_some_and(|p| p.name.ends_with(name)))
            .unwrap()
            .clone()
    };
    let eu = f.read_chunk(chunk("leaves_eu"), 1000, MAX_BATCH_BYTES).await;
    let options = SnapshotOptions {
        chunk: chunk("leaves_us"),
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts::default(),
        batch_rows: 10,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let err = PostgresSnapshot::start(&f.connection, options)
        .await
        .err()
        .unwrap()
        .to_string();

    // only the rewritten leaf's chunks name storage that moved
    assert_eq!(ids(&eu), (1..=100).map(|i| i * 2).collect::<Vec<_>>());
    assert!(err.contains("pages of storage"), "{err}");
}

#[tokio::test]
async fn reads_the_partitions_a_table_planned_without_any_has_when_its_chunk_runs() {
    let f = Fixture::new(
        "bare_parent",
        &[
            "CREATE TABLE bare_parent (id int, region text) PARTITION BY LIST (region)",
            "CREATE TABLE bare_parent_eu (id int, region text)",
            "INSERT INTO bare_parent_eu SELECT i, 'eu' FROM generate_series(1, 300) i",
        ],
    )
    .await;
    let [chunk] = f.plan("bare_parent", 100).await.try_into().unwrap();
    // an attached table's rows were never changes of the table, so only its snapshot reads them; a partition
    // created since holds rows a snapshot read now reads as well, as any open chunk does
    f.execute("ALTER TABLE bare_parent ATTACH PARTITION bare_parent_eu FOR VALUES IN ('eu')")
        .await;
    f.execute("CREATE TABLE bare_parent_us PARTITION OF bare_parent FOR VALUES IN ('us')")
        .await;
    f.execute("INSERT INTO bare_parent SELECT i, 'us' FROM generate_series(301, 400) i")
        .await;

    let batches = f.read_chunk(chunk, 50, MAX_BATCH_BYTES).await;

    assert_eq!(ids(&batches), (1..=400).collect::<Vec<_>>());
    assert!(batches.iter().all(|batch| batch.batch().num_rows() <= 50));
}

#[tokio::test]
async fn fails_to_read_a_page_range_chunk_once_the_table_was_rewritten() {
    let f = Fixture::new(
        "rewritten",
        &["CREATE TABLE rewritten (id int)", "INSERT INTO rewritten VALUES (1)"],
    )
    .await;
    let [chunk] = f.plan("rewritten", 1000).await.try_into().unwrap();
    f.execute("VACUUM FULL rewritten").await;

    let options = SnapshotOptions {
        chunk,
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts::default(),
        batch_rows: 10,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let err = PostgresSnapshot::start(&f.connection, options)
        .await
        .err()
        .unwrap()
        .to_string();

    assert!(
        err.contains("public.rewritten") && err.contains("pages of storage"),
        "{err}"
    );
}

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
async fn reads_every_row_exactly_once_across_key_range_chunks() {
    let f = Fixture::new(
        "chunked",
        &[
            "CREATE TABLE chunked (id int PRIMARY KEY, body text)",
            "INSERT INTO chunked SELECT i, 'row ' || i FROM generate_series(1, 2000) i",
        ],
    )
    .await;

    let chunks = f.plan("chunked", 300).await;
    assert_eq!(chunks.len(), 7, "{chunks:?}");
    assert_eq!(chunks[0].start, None);
    assert_eq!(chunks[0].end, Some(vec![Some("301".to_owned())]));
    assert_eq!(chunks[1].start, Some(vec![Some("301".to_owned())]));
    assert_eq!(chunks[6].end, None);
    // keys added after planning, below the first bound and above the last, land in the open chunks
    f.client
        .batch_execute(
            "INSERT INTO chunked SELECT i, 'late' FROM generate_series(2001, 2400) i UNION ALL SELECT -5, 'early'",
        )
        .await
        .unwrap();
    let mut batches = Vec::new();
    for chunk in chunks.into_iter().rev() {
        batches.extend(f.read_chunk(chunk, 100, MAX_BATCH_BYTES).await);
    }

    assert!(batches.iter().all(|b| b.table() == &TableRef::new("public", "chunked")));
    assert_eq!(ids(&batches), [-5].into_iter().chain(1..=2400).collect::<Vec<_>>());
}

#[tokio::test]
async fn splits_a_composite_key_within_its_leading_column() {
    let f = Fixture::new(
        "composite",
        &[
            "CREATE TABLE composite (tenant int, code text, id int UNIQUE, PRIMARY KEY (tenant, code))",
            "INSERT INTO composite SELECT 1, 'c' || lpad(i::text, 4, '0'), i FROM generate_series(1, 100) i",
        ],
    )
    .await;

    let chunks = f.plan("composite", 30).await;

    assert_eq!(chunks.len(), 4);
    assert_eq!(chunks[0].key, ["tenant", "code"]);
    assert_eq!(
        chunks[1].start,
        Some(vec![Some("1".to_owned()), Some("c0031".to_owned())])
    );
    let mut batches = Vec::new();
    for chunk in chunks {
        batches.extend(f.read_chunk(chunk, 1000, MAX_BATCH_BYTES).await);
    }
    assert_eq!(ids(&batches), (1..=100).collect::<Vec<_>>());
}

#[tokio::test]
async fn fails_to_read_a_chunk_once_the_primary_key_changed() {
    let f = Fixture::new(
        "rekeyed",
        &["CREATE TABLE rekeyed (id int PRIMARY KEY, code int NOT NULL)"],
    )
    .await;
    let [chunk] = f.plan("rekeyed", 1000).await.try_into().unwrap();
    f.client
        .batch_execute("ALTER TABLE rekeyed DROP CONSTRAINT rekeyed_pkey, ADD PRIMARY KEY (code)")
        .await
        .unwrap();

    let options = SnapshotOptions {
        chunk,
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts::default(),
        batch_rows: 10,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let err = PostgresSnapshot::start(&f.connection, options)
        .await
        .err()
        .unwrap()
        .to_string();

    assert!(err.contains("(code integer)") && err.contains("(id integer)"), "{err}");
}

#[tokio::test]
async fn reads_a_partitioned_table_one_leaf_partition_at_a_time_under_its_root() {
    let f = Fixture::new(
        "tree",
        &[
            "CREATE TABLE tree (id int, region text, PRIMARY KEY (id, region)) PARTITION BY LIST (region)",
            "CREATE TABLE tree_eu PARTITION OF tree FOR VALUES IN ('eu')",
            "CREATE TABLE tree_us (region text NOT NULL, id int NOT NULL)",
            "ALTER TABLE tree ATTACH PARTITION tree_us FOR VALUES IN ('us')",
            "CREATE TABLE tree_ap PARTITION OF tree FOR VALUES IN ('ap') PARTITION BY RANGE (id)",
            "CREATE TABLE tree_ap_low PARTITION OF tree_ap FOR VALUES FROM (0) TO (100)",
            "CREATE SCHEMA archive",
            "CREATE TABLE archive.\"Tree Old\" PARTITION OF tree FOR VALUES IN ('old')",
            "INSERT INTO tree VALUES (1, 'eu'), (2, 'us'), (3, 'ap'), (4, 'eu'), (5, 'eu'), (6, 'old')",
        ],
    )
    .await;

    let chunks = f.plan("tree", 2).await;

    // each leaf is split apart by its own primary key index; the nested partitioned table holds no rows itself
    let partitions: Vec<Option<&str>> = chunks
        .iter()
        .map(|chunk| chunk.partition.as_ref().map(|partition| partition.name.as_str()))
        .collect();
    assert_eq!(
        partitions,
        [
            Some("archive.\"Tree Old\""),
            Some("public.tree_ap_low"),
            Some("public.tree_eu"),
            Some("public.tree_eu"),
            Some("public.tree_us")
        ]
    );
    assert_eq!(chunks[3].start, Some(vec![Some("5".to_owned()), Some("eu".to_owned())]));
    assert_eq!(
        chunks[2].partition.as_ref().map(|partition| partition.bound.as_str()),
        Some("FOR VALUES IN ('eu')")
    );
    let mut rows_read = Vec::new();
    for chunk in chunks {
        for batch in f.read_chunk(chunk, 10, MAX_BATCH_BYTES).await {
            assert_eq!(batch.table(), &TableRef::new("public", "tree"));
            rows_read.extend(rows(batch.batch(), &["id", "region"]));
        }
    }
    rows_read.sort();
    assert_eq!(
        rows_read,
        [
            "id=1 region=eu",
            "id=2 region=us",
            "id=3 region=ap",
            "id=4 region=eu",
            "id=5 region=eu",
            "id=6 region=old"
        ]
    );
}

#[tokio::test]
async fn fails_a_chunk_whose_partition_left_the_table_since_planning() {
    let f = Fixture::new(
        "split",
        &[
            "CREATE TABLE split (id int PRIMARY KEY) PARTITION BY RANGE (id)",
            "CREATE TABLE split_low PARTITION OF split FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE split_high PARTITION OF split FOR VALUES FROM (10) TO (20)",
            "INSERT INTO split VALUES (1), (11)",
        ],
    )
    .await;
    let chunks = f.plan("split", 1000).await;
    f.execute("ALTER TABLE split DETACH PARTITION split_high").await;
    let [high] = chunks
        .into_iter()
        .filter(|chunk| {
            chunk
                .partition
                .as_ref()
                .is_some_and(|partition| partition.name == "public.split_high")
        })
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();

    let options = SnapshotOptions {
        chunk: high,
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts::default(),
        batch_rows: 10,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let err = PostgresSnapshot::start(&f.connection, options)
        .await
        .err()
        .unwrap()
        .to_string();

    assert!(
        err.contains("public.split_high") && err.contains("public.split") && err.contains("snapshot"),
        "{err}"
    );
}

#[tokio::test]
async fn fails_a_chunk_whose_partition_was_replaced_between_batches() {
    let f = Fixture::new(
        "moved",
        &[
            "CREATE TABLE moved (id int PRIMARY KEY) PARTITION BY RANGE (id)",
            "CREATE TABLE moved_low PARTITION OF moved FOR VALUES FROM (0) TO (10)",
            "INSERT INTO moved SELECT generate_series(1, 5)",
        ],
    )
    .await;
    let [chunk] = f.plan("moved", 1000).await.try_into().unwrap();
    let options = SnapshotOptions {
        chunk,
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts::default(),
        batch_rows: 2,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let mut snapshot = PostgresSnapshot::start(&f.connection, options).await.unwrap();
    snapshot.next_batch().await.unwrap().unwrap();
    // another table under the partition's name, with other rows
    f.execute(
        "ALTER TABLE moved DETACH PARTITION moved_low; ALTER TABLE moved_low RENAME TO moved_old; \
         CREATE TABLE moved_low PARTITION OF moved FOR VALUES FROM (0) TO (10); \
         INSERT INTO moved SELECT generate_series(1, 5)",
    )
    .await;

    let err = snapshot.next_batch().await.unwrap_err().to_string();

    assert!(err.contains("public.moved_low") && err.contains("snapshot"), "{err}");
}

#[tokio::test]
async fn fails_a_chunk_whose_partition_was_attached_again_under_another_bound() {
    let f = Fixture::new(
        "rebound",
        &[
            "CREATE TABLE rebound (id int PRIMARY KEY) PARTITION BY RANGE (id)",
            "CREATE TABLE rebound_low PARTITION OF rebound FOR VALUES FROM (0) TO (10)",
        ],
    )
    .await;
    let [chunk] = f.plan("rebound", 1000).await.try_into().unwrap();
    f.execute(
        "ALTER TABLE rebound DETACH PARTITION rebound_low; \
         ALTER TABLE rebound ATTACH PARTITION rebound_low FOR VALUES FROM (0) TO (20)",
    )
    .await;

    let options = SnapshotOptions {
        chunk,
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts::default(),
        batch_rows: 10,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let err = PostgresSnapshot::start(&f.connection, options)
        .await
        .err()
        .unwrap()
        .to_string();

    assert!(
        err.contains("public.rebound_low") && err.contains("TO (10)") && err.contains("TO (20)"),
        "{err}"
    );
}

#[tokio::test]
async fn fails_a_chunk_naming_a_partition_of_a_table_that_has_none() {
    let f = Fixture::new("flat", &["CREATE TABLE flat (id int PRIMARY KEY)"]).await;
    let [mut chunk] = f.plan("flat", 1000).await.try_into().unwrap();
    assert_eq!(chunk.partition, None);
    chunk.partition = Some(SnapshotPartition {
        name: "public.flat".to_owned(),
        bound: "FOR VALUES IN (1)".to_owned(),
    });

    let options = SnapshotOptions {
        chunk,
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts::default(),
        batch_rows: 10,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let err = PostgresSnapshot::start(&f.connection, options)
        .await
        .err()
        .unwrap()
        .to_string();

    assert!(err.contains("public.flat") && err.contains("partition"), "{err}");
}

#[tokio::test]
async fn fails_a_chunk_whose_bound_holds_null() {
    let f = Fixture::new("flat", &["CREATE TABLE flat (id int PRIMARY KEY)"]).await;
    let [mut chunk] = f.plan("flat", 1000).await.try_into().unwrap();
    chunk.start = Some(vec![None]);

    let options = SnapshotOptions {
        chunk,
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts::default(),
        batch_rows: 10,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let err = PostgresSnapshot::start(&f.connection, options)
        .await
        .err()
        .unwrap()
        .to_string();

    assert!(
        err.contains("public.flat") && err.contains("id") && err.contains("NULL"),
        "{err}"
    );
}

#[test]
fn serializes_a_chunk_as_a_plain_value() {
    let chunk = SnapshotChunk {
        table: TableRef::new("public", "tree"),
        partition: Some(SnapshotPartition {
            name: "public.tree_eu".to_owned(),
            bound: "FOR VALUES IN ('eu')".to_owned(),
        }),
        key: vec!["id".to_owned(), "region".to_owned()],
        key_types: vec!["integer".to_owned(), "text".to_owned()],
        start: Some(vec![Some("4".to_owned()), Some("eu".to_owned())]),
        end: None,
        split: ChunkSplit::Identity,
    };

    let json = serde_json::to_string(&chunk).unwrap();

    assert_eq!(serde_json::from_str::<SnapshotChunk>(&json).unwrap(), chunk);
}

#[tokio::test]
async fn snapshot_and_change_batches_share_schema_and_values_for_every_type() {
    let f = Fixture::new(
        "every_type",
        &[
            "CREATE TYPE mood AS ENUM ('sad', 'happy')",
            "CREATE DOMAIN price AS numeric(12, 2)",
            "CREATE TYPE address AS (street text, zip int, tags text[])",
            "CREATE TABLE every_type (id int PRIMARY KEY, flag bool, small int2, big int8, o oid, r real, \
             d double precision, amount numeric(10, 3), wide numeric(50, 5), free numeric, cost price, \
             costs price[], bytes bytea, day date, at_time time, at timestamp, at_tz timestamptz, span interval, \
             spans interval[], uid uuid, doc json, docb jsonb, code char(3), label varchar(10), feeling mood, \
             feelings mood[], numbers int[], days date[], words text[], range int4range, cash money, addr inet, \
             pt point, bits bit(4), lsn pg_lsn, x xml, home address, homes address[], boxes box[], twice int GENERATED ALWAYS AS (id * 2) STORED, gone int)",
            "ALTER TABLE every_type DROP COLUMN gone",
        ],
    )
    .await;
    f.publish(&["every_type"]).await;
    let start = f.position().await;
    f.execute(
        "INSERT INTO every_type (id, flag, small, big, o, r, d, amount, wide, free, cost, costs, bytes, day, \
         at_time, at, at_tz, span, spans, uid, doc, docb, code, label, feeling, feelings, numbers, days, words, \
         range, cash, addr, pt, bits, lsn, x, home, homes, boxes) VALUES (1, true, -3, 9007199254740993, 4294967295, 0.1, 0.1, \
         -1234567.125, 123456789012345678901234567890123456789012345.12345, 1::numeric / 3, 7.25, '{1.5,NULL}', \
         '\\x00ff', '2024-02-29', '12:34:56.5', 'infinity', '-infinity', \
         '1 year 2 mons 3 days 04:05:06.5', '{\"-1 days +02:00:00\"}', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', \
         '{\"b\": 1,   \"a\": [1, 2]}', '{\"b\": 1, \"a\": [1, 2]}', 'ab', 'xyz', 'happy', '{sad,happy}', \
         '[0:1]={7,8}', '{2024-01-01,NULL}', '{\"a,b\",NULL,\"\"}', '[1,5)', 12.5, '10.0.0.1/8', '(1,2)', \
         B'1010', '16/B374D848', '<a>1</a>', ROW('Main St, 1', 12345, '{a,\"b c\"}'), \
         ARRAY[ROW('x', 1, NULL)::address, NULL], '{(1,1),(0,0);(2,2),(1,1)}'), (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, \
         NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, \
         NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    )
    .await;
    let stop = f.position().await;

    let (changes, _) = f.read_all(f.options(&["every_type"], start, stop)).await;
    let snapshot = f.snapshot("every_type", 100).await;

    let (changes, snapshot) = (changes[0].batch(), snapshot[0].batch());
    assert_eq!(changes.schema(), snapshot.schema());
    let data_columns: Vec<String> = changes
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .filter(|name| !name.starts_with("_cdc_"))
        .collect();
    assert!(!data_columns.contains(&"twice".to_owned()));
    let data_columns: Vec<&str> = data_columns.iter().map(String::as_str).collect();
    assert_eq!(rows(snapshot, &data_columns), rows(changes, &data_columns));
    assert_eq!(
        rows(
            changes,
            &[
                "home", "homes", "boxes", "at", "at_tz", "span", "cash", "wide", "free", "days"
            ]
        )[0],
        "home=(\"Main St, 1\",12345,\"{a,\"\"b c\"\"}\") homes=[(x,1,), ] \
         boxes=[(1,1),(0,0), (2,2),(1,1)] at=9999-12-31T23:59:59.999999 at_tz=0001-01-01T00:00:00 span=14 mons 3 days 4 hours 5 mins 6.500000000 secs cash=1250 wide=123456789012345678901234567890123456789012345.12345 free=0.33333333333333333333 \
         days=[2024-01-01, ]"
    );
}

#[tokio::test]
async fn fails_to_read_a_chunk_once_a_key_type_changed() {
    let f = Fixture::new("retyped", &["CREATE TABLE retyped (id int PRIMARY KEY)"]).await;
    let [chunk] = f.plan("retyped", 1000).await.try_into().unwrap();
    f.client
        .batch_execute("ALTER TABLE retyped ALTER COLUMN id TYPE text")
        .await
        .unwrap();

    let options = SnapshotOptions {
        chunk,
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts::default(),
        batch_rows: 10,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let err = PostgresSnapshot::start(&f.connection, options)
        .await
        .err()
        .unwrap()
        .to_string();

    assert!(err.contains("integer") && err.contains("text"), "{err}");
}

#[tokio::test]
async fn stays_failed_after_an_error_instead_of_ending_cleanly() {
    let f = Fixture::new(
        "snap_broken",
        &[
            "CREATE TABLE snap_broken (id int PRIMARY KEY)",
            "INSERT INTO snap_broken VALUES (1), (2)",
        ],
    )
    .await;
    let [chunk] = f.plan("snap_broken", 1000).await.try_into().unwrap();
    let options = SnapshotOptions {
        chunk,
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts::default(),
        batch_rows: 10,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let mut snapshot = PostgresSnapshot::start(&f.connection, options).await.unwrap();
    f.execute("DROP TABLE snap_broken").await;

    let first = snapshot.next_batch().await;
    let second = snapshot.next_batch().await;

    assert!(first.is_err(), "{first:?}");
    let err = second.unwrap_err().to_string();
    assert!(err.contains("failed"), "{err}");
}

#[tokio::test]
async fn reads_every_row_once_across_chunks_of_text_timestamp_and_quoted_keys() {
    let f = Fixture::new(
        "odd_keys",
        &[
            "CREATE TABLE odd_keys (\"Label\" text, at timestamptz, ratio float8, id int UNIQUE NOT NULL, \
             PRIMARY KEY (\"Label\", at, ratio))",
            "INSERT INTO odd_keys SELECT CASE WHEN i % 3 = 0 THEN 'b''x' WHEN i % 3 = 1 THEN 'A ä' ELSE 'a' END, \
             timestamptz '2024-01-01 00:00:00.123456+00' + i * interval '1 hour 0.000001 sec', 0.1 * i, i \
             FROM generate_series(1, 50) i",
        ],
    )
    .await;

    let chunks = f.plan("odd_keys", 7).await;

    assert_eq!(chunks.len(), 8);
    let mut batches = Vec::new();
    for chunk in chunks {
        batches.extend(f.read_chunk(chunk, 1000, MAX_BATCH_BYTES).await);
    }
    assert_eq!(ids(&batches), (1..=50).collect::<Vec<_>>());
}

#[tokio::test]
async fn plans_exact_multiples_and_single_row_chunks() {
    let f = Fixture::new(
        "exact",
        &[
            "CREATE TABLE exact (id int PRIMARY KEY)",
            "INSERT INTO exact SELECT generate_series(1, 6)",
        ],
    )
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
async fn holds_no_transaction_or_lock_between_batches_and_follows_a_column_added_mid_chunk() {
    let f = Fixture::new(
        "snap_short",
        &[
            "CREATE TABLE snap_short (id int PRIMARY KEY, label text)",
            "INSERT INTO snap_short SELECT i, 'row ' || i FROM generate_series(1, 5) i",
        ],
    )
    .await;
    let [chunk] = f.plan("snap_short", 1000).await.try_into().unwrap();
    let options = SnapshotOptions {
        chunk,
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts::default(),
        batch_rows: 2,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let mut snapshot = PostgresSnapshot::start(&f.connection, options).await.unwrap();
    let first = snapshot.next_batch().await.unwrap().unwrap();

    let open = f
        .client
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
             AND pid <> pg_backend_pid() AND (xact_start IS NOT NULL OR backend_xmin IS NOT NULL)",
            &[],
        )
        .await
        .unwrap()
        .get::<_, i64>(0);
    assert_eq!(open, 0, "a snapshot backend holds a transaction between batches");
    // a table rewrite needs the exclusive lock, which a held share lock would block
    f.client
        .batch_execute(
            "SET lock_timeout = '2s'; ALTER TABLE snap_short ADD COLUMN extra int DEFAULT 7; \
             DELETE FROM snap_short WHERE id = 4; INSERT INTO snap_short VALUES (6, 'late', 8)",
        )
        .await
        .unwrap();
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
async fn fails_a_chunk_whose_table_was_dropped_and_created_again_between_batches() {
    let f = Fixture::new(
        "snap_recreated",
        &[
            "CREATE TABLE snap_recreated (id int PRIMARY KEY)",
            "INSERT INTO snap_recreated SELECT generate_series(1, 5)",
        ],
    )
    .await;
    let [chunk] = f.plan("snap_recreated", 1000).await.try_into().unwrap();
    let options = SnapshotOptions {
        chunk,
        position: f.position().await,
        position_wait: Duration::ZERO,
        timeouts: SnapshotTimeouts::default(),
        batch_rows: 2,
        batch_bytes: MAX_BATCH_BYTES,
    };
    let mut snapshot = PostgresSnapshot::start(&f.connection, options).await.unwrap();
    snapshot.next_batch().await.unwrap().unwrap();
    f.execute(
        "DROP TABLE snap_recreated; CREATE TABLE snap_recreated (id int PRIMARY KEY); \
         INSERT INTO snap_recreated SELECT generate_series(1, 5)",
    )
    .await;

    let err = snapshot.next_batch().await.unwrap_err().to_string();

    assert!(
        err.contains("public.snap_recreated") && err.contains("snapshot"),
        "{err}"
    );
}

#[tokio::test]
async fn reads_a_table_with_an_inheritance_child_without_locking_the_child() {
    let f = Fixture::new(
        "snap_parent",
        &[
            "CREATE TABLE snap_parent (id int PRIMARY KEY)",
            "CREATE TABLE snap_child () INHERITS (snap_parent)",
            "INSERT INTO snap_parent VALUES (1), (2)",
            "INSERT INTO snap_child VALUES (3)",
        ],
    )
    .await;
    let [chunk] = f.plan("snap_parent", 1000).await.try_into().unwrap();
    // a session that waits on the child's lock, as DDL on the child would, must not stall the parent's snapshot
    f.client
        .batch_execute("BEGIN; LOCK TABLE snap_child IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap();

    let batches = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        f.read_chunk(chunk, 10, MAX_BATCH_BYTES),
    )
    .await
    .expect("the snapshot waited on a lock of the inheritance child");
    f.execute("ROLLBACK").await;

    assert_eq!(ids(&batches), [1, 2]);
}
