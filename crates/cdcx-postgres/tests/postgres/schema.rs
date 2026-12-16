use arrow_schema::DataType;
use cdcx_postgres::Lsn;

use crate::fixture::{Fixture, rows};

fn names(batch: &cdcx_core::ChangeBatch<Lsn>) -> Vec<String> {
    batch
        .batch()
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .filter(|name| !name.starts_with("_cdc_"))
        .collect()
}

#[tokio::test]
async fn starts_a_new_batch_at_each_change_of_a_table_definition() {
    let f = Fixture::new(
        "evolve",
        &["CREATE TABLE evolve (id int PRIMARY KEY, size int, gone text)"],
    )
    .await;
    f.publish(&["evolve"]).await;
    let start = f.position().await;
    f.execute("INSERT INTO evolve VALUES (1, 10, 'a')").await;
    f.execute("ALTER TABLE evolve ADD COLUMN label text").await;
    f.execute("INSERT INTO evolve VALUES (2, 20, 'b', 'two')").await;
    f.execute("ALTER TABLE evolve DROP COLUMN gone").await;
    f.execute("INSERT INTO evolve VALUES (3, 30, 'three')").await;
    f.execute("ALTER TABLE evolve ALTER COLUMN size TYPE bigint").await;
    f.execute("INSERT INTO evolve VALUES (4, 40, 'four')").await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["evolve"], start, stop)).await;

    assert_eq!(
        batches.iter().map(names).collect::<Vec<_>>(),
        [
            vec!["id", "size", "gone"],
            vec!["id", "size", "gone", "label"],
            vec!["id", "size", "label"],
            vec!["id", "size", "label"],
        ]
    );
    let size_types: Vec<DataType> = batches
        .iter()
        .map(|b| b.batch().schema().field_with_name("size").unwrap().data_type().clone())
        .collect();
    assert_eq!(
        size_types,
        [DataType::Int32, DataType::Int32, DataType::Int32, DataType::Int64]
    );
    assert_eq!(
        rows(batches[3].batch(), &["id", "size", "label"]),
        ["id=4 size=40 label=four"]
    );
}

#[tokio::test]
async fn reads_a_column_whose_type_was_created_after_the_start_position() {
    let f = Fixture::new("late_type", &["CREATE TABLE late_type (id int PRIMARY KEY)"]).await;
    f.publish(&["late_type"]).await;
    let start = f.position().await;
    f.execute("CREATE TYPE late_mood AS ENUM ('calm', 'busy')").await;
    f.execute("CREATE TYPE late_pair AS (mood late_mood, n int)").await;
    f.execute("ALTER TABLE late_type ADD COLUMN mood late_mood, ADD COLUMN pair late_pair")
        .await;
    f.execute("INSERT INTO late_type VALUES (1, 'busy', ROW('calm', 2))")
        .await;
    let stop = f.position().await;

    let (batches, _) = f.read_all(f.options(&["late_type"], start, stop)).await;

    assert_eq!(
        rows(batches[0].batch(), &["id", "mood", "pair"]),
        ["id=1 mood=busy pair=(calm,2)"]
    );
}
