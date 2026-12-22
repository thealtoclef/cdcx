use std::collections::BTreeMap;

use arrow_array::{Int32Array, RecordBatch, StringArray};
use cdcx_core::BatchStream;
use cdcx_postgres::{Lsn, PostgresReader};

use crate::fixture::Fixture;

const ROWS: i32 = 30;
const INTERRUPT_AFTER: i32 = 12;

struct DurableState {
    destination: BTreeMap<i32, String>,
    checkpoint: String,
}

struct Caller {
    reader: PostgresReader,
    durable: DurableState,
}

impl Caller {
    async fn start(f: &Fixture, durable: DurableState, stop: Lsn) -> Self {
        let start = durable.position();
        let mut options = f.options(&["items"], start, stop);
        options.batch_rows = 1;
        options.stored = Some(start);
        let reader = PostgresReader::start(&f.connection, options).await.unwrap();
        Self { reader, durable }
    }

    async fn interrupt_after(mut self, count: i32, store_last: bool) -> DurableState {
        for expected_id in 1..=count {
            let batch = self.reader.next_batch().await.unwrap().unwrap();
            assert_eq!(self.durable.apply(batch.batch()), expected_id);
            // The destination write is durable even if the checkpoint write does not happen.
            if expected_id != count || store_last {
                self.durable.checkpoint = serde_json::to_string(batch.position()).unwrap();
            }
        }
        drop(self.reader);
        self.durable
    }

    async fn finish(mut self, mut required_replay: Option<i32>) -> DurableState {
        while let Some(batch) = self.reader.next_batch().await.unwrap() {
            let id = self.durable.apply(batch.batch());
            if required_replay == Some(id) {
                required_replay = None;
            }
            self.durable.checkpoint = serde_json::to_string(batch.position()).unwrap();
        }
        assert_eq!(required_replay, None, "an uncheckpointed row was not replayed");
        self.durable
    }
}

impl DurableState {
    fn new(start: Lsn) -> Self {
        Self {
            destination: BTreeMap::new(),
            checkpoint: serde_json::to_string(&start).unwrap(),
        }
    }

    fn position(&self) -> Lsn {
        serde_json::from_str(&self.checkpoint).unwrap()
    }

    fn apply(&mut self, batch: &RecordBatch) -> i32 {
        let id = insert_id(batch);
        let label = string_column(batch, "label");
        self.destination
            .entry(id)
            .and_modify(|stored| label.clone_into(stored))
            .or_insert_with(|| label.to_owned());
        id
    }
}

fn insert_id(batch: &RecordBatch) -> i32 {
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(string_column(batch, "_cdc_op"), "insert");
    batch
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .value(0)
}

fn string_column<'a>(batch: &'a RecordBatch, name: &str) -> &'a str {
    batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .value(0)
}

async fn fixture(name: &str) -> (Fixture, Lsn, Lsn) {
    let f = Fixture::new(name, &["CREATE TABLE items (id int PRIMARY KEY, label text)"]).await;
    f.publish(&["items"]).await;
    let start = f.position().await;
    for id in 1..=ROWS {
        f.execute(&format!("INSERT INTO items VALUES ({id}, 'label-{id}')"))
            .await;
    }
    let stop = f.position().await;
    (f, start, stop)
}

async fn assert_convergence_after_reader_interruption(name: &str, store_last: bool) {
    let (f, start, stop) = fixture(name).await;
    let durable = Caller::start(&f, DurableState::new(start), stop)
        .await
        .interrupt_after(INTERRUPT_AFTER, store_last)
        .await;
    let durable = Caller::start(&f, durable, stop)
        .await
        .finish((!store_last).then_some(INTERRUPT_AFTER))
        .await;

    assert_eq!(durable.destination.len(), ROWS as usize);
    for id in 1..=ROWS {
        assert_eq!(durable.destination.get(&id), Some(&format!("label-{id}")), "id={id}");
    }
}

#[tokio::test]
async fn converges_when_reader_is_dropped_before_checkpointing_the_last_applied_batch() {
    assert_convergence_after_reader_interruption("resume_before", false).await;
}

#[tokio::test]
async fn converges_when_reader_is_dropped_after_checkpointing_the_last_applied_batch() {
    assert_convergence_after_reader_interruption("resume_after", true).await;
}

#[tokio::test]
async fn acknowledges_only_the_durable_checkpoint_supplied_at_startup() {
    let (f, start, stop) = fixture("resume_wal").await;
    let durable = Caller::start(&f, DurableState::new(start), stop)
        .await
        .interrupt_after(ROWS, false)
        .await;
    let persisted = durable.position();
    let confirmed = f.confirmed_flush().await;
    assert!(
        confirmed <= persisted,
        "slot confirmed {confirmed} past checkpoint {persisted}"
    );

    let durable = Caller::start(&f, durable, stop).await.finish(Some(ROWS)).await;
    assert_eq!(f.confirmed_flush().await, persisted);

    // The slot advances only when the caller supplies the newly persisted checkpoint to another reader.
    let final_position = durable.position();
    assert!(final_position > persisted);
    Caller::start(&f, durable, final_position).await.finish(None).await;
    assert_eq!(f.confirmed_flush().await, final_position);
}

#[tokio::test]
async fn resumes_without_gaps_from_each_split_transaction_checkpoint() {
    const EXPECTED: [i32; 4] = [1, 2, 3, 4];
    let f = Fixture::new("resume_inside", &["CREATE TABLE items (id int PRIMARY KEY)"]).await;
    f.publish(&["items"]).await;
    let start = f.position().await;
    f.execute("BEGIN; INSERT INTO items VALUES (1), (2), (3); COMMIT").await;
    // A later transaction is still required after the final batch of the split transaction.
    f.execute("INSERT INTO items VALUES (4)").await;
    let stop = f.position().await;
    let mut options = f.options(&["items"], start, stop);
    options.batch_rows = 1;

    let mut reader = PostgresReader::start(&f.connection, options).await.unwrap();
    let mut checkpoints = Vec::new();
    while let Some(batch) = reader.next_batch().await.unwrap() {
        assert_eq!(Some(insert_id(batch.batch())), EXPECTED.get(checkpoints.len()).copied());
        checkpoints.push(serde_json::to_string(batch.position()).unwrap());
    }
    assert_eq!(checkpoints.len(), EXPECTED.len());

    for (index, checkpoint) in checkpoints.into_iter().enumerate() {
        let start = serde_json::from_str(&checkpoint).unwrap();
        let mut options = f.options(&["items"], start, stop);
        options.batch_rows = 1;
        let mut reader = PostgresReader::start(&f.connection, options).await.unwrap();
        let mut resumed = Vec::new();
        while let Some(batch) = reader.next_batch().await.unwrap() {
            resumed.push(insert_id(batch.batch()));
        }
        let required = &EXPECTED[index + 1..];
        assert!(
            EXPECTED.ends_with(&resumed) && resumed.ends_with(required),
            "checkpoint {checkpoint} after row {}: required suffix {required:?}, got {resumed:?}",
            EXPECTED[index]
        );
    }
}
