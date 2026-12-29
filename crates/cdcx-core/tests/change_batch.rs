#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, Int32Array, RecordBatch, StringArray, TimestampNanosecondArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use cdcx_core::{
    COMMIT_TIMESTAMP_COLUMN, ChangeBatch, ChangeColumnsBuilder, Error, IDENTITY_METADATA, OPERATION_COLUMN, Operation,
    POSITION_COLUMN, TableRef, UNAVAILABLE_COLUMN, identity_columns,
};

fn data_batch(ids: Vec<i32>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(ids)) as ArrayRef]).unwrap()
}

fn positions(values: Vec<u64>) -> ArrayRef {
    Arc::new(UInt64Array::from(values))
}

#[test]
fn operation_names_are_stable() {
    assert_eq!(Operation::Insert.as_str(), "insert");
    assert_eq!(Operation::Update.as_str(), "update");
    assert_eq!(Operation::Delete.as_str(), "delete");
    assert_eq!(Operation::Truncate.as_str(), "truncate");
    assert_eq!(Operation::Snapshot.as_str(), "snapshot");
}

#[test]
fn table_ref_displays_schema_and_name() {
    assert_eq!(TableRef::new("public", "orders").to_string(), "public.orders");
}

#[test]
fn change_batch_appends_metadata_columns_after_data() {
    let mut changes = ChangeColumnsBuilder::new();
    changes.append(Operation::Insert, 1_000);
    changes.mark_unavailable("big");
    changes.append(Operation::Update, 2_000);
    let changes = changes.finish(positions(vec![10, 20])).unwrap();

    let batch = ChangeBatch::try_new(
        TableRef::new("public", "orders"),
        data_batch(vec![1, 2]),
        changes,
        &[0],
        20u64,
    )
    .unwrap();

    let names: Vec<&str> = batch
        .batch()
        .schema_ref()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(
        names,
        [
            "id",
            OPERATION_COLUMN,
            COMMIT_TIMESTAMP_COLUMN,
            POSITION_COLUMN,
            UNAVAILABLE_COLUMN
        ]
    );

    let ops = batch.batch().column(1).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(ops.value(0), "insert");
    assert_eq!(ops.value(1), "update");
    let unavailable = batch.batch().column(4).as_list::<i32>();
    assert_eq!(unavailable.value(0).len(), 0);
    assert_eq!(unavailable.value(1).as_string::<i32>().value(0), "big");

    let commit = batch.batch().column(2);
    assert_eq!(
        commit.data_type(),
        &DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
    );
    let commit = commit.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
    assert_eq!(commit.value(1), 2_000);

    assert_eq!(batch.table(), &TableRef::new("public", "orders"));
    assert_eq!(batch.position(), &20u64);
}

#[test]
fn change_columns_reject_position_length_mismatch() {
    let mut changes = ChangeColumnsBuilder::new();
    changes.append(Operation::Insert, 1_000);
    let err = changes.finish(positions(vec![10, 20])).unwrap_err();
    assert!(
        matches!(
            err,
            Error::RowCountMismatch {
                expected: 1,
                actual: 2,
                ..
            }
        ),
        "{err}"
    );
}

#[test]
fn change_batch_rejects_row_count_mismatch() {
    let mut changes = ChangeColumnsBuilder::new();
    changes.append(Operation::Insert, 1_000);
    let changes = changes.finish(positions(vec![10])).unwrap();

    let err = ChangeBatch::try_new(
        TableRef::new("public", "orders"),
        data_batch(vec![1, 2]),
        changes,
        &[0],
        10u64,
    )
    .unwrap_err();
    assert!(
        matches!(
            err,
            Error::RowCountMismatch {
                expected: 2,
                actual: 1,
                ..
            }
        ),
        "{err}"
    );
    assert!(err.to_string().contains("public.orders"), "{err}");
}

#[test]
fn change_batch_rejects_data_column_with_reserved_prefix() {
    let schema = Arc::new(Schema::new(vec![Field::new("_cdc_op", DataType::Int32, false)]));
    let data = RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1])) as ArrayRef]).unwrap();
    let mut changes = ChangeColumnsBuilder::new();
    changes.append(Operation::Insert, 1_000);
    let changes = changes.finish(positions(vec![10])).unwrap();

    let err = ChangeBatch::try_new(TableRef::new("public", "orders"), data, changes, &[0], 10u64).unwrap_err();
    assert!(matches!(err, Error::ReservedColumnName { .. }), "{err}");
    assert!(err.to_string().contains("_cdc_op"), "{err}");
}

fn two_columns() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("label", DataType::Int32, true).with_metadata(std::collections::HashMap::from([(
            "other".to_owned(),
            "kept".to_owned(),
        )])),
    ]));
    let column = || Arc::new(Int32Array::from(vec![1])) as ArrayRef;
    RecordBatch::try_new(schema, vec![column(), column()]).unwrap()
}

fn one_insert() -> cdcx_core::ChangeColumns {
    let mut changes = ChangeColumnsBuilder::new();
    changes.append(Operation::Insert, 1_000);
    changes.finish(positions(vec![10])).unwrap()
}

#[test]
fn change_batch_marks_the_row_identity_columns_in_their_field_metadata() {
    let batch = ChangeBatch::try_new(
        TableRef::new("public", "orders"),
        two_columns(),
        one_insert(),
        &[1],
        10u64,
    )
    .unwrap();

    let schema = batch.batch().schema();
    assert_eq!(identity_columns(&schema), ["label"]);
    assert_eq!(schema.field(0).metadata().get(IDENTITY_METADATA), None);
    assert_eq!(
        schema.field(1).metadata().get(IDENTITY_METADATA).map(String::as_str),
        Some("true")
    );
    assert_eq!(
        schema.field(1).metadata().get("other").map(String::as_str),
        Some("kept")
    );
}

#[test]
fn change_batch_marks_no_column_of_a_table_without_row_identity() {
    let table = TableRef::new("public", "orders");

    let batch = ChangeBatch::try_new(table, two_columns(), one_insert(), &[], 10u64).unwrap();

    assert!(identity_columns(&batch.batch().schema()).is_empty());
}

#[test]
fn change_batch_rejects_a_row_identity_past_its_columns() {
    let table = TableRef::new("public", "orders");

    let past = ChangeBatch::try_new(table, two_columns(), one_insert(), &[2], 10u64).unwrap_err();

    assert!(matches!(past, Error::IdentityColumnMissing { column: 2, .. }), "{past}");
}

#[test]
fn table_ref_round_trips_through_json() {
    let table = TableRef::new("public", "orders");
    let json = serde_json::to_string(&table).unwrap();
    assert_eq!(serde_json::from_str::<TableRef>(&json).unwrap(), table);
}
