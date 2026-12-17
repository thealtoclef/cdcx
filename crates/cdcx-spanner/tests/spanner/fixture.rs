use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::cast;
use arrow_cast::display::array_value_to_string;
use arrow_schema::DataType;
use cdcx_core::{
    BatchStream, ChangeBatch, MAX_BATCH_BYTES, SnapshotChunk, SnapshotPlanOptions, TableRef, identity_columns,
};
use cdcx_spanner::{
    Connection, Credentials, ReadOptions, SnapshotOptions, SpannerPosition, SpannerReader, SpannerSnapshot,
    current_position, plan_snapshot,
};
use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
use google_cloud_lro::Poller;
use google_cloud_spanner::client::{DatabaseClient, Spanner};
use google_cloud_spanner::statement::Statement;
use google_cloud_spanner_admin_database_v1::client::DatabaseAdmin;
use google_cloud_spanner_admin_instance_v1::client::InstanceAdmin;
use google_cloud_spanner_admin_instance_v1::model::Instance;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage};

const PROJECT: &str = "projects/test";
const INSTANCE: &str = "projects/test/instances/cdcx";
pub const DATABASE: &str = "projects/test/instances/cdcx/databases/db";
/// the change stream most tests read, which records whole rows and the values a delete removed
pub const STREAM: &str = "changes";
pub const STREAM_DDL: &str =
    "CREATE CHANGE STREAM changes FOR ALL OPTIONS (value_capture_type = 'NEW_ROW_AND_OLD_VALUES')";

/// The emulator image tag the tests run on: a pinned release by default, any other through `CDCX_TEST_SPANNER`.
pub fn emulator_tag() -> String {
    std::env::var("CDCX_TEST_SPANNER").unwrap_or_else(|_| "1.5.61".to_owned())
}

/// a Spanner emulator of its own, with one GoogleSQL database
pub struct Fixture {
    pub connection: Connection,
    client: DatabaseClient,
    admin: DatabaseAdmin,
    _container: ContainerAsync<GenericImage>,
}

impl Fixture {
    pub async fn new(ddl: &[&str]) -> Self {
        let container = GenericImage::new("gcr.io/cloud-spanner-emulator/emulator", &emulator_tag())
            .with_exposed_port(9010.tcp())
            .with_exposed_port(9020.tcp())
            .with_wait_for(WaitFor::message_on_stderr("gRPC server listening"))
            .start()
            .await
            .expect("Docker must be running for the Spanner tests");
        let grpc = format!("127.0.0.1:{}", container.get_host_port_ipv4(9010).await.unwrap());
        let rest = format!("http://127.0.0.1:{}", container.get_host_port_ipv4(9020).await.unwrap());
        let instances = InstanceAdmin::builder()
            .with_endpoint(&rest)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .unwrap();
        // the emulator logs that it listens a moment before its forwarded REST port accepts requests
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while let Err(err) = instances.list_instances().set_parent(PROJECT).send().await {
            assert!(
                std::time::Instant::now() < deadline,
                "the emulator never answered: {err}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        instances
            .create_instance()
            .set_parent(PROJECT)
            .set_instance_id("cdcx")
            .set_instance(
                Instance::new()
                    .set_config(format!("{PROJECT}/instanceConfigs/emulator-config"))
                    .set_display_name("cdcx")
                    .set_node_count(1),
            )
            .poller()
            .until_done()
            .await
            .unwrap();
        let admin = DatabaseAdmin::builder()
            .with_endpoint(&rest)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .unwrap();
        admin
            .create_database()
            .set_parent(INSTANCE)
            .set_create_statement("CREATE DATABASE `db`")
            .set_extra_statements(ddl.iter().copied())
            .poller()
            .until_done()
            .await
            .unwrap_or_else(|e| panic!("{ddl:?}: {e}"));
        let client = Spanner::builder()
            .with_endpoint(format!("http://{grpc}"))
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .unwrap()
            .database_client(DATABASE)
            .build()
            .await
            .unwrap();
        Self {
            connection: Connection {
                database: DATABASE.to_owned(),
                credentials: Credentials::Emulator { host: grpc },
            },
            client,
            admin,
            _container: container,
        }
    }

    /// Runs DML statements in one read-write transaction.
    pub async fn execute(&self, statements: &[&str]) {
        self.client
            .read_write_transaction()
            .build()
            .run(async |transaction| {
                for sql in statements {
                    transaction.execute_update(Statement::builder(*sql).build()).await?;
                }
                Ok(())
            })
            .await
            .unwrap_or_else(|e| panic!("{statements:?}: {e}"));
    }

    /// Changes the schema.
    pub async fn alter(&self, ddl: &[&str]) {
        self.admin
            .update_database_ddl()
            .set_database(DATABASE)
            .set_statements(ddl.iter().copied())
            .poller()
            .until_done()
            .await
            .unwrap_or_else(|e| panic!("{ddl:?}: {e}"));
    }

    pub async fn position(&self) -> SpannerPosition {
        current_position(&self.connection).await.unwrap()
    }

    pub fn options(&self, tables: &[&str], start: SpannerPosition, stop: SpannerPosition) -> ReadOptions {
        ReadOptions {
            change_stream: STREAM.to_owned(),
            tables: tables.iter().map(|table| table_ref(table)).collect(),
            start,
            stop,
            batch_rows: 1000,
            batch_bytes: MAX_BATCH_BYTES,
        }
    }

    pub async fn read_all(&self, options: ReadOptions) -> (Vec<ChangeBatch<SpannerPosition>>, SpannerPosition) {
        let mut reader = SpannerReader::start(&self.connection, options).await.unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = reader.next_batch().await.unwrap() {
            batches.push(batch);
        }
        (batches, reader.position())
    }

    pub async fn read_err(&self, options: ReadOptions) -> String {
        let mut reader = match SpannerReader::start(&self.connection, options).await {
            Ok(reader) => reader,
            Err(err) => return err.to_string(),
        };
        loop {
            match reader.next_batch().await {
                Ok(Some(_)) => continue,
                Ok(None) => panic!("read ended without an error"),
                Err(err) => return err.to_string(),
            }
        }
    }

    pub async fn snapshot(&self, table: &str, batch_rows: usize) -> Vec<ChangeBatch<()>> {
        let mut batches = Vec::new();
        for chunk in self.plan(table, 1_000_000).await {
            batches.extend(self.read_chunk(chunk, batch_rows, MAX_BATCH_BYTES).await);
        }
        batches
    }

    pub async fn plan(&self, table: &str, chunk_rows: u64) -> Vec<SnapshotChunk> {
        let options = SnapshotPlanOptions {
            table: table_ref(table),
            chunk_rows,
        };
        plan_snapshot(&self.connection, &options).await.unwrap()
    }

    pub async fn read_chunk(
        &self,
        chunk: SnapshotChunk,
        batch_rows: usize,
        batch_bytes: usize,
    ) -> Vec<ChangeBatch<()>> {
        let options = SnapshotOptions {
            chunk,
            batch_rows,
            batch_bytes,
            data_boost: false,
        };
        let mut snapshot = SpannerSnapshot::start(&self.connection, options).await.unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = snapshot.next_batch().await.unwrap() {
            batches.push(batch);
        }
        batches
    }
}

/// `schema.name` as a table in a named schema, `name` as one in the default schema.
pub fn table_ref(table: &str) -> TableRef {
    match table.split_once('.') {
        Some((schema, name)) => TableRef::new(schema, name),
        None => TableRef::new("", table),
    }
}

/// Each row as `column=value` pairs, for the given columns.
/// The columns a batch marks as its row identity.
pub fn identity(batch: &RecordBatch) -> Vec<String> {
    identity_columns(&batch.schema())
        .into_iter()
        .map(str::to_owned)
        .collect()
}

pub fn rows(batch: &RecordBatch, columns: &[&str]) -> Vec<String> {
    let arrays: Vec<ArrayRef> = columns
        .iter()
        .map(|name| without_zone(batch.column_by_name(name).unwrap_or_else(|| panic!("no column {name}"))))
        .collect();
    (0..batch.num_rows())
        .map(|row| {
            columns
                .iter()
                .zip(&arrays)
                .map(|(name, array)| {
                    let value = match array.is_null(row) {
                        true => "NULL".to_owned(),
                        false => array_value_to_string(array, row).unwrap(),
                    };
                    format!("{name}={value}")
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

/// arrow displays named zones only with chrono-tz; every zoned timestamp cdcx yields is UTC
fn without_zone(column: &ArrayRef) -> ArrayRef {
    match column.data_type() {
        DataType::Timestamp(unit, Some(_)) => cast(column, &DataType::Timestamp(*unit, None)).unwrap(),
        _ => Arc::clone(column),
    }
}

/// The rows of every batch, in order.
pub fn all<P>(batches: &[ChangeBatch<P>], columns: &[&str]) -> Vec<String> {
    batches.iter().flat_map(|b| rows(b.batch(), columns)).collect()
}
