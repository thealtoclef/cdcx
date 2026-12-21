use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::cast;
use arrow_cast::display::array_value_to_string;
use arrow_schema::DataType;
use cdcx_core::{
    BatchStream, ChangeBatch, MAX_BATCH_BYTES, SnapshotChunk, SnapshotPlanOptions, TableRef, identity_columns,
};
use cdcx_postgres::{
    Lsn, PlanOptions, PostgresReader, PostgresSnapshot, ReadOptions, SnapshotOptions, current_position, plan_snapshot,
};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use testcontainers_modules::postgres::Postgres;
use tokio_postgres::{Client, NoTls};

/// a Postgres container of its own with logical replication, and a publication and slot over its tables
pub struct Fixture {
    pub client: Client,
    pub name: String,
    pub connection: String,
    _container: ContainerAsync<Postgres>,
}

/// The Postgres image tag the tests run on: the newest major by default, any other through `CDCX_TEST_POSTGRES`.
pub fn postgres_tag() -> String {
    std::env::var("CDCX_TEST_POSTGRES").unwrap_or_else(|_| "18".to_owned())
}

impl Fixture {
    pub async fn new(name: &str, ddl: &[&str]) -> Self {
        let container = Postgres::default()
            .with_tag(postgres_tag())
            .with_cmd([
                "-c",
                "fsync=off",
                "-c",
                "wal_level=logical",
                "-c",
                "max_prepared_transactions=4",
            ])
            .start()
            .await
            .expect("Docker must be running for the Postgres tests");
        let port = container.get_host_port_ipv4(5432).await.unwrap();
        let connection = format!("host=127.0.0.1 port={port} user=postgres password=postgres dbname=postgres");
        let (client, task) = tokio_postgres::connect(&connection, NoTls).await.unwrap();
        tokio::spawn(task);
        let fixture = Self {
            client,
            name: name.to_owned(),
            connection,
            _container: container,
        };
        for statement in ddl {
            fixture.execute(statement).await;
        }
        fixture
    }

    /// A hot standby streaming this server's WAL, cloned from it with `pg_basebackup`, at its defaults otherwise.
    pub async fn start_standby(&self) -> Standby {
        let hba: String = self.client.query_one("SHOW hba_file", &[]).await.unwrap().get(0);
        self.execute(&format!(
            "COPY (SELECT 'host replication all all scram-sha-256') TO PROGRAM 'cat >> {hba}'; SELECT pg_reload_conf()"
        ))
        .await;
        let primary = self._container.get_bridge_ip_address().await.unwrap();
        let script = format!(
            "pg_basebackup -h {primary} -U postgres -D /tmp/standby -R -X stream && chmod 700 /tmp/standby && \
             exec postgres -D /tmp/standby -c fsync=off -c max_prepared_transactions=4"
        );
        let container = GenericImage::new("postgres", &postgres_tag())
            .with_entrypoint("bash")
            .with_exposed_port(5432.tcp())
            .with_wait_for(WaitFor::message_on_stderr(
                "database system is ready to accept read-only connections",
            ))
            .with_user("postgres")
            .with_env_var("PGPASSWORD", "postgres")
            .with_cmd(["-c".to_owned(), script])
            .start()
            .await
            .expect("Docker must be running for the Postgres tests");
        let port = container.get_host_port_ipv4(5432).await.unwrap();
        let connection = format!("host=127.0.0.1 port={port} user=postgres password=postgres dbname=postgres");
        let (client, task) = tokio_postgres::connect(&connection, NoTls).await.unwrap();
        tokio::spawn(task);
        // the test's own queries, whatever isolation the database defaults to
        client
            .batch_execute("SET default_transaction_isolation = 'read committed'")
            .await
            .unwrap();
        Standby {
            client,
            connection,
            _container: container,
        }
    }

    pub async fn publish(&self, tables: &[&str]) {
        self.execute(&format!(
            "CREATE PUBLICATION {} FOR TABLE {}",
            self.publication(),
            tables.join(", ")
        ))
        .await;
        self.execute(&format!(
            "SELECT pg_create_logical_replication_slot('{}', 'pgoutput')",
            self.slot()
        ))
        .await;
    }

    pub fn slot(&self) -> String {
        format!("slot_{}", self.name)
    }

    pub fn publication(&self) -> String {
        format!("pub_{}", self.name)
    }

    pub async fn server_version(&self) -> u32 {
        let version: String = self
            .client
            .query_one("SHOW server_version_num", &[])
            .await
            .unwrap()
            .get(0);
        version.parse().unwrap()
    }

    pub async fn execute(&self, sql: &str) {
        self.client
            .batch_execute(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    pub async fn confirmed_flush(&self) -> Lsn {
        let row = self
            .client
            .query_one(
                "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
                &[&self.slot()],
            )
            .await
            .unwrap();
        row.get::<_, String>(0).parse().unwrap()
    }

    /// whether a session still streams from the slot
    pub async fn slot_active(&self) -> bool {
        let row = self
            .client
            .query_one(
                "SELECT active_pid IS NOT NULL FROM pg_replication_slots WHERE slot_name = $1",
                &[&self.slot()],
            )
            .await
            .unwrap();
        row.get(0)
    }

    pub fn options(&self, tables: &[&str], start: Lsn, stop: Lsn) -> ReadOptions {
        ReadOptions {
            slot: self.slot(),
            publication: self.publication(),
            tables: tables.iter().map(|t| TableRef::new("public", *t)).collect(),
            start,
            stop,
            stored: None,
            batch_rows: 1000,
            batch_bytes: MAX_BATCH_BYTES,
            slot_wait: Duration::from_secs(5),
        }
    }

    pub async fn position(&self) -> Lsn {
        current_position(&self.connection).await.unwrap()
    }

    pub async fn read_all(&self, options: ReadOptions) -> (Vec<ChangeBatch<Lsn>>, Lsn) {
        read_all_from(&self.connection, options).await
    }

    /// Every row of a table, read in one chunk.
    pub async fn snapshot(&self, table: &str, batch_rows: usize) -> Vec<ChangeBatch<()>> {
        let mut batches = Vec::new();
        for chunk in self.plan(table, 1_000_000).await {
            batches.extend(self.read_chunk(chunk, batch_rows, MAX_BATCH_BYTES).await);
        }
        batches
    }

    pub async fn plan(&self, table: &str, chunk_rows: u64) -> Vec<SnapshotChunk> {
        let options = PlanOptions {
            plan: SnapshotPlanOptions {
                table: TableRef::new("public", table),
                chunk_rows,
            },
            position: self.position().await,
            position_wait: Duration::ZERO,
            timeouts: Default::default(),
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
            position: self.position().await,
            position_wait: Duration::ZERO,
            timeouts: Default::default(),
            batch_rows,
            batch_bytes,
        };
        let mut snapshot = PostgresSnapshot::start(&self.connection, options).await.unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = snapshot.next_batch().await.unwrap() {
            batches.push(batch);
        }
        batches
    }

    pub async fn read_err(&self, options: ReadOptions) -> String {
        let mut reader = match PostgresReader::start(&self.connection, options).await {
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
}

/// A hot standby of a fixture's server.
pub struct Standby {
    pub client: Client,
    pub connection: String,
    _container: ContainerAsync<GenericImage>,
}

impl Standby {
    /// How far the standby replayed its primary's WAL.
    pub async fn replayed(&self) -> Lsn {
        let row = self
            .client
            .query_one("SELECT pg_last_wal_replay_lsn()::text", &[])
            .await
            .unwrap();
        row.get::<_, String>(0).parse().unwrap()
    }

    /// Every row of a table, planned and read on the standby at or after `position`, each chunk of one row.
    pub async fn snapshot(&self, table: &str, position: Lsn) -> Vec<ChangeBatch<()>> {
        let plan = PlanOptions {
            plan: SnapshotPlanOptions {
                table: TableRef::new("public", table),
                chunk_rows: 1,
            },
            position,
            position_wait: Duration::ZERO,
            timeouts: Default::default(),
        };
        let mut batches = Vec::new();
        for chunk in plan_snapshot(&self.connection, &plan).await.unwrap() {
            batches.extend(self.read_chunk(chunk, position).await);
        }
        batches
    }

    /// Every batch of one chunk read on the standby at or after `position`.
    pub async fn read_chunk(&self, chunk: SnapshotChunk, position: Lsn) -> Vec<ChangeBatch<()>> {
        let options = SnapshotOptions {
            chunk,
            position,
            position_wait: Duration::ZERO,
            timeouts: Default::default(),
            batch_rows: 1000,
            batch_bytes: MAX_BATCH_BYTES,
        };
        let mut snapshot = PostgresSnapshot::start(&self.connection, options).await.unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = snapshot.next_batch().await.unwrap() {
            batches.push(batch);
        }
        batches
    }

    pub async fn execute(&self, sql: &str) {
        self.client
            .batch_execute(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    /// Waits until the standby replayed its primary's WAL up to `position`.
    pub async fn wait_for(&self, position: Lsn) {
        for _ in 0..200 {
            if self.replayed().await >= position {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the standby did not replay up to {position}");
    }
}

pub async fn read_all_from(connection: &str, options: ReadOptions) -> (Vec<ChangeBatch<Lsn>>, Lsn) {
    let mut reader = PostgresReader::start(connection, options).await.unwrap();
    let mut batches = Vec::new();
    while let Some(batch) = reader.next_batch().await.unwrap() {
        batches.push(batch);
    }
    (batches, reader.position())
}

/// The columns a batch marks as its row identity.
pub fn identity(batch: &RecordBatch) -> Vec<String> {
    identity_columns(&batch.schema())
        .into_iter()
        .map(str::to_owned)
        .collect()
}

/// Each row of every batch, as `rows` writes them.
pub fn all<P>(batches: &[ChangeBatch<P>], columns: &[&str]) -> Vec<String> {
    batches.iter().flat_map(|b| rows(b.batch(), columns)).collect()
}

/// rows as `column=value` strings, for compact assertions
pub fn rows(batch: &RecordBatch, columns: &[&str]) -> Vec<String> {
    (0..batch.num_rows())
        .map(|row| {
            columns
                .iter()
                .map(|name| {
                    let column = batch.column_by_name(name).unwrap_or_else(|| panic!("no column {name}"));
                    let column = without_zone(column);
                    let value = if column.is_null(row) {
                        "NULL".to_owned()
                    } else {
                        array_value_to_string(&column, row).unwrap()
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
