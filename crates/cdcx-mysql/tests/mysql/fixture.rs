use arrow_array::{ArrayRef, RecordBatch};
use std::sync::Arc;

use arrow_cast::cast;
use arrow_cast::display::array_value_to_string;
use arrow_schema::DataType;
use cdcx_core::{
    BatchStream, ChangeBatch, MAX_BATCH_BYTES, SnapshotChunk, SnapshotPlanOptions, TableRef, identity_columns,
};
use cdcx_mysql::{
    MysqlPosition, MysqlReader, MysqlSnapshot, PlanOptions, PositionKind, PositionOptions, ReadOptions,
    SnapshotOptions, current_position, plan_snapshot,
};
use mysql_async::prelude::Queryable;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::mysql::Mysql;

/// the database every test's tables live in
pub const DATABASE: &str = "test";

/// a MySQL container of its own, with its defaults: the binlog on, in ROW format, with minimal row metadata
pub struct Fixture {
    pub connection: String,
    pool: mysql_async::Pool,
    _container: ContainerAsync<Mysql>,
}

/// The MySQL image tag the tests run on: the newest release by default, any other through `CDCX_TEST_MYSQL`
/// (`8.0`, `8.4`, `9.7`).
pub fn mysql_tag() -> String {
    std::env::var("CDCX_TEST_MYSQL").unwrap_or_else(|_| "9.7".to_owned())
}

impl Fixture {
    pub async fn new(ddl: &[&str]) -> Self {
        Self::with_flags(&[], ddl).await
    }

    /// A server started with `flags` on its command line, such as `--gtid-mode=ON`.
    pub async fn with_flags(flags: &[&str], ddl: &[&str]) -> Self {
        let container = Mysql::default()
            .with_tag(mysql_tag())
            .with_cmd(flags.iter().map(|flag| (*flag).to_owned()))
            .start()
            .await
            .expect("Docker must be running for the MySQL tests");
        let port = container.get_host_port_ipv4(3306).await.unwrap();
        let connection = format!("mysql://root@127.0.0.1:{port}/{DATABASE}");
        let pool = mysql_async::Pool::new(connection.as_str());
        let fixture = Self {
            connection,
            pool,
            _container: container,
        };
        for statement in ddl {
            fixture.execute(statement).await;
        }
        fixture
    }

    pub async fn execute(&self, sql: &str) {
        let mut conn = self.pool.get_conn().await.unwrap();
        conn.query_drop(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    /// Each event of a binlog file, as its position and its `SHOW BINLOG EVENTS` description.
    pub async fn binlog_events(&self, file: &str) -> Vec<(u64, String)> {
        let mut conn = self.pool.get_conn().await.unwrap();
        let rows: Vec<(String, u64, String, u32, u64, String)> =
            conn.query(format!("SHOW BINLOG EVENTS IN '{file}'")).await.unwrap();
        rows.into_iter()
            .map(|(_, position, _, _, _, info)| (position, info))
            .collect()
    }

    pub async fn binlog_size(&self, file: &str) -> u64 {
        let mut conn = self.pool.get_conn().await.unwrap();
        let rows: Vec<mysql_async::Row> = conn.query("SHOW BINARY LOGS").await.unwrap();
        rows.iter()
            .find(|row| row.get::<String, _>(0).as_deref() == Some(file))
            .and_then(|row| row.get(1))
            .unwrap()
    }

    /// The first column of each row a query returns, as text.
    pub async fn query_column(&self, sql: &str) -> Vec<String> {
        let mut conn = self.pool.get_conn().await.unwrap();
        conn.query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    /// The server's version, as its handshake gives it.
    pub async fn server_version(&self) -> (u16, u16, u16) {
        self.pool.get_conn().await.unwrap().server_version()
    }

    /// Deletes all binlog files and clears the server's executed GTID set.
    pub async fn reset_binlog(&self) {
        // 8.2 renamed RESET MASTER, and 8.4 removed the old name
        let sql = if self.server_version().await < (8, 4, 0) {
            "RESET MASTER"
        } else {
            "RESET BINARY LOGS AND GTIDS"
        };
        self.execute(sql).await;
    }

    pub async fn position(&self, kind: PositionKind) -> MysqlPosition {
        current_position(&self.connection, PositionOptions { kind, replica: false })
            .await
            .unwrap()
    }

    pub fn options(&self, tables: &[&str], start: MysqlPosition, stop: MysqlPosition) -> ReadOptions {
        Self::options_for(tables, start, stop)
    }

    pub fn options_for(tables: &[&str], start: MysqlPosition, stop: MysqlPosition) -> ReadOptions {
        ReadOptions {
            tables: tables.iter().map(|t| TableRef::new(DATABASE, *t)).collect(),
            start,
            stop,
            replica: false,
            server_id: 4242,
            batch_rows: 1000,
            batch_bytes: MAX_BATCH_BYTES,
        }
    }

    pub async fn read_all(&self, options: ReadOptions) -> (Vec<ChangeBatch<MysqlPosition>>, MysqlPosition) {
        let mut reader = MysqlReader::start(&self.connection, options).await.unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = reader.next_batch().await.unwrap() {
            batches.push(batch);
        }
        (batches, reader.position())
    }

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
                table: TableRef::new(DATABASE, table),
                chunk_rows,
            },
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
            timeouts: Default::default(),
            batch_rows,
            batch_bytes,
        };
        let mut snapshot = MysqlSnapshot::start(&self.connection, options).await.unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = snapshot.next_batch().await.unwrap() {
            batches.push(batch);
        }
        batches
    }

    pub async fn read_err(&self, options: ReadOptions) -> String {
        let mut reader = match MysqlReader::start(&self.connection, options).await {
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

/// Each row as `column=value` pairs, for the given columns.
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

/// The columns a batch marks as its row identity.
pub fn identity(batch: &RecordBatch) -> Vec<String> {
    identity_columns(&batch.schema())
        .into_iter()
        .map(str::to_owned)
        .collect()
}

/// The rows of every batch, in order.
pub fn all(batches: &[ChangeBatch<MysqlPosition>], columns: &[&str]) -> Vec<String> {
    batches.iter().flat_map(|b| rows(b.batch(), columns)).collect()
}

/// `INSERT INTO <table> <select over i = 1..=n>`, as MySQL has no series function and caps a recursive CTE at
/// 1000 rows by default.
pub fn insert_series(table: &str, n: u32, select: &str) -> String {
    format!(
        "INSERT INTO {table} WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < {n}) \
         SELECT {select} FROM s"
    )
}
