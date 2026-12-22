use std::collections::{HashMap, HashSet};
use std::time::Duration;

use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_postgres::{Client, Config, SimpleQueryMessage};

use super::Lsn;
use super::tls::make_tls;
use super::types::TypeCatalog;
use cdcx_core::{DiscoveredTable, TableRef};

use crate::{Error, LOG_TARGET, Result};
use cdcx_core::Error as CoreError;

/// Session settings that make text values and quoted literals independent of the server's, role's and caller's settings, and keep
/// each query on one backend: no parallel query workers on the source. Each statement sees the commits before it, as
/// a snapshot page's check of the table definition after its rows relies on, whatever isolation the server, the
/// database or the role defaults to, and a hot standby runs no serializable transaction.
const SESSION_OPTIONS: &str = "-c DateStyle=ISO -c TimeZone=UTC -c IntervalStyle=iso_8601 -c bytea_output=hex \
     -c extra_float_digits=3 -c lc_monetary=C -c standard_conforming_strings=on \
     -c max_parallel_workers_per_gather=0 -c default_transaction_isolation=read\\ committed";
/// Names and kinds of the types that are not true arrays, for enums and opaque types, composites included.
const TYPE_QUERY: &str = "SELECT t.oid::text, t.typname, t.typtype::text FROM pg_type t \
     WHERE NOT EXISTS (SELECT 1 FROM pg_type e WHERE e.oid = t.typelem AND e.typarray = t.oid)";
/// Domains, with their base type and the modifier it was declared with.
const DOMAIN_QUERY: &str = "SELECT oid::text, typbasetype::text, typtypmod::text FROM pg_type WHERE typtype = 'd'";
/// True array types, with the element's delimiter: an array type is the one its element type names as its array.
const ARRAY_QUERY: &str = "SELECT t.oid::text, e.oid::text, ascii(e.typdelim)::text FROM pg_type t \
     JOIN pg_type e ON e.oid = t.typelem AND e.typarray = t.oid";
pub(crate) fn parse_config(connection: &str) -> Result<Config> {
    let mut config: Config = connection.parse().map_err(|source| Error::PostgresConfig { source })?;
    let options = match config.get_options() {
        // later settings win, so ours follow the caller's
        Some(existing) => format!("{existing} {SESSION_OPTIONS}"),
        None => SESSION_OPTIONS.to_owned(),
    };
    config.options(options);
    Ok(config)
}

pub(crate) async fn connect(config: &Config) -> Result<(Client, JoinHandle<()>)> {
    let (client, connection) = config
        .connect(make_tls(config)?)
        .await
        .map_err(|source| Error::Postgres {
            context: "connecting".to_owned(),
            source,
        })?;
    // the connection ends with the client. its error reaches no caller: the client's next call fails only as
    // closed, so the cause is logged here
    let task = tokio::spawn(async move {
        if let Err(error) = connection.await {
            tracing::error!(target: crate::LOG_TARGET, %error, "Connection to the source ended with an error");
        }
    });
    Ok((client, task))
}

/// How long a closing connection gets to end its session before its task is stopped.
pub(crate) const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// Closes a connection: dropping the client sends Terminate, so the server ends the session at once instead of
/// on a broken socket; a connection that does not end in `CLOSE_TIMEOUT` is stopped.
pub(crate) async fn disconnect(client: Client, mut task: JoinHandle<()>) {
    drop(client);
    if tokio::time::timeout(CLOSE_TIMEOUT, &mut task).await.is_err() {
        // the server ends the session when it sees the socket close; nothing waits for it
        tracing::debug!(
            target: crate::LOG_TARGET,
            timeout_ms = CLOSE_TIMEOUT.as_millis(),
            "Connection did not close in time, stopping it"
        );
        task.abort();
    }
}

pub(crate) async fn simple_query(client: &Client, query: &str) -> Result<Vec<Vec<Option<String>>>> {
    let messages = client.simple_query(query).await.map_err(|source| Error::Postgres {
        context: format!("running `{query}`"),
        source,
    })?;
    Ok(messages
        .into_iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => {
                Some((0..row.len()).map(|index| row.get(index).map(str::to_owned)).collect())
            }
            _ => None,
        })
        .collect())
}

/// The single value of a query that returns one row with one column.
pub(crate) async fn query_value(client: &Client, query: &str) -> Result<String> {
    let rows = simple_query(client, query).await?;
    rows.into_iter()
        .next()
        .and_then(|row| row.into_iter().next())
        .flatten()
        .ok_or_else(|| {
            Error::Core(CoreError::UnexpectedResult {
                query: query.to_owned(),
                message: "no value".to_owned(),
            })
        })
}

pub(crate) async fn query_lsn(client: &Client, query: &str) -> Result<Lsn> {
    query_value(client, query).await?.parse()
}

/// How often a wait asks the server again.
pub(crate) const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// What one poll of a bounded wait found: done, or still waiting on what the wait's message names.
pub(crate) enum Polled<T, W> {
    Done(T),
    Waiting(W),
}

/// Polls `check` every `POLL_INTERVAL` until it is done or `wait` has passed. `log` runs on the first poll that
/// waits; `timeout` makes the error from the last poll's state and the time waited.
pub(crate) async fn poll_until<T, W, F, Fut>(
    wait: Duration,
    mut check: F,
    log: impl FnOnce(&W),
    timeout: impl FnOnce(W, Duration) -> Error,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Polled<T, W>>>,
{
    let started = Instant::now();
    let mut log = Some(log);
    loop {
        let state = match check().await? {
            Polled::Done(value) => return Ok(value),
            Polled::Waiting(state) => state,
        };
        let waited = started.elapsed();
        if waited >= wait {
            return Err(timeout(state, waited));
        }
        if let Some(log) = log.take() {
            log(&state);
        }
        tokio::time::sleep(POLL_INTERVAL.min(wait - waited)).await;
    }
}

/// Whether the server is a hot standby, and how far its WAL goes: what a standby has replayed, which its snapshots
/// see, or what a primary has flushed.
const SERVER_POSITION_QUERY: &str = "SELECT pg_is_in_recovery()::text, (CASE WHEN pg_is_in_recovery() \
     THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_flush_lsn() END)::text, \
     (current_setting('synchronous_standby_names') <> '')::text";

/// Waits up to `wait` for a hot standby to replay up to `position`. On a primary, checks the flush position
/// without waiting and rejects synchronous replication; only replay establishes snapshot visibility.
pub(crate) async fn wait_for_position(client: &Client, position: Lsn, wait: Duration) -> Result<()> {
    poll_until(
        wait,
        || read_replayed(client, position),
        |reached| {
            tracing::info!(
                target: LOG_TARGET,
                %position,
                %reached,
                position_wait_ms = wait.as_millis(),
                "Waiting for the standby to replay up to the position"
            );
        },
        |reached, waited| Error::PositionNotReached {
            position: position.to_string(),
            reached: reached.to_string(),
            waited_ms: waited.as_millis(),
        },
    )
    .await
}

/// Done once the server is at or past `position`; waiting on a standby's replay position short of it.
async fn read_replayed(client: &Client, position: Lsn) -> Result<Polled<(), Lsn>> {
    let rows = simple_query(client, SERVER_POSITION_QUERY).await?;
    let [standby, reached, synchronous] = rows
        .into_iter()
        .next()
        .and_then(|row| <[Option<String>; 3]>::try_from(row).ok())
        .ok_or_else(|| {
            Error::Core(CoreError::UnexpectedResult {
                query: SERVER_POSITION_QUERY.to_owned(),
                message: "not one row of three values".to_owned(),
            })
        })?;
    let standby = standby.as_deref() == Some("true");
    // a WAL flush can precede primary visibility while the committing session waits for synchronous replication
    if !standby && synchronous.as_deref() == Some("true") {
        return Err(Error::SnapshotRequiresStandby);
    }
    let Some(reached) = reached else {
        return Err(Error::ReplayPositionUnknown {
            position: position.to_string(),
        });
    };
    let reached: Lsn = reached.parse()?;
    if reached >= position {
        Ok(Polled::Done(()))
    } else if standby {
        Ok(Polled::Waiting(reached))
    } else {
        Err(Error::PositionAhead {
            position: position.to_string(),
            flushed: reached.to_string(),
        })
    }
}

pub(crate) async fn read_type_catalog(client: &Client) -> Result<TypeCatalog> {
    let types = read_rows(client, TYPE_QUERY, |row| match row {
        [Some(oid), Some(name), Some(kind)] => Some((oid.parse().ok()?, name.clone(), kind.chars().next()?)),
        _ => None,
    })
    .await?;
    let domains = read_rows(client, DOMAIN_QUERY, |row| match row {
        [Some(oid), Some(base), Some(modifier)] => {
            Some((oid.parse().ok()?, base.parse().ok()?, modifier.parse().ok()?))
        }
        _ => None,
    })
    .await?;
    let arrays = read_rows(client, ARRAY_QUERY, |row| match row {
        [Some(oid), Some(element), Some(delimiter)] => {
            Some((oid.parse().ok()?, element.parse().ok()?, delimiter.parse().ok()?))
        }
        _ => None,
    })
    .await?;
    Ok(TypeCatalog::new(types, domains, arrays))
}

/// Runs a query and parses every row; a row that does not parse is an error.
pub(crate) async fn read_rows<T>(
    client: &Client,
    query: &str,
    parse: impl Fn(&[Option<String>]) -> Option<T>,
) -> Result<Vec<T>> {
    parse_rows(query, &simple_query(client, query).await?, parse)
}

fn parse_rows<T>(
    query: &str,
    rows: &[Vec<Option<String>>],
    parse: impl Fn(&[Option<String>]) -> Option<T>,
) -> Result<Vec<T>> {
    rows.iter()
        .map(|row| parse(row))
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| {
            Error::Core(CoreError::UnexpectedResult {
                query: query.to_owned(),
                message: "malformed row".to_owned(),
            })
        })
}

pub(crate) fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub(crate) fn quote_literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

pub(crate) async fn check_publication(client: &Client, publication: &str, tables: &[TableRef]) -> Result<()> {
    let query = format!(
        "SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = {}",
        quote_literal(publication)
    );
    let published = read_rows(client, &query, |row| match row {
        [Some(schema), Some(name)] => Some(TableRef::new(schema.as_str(), name.as_str())),
        _ => None,
    })
    .await?
    .into_iter()
    .collect::<HashSet<TableRef>>();
    if let Some(table) = tables.iter().find(|table| !published.contains(*table)) {
        return Err(Error::TableNotPublished {
            table: table.to_string(),
            publication: publication.to_owned(),
        });
    }
    check_operations(client, publication).await?;
    check_filters(client, publication, tables).await?;
    check_generated_columns(client, publication).await?;
    for table in tables {
        // changes are merged on the row identity, whatever the replica identity logs
        read_identity(client, table, &Relation::Named(table)).await?;
        check_replica_identity(client, table, &Relation::Named(table)).await?;
    }
    Ok(())
}

/// A publication that skips an operation drops changes a snapshot still holds.
async fn check_operations(client: &Client, publication: &str) -> Result<()> {
    let query = format!(
        "SELECT pubinsert::text, pubupdate::text, pubdelete::text, pubtruncate::text FROM pg_publication \
         WHERE pubname = {}",
        quote_literal(publication)
    );
    let flags = read_rows(client, &query, |row| {
        row.iter()
            .map(|flag| flag.as_deref().map(|flag| flag == "true"))
            .collect::<Option<Vec<_>>>()
    })
    .await?;
    let skipped: Vec<&str> = ["insert", "update", "delete", "truncate"]
        .into_iter()
        .zip(flags.first().into_iter().flatten())
        .filter_map(|(operation, published)| (!published).then_some(operation))
        .collect();
    if skipped.is_empty() {
        return Ok(());
    }
    Err(Error::PublicationOperations {
        publication: publication.to_owned(),
        operations: skipped.join(", "),
    })
}

/// Column lists and row filters publish part of a table; snapshots read all of it, so a change batch and a snapshot
/// batch of such a table would differ.
async fn check_filters(client: &Client, publication: &str, tables: &[TableRef]) -> Result<()> {
    let query = format!(
        "SELECT n.nspname, c.relname, (r.prattrs IS NOT NULL)::text, (r.prqual IS NOT NULL)::text \
         FROM pg_publication_rel r JOIN pg_publication p ON p.oid = r.prpubid \
         JOIN pg_class c ON c.oid = r.prrelid JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE p.pubname = {}",
        quote_literal(publication)
    );
    let filtered = read_rows(client, &query, |row| match row {
        [Some(schema), Some(name), Some(columns), Some(rows)] => Some((
            TableRef::new(schema.as_str(), name.as_str()),
            columns == "true",
            rows == "true",
        )),
        _ => None,
    })
    .await?;
    for (table, columns, rows) in filtered.into_iter().filter(|(table, ..)| tables.contains(table)) {
        let (table, publication) = (table.to_string(), publication.to_owned());
        if columns {
            return Err(Error::PublicationColumnList { table, publication });
        }
        if rows {
            return Err(Error::PublicationRowFilter { table, publication });
        }
    }
    Ok(())
}

/// Postgres 18 can publish stored generated columns, which a snapshot does not read; read as JSON, the setting is
/// absent before 18, where nothing publishes them.
async fn check_generated_columns(client: &Client, publication: &str) -> Result<()> {
    let query = format!(
        "SELECT to_jsonb(p) ->> 'pubgencols' FROM pg_publication p WHERE pubname = {}",
        quote_literal(publication)
    );
    let published = read_rows(client, &query, |row| match row {
        [kind] => Some(kind.as_deref().is_some_and(|kind| kind != "n")),
        _ => None,
    })
    .await?;
    if published.contains(&true) {
        return Err(Error::PublicationGeneratedColumns {
            publication: publication.to_owned(),
        });
    }
    Ok(())
}

/// An update or a delete carries the old row's replica identity; a caller merges on the row identity, the primary
/// key of a table that has one, so an identity index of such a table must be the primary key's. A default or full
/// identity carries it.
pub(crate) async fn check_replica_identity(client: &Client, table: &TableRef, relation: &Relation<'_>) -> Result<()> {
    let query = conflicting_replica_index(&relation.to_sql());
    let indexes = read_rows(client, &query, |row| match row {
        [Some(index)] => Some(index.clone()),
        _ => None,
    })
    .await?;
    match indexes.into_iter().next() {
        Some(index) => Err(Error::ReplicaIdentityIndex {
            table: table.to_string(),
            index,
        }),
        None => Ok(()),
    }
}

fn conflicting_replica_index(relation: &str) -> String {
    format!(
        "SELECT x.relname FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class x ON x.oid = i.indexrelid \
         WHERE i.indrelid = {relation} AND i.indisreplident AND NOT i.indisprimary \
         AND EXISTS (SELECT FROM pg_catalog.pg_index p WHERE p.indrelid = {relation} AND p.indisprimary)"
    )
}

/// A table in a catalog query: by its current name, or by its OID, which a rename does not change.
pub(crate) enum Relation<'a> {
    Named(&'a TableRef),
    Oid(u32),
}

impl Relation<'_> {
    fn to_sql(&self) -> String {
        match self {
            Self::Named(table) => format!("{}::regclass", quote_literal(&quote_table_name(table))),
            Self::Oid(oid) => format!("{oid}::oid"),
        }
    }
}

/// The OID of every requested table, which a read matches the stream's tables by; a table that does not exist
/// under its requested name, because it was renamed or dropped, is an error.
pub(crate) async fn read_table_oids(client: &Client, tables: &[TableRef]) -> Result<HashMap<u64, TableRef>> {
    let mut oids = HashMap::with_capacity(tables.len());
    for table in tables {
        let query = format!(
            "SELECT to_regclass({})::oid::text",
            quote_literal(&quote_table_name(table))
        );
        let oid = simple_query(client, &query)
            .await?
            .into_iter()
            .next()
            .and_then(|row| row.into_iter().next().flatten())
            .ok_or_else(|| Error::TableNotFound {
                table: table.to_string(),
            })?;
        let oid: u64 = oid.parse().map_err(|e| {
            Error::Core(CoreError::UnexpectedResult {
                query: query.clone(),
                message: format!("{oid}: {e}"),
            })
        })?;
        oids.insert(oid, table.clone());
    }
    Ok(oids)
}

/// What a Postgres table without a row identity lacks, as the error for it names it.
const IDENTITY: &str = "primary key, nor a replica identity index (REPLICA IDENTITY USING INDEX)";

/// The row identity's columns, in key order, with each column's SQL type: the primary key's, or else the replica
/// identity index's, which Postgres only accepts unique, not partial, not deferrable and on NOT NULL columns, and
/// logs as the key of every update and delete. An index's `INCLUDE` columns are not part of its key.
pub(crate) async fn read_identity(
    client: &Client,
    table: &TableRef,
    relation: &Relation<'_>,
) -> Result<Vec<(String, String)>> {
    let attributes = identity_attributes(&relation.to_sql());
    let query = format!(
        "SELECT a.attname, format_type(a.atttypid, a.atttypmod) {attributes} \
         ORDER BY array_position(i.indkey::int2[], a.attnum)"
    );
    let key = read_rows(client, &query, |row| match row {
        [Some(name), Some(sql_type)] => Some((name.clone(), sql_type.clone())),
        _ => None,
    })
    .await?;
    if key.is_empty() {
        return Err(Error::Core(CoreError::NoRowIdentity {
            table: table.to_string(),
            identity: IDENTITY.to_owned(),
        }));
    }
    Ok(key)
}

fn identity_attributes(relation: &str) -> String {
    format!(
        "FROM pg_catalog.pg_index i JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid \
         AND a.attnum = ANY ((i.indkey::pg_catalog.int2[])[0:i.indnkeyatts - 1]) \
         WHERE i.indexrelid = (SELECT indexrelid FROM pg_catalog.pg_index \
         WHERE indrelid = {relation} AND (indisprimary OR indisreplident) \
         ORDER BY indisprimary DESC LIMIT 1)"
    )
}

/// The publication whose tables to discover.
#[derive(Debug, Clone)]
pub struct DiscoveryOptions {
    pub publication: String,
}

/// Lists a publication's tables and reports table-level blockers, without preparing replication or checking
/// publication-wide settings.
pub async fn discover_tables(connection: &str, options: &DiscoveryOptions) -> Result<Vec<DiscoveredTable>> {
    let config = parse_config(connection)?;
    let (client, task) = connect(&config).await?;
    let tables = discover_publication(&client, &options.publication).await;
    disconnect(client, task).await;
    tables
}

async fn discover_publication(client: &Client, publication: &str) -> Result<Vec<DiscoveredTable>> {
    let attributes = identity_attributes("c.oid");
    let conflicting_index = conflicting_replica_index("c.oid");
    let quoted = quote_literal(publication);
    // the catalog function expands all-table and schema publications and respects partition-root publishing
    let query = format!(
        "SELECT n.nspname, c.relname, CASE \
           WHEN r.prattrs IS NOT NULL THEN 'columns' \
           WHEN t.qual IS NOT NULL THEN 'filter' \
           WHEN NOT EXISTS (SELECT 1 {attributes}) THEN 'identity' \
         END, ({conflicting_index}) \
         FROM pg_catalog.pg_publication p \
         LEFT JOIN LATERAL pg_catalog.pg_get_publication_tables(p.pubname) t ON true \
         LEFT JOIN pg_catalog.pg_class c ON c.oid = t.relid \
         LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         LEFT JOIN pg_catalog.pg_publication_rel r ON r.prpubid = p.oid AND r.prrelid = c.oid \
         WHERE p.pubname = {quoted}::pg_catalog.text \
         ORDER BY n.nspname, c.relname"
    );
    let rows = read_rows(client, &query, |row| match row {
        [None, None, _, _] => Some(None),
        [Some(schema), Some(name), blocker, index] => {
            let table = TableRef::new(schema.as_str(), name.as_str());
            let rejection_reason = match blocker.as_deref() {
                Some("columns") => Some(
                    Error::PublicationColumnList {
                        table: table.to_string(),
                        publication: publication.to_owned(),
                    }
                    .to_string(),
                ),
                Some("filter") => Some(
                    Error::PublicationRowFilter {
                        table: table.to_string(),
                        publication: publication.to_owned(),
                    }
                    .to_string(),
                ),
                Some("identity") => Some(format!("No {IDENTITY}")),
                Some(_) => return None,
                None => index.as_ref().map(|index| {
                    Error::ReplicaIdentityIndex {
                        table: table.to_string(),
                        index: index.clone(),
                    }
                    .to_string()
                }),
            };
            Some(Some(DiscoveredTable {
                table,
                rejection_reason,
            }))
        }
        _ => None,
    })
    .await?;
    if rows.is_empty() {
        return Err(Error::PublicationNotFound {
            publication: publication.to_owned(),
        });
    }
    Ok(rows.into_iter().flatten().collect())
}

pub(crate) fn quote_table_name(table: &TableRef) -> String {
    format!("{}.{}", quote_identifier(&table.schema), quote_identifier(&table.name))
}

/// A read streams from a logical slot of the pgoutput plugin; `plugin` is `None` for a physical slot.
pub(crate) fn check_slot_plugin(slot: &str, plugin: Option<&str>) -> Result<()> {
    match plugin {
        Some("pgoutput") => Ok(()),
        Some(other) => Err(Error::SlotPlugin {
            slot: slot.to_owned(),
            found: format!("a logical slot of plugin {other}"),
        }),
        None => Err(Error::SlotPlugin {
            slot: slot.to_owned(),
            found: "a physical slot".to_owned(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_id(row: &[Option<String>]) -> Option<u32> {
        match row {
            [Some(id)] => id.parse().ok(),
            _ => None,
        }
    }

    #[test]
    fn parses_rows_and_fails_on_a_malformed_one() {
        let rows = vec![vec![Some("1".to_owned())], vec![Some("2".to_owned())]];
        assert_eq!(parse_rows("q", &rows, parse_id).unwrap(), [1, 2]);

        let rows = vec![vec![Some("1".to_owned())], vec![None]];
        let err = parse_rows("SELECT oid FROM pg_type", &rows, parse_id)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("SELECT oid FROM pg_type") && err.contains("malformed row"),
            "{err}"
        );
    }

    #[test]
    fn quotes_identifiers_and_literals() {
        assert_eq!(quote_identifier("We\"ird.Name"), "\"We\"\"ird.Name\"");
        assert_eq!(quote_literal("it's \\"), "'it''s \\'");
    }
}
