use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use cdcx_core::{DiscoveredTable, Error as CoreError, KeyColumn, TableRef};
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Opts, OptsBuilder, Row, Value};

use crate::position::{BinlogFile, FilePosition, GtidSet, MysqlPosition, PositionKind};
use crate::table::{Relation, RelationColumn};
use crate::types::MysqlType;
use crate::{Error, Result};

/// The connection's settings, from a URL as mysql_async reads it (`mysql://user:password@host:3306/db`, with TLS
/// from `require_ssl`, `verify_ca`, `verify_identity` and `built_in_roots`), plus `ssl_ca`: the path of a PEM file of
/// the certificates that sign the server's, as a managed database's own CA does. mysql_async takes that file only
/// through its builder, so cdcx reads the parameter and passes the rest of the URL on.
pub(crate) fn parse_opts(connection: &str) -> Result<Opts> {
    let invalid = |message: String| Error::ConnectionString { message };
    let (url, ssl_ca) = take_parameter(connection, "ssl_ca");
    let opts = Opts::from_url(&url).map_err(|source| invalid(source.to_string()))?;
    let Some(ssl_ca) = ssl_ca else {
        return Ok(opts);
    };
    let ssl = opts
        .ssl_opts()
        .ok_or_else(|| {
            invalid("ssl_ca names a CA file, but the connection has no TLS: add require_ssl=true".to_owned())
        })?
        .clone()
        .with_root_certs(vec![PathBuf::from(ssl_ca).into()]);
    Ok(OptsBuilder::from_opts(opts).ssl_opts(ssl).into())
}

/// The URL without the query parameter `name`, and the parameter's value.
fn take_parameter(url: &str, name: &str) -> (String, Option<String>) {
    let Some((base, query)) = url.split_once('?') else {
        return (url.to_owned(), None);
    };
    let mut value = None;
    let rest: Vec<&str> = query
        .split('&')
        .filter(|pair| match pair.split_once('=') {
            Some((key, found)) if key == name => {
                value = Some(found.to_owned());
                false
            }
            _ => true,
        })
        .collect();
    match rest.is_empty() {
        true => (base.to_owned(), value),
        false => (format!("{base}?{}", rest.join("&")), value),
    }
}

pub(crate) async fn connect(opts: &Opts) -> Result<Conn> {
    if opts.ssl_opts().is_some() {
        // mysql_async builds its TLS config on the process's default crypto provider, which rustls cannot choose
        // when the process links two; an application that installed one keeps it
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
    Conn::new(opts.clone()).await.map_err(|source| Error::Mysql {
        context: "connecting".to_owned(),
        source,
    })
}

pub(crate) async fn disconnect(conn: Conn) {
    // a failed goodbye leaves nothing behind: the server ends the session when the socket closes
    if let Err(error) = conn.disconnect().await {
        tracing::debug!(target: crate::LOG_TARGET, %error, "Connection goodbye failed");
    }
}

pub(crate) async fn query_rows(conn: &mut Conn, query: &str) -> Result<Vec<Row>> {
    conn.query(query).await.map_err(|source| Error::Mysql {
        context: format!("running `{query}`"),
        source,
    })
}

pub(crate) async fn query_drop(conn: &mut Conn, query: &str) -> Result<()> {
    conn.query_drop(query).await.map_err(|source| Error::Mysql {
        context: format!("running `{query}`"),
        source,
    })
}

/// A column of a result row as text, `None` for NULL.
pub(crate) fn text(row: &Row, index: usize, query: &str) -> Result<Option<String>> {
    match row.as_ref(index) {
        None => Err(unexpected(query, format!("no column {index}"))),
        Some(Value::NULL) => Ok(None),
        Some(Value::Bytes(bytes)) => String::from_utf8(bytes.clone())
            .map(Some)
            .map_err(|_| unexpected(query, format!("column {index} is not UTF-8"))),
        Some(Value::Int(n)) => Ok(Some(n.to_string())),
        Some(Value::UInt(n)) => Ok(Some(n.to_string())),
        Some(other) => Err(unexpected(query, format!("column {index} holds {other:?}"))),
    }
}

pub(crate) fn required(row: &Row, index: usize, query: &str) -> Result<String> {
    text(row, index, query)?.ok_or_else(|| unexpected(query, format!("column {index} is NULL")))
}

pub(crate) fn unexpected(query: &str, message: String) -> Error {
    Error::Core(CoreError::UnexpectedResult {
        query: query.to_owned(),
        message,
    })
}

pub(crate) fn quote_identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

pub(crate) fn quote_literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "''"))
}

pub(crate) fn quote_table_name(table: &TableRef) -> String {
    format!("{}.{}", quote_identifier(&table.schema), quote_identifier(&table.name))
}

/// The server's end of the binlog, of the kind asked for.
pub(crate) async fn read_position(conn: &mut Conn, kind: PositionKind) -> Result<MysqlPosition> {
    let (file, set) = read_status(conn).await?;
    Ok(match kind {
        PositionKind::File => MysqlPosition::File(FilePosition {
            file,
            server_uuid: read_server_uuid(conn).await?,
        }),
        PositionKind::Gtid => MysqlPosition::Gtid(set),
    })
}

/// The server's end of the binlog as a file position and as a GTID set, which MySQL writes from one statement, so
/// both name the same point.
pub(crate) async fn read_status(conn: &mut Conn) -> Result<(BinlogFile, GtidSet)> {
    let query = binlog_status_query(conn.server_version());
    let rows = query_rows(conn, query).await?;
    let row = rows
        .first()
        .ok_or_else(|| unexpected(query, "no row: the binlog is off (`log_bin`)".to_owned()))?;
    let file = required(row, 0, query)?;
    let offset = required(row, 1, query)?
        .parse()
        .map_err(|_| unexpected(query, "the position is not a number".to_owned()))?;
    let set: GtidSet = text(row, 4, query)?.unwrap_or_default().parse()?;
    Ok((BinlogFile { file, offset }, set))
}

/// The oldest server cdcx reads: the first 8.0 release with every statement and setting name it uses, such as
/// `log_replica_updates`.
const MINIMUM_VERSION: (u16, u16, u16) = (8, 0, 26);

/// The statement that reports the end of the binlog: MySQL 8.2 renamed `SHOW MASTER STATUS` to
/// `SHOW BINARY LOG STATUS`, and 8.4 removed the old name. Both return the same columns in the same order.
fn binlog_status_query(version: (u16, u16, u16)) -> &'static str {
    if version < (8, 2, 0) {
        "SHOW MASTER STATUS"
    } else {
        "SHOW BINARY LOG STATUS"
    }
}

fn format_version((major, minor, patch): (u16, u16, u16)) -> String {
    format!("{major}.{minor}.{patch}")
}

fn check_version(version: (u16, u16, u16)) -> Result<()> {
    if version >= MINIMUM_VERSION {
        Ok(())
    } else {
        Err(Error::UnsupportedServer {
            version: format_version(version),
            minimum: format_version(MINIMUM_VERSION),
        })
    }
}

pub(crate) async fn read_server_uuid(conn: &mut Conn) -> Result<String> {
    const QUERY: &str = "SELECT @@GLOBAL.server_uuid";
    let rows = query_rows(conn, QUERY).await?;
    let row = rows.first().ok_or_else(|| unexpected(QUERY, "no row".to_owned()))?;
    let mut uuid = required(row, 0, QUERY)?;
    uuid.make_ascii_lowercase();
    Ok(uuid)
}

pub(crate) fn check_server_uuid(expected: &str, actual: &str) -> Result<()> {
    if expected == actual {
        Ok(())
    } else {
        Err(Error::ServerUuidMismatch {
            expected: expected.to_owned(),
            actual: actual.to_owned(),
        })
    }
}

fn expect_setting(name: &str, value: String, expected: &str, why: &str) -> Result<()> {
    if value.eq_ignore_ascii_case(expected) {
        Ok(())
    } else {
        Err(Error::ServerSetting {
            setting: name.to_owned(),
            value,
            expected: expected.to_owned(),
            why: why.to_owned(),
        })
    }
}

pub(crate) async fn check_replica(conn: &mut Conn, replica: bool) -> Result<()> {
    if !replica {
        return Ok(());
    }
    const QUERY: &str = "SELECT @@GLOBAL.log_replica_updates";
    let rows = query_rows(conn, QUERY).await?;
    let row = rows.first().ok_or_else(|| unexpected(QUERY, "no row".to_owned()))?;
    expect_setting(
        "log_replica_updates",
        required(row, 0, QUERY)?,
        "1",
        "a replica must write applied changes to its own binlog",
    )
}

/// The server settings a read depends on. A server set otherwise is an error naming the setting, never a read
/// that loses or misreads changes.
pub(crate) async fn check_server(conn: &mut Conn, kind: PositionKind, replica: bool) -> Result<()> {
    check_version(conn.server_version())?;
    const QUERY: &str = "SELECT @@GLOBAL.log_bin, @@GLOBAL.binlog_format, @@GLOBAL.binlog_row_image, \
                         @@GLOBAL.binlog_row_value_options, @@GLOBAL.gtid_mode";
    let rows = query_rows(conn, QUERY).await?;
    let row = rows.first().ok_or_else(|| unexpected(QUERY, "no row".to_owned()))?;
    let setting = |index| text(row, index, QUERY).map(Option::unwrap_or_default);
    expect_setting("log_bin", setting(0)?, "1", "changes are read from the binlog")?;
    expect_setting(
        "binlog_format",
        setting(1)?,
        "ROW",
        "only row events carry the changed rows",
    )?;
    expect_setting(
        "binlog_row_image",
        setting(2)?,
        "FULL",
        "a change carries every column only in a full row image",
    )?;
    expect_setting(
        "binlog_row_value_options",
        setting(3)?,
        "",
        "a partial JSON update carries only the change to the document",
    )?;
    if kind == PositionKind::Gtid {
        expect_setting(
            "gtid_mode",
            setting(4)?,
            "ON",
            "a GTID set names every transaction only when each has a GTID",
        )?;
    }
    check_replica(conn, replica).await
}

/// The sizes of the binlog files the server holds, oldest first, as the end position of each file.
pub(crate) async fn read_binlog_ends(conn: &mut Conn) -> Result<Vec<BinlogFile>> {
    const QUERY: &str = "SHOW BINARY LOGS";
    query_rows(conn, QUERY)
        .await?
        .iter()
        .map(|row| {
            let mut offset: u64 = row
                .get_opt(1)
                .and_then(std::result::Result::ok)
                .ok_or_else(|| unexpected(QUERY, "the file size is not a number".to_owned()))?;
            // SHOW BINARY LOGS counts the encryption header, but binlog coordinates do not.
            if matches!(row.as_ref(2), Some(Value::Bytes(value)) if value.as_slice() == b"Yes") {
                offset = offset
                    .checked_sub(512)
                    .ok_or_else(|| unexpected(QUERY, "an encrypted log is smaller than its header".to_owned()))?;
            }
            Ok(BinlogFile {
                file: required(row, 0, QUERY)?,
                offset,
            })
        })
        .collect()
}

/// Checks that the start is retained and, for a file position, inside its file. When requested, estimates
/// the number of bytes following a file position from the file sizes, without streaming the binlog.
pub(crate) async fn check_start_available(
    conn: &mut Conn,
    start: &MysqlPosition,
    measure_backlog: bool,
) -> Result<Option<u64>> {
    match start {
        MysqlPosition::File(position) => {
            let files = read_binlog_ends(conn).await?;
            let ahead = |end: &BinlogFile| Error::StartAhead {
                start: start.to_string(),
                end: end.to_string(),
            };
            if let Some(index) = files.iter().position(|end| end.file == position.file.file) {
                let end = &files[index];
                let rest = end.offset.checked_sub(position.file.offset).ok_or_else(|| ahead(end))?;
                return Ok(measure_backlog.then(|| {
                    files[index + 1..]
                        .iter()
                        .fold(rest, |bytes, end| bytes.saturating_add(end.offset))
                }));
            }
            if let Some(end) = files.last()
                && position.file.partial_cmp(end).is_some_and(|order| order.is_gt())
            {
                return Err(ahead(end));
            }
            Err(Error::StartPurged {
                start: start.to_string(),
                available: files.into_iter().map(|end| end.file).collect::<Vec<_>>().join(", "),
            })
        }
        MysqlPosition::Gtid(set) => {
            const QUERY: &str = "SELECT @@GLOBAL.gtid_purged";
            let rows = query_rows(conn, QUERY).await?;
            let row = rows.first().ok_or_else(|| unexpected(QUERY, "no row".to_owned()))?;
            let purged: GtidSet = text(row, 0, QUERY)?.unwrap_or_default().parse()?;
            if purged <= *set {
                Ok(None)
            } else {
                Err(Error::StartPurged {
                    start: start.to_string(),
                    available: format!("every transaction after the purged {purged}"),
                })
            }
        }
    }
}

/// A table's columns, in the order the binlog writes them, and its row identity, from the catalog.
pub(crate) async fn read_relation(conn: &mut Conn, table: &TableRef) -> Result<Relation> {
    Ok(read_table(conn, table).await?.0)
}

/// A table's relation, and its row identity's columns in key order, each with its full type as the catalog writes
/// it (`bigint unsigned`, `varchar(36)`), which a snapshot bound is written as a literal of.
pub(crate) async fn read_table(conn: &mut Conn, table: &TableRef) -> Result<(Relation, Vec<KeyColumn>)> {
    let query = format!(
        "SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, CHARACTER_SET_NAME, NUMERIC_PRECISION, NUMERIC_SCALE, EXTRA \
         FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = {} AND TABLE_NAME = {} ORDER BY ORDINAL_POSITION",
        quote_literal(&table.schema),
        quote_literal(&table.name)
    );
    let rows = query_rows(conn, &query).await?;
    if rows.is_empty() {
        return Err(Error::TableNotFound {
            table: table.to_string(),
        });
    }
    let mut columns = Vec::with_capacity(rows.len());
    let mut column_types = Vec::with_capacity(rows.len());
    let mut virtual_columns = HashSet::new();
    for row in &rows {
        let name = required(row, 0, &query)?;
        let data_type = required(row, 1, &query)?;
        let column_type = required(row, 2, &query)?;
        if !is_stored(&required(row, 6, &query)?) {
            virtual_columns.insert(name.clone());
        }
        let charset = text(row, 3, &query)?;
        let number = |index| -> Result<Option<u64>> {
            text(row, index, &query)?
                .map(|n| {
                    n.parse()
                        .map_err(|_| unexpected(&query, format!("column {index} is not a number")))
                })
                .transpose()
        };
        let mysql_type = MysqlType::from_catalog(&data_type, &column_type, charset.as_deref(), number(4)?, number(5)?)
            .map_err(|unsupported| Error::UnsupportedType {
                table: table.to_string(),
                column: name.clone(),
                message: unsupported.0,
            })?;
        column_types.push(column_type);
        columns.push(RelationColumn {
            name,
            mysql_type,
            redefined: None,
        });
    }
    let (names, primary_key) = read_identity(conn, table, &virtual_columns).await?;
    let key: Vec<usize> = names
        .iter()
        .map(|name| {
            columns
                .iter()
                .position(|column| column.name == *name)
                .ok_or_else(|| unexpected(&query, format!("no row identity column {name}")))
        })
        .collect::<Result<_>>()?;
    let key_columns = key
        .iter()
        .zip(names)
        .map(|(&index, name)| KeyColumn {
            name,
            sql_type: column_types[index].clone(),
        })
        .collect();
    let relation = Relation {
        table: table.clone(),
        columns,
        key,
        primary_key,
    };
    Ok((relation, key_columns))
}

/// What a MySQL table without a row identity lacks, as the error for it names it.
const IDENTITY: &str = "primary key, nor a unique index whose columns are all NOT NULL and whole, without a prefix, \
                        an expression or a virtual generated column";

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum IdentityCandidate {
    Rejected,
    Unknown,
    Usable,
}

fn identify_index_column(
    index: &str,
    unique: bool,
    not_null: bool,
    whole: bool,
    stored: Option<bool>,
) -> IdentityCandidate {
    if index == "PRIMARY" {
        return IdentityCandidate::Usable;
    }
    match (unique && not_null && whole, stored) {
        (false, _) | (_, Some(false)) => IdentityCandidate::Rejected,
        (true, None) => IdentityCandidate::Unknown,
        (true, Some(true)) => IdentityCandidate::Usable,
    }
}

fn is_stored(extra: &str) -> bool {
    !extra.contains("VIRTUAL GENERATED")
}

/// The database whose base tables to discover.
#[derive(Debug, Clone)]
pub struct DiscoveryOptions {
    pub schema: String,
}

/// Lists base tables in one database, reporting which lack a catalog row identity.
/// This does not validate whether a table can be replicated. If hidden key metadata prevents determining a
/// table's identity, discovery fails rather than reporting that the table lacks a key.
pub async fn discover_tables(connection: &str, options: &DiscoveryOptions) -> Result<Vec<DiscoveredTable>> {
    let opts = parse_opts(connection)?;
    let mut conn = connect(&opts).await?;
    let discovered = discover_schema(&mut conn, &options.schema).await;
    disconnect(conn).await;
    discovered
}

async fn discover_schema(conn: &mut Conn, schema: &str) -> Result<Vec<DiscoveredTable>> {
    // discovery only asks if an index qualifies; reading the identity still needs SHOW INDEX's server order
    const QUERY: &str = "SELECT t.TABLE_NAME, s.INDEX_NAME, s.NULLABLE, s.SUB_PART, s.EXPRESSION, c.EXTRA \
         FROM information_schema.TABLES t \
         LEFT JOIN information_schema.STATISTICS s ON s.TABLE_SCHEMA = t.TABLE_SCHEMA AND s.TABLE_NAME = t.TABLE_NAME \
           AND s.NON_UNIQUE = 0 \
         LEFT JOIN information_schema.COLUMNS c ON c.TABLE_SCHEMA = s.TABLE_SCHEMA AND c.TABLE_NAME = s.TABLE_NAME \
           AND c.COLUMN_NAME = s.COLUMN_NAME \
         WHERE t.TABLE_SCHEMA = ? AND t.TABLE_TYPE = 'BASE TABLE'";
    let rows: Vec<Row> = conn.exec(QUERY, (schema,)).await.map_err(|source| Error::Mysql {
        context: "reading table identities from the catalog".to_owned(),
        source,
    })?;
    let mut tables = BTreeMap::<_, BTreeMap<_, IdentityCandidate>>::new();
    for row in &rows {
        let indexes = tables.entry(required(row, 0, QUERY)?).or_default();
        if let Some(index) = text(row, 1, QUERY)? {
            let not_null = required(row, 2, QUERY)?.is_empty();
            let whole = text(row, 3, QUERY)?.is_none() && text(row, 4, QUERY)?.is_none();
            // column grants can hide COLUMNS rows while leaving their indexes visible
            let stored = text(row, 5, QUERY)?.as_deref().map(is_stored);
            let candidate = identify_index_column(&index, true, not_null, whole, stored);
            indexes
                .entry(index)
                .and_modify(|status| *status = (*status).min(candidate))
                .or_insert(candidate);
        }
    }
    // one rejected column disqualifies an index, but one usable index identifies a table
    tables
        .into_iter()
        .map(|(name, indexes)| {
            let rejection_reason = match indexes.into_values().max() {
                Some(IdentityCandidate::Usable) => None,
                Some(IdentityCandidate::Unknown) => {
                    return Err(Error::IdentityMetadataHidden {
                        schema: schema.to_owned(),
                        table: name,
                    });
                }
                Some(IdentityCandidate::Rejected) | None => Some(format!("No {IDENTITY}")),
            };
            Ok(DiscoveredTable {
                table: TableRef::new(schema, name),
                rejection_reason,
            })
        })
        .collect()
}

/// The row identity's columns, in key order, and whether they are the primary key's: the primary key, or else the
/// first unique index whose columns are all NOT NULL, whole and stored, which InnoDB clusters a table without a
/// primary key on, and which the server then treats as its primary key; InnoDB never clusters on a virtual
/// generated column. `SHOW INDEX` lists the indexes in the server's order, which puts the primary key first, then
/// such unique indexes in their order in the table's definition.
async fn read_identity(
    conn: &mut Conn,
    table: &TableRef,
    virtual_columns: &HashSet<String>,
) -> Result<(Vec<String>, bool)> {
    let query = format!("SHOW INDEX FROM {}", quote_table_name(table));
    let rows = query_rows(conn, &query).await?;
    // each index's columns, in the order the server lists them, with whether each can identify a row
    let mut indexes: Vec<(String, Vec<(String, bool)>)> = Vec::new();
    for row in &rows {
        let index = required(row, 2, &query)?;
        let unique = required(row, 1, &query)? == "0";
        // an expression's column is NULL
        let column = text(row, 4, &query)?;
        let not_null = required(row, 9, &query)?.is_empty();
        let whole = text(row, 7, &query)?.is_none() && text(row, 14, &query)?.is_none();
        let stored = column.as_ref().is_some_and(|column| !virtual_columns.contains(column));
        // a primary key identifies a row whatever its columns, a prefix of one included, and InnoDB clusters on it
        let column_identifies =
            identify_index_column(&index, unique, not_null, whole, Some(stored)) == IdentityCandidate::Usable;
        let column = (column.unwrap_or_default(), column_identifies);
        match indexes.last_mut() {
            Some((name, columns)) if *name == index => columns.push(column),
            _ => indexes.push((index, vec![column])),
        }
    }
    indexes
        .into_iter()
        .find(|(_, columns)| columns.iter().all(|(_, identifies)| *identifies))
        .map(|(index, columns)| (columns.into_iter().map(|(name, _)| name).collect(), index == "PRIMARY"))
        .ok_or_else(|| {
            Error::Core(CoreError::NoRowIdentity {
                table: table.to_string(),
                identity: IDENTITY.to_owned(),
            })
        })
}

/// Every requested table's relation, keyed by table.
pub(crate) async fn read_relations(
    conn: &mut Conn,
    tables: &[TableRef],
) -> Result<std::collections::HashMap<TableRef, Arc<Relation>>> {
    let mut relations = std::collections::HashMap::with_capacity(tables.len());
    for table in tables {
        relations.insert(table.clone(), Arc::new(read_relation(conn, table).await?));
    }
    Ok(relations)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    #[test]
    fn verifies_the_server_against_the_ca_file_named_by_ssl_ca() {
        let opts =
            parse_opts("mysql://u@db:3306/app?require_ssl=true&ssl_ca=/certs/ca.pem&verify_identity=false").unwrap();

        let ssl = opts.ssl_opts().unwrap();
        assert_eq!(ssl.root_certs(), [PathBuf::from("/certs/ca.pem").into()]);
        assert!(ssl.skip_domain_validation());
        assert!(!ssl.accept_invalid_certs());
        assert_eq!(opts.db_name(), Some("app"));
    }

    #[test]
    fn rejects_a_ca_file_on_a_connection_without_tls() {
        let err = parse_opts("mysql://u@db/app?ssl_ca=/certs/ca.pem")
            .unwrap_err()
            .to_string();

        assert!(err.contains("ssl_ca") && err.contains("require_ssl"), "{err}");
    }

    #[test]
    fn connects_without_tls_unless_asked() {
        assert!(parse_opts("mysql://u@db/app").unwrap().ssl_opts().is_none());
    }

    #[test]
    fn reads_the_binlog_status_with_the_statement_the_server_version_has() {
        assert_eq!(binlog_status_query((8, 0, 26)), "SHOW MASTER STATUS");
        assert_eq!(binlog_status_query((8, 0, 46)), "SHOW MASTER STATUS");
        assert_eq!(binlog_status_query((8, 4, 0)), "SHOW BINARY LOG STATUS");
        assert_eq!(binlog_status_query((9, 7, 0)), "SHOW BINARY LOG STATUS");
    }

    #[test]
    fn accepts_servers_from_the_minimum_version() {
        for version in [(8, 0, 26), (8, 0, 46), (8, 4, 0), (9, 7, 0)] {
            assert!(check_version(version).is_ok(), "{version:?}");
        }
    }

    #[test]
    fn rejects_a_server_older_than_the_minimum_version_naming_both() {
        let err = check_version((8, 0, 18)).unwrap_err().to_string();

        assert!(err.contains("8.0.18") && err.contains("8.0.26"), "{err}");
    }
}
