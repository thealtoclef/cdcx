//! What cdcx queries from `INFORMATION_SCHEMA`: change stream membership and settings, table columns and keys.

use cdcx_core::{DiscoveredTable, KeyColumn, TableRef};
use google_cloud_spanner::client::DatabaseClient;
use google_cloud_spanner::result::Row;
use google_cloud_spanner::statement::Statement;
use google_cloud_spanner::value::Value;

use crate::session::{Connection, connect, query_rows, unexpected};
use crate::types::SpannerType;
use crate::{Error, Result};

/// The value capture types whose records hold every tracked column of an inserted or updated row.
const FULL_ROW_CAPTURE_TYPES: [&str; 2] = ["NEW_ROW", "NEW_ROW_AND_OLD_VALUES"];
/// What `NOT NULL` adds to a key column's type, which decides how a range of keys treats NULL.
const NOT_NULL: &str = " NOT NULL";
/// What a descending key column adds to its type, which decides the order of the key's index.
const DESCENDING: &str = " DESC";
const IDENTITY: &str = "primary key column, as it is declared with PRIMARY KEY ()";

fn cell(row: &Row, index: usize, context: &str) -> Result<Option<String>> {
    let value = row
        .raw_values()
        .get(index)
        .ok_or_else(|| unexpected(context, format!("no column {index}")))?;
    if value.is_null() {
        return Ok(None);
    }
    match (value.as_str(), value.as_bool()) {
        (Some(text), _) => Ok(Some(text.to_owned())),
        (_, Some(flag)) => Ok(Some(flag.to_string())),
        _ => Err(unexpected(context, format!("column {index} is {value:?}"))),
    }
}

fn required(row: &Row, index: usize, context: &str) -> Result<String> {
    cell(row, index, context)?.ok_or_else(|| unexpected(context, format!("column {index} is NULL")))
}

/// Fails unless the database uses the GoogleSQL dialect: a PostgreSQL-dialect database names its change stream
/// functions and types differently.
pub(crate) async fn check_dialect(client: &DatabaseClient, database: &str) -> Result<()> {
    let context = "reading the database dialect";
    let rows = query_rows(
        client,
        Statement::builder(
            "SELECT OPTION_VALUE FROM INFORMATION_SCHEMA.DATABASE_OPTIONS WHERE OPTION_NAME = 'database_dialect'",
        )
        .build(),
        context,
    )
    .await?;
    let dialect = match rows.first() {
        Some(row) => required(row, 0, context)?,
        None => return Err(unexpected(context, "the database lists no database_dialect option")),
    };
    match dialect.as_str() {
        "GOOGLE_STANDARD_SQL" => Ok(()),
        _ => Err(Error::Dialect {
            database: database.to_owned(),
            dialect,
        }),
    }
}

/// Fails unless the change stream records every insert, update and delete (TTL deletes may be excluded) of each
/// table with all its columns, in records that hold whole rows.
pub(crate) async fn check_change_stream(client: &DatabaseClient, name: &str, tables: &[TableRef]) -> Result<()> {
    let context = "reading the change stream";
    let streams = query_rows(
        client,
        Statement::builder("SELECT `ALL` FROM INFORMATION_SCHEMA.CHANGE_STREAMS WHERE CHANGE_STREAM_NAME = @name")
            .add_param("name", name)
            .build(),
        context,
    )
    .await?;
    let watches_all = match streams.first() {
        Some(row) => required(row, 0, context)? == "true",
        None => return Err(Error::ChangeStreamNotFound { name: name.to_owned() }),
    };
    let options = query_rows(
        client,
        Statement::builder(
            "SELECT OPTION_NAME, OPTION_VALUE FROM INFORMATION_SCHEMA.CHANGE_STREAM_OPTIONS \
             WHERE CHANGE_STREAM_NAME = @name",
        )
        .add_param("name", name)
        .build(),
        context,
    )
    .await?
    .iter()
    .map(|row| Ok((required(row, 0, context)?, required(row, 1, context)?)))
    .collect::<Result<Vec<_>>>()?;
    check_options(name, &options)?;
    if watches_all {
        return Ok(());
    }
    let watched = query_rows(
        client,
        Statement::builder(
            "SELECT TABLE_SCHEMA, TABLE_NAME, ALL_COLUMNS FROM INFORMATION_SCHEMA.CHANGE_STREAM_TABLES \
             WHERE CHANGE_STREAM_NAME = @name",
        )
        .add_param("name", name)
        .build(),
        context,
    )
    .await?
    .iter()
    .map(|row| {
        Ok((
            TableRef::new(cell(row, 0, context)?.unwrap_or_default(), required(row, 1, context)?),
            required(row, 2, context)? == "true",
        ))
    })
    .collect::<Result<Vec<_>>>()?;
    for table in tables {
        match watched.iter().find(|(watched, _)| watched == table) {
            None => {
                return Err(Error::ChangeStreamOptions {
                    name: name.to_owned(),
                    message: format!("it does not watch table {table}"),
                });
            }
            Some((_, false)) => return Err(partial_columns(name, table)),
            Some((_, true)) => {}
        }
    }
    Ok(())
}

fn partial_columns(name: &str, table: &TableRef) -> Error {
    Error::ChangeStreamOptions {
        name: name.to_owned(),
        message: format!("it watches only some columns of table {table}; watch all of them"),
    }
}

fn check_options(name: &str, options: &[(String, String)]) -> Result<()> {
    let option = |key: &str| {
        options
            .iter()
            .find(|(option, _)| option.eq_ignore_ascii_case(key))
            .map(|(_, value)| value.trim().trim_matches(|c| c == '\'' || c == '"'))
    };
    let failed = |message: String| Error::ChangeStreamOptions {
        name: name.to_owned(),
        message,
    };
    // Spanner's default when the option is not set
    let capture = option("value_capture_type").unwrap_or("OLD_AND_NEW_VALUES");
    if !FULL_ROW_CAPTURE_TYPES.contains(&capture) {
        return Err(failed(format!(
            "its value_capture_type is {capture}, whose updates hold only the changed columns; run `ALTER CHANGE \
             STREAM {name} SET OPTIONS (value_capture_type = 'NEW_ROW')`"
        )));
    }
    for excluded in ["exclude_insert", "exclude_update", "exclude_delete"] {
        if option(excluded).is_some_and(|value| value.eq_ignore_ascii_case("true")) {
            return Err(failed(format!("it sets {excluded}, so it leaves those changes out")));
        }
    }
    if let Some(mode) = option("partition_mode")
        && mode != "IMMUTABLE_KEY_RANGE"
    {
        return Err(failed(format!(
            "its partition_mode is {mode}; cdcx reads change streams whose partitions keep their key ranges \
             (IMMUTABLE_KEY_RANGE)"
        )));
    }
    Ok(())
}

/// The change stream whose tables to discover.
#[derive(Debug, Clone)]
pub struct DiscoveryOptions {
    pub change_stream: String,
}

/// Lists a change stream's tables and reports table-level blockers, without reading the stream or checking
/// its capture settings.
pub async fn discover_tables(connection: &Connection, options: &DiscoveryOptions) -> Result<Vec<DiscoveredTable>> {
    let client = connect(connection).await?;
    check_dialect(&client, &connection.database).await?;
    discover_stream(&client, &options.change_stream).await
}

async fn discover_stream(client: &DatabaseClient, name: &str) -> Result<Vec<DiscoveredTable>> {
    // the catalog omits implicit membership from CHANGE_STREAM_TABLES for a stream that watches all tables
    const QUERY: &str = "WITH stream AS ( \
         SELECT `ALL` AS watches_all FROM INFORMATION_SCHEMA.CHANGE_STREAMS WHERE CHANGE_STREAM_NAME = @name \
         ), tracked AS ( \
           SELECT t.TABLE_SCHEMA, t.TABLE_NAME, TRUE AS ALL_COLUMNS \
           FROM stream s CROSS JOIN INFORMATION_SCHEMA.TABLES t \
           WHERE s.watches_all AND t.TABLE_TYPE = 'BASE TABLE' \
             AND UPPER(t.TABLE_SCHEMA) NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS') \
           UNION ALL \
           SELECT t.TABLE_SCHEMA, t.TABLE_NAME, t.ALL_COLUMNS \
           FROM stream s CROSS JOIN INFORMATION_SCHEMA.CHANGE_STREAM_TABLES t \
           WHERE NOT s.watches_all AND t.CHANGE_STREAM_NAME = @name \
         ) \
         SELECT t.TABLE_SCHEMA, t.TABLE_NAME, t.ALL_COLUMNS, COUNT(k.COLUMN_NAME) > 0, \
           MIN(IF(c.IS_GENERATED != 'NEVER', k.COLUMN_NAME, NULL)), \
           COUNT(k.COLUMN_NAME) = COUNT(c.IS_GENERATED) \
         FROM stream s LEFT JOIN tracked t ON TRUE \
         LEFT JOIN INFORMATION_SCHEMA.INDEX_COLUMNS k ON k.TABLE_SCHEMA = t.TABLE_SCHEMA \
           AND k.TABLE_NAME = t.TABLE_NAME AND k.INDEX_TYPE = 'PRIMARY_KEY' \
         LEFT JOIN INFORMATION_SCHEMA.COLUMNS c ON c.TABLE_SCHEMA = k.TABLE_SCHEMA \
           AND c.TABLE_NAME = k.TABLE_NAME AND c.COLUMN_NAME = k.COLUMN_NAME \
         GROUP BY t.TABLE_SCHEMA, t.TABLE_NAME, t.ALL_COLUMNS ORDER BY t.TABLE_SCHEMA, t.TABLE_NAME";
    let context = "discovering change stream tables";
    let rows = query_rows(
        client,
        Statement::builder(QUERY).add_param("name", name).build(),
        context,
    )
    .await?;
    if rows.is_empty() {
        return Err(Error::ChangeStreamNotFound { name: name.to_owned() });
    }
    let mut tables = Vec::with_capacity(rows.len());
    for row in &rows {
        let Some(table) = cell(row, 1, context)? else {
            continue;
        };
        let table = TableRef::new(cell(row, 0, context)?.unwrap_or_default(), table);
        let rejection_reason = if required(row, 2, context)? == "false" {
            Some(partial_columns(name, &table).to_string())
        } else if required(row, 3, context)? == "false" {
            Some(format!("No {IDENTITY}"))
        } else if let Some(column) = cell(row, 4, context)? {
            Some(
                Error::KeyGenerated {
                    table: table.to_string(),
                    column,
                }
                .to_string(),
            )
        } else if required(row, 5, context)? == "false" {
            return Err(unexpected(
                context,
                format!("key column metadata is not visible for table {table}"),
            ));
        } else {
            None
        };
        tables.push(DiscoveredTable {
            table,
            rejection_reason,
        });
    }
    Ok(tables)
}

/// The names of the columns a change stream records, in table order: every column but the generated ones, which
/// change records leave out.
pub(crate) async fn read_columns(client: &DatabaseClient, table: &TableRef) -> Result<Vec<String>> {
    let context = format!("reading the columns of table {table}");
    let rows = query_rows(
        client,
        Statement::builder(
            "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS \
             WHERE TABLE_SCHEMA = @schema AND TABLE_NAME = @name AND IS_GENERATED = 'NEVER' \
             ORDER BY ORDINAL_POSITION",
        )
        .add_param("schema", table.schema.as_str())
        .add_param("name", table.name.as_str())
        .build(),
        &context,
    )
    .await?;
    if rows.is_empty() {
        return Err(Error::TableNotFound {
            table: table.to_string(),
        });
    }
    rows.iter().map(|row| required(row, 0, &context)).collect()
}

/// The primary key's columns in key order, each typed as the catalog writes it, with ` NOT NULL` for a column that
/// cannot be NULL, then ` DESC` for a descending key column. The primary key is the table's row identity: a table
/// declared with `PRIMARY KEY ()`, which holds one row, has none, and one with a generated key column has none a
/// change record carries.
pub(crate) async fn read_key(client: &DatabaseClient, table: &TableRef) -> Result<Vec<KeyColumn>> {
    let context = format!("reading the primary key of table {table}");
    let rows = query_rows(
        client,
        Statement::builder(
            "SELECT k.COLUMN_NAME, c.SPANNER_TYPE, c.IS_NULLABLE, k.COLUMN_ORDERING, c.IS_GENERATED \
             FROM INFORMATION_SCHEMA.INDEX_COLUMNS k \
             JOIN INFORMATION_SCHEMA.COLUMNS c ON c.TABLE_SCHEMA = k.TABLE_SCHEMA \
             AND c.TABLE_NAME = k.TABLE_NAME AND c.COLUMN_NAME = k.COLUMN_NAME \
             WHERE k.TABLE_SCHEMA = @schema AND k.TABLE_NAME = @name AND k.INDEX_TYPE = 'PRIMARY_KEY' \
             ORDER BY k.ORDINAL_POSITION",
        )
        .add_param("schema", table.schema.as_str())
        .add_param("name", table.name.as_str())
        .build(),
        &context,
    )
    .await?;
    if rows.is_empty() {
        // a table that does not exist has no key either
        read_columns(client, table).await?;
        return Err(Error::Core(cdcx_core::Error::NoRowIdentity {
            table: table.to_string(),
            identity: IDENTITY.to_owned(),
        }));
    }
    rows.iter()
        .map(|row| {
            let name = required(row, 0, &context)?;
            if required(row, 4, &context)? != "NEVER" {
                return Err(Error::KeyGenerated {
                    table: table.to_string(),
                    column: name,
                });
            }
            let nullable = required(row, 2, &context)? == "YES";
            let ordering = required(row, 3, &context)?;
            let descending = match ordering.as_str() {
                "ASC" => false,
                "DESC" => true,
                other => return Err(unexpected(&context, format!("key column ordering {other}"))),
            };
            Ok(KeyColumn {
                name,
                sql_type: format!(
                    "{}{}{}",
                    required(row, 1, &context)?,
                    if nullable { "" } else { NOT_NULL },
                    if descending { DESCENDING } else { "" }
                ),
            })
        })
        .collect()
}

/// A primary key column as a range over it needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeyType {
    pub(crate) name: String,
    /// the type, without its length
    pub(crate) spanner_type: SpannerType,
    pub(crate) nullable: bool,
    /// whether the key's index orders the column from its highest value, with NULL last
    pub(crate) descending: bool,
}

/// A key column's type, nullability and order, from the type `read_key` writes.
pub(crate) fn parse_key_type(table: &TableRef, column: &KeyColumn) -> Result<KeyType> {
    let (base, descending) = match column.sql_type.strip_suffix(DESCENDING) {
        Some(base) => (base, true),
        None => (column.sql_type.as_str(), false),
    };
    let (base, nullable) = match base.strip_suffix(NOT_NULL) {
        Some(base) => (base, false),
        None => (base, true),
    };
    let unsplittable = |reason: &str| Error::UnsplittableKey {
        table: table.to_string(),
        column: column.name.clone(),
        sql_type: column.sql_type.clone(),
        reason: reason.to_owned(),
    };
    let name = base.split('(').next().unwrap_or(base);
    let spanner_type = SpannerType::from_record_type(&serde_json::json!({ "code": name }))
        .map_err(|_| unsplittable("its values have no order a range can be written in"))?;
    spanner_type.splits().map_err(unsplittable)?;
    Ok(KeyType {
        name: column.name.clone(),
        spanner_type,
        nullable,
        descending,
    })
}

/// A value of a key as text, as Spanner encodes it: a bool as `true` or `false`, anything else as its string.
pub(crate) fn key_text(value: &Value) -> Option<String> {
    if let Some(text) = value.as_str() {
        return Some(text.to_owned());
    }
    value.as_bool().map(|flag| flag.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect()
    }

    #[test]
    fn requires_records_of_whole_rows_and_every_kind_of_change() {
        assert!(check_options("s", &options(&[("value_capture_type", "NEW_ROW")])).is_ok());
        assert!(check_options("s", &options(&[("value_capture_type", "'NEW_ROW_AND_OLD_VALUES'")])).is_ok());

        let default = check_options("s", &[]).unwrap_err().to_string();
        let excluded = check_options(
            "s",
            &options(&[("value_capture_type", "NEW_ROW"), ("exclude_delete", "true")]),
        )
        .unwrap_err()
        .to_string();
        let mutable = check_options(
            "s",
            &options(&[
                ("value_capture_type", "NEW_ROW"),
                ("partition_mode", "MUTABLE_KEY_RANGE"),
            ]),
        )
        .unwrap_err()
        .to_string();

        assert!(default.contains("OLD_AND_NEW_VALUES"), "{default}");
        assert!(excluded.contains("exclude_delete"), "{excluded}");
        // a stream may leave TTL deletes out, which keeps expired rows in the destination
        assert!(
            check_options(
                "s",
                &options(&[("value_capture_type", "NEW_ROW"), ("exclude_ttl_deletes", "true")])
            )
            .is_ok()
        );
        assert!(mutable.contains("MUTABLE_KEY_RANGE"), "{mutable}");
    }

    #[test]
    fn parses_key_types_and_rejects_float_keys() {
        let table = TableRef::new("", "t");
        let key = |sql_type: &str| KeyColumn {
            name: "k".to_owned(),
            sql_type: sql_type.to_owned(),
        };

        let string = parse_key_type(&table, &key("STRING(36) NOT NULL DESC")).unwrap();
        assert_eq!(
            (string.spanner_type, string.nullable, string.descending),
            (SpannerType::String, false, true)
        );
        let int = parse_key_type(&table, &key("INT64")).unwrap();
        assert_eq!(
            (int.spanner_type, int.nullable, int.descending),
            (SpannerType::Int64, true, false)
        );
        assert!(parse_key_type(&table, &key("FLOAT64 NOT NULL")).is_err());
    }
}
