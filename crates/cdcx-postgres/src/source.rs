use tokio_postgres::Client;

use super::Lsn;
use super::session::{
    check_publication, check_slot_plugin, connect, disconnect, parse_config, quote_literal, simple_query,
};
use cdcx_core::TableRef;

use crate::{Error, Result};
use cdcx_core::Error as CoreError;

/// The publication a read streams from, which must exist, and its replication slot, created when it does not.
#[derive(Debug, Clone)]
pub struct PrepareOptions {
    pub slot: String,
    pub publication: String,
    /// the tables the publication must publish
    pub tables: Vec<TableRef>,
}

/// The replication slot to drop.
#[derive(Debug, Clone)]
pub struct DropSlotOptions {
    pub slot: String,
}

/// Makes the source ready for reads and returns the position to read from.
///
/// The publication decides what the source publishes, so its owner creates it; it must exist and publish every
/// requested table. An existing slot must use pgoutput, and its position is the one it confirmed last. A missing
/// slot is created, and its position is where it starts keeping changes: the caller takes its snapshot after that,
/// and reads changes from it.
pub async fn prepare(connection: &str, options: &PrepareOptions) -> Result<Lsn> {
    let config = parse_config(connection)?;
    let (client, task) = connect(&config).await?;
    let prepared = prepare_source(&client, options).await;
    disconnect(client, task).await;
    prepared
}

async fn prepare_source(client: &Client, options: &PrepareOptions) -> Result<Lsn> {
    let existing = simple_query(
        client,
        &format!(
            "SELECT 1 FROM pg_publication WHERE pubname = {}",
            quote_literal(&options.publication)
        ),
    )
    .await?;
    if existing.is_empty() {
        return Err(Error::PublicationNotFound {
            publication: options.publication.clone(),
        });
    }
    check_publication(client, &options.publication, &options.tables).await?;

    let slot = quote_literal(&options.slot);
    let query = format!("SELECT plugin, confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = {slot}");
    let existing = simple_query(client, &query).await?;
    let position = match existing.first().map(Vec::as_slice) {
        None => {
            let create = format!("SELECT lsn::text FROM pg_create_logical_replication_slot({slot}, 'pgoutput')");
            let created = simple_query(client, &create).await?;
            match created.first().map(Vec::as_slice) {
                Some([Some(position)]) => {
                    tracing::info!(target: crate::LOG_TARGET, slot = %options.slot, %position, "Created replication slot");
                    position.clone()
                }
                _ => {
                    return Err(Error::Core(CoreError::UnexpectedResult {
                        query: create,
                        message: "no slot position".to_owned(),
                    }));
                }
            }
        }
        Some([plugin, confirmed]) => {
            check_slot_plugin(&options.slot, plugin.as_deref())?;
            tracing::info!(
                target: crate::LOG_TARGET,
                slot = %options.slot,
                confirmed = confirmed.as_deref().unwrap_or(""),
                "Using existing replication slot"
            );
            confirmed.clone().ok_or_else(|| {
                Error::Core(CoreError::UnexpectedResult {
                    query: query.clone(),
                    message: "no confirmed position for the slot".to_owned(),
                })
            })?
        }
        Some(_) => {
            return Err(Error::Core(CoreError::UnexpectedResult {
                query,
                message: "malformed pg_replication_slots row".to_owned(),
            }));
        }
    };
    position.parse()
}

/// Drops a replication slot, so the source stops keeping changes for it.
pub async fn drop_slot(connection: &str, options: &DropSlotOptions) -> Result<()> {
    let config = parse_config(connection)?;
    let (client, task) = connect(&config).await?;
    let dropped = simple_query(
        &client,
        &format!("SELECT pg_drop_replication_slot({})", quote_literal(&options.slot)),
    )
    .await
    .map(|_| ());
    disconnect(client, task).await;
    if dropped.is_ok() {
        tracing::info!(target: crate::LOG_TARGET, slot = %options.slot, "Dropped replication slot");
    }
    dropped
}
