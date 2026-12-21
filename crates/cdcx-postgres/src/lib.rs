//! Postgres logical replication through the pgoutput plugin, and table snapshots with the same types.

mod array;
mod copy;
mod datetime;
mod error;
mod lsn;
mod reader;
mod session;
mod snapshot;
mod source;
mod table;
mod tls;
mod types;

pub use error::{Error, Result};
pub use lsn::Lsn;
pub use reader::{PostgresReader, ReadOptions, SlotHealth, SlotHealthOptions, current_position, slot_health};
pub use session::{DiscoveryOptions, discover_tables};
pub use snapshot::{PlanOptions, PostgresSnapshot, SnapshotOptions, plan_snapshot};
pub use source::{DropSlotOptions, PrepareOptions, drop_slot, prepare};

/// The target of every event this crate logs; Python's logging receives them on the logger of this name.
const LOG_TARGET: &str = "cdcx.postgres";
