//! Spanner change stream records, and table snapshots with the same types.

mod catalog;
mod error;
mod lineage;
mod position;
mod reader;
mod record;
mod session;
mod snapshot;
mod table;
mod types;

pub use catalog::{DiscoveryOptions, discover_tables};
pub use error::{Error, Result};
pub use position::SpannerPosition;
pub use reader::{ReadOptions, SpannerReader, current_position};
pub use session::{Connection, Credentials};
pub use snapshot::{SnapshotOptions, SpannerSnapshot, plan_snapshot};

/// The target of every event this crate logs; Python's logging receives them on the logger of this name.
const LOG_TARGET: &str = "cdcx.spanner";
