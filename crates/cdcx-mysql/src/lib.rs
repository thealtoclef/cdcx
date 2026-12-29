//! MySQL binlog row events, and table snapshots with the same types.

mod ddl;
mod error;
mod history;
mod json_diff;
mod position;
mod reader;
mod session;
mod snapshot;
mod table;
mod types;
mod xa;

pub use error::{Error, Result};
pub use position::{BinlogFile, FilePosition, GtidSet, MysqlPosition, PositionKind};
pub use reader::{
    BinlogHealth, BinlogHealthOptions, MysqlReader, PositionOptions, ReadOptions, binlog_health, current_position,
};
pub use session::{DiscoveryOptions, discover_tables};
pub use snapshot::{MysqlSnapshot, PlanOptions, SnapshotOptions, plan_snapshot};

/// The target of every event this crate logs; Python's logging receives them on the logger of this name.
const LOG_TARGET: &str = "cdcx.mysql";
