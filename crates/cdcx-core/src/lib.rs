//! What every cdcx source shares, so a source implements only what is particular to its engine.
//!
//! - [`change`]: the change envelope, the metadata columns every batch carries and [`ChangeBatch`].
//! - [`Position`]: the plain value a caller stores to resume a read.
//! - [`types`]: the Arrow type of every column, with Arrow's canonical extension types, and the decoding of the
//!   text forms engines share.
//! - [`batch`]: batch size limits, [`BatchStream`], which every read and snapshot implements, [`Failure`],
//!   which keeps a failed read failed, [`ReadTally`], which counts what a read yielded for its log, and
//!   [`AlteredValues`], which counts the values a read could not keep as written, for one warning each.
//! - [`relations`]: the tables a change stream announced, matched to the requested ones by the engine's table id.
//! - [`snapshot`]: row identity range snapshots; a source answers three queries and the planning is shared.

pub mod batch;
pub mod change;
mod error;
mod position;
pub mod relations;
pub mod snapshot;
pub mod types;

pub use batch::{
    AlteredColumn, AlteredValues, BatchSize, BatchStream, Failure, MAX_BATCH_BYTES, ReadTally, UnidentifiedRows,
};
pub use change::{
    COMMIT_TIMESTAMP_COLUMN, ChangeBatch, ChangeColumns, ChangeColumnsBuilder, IDENTITY_METADATA, OPERATION_COLUMN,
    Operation, POSITION_COLUMN, RESERVED_COLUMN_PREFIX, TableRef, UNAVAILABLE_COLUMN, identity_columns,
};
pub use error::{Error, Result};
pub use position::Position;
pub use relations::{DiscoveredTable, RelationMap};
pub use snapshot::{
    ChunkSplit, KeyColumn, Page, PageCount, SnapshotChunk, SnapshotPartition, SnapshotPlanOptions, SnapshotSource,
    SnapshotTimeouts, SplitBasis, check_chunk_partition, check_chunk_split, count_partitions, plan_snapshot,
    require_key_values, require_page_bound, size_next_page,
};
pub use types::ColumnType;
