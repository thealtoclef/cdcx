//! Bounded change data capture reader for Postgres, MySQL and Spanner.
//!
//! A read streams the changes between a start and a stop position the caller holds, as Arrow record batches. What
//! every source shares is in `cdcx-core`, re-exported here; each source is a crate of its own, re-exported as a
//! module.

pub use cdcx_cloud_sql as cloud_sql;
pub use cdcx_core::*;
pub use cdcx_mysql as mysql;
pub use cdcx_postgres as postgres;
pub use cdcx_spanner as spanner;
