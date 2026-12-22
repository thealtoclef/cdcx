//! integration tests against Postgres; each test starts its own container, so Docker must be running
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod baseline;
mod battle;
mod crash;
mod fixture;
mod guard;
mod identity;
mod load;
mod log;
mod read;
mod schema;
mod snapshot;
mod source;
mod standby;
mod tls;
