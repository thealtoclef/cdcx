//! integration tests against Postgres; each test starts its own container, so Docker must be running
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod battle;
mod fixture;
mod guard;
mod identity;
mod log;
mod read;
mod schema;
mod snapshot;
mod source;
mod standby;
mod tls;
