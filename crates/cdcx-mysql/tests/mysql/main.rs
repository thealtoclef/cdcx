//! integration tests against MySQL; each test starts its own container, so Docker must be running
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod crash;
mod fixture;
mod guard;
mod identity;
mod load;
mod log;
mod read;
mod schema;
mod snapshot;
mod tls;
mod xa;
