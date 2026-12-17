//! integration tests against the Spanner emulator; each test starts its own container, so Docker must be running
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fixture;
mod read;
mod snapshot;
mod types;
