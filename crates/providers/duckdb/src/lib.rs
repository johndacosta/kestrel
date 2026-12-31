//! DuckDB `SqlProvider` for Kestrel.
//!
//! DuckDB runs inside the Kestrel process, so there is no server, network or password. The crate is
//! split into small, independently tested pieces:
//!
//! - [`config`] turns a [`kestrel_core::ConnectionProfile`] into a local file or an in-memory
//!   database.
//! - `instance` makes sure a file is opened only once per process.
//! - `guard` lets DuckDB's own parser confirm that a statement only reads.
//! - `decode` maps Arrow values to [`kestrel_core::CellValue`]s.
//! - `metadata` holds the catalog queries.
//! - [`provider`] implements the connection and SQL capabilities.

pub mod config;
mod decode;
mod guard;
mod instance;
mod metadata;
pub mod provider;
#[cfg(test)]
mod tests;

pub use config::{Target, resolve_target};
pub use provider::{DuckDbProvider, DuckDbProviderFactory, MAX_ROWS_LIMIT};
