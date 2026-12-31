//! Opens every database once per process.
//!
//! DuckDB protects a file with a lock that other processes respect, but two instances inside one
//! process would both get it and corrupt the file. Testing a connection that is already open, or two
//! profiles for one file, would do exactly that. All sessions of a file therefore share one instance.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

use duckdb::{AccessMode, Config, Connection};
use kestrel_core::{CoreError, CoreResult};
use uuid::Uuid;

use crate::config::{Target, check_magic, in_use};

/// Identifies an instance. In-memory databases belong to one profile.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Key {
    Memory(Uuid),
    File(PathBuf),
}

impl Key {
    pub(crate) fn new(target: Target, profile: Uuid) -> Self {
        match target {
            Target::Memory => Self::Memory(profile),
            Target::File(path) => Self::File(path),
        }
    }
}

struct Instance {
    root: Connection,
    read_only: bool,
    sessions: usize,
}

static OPEN: LazyLock<Mutex<HashMap<Key, Instance>>> = LazyLock::new(Mutex::default);

fn open_instances() -> MutexGuard<'static, HashMap<Key, Instance>> {
    OPEN.lock().unwrap_or_else(PoisonError::into_inner)
}

/// An independent connection with its own transaction, settings and temporary tables.
pub(crate) struct Session {
    // Fields drop in this order: the connection has to be gone before the instance may close.
    conn: Connection,
    _lease: Lease,
}

impl Session {
    /// Connects to the instance of `key`, opening it first when needed. Blocks on disk I/O.
    pub(crate) fn open(key: &Key, read_only: bool) -> CoreResult<Self> {
        let mut open = open_instances();
        if !open.contains_key(key) {
            let root = open_database(key, read_only)?;
            let instance = Instance {
                root,
                read_only,
                sessions: 0,
            };
            open.insert(key.clone(), instance);
        }
        // Taken before anything can fail, so an instance without sessions never stays open.
        let instance = open.get_mut(key).expect("the instance was just opened");
        instance.sessions += 1;
        let matches = instance.read_only == read_only;
        let conn = instance.root.try_clone();
        drop(open);
        let lease = Lease(key.clone());

        if !matches {
            return Err(CoreError::Connection(
                "this database is already open in Kestrel with a different read-only setting; \
                 disconnect it first"
                    .to_string(),
            ));
        }
        Ok(Self {
            conn: conn.map_err(map_error)?,
            _lease: lease,
        })
    }

    pub(crate) fn conn(&self) -> &Connection {
        &self.conn
    }
}

struct Lease(Key);

impl Drop for Lease {
    fn drop(&mut self) {
        let mut open = open_instances();
        if let Some(instance) = open.get_mut(&self.0) {
            instance.sessions -= 1;
            if instance.sessions == 0 {
                // Closes the file while the lock is held, so nobody can reopen it too early.
                open.remove(&self.0);
            }
        }
    }
}

fn open_database(key: &Key, read_only: bool) -> CoreResult<Connection> {
    // Kestrel makes no network requests of its own, so extensions are never downloaded unless the
    // user runs `INSTALL`. Read-only connections do not load any: their functions could write.
    let config = Config::default()
        .with("autoinstall_known_extensions", "false")
        .and_then(|config| {
            let autoload = if read_only { "false" } else { "true" };
            config.with("autoload_known_extensions", autoload)
        })
        .map_err(map_error)?;
    let conn = match key {
        // DuckDB has no read-only in-memory databases. The guard still applies to them.
        Key::Memory(_) => Connection::open_in_memory_with_flags(config),
        Key::File(path) => {
            check_magic(path)?;
            let mode = if read_only {
                AccessMode::ReadOnly
            } else {
                AccessMode::ReadWrite
            };
            config
                .access_mode(mode)
                .and_then(|config| Connection::open_with_flags(path, config))
        }
    }
    .map_err(map_error)?;
    if read_only {
        // Settings can make a query write files, for example through logging or profiling.
        conn.execute_batch("SET lock_configuration = true")
            .map_err(map_error)?;
    }
    Ok(conn)
}

/// Maps a driver error to the core error the UI knows how to present.
pub(crate) fn map_error(err: duckdb::Error) -> CoreError {
    let message = match err {
        duckdb::Error::DuckDBFailure(_, Some(message)) => message,
        other => other.to_string(),
    };
    if message.starts_with("INTERRUPT") {
        CoreError::Cancelled
    } else if message.contains("Could not set lock on file") {
        in_use(&message)
    } else if message.contains("read-only mode") {
        CoreError::ReadOnlyViolation(message)
    } else {
        CoreError::Query(message)
    }
}
