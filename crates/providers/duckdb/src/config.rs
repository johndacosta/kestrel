//! Resolves the path a profile points at.

use std::fs::File;
use std::io::Read as _;
use std::path::{Path, PathBuf};

use kestrel_core::{CoreError, CoreResult};

/// Path that opens an empty database held in memory.
pub const MEMORY_PATH: &str = ":memory:";

/// Where a DuckDB file stores its magic bytes, after the checksum of the first header.
const MAGIC_OFFSET: usize = 8;

/// Windows error for a file that another program has open without sharing it.
const ERROR_SHARING_VIOLATION: i32 = 32;

/// What a connection opens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    /// An empty in-memory database, useful to query Parquet, CSV and JSON files.
    Memory,
    /// An existing database file, with symbolic links resolved.
    File(PathBuf),
}

/// Resolves the path of a profile.
///
/// The file has to exist: DuckDB would silently create a new database for a mistyped path.
pub fn resolve_target(raw: &str) -> CoreResult<Target> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Err(invalid("the database path must not be empty"));
    }
    if raw == MEMORY_PATH {
        return Ok(Target::Memory);
    }
    // MotherDuck and object storage paths carry tokens and need extensions.
    let lower = raw.to_ascii_lowercase();
    if raw.contains("://") || lower.starts_with("md:") || lower.starts_with("motherduck:") {
        return Err(invalid("only local DuckDB files are supported"));
    }

    let path = expand_home(raw);
    let resolved = path
        .canonicalize()
        .map_err(|err| CoreError::Connection(format!("cannot open {}: {err}", path.display())))?;
    if !resolved.is_file() {
        return Err(invalid(format!("{} is not a file", path.display())));
    }
    Ok(Target::File(resolved))
}

fn invalid(message: impl Into<String>) -> CoreError {
    CoreError::InvalidProfile(message.into())
}

/// The error for a file that is locked by another program.
pub(crate) fn in_use(details: &str) -> CoreError {
    CoreError::Connection(format!(
        "another program has this database open. DuckDB allows either one program that writes or \
         several that only read. {details}"
    ))
}

fn expand_home(raw: &str) -> PathBuf {
    let rest = raw.strip_prefix("~/").or_else(|| raw.strip_prefix("~\\"));
    match (rest, std::env::home_dir()) {
        (Some(rest), Some(home)) => home.join(rest),
        _ => PathBuf::from(raw),
    }
}

/// Rejects files DuckDB cannot open as a database, with a hint for the ones it can query.
///
/// Only call this before the file is opened: on Windows nobody can read an open database file.
pub(crate) fn check_magic(path: &Path) -> CoreResult<()> {
    let mut header = Vec::new();
    File::open(path)
        .and_then(|file| file.take(16).read_to_end(&mut header))
        .map_err(|err| {
            if cfg!(windows) && err.raw_os_error() == Some(ERROR_SHARING_VIOLATION) {
                return in_use(&err.to_string());
            }
            CoreError::Connection(format!("cannot read {}: {err}", path.display()))
        })?;
    if header.is_empty() {
        return Err(invalid(
            "this file is empty, so it is not a DuckDB database",
        ));
    }
    if header.get(MAGIC_OFFSET..MAGIC_OFFSET + 4) == Some(b"DUCK") {
        return Ok(());
    }
    if header.starts_with(b"SQLite format 3") {
        return Err(invalid("this is a SQLite database, not a DuckDB one"));
    }
    Err(invalid(format!(
        "this is not a DuckDB database. To query a Parquet, CSV or JSON file, connect to \
         {MEMORY_PATH} and run: FROM '{}'",
        path.display()
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(raw: &str) -> String {
        resolve_target(raw).expect_err(raw).to_string()
    }

    #[test]
    fn memory_needs_no_file() {
        assert_eq!(resolve_target(" :memory: ").unwrap(), Target::Memory);
    }

    #[test]
    fn remote_and_empty_paths_are_rejected() {
        assert!(message(" ").contains("must not be empty"));
        for raw in [
            "md:sales?motherduck_token=x",
            "s3://bucket/a.duckdb",
            "https://h/a",
        ] {
            let message = message(raw);
            assert!(message.contains("only local"), "{raw}: {message}");
            assert!(!message.contains("token"), "{message}");
        }
    }

    #[test]
    fn a_mistyped_path_is_not_created() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing.duckdb");
        assert!(message(path.to_str().unwrap()).contains("cannot open"));
        assert!(!path.exists());
        assert!(message(dir.path().to_str().unwrap()).contains("not a file"));
    }

    #[test]
    fn other_file_formats_get_a_hint() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.parquet");
        let message = |path| check_magic(path).unwrap_err().to_string();
        std::fs::write(&path, b"PAR1 and some more bytes").unwrap();
        assert!(message(&path).contains("connect to :memory:"));
        std::fs::write(&path, b"").unwrap();
        assert!(message(&path).contains("empty"));
        std::fs::write(&path, b"SQLite format 3\0").unwrap();
        assert!(message(&path).contains("SQLite"));
    }
}
