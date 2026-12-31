//! Confirms with DuckDB's own parser that a statement only reads.
//!
//! The text guard in `kestrel-core` runs first, but it only approximates DuckDB's grammar. The
//! database cannot be trusted to refuse writes either: `COPY ... TO` writes files even when the
//! database is open read-only, and preparing `SELECT 1; COPY ...` runs everything but the last
//! statement. So DuckDB parses the text without running it, and the tree it returns is checked.

use duckdb::Connection;
use kestrel_core::{CoreError, CoreResult};
use serde_json::Value;

use crate::instance::map_error;

/// Query nodes that read. Anything else, such as an `INSERT` in a CTE, is refused.
const READING_NODES: &[&str] = &[
    "SELECT_NODE",
    "SET_OPERATION_NODE",
    "RECURSIVE_CTE_NODE",
    "CTE_NODE",
];

/// Functions that change the instance, write files or run SQL that this check cannot see.
///
/// Read-only connections cannot load extensions, so only built-in functions matter.
const REFUSED_FUNCTIONS: &[&str] = &[
    "add_grammar_extension",
    "checkpoint",
    "create_external_resource",
    "deregister_external_resource",
    "destroy_external_resource",
    "disable_logging",
    "disable_profiling",
    "enable_logging",
    "enable_profiling",
    "force_checkpoint",
    "json_execute_serialized_sql",
    "nextval",
    "query",
    "register_external_resource",
    "register_external_resource_type",
    "remove_grammar_extension",
    "truncate_duckdb_logs",
];

/// Fails unless every statement in `sql` only reads. Runs nothing.
pub(crate) fn ensure_reads(conn: &Connection, sql: &str) -> CoreResult<()> {
    let tree = parse(conn, strip_explain(sql))?;
    if tree["error"] != Value::Bool(false) {
        let message = tree["error_message"].as_str().unwrap_or("unknown error");
        return Err(if tree["error_type"] == "not implemented" {
            refused("statement is not read-only")
        } else {
            CoreError::Query(message.to_string())
        });
    }
    check(&tree["statements"])
}

/// Whether `sql` holds no statement, only whitespace and comments.
pub(crate) fn is_blank(conn: &Connection, sql: &str) -> CoreResult<bool> {
    // Cheap for the common case: a statement that starts with a word is not blank.
    if sql.trim_start().starts_with(char::is_alphabetic) {
        return Ok(false);
    }
    let tree = parse(conn, sql)?;
    Ok(tree["statements"].as_array().is_some_and(Vec::is_empty))
}

/// Parses `sql` without running it. DuckDB can only return the tree of statements that query.
fn parse(conn: &Connection, sql: &str) -> CoreResult<Value> {
    let tree: String = conn
        .query_row(
            "SELECT json_serialize_sql(?::VARCHAR)::VARCHAR",
            [sql],
            |row| row.get(0),
        )
        .map_err(map_error)?;
    Ok(serde_json::from_str(&tree)?)
}

/// Walks the tree and refuses everything that is not known to read.
fn check(value: &Value) -> CoreResult<()> {
    match value {
        Value::Array(items) => items.iter().try_for_each(check),
        Value::Object(fields) => {
            if let Some(name) = fields.get("function_name").and_then(Value::as_str)
                && REFUSED_FUNCTIONS.contains(&name.to_ascii_lowercase().as_str())
            {
                return Err(refused(format!(
                    "{name}() is not allowed in read-only mode"
                )));
            }
            if let Some(kind) = fields.get("type").and_then(Value::as_str)
                && kind.ends_with("_NODE")
                && !READING_NODES.contains(&kind)
            {
                return Err(refused("statement is not read-only"));
            }
            fields.values().try_for_each(check)
        }
        _ => Ok(()),
    }
}

fn refused(message: impl Into<String>) -> CoreError {
    CoreError::ReadOnlyViolation(message.into())
}

/// Cuts a leading `EXPLAIN`, which DuckDB cannot serialize. The text guard refuses `ANALYZE`.
fn strip_explain(sql: &str) -> &str {
    let trimmed = sql.trim_start();
    match trimmed.split_at_checked("EXPLAIN".len()) {
        Some((word, rest))
            if word.eq_ignore_ascii_case("EXPLAIN") && rest.starts_with(char::is_whitespace) =>
        {
            rest
        }
        _ => sql,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn verdict(sql: &str) -> CoreResult<()> {
        let conn = Connection::open_in_memory().unwrap();
        ensure_reads(&conn, sql)
    }

    #[test]
    fn reads_pass() {
        for sql in [
            "SELECT 1",
            "SELECT 1; SELECT 2;",
            "FROM missing_table",
            "FROM 'data/*.parquet'",
            "SHOW TABLES",
            "DESCRIBE t",
            "SUMMARIZE t",
            "VALUES (1)",
            "EXPLAIN SELECT 1",
            "WITH RECURSIVE r AS (SELECT 1 AS i UNION ALL SELECT i + 1 FROM r WHERE i < 3) FROM r",
            "SELECT 1 UNION ALL SELECT 2 ORDER BY 1",
            "SELECT (SELECT max(i) FROM t) FROM t WHERE i IN (FROM u)",
            "SELECT 'C:\\'; -- '",
        ] {
            verdict(sql).unwrap_or_else(|err| panic!("`{sql}` was refused: {err}"));
        }
    }

    #[test]
    fn writes_are_refused() {
        for sql in [
            "COPY (SELECT 1) TO 'x.csv'",
            "SELECT 1; COPY (SELECT 1) TO 'x.csv'",
            "SELECT 1 AS a$$; DROP TABLE t; SELECT 2 AS b$$",
            "WITH x AS (INSERT INTO t VALUES (1) RETURNING i) SELECT * FROM x",
            "SELECT * FROM (WITH x AS (DELETE FROM t RETURNING i) FROM x)",
            "EXPLAIN COPY (SELECT 1) TO 'x.csv'",
            "EXPLAIN ANALYZE SELECT 1",
            "ATTACH 'x.duckdb'",
            "INSTALL httpfs",
            "SET threads = 1",
            "PRAGMA enable_profiling",
            "CREATE TEMP TABLE x (i INT)",
            // The text guard does not look inside quoted names.
            "FROM \"enable_logging\"('QueryLog', storage = 'file', storage_path = 'x')",
            "SELECT \"nextval\"('s')",
            "FROM query('FROM enable_logging()')",
        ] {
            let result = verdict(sql);
            assert!(result.is_err(), "`{sql}` passed");
        }
    }

    #[test]
    fn syntax_errors_keep_their_message() {
        let err = verdict("SELEC 1").unwrap_err();
        assert!(
            matches!(&err, CoreError::Query(text) if text.contains("SELEC")),
            "{err:?}"
        );
    }
}
