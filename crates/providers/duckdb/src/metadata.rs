//! Catalog queries. They only cover the opened database, not ones attached in a console.

pub(crate) const LIST_DATABASES: &str = "SELECT current_database()";

/// Tables and views, optionally of one schema.
pub(crate) const LIST_TABLES: &str = "\
    SELECT schema_name, table_name, 'table' AS kind, estimated_size \
    FROM duckdb_tables() \
    WHERE database_name = current_database() AND NOT internal \
      AND schema_name = coalesce(?1, schema_name) \
    UNION ALL \
    SELECT schema_name, view_name, 'view', NULL \
    FROM duckdb_views() \
    WHERE database_name = current_database() AND NOT internal \
      AND schema_name = coalesce(?1, schema_name) \
    ORDER BY ALL";

/// The stored spelling, kind and size of one table or view. Names match in any case.
pub(crate) const FIND_OBJECT: &str = "\
    SELECT schema_name, table_name, 'table' AS kind, estimated_size \
    FROM duckdb_tables() \
    WHERE database_name = current_database() \
      AND lower(schema_name) = lower(coalesce(?1, current_schema())) \
      AND lower(table_name) = lower(?2) \
    UNION ALL \
    SELECT schema_name, view_name, 'view', NULL \
    FROM duckdb_views() \
    WHERE database_name = current_database() \
      AND lower(schema_name) = lower(coalesce(?1, current_schema())) \
      AND lower(view_name) = lower(?2)";

pub(crate) const COLUMNS: &str = "\
    SELECT column_name, data_type, is_nullable, column_default \
    FROM duckdb_columns() \
    WHERE database_name = current_database() \
      AND lower(schema_name) = lower(coalesce(?1, current_schema())) \
      AND lower(table_name) = lower(?2) \
    ORDER BY column_index";

/// Keys declared on a table or pointing at it. Column lists are JSON arrays.
pub(crate) const CONSTRAINTS: &str = "\
    SELECT table_name, constraint_type, coalesce(constraint_name, ''), \
           to_json(constraint_column_names)::VARCHAR, coalesce(referenced_table, ''), \
           coalesce(to_json(referenced_column_names)::VARCHAR, '[]') \
    FROM duckdb_constraints() \
    WHERE database_name = current_database() AND schema_name = ?1 \
      AND constraint_type IN ('PRIMARY KEY', 'UNIQUE', 'FOREIGN KEY') \
      AND (table_name = ?2 OR referenced_table = ?2) \
    ORDER BY table_name, constraint_index";

/// Indexes made with `CREATE INDEX`. Their columns can be expressions.
pub(crate) const INDEXES: &str = "\
    SELECT index_name, is_unique, expressions \
    FROM duckdb_indexes() \
    WHERE database_name = current_database() AND schema_name = ?1 AND table_name = ?2 \
    ORDER BY index_name";
