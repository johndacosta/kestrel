//! Runs the provider against real DuckDB files. DuckDB is compiled in, so no server is needed.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use kestrel_core::{
    CancellationToken, CellValue, ConnectionProvider as _, CoreError, CoreResult, QueryRequest,
    SqlProvider, TabularResult,
};
use tempfile::TempDir;
use uuid::Uuid;

use crate::DuckDbProvider;

/// Takes minutes unless it is stopped.
const SLOW: &str =
    "SELECT count(*) FROM range(1000000000) a, range(1000000000) b WHERE a.range % 7 = b.range % 5";

async fn open(path: &Path, read_only: bool) -> Arc<DuckDbProvider> {
    let path = path.to_str().unwrap();
    Arc::new(
        DuckDbProvider::open(path, Uuid::new_v4(), read_only)
            .await
            .unwrap_or_else(|err| panic!("open {path}: {err}")),
    )
}

async fn run(sql_provider: &dyn SqlProvider, sql: &str) -> CoreResult<TabularResult> {
    sql_provider.execute(QueryRequest::new(sql)).await
}

async fn rows(provider: &dyn SqlProvider, sql: &str) -> Vec<Vec<CellValue>> {
    run(provider, sql)
        .await
        .unwrap_or_else(|err| panic!("`{sql}`: {err}"))
        .rows
}

/// A database with two related tables and a view.
async fn sample(dir: &TempDir) -> PathBuf {
    let path = dir.path().join("shop.duckdb");
    // The provider only opens files that exist.
    drop(duckdb::Connection::open(&path).unwrap());
    let provider = open(&path, false).await;
    for sql in [
        "CREATE TABLE customers (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL DEFAULT 'x')",
        "CREATE SCHEMA sales",
        "CREATE TABLE orders (id INTEGER, customer INTEGER REFERENCES customers (id))",
        "CREATE UNIQUE INDEX orders_id ON orders (id)",
        "CREATE TABLE sales.big AS SELECT range AS i FROM range(300000)",
        "CREATE VIEW names AS SELECT name FROM customers",
        "INSERT INTO customers VALUES (1, 'Ada'), (2, 'Linus')",
    ] {
        run(&*provider, sql)
            .await
            .unwrap_or_else(|err| panic!("`{sql}`: {err}"));
    }
    provider.disconnect().await.unwrap();
    path
}

#[tokio::test]
async fn catalog_describes_tables_views_and_keys() {
    let dir = TempDir::new().unwrap();
    let provider = open(&sample(&dir).await, true).await;
    provider.test_connection().await.unwrap();
    assert_eq!(provider.list_databases().await.unwrap(), ["shop"]);

    let tables = provider.list_tables(None).await.unwrap();
    let names: Vec<_> = tables
        .iter()
        .map(|t| {
            (
                t.schema.as_deref().unwrap(),
                t.name.as_str(),
                t.kind.as_str(),
            )
        })
        .collect();
    assert_eq!(
        names,
        [
            ("main", "customers", "table"),
            ("main", "names", "view"),
            ("main", "orders", "table"),
            ("sales", "big", "table"),
        ]
    );
    assert_eq!(tables[3].row_estimate, Some(300_000));
    assert_eq!(provider.list_tables(Some("sales")).await.unwrap().len(), 1);

    let columns = provider.describe_table(&tables[0]).await.unwrap();
    assert_eq!(columns[1].type_name.as_deref(), Some("VARCHAR"));
    assert_eq!(columns[1].nullable, Some(false));

    let customers = provider.describe_object("main.CUSTOMERS").await.unwrap();
    assert_eq!(customers.name, "customers");
    assert!(customers.columns[0].is_pk && !customers.columns[1].is_pk);
    assert_eq!(customers.columns[1].default.as_deref(), Some("'x'"));
    assert_eq!(customers.referenced_by.len(), 1);
    assert_eq!(customers.referenced_by[0].table, "orders");

    let orders = provider.describe_object("orders").await.unwrap();
    assert_eq!(orders.foreign_keys[0].ref_table, "customers");
    assert_eq!(orders.foreign_keys[0].columns, ["customer"]);
    assert_eq!(orders.foreign_keys[0].ref_columns, ["id"]);
    assert!(
        orders
            .indexes
            .iter()
            .any(|i| i.name == "orders_id" && i.unique)
    );
    assert!(provider.describe_object("missing").await.is_err());
}

#[tokio::test]
async fn values_keep_their_precision() {
    let dir = TempDir::new().unwrap();
    let provider = open(&sample(&dir).await, true).await;
    let text = |value: &str| CellValue::text(value);
    for (sql, expected) in [
        ("NULL", CellValue::Null),
        ("true", CellValue::Bool(true)),
        ("(-128)::TINYINT", CellValue::Int(-128)),
        ("9223372036854775807", CellValue::Int(i64::MAX)),
        (
            "18446744073709551615::UBIGINT",
            text("18446744073709551615"),
        ),
        ("42::UBIGINT", CellValue::Int(42)),
        (
            "(-170141183460469231731687303715884105727)::HUGEINT",
            text("-170141183460469231731687303715884105727"),
        ),
        (
            "1234567890123456.78::DECIMAL(18,2)",
            text("1234567890123456.78"),
        ),
        ("0.5::FLOAT", CellValue::Float(0.5)),
        ("'şđ'", text("şđ")),
        ("'\\xAA\\x00'::BLOB", CellValue::Bytes(Arc::from([0xAA, 0]))),
        ("DATE '2024-02-29'", text("2024-02-29")),
        ("TIME '12:34:56.789'", text("12:34:56.789")),
        (
            "TIMESTAMP '2024-02-29 01:02:03.5'",
            text("2024-02-29 01:02:03.500"),
        ),
        (
            "TIMESTAMP_NS '2024-02-29 01:02:03.123456789'",
            text("2024-02-29 01:02:03.123456789"),
        ),
        (
            "TIMESTAMPTZ '2024-02-29 01:02:03+00'",
            text("2024-02-29 01:02:03+00:00"),
        ),
        (
            "'4ac7a9e9-607c-4c8a-84f3-843f0191e3fd'::UUID",
            text("4ac7a9e9-607c-4c8a-84f3-843f0191e3fd"),
        ),
        ("DATE 'infinity'", text("infinity")),
        ("TIMESTAMP '-infinity'", text("-infinity")),
        ("TIME '24:00:00'", text("24:00:00")),
        ("'10101'::BIT", text("10101")),
        (
            "TIMETZ '12:00:00+02'",
            CellValue::other("<cast to VARCHAR to show>"),
        ),
        ("'b'::ENUM ('a', 'b')", text("b")),
        ("'{\"a\": 1}'::JSON", text("{\"a\": 1}")),
        ("[1, NULL, 3]", CellValue::other("[1, NULL, 3]")),
        ("{'a': 1, 'b': 'x'}", CellValue::other("{a: 1, b: x}")),
    ] {
        let rows = rows(&*provider, &format!("SELECT {sql}")).await;
        assert_eq!(rows, [[expected]], "{sql}");
    }

    let result = run(&*provider, "SELECT 1::HUGEINT AS h, 1.5 AS d")
        .await
        .unwrap();
    let types: Vec<_> = result
        .columns
        .iter()
        .map(|c| c.type_name.as_deref().unwrap())
        .collect();
    assert_eq!(types, ["HUGEINT", "DECIMAL"]);
}

/// No type may panic or be dropped, whatever its display form is.
#[tokio::test]
async fn every_type_can_be_shown() {
    let provider = open(Path::new(":memory:"), false).await;
    let columns = run(&*provider, "DESCRIBE FROM test_all_types()")
        .await
        .unwrap();
    assert!(columns.rows.len() > 40);
    let mut unreadable = Vec::new();
    for row in &columns.rows {
        let sql = format!("SELECT \"{}\" FROM test_all_types()", row[0]);
        match run(&*provider, &sql).await {
            Ok(result)
                if result
                    .rows
                    .iter()
                    .flatten()
                    .any(|cell| cell.to_string().contains("<decode error")) =>
            {
                unreadable.push(format!("{} ({}): decode error", row[0], row[1]));
            }
            Ok(_) => {}
            Err(err) => unreadable.push(format!("{} ({}): {err}", row[0], row[1])),
        }
    }
    assert!(unreadable.is_empty(), "{unreadable:#?}");
}

#[tokio::test]
async fn row_limit_stops_the_query_early() {
    let provider = open(Path::new(":memory:"), true).await;
    let started = Instant::now();
    let request = QueryRequest::new("SELECT range FROM range(100000000000)").with_max_rows(5000);
    let result = provider.execute(request).await.unwrap();
    assert_eq!(result.rows.len(), 5000);
    assert!(result.truncated);
    assert_eq!(result.rows[4999], [CellValue::Int(4999)]);
    assert!(started.elapsed() < Duration::from_secs(20));

    let request = QueryRequest::new("FROM range(10)").with_max_rows(10);
    assert!(!provider.execute(request).await.unwrap().truncated);
}

#[tokio::test]
async fn writes_report_affected_rows() {
    let dir = TempDir::new().unwrap();
    let provider = open(&sample(&dir).await, false).await;
    let affected = async |sql: &str| {
        let result = run(&*provider, sql)
            .await
            .unwrap_or_else(|err| panic!("`{sql}`: {err}"));
        assert!(
            result.columns.is_empty(),
            "`{sql}` returned {:?}",
            result.columns
        );
        result.rows_affected
    };
    assert_eq!(
        affected("INSERT INTO customers VALUES (3, 'c'), (4, 'd')").await,
        Some(2)
    );
    assert_eq!(
        affected("UPDATE customers SET name = 'z' WHERE id = 3").await,
        Some(1)
    );
    assert_eq!(
        affected("DELETE FROM customers WHERE id > 2").await,
        Some(2)
    );
    assert_eq!(affected("CREATE TABLE t (i INT)").await, Some(0));

    let returned = rows(&*provider, "INSERT INTO t VALUES (7) RETURNING i").await;
    assert_eq!(returned, [[CellValue::Int(7)]]);
    // A query may use the same column name.
    let counted = run(&*provider, "SELECT count(*) AS \"Count\" FROM customers")
        .await
        .unwrap();
    assert_eq!(counted.rows, [[CellValue::Int(2)]]);
    assert_eq!(
        run(&*provider, " -- nothing\n").await.unwrap(),
        TabularResult::empty()
    );
}

#[tokio::test]
async fn read_only_requests_cannot_write_anywhere() {
    let dir = TempDir::new().unwrap();
    let path = sample(&dir).await;
    let leak = dir.path().join("leak");
    let leak = leak.to_str().unwrap();
    let attempts = [
        "INSERT INTO customers VALUES (9, 'x')".to_string(),
        "WITH x AS (INSERT INTO customers VALUES (9, 'x') RETURNING id) FROM x".to_string(),
        format!("COPY customers TO '{leak}.csv'"),
        format!("SELECT 1; COPY customers TO '{leak}.csv'; SELECT 2"),
        format!("SELECT 1 AS a$$; COPY customers TO '{leak}.csv'; SELECT 2 AS b$$"),
        format!("EXPLAIN ANALYZE COPY customers TO '{leak}.csv'"),
        format!("ATTACH '{leak}.duckdb'"),
        format!("EXPORT DATABASE '{leak}'"),
        format!("FROM \"enable_logging\"('QueryLog', storage = 'file', storage_path = '{leak}')"),
        format!("FROM query('FROM enable_logging(''QueryLog'', storage_path = ''{leak}'')')"),
        "SET threads = 1".to_string(),
        "INSTALL httpfs".to_string(),
        "LOAD httpfs".to_string(),
    ];
    for connection_read_only in [true, false] {
        let provider = open(&path, connection_read_only).await;
        for sql in &attempts {
            let request = QueryRequest::new(sql.as_str()).with_read_only(true);
            let result = provider.execute(request).await;
            assert!(result.is_err(), "`{sql}` returned {result:?}");
        }
        let count = rows(&*provider, "SELECT count(*) FROM customers").await;
        assert_eq!(count, [[CellValue::Int(2)]]);
        provider.disconnect().await.unwrap();
    }
    let files: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(files, ["shop.duckdb"]);
}

#[tokio::test]
async fn files_can_be_queried_without_a_database() {
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("data.parquet");
    let file = file.to_str().unwrap();
    let writer = open(Path::new(":memory:"), false).await;
    run(
        &*writer,
        &format!("COPY (SELECT range AS i FROM range(1000)) TO '{file}'"),
    )
    .await
    .unwrap();
    std::fs::write(dir.path().join("in.csv"), "a,b\n1,x\n2,y\n").unwrap();

    let reader = open(Path::new(":memory:"), true).await;
    let sum = rows(&*reader, &format!("SELECT sum(i)::BIGINT FROM '{file}'")).await;
    assert_eq!(sum, [[CellValue::Int(499_500)]]);
    let csv = dir.path().join("in.csv");
    let csv = rows(&*reader, &format!("FROM '{}'", csv.display())).await;
    assert_eq!(csv[1], [CellValue::Int(2), CellValue::text("y")]);
}

#[tokio::test]
async fn sessions_keep_transactions_apart() {
    let dir = TempDir::new().unwrap();
    let provider = open(&sample(&dir).await, false).await;
    let tab = Arc::clone(&provider).open_session().unwrap();
    run(&*tab, "BEGIN").await.unwrap();
    run(&*tab, "DELETE FROM orders").await.unwrap();
    run(&*tab, "INSERT INTO orders VALUES (1, 1)")
        .await
        .unwrap();
    run(&*tab, "CREATE TEMP TABLE mine (i INT)").await.unwrap();

    // Neither another tab nor a one-off read-only request may end the transaction.
    let count = "SELECT count(*) FROM orders";
    assert_eq!(rows(&*provider, count).await, [[CellValue::Int(0)]]);
    let read_only = QueryRequest::new(count).with_read_only(true);
    assert_eq!(
        tab.execute(read_only).await.unwrap().rows,
        [[CellValue::Int(0)]]
    );
    assert!(run(&*provider, "FROM mine").await.is_err());
    assert_eq!(rows(&*tab, count).await, [[CellValue::Int(1)]]);
    run(&*tab, "ROLLBACK").await.unwrap();
    assert_eq!(rows(&*tab, count).await, [[CellValue::Int(0)]]);
}

#[tokio::test(flavor = "multi_thread")]
async fn slow_queries_can_be_stopped() {
    let provider = open(Path::new(":memory:"), false).await;
    let started = Instant::now();

    let request = QueryRequest::new(SLOW).with_timeout(Duration::from_millis(200));
    assert!(matches!(
        provider.execute(request).await,
        Err(CoreError::Timeout)
    ));

    let token = CancellationToken::new();
    let request = QueryRequest::new(SLOW).with_cancel(token.clone());
    let cancel = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        token.cancel();
    };
    let (result, ()) = tokio::join!(provider.execute(request), cancel);
    assert!(matches!(result, Err(CoreError::Cancelled)), "{result:?}");

    // Dropping the future stops the query too, so the session is free again.
    let abandoned = provider.execute(QueryRequest::new(SLOW));
    assert!(
        tokio::time::timeout(Duration::from_millis(200), abandoned)
            .await
            .is_err()
    );
    assert_eq!(rows(&*provider, "SELECT 1").await, [[CellValue::Int(1)]]);

    let running = Arc::clone(&provider);
    let running = tokio::spawn(async move { running.execute(QueryRequest::new(SLOW)).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    provider.disconnect().await.unwrap();
    assert!(matches!(
        running.await.unwrap(),
        Err(CoreError::Connection(_))
    ));
    assert!(run(&*provider, "SELECT 1").await.is_err());
    assert!(
        started.elapsed() < Duration::from_secs(30),
        "{:?}",
        started.elapsed()
    );
}

/// Two instances of one file in one process would corrupt it.
#[tokio::test]
async fn one_file_is_opened_once() {
    let dir = TempDir::new().unwrap();
    let path = sample(&dir).await;
    let first = open(&path, false).await;
    let second = open(&path, false).await;
    run(&*first, "INSERT INTO customers VALUES (3, 'shared')")
        .await
        .unwrap();
    let count = rows(&*second, "SELECT count(*) FROM customers").await;
    assert_eq!(count, [[CellValue::Int(3)]]);

    let open_other_mode = || DuckDbProvider::open(path.to_str().unwrap(), Uuid::new_v4(), true);
    let err = open_other_mode().await.err().expect("different mode");
    assert!(err.to_string().contains("already open in Kestrel"), "{err}");

    first.disconnect().await.unwrap();
    assert!(
        open_other_mode().await.is_err(),
        "the second connection still uses the file"
    );
    second.disconnect().await.unwrap();
    let reader = open_other_mode().await.expect("the file is free again");
    let count = rows(&reader, "SELECT count(*) FROM customers").await;
    assert_eq!(count, [[CellValue::Int(3)]]);
}

#[tokio::test]
async fn other_files_are_not_opened() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("data.parquet");
    std::fs::write(&path, b"PAR1 and some more bytes").unwrap();
    let opened = DuckDbProvider::open(path.to_str().unwrap(), Uuid::new_v4(), false).await;
    let err = opened.err().expect("not a database").to_string();
    assert!(err.contains("connect to :memory:"), "{err}");
}

/// Unix locks do not apply within one process, so only Windows can test this without a second one.
#[cfg(windows)]
#[tokio::test]
async fn a_file_in_use_gets_a_clear_message() {
    let dir = TempDir::new().unwrap();
    let path = sample(&dir).await;
    let _other = duckdb::Connection::open(&path).unwrap();
    let opened = DuckDbProvider::open(path.to_str().unwrap(), Uuid::new_v4(), false).await;
    let err = opened.err().expect("the file is in use").to_string();
    assert!(err.contains("another program"), "{err}");
}

/// Stopping at the row limit must not leave a statement half done.
#[tokio::test]
async fn row_limit_does_not_cut_writes_short() {
    let provider = open(Path::new(":memory:"), false).await;
    run(&*provider, "CREATE TABLE t (i BIGINT)").await.unwrap();
    let insert = "INSERT INTO t SELECT range FROM range(500000) RETURNING i";
    let result = provider
        .execute(QueryRequest::new(insert).with_max_rows(10))
        .await
        .unwrap();
    assert_eq!((result.rows.len(), result.truncated), (10, true));
    let count = rows(&*provider, "SELECT count(*) FROM t").await;
    assert_eq!(count, [[CellValue::Int(500_000)]]);
}
