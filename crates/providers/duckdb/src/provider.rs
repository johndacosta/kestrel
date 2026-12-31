//! DuckDB backed [`SqlProvider`] implementation.
//!
//! DuckDB calls block, so each one runs on Tokio's blocking pool while the async side waits for the
//! result, a cancellation or a timeout. The catalog and every console tab have their own session,
//! each behind its own mutex.
//!
//! Read-only mode has three layers. The text guard refuses writes before the database is touched,
//! DuckDB's parser then confirms that nothing but reads is left (see `guard`), and the database
//! itself is open read-only with its settings locked. A read-only request on a writable connection
//! runs in its own session, inside a read-only transaction that is always rolled back.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, PoisonError, Weak};
use std::time::Duration;

use async_trait::async_trait;
use duckdb::{Connection, InterruptHandle, Row, params};
use kestrel_core::sql_guard::{self, Dialect};
use kestrel_core::{
    AuthMethod, CancellationToken, CellValue, ColumnMeta, ConnectionProfile, ConnectionProvider,
    CoreError, CoreResult, Editability, ForeignKey, ObjectColumn, ObjectDetails, ObjectIndex,
    ProviderFactory, QueryRequest, SecretStore, ServiceKind, SqlProvider, TableRef, TabularResult,
    parse_object_name,
};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::config::resolve_target;
use crate::decode::append_rows;
use crate::guard;
use crate::instance::{Key, Session, map_error};
use crate::metadata;

/// Hard upper bound for requested row limits.
pub const MAX_ROWS_LIMIT: usize = 100_000;

/// Deadline for catalog queries.
const META_TIMEOUT: Duration = Duration::from_secs(15);

/// Time an interrupted query gets to return before the caller stops waiting for it.
const CANCEL_GRACE: Duration = Duration::from_secs(5);

/// Pause between interrupts. DuckDB forgets one that arrives just before a query starts.
const INTERRUPT_INTERVAL: Duration = Duration::from_millis(20);

type Slot = Mutex<Option<Session>>;

/// State shared by the base provider and every per-tab session it opens.
struct Shared {
    id: Uuid,
    key: Key,
    read_only: bool,
    /// Cancelled by `disconnect()`, which also stops running queries.
    closed: CancellationToken,
    meta: Arc<Slot>,
    sessions: StdMutex<Vec<Weak<Slot>>>,
}

impl Shared {
    fn new_slot(&self) -> Arc<Slot> {
        let slot = Arc::new(Mutex::new(None));
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        sessions.retain(|session| session.strong_count() > 0);
        sessions.push(Arc::downgrade(&slot));
        slot
    }

    fn live_slots(&self) -> Vec<Arc<Slot>> {
        self.sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter_map(Weak::upgrade)
            .collect()
    }
}

/// Stops the DuckDB call running on another thread.
#[derive(Default)]
struct Stop {
    requested: AtomicBool,
    handle: StdMutex<Option<Arc<InterruptHandle>>>,
}

impl Stop {
    fn request(&self) {
        self.requested.store(true, Ordering::SeqCst);
        let handle = self.handle.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(handle) = handle.as_ref() {
            handle.interrupt();
        }
    }

    /// Sets the connection to interrupt, or clears it once the session serves other calls.
    fn watch(&self, conn: Option<&Connection>) {
        let mut handle = self.handle.lock().unwrap_or_else(PoisonError::into_inner);
        *handle = conn.map(Connection::interrupt_handle);
    }

    fn check(&self) -> CoreResult<()> {
        if self.requested.load(Ordering::SeqCst) {
            return Err(CoreError::Cancelled);
        }
        Ok(())
    }
}

/// Stops the call when the caller goes away without waiting for the result.
struct StopOnDrop(Arc<Stop>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.request();
    }
}

/// DuckDB connection provider.
pub struct DuckDbProvider {
    shared: Arc<Shared>,
    exec: Arc<Slot>,
}

impl DuckDbProvider {
    /// Opens the database eagerly so a wrong path or a locked file surfaces immediately.
    pub async fn open(path: &str, id: Uuid, read_only: bool) -> CoreResult<Self> {
        let path = path.to_string();
        let (key, session) = tokio::task::spawn_blocking(move || {
            let key = Key::new(resolve_target(&path)?, id);
            let session = Session::open(&key, read_only)?;
            CoreResult::Ok((key, session))
        })
        .await
        .map_err(join_error)??;

        let shared = Arc::new(Shared {
            id,
            key,
            read_only,
            closed: CancellationToken::new(),
            meta: Arc::new(Mutex::new(Some(session))),
            sessions: StdMutex::new(Vec::new()),
        });
        let exec = shared.new_slot();
        Ok(Self { shared, exec })
    }

    /// Runs `work` with the session of `slot` on the blocking pool.
    ///
    /// Without a slot the work gets a session of its own.
    async fn call<T: Send + 'static>(
        &self,
        slot: Option<&Arc<Slot>>,
        interrupted: impl Future<Output = CoreError>,
        work: impl FnOnce(&Connection, &Stop) -> CoreResult<T> + Send + 'static,
    ) -> CoreResult<T> {
        tokio::pin!(interrupted);
        let slot = slot.cloned().unwrap_or_default();
        let mut guard = tokio::select! {
            biased;
            err = &mut interrupted => return Err(err),
            guard = slot.lock_owned() => guard,
        };

        let stop = Arc::new(Stop::default());
        let stop_on_drop = StopOnDrop(Arc::clone(&stop));
        let shared = Arc::clone(&self.shared);
        let mut task = tokio::task::spawn_blocking(move || {
            stop.check()?;
            let session = match guard.take() {
                Some(session) => session,
                None => Session::open(&shared.key, shared.read_only)?,
            };
            stop.watch(Some(session.conn()));
            let result = work(session.conn(), &stop);
            stop.watch(None);
            // A panic skips this, so a session in an unknown state is closed instead of reused.
            *guard = Some(session);
            result
        });

        let err = tokio::select! {
            result = &mut task => return result.map_err(join_error)?,
            err = &mut interrupted => err,
        };
        let stopped = async {
            loop {
                stop_on_drop.0.request();
                if let Ok(done) = tokio::time::timeout(INTERRUPT_INTERVAL, &mut task).await {
                    break done.is_ok();
                }
            }
        };
        if tokio::time::timeout(CANCEL_GRACE, stopped).await.is_err() {
            tracing::warn!("a DuckDB query is still running after it was interrupted");
        }
        Err(err)
    }

    async fn catalog<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Connection) -> CoreResult<T> + Send + 'static,
    ) -> CoreResult<T> {
        let interrupted = self.interrupted(None, Some(META_TIMEOUT));
        self.call(Some(&self.shared.meta), interrupted, |conn, _| work(conn))
            .await
    }

    /// Resolves once a request has to stop, with the error to report.
    async fn interrupted(
        &self,
        cancel: Option<CancellationToken>,
        timeout: Option<Duration>,
    ) -> CoreError {
        let cancelled = async {
            match cancel {
                Some(token) => token.cancelled_owned().await,
                None => std::future::pending().await,
            }
        };
        let timed_out = async {
            match timeout {
                Some(limit) => tokio::time::sleep(limit).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = self.shared.closed.cancelled() => {
                CoreError::Connection("the connection is closed".to_string())
            }
            () = cancelled => CoreError::Cancelled,
            () = timed_out => CoreError::Timeout,
        }
    }
}

#[async_trait]
impl ConnectionProvider for DuckDbProvider {
    fn id(&self) -> Uuid {
        self.shared.id
    }

    fn kind(&self) -> ServiceKind {
        ServiceKind::DuckDb
    }

    fn read_only(&self) -> bool {
        self.shared.read_only
    }

    async fn test_connection(&self) -> CoreResult<()> {
        self.catalog(|conn| conn.execute_batch("SELECT 1").map_err(map_error))
            .await
    }

    async fn disconnect(&self) -> CoreResult<()> {
        self.shared.closed.cancel();
        let mut sessions = Vec::new();
        for slot in self.shared.live_slots() {
            // A running query notices the cancelled token and releases the slot shortly.
            sessions.push(slot.lock().await.take());
        }
        sessions.push(self.shared.meta.lock().await.take());
        // Closing the last session writes the log back to the file.
        tokio::task::spawn_blocking(move || drop(sessions))
            .await
            .map_err(join_error)
    }

    fn as_sql(self: Arc<Self>) -> Option<Arc<dyn SqlProvider>> {
        Some(self)
    }
}

#[async_trait]
impl SqlProvider for DuckDbProvider {
    async fn list_databases(&self) -> CoreResult<Vec<String>> {
        self.catalog(|conn| query(conn, metadata::LIST_DATABASES, [], |row| row.get(0)))
            .await
    }

    fn open_session(self: Arc<Self>) -> Option<Arc<dyn SqlProvider>> {
        Some(Arc::new(Self {
            shared: Arc::clone(&self.shared),
            exec: self.shared.new_slot(),
        }))
    }

    async fn list_tables(&self, schema: Option<&str>) -> CoreResult<Vec<TableRef>> {
        let schema = schema.map(str::to_string);
        self.catalog(move |conn| query(conn, metadata::LIST_TABLES, params![schema], table_ref))
            .await
    }

    async fn describe_table(&self, table: &TableRef) -> CoreResult<Vec<ColumnMeta>> {
        let (schema, name) = (table.schema.clone(), table.name.clone());
        self.catalog(move |conn| {
            query(conn, metadata::COLUMNS, params![schema, name], |row| {
                Ok(ColumnMeta {
                    name: row.get(0)?,
                    type_name: Some(row.get(1)?),
                    nullable: Some(row.get(2)?),
                })
            })
        })
        .await
    }

    async fn describe_object(&self, name: &str) -> CoreResult<ObjectDetails> {
        let mut parts = parse_object_name(name, Dialect::DuckDb).unwrap_or_default();
        let (Some(table), schema, None) = (parts.pop(), parts.pop(), parts.pop()) else {
            return Err(CoreError::Query(format!("Invalid object name: {name}")));
        };
        self.catalog(move |conn| object_details(conn, schema, &table))
            .await?
            .ok_or_else(|| CoreError::Query(format!("Object not found: {name}")))
    }

    async fn execute(&self, request: QueryRequest) -> CoreResult<TabularResult> {
        let read_only =
            sql_guard::enforce_dialect(&request, self.shared.read_only, Dialect::DuckDb)?;
        if !request.params.is_empty() {
            return Err(CoreError::Unsupported(
                "parameters are not supported by the DuckDB provider",
            ));
        }
        let max_rows = request
            .max_rows
            .map_or(MAX_ROWS_LIMIT, |limit| limit.min(MAX_ROWS_LIMIT));

        // A one-off read-only request must not touch the session's open transaction.
        let one_off = read_only && !self.shared.read_only;
        let slot = (!one_off).then_some(&self.exec);
        let interrupted = self.interrupted(request.cancel, request.timeout);
        self.call(slot, interrupted, move |conn, stop| {
            if read_only {
                guard::ensure_reads(conn, &request.sql)?;
            }
            if !one_off {
                return run(conn, &request.sql, max_rows, stop);
            }
            conn.execute_batch("BEGIN TRANSACTION READ ONLY")
                .map_err(map_error)?;
            let result = run(conn, &request.sql, max_rows, stop);
            // The session ends here, which rolls back too.
            if let Err(err) = conn.execute_batch("ROLLBACK") {
                tracing::debug!("could not roll back a read-only DuckDB transaction: {err}");
            }
            result
        })
        .await
    }
}

/// Runs `sql` and collects up to `max_rows` rows of its last statement.
fn run(conn: &Connection, sql: &str, max_rows: usize, stop: &Stop) -> CoreResult<TabularResult> {
    stop.check()?;
    if guard::is_blank(conn, sql)? {
        return Ok(TabularResult::empty());
    }
    let mut statement = conn.prepare(sql).map_err(map_error)?;
    if statement.parameter_count() > 0 {
        return Err(CoreError::Unsupported(
            "parameters are not supported by the DuckDB provider",
        ));
    }
    stop.check()?;

    // Streaming keeps a query on a huge file from being read past the row limit.
    let stream = statement.stream_arrow([]).map_err(map_error)?;
    let schema = stream.get_schema();
    let mut batches = Vec::new();
    let mut room = max_rows;
    let mut truncated = false;
    for batch in stream {
        let batch = batch.map_err(map_error)?;
        stop.check()?;
        if batch.num_rows() > room {
            batches.push(batch.slice(0, room));
            truncated = true;
            break;
        }
        room -= batch.num_rows();
        batches.push(batch);
    }
    let types: Vec<_> = (0..schema.fields().len())
        .map(|index| statement.column_logical_type(index).id())
        .collect();
    let mut rows = Vec::with_capacity(max_rows - room);
    for batch in &batches {
        append_rows(batch, &types, &mut rows);
    }

    let columns: Vec<ColumnMeta> = schema
        .fields()
        .iter()
        .zip(&types)
        .map(|(field, kind)| ColumnMeta {
            name: field.name().clone(),
            type_name: Some(format!("{kind:?}").to_uppercase()),
            nullable: None,
        })
        .collect();
    // DuckDB reports writes as a result set: a `Count`, or an empty `Success` for DDL.
    let status = match columns.as_slice() {
        [column] if matches!(column.name.as_str(), "Count" | "Success") => {
            let returning = sql.to_ascii_uppercase().contains("RETURNING");
            !returning && guard::ensure_reads(conn, sql).is_err()
        }
        _ => false,
    };
    if status {
        let affected = match rows.first().map(Vec::as_slice) {
            Some([CellValue::Int(count)]) => u64::try_from(*count).ok(),
            _ => None,
        };
        return Ok(TabularResult {
            rows_affected: Some(affected.unwrap_or(0)),
            ..TabularResult::empty()
        });
    }
    Ok(TabularResult {
        truncated,
        editability: Editability::Unavailable("DuckDB results cannot be edited yet".to_string()),
        ..TabularResult::new(columns, rows)
    })
}

fn query<T>(
    conn: &Connection,
    sql: &str,
    params: impl duckdb::Params,
    map: impl FnMut(&Row<'_>) -> duckdb::Result<T>,
) -> CoreResult<Vec<T>> {
    let mut statement = conn.prepare(sql).map_err(map_error)?;
    statement
        .query_map(params, map)
        .and_then(Iterator::collect)
        .map_err(map_error)
}

fn table_ref(row: &Row<'_>) -> duckdb::Result<TableRef> {
    Ok(TableRef {
        schema: Some(row.get(0)?),
        name: row.get(1)?,
        kind: row.get(2)?,
        row_estimate: row.get(3)?,
    })
}

/// Reads the details of one table or view; `None` when it does not exist.
fn object_details(
    conn: &Connection,
    schema: Option<String>,
    name: &str,
) -> CoreResult<Option<ObjectDetails>> {
    let found = query(
        conn,
        metadata::FIND_OBJECT,
        params![schema, name],
        table_ref,
    )?;
    let Some(object) = found.into_iter().next() else {
        return Ok(None);
    };
    let schema = object.schema.unwrap_or_default();
    let name = object.name;

    let mut details = ObjectDetails {
        columns: query(conn, metadata::COLUMNS, params![schema, name], |row| {
            let default: Option<String> = row.get(3)?;
            Ok(ObjectColumn {
                name: row.get(0)?,
                sql_type: row.get(1)?,
                nullable: row.get(2)?,
                identity: false,
                default,
                is_pk: false,
            })
        })?,
        kind: object.kind,
        row_estimate: object.row_estimate,
        indexes: Vec::new(),
        foreign_keys: Vec::new(),
        referenced_by: Vec::new(),
        triggers: Vec::new(),
        schema,
        name,
    };

    type Constraint = (String, String, String, String, String, String);
    let constraints: Vec<Constraint> = query(
        conn,
        metadata::CONSTRAINTS,
        params![details.schema, details.name],
        |row| row.try_into(),
    )?;
    for (table, kind, name, columns, ref_table, ref_columns) in constraints {
        let columns: Vec<String> = serde_json::from_str(&columns)?;
        if kind == "FOREIGN KEY" {
            let key = ForeignKey {
                name,
                // DuckDB only allows foreign keys within one schema.
                schema: details.schema.clone(),
                table,
                columns,
                ref_schema: details.schema.clone(),
                ref_table,
                ref_columns: serde_json::from_str(&ref_columns)?,
            };
            if key.ref_table == details.name {
                details.referenced_by.push(key.clone());
            }
            if key.table == details.name {
                details.foreign_keys.push(key);
            }
        } else if table == details.name {
            let primary = kind == "PRIMARY KEY";
            for column in &mut details.columns {
                column.is_pk |= primary && columns.contains(&column.name);
            }
            details.indexes.push(ObjectIndex {
                name,
                unique: true,
                primary,
                columns,
                included: Vec::new(),
            });
        }
    }

    let indexes = query(
        conn,
        metadata::INDEXES,
        params![details.schema, details.name],
        |row| {
            let expressions: Option<String> = row.get(2)?;
            Ok(ObjectIndex {
                name: row.get(0)?,
                unique: row.get(1)?,
                primary: false,
                // Expressions may contain commas, so the list is shown as DuckDB prints it.
                columns: expressions
                    .iter()
                    .map(|list| list.trim_matches(['[', ']']).to_string())
                    .collect(),
                included: Vec::new(),
            })
        },
    )?;
    details.indexes.extend(indexes);
    Ok(Some(details))
}

fn join_error(err: tokio::task::JoinError) -> CoreError {
    CoreError::Internal(format!("a DuckDB call failed: {err}"))
}

/// Creates [`DuckDbProvider`]s from profiles whose host field holds a path.
#[derive(Debug, Default, Clone, Copy)]
pub struct DuckDbProviderFactory;

#[async_trait]
impl ProviderFactory for DuckDbProviderFactory {
    fn kind(&self) -> ServiceKind {
        ServiceKind::DuckDb
    }

    fn supports(&self, profile: &ConnectionProfile) -> bool {
        profile.kind == ServiceKind::DuckDb
            && matches!(profile.auth, AuthMethod::Credentials { .. })
    }

    async fn connect(
        &self,
        profile: &ConnectionProfile,
        _secrets: Arc<dyn SecretStore>,
    ) -> CoreResult<Arc<dyn ConnectionProvider>> {
        let provider = DuckDbProvider::open(&profile.host, profile.id, profile.read_only).await?;
        Ok(Arc::new(provider))
    }
}
