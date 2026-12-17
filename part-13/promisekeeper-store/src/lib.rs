//! Part 13: a Postgres-backed promise store.
//!
//! The engine from Parts 7 and 8 still keeps live promises in memory. This
//! crate gives each promise a row, so a restart can find out what was in
//! flight. Every query is a `sqlx` macro: `cargo build` checks the SQL against
//! the schema (a live database, or the committed `.sqlx/` cache).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use promisekeeper::{
    run_with_retry_async, Promise, PromiseError, RetryPolicy, Rng, StoredState, WallClock,
};
use sqlx::postgres::{PgPool, PgPoolOptions};
use uuid::Uuid;

/// What went wrong talking to the store.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("migration failed: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
    #[error("could not reach the database: {0}")]
    Unavailable(String),
    /// A row exists that `StoredState` cannot represent. The CHECK constraints
    /// should make this impossible; it is reported, not hidden, if it happens.
    #[error("row {id} is corrupt: {reason}")]
    CorruptRow { id: Uuid, reason: String },
    #[error("promise {0} is not open (missing, or already in a final state)")]
    NotOpen(Uuid),
}

/// One promise as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub id: Uuid,
    pub agent: String,
    pub task: String,
    pub deadline_ms: Option<u64>,
    pub submitted_at: u64,
    pub state: StoredState,
}

/// What startup recovery did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Rows that were `running` when the process died. Their agent call died
    /// with the process, so they are now `failed`.
    pub interrupted: Vec<Uuid>,
    /// Rows that never started. Still `pending`; the caller can resubmit them.
    pub pending: Vec<Record>,
}

/// The error text recovery writes into an interrupted promise.
pub const INTERRUPTED: &str = "interrupted: process restarted while running";

/// The promise store. Cheap to clone: it shares one connection pool.
#[derive(Clone)]
pub struct Store {
    pool: PgPool,
}

/// The columns a `StoredState` owns, flattened for SQL.
struct Columns {
    state: &'static str,
    started_at: Option<i64>,
    finished_at: Option<i64>,
    result: Option<String>,
    error: Option<String>,
    timed_out_after_ms: Option<i64>,
}

impl Columns {
    fn of(state: &StoredState) -> Columns {
        let mut c = Columns {
            state: "pending",
            started_at: None,
            finished_at: None,
            result: None,
            error: None,
            timed_out_after_ms: None,
        };
        match state {
            StoredState::Pending => {}
            StoredState::Running { started_at } => {
                c.state = "running";
                c.started_at = Some(to_i64(*started_at));
            }
            StoredState::Resolved {
                result,
                finished_at,
            } => {
                c.state = "resolved";
                c.result = Some(result.clone());
                c.finished_at = Some(to_i64(*finished_at));
            }
            StoredState::Failed { error, finished_at } => {
                c.state = "failed";
                c.error = Some(error.clone());
                c.finished_at = Some(to_i64(*finished_at));
            }
            StoredState::TimedOut { deadline_ms } => {
                c.state = "timed_out";
                c.timed_out_after_ms = Some(to_i64(*deadline_ms));
            }
            StoredState::Cancelled { finished_at } => {
                c.state = "cancelled";
                c.finished_at = Some(to_i64(*finished_at));
            }
        }
        c
    }
}

/// A row as Postgres returns it, before it becomes a `Record`.
struct RawRow {
    id: Uuid,
    agent: String,
    task: String,
    deadline_ms: Option<i64>,
    submitted_at: i64,
    state: String,
    started_at: Option<i64>,
    finished_at: Option<i64>,
    result: Option<String>,
    error: Option<String>,
    timed_out_after_ms: Option<i64>,
}

impl RawRow {
    fn into_record(self) -> Result<Record, StoreError> {
        let id = self.id;
        let corrupt = |reason: &str| StoreError::CorruptRow {
            id,
            reason: reason.to_string(),
        };
        let state = match self.state.as_str() {
            "pending" => StoredState::Pending,
            "running" => StoredState::Running {
                started_at: from_i64(
                    self.started_at
                        .ok_or_else(|| corrupt("running without started_at"))?,
                ),
            },
            "resolved" => StoredState::Resolved {
                result: self
                    .result
                    .ok_or_else(|| corrupt("resolved without result"))?,
                finished_at: from_i64(
                    self.finished_at
                        .ok_or_else(|| corrupt("resolved without finished_at"))?,
                ),
            },
            "failed" => StoredState::Failed {
                error: self.error.ok_or_else(|| corrupt("failed without error"))?,
                finished_at: from_i64(
                    self.finished_at
                        .ok_or_else(|| corrupt("failed without finished_at"))?,
                ),
            },
            "timed_out" => StoredState::TimedOut {
                deadline_ms: from_i64(
                    self.timed_out_after_ms
                        .ok_or_else(|| corrupt("timed_out without timed_out_after_ms"))?,
                ),
            },
            "cancelled" => StoredState::Cancelled {
                finished_at: from_i64(
                    self.finished_at
                        .ok_or_else(|| corrupt("cancelled without finished_at"))?,
                ),
            },
            other => return Err(corrupt(&format!("unknown state '{other}'"))),
        };
        Ok(Record {
            id,
            agent: self.agent,
            task: self.task,
            deadline_ms: self.deadline_ms.map(from_i64),
            submitted_at: from_i64(self.submitted_at),
            state,
        })
    }
}

fn to_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn from_i64(value: i64) -> u64 {
    u64::try_from(value).unwrap_or(0)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

impl Store {
    /// Wrap a pool you built yourself (tests do this).
    pub fn new(pool: PgPool) -> Store {
        Store { pool }
    }

    /// Connect once. Fails fast if the database is not there.
    pub async fn connect(url: &str) -> Result<Store, StoreError> {
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .acquire_timeout(Duration::from_secs(3))
            .connect(url)
            .await?;
        Ok(Store { pool })
    }

    /// Connect with the Part 5 retry policy. A database that is still starting
    /// is a retryable failure, so it is reported as `ToolFailed`.
    pub async fn connect_with_retry(url: &str) -> Result<Store, StoreError> {
        let policy = RetryPolicy::default_for_agents();
        let mut rng = Rng::new(now_ms());
        let result = run_with_retry_async(&policy, &mut rng, |_attempt| async move {
            Store::connect(url)
                .await
                .map_err(|e| PromiseError::tool_failed("postgres", e.to_string()))
        })
        .await;
        result.map_err(|e| StoreError::Unavailable(e.to_string()))
    }

    /// Apply any migrations the database has not seen.
    pub async fn migrate(&self) -> Result<(), StoreError> {
        sqlx::migrate!("./migrations").run(&self.pool).await?;
        Ok(())
    }

    /// Close the pool. Used by the tests and the demo to stand in for a restart.
    pub async fn close(&self) {
        self.pool.close().await;
    }

    /// Store a newly submitted promise.
    pub async fn insert(&self, promise: &Promise) -> Result<Uuid, StoreError> {
        let id =
            Uuid::parse_str(&promise.id().to_string()).map_err(|e| StoreError::CorruptRow {
                id: Uuid::nil(),
                reason: format!("promise id is not a uuid: {e}"),
            })?;
        let c = Columns::of(&promise.state().to_stored(&WallClock::now()));
        let deadline_ms = promise
            .deadline()
            .map(|d| to_i64(u64::try_from(d.as_millis()).unwrap_or(u64::MAX)));
        sqlx::query!(
            "INSERT INTO promises
                 (id, agent, task, deadline_ms, submitted_at, state,
                  started_at, finished_at, result, error, timed_out_after_ms)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            id,
            promise.agent().as_str(),
            promise.task(),
            deadline_ms,
            to_i64(now_ms()),
            c.state,
            c.started_at,
            c.finished_at,
            c.result,
            c.error,
            c.timed_out_after_ms,
        )
        .execute(&self.pool)
        .await?;
        Ok(id)
    }

    /// Record a state change. Only rows that are still `pending` or `running`
    /// can change; the `WHERE` clause enforces it, so two writers cannot
    /// overwrite each other's final state.
    pub async fn save_state(&self, id: Uuid, state: &StoredState) -> Result<(), StoreError> {
        let c = Columns::of(state);
        let done = sqlx::query!(
            "UPDATE promises
                SET state = $2, started_at = $3, finished_at = $4,
                    result = $5, error = $6, timed_out_after_ms = $7
              WHERE id = $1 AND state IN ('pending', 'running')",
            id,
            c.state,
            c.started_at,
            c.finished_at,
            c.result,
            c.error,
            c.timed_out_after_ms,
        )
        .execute(&self.pool)
        .await?;
        if done.rows_affected() == 0 {
            return Err(StoreError::NotOpen(id));
        }
        Ok(())
    }

    /// One promise, or `None` if the id is unknown.
    pub async fn load(&self, id: Uuid) -> Result<Option<Record>, StoreError> {
        let row = sqlx::query_as!(
            RawRow,
            "SELECT id, agent, task, deadline_ms, submitted_at, state,
                    started_at, finished_at, result, error, timed_out_after_ms
               FROM promises WHERE id = $1",
            id
        )
        .fetch_optional(&self.pool)
        .await?;
        row.map(RawRow::into_record).transpose()
    }

    /// Every promise, in submission order.
    pub async fn list(&self) -> Result<Vec<Record>, StoreError> {
        let rows = sqlx::query_as!(
            RawRow,
            "SELECT id, agent, task, deadline_ms, submitted_at, state,
                    started_at, finished_at, result, error, timed_out_after_ms
               FROM promises ORDER BY seq"
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(RawRow::into_record).collect()
    }

    /// Run once at startup, before accepting work.
    ///
    /// A `running` row means an agent call was in progress when the process
    /// died. That call is gone and cannot be resumed, so the row becomes
    /// `failed` with [`INTERRUPTED`]. A `pending` row never started, so it is
    /// left alone and handed back for resubmission. Both steps run in one
    /// transaction, and a second call finds nothing left to change.
    pub async fn recover(&self) -> Result<RecoveryReport, StoreError> {
        let mut tx = self.pool.begin().await?;
        let interrupted = sqlx::query!(
            "UPDATE promises
                SET state = 'failed', error = $1, finished_at = $2, started_at = NULL
              WHERE state = 'running'
          RETURNING id",
            INTERRUPTED,
            to_i64(now_ms()),
        )
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .map(|row| row.id)
        .collect();
        let pending = sqlx::query_as!(
            RawRow,
            "SELECT id, agent, task, deadline_ms, submitted_at, state,
                    started_at, finished_at, result, error, timed_out_after_ms
               FROM promises WHERE state = 'pending' ORDER BY seq"
        )
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .map(RawRow::into_record)
        .collect::<Result<Vec<_>, _>>()?;
        tx.commit().await?;
        Ok(RecoveryReport {
            interrupted,
            pending,
        })
    }
}
