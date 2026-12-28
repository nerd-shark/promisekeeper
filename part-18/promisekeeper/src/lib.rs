//! PromiseKeeper's domain library.
//!
//! **What Part 9 adds on top of Part 8**
//!
//! Part 8's `PromiseState` was a flat enum and `Promise` carried two loose
//! `Option` fields, so any method could move a promise from any state to any
//! other. Part 9 tightens the model in five steps:
//!
//! 1. Each [`PromiseState`] variant owns only the data valid in that state.
//! 2. [`transition`] is the one place a state changes; illegal pairs come back
//!    as a [`BadTransition`] instead of silently overwriting a finished state.
//! 3. [`TokenCount`] and [`ComputeMillis`] join [`PromiseId`] and [`AgentId`]
//!    as newtypes (Part 18 uses them for cost accounting).
//! 4. [`Task`] is a typestate wrapper for the single-owner path:
//!    `Submitted` -> `InFlight` -> `Done`, checked at compile time.
//! 5. [`StoredState`] is the serde-friendly form of a state for Part 13. It
//!    uses wall-clock milliseconds because `Instant` cannot be persisted.
//!
//! **What Part 8 added on top of Part 7**
//!
//! Part 7 introduced the concurrent engine: one `Arc<RwLock<PromiseStore>>`,
//! one spawned task per promise, and an `mpsc` channel for live status updates.
//! That engine had no concept of time. A promise in `Running` could stay there
//! forever if the simulated agent never returned — leaking a `JoinHandle`, an
//! `mpsc` slot, and a row in the shared store.
//!
//! Part 8 adds two complementary timeout mechanisms:
//!
//! 1. **Per-task deadline via [`tokio::select!`]**: each spawned task races its
//!    agent work against a timer. When the timer fires first, the task marks
//!    the promise [`PromiseState::TimedOut`] and exits cleanly.
//!
//! 2. **External reaper**: a background task scans the store periodically and
//!    transitions any `Running` promise whose stored deadline has passed to
//!    `TimedOut`. This is the safety net for promises whose task panicked,
//!    was dropped, or had no per-task deadline.
//!
//! Part 8 also adds **cooperative cancellation**: the engine holds a
//! [`tokio::sync::oneshot::Sender`] for each in-flight promise. Calling
//! [`Engine::cancel`] sends the signal; the task's `select!` picks up the
//! cancellation branch and marks the promise [`PromiseState::Cancelled`].
//!
//! **The key design rule carried forward from Part 7**: every lock guard is
//! scoped to a `{}` block with no `.await` inside. Part 8 adds a second
//! requirement: when `select!` picks a branch, the other branches are
//! *dropped*. Any partial work in a dropped branch is simply gone. This is
//! Rust async's cancellation model — not a problem if the dropped work held
//! no locks and sent no messages.
//!
//! **Cancellation safety** (the subtle part): a future is *cancellation-safe*
//! if dropping it at any `.await` point leaves no inconsistency. `sleep` is
//! safe (it only tracks a timer). `RwLock::write().await` is safe (the lock is
//! not held while the future is pending). `mpsc::Sender::send().await` is NOT
//! safe if you need a "sent exactly once" guarantee — the message might be in
//! flight when the branch is dropped. Part 8 avoids this by never holding a
//! lock or sending over the channel from inside a `select!` condition; all
//! state mutations happen in the branch *bodies*, which run to completion after
//! `select!` picks a winner.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, RwLock};
use tokio::task::JoinHandle;
use tracing::Instrument;
use uuid::Uuid;

mod timing;
pub use timing::{PromiseTiming, Timed};

// ---------------------------------------------------------------------------
// Parts 2-7 carryover: identifiers, typed errors, the promise, track,
// reliability policy (Rng, BackoffStrategy, Jitter, RetryPolicy, BoundedQueue),
// AgentTask, run_agent_task, and run_with_retry_async.
//
// Part 9 changes to the carryover:
//   - PromiseState variants carry their own data (see below).
//   - Promise drops `running_since`; the start time lives in `Running`.
//   - Promise's transition methods return `Result<(), Box<BadTransition>>`.
//   - PromiseError gains `NotFound` and `IllegalTransition`.
// ---------------------------------------------------------------------------

/// A typed identifier for a promise.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PromiseId(Uuid);

impl PromiseId {
    pub fn new() -> Self {
        PromiseId(Uuid::new_v4())
    }
}

impl Default for PromiseId {
    fn default() -> Self {
        PromiseId::new()
    }
}

impl fmt::Display for PromiseId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// A typed identifier for an agent.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AgentId(String);

impl AgentId {
    pub fn new(name: impl Into<String>) -> Self {
        AgentId(name.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for AgentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Part 9: a count of LLM tokens. Part 18 multiplies this by a price.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TokenCount(u64);

impl TokenCount {
    pub fn new(tokens: u64) -> Self {
        TokenCount(tokens)
    }

    pub fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for TokenCount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} tokens", self.0)
    }
}

/// Part 9: milliseconds of compute time. A different type from [`TokenCount`]
/// so the compiler refuses to add one to the other.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ComputeMillis(u64);

impl ComputeMillis {
    pub fn new(millis: u64) -> Self {
        ComputeMillis(millis)
    }

    pub fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for ComputeMillis {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ms", self.0)
    }
}

/// Everything that can go wrong while PromiseKeeper tries to keep a promise.
#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum PromiseError {
    #[error("agent '{agent}' timed out after {waited_secs}s")]
    AgentTimeout { agent: AgentId, waited_secs: u64 },

    #[error("tool '{tool}' failed: {reason}")]
    ToolFailed { tool: String, reason: String },

    #[error("invalid task: {0}")]
    InvalidTask(InvalidTask),

    #[error("rate limited by upstream; retry after {retry_after_secs}s")]
    RateLimited { retry_after_secs: u64 },

    #[error("submission queue is full (capacity {capacity}); try again later")]
    QueueFull { capacity: usize },

    /// Part 9: the store has no promise with this id. Part 8 reported this case
    /// as `InvalidTask::Empty`, which pointed a reader at input validation.
    #[error("no promise with id {id}")]
    NotFound { id: PromiseId },

    /// Part 9: a lifecycle event arrived in a state that does not accept it.
    #[error("illegal transition: '{event}' while {from}")]
    IllegalTransition {
        from: &'static str,
        event: &'static str,
    },
}

impl From<Box<BadTransition>> for PromiseError {
    fn from(bad: Box<BadTransition>) -> Self {
        PromiseError::IllegalTransition {
            from: bad.from.name(),
            event: bad.event.name(),
        }
    }
}

impl PromiseError {
    pub fn tool_failed(tool: impl Into<String>, reason: impl Into<String>) -> Self {
        PromiseError::ToolFailed {
            tool: tool.into(),
            reason: reason.into(),
        }
    }

    /// Part 14: a short, fixed name for the variant. Spans and logs record
    /// this instead of the `Display` text, because `reason` and `tool` come
    /// from outside the engine and can carry anything.
    pub fn kind(&self) -> &'static str {
        match self {
            PromiseError::AgentTimeout { .. } => "agent_timeout",
            PromiseError::ToolFailed { .. } => "tool_failed",
            PromiseError::InvalidTask(_) => "invalid_task",
            PromiseError::RateLimited { .. } => "rate_limited",
            PromiseError::QueueFull { .. } => "queue_full",
            PromiseError::NotFound { .. } => "not_found",
            PromiseError::IllegalTransition { .. } => "illegal_transition",
        }
    }

    pub fn is_retryable(&self) -> bool {
        match self {
            PromiseError::AgentTimeout { .. } => true,
            PromiseError::RateLimited { .. } => true,
            PromiseError::ToolFailed { .. } => true,
            PromiseError::InvalidTask(_) => false,
            PromiseError::QueueFull { .. } => false,
            PromiseError::NotFound { .. } => false,
            PromiseError::IllegalTransition { .. } => false,
        }
    }

    pub fn server_retry_after(&self) -> Option<Duration> {
        match self {
            PromiseError::RateLimited { retry_after_secs } => {
                Some(Duration::from_secs(*retry_after_secs))
            }
            _ => None,
        }
    }
}

/// Why a task was rejected before any agent ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvalidTask {
    Empty,
    TooLong { limit: usize },
}

impl fmt::Display for InvalidTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            InvalidTask::Empty => write!(f, "task text must not be empty"),
            InvalidTask::TooLong { limit } => {
                write!(f, "task text exceeds the {limit}-character limit")
            }
        }
    }
}

/// Where a promise is in its lifecycle.
///
/// Part 9: each variant owns only the data that is true in that state. A
/// `Resolved` value cannot exist without its `result`, and `started_at` only
/// exists while (or after) the promise ran. Part 8 kept `running_since` on
/// every promise; here it lives in `Running`.
///
/// Legal moves (everything else is a [`BadTransition`]):
///
/// ```text
/// Pending -> Running -> Resolved | Failed | TimedOut | Cancelled
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromiseState {
    Pending,
    Running {
        started_at: Instant,
    },
    Resolved {
        result: String,
        finished_at: Instant,
    },
    Failed {
        error: PromiseError,
        finished_at: Instant,
    },
    /// The task's deadline elapsed before the agent produced a result.
    /// Either the per-task `select!` fired its timer branch, or the reaper
    /// detected this promise as overdue and forced the transition.
    TimedOut {
        deadline: Duration,
    },
    /// An explicit cancel was sent via [`Engine::cancel`].
    Cancelled {
        finished_at: Instant,
    },
}

impl PromiseState {
    /// A short, stable name for logs and error messages.
    pub fn name(&self) -> &'static str {
        match self {
            PromiseState::Pending => "pending",
            PromiseState::Running { .. } => "running",
            PromiseState::Resolved { .. } => "resolved",
            PromiseState::Failed { .. } => "failed",
            PromiseState::TimedOut { .. } => "timed out",
            PromiseState::Cancelled { .. } => "cancelled",
        }
    }
}

impl fmt::Display for PromiseState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PromiseState::Pending => write!(f, "pending"),
            PromiseState::Running { .. } => write!(f, "running"),
            PromiseState::Resolved { result, .. } => write!(f, "resolved: {result}"),
            PromiseState::Failed { error, .. } => write!(f, "failed: {error}"),
            PromiseState::TimedOut { .. } => write!(f, "timed out"),
            PromiseState::Cancelled { .. } => write!(f, "cancelled"),
        }
    }
}

/// Something that happens to a promise. [`transition`] decides whether the
/// current state accepts it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    Start { at: Instant },
    Finish { result: String, at: Instant },
    Fail { error: PromiseError, at: Instant },
    Expire { deadline: Duration },
    Cancel { at: Instant },
}

impl Event {
    /// A short, stable name for logs and error messages.
    pub fn name(&self) -> &'static str {
        match self {
            Event::Start { .. } => "start",
            Event::Finish { .. } => "finish",
            Event::Fail { .. } => "fail",
            Event::Expire { .. } => "expire",
            Event::Cancel { .. } => "cancel",
        }
    }
}

/// An event arrived in a state that does not accept it. Carries both values
/// back so the caller can log them or restore the state. Functions return it
/// boxed because it holds a whole `PromiseState` and an `Event` (clippy's
/// `result_large_err`).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("illegal transition: '{}' while {}", .event.name(), .from.name())]
pub struct BadTransition {
    pub from: PromiseState,
    pub event: Event,
}

/// The one place a promise changes state.
///
/// The final arm keeps the function total, so a seventh state would fall into
/// it without a compiler warning. `every_state_and_event_pair_is_classified`
/// in the tests walks the full grid to cover that gap.
pub fn transition(state: PromiseState, event: Event) -> Result<PromiseState, Box<BadTransition>> {
    match (state, event) {
        (PromiseState::Pending, Event::Start { at }) => {
            Ok(PromiseState::Running { started_at: at })
        }
        (PromiseState::Running { .. }, Event::Finish { result, at }) => {
            Ok(PromiseState::Resolved {
                result,
                finished_at: at,
            })
        }
        (PromiseState::Running { .. }, Event::Fail { error, at }) => Ok(PromiseState::Failed {
            error,
            finished_at: at,
        }),
        (PromiseState::Running { .. }, Event::Expire { deadline }) => {
            Ok(PromiseState::TimedOut { deadline })
        }
        (PromiseState::Running { .. }, Event::Cancel { at }) => {
            Ok(PromiseState::Cancelled { finished_at: at })
        }
        (from, event) => Err(Box::new(BadTransition { from, event })),
    }
}

/// An agent task the engine is tracking.
///
/// Part 9: `running_since` is gone (the start time lives in
/// [`PromiseState::Running`]). `deadline` stays because it is configuration
/// that exists before the promise runs, not state that is valid in only some
/// states.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Promise {
    id: PromiseId,
    agent: AgentId,
    task: String,
    state: PromiseState,
    /// How long this promise is allowed to run before timing out.
    /// None means no deadline (the reaper will not force a timeout).
    deadline: Option<Duration>,
}

impl Promise {
    pub const MAX_TASK_LEN: usize = 8_192;

    pub fn submit(agent: AgentId, task: impl Into<String>) -> Result<Promise, PromiseError> {
        let task = task.into();
        let trimmed = task.trim();
        if trimmed.is_empty() {
            return Err(PromiseError::InvalidTask(InvalidTask::Empty));
        }
        if task.chars().count() > Self::MAX_TASK_LEN {
            return Err(PromiseError::InvalidTask(InvalidTask::TooLong {
                limit: Self::MAX_TASK_LEN,
            }));
        }
        Ok(Promise {
            id: PromiseId::new(),
            agent,
            task,
            state: PromiseState::Pending,
            deadline: None,
        })
    }

    /// Builder method to attach a deadline to this promise.
    /// Called by the engine before inserting the promise into the store.
    pub fn with_deadline(mut self, deadline: Duration) -> Self {
        self.deadline = Some(deadline);
        self
    }

    pub fn id(&self) -> PromiseId {
        self.id
    }

    pub fn agent(&self) -> &AgentId {
        &self.agent
    }

    pub fn task(&self) -> &str {
        &self.task
    }

    pub fn state(&self) -> &PromiseState {
        &self.state
    }

    pub fn deadline(&self) -> Option<Duration> {
        self.deadline
    }

    /// Run `event` through [`transition`]. On an illegal pair the state is
    /// left exactly as it was.
    fn apply(&mut self, event: Event) -> Result<(), Box<BadTransition>> {
        let current = std::mem::replace(&mut self.state, PromiseState::Pending);
        let from = current.name();
        match transition(current, event) {
            Ok(next) => {
                // Part 14: one event per legal move. It lands inside whatever
                // span is current, which for a spawned promise is its own.
                tracing::info!(
                    promise_id = %self.id,
                    agent = %self.agent,
                    from,
                    to = next.name(),
                    "state transition"
                );
                self.state = next;
                Ok(())
            }
            Err(bad) => {
                self.state = bad.from.clone();
                Err(bad)
            }
        }
    }

    /// `Pending` -> `Running`, recording when the task started.
    pub fn start(&mut self) -> Result<(), Box<BadTransition>> {
        self.apply(Event::Start { at: Instant::now() })
    }

    /// `Running` -> `Resolved`.
    pub fn resolve(&mut self, result: impl Into<String>) -> Result<(), Box<BadTransition>> {
        self.apply(Event::Finish {
            result: result.into(),
            at: Instant::now(),
        })
    }

    /// `Running` -> `Failed`.
    pub fn fail(&mut self, error: PromiseError) -> Result<(), Box<BadTransition>> {
        self.apply(Event::Fail {
            error,
            at: Instant::now(),
        })
    }

    /// `Running` -> `TimedOut`.
    pub fn time_out(&mut self, deadline: Duration) -> Result<(), Box<BadTransition>> {
        self.apply(Event::Expire { deadline })
    }

    /// `Running` -> `Cancelled`.
    pub fn cancel(&mut self) -> Result<(), Box<BadTransition>> {
        self.apply(Event::Cancel { at: Instant::now() })
    }

    /// Returns true if this promise is `Running` and its deadline has
    /// elapsed. Used by the reaper to find promises that need forcing.
    pub fn is_overdue(&self) -> bool {
        match (&self.state, self.deadline) {
            (PromiseState::Running { started_at }, Some(limit)) => started_at.elapsed() > limit,
            _ => false,
        }
    }
}

/// What a single agent turn reported back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentOutcome {
    Completed { output: String },
    TimedOut { waited_secs: u64 },
    ToolError { tool: String, reason: String },
    RateLimited { retry_after_secs: u64 },
}

/// Advance a running promise from a single agent outcome.
pub fn track(promise: &mut Promise, outcome: AgentOutcome) -> Result<String, PromiseError> {
    match outcome {
        AgentOutcome::Completed { output } => {
            promise.resolve(output.clone())?;
            Ok(output)
        }
        AgentOutcome::TimedOut { waited_secs } => Err(PromiseError::AgentTimeout {
            agent: promise.agent().clone(),
            waited_secs,
        }),
        AgentOutcome::ToolError { tool, reason } => Err(PromiseError::tool_failed(tool, reason)),
        AgentOutcome::RateLimited { retry_after_secs } => {
            Err(PromiseError::RateLimited { retry_after_secs })
        }
    }
}

// ---------------------------------------------------------------------------
// Part 9: typestate for the single-owner path.
//
// The spawned task owns its `Task<S>` and walks it from `Submitted` to
// `InFlight` to `Done`; the compiler checks every edge. The shared store holds
// `PromiseState` values instead, because many readers share them and the state
// must be a runtime value there. See `transition` for that layer.
// ---------------------------------------------------------------------------

/// Typestate marker: accepted, not started.
#[derive(Debug)]
pub struct Submitted;

/// Typestate marker: running since `started_at`.
#[derive(Debug)]
pub struct InFlight {
    started_at: Instant,
}

/// Typestate marker: finished with a result.
#[derive(Debug)]
pub struct Done {
    result: String,
    finished_at: Instant,
}

/// A task whose lifecycle position is part of its type.
///
/// `resolve` exists only on `Task<InFlight>`:
///
/// ```compile_fail
/// use promisekeeper::{AgentId, Task};
/// use std::time::Instant;
///
/// let task = Task::new(AgentId::new("researcher"));
/// let _done = task.resolve("result".to_string(), Instant::now());
/// ```
///
/// Each transition consumes the old value, so a task cannot be started twice:
///
/// ```compile_fail
/// use promisekeeper::{AgentId, Task};
/// use std::time::Instant;
///
/// let task = Task::new(AgentId::new("researcher"));
/// let _running = task.start(Instant::now());
/// let _again = task.start(Instant::now());
/// ```
///
/// The legal path compiles and runs:
///
/// ```
/// use promisekeeper::{AgentId, Task};
/// use std::time::Instant;
///
/// let task = Task::new(AgentId::new("researcher"));
/// let task = task.start(Instant::now());
/// let task = task.resolve("summary ready".to_string(), Instant::now());
/// assert_eq!(task.result(), "summary ready");
/// ```
#[derive(Debug)]
pub struct Task<S> {
    id: PromiseId,
    agent: AgentId,
    state: S,
}

impl<S> Task<S> {
    pub fn id(&self) -> PromiseId {
        self.id
    }

    pub fn agent(&self) -> &AgentId {
        &self.agent
    }
}

impl Task<Submitted> {
    pub fn new(agent: AgentId) -> Self {
        Task {
            id: PromiseId::new(),
            agent,
            state: Submitted,
        }
    }

    pub fn start(self, at: Instant) -> Task<InFlight> {
        Task {
            id: self.id,
            agent: self.agent,
            state: InFlight { started_at: at },
        }
    }
}

impl Task<InFlight> {
    pub fn started_at(&self) -> Instant {
        self.state.started_at
    }

    pub fn resolve(self, result: String, at: Instant) -> Task<Done> {
        Task {
            id: self.id,
            agent: self.agent,
            state: Done {
                result,
                finished_at: at,
            },
        }
    }
}

impl Task<Done> {
    pub fn result(&self) -> &str {
        &self.state.result
    }

    pub fn finished_at(&self) -> Instant {
        self.state.finished_at
    }
}

// ---------------------------------------------------------------------------
// Part 9: the persistence boundary (sets up Part 13).
//
// `Instant` is monotonic and meaningless outside the process that made it, so
// `PromiseState` cannot derive serde. `StoredState` is the same lifecycle with
// wall-clock milliseconds, and deserializing it is a trust boundary: a row
// that says "resolved" with no `result` fails to parse.
// ---------------------------------------------------------------------------

/// One reading of both clocks, used to convert `Instant`s to wall time.
#[derive(Debug, Clone, Copy)]
pub struct WallClock {
    instant: Instant,
    unix_ms: u64,
}

impl WallClock {
    /// Read both clocks now.
    pub fn now() -> Self {
        let unix_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or(0);
        WallClock {
            instant: Instant::now(),
            unix_ms,
        }
    }

    /// Build a reading from known values (tests use this).
    pub fn at(instant: Instant, unix_ms: u64) -> Self {
        WallClock { instant, unix_ms }
    }

    fn unix_ms_of(&self, at: Instant) -> u64 {
        match at.checked_duration_since(self.instant) {
            Some(after) => self
                .unix_ms
                .saturating_add(u64::try_from(after.as_millis()).unwrap_or(u64::MAX)),
            None => {
                let before = self.instant.duration_since(at);
                self.unix_ms
                    .saturating_sub(u64::try_from(before.as_millis()).unwrap_or(u64::MAX))
            }
        }
    }
}

/// The serializable form of [`PromiseState`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum StoredState {
    Pending,
    Running { started_at: u64 },
    Resolved { result: String, finished_at: u64 },
    Failed { error: String, finished_at: u64 },
    TimedOut { deadline_ms: u64 },
    Cancelled { finished_at: u64 },
}

impl PromiseState {
    /// Convert to the persistable form, mapping each `Instant` to wall time.
    pub fn to_stored(&self, clock: &WallClock) -> StoredState {
        match self {
            PromiseState::Pending => StoredState::Pending,
            PromiseState::Running { started_at } => StoredState::Running {
                started_at: clock.unix_ms_of(*started_at),
            },
            PromiseState::Resolved {
                result,
                finished_at,
            } => StoredState::Resolved {
                result: result.clone(),
                finished_at: clock.unix_ms_of(*finished_at),
            },
            PromiseState::Failed { error, finished_at } => StoredState::Failed {
                error: error.to_string(),
                finished_at: clock.unix_ms_of(*finished_at),
            },
            PromiseState::TimedOut { deadline } => StoredState::TimedOut {
                deadline_ms: u64::try_from(deadline.as_millis()).unwrap_or(u64::MAX),
            },
            PromiseState::Cancelled { finished_at } => StoredState::Cancelled {
                finished_at: clock.unix_ms_of(*finished_at),
            },
        }
    }
}

// ---------------------------------------------------------------------------
// Parts 2-5 carryover: reliability policy. Unchanged.
// ---------------------------------------------------------------------------

use std::collections::VecDeque;

#[derive(Debug, Clone)]
pub struct Rng {
    state: u64,
}

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng {
            state: seed ^ 0x9E37_79B9_7F4A_7C15,
        }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackoffStrategy {
    Fixed {
        delay: Duration,
    },
    Exponential {
        initial: Duration,
        multiplier: u32,
        max: Duration,
    },
}

impl BackoffStrategy {
    pub fn exponential(initial: Duration, max: Duration) -> Self {
        BackoffStrategy::Exponential {
            initial,
            multiplier: 2,
            max,
        }
    }

    pub fn nominal_delay(&self, attempt: u32) -> Duration {
        match self {
            BackoffStrategy::Fixed { delay } => *delay,
            BackoffStrategy::Exponential {
                initial,
                multiplier,
                max,
            } => {
                let factor = multiplier.saturating_pow(attempt.saturating_sub(1));
                initial.checked_mul(factor).unwrap_or(*max).min(*max)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Jitter {
    None,
    Full,
    Equal,
}

impl Jitter {
    pub fn apply(&self, nominal: Duration, rng: &mut Rng) -> Duration {
        match self {
            Jitter::None => nominal,
            Jitter::Full => nominal.mul_f64(rng.next_f64()),
            Jitter::Equal => {
                let half = nominal.mul_f64(0.5);
                half + half.mul_f64(rng.next_f64())
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub backoff: BackoffStrategy,
    pub jitter: Jitter,
}

impl RetryPolicy {
    pub fn default_for_agents() -> Self {
        RetryPolicy {
            max_attempts: 3,
            backoff: BackoffStrategy::exponential(Duration::from_secs(1), Duration::from_secs(30)),
            jitter: Jitter::Full,
        }
    }

    pub fn delay_before(
        &self,
        attempt: u32,
        server_retry_after: Option<Duration>,
        rng: &mut Rng,
    ) -> Duration {
        let nominal = server_retry_after.unwrap_or_else(|| self.backoff.nominal_delay(attempt));
        self.jitter.apply(nominal, rng)
    }
}

pub type RetryResult<T> = Result<T, PromiseError>;

pub fn run_with_retry<T, Op, Sleep>(
    policy: &RetryPolicy,
    rng: &mut Rng,
    mut operation: Op,
    mut sleep: Sleep,
) -> RetryResult<T>
where
    Op: FnMut(u32) -> RetryResult<T>,
    Sleep: FnMut(Duration),
{
    let attempts = policy.max_attempts.max(1);
    let mut last_error: Option<PromiseError> = None;
    for attempt in 0..attempts {
        match operation(attempt) {
            Ok(value) => return Ok(value),
            Err(err) => {
                if !err.is_retryable() {
                    return Err(err);
                }
                if attempt + 1 >= attempts {
                    return Err(err);
                }
                let server_hint = err.server_retry_after();
                let delay = policy.delay_before(attempt + 1, server_hint, rng);
                last_error = Some(err);
                sleep(delay);
            }
        }
    }
    Err(last_error.unwrap_or(PromiseError::RateLimited {
        retry_after_secs: 0,
    }))
}

#[derive(Debug)]
pub struct BoundedQueue {
    inner: VecDeque<Promise>,
    capacity: usize,
}

impl BoundedQueue {
    pub fn new(capacity: usize) -> Self {
        BoundedQueue {
            inner: VecDeque::with_capacity(capacity),
            capacity,
        }
    }

    pub fn enqueue(&mut self, promise: Promise) -> Result<PromiseId, PromiseError> {
        if self.inner.len() >= self.capacity {
            return Err(PromiseError::QueueFull {
                capacity: self.capacity,
            });
        }
        let id = promise.id();
        self.inner.push_back(promise);
        Ok(id)
    }

    pub fn dequeue(&mut self) -> Option<Promise> {
        self.inner.pop_front()
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn is_full(&self) -> bool {
        self.inner.len() >= self.capacity
    }
}

// ---------------------------------------------------------------------------
// Parts 6-7 carryover: AgentTask, run_agent_task, run_with_retry_async.
// Unchanged.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct AgentTask {
    pub think_time: Duration,
    pub outcome: AgentOutcome,
}

impl AgentTask {
    pub fn completing(think_time: Duration, output: impl Into<String>) -> Self {
        AgentTask {
            think_time,
            outcome: AgentOutcome::Completed {
                output: output.into(),
            },
        }
    }

    pub fn timing_out(think_time: Duration, waited_secs: u64) -> Self {
        AgentTask {
            think_time,
            outcome: AgentOutcome::TimedOut { waited_secs },
        }
    }
}

pub async fn run_agent_task(
    promise: &mut Promise,
    task: AgentTask,
) -> Result<String, PromiseError> {
    promise.start()?;
    tokio::time::sleep(task.think_time).await;
    track(promise, task.outcome)
}

#[tracing::instrument(skip_all, fields(max_attempts = policy.max_attempts))]
pub async fn run_with_retry_async<T, Op, Fut>(
    policy: &RetryPolicy,
    rng: &mut Rng,
    mut operation: Op,
) -> RetryResult<T>
where
    Op: FnMut(u32) -> Fut,
    Fut: std::future::Future<Output = RetryResult<T>>,
{
    let attempts = policy.max_attempts.max(1);
    let mut last_error: Option<PromiseError> = None;
    for attempt in 0..attempts {
        // Part 14: one child span per attempt, so a trace shows each try and
        // how long it took.
        let result = operation(attempt)
            .instrument(tracing::info_span!("attempt", attempt))
            .await;
        match result {
            Ok(value) => return Ok(value),
            Err(err) => {
                if !err.is_retryable() {
                    tracing::warn!(attempt, error_kind = err.kind(), "not retryable, giving up");
                    return Err(err);
                }
                if attempt + 1 >= attempts {
                    tracing::warn!(attempt, error_kind = err.kind(), "attempts exhausted");
                    return Err(err);
                }
                let server_hint = err.server_retry_after();
                let delay = policy.delay_before(attempt + 1, server_hint, rng);
                tracing::warn!(
                    attempt,
                    error_kind = err.kind(),
                    delay_ms = delay.as_millis() as u64,
                    "attempt failed, backing off"
                );
                last_error = Some(err);
                tokio::time::sleep(delay).await;
            }
        }
    }
    Err(last_error.unwrap_or(PromiseError::RateLimited {
        retry_after_secs: 0,
    }))
}

// ---------------------------------------------------------------------------
// Part 8: the timeout and cancellation layer.
//
// New types and changes from Part 7:
//
//   StatusUpdate: two new variants — TimedOut and Cancelled.
//
//   PromiseStore: adds `cancel_txs: HashMap<PromiseId, oneshot::Sender<()>>`.
//     - `insert` now also registers a cancel sender.
//     - `take_cancel_tx` removes and returns the sender (called when any
//       terminal state is reached, so the sender doesn't outlive the task).
//     - `overdue_running` is new: used by the reaper to find stuck promises.
//     - `apply_outcome`, `time_out_promise`, `cancel_promise` are helper
//       methods that combine a state transition with cancel-tx cleanup. They
//       exist to avoid holding a borrow on `self.promises` across a borrow on
//       `self.cancel_txs` (a borrow-checker constraint: NLL can release the
//       promises borrow after last use, but only if the borrows are clearly
//       sequential in the method body).
//
//   run_promise_task: now takes `deadline: Option<Duration>` and
//     `cancel_rx: oneshot::Receiver<()>`. When a deadline is provided, the
//     body is a three-arm select!: agent work vs. deadline vs. cancellation.
//     Without a deadline, it's a two-arm select!: agent work vs. cancellation.
//
//   Engine: `submit` now accepts `deadline: Option<Duration>` and creates the
//     oneshot channel pair internally.  `cancel(id)` retrieves the stored
//     sender and fires it.  `spawn_reaper` starts the external safety-net task.
// ---------------------------------------------------------------------------

/// A message sent over the status channel when a promise changes state.
///
/// Part 8 adds `TimedOut` and `Cancelled`. The watcher in `pk` matches all
/// six variants — the new ones print without acquiring a lock.
#[derive(Debug, Clone)]
pub enum StatusUpdate {
    Started {
        id: PromiseId,
        agent: AgentId,
    },
    Completed {
        id: PromiseId,
        result: String,
    },
    Failed {
        id: PromiseId,
        error: PromiseError,
    },
    /// Part 8: the per-task deadline fired, or the reaper forced this transition.
    TimedOut {
        id: PromiseId,
    },
    /// Part 8: an explicit cancel signal arrived via Engine::cancel.
    Cancelled {
        id: PromiseId,
    },
}

/// The shared promise registry.
///
/// Part 8 adds `cancel_txs`: one `oneshot::Sender<()>` per in-flight promise.
/// When any terminal state is reached (Resolved, Failed, TimedOut, Cancelled),
/// the helper methods remove the sender so it doesn't outlive the task.
#[derive(Debug, Default)]
pub struct PromiseStore {
    promises: HashMap<PromiseId, Promise>,
    cancel_txs: HashMap<PromiseId, oneshot::Sender<()>>,
    /// Part 14: each promise's span, kept so code that is not running inside
    /// the promise's task (the reaper) can still attach events to it.
    spans: HashMap<PromiseId, tracing::Span>,
    /// Part 14: wall, busy and wait time per promise, recorded when the
    /// promise's task finishes. Part 18 reads these.
    timings: HashMap<PromiseId, PromiseTiming>,
}

impl PromiseStore {
    fn new() -> Self {
        Self::default()
    }

    fn attach_span(&mut self, id: PromiseId, span: tracing::Span) {
        self.spans.insert(id, span);
    }

    fn span_of(&self, id: &PromiseId) -> Option<tracing::Span> {
        self.spans.get(id).cloned()
    }

    fn record_timing(&mut self, id: PromiseId, timing: PromiseTiming) {
        self.timings.insert(id, timing);
        // The task is over. Dropping the stored span lets it close, and an
        // exporter only sees a span once it has closed.
        self.spans.remove(&id);
    }

    /// Part 14: the timing of a promise whose task has finished.
    pub fn timing(&self, id: &PromiseId) -> Option<PromiseTiming> {
        self.timings.get(id).copied()
    }

    fn insert(&mut self, promise: Promise, cancel_tx: oneshot::Sender<()>) -> PromiseId {
        let id = promise.id();
        self.promises.insert(id, promise);
        self.cancel_txs.insert(id, cancel_tx);
        id
    }

    fn get_mut(&mut self, id: &PromiseId) -> Option<&mut Promise> {
        self.promises.get_mut(id)
    }

    pub fn get(&self, id: &PromiseId) -> Option<&Promise> {
        self.promises.get(id)
    }

    pub fn len(&self) -> usize {
        self.promises.len()
    }

    pub fn is_empty(&self) -> bool {
        self.promises.is_empty()
    }

    /// Remove and return the cancellation sender for `id`.
    /// Called by all terminal-state helpers to avoid leaking senders.
    pub fn take_cancel_tx(&mut self, id: &PromiseId) -> Option<oneshot::Sender<()>> {
        self.cancel_txs.remove(id)
    }

    /// Part 8: returns the ids of all Running promises whose deadline has elapsed.
    /// Returns the id and deadline of every Running promise whose deadline has
    /// elapsed. Used by the reaper task to find promises that the per-task
    /// select! missed.
    pub fn overdue_running(&self) -> Vec<(PromiseId, Duration)> {
        self.promises
            .values()
            .filter(|p| p.is_overdue())
            .filter_map(|p| p.deadline().map(|d| (p.id(), d)))
            .collect()
    }

    /// Apply an agent outcome to the promise and clean up its cancel token.
    ///
    /// Uses two sequential borrow scopes so the compiler sees no overlap:
    /// the promises map borrow (`p`) ends inside the inner `{}` block before
    /// `cancel_txs.remove` starts.
    ///
    /// Part 9: a missing promise is `NotFound` (Part 8 reported it as
    /// `InvalidTask::Empty`), and an illegal transition surfaces as an error
    /// instead of overwriting a finished state.
    ///
    /// Part 10: returns `None` when the promise already finished, like
    /// `time_out_promise` and `cancel_promise`. Part 9 reported the refused
    /// move as a second, bogus `Failed` update (found by `proptest`).
    fn apply_outcome(&mut self, id: PromiseId, outcome: AgentOutcome) -> Option<StatusUpdate> {
        let already_final = self.promises.get(&id).is_some_and(|p| {
            !matches!(
                p.state(),
                PromiseState::Pending | PromiseState::Running { .. }
            )
        });
        if already_final {
            self.cancel_txs.remove(&id);
            return None;
        }
        let result = {
            if let Some(p) = self.promises.get_mut(&id) {
                match track(p, outcome) {
                    Ok(output) => Ok(output),
                    Err(err) => match p.fail(err.clone()) {
                        Ok(()) => Err(err),
                        Err(bad) => Err(PromiseError::from(bad)),
                    },
                }
            } else {
                Err(PromiseError::NotFound { id })
            }
        }; // borrow of self.promises ends here
        self.cancel_txs.remove(&id);
        Some(match result {
            Ok(output) => StatusUpdate::Completed { id, result: output },
            Err(error) => StatusUpdate::Failed { id, error },
        })
    }

    /// Mark a Running promise as `TimedOut` and clean up its cancel token.
    ///
    /// Also fires the cancellation signal so the still-running task sees its
    /// cancel_rx wake up and exits cleanly. The task's cancel branch checks
    /// whether the promise is still `Running` before transitioning; finding
    /// it `TimedOut` already, it exits without sending a duplicate status.
    ///
    /// Part 9: returns `None` when the promise is missing or already terminal,
    /// so a late timer cannot overwrite a finished state.
    fn time_out_promise(&mut self, id: PromiseId, deadline: Duration) -> Option<StatusUpdate> {
        let moved = {
            self.promises
                .get_mut(&id)
                .map(|p| p.time_out(deadline).is_ok())
                .unwrap_or(false)
        }; // borrow of self.promises ends here
           // Fire the signal to wake the task's cancel_rx branch so the task exits.
        if let Some(tx) = self.cancel_txs.remove(&id) {
            let _ = tx.send(());
        }
        moved.then_some(StatusUpdate::TimedOut { id })
    }

    /// Mark a Running promise as `Cancelled` and clean up its cancel token.
    /// Returns `None` when the promise is missing or already terminal.
    fn cancel_promise(&mut self, id: PromiseId) -> Option<StatusUpdate> {
        let moved = {
            self.promises
                .get_mut(&id)
                .map(|p| p.cancel().is_ok())
                .unwrap_or(false)
        }; // borrow of self.promises ends here
        self.cancel_txs.remove(&id);
        moved.then_some(StatusUpdate::Cancelled { id })
    }
}

/// A cloneable handle to the shared promise store.
pub type SharedStore = Arc<RwLock<PromiseStore>>;

/// Drive one promise to completion as a spawned task, with optional deadline
/// enforcement via `tokio::select!` and cooperative cancellation via a
/// `oneshot` channel.
///
/// **Three-arm select! (deadline provided)**:
/// ```text
///   agent work ──────────── fires: apply outcome → Resolved or Failed
///   deadline timer ──────── fires: → TimedOut
///   cancel receiver ─────── fires: → Cancelled
/// ```
///
/// **Two-arm select! (no deadline)**:
/// ```text
///   agent work ──────────── fires: apply outcome → Resolved or Failed
///   cancel receiver ─────── fires: → Cancelled
/// ```
///
/// In both cases, the branch that wins runs to completion; the others are
/// dropped. Each branch acquires the write lock inside its body, never in a
/// select! condition, so no lock is ever held across a yield point.
async fn run_promise_task(
    id: PromiseId,
    task: AgentTask,
    deadline: Option<Duration>,
    store: SharedStore,
    status_tx: mpsc::Sender<StatusUpdate>,
    cancel_rx: oneshot::Receiver<()>,
) {
    // Step 1: mark Running, capture agent id. Lock is scoped; no lock
    // is held when the select! starts polling its branches.
    let agent = {
        let mut guard = store.write().await;
        match guard.get_mut(&id) {
            Some(p) => {
                // A promise that cannot start (already past Pending) has no task to run.
                if p.start().is_err() {
                    return;
                }
                p.agent().clone()
            }
            None => return,
        }
    };

    let _ = status_tx.send(StatusUpdate::Started { id, agent }).await;

    let think_time = task.think_time;
    let outcome = task.outcome;

    // Step 2: race the agent work against the deadline (if any) and a
    // cancellation signal. All branches share `outcome` and `store` from
    // the outer scope; none creates futures that borrow across the .await.
    let update = if let Some(deadline) = deadline {
        // Three-arm select!: agent work, deadline, cancellation.
        tokio::select! {
            // Branch 1: agent work completed within the deadline.
            _ = tokio::time::sleep(think_time) => {
                let mut guard = store.write().await;
                guard.apply_outcome(id, outcome)
            }
            // Branch 2: deadline elapsed before agent work finished.
            // The agent work future is dropped; any partial work is abandoned.
            _ = tokio::time::sleep(deadline) => {
                let mut guard = store.write().await;
                guard.time_out_promise(id, deadline)
            }
            // Branch 3: an explicit cancel arrived.
            _ = cancel_rx => {
                let mut guard = store.write().await;
                // The reaper may have already set the promise to TimedOut and fired
                // this cancel signal. If so, the promise is no longer Running;
                // exit without sending a duplicate status update.
                let already_terminal = {
                    guard.get(&id)
                        .map(|p| !matches!(p.state(), PromiseState::Running { .. }))
                        .unwrap_or(true)
                };
                if already_terminal {
                    guard.take_cancel_tx(&id);
                    return;
                }
                guard.cancel_promise(id)
            }
        }
    } else {
        // Two-arm select!: agent work and cancellation only.
        // The reaper handles timeouts for promises without a per-task deadline.
        tokio::select! {
            _ = tokio::time::sleep(think_time) => {
                let mut guard = store.write().await;
                guard.apply_outcome(id, outcome)
            }
            _ = cancel_rx => {
                let mut guard = store.write().await;
                let already_terminal = {
                    guard.get(&id)
                        .map(|p| !matches!(p.state(), PromiseState::Running { .. }))
                        .unwrap_or(true)
                };
                if already_terminal {
                    guard.take_cancel_tx(&id);
                    return;
                }
                guard.cancel_promise(id)
            }
        }
    };

    // `None` means a Part 9 transition check refused the move because the promise
    // was already terminal; there is nothing new to report.
    let Some(update) = update else {
        return;
    };
    let _ = status_tx.send(update).await;
}

/// The concurrent promise engine with timeout and cancellation support.
///
/// Part 8 changes from Part 7:
/// - `submit` now accepts `deadline: Option<Duration>` and creates a
///   cancellation channel for each promise.
/// - `cancel` retrieves the stored sender and fires the signal.
/// - `spawn_reaper` starts a background task that forces overdue promises to
///   `TimedOut`.
pub struct Engine {
    store: SharedStore,
    status_tx: mpsc::Sender<StatusUpdate>,
    handles: Vec<JoinHandle<()>>,
}

impl Engine {
    pub fn new(channel_capacity: usize) -> (Self, mpsc::Receiver<StatusUpdate>) {
        let (tx, rx) = mpsc::channel(channel_capacity);
        let engine = Engine {
            store: Arc::new(RwLock::new(PromiseStore::new())),
            status_tx: tx,
            handles: Vec::new(),
        };
        (engine, rx)
    }

    /// Submit a promise without a deadline. The reaper can still time it out
    /// if the promise carries a deadline set via `Promise::with_deadline`.
    /// Cooperative cancellation via [`Engine::cancel`] always works.
    pub async fn submit(&mut self, promise: Promise, task: AgentTask) -> PromiseId {
        self.submit_inner(promise, task, None).await
    }

    /// Submit a promise with a per-task deadline. When the deadline elapses
    /// before the agent work completes, the task's `select!` fires the timer
    /// branch and marks the promise `TimedOut`.
    pub async fn submit_with_deadline(
        &mut self,
        promise: Promise,
        task: AgentTask,
        deadline: Duration,
    ) -> PromiseId {
        self.submit_inner(promise, task, Some(deadline)).await
    }

    async fn submit_inner(
        &mut self,
        promise: Promise,
        task: AgentTask,
        deadline: Option<Duration>,
    ) -> PromiseId {
        let id = promise.id();
        // Attach the deadline to the promise so the reaper can check is_overdue().
        let promise = match deadline {
            Some(d) => promise.with_deadline(d),
            None => promise,
        };

        // Create the cancellation channel. The sender goes into the store;
        // the receiver goes into the spawned task.
        let (cancel_tx, cancel_rx) = oneshot::channel();

        // Part 14: one span per promise. Fields are ids and sizes only; the
        // task text is never recorded. The three timing fields start empty
        // and are filled in when the task finishes.
        let span = tracing::info_span!(
            "promise",
            promise_id = %id,
            agent = %promise.agent(),
            task_chars = promise.task().chars().count(),
            deadline_ms = deadline.map(|d| d.as_millis() as u64),
            wall_ms = tracing::field::Empty,
            busy_ms = tracing::field::Empty,
            wait_ms = tracing::field::Empty,
        );

        {
            let mut guard = self.store.write().await;
            guard.insert(promise, cancel_tx);
            guard.attach_span(id, span.clone());
        }

        let store = Arc::clone(&self.store);
        let tx = self.status_tx.clone();
        let timed = Timed::new(
            run_promise_task(id, task, deadline, Arc::clone(&store), tx, cancel_rx)
                .instrument(span.clone()),
        );
        // The outer task waits for the timed future, then records the numbers.
        // It is a second spawned future, so the span is entered again for it.
        let handle = tokio::spawn(
            async move {
                let ((), timing) = timed.await;
                let mut guard = store.write().await;
                guard.record_timing(id, timing);
                drop(guard);
                let span = tracing::Span::current();
                span.record("wall_ms", timing.wall.as_millis() as u64);
                span.record("busy_ms", timing.busy.as_millis() as u64);
                span.record("wait_ms", timing.wait().as_millis() as u64);
                tracing::info!("promise task finished");
            }
            .instrument(span),
        );
        self.handles.push(handle);
        id
    }

    /// Send a cancellation signal to the task driving promise `id`.
    ///
    /// Returns `true` if the signal was sent (the task was still running),
    /// `false` if the promise had already reached a terminal state (the sender
    /// was removed by the terminal-state helper) or was never submitted.
    #[tracing::instrument(skip_all, fields(promise_id = %id))]
    pub async fn cancel(&self, id: PromiseId) -> bool {
        let mut guard = self.store.write().await;
        match guard.take_cancel_tx(&id) {
            Some(tx) => tx.send(()).is_ok(),
            None => false,
        }
    }

    /// Start the reaper: a background task that wakes every `interval` and
    /// forces any Running promise whose `is_overdue()` returns true to
    /// `TimedOut`. Returns the reaper's `JoinHandle` and a sender that stops
    /// it when you call `stop_tx.send(())` or drop it.
    ///
    /// The reaper complements the per-task select! rather than replacing it.
    /// A promise driven by `submit_with_deadline` will almost always time out
    /// via its own select! branch before the reaper checks it. The reaper
    /// catches edge cases: a task that panicked (its JoinHandle is polled to
    /// completion by `wait_all`, but the promise stays `Running`), a task that
    /// was forcibly dropped, or a promise submitted via `submit` with a
    /// deadline attached via `with_deadline` but no per-task timer.
    pub fn spawn_reaper(&self, interval: Duration) -> (JoinHandle<()>, oneshot::Sender<()>) {
        let store = Arc::clone(&self.store);
        let tx = self.status_tx.clone();
        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    // Stop signal: the caller dropped the stop sender or called send().
                    _ = &mut stop_rx => break,
                    // Reaper tick: scan for overdue promises.
                    _ = tokio::time::sleep(interval) => {
                        let overdue = {
                            let guard = store.read().await;
                            guard.overdue_running()
                        };
                        for (id, deadline) in overdue {
                            let update = {
                                let mut guard = store.write().await;
                                guard.time_out_promise(id, deadline)
                            };
                            // The promise may have finished between the scan and
                            // this write lock; then there is nothing to report.
                            let Some(update) = update else { continue };
                            // Part 14: put the event inside the promise's own
                            // span, so the trace shows who forced the timeout.
                            let span = store.read().await.span_of(&id);
                            if let Some(span) = span {
                                span.in_scope(|| {
                                    tracing::warn!(
                                        deadline_ms = deadline.as_millis() as u64,
                                        "reaper forced timeout"
                                    );
                                });
                            }
                            // If the channel is closed (all receivers gone),
                            // the engine has shut down; stop the reaper.
                            if tx.send(update).await.is_err() {
                                return;
                            }
                        }
                    }
                }
            }
        });

        (handle, stop_tx)
    }

    pub async fn wait_all(self) {
        for handle in self.handles {
            let _ = handle.await;
        }
    }

    pub fn store(&self) -> SharedStore {
        Arc::clone(&self.store)
    }
}

// ---------------------------------------------------------------------------
// Part 10: the Agent seam.
//
// `AgentTask` carries a canned outcome, which is fine for the engine but gives
// a test no way to say "fail twice, then succeed". `Agent` is the seam: real
// agents implement it, and tests get a `mockall` mock (`MockAgent`) that
// returns whatever sequence of results the test scripts.
// ---------------------------------------------------------------------------

/// Something that can attempt a task once and report success or a typed error.
#[cfg_attr(test, mockall::automock)]
#[allow(async_fn_in_trait)]
pub trait Agent {
    /// One attempt. Retrying is the caller's job (see [`call_with_retry`]).
    async fn run(&self, task: &str) -> Result<String, PromiseError>;
}

/// Run `agent` under `policy`, sleeping with tokio's clock between attempts so
/// a test with paused time never waits.
pub async fn call_with_retry<A: Agent>(
    agent: &A,
    task: &str,
    policy: &RetryPolicy,
    rng: &mut Rng,
) -> RetryResult<String> {
    run_with_retry_async(policy, rng, |_attempt| agent.run(task)).await
}

/// Start `promise`, drive it through `agent` with retries, and record the end
/// state: `Resolved` on success, `Failed` with the last error otherwise.
#[tracing::instrument(
    name = "promise",
    skip_all,
    fields(promise_id = %promise.id(), agent = %promise.agent(), task_chars = promise.task().chars().count())
)]
pub async fn drive_promise<A: Agent>(
    promise: &mut Promise,
    agent: &A,
    policy: &RetryPolicy,
    rng: &mut Rng,
) -> Result<String, PromiseError> {
    promise.start()?;
    let task = promise.task().to_owned();
    match call_with_retry(agent, &task, policy, rng).await {
        Ok(output) => {
            promise.resolve(output.clone())?;
            Ok(output)
        }
        Err(err) => {
            promise.fail(err.clone())?;
            Err(err)
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests_p10;

#[cfg(test)]
mod tests {
    use super::*;

    // ---- Promise state: new variants ---------------------------------------

    #[test]
    fn a_new_promise_starts_pending() {
        let p = Promise::submit(AgentId::new("researcher"), "summarize").unwrap();
        assert_eq!(p.state(), &PromiseState::Pending);
    }

    #[test]
    fn time_out_transitions_to_timed_out() {
        let mut p = Promise::submit(AgentId::new("researcher"), "task").unwrap();
        p.start().unwrap();
        p.time_out(Duration::from_millis(500)).unwrap();
        assert_eq!(
            p.state(),
            &PromiseState::TimedOut {
                deadline: Duration::from_millis(500)
            }
        );
    }

    #[test]
    fn cancel_transitions_to_cancelled() {
        let mut p = Promise::submit(AgentId::new("researcher"), "task").unwrap();
        p.start().unwrap();
        p.cancel().unwrap();
        assert!(matches!(p.state(), PromiseState::Cancelled { .. }));
    }

    #[test]
    fn is_overdue_false_before_start() {
        let p = Promise::submit(AgentId::new("researcher"), "task")
            .unwrap()
            .with_deadline(Duration::from_millis(1));
        assert!(!p.is_overdue());
    }

    #[test]
    fn is_overdue_false_without_deadline() {
        let mut p = Promise::submit(AgentId::new("researcher"), "task").unwrap();
        p.start().unwrap();
        assert!(!p.is_overdue());
    }

    // ---- Engine: per-task deadline (select! timer branch) ------------------

    #[tokio::test(start_paused = true)]
    async fn engine_resolves_fast_promise_within_deadline() {
        let (mut engine, mut rx) = Engine::new(16);

        let promise = Promise::submit(AgentId::new("researcher"), "task").unwrap();
        let task = AgentTask::completing(Duration::from_millis(100), "done");

        let id = engine
            .submit_with_deadline(promise, task, Duration::from_millis(500))
            .await;

        // Capture the store Arc BEFORE wait_all consumes the engine.
        let store = engine.store();
        engine.wait_all().await;

        // Drain the channel.
        let mut timed_out = false;
        while let Ok(update) = rx.try_recv() {
            if matches!(update, StatusUpdate::TimedOut { id: tid } if tid == id) {
                timed_out = true;
            }
        }
        assert!(!timed_out, "promise should resolve, not time out");

        // Store reflects the resolved state.
        let guard = store.read().await;
        let state = guard.get(&id).map(|p| p.state().clone());
        assert!(
            matches!(state, Some(PromiseState::Resolved { .. })),
            "expected Resolved, got {state:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn engine_times_out_slow_promise() {
        let (mut engine, mut rx) = Engine::new(16);

        let promise = Promise::submit(AgentId::new("researcher"), "task").unwrap();
        // Agent takes 2s but deadline is 500ms.
        let task = AgentTask::completing(Duration::from_millis(2000), "done");

        let id = engine
            .submit_with_deadline(promise, task, Duration::from_millis(500))
            .await;

        engine.wait_all().await;

        let mut saw_timed_out = false;
        while let Ok(update) = rx.try_recv() {
            if matches!(update, StatusUpdate::TimedOut { id: tid } if tid == id) {
                saw_timed_out = true;
            }
        }
        assert!(saw_timed_out, "expected TimedOut on the status channel");
    }

    // ---- Engine: cooperative cancellation ----------------------------------

    #[tokio::test(start_paused = true)]
    async fn engine_cancels_in_flight_promise() {
        let (mut engine, mut rx) = Engine::new(16);

        let promise = Promise::submit(AgentId::new("researcher"), "task").unwrap();
        // Long-running task; we will cancel it before it finishes.
        let task = AgentTask::completing(Duration::from_millis(5000), "done");

        let id = engine.submit(promise, task).await;

        // Advance virtual time slightly so the task starts.
        tokio::time::advance(Duration::from_millis(10)).await;
        tokio::task::yield_now().await;

        let sent = engine.cancel(id).await;
        assert!(sent, "cancel signal should be sent to a running task");

        engine.wait_all().await;

        let mut saw_cancelled = false;
        while let Ok(update) = rx.try_recv() {
            if matches!(update, StatusUpdate::Cancelled { id: cid } if cid == id) {
                saw_cancelled = true;
            }
        }
        assert!(saw_cancelled, "expected Cancelled on the status channel");
    }

    // Note: uses real time (~200ms) for the same reason as the reaper test —
    // ensuring the spawned task has fully completed before the assert.
    #[tokio::test]
    async fn cancel_returns_false_after_promise_resolves() {
        let (mut engine, _rx) = Engine::new(16);

        let promise = Promise::submit(AgentId::new("researcher"), "task").unwrap();
        let task = AgentTask::completing(Duration::from_millis(50), "done");
        let id = engine.submit(promise, task).await;

        // Wait long enough for the task to resolve and clean up its cancel_tx.
        tokio::time::sleep(Duration::from_millis(200)).await;

        // apply_outcome already removed the cancel_tx from the store.
        let sent = engine.cancel(id).await;
        assert!(!sent, "cancel should return false once promise is terminal");

        engine.wait_all().await;
    }

    // ---- Reaper ------------------------------------------------------------

    // Note: this test uses real wall time because `Promise::is_overdue()` calls
    // `std::time::Instant::elapsed()`, which does not respect tokio's virtual
    // clock. The durations are small (< 500ms total) so the test stays fast.
    #[tokio::test]
    async fn reaper_forces_overdue_promise_to_timed_out() {
        // Submit WITHOUT per-task deadline (Engine::submit, two-arm select!).
        // The deadline lives on the promise struct only; the reaper detects it.
        let (mut engine, mut rx) = Engine::new(16);

        let promise = Promise::submit(AgentId::new("researcher"), "task")
            .unwrap()
            .with_deadline(Duration::from_millis(50)); // 50ms deadline

        // Slow task (10 seconds — will be force-terminated by the reaper).
        let task = AgentTask::completing(Duration::from_millis(10_000), "done");
        let id = engine.submit(promise, task).await;

        // Start the reaper at 25ms intervals. By 100ms the promise has been
        // running for ~100ms > 50ms deadline; the reaper catches it.
        let (reaper_handle, stop_tx) = engine.spawn_reaper(Duration::from_millis(25));

        // Wait long enough for the reaper to have fired at least twice.
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Stop the reaper.
        let _ = stop_tx.send(());
        let _ = reaper_handle.await;

        // time_out_promise already fired the cancel signal to the task.
        // wait_all will complete quickly.
        engine.wait_all().await;

        let mut saw_timed_out = false;
        while let Ok(update) = rx.try_recv() {
            if matches!(update, StatusUpdate::TimedOut { id: tid } if tid == id) {
                saw_timed_out = true;
            }
        }
        assert!(saw_timed_out, "reaper should have forced TimedOut");
    }

    // ---- Parts 4/5 carryover tests -----------------------------------------

    #[test]
    fn submit_rejects_blank_task() {
        let err = Promise::submit(AgentId::new("researcher"), "   ").unwrap_err();
        assert_eq!(err, PromiseError::InvalidTask(InvalidTask::Empty));
    }

    #[test]
    fn track_resolves_a_completed_outcome() {
        let mut p = Promise::submit(AgentId::new("a"), "task").unwrap();
        p.start().unwrap();
        let result = track(
            &mut p,
            AgentOutcome::Completed {
                output: "done".into(),
            },
        );
        assert_eq!(result.unwrap(), "done");
        assert!(matches!(
            p.state(),
            PromiseState::Resolved { result, .. } if result == "done"
        ));
    }

    #[test]
    fn display_covers_new_states() {
        let mut p = Promise::submit(AgentId::new("a"), "task").unwrap();
        p.start().unwrap();
        p.time_out(Duration::from_secs(1)).unwrap();
        assert_eq!(p.state().to_string(), "timed out");

        let mut p2 = Promise::submit(AgentId::new("a"), "task").unwrap();
        p2.start().unwrap();
        p2.cancel().unwrap();
        assert_eq!(p2.state().to_string(), "cancelled");
    }

    // ---- Part 9: the lifecycle state machine -------------------------------

    fn running(agent: &str) -> Promise {
        let mut p = Promise::submit(AgentId::new(agent), "task").unwrap();
        p.start().unwrap();
        p
    }

    fn each_state() -> Vec<PromiseState> {
        let now = Instant::now();
        vec![
            PromiseState::Pending,
            PromiseState::Running { started_at: now },
            PromiseState::Resolved {
                result: "ok".into(),
                finished_at: now,
            },
            PromiseState::Failed {
                error: PromiseError::RateLimited {
                    retry_after_secs: 1,
                },
                finished_at: now,
            },
            PromiseState::TimedOut {
                deadline: Duration::from_secs(1),
            },
            PromiseState::Cancelled { finished_at: now },
        ]
    }

    fn each_event() -> Vec<Event> {
        let now = Instant::now();
        vec![
            Event::Start { at: now },
            Event::Finish {
                result: "ok".into(),
                at: now,
            },
            Event::Fail {
                error: PromiseError::RateLimited {
                    retry_after_secs: 1,
                },
                at: now,
            },
            Event::Expire {
                deadline: Duration::from_secs(1),
            },
            Event::Cancel { at: now },
        ]
    }

    #[test]
    fn every_state_and_event_pair_is_classified() {
        let mut legal = Vec::new();
        for state in each_state() {
            for event in each_event() {
                let (from, name) = (state.name(), event.name());
                if transition(state.clone(), event).is_ok() {
                    legal.push((from, name));
                }
            }
        }
        assert_eq!(
            legal,
            vec![
                ("pending", "start"),
                ("running", "finish"),
                ("running", "fail"),
                ("running", "expire"),
                ("running", "cancel"),
            ]
        );
    }

    #[test]
    fn terminal_states_accept_no_event() {
        for state in each_state().into_iter().skip(2) {
            for event in each_event() {
                assert!(transition(state.clone(), event).is_err());
            }
        }
    }

    #[test]
    fn bad_transition_hands_back_state_and_event() {
        let bad = transition(
            PromiseState::Pending,
            Event::Finish {
                result: "x".into(),
                at: Instant::now(),
            },
        )
        .unwrap_err();
        assert_eq!(bad.from, PromiseState::Pending);
        assert_eq!(bad.event.name(), "finish");
        assert_eq!(
            bad.to_string(),
            "illegal transition: 'finish' while pending"
        );
    }

    #[test]
    fn resolving_a_pending_promise_is_refused() {
        let mut p = Promise::submit(AgentId::new("a"), "task").unwrap();
        let err = p.resolve("early").unwrap_err();
        assert_eq!(err.from, PromiseState::Pending);
        assert_eq!(p.state(), &PromiseState::Pending);
    }

    #[test]
    fn timing_out_a_resolved_promise_keeps_the_result() {
        let mut p = running("a");
        p.resolve("kept").unwrap();
        assert!(p.time_out(Duration::from_secs(1)).is_err());
        assert!(matches!(
            p.state(),
            PromiseState::Resolved { result, .. } if result == "kept"
        ));
    }

    #[test]
    fn a_promise_cannot_start_twice() {
        let mut p = running("a");
        assert!(p.start().is_err());
        assert!(matches!(p.state(), PromiseState::Running { .. }));
    }

    #[test]
    fn illegal_transition_converts_to_a_promise_error() {
        let mut p = Promise::submit(AgentId::new("a"), "task").unwrap();
        let err: PromiseError = p.cancel().unwrap_err().into();
        assert_eq!(
            err,
            PromiseError::IllegalTransition {
                from: "pending",
                event: "cancel"
            }
        );
        assert!(!err.is_retryable());
    }

    #[test]
    fn is_overdue_true_once_the_deadline_passes() {
        let mut p = Promise::submit(AgentId::new("a"), "task")
            .unwrap()
            .with_deadline(Duration::from_millis(5));
        p.start().unwrap();
        std::thread::sleep(Duration::from_millis(20));
        assert!(p.is_overdue());
        p.resolve("done").unwrap();
        assert!(!p.is_overdue());
    }

    #[test]
    fn missing_promise_reports_not_found_not_invalid_task() {
        let mut store = PromiseStore::new();
        let id = PromiseId::new();
        let update = store.apply_outcome(id, AgentOutcome::Completed { output: "x".into() });
        assert!(matches!(
            update,
            Some(StatusUpdate::Failed { error: PromiseError::NotFound { id: missing }, .. }) if missing == id
        ));
    }

    #[test]
    fn late_timer_cannot_overwrite_a_finished_promise() {
        let mut store = PromiseStore::new();
        let mut p = running("a");
        p.resolve("kept").unwrap();
        let id = p.id();
        let (tx, _rx) = oneshot::channel();
        store.insert(p, tx);
        assert!(store.time_out_promise(id, Duration::from_secs(1)).is_none());
        assert!(matches!(
            store.get(&id).map(|p| p.state()),
            Some(PromiseState::Resolved { .. })
        ));
    }

    // ---- Part 9: newtypes --------------------------------------------------

    #[test]
    fn newtypes_wrap_and_display_their_values() {
        assert_eq!(TokenCount::new(1_200).get(), 1_200);
        assert_eq!(TokenCount::new(1_200).to_string(), "1200 tokens");
        assert_eq!(ComputeMillis::new(450).get(), 450);
        assert_eq!(ComputeMillis::new(450).to_string(), "450 ms");
        assert!(TokenCount::new(1) < TokenCount::new(2));
    }

    // ---- Part 9: typestate -------------------------------------------------

    #[test]
    fn typestate_task_walks_submitted_to_done() {
        let task = Task::new(AgentId::new("researcher"));
        let id = task.id();
        let started = Instant::now();
        let task = task.start(started);
        assert_eq!(task.started_at(), started);
        let finished = Instant::now();
        let task = task.resolve("summary ready".to_string(), finished);
        assert_eq!(task.id(), id);
        assert_eq!(task.agent().as_str(), "researcher");
        assert_eq!(task.result(), "summary ready");
        assert_eq!(task.finished_at(), finished);
    }

    // ---- Part 9: serde persistence -----------------------------------------

    fn clock() -> WallClock {
        WallClock::at(Instant::now(), 1_700_000_000_000)
    }

    #[test]
    fn stored_resolved_state_serializes_with_a_state_tag() {
        let clock = clock();
        let state = PromiseState::Resolved {
            result: "ok".into(),
            finished_at: clock.instant,
        };
        let json = serde_json::to_string(&state.to_stored(&clock)).unwrap();
        assert_eq!(
            json,
            r#"{"state":"resolved","result":"ok","finished_at":1700000000000}"#
        );
    }

    #[test]
    fn stored_state_round_trips_for_every_variant() {
        let clock = clock();
        for state in each_state() {
            let stored = state.to_stored(&clock);
            let json = serde_json::to_string(&stored).unwrap();
            let back: StoredState = serde_json::from_str(&json).unwrap();
            assert_eq!(back, stored);
        }
    }

    #[test]
    fn stored_state_maps_instants_to_wall_time() {
        let clock = clock();
        let later = clock.instant + Duration::from_millis(250);
        let state = PromiseState::Running { started_at: later };
        assert_eq!(
            state.to_stored(&clock),
            StoredState::Running {
                started_at: 1_700_000_000_250
            }
        );
    }

    #[test]
    fn a_resolved_row_without_a_result_fails_to_deserialize() {
        let row = r#"{"state":"resolved","finished_at":1700000000000}"#;
        assert!(serde_json::from_str::<StoredState>(row).is_err());
    }

    #[test]
    fn an_unknown_state_name_fails_to_deserialize() {
        let row = r#"{"state":"half_done"}"#;
        assert!(serde_json::from_str::<StoredState>(row).is_err());
    }
}
