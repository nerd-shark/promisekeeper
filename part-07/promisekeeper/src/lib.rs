//! PromiseKeeper's domain library.
//!
//! **What Part 7 adds on top of Part 6**
//!
//! Part 6 gave every spawned task its own `Promise`, so there was no shared
//! state and no lock. That was deliberate: the chapter was about async
//! mechanics, and introducing shared-mutable-state at the same time would have
//! buried the lesson. Part 7 pays off the deferred complexity.
//!
//! The real engine has one shared promise store that every in-flight task
//! reads and writes. Three things make that safe:
//!
//! 1. **[`Arc`]** (`std::sync::Arc`): shared ownership without a single owner.
//!    Several tasks can hold a clone of the same `Arc`; the pointed-to data
//!    lives until the last clone drops. No data is copied; only the reference
//!    count is incremented.
//!
//! 2. **[`RwLock`]** (`tokio::sync::RwLock`): interior mutability for
//!    concurrent tasks. Many tasks can hold a read lock at once; a write lock
//!    is exclusive. The [`PromiseStore`] sits behind one of these because the
//!    typical access pattern is many concurrent reads (status checks) with
//!    occasional writes (task completion). `tokio::sync::RwLock` is the async
//!    version: its `.write().await` and `.read().await` yield to the runtime
//!    while waiting, rather than blocking a thread the way `std::sync::RwLock`
//!    would.
//!
//! 3. **[`mpsc`]** (`tokio::sync::mpsc`): one-way message passing. Each task
//!    sends [`StatusUpdate`] messages over a channel instead of sharing read
//!    access to the store for real-time monitoring. The lock is held only while
//!    mutating the promise; the channel carries what happened to observers.
//!    `pk watch` reads from this channel without ever touching the `RwLock`.
//!
//! The lock-across-await trap flagged in Part 6 is resolved here by scoping
//! every lock guard to a plain `{}` block that ends before any `.await`.
//! Holding a `std::sync::MutexGuard` (or `RwLockWriteGuard`) across an
//! `.await` point is a compile error: those guards are `!Send`, and
//! `tokio::spawn` requires the spawned future to be `Send`. The fix is to drop
//! the guard before the await point, which is exactly what [`run_promise_task`]
//! does.
//!
//! [`Send`] and [`Sync`]: `Arc<RwLock<PromiseStore>>` is `Send + Sync` because
//! `PromiseStore` is `Send` (all its fields are `Send`). If you put a
//! `std::rc::Rc` inside `PromiseStore`, the compiler rejects the whole thing:
//! `Rc<T>: !Send`, so `PromiseStore: !Send`, so `Arc<RwLock<PromiseStore>>:
//! !Send`, so `tokio::spawn` refuses the future. The error message tells you
//! exactly which type broke the chain.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, RwLock};
use tokio::task::JoinHandle;
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Parts 2-5 carryover: identifiers, the promise, typed errors, `track`, and
// the whole reliability policy (Rng, BackoffStrategy, Jitter, RetryPolicy,
// BoundedQueue). Read Parts 2-5 for the full story; this chapter builds on
// top of these without changing them, except for two additions to
// `PromiseState` and `Promise`:
//
//   - `PromiseState::Failed(PromiseError)`: a terminal state for a promise that
//     could not be completed. Part 9 turns these transitions into a
//     compiler-enforced state machine; for now, `fail()` sets the state.
//   - `Promise::fail()`: the method that marks a promise as `Failed`.
//
// Everything else (PromiseId, AgentId, PromiseError, InvalidTask, AgentOutcome,
// track, the retry policy types) is unchanged from Part 6.
// ---------------------------------------------------------------------------

/// A typed identifier for a promise.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PromiseId(Uuid);

impl PromiseId {
    /// Mint a fresh, random promise id.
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

/// Everything that can go wrong while PromiseKeeper tries to keep a promise.
///
/// Introduced in Part 4, extended in Part 5 with `QueueFull`. Derives `Clone`
/// so it can be stored in `PromiseState::Failed` and sent over the status
/// channel without moving the original error value.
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
}

impl PromiseError {
    pub fn tool_failed(tool: impl Into<String>, reason: impl Into<String>) -> Self {
        PromiseError::ToolFailed {
            tool: tool.into(),
            reason: reason.into(),
        }
    }

    pub fn is_retryable(&self) -> bool {
        match self {
            PromiseError::AgentTimeout { .. } => true,
            PromiseError::RateLimited { .. } => true,
            PromiseError::ToolFailed { .. } => true,
            PromiseError::InvalidTask(_) => false,
            PromiseError::QueueFull { .. } => false,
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
/// Part 7 adds `Failed`: a terminal state for a promise the engine could not
/// complete. Part 9 turns all four states and the transitions between them into
/// a compiler-enforced state machine where invalid transitions (for example,
/// `Pending` directly to `Resolved`) are type errors, not runtime panics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromiseState {
    Pending,
    Running,
    Resolved(String),
    /// Part 7: a terminal failure state. The engine sets this when `track`
    /// returns a `PromiseError` that is not being retried. Part 9 gives this
    /// proper transition guards.
    Failed(PromiseError),
}

impl fmt::Display for PromiseState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PromiseState::Pending => write!(f, "pending"),
            PromiseState::Running => write!(f, "running"),
            PromiseState::Resolved(result) => write!(f, "resolved: {result}"),
            PromiseState::Failed(err) => write!(f, "failed: {err}"),
        }
    }
}

/// An agent task the engine is tracking.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Promise {
    id: PromiseId,
    agent: AgentId,
    task: String,
    state: PromiseState,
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
        })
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

    pub fn start(&mut self) -> &mut Self {
        self.state = PromiseState::Running;
        self
    }

    pub fn resolve(&mut self, result: impl Into<String>) {
        self.state = PromiseState::Resolved(result.into());
    }

    /// Part 7: mark the promise as permanently failed.
    ///
    /// Called by the engine when `track` returns a `PromiseError` that will
    /// not be retried. The error is stored in the promise so a `pk status`
    /// query (Part 11) can report why the promise failed without touching the
    /// channel.
    pub fn fail(&mut self, error: PromiseError) {
        self.state = PromiseState::Failed(error);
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
///
/// On the happy path (`Completed`), marks the promise resolved and returns the
/// output. On every failure path, returns a typed `PromiseError`. Does not
/// retry and does not mark the promise as `Failed`; the engine decides whether
/// to retry and calls `Promise::fail` when it does not.
pub fn track(promise: &mut Promise, outcome: AgentOutcome) -> Result<String, PromiseError> {
    match outcome {
        AgentOutcome::Completed { output } => {
            promise.resolve(output.clone());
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
// Part 5 carryover: the reliability policy. Unchanged.
// ---------------------------------------------------------------------------

use std::collections::VecDeque;

/// A small, seedable PRNG for jitter (SplitMix64).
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
                let is_last = attempt + 1 >= attempts;
                if is_last {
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

/// A fixed-capacity FIFO queue for pending promises.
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
// Part 6 carryover: the async agent task and the async retry driver.
// Unchanged from Part 6.
// ---------------------------------------------------------------------------

/// A simulated agent task: a think-time and a canned outcome.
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

/// Run one simulated agent turn against a promise, asynchronously.
///
/// Returns the agent's output on success, or a typed [`PromiseError`] on
/// failure. Callers that need retry semantics wrap this in
/// [`run_with_retry_async`]; the engine uses it directly (the full retry layer
/// arrives in a later part).
pub async fn run_agent_task(
    promise: &mut Promise,
    task: AgentTask,
) -> Result<String, PromiseError> {
    promise.start();
    tokio::time::sleep(task.think_time).await;
    track(promise, task.outcome)
}

/// Drive an async operation under a [`RetryPolicy`].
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
        match operation(attempt).await {
            Ok(value) => return Ok(value),
            Err(err) => {
                if !err.is_retryable() {
                    return Err(err);
                }
                let is_last = attempt + 1 >= attempts;
                if is_last {
                    return Err(err);
                }
                let server_hint = err.server_retry_after();
                let delay = policy.delay_before(attempt + 1, server_hint, rng);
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
// Part 7: the concurrent engine.
//
// Three new pieces:
//
//   1. `StatusUpdate`: the message type for the mpsc channel. Each spawned
//      task sends one `Started`, then either one `Completed` or one `Failed`.
//      Observers (the `pk watch` command) read from the receiver without ever
//      touching the store.
//
//   2. `PromiseStore`: the shared registry. A plain `HashMap` wrapped in
//      `Arc<RwLock<>>` by the engine. `Arc` gives shared ownership; `RwLock`
//      gives exclusive write access with concurrent reads.
//
//   3. `Engine`: holds the `Arc<RwLock<PromiseStore>>`, the status sender,
//      and the `JoinHandle` for every spawned task. `submit` inserts a promise
//      and spawns a task; `wait_all` awaits every handle (and dropping `self`
//      closes the channel by dropping the last engine-held `Sender` clone).
//
// The key design rule: every lock guard is scoped to a `{}` block that
// contains no `.await`. The guide form is in `run_promise_task`:
//
//     let agent = {
//         let mut guard = store.write().await;    // acquire
//         let agent = guard.get_mut(&id)?.agent().clone();
//         agent                                   // return value from block
//     };                                          // guard drops HERE
//     // No lock held across the .await below.
//     tokio::time::sleep(task.think_time).await;
//
// If you hold a `std::sync::MutexGuard` across an `.await` instead, the
// compiler rejects it: `MutexGuard<PromiseStore>: !Send`, and `tokio::spawn`
// requires `F: Future + Send`. The error message names the offending type.
// ---------------------------------------------------------------------------

/// A message sent over the status channel when a promise changes state.
///
/// Each spawned task sends three messages at most: one `Started`, then one
/// terminal (`Completed` or `Failed`). The receiver loop in `pk watch` reads
/// these without acquiring a lock.
#[derive(Debug, Clone)]
pub enum StatusUpdate {
    /// The engine has accepted the promise and started the agent task.
    Started { id: PromiseId, agent: AgentId },
    /// The agent task finished and the promise is resolved.
    Completed { id: PromiseId, result: String },
    /// The agent task failed and the promise is marked `Failed`.
    Failed { id: PromiseId, error: PromiseError },
}

/// The shared promise registry.
///
/// A plain `HashMap` that the engine wraps in `Arc<RwLock<>>`. Not public
/// construction: callers go through [`Engine::new`], which puts the store
/// behind the Arc and the RwLock.
#[derive(Debug, Default)]
pub struct PromiseStore {
    promises: HashMap<PromiseId, Promise>,
}

impl PromiseStore {
    fn new() -> Self {
        Self::default()
    }

    fn insert(&mut self, promise: Promise) -> PromiseId {
        let id = promise.id();
        self.promises.insert(id, promise);
        id
    }

    fn get_mut(&mut self, id: &PromiseId) -> Option<&mut Promise> {
        self.promises.get_mut(id)
    }

    /// Read a promise's current state. Used by `pk status` (Part 11) and the
    /// tests below that query state after all tasks have finished.
    pub fn get(&self, id: &PromiseId) -> Option<&Promise> {
        self.promises.get(id)
    }

    /// How many promises the store currently holds.
    pub fn len(&self) -> usize {
        self.promises.len()
    }

    /// Whether the store is empty.
    pub fn is_empty(&self) -> bool {
        self.promises.is_empty()
    }
}

/// A cloneable handle to the shared promise store.
///
/// `Arc<RwLock<PromiseStore>>` written once. Cloning this is cheap: it
/// increments a reference count, not the store's data. `Send + Sync` because
/// `PromiseStore` is `Send` (all its fields are `Send`).
pub type SharedStore = Arc<RwLock<PromiseStore>>;

/// Drive one promise to completion as a spawned task.
///
/// This function is the heart of Part 7. The design rule it embodies:
/// **never hold a lock guard across an `.await`**. Each lock acquisition is
/// scoped to a `{}` block; the guard drops before the next yield point.
///
/// The function is not `pub`: it is an implementation detail of [`Engine`].
/// Making it private keeps the public API clean and ensures it is only ever
/// called through `Engine::submit`, which inserts the promise into the store
/// before spawning.
async fn run_promise_task(
    id: PromiseId,
    task: AgentTask,
    store: SharedStore,
    status_tx: mpsc::Sender<StatusUpdate>,
) {
    // Step 1: mark the promise Running and capture the agent id for the status
    // message. The write lock is acquired, used, and dropped before any await.
    let agent = {
        let mut guard = store.write().await;
        match guard.get_mut(&id) {
            Some(p) => {
                p.start();
                p.agent().clone()
            }
            None => return, // promise was removed from the store (shouldn't happen)
        }
    }; // write lock drops here — no lock held across the await below

    // Step 2: report that the task has started. The channel send is itself an
    // await, but we are holding no lock at this point.
    let _ = status_tx.send(StatusUpdate::Started { id, agent }).await;

    // Step 3: simulated agent work. No lock held while the timer runs.
    // In a real engine this would be an HTTP call to a model API; the promise
    // store is free for other tasks to read and write while we wait.
    tokio::time::sleep(task.think_time).await;

    // Step 4: apply the outcome. Acquire the write lock, update the promise,
    // drop the lock, then send the terminal status update.
    let update = {
        let mut guard = store.write().await;
        match guard.get_mut(&id) {
            Some(p) => match track(p, task.outcome) {
                Ok(result) => StatusUpdate::Completed { id, result },
                Err(err) => {
                    // `track` returned an error and left the promise in
                    // `Running` state; `fail` moves it to `Failed`.
                    p.fail(err.clone());
                    StatusUpdate::Failed { id, error: err }
                }
            },
            None => return,
        }
    }; // write lock drops here — no lock held across the channel send below

    let _ = status_tx.send(update).await;
}

/// The concurrent promise engine.
///
/// Holds a [`SharedStore`] shared across all spawned tasks, the sender half of
/// the status channel, and the [`JoinHandle`] for every task it has spawned.
///
/// Build one with [`Engine::new`], which also returns the receiver half of the
/// status channel. Submit promises with [`Engine::submit`]. When done
/// submitting, call [`Engine::wait_all`]: it awaits every handle and then drops
/// `self`, which drops the engine's copy of the sender. Once all spawned tasks
/// have also dropped their sender clones (they do so when they finish), the
/// channel closes and `rx.recv()` returns `None` in the watcher task.
pub struct Engine {
    store: SharedStore,
    status_tx: mpsc::Sender<StatusUpdate>,
    handles: Vec<JoinHandle<()>>,
}

impl Engine {
    /// Create a new engine.
    ///
    /// Returns the engine and the receiver end of the status channel. The
    /// `channel_capacity` controls how many status updates can be buffered;
    /// set it to at least `expected_promise_count * 2` (one `Started` plus one
    /// terminal per promise) to avoid back-pressure on the task side.
    pub fn new(channel_capacity: usize) -> (Self, mpsc::Receiver<StatusUpdate>) {
        let (tx, rx) = mpsc::channel(channel_capacity);
        let engine = Engine {
            store: Arc::new(RwLock::new(PromiseStore::new())),
            status_tx: tx,
            handles: Vec::new(),
        };
        (engine, rx)
    }

    /// Submit a promise to the engine.
    ///
    /// Inserts the promise into the shared store, then spawns a task that
    /// drives it through `Running` to either `Resolved` or `Failed`. Returns
    /// the promise's id so the caller can track it.
    ///
    /// `Arc::clone(&self.store)` increments the reference count; it does not
    /// copy the store's data. The spawned task holds one clone; the engine
    /// holds the original. Both point at the same allocation.
    pub async fn submit(&mut self, promise: Promise, task: AgentTask) -> PromiseId {
        let id = promise.id();

        // Insert into the shared store before spawning. The write lock is
        // scoped to this block; it drops before `tokio::spawn` below.
        {
            let mut guard = self.store.write().await;
            guard.insert(promise);
        }

        let store = Arc::clone(&self.store);
        let tx = self.status_tx.clone();
        let handle = tokio::spawn(run_promise_task(id, task, store, tx));
        self.handles.push(handle);
        id
    }

    /// Wait for all spawned tasks to complete.
    ///
    /// Consumes `self`. Dropping `self` closes the engine's copy of the
    /// status sender; combined with every task dropping its own clone on
    /// completion, this causes `rx.recv()` to return `None` after the last
    /// update is drained.
    pub async fn wait_all(self) {
        for handle in self.handles {
            let _ = handle.await;
        }
        // `self.status_tx` drops here when `self` is consumed at end of scope.
    }

    /// A cloned handle to the shared promise store.
    ///
    /// Pass this to any task or component that needs read access to promise
    /// states without going through the channel. `Arc::clone` is cheap.
    pub fn store(&self) -> SharedStore {
        Arc::clone(&self.store)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // ---- Parts 4/5 carryover -----------------------------------------------

    #[test]
    fn a_new_promise_starts_pending() {
        let p = Promise::submit(AgentId::new("researcher"), "summarize the filings").unwrap();
        assert_eq!(p.state(), &PromiseState::Pending);
        assert_eq!(p.agent().as_str(), "researcher");
    }

    #[test]
    fn submit_rejects_a_blank_task() {
        let err = Promise::submit(AgentId::new("researcher"), "   ").unwrap_err();
        assert_eq!(err, PromiseError::InvalidTask(InvalidTask::Empty));
    }

    #[test]
    fn track_resolves_a_completed_outcome() {
        let mut p = Promise::submit(AgentId::new("a"), "task").unwrap();
        p.start();
        let result = track(
            &mut p,
            AgentOutcome::Completed {
                output: "done".into(),
            },
        );
        assert_eq!(result.unwrap(), "done");
        assert_eq!(p.state(), &PromiseState::Resolved("done".into()));
    }

    #[test]
    fn track_returns_a_typed_error_for_timeout() {
        let mut p = Promise::submit(AgentId::new("slowpoke"), "task").unwrap();
        p.start();
        let err = track(&mut p, AgentOutcome::TimedOut { waited_secs: 30 }).unwrap_err();
        assert!(matches!(
            err,
            PromiseError::AgentTimeout {
                waited_secs: 30,
                ..
            }
        ));
        // The promise stays Running; `fail` is the caller's responsibility.
        assert_eq!(p.state(), &PromiseState::Running);
    }

    // ---- Part 7: Failed state ----------------------------------------------

    #[test]
    fn fail_marks_a_promise_failed() {
        let mut p = Promise::submit(AgentId::new("a"), "task").unwrap();
        p.start();
        let err = PromiseError::AgentTimeout {
            agent: AgentId::new("a"),
            waited_secs: 30,
        };
        p.fail(err.clone());
        assert_eq!(p.state(), &PromiseState::Failed(err));
    }

    #[test]
    fn failed_state_displays_the_error() {
        let mut p = Promise::submit(AgentId::new("a"), "task").unwrap();
        p.start();
        p.fail(PromiseError::RateLimited {
            retry_after_secs: 5,
        });
        let display = format!("{}", p.state());
        assert!(display.starts_with("failed:"));
        assert!(display.contains("retry after 5s"));
    }

    // ---- Part 7: PromiseStore ----------------------------------------------

    #[test]
    fn store_insert_and_get() {
        let mut store = PromiseStore::new();
        let p = Promise::submit(AgentId::new("a"), "task").unwrap();
        let id = p.id();
        store.insert(p);
        assert_eq!(store.len(), 1);
        assert!(store.get(&id).is_some());
    }

    // ---- Part 7: Engine ----------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn engine_resolves_a_single_promise() {
        let (mut engine, mut rx) = Engine::new(4);

        let promise = Promise::submit(AgentId::new("researcher"), "summarize").unwrap();
        let id = engine
            .submit(
                promise,
                AgentTask::completing(Duration::from_millis(10), "summary ready"),
            )
            .await;

        engine.wait_all().await;

        // The channel should carry Started then Completed.
        let started = rx.recv().await.expect("expected a Started update");
        assert!(matches!(started, StatusUpdate::Started { id: got_id, .. } if got_id == id));

        let completed = rx.recv().await.expect("expected a Completed update");
        assert!(matches!(
            completed,
            StatusUpdate::Completed { id: got_id, .. } if got_id == id
        ));

        // Channel is now closed (all senders dropped).
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn engine_records_a_failed_promise_in_the_store() {
        let (mut engine, mut rx) = Engine::new(4);

        let promise = Promise::submit(AgentId::new("slowpoke"), "task").unwrap();
        let id = engine
            .submit(
                promise,
                AgentTask::timing_out(Duration::from_millis(10), 30),
            )
            .await;

        let store = engine.store(); // clone the Arc before consuming the engine
        engine.wait_all().await;

        // Drain the channel.
        while rx.recv().await.is_some() {}

        // The store should show the promise as Failed.
        let guard = store.read().await;
        let p = guard.get(&id).expect("promise in store");
        assert!(matches!(p.state(), PromiseState::Failed(_)));
    }

    #[tokio::test(start_paused = true)]
    async fn engine_handles_many_concurrent_promises() {
        let count = 8;
        let (mut engine, mut rx) = Engine::new(count * 4);

        let mut submitted_ids = Vec::new();
        for n in 1..=count {
            let p = Promise::submit(AgentId::new("worker"), format!("task #{n}")).unwrap();
            let id = engine
                .submit(
                    p,
                    AgentTask::completing(
                        Duration::from_millis(10 * n as u64),
                        format!("result #{n}"),
                    ),
                )
                .await;
            submitted_ids.push(id);
        }

        engine.wait_all().await;

        // Count updates: one Started + one Completed per promise.
        let mut started = 0usize;
        let mut completed = 0usize;
        while let Some(update) = rx.recv().await {
            match update {
                StatusUpdate::Started { .. } => started += 1,
                StatusUpdate::Completed { .. } => completed += 1,
                StatusUpdate::Failed { .. } => panic!("unexpected failure"),
            }
        }
        assert_eq!(started, count);
        assert_eq!(completed, count);
    }

    // ---- Part 6 carryover (async task and retry) ---------------------------

    #[tokio::test(start_paused = true)]
    async fn a_future_is_lazy_until_awaited() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let started = AtomicBool::new(false);
        let mut promise = Promise::submit(AgentId::new("a"), "t").unwrap();
        let fut = async {
            started.store(true, Ordering::SeqCst);
            run_agent_task(
                &mut promise,
                AgentTask::completing(Duration::from_secs(1), "done"),
            )
            .await
        };
        assert!(!started.load(Ordering::SeqCst));
        let _ = fut.await;
        assert!(started.load(Ordering::SeqCst));
    }

    #[tokio::test(start_paused = true)]
    async fn run_agent_task_resolves_the_promise() {
        let mut p = Promise::submit(AgentId::new("a"), "t").unwrap();
        let result = run_agent_task(
            &mut p,
            AgentTask::completing(Duration::from_millis(1), "ok"),
        )
        .await
        .unwrap();
        assert_eq!(result, "ok");
        assert_eq!(p.state(), &PromiseState::Resolved("ok".into()));
    }

    #[tokio::test(start_paused = true)]
    async fn retry_async_recovers_on_third_attempt() {
        let policy = RetryPolicy {
            max_attempts: 3,
            backoff: BackoffStrategy::Fixed {
                delay: Duration::from_millis(1),
            },
            jitter: Jitter::None,
        };
        let mut rng = Rng::new(42);
        let mut attempts = 0u32;
        let result = run_with_retry_async(&policy, &mut rng, |_| {
            attempts += 1;
            let attempt = attempts;
            async move {
                if attempt < 3 {
                    Err(PromiseError::RateLimited {
                        retry_after_secs: 0,
                    })
                } else {
                    Ok("ok".to_string())
                }
            }
        })
        .await;
        assert_eq!(result.unwrap(), "ok");
        assert_eq!(attempts, 3);
    }
}
