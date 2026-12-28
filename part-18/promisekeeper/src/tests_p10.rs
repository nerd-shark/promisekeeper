//! Part 10 tests: engine unit tests, `proptest` properties over the lifecycle,
//! `mockall` agents, and paused-time async tests.
//!
//! This is a child module of the crate root, so it can call the private
//! `PromiseStore` helpers (`apply_outcome`, `time_out_promise`, ...) directly.

use super::*;
// proptest's prelude exports a trait named Rng; name ours explicitly.
use super::Rng;
use mockall::Sequence;
use proptest::collection::vec;
use proptest::prelude::*;

fn promise() -> Promise {
    Promise::submit(AgentId::new("researcher"), "summarize the 10-K").unwrap()
}

fn no_jitter_policy(max_attempts: u32) -> RetryPolicy {
    RetryPolicy {
        max_attempts,
        backoff: BackoffStrategy::Fixed {
            delay: Duration::from_secs(1),
        },
        jitter: Jitter::None,
    }
}

// ---- Unit tests: the engine's transitions and cleanup ----------------------

#[tokio::test(start_paused = true)]
async fn resolved_promise_leaves_no_cancel_token_behind() {
    let (mut engine, _rx) = Engine::new(16);
    let id = engine
        .submit(
            promise(),
            AgentTask::completing(Duration::from_millis(50), "done"),
        )
        .await;
    let store = engine.store();
    engine.wait_all().await;

    let mut guard = store.write().await;
    assert!(matches!(
        guard.get(&id).unwrap().state(),
        PromiseState::Resolved { .. }
    ));
    assert!(guard.take_cancel_tx(&id).is_none(), "token must be freed");
}

#[tokio::test(start_paused = true)]
async fn tool_error_rejects_the_promise_and_frees_the_token() {
    let (mut engine, mut rx) = Engine::new(16);
    let task = AgentTask {
        think_time: Duration::from_millis(50),
        outcome: AgentOutcome::ToolError {
            tool: "browser".into(),
            reason: "403".into(),
        },
    };
    let id = engine.submit(promise(), task).await;
    let store = engine.store();
    engine.wait_all().await;

    let mut updates = Vec::new();
    while let Ok(update) = rx.try_recv() {
        updates.push(update);
    }
    assert!(matches!(updates.last(), Some(StatusUpdate::Failed { .. })));

    let mut guard = store.write().await;
    assert!(matches!(
        guard.get(&id).unwrap().state(),
        PromiseState::Failed { .. }
    ));
    assert!(guard.take_cancel_tx(&id).is_none());
}

#[tokio::test(start_paused = true)]
async fn timed_out_promise_frees_the_token_without_waiting_for_the_agent() {
    let (mut engine, _rx) = Engine::new(16);
    let started = tokio::time::Instant::now();
    let id = engine
        .submit_with_deadline(
            promise(),
            AgentTask::completing(Duration::from_secs(3600), "never"),
            Duration::from_millis(500),
        )
        .await;
    let store = engine.store();
    engine.wait_all().await;

    // An hour of agent time passed in virtual time; the deadline cut it at 500ms.
    assert_eq!(started.elapsed(), Duration::from_millis(500));
    let mut guard = store.write().await;
    assert!(matches!(
        guard.get(&id).unwrap().state(),
        PromiseState::TimedOut { .. }
    ));
    assert!(guard.take_cancel_tx(&id).is_none());
}

// ---- mockall: scripted agents ----------------------------------------------

#[tokio::test(start_paused = true)]
async fn retries_twice_on_rate_limit_then_succeeds() {
    let mut agent = MockAgent::new();
    let mut seq = Sequence::new();
    agent
        .expect_run()
        .times(2)
        .in_sequence(&mut seq)
        .returning(|_| {
            Err(PromiseError::RateLimited {
                retry_after_secs: 2,
            })
        });
    agent
        .expect_run()
        .times(1)
        .in_sequence(&mut seq)
        .returning(|_| Ok("summary".to_string()));

    let started = tokio::time::Instant::now();
    let mut p = promise();
    let mut rng = Rng::new(7);
    let result = drive_promise(&mut p, &agent, &no_jitter_policy(3), &mut rng).await;

    assert_eq!(result, Ok("summary".to_string()));
    assert!(matches!(p.state(), PromiseState::Resolved { .. }));
    // The server asked for 2s twice; paused time makes that exact and instant.
    assert_eq!(started.elapsed(), Duration::from_secs(4));
}

#[tokio::test(start_paused = true)]
async fn a_non_retryable_error_is_tried_once() {
    let mut agent = MockAgent::new();
    agent
        .expect_run()
        .times(1)
        .returning(|_| Err(PromiseError::InvalidTask(InvalidTask::Empty)));

    let mut p = promise();
    let mut rng = Rng::new(7);
    let result = drive_promise(&mut p, &agent, &no_jitter_policy(5), &mut rng).await;

    assert!(matches!(result, Err(PromiseError::InvalidTask(_))));
    assert!(matches!(p.state(), PromiseState::Failed { .. }));
}

#[tokio::test(start_paused = true)]
async fn retry_budget_is_spent_then_the_promise_fails() {
    let mut agent = MockAgent::new();
    agent.expect_run().times(3).returning(|_| {
        Err(PromiseError::AgentTimeout {
            agent: AgentId::new("researcher"),
            waited_secs: 30,
        })
    });

    let mut p = promise();
    let mut rng = Rng::new(7);
    let result = drive_promise(&mut p, &agent, &no_jitter_policy(3), &mut rng).await;

    assert!(matches!(result, Err(PromiseError::AgentTimeout { .. })));
    match p.state() {
        PromiseState::Failed { error, .. } => {
            assert!(matches!(error, PromiseError::AgentTimeout { .. }))
        }
        other => panic!("expected Failed, got {other:?}"),
    }
}

// ---- proptest: properties over the lifecycle -------------------------------

/// Calls on a single `Promise`, in any order, legal or not.
#[derive(Debug, Clone)]
enum PromiseOp {
    Start,
    Resolve,
    Fail,
    TimeOut,
    Cancel,
}

fn promise_op() -> impl Strategy<Value = PromiseOp> {
    prop_oneof![
        Just(PromiseOp::Start),
        Just(PromiseOp::Resolve),
        Just(PromiseOp::Fail),
        Just(PromiseOp::TimeOut),
        Just(PromiseOp::Cancel),
    ]
}

fn run_op(p: &mut Promise, op: &PromiseOp) -> Result<(), Box<BadTransition>> {
    match op {
        PromiseOp::Start => p.start(),
        PromiseOp::Resolve => p.resolve("out"),
        PromiseOp::Fail => p.fail(PromiseError::RateLimited {
            retry_after_secs: 1,
        }),
        PromiseOp::TimeOut => p.time_out(Duration::from_secs(1)),
        PromiseOp::Cancel => p.cancel(),
    }
}

fn is_terminal(state: &PromiseState) -> bool {
    !matches!(state, PromiseState::Pending | PromiseState::Running { .. })
}

/// What an agent can report back, minus the payloads that do not matter here.
#[derive(Debug, Clone)]
enum Kind {
    Completed,
    ToolError,
    TimedOut,
    RateLimited,
}

impl Kind {
    fn outcome(&self) -> AgentOutcome {
        match self {
            Kind::Completed => AgentOutcome::Completed {
                output: "out".into(),
            },
            Kind::ToolError => AgentOutcome::ToolError {
                tool: "browser".into(),
                reason: "403".into(),
            },
            Kind::TimedOut => AgentOutcome::TimedOut { waited_secs: 30 },
            Kind::RateLimited => AgentOutcome::RateLimited {
                retry_after_secs: 2,
            },
        }
    }
}

/// Things that can land on a running promise inside the engine: the agent
/// finishing, the deadline firing, or a cancel.
#[derive(Debug, Clone)]
enum EngineOp {
    Outcome(Kind),
    Expire,
    Cancel,
}

fn engine_op() -> impl Strategy<Value = EngineOp> {
    let kind = prop_oneof![
        Just(Kind::Completed),
        Just(Kind::ToolError),
        Just(Kind::TimedOut),
        Just(Kind::RateLimited),
    ];
    prop_oneof![
        kind.prop_map(EngineOp::Outcome),
        Just(EngineOp::Expire),
        Just(EngineOp::Cancel),
    ]
}

fn running_store() -> (PromiseStore, PromiseId) {
    let mut store = PromiseStore::new();
    let p = promise();
    let id = p.id();
    let (cancel_tx, _cancel_rx) = oneshot::channel();
    store.insert(p, cancel_tx);
    store.get_mut(&id).unwrap().start().unwrap();
    (store, id)
}

fn apply_engine_op(store: &mut PromiseStore, id: PromiseId, op: &EngineOp) -> Option<StatusUpdate> {
    match op {
        EngineOp::Outcome(kind) => store.apply_outcome(id, kind.outcome()),
        EngineOp::Expire => store.time_out_promise(id, Duration::from_secs(1)),
        EngineOp::Cancel => store.cancel_promise(id),
    }
}

fn update_describes(update: &StatusUpdate, state: &PromiseState) -> bool {
    match (update, state) {
        (StatusUpdate::Completed { result, .. }, PromiseState::Resolved { result: r, .. }) => {
            result == r
        }
        (StatusUpdate::Failed { .. }, PromiseState::Failed { .. }) => true,
        (StatusUpdate::TimedOut { .. }, PromiseState::TimedOut { .. }) => true,
        (StatusUpdate::Cancelled { .. }, PromiseState::Cancelled { .. }) => true,
        _ => false,
    }
}

proptest! {
    /// Invariant 1: a terminal state never changes, and a refused event leaves
    /// the promise exactly as it was.
    #[test]
    fn terminal_states_are_final(ops in vec(promise_op(), 0..12)) {
        let mut p = promise();
        for op in &ops {
            let before = p.state().clone();
            let result = run_op(&mut p, op);
            if is_terminal(&before) {
                prop_assert!(result.is_err(), "{op:?} accepted in {before:?}");
            }
            if result.is_err() {
                prop_assert_eq!(p.state(), &before);
            }
        }
    }

    /// Invariant 2: however the agent, the deadline and a cancel race, a running
    /// promise produces exactly one status update, that update matches the
    /// state in the store, and the cancel token is gone.
    #[test]
    fn a_promise_reports_exactly_one_final_update(ops in vec(engine_op(), 1..8)) {
        let (mut store, id) = running_store();
        let mut updates = Vec::new();
        for op in &ops {
            if let Some(update) = apply_engine_op(&mut store, id, op) {
                updates.push(update);
            }
        }
        prop_assert_eq!(updates.len(), 1, "updates: {:?}", updates);
        prop_assert!(update_describes(&updates[0], store.get(&id).unwrap().state()));
        prop_assert!(store.take_cancel_tx(&id).is_none());
    }
}
