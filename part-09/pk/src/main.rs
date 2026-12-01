//! `pk`: the PromiseKeeper CLI, Part 8 — timeouts and cancellation.
//!
//! Part 9 changes nothing in the commands: the lifecycle state machine lives in
//! the library, and the only edit here is handling the `Result` that `start` and
//! `resolve` now return.
//!
//! New commands in this chapter:
//!
//! - `deadline`: submits promises with a per-task deadline via
//!   `Engine::submit_with_deadline`. Tasks whose think-time exceeds the
//!   deadline are killed by the `select!` timer branch and show up as
//!   `TimedOut` on the status channel.
//!
//! - `reaper`: submits slow promises WITHOUT a per-task deadline; the deadline
//!   lives only on the promise struct (set via `Promise::with_deadline`). A
//!   reaper task scans every interval and forces overdue promises to `TimedOut`.
//!   This demonstrates the safety-net path rather than the select! path.
//!
//! - `cancel`: submits a single slow promise, waits briefly, then sends an
//!   explicit cancellation signal via `Engine::cancel`. Demonstrates
//!   cooperative cancellation via the oneshot channel.
//!
//! The original commands (`submit`, `batch`, `concurrent`, `watch`) carry over
//! from Part 7 and are updated only where the Engine API changed (submit now
//! takes an optional deadline).

use std::time::Duration;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use promisekeeper::{
    run_agent_task, run_with_retry_async, AgentId, AgentOutcome, AgentTask, BackoffStrategy,
    BoundedQueue, Engine, Jitter, Promise, PromiseError, RetryPolicy, Rng, StatusUpdate,
};

#[derive(Parser)]
#[command(
    name = "pk",
    version,
    about = "PromiseKeeper: track what your agents promised to do"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Submit one task and await the result (Part 6 carry-over).
    Submit {
        #[arg(long)]
        agent: String,
        #[arg(long)]
        task: String,
        #[arg(long, default_value_t = 200)]
        think_ms: u64,
        #[arg(long)]
        fail_times: Option<u32>,
    },

    /// Submit tasks into a bounded queue to demonstrate backpressure.
    Batch {
        #[arg(long, default_value = "researcher")]
        agent: String,
        #[arg(long)]
        count: usize,
        #[arg(long)]
        capacity: usize,
    },

    /// Spawn tasks concurrently with per-task promise ownership (Part 6 demo).
    Concurrent {
        #[arg(long, default_value = "researcher")]
        agent: String,
        #[arg(long, default_value_t = 4)]
        count: usize,
        #[arg(long, default_value_t = 100)]
        base_ms: u64,
    },

    /// Watch the concurrent engine — shared store, live status (Part 7 demo).
    Watch {
        #[arg(long, default_value = "researcher")]
        agent: String,
        #[arg(long, default_value_t = 10)]
        count: usize,
        #[arg(long, default_value_t = 50)]
        base_ms: u64,
    },

    /// Part 8: submit promises with per-task deadlines. Some tasks will
    /// complete; others will be killed by the select! timer branch and show
    /// up as TimedOut. Demonstrates tokio::select! in action.
    Deadline {
        /// All promises are assigned to this agent.
        #[arg(long, default_value = "researcher")]
        agent: String,
        /// How many promises to submit.
        #[arg(long, default_value_t = 6)]
        count: usize,
        /// Base think-time in ms. Promise n thinks for base_ms * n, so later
        /// promises are slower and more likely to exceed the deadline.
        #[arg(long, default_value_t = 150)]
        base_ms: u64,
        /// Deadline in ms. Promises whose think-time exceeds this time out.
        #[arg(long, default_value_t = 500)]
        deadline_ms: u64,
    },

    /// Part 8: submit slow promises without per-task deadlines and let the
    /// reaper task force them to TimedOut. Demonstrates the external safety-net
    /// path rather than the per-task select! path.
    Reaper {
        #[arg(long, default_value = "researcher")]
        agent: String,
        /// How many promises to submit.
        #[arg(long, default_value_t = 4)]
        count: usize,
        /// How long each task takes (all the same, all slow).
        #[arg(long, default_value_t = 2000)]
        think_ms: u64,
        /// The deadline stored on the promise (not enforced by the task itself).
        #[arg(long, default_value_t = 400)]
        deadline_ms: u64,
        /// How often the reaper scans for overdue promises.
        #[arg(long, default_value_t = 100)]
        reaper_interval_ms: u64,
    },

    /// Part 8: submit one slow promise then immediately cancel it via
    /// Engine::cancel. Demonstrates cooperative cancellation.
    Cancel {
        #[arg(long, default_value = "researcher")]
        agent: String,
        /// How long the task would take if not cancelled.
        #[arg(long, default_value_t = 5000)]
        think_ms: u64,
        /// How long to wait before sending the cancel signal.
        #[arg(long, default_value_t = 100)]
        wait_ms: u64,
    },
}

fn demo_policy() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 3,
        backoff: BackoffStrategy::exponential(
            Duration::from_millis(40),
            Duration::from_millis(500),
        ),
        jitter: Jitter::Full,
    }
}

fn clock_seed() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Carry-over commands from Parts 6-7
// ---------------------------------------------------------------------------

async fn submit(agent: &str, task: String, think_ms: u64, fail_times: Option<u32>) -> Result<()> {
    let mut promise = Promise::submit(AgentId::new(agent), task)
        .with_context(|| format!("submitting a task to agent '{agent}'"))?;

    println!("submitted: {}", promise.id());
    println!("  agent: {}", promise.agent());
    println!("  task:  {}", promise.task());
    println!("  state: {}", promise.state());

    let think_time = Duration::from_millis(think_ms);

    match fail_times {
        Some(n) => {
            let policy = demo_policy();
            let mut rng = Rng::new(clock_seed());
            let agent_id = promise.agent().clone();

            let output = run_with_retry_async(&policy, &mut rng, |attempt| {
                let outcome = if attempt < n {
                    AgentOutcome::TimedOut { waited_secs: 30 }
                } else {
                    AgentOutcome::Completed {
                        output: "summary ready".to_string(),
                    }
                };
                let task = AgentTask {
                    think_time,
                    outcome,
                };
                let agent_id = agent_id.clone();
                async move {
                    let mut attempt_promise =
                        Promise::submit(agent_id, "retry attempt").expect("non-empty task text");
                    print!("  attempt {}: ", attempt + 1);
                    let result = run_agent_task(&mut attempt_promise, task).await;
                    match &result {
                        Ok(_) => println!("resolved"),
                        Err(err) => println!("{err}"),
                    }
                    result
                }
            })
            .await
            .with_context(|| format!("tracking promise {} with retries", promise.id()))?;

            promise
                .start()
                .with_context(|| format!("starting promise {}", promise.id()))?;
            promise
                .resolve(output.clone())
                .with_context(|| format!("resolving promise {}", promise.id()))?;
            println!("  state: {}", promise.state());
            println!("  result: {output}");
        }
        None => {
            let task = AgentTask::completing(think_time, "summary ready");
            let output = run_agent_task(&mut promise, task)
                .await
                .with_context(|| format!("tracking promise {}", promise.id()))?;
            println!("  state: {}", promise.state());
            println!("  result: {output}");
        }
    }

    Ok(())
}

fn submit_batch(agent: &str, count: usize, capacity: usize) -> Result<()> {
    let mut queue = BoundedQueue::new(capacity);
    println!("queue capacity: {capacity}");

    let mut accepted = 0usize;
    let mut refused = 0usize;

    for n in 1..=count {
        let promise = Promise::submit(AgentId::new(agent), format!("batch task #{n}"))
            .with_context(|| format!("building batch task #{n}"))?;
        match queue.enqueue(promise) {
            Ok(id) => {
                accepted += 1;
                println!("  task #{n}: queued {id}");
            }
            Err(err @ PromiseError::QueueFull { .. }) => {
                refused += 1;
                println!("  task #{n}: refused ({err})");
            }
            Err(other) => return Err(other).with_context(|| format!("queuing task #{n}")),
        }
    }

    println!(
        "accepted: {accepted}, refused: {refused}, queued now: {}",
        queue.len()
    );
    Ok(())
}

async fn run_concurrent(agent: &str, count: usize, base_ms: u64) -> Result<()> {
    println!("spawning {count} agent tasks concurrently (agent: {agent})");
    let started = std::time::Instant::now();

    let mut handles = Vec::with_capacity(count);
    for n in 1..=count {
        let agent = agent.to_string();
        let think_ms = base_ms * n as u64;
        let handle = tokio::spawn(async move {
            let mut promise =
                Promise::submit(AgentId::new(&agent), format!("concurrent task #{n}"))
                    .expect("non-empty task text");
            let id = promise.id();
            let task = AgentTask::completing(
                Duration::from_millis(think_ms),
                format!("result #{n} ({think_ms}ms)"),
            );
            let outcome = run_agent_task(&mut promise, task).await;
            (n, id, think_ms, outcome)
        });
        handles.push(handle);
    }

    for handle in handles {
        let (n, id, think_ms, outcome) = handle
            .await
            .with_context(|| "a spawned agent task panicked")?;
        match outcome {
            Ok(result) => println!("  task #{n} [{id}] resolved after ~{think_ms}ms: {result}"),
            Err(err) => println!("  task #{n} [{id}] failed: {err}"),
        }
    }

    let elapsed = started.elapsed();
    let sequential = base_ms * (1..=count as u64).sum::<u64>();
    println!(
        "all {count} tasks done in ~{}ms (sequential would be ~{}ms)",
        elapsed.as_millis(),
        sequential
    );
    Ok(())
}

async fn run_watch(agent: &str, count: usize, base_ms: u64) -> Result<()> {
    let started = std::time::Instant::now();
    let (mut engine, mut rx) = Engine::new(count * 4);

    println!("engine started: {count} promises (agent: {agent})");

    for n in 1..=count {
        let promise = Promise::submit(AgentId::new(agent), format!("task #{n}"))
            .with_context(|| format!("building task #{n}"))?;
        let think_ms = base_ms * n as u64;
        let task = AgentTask::completing(
            Duration::from_millis(think_ms),
            format!("result of task #{n}"),
        );
        let id = engine.submit(promise, task).await;
        println!("  submitted: [{id}] (think: {think_ms}ms)");
    }

    let watcher = tokio::spawn(async move {
        while let Some(update) = rx.recv().await {
            print_update(&update);
        }
    });

    engine.wait_all().await;
    watcher.await.with_context(|| "watcher panicked")?;

    let elapsed = started.elapsed();
    println!("all {count} promises done in ~{}ms", elapsed.as_millis());
    Ok(())
}

// ---------------------------------------------------------------------------
// Part 8 commands
// ---------------------------------------------------------------------------

/// Print a status update. Handles the two new Part 8 variants.
fn print_update(update: &StatusUpdate) {
    match update {
        StatusUpdate::Started { id, agent } => println!("  started:   [{id}] by {agent}"),
        StatusUpdate::Completed { id, result } => println!("  completed: [{id}] -> {result}"),
        StatusUpdate::Failed { id, error } => println!("  failed:    [{id}] -> {error}"),
        StatusUpdate::TimedOut { id } => println!("  timed out: [{id}]"),
        StatusUpdate::Cancelled { id } => println!("  cancelled: [{id}]"),
    }
}

/// Demonstrate per-task deadline enforcement via `tokio::select!`.
///
/// Submits `count` promises with think-times of base_ms * 1, base_ms * 2, …
/// Early promises resolve; later promises exceed the deadline and show as
/// `TimedOut`. The cut-off is visible in the output.
async fn run_deadline(agent: &str, count: usize, base_ms: u64, deadline_ms: u64) -> Result<()> {
    let started = std::time::Instant::now();
    // Buffer: each promise sends up to 2 messages (Started + terminal).
    let (mut engine, mut rx) = Engine::new(count * 2 + 4);

    let deadline = Duration::from_millis(deadline_ms);
    println!("engine started: {count} promises, deadline {deadline_ms}ms (agent: {agent})");

    for n in 1..=count {
        let promise = Promise::submit(AgentId::new(agent), format!("task #{n}"))
            .with_context(|| format!("building task #{n}"))?;
        let think_ms = base_ms * n as u64;
        let task = AgentTask::completing(
            Duration::from_millis(think_ms),
            format!("result of task #{n}"),
        );
        let id = engine.submit_with_deadline(promise, task, deadline).await;
        let fate = if think_ms <= deadline_ms {
            "should resolve"
        } else {
            "should time out"
        };
        println!("  submitted: [{id}] (think: {think_ms}ms, deadline: {deadline_ms}ms — {fate})");
    }

    let watcher = tokio::spawn(async move {
        while let Some(update) = rx.recv().await {
            print_update(&update);
        }
    });

    engine.wait_all().await;
    watcher.await.with_context(|| "watcher panicked")?;

    println!("done in ~{}ms", started.elapsed().as_millis());
    Ok(())
}

/// Demonstrate the reaper: promises have a deadline on the struct but no
/// per-task select! timer. The external reaper task forces them to `TimedOut`.
async fn run_reaper(
    agent: &str,
    count: usize,
    think_ms: u64,
    deadline_ms: u64,
    reaper_interval_ms: u64,
) -> Result<()> {
    let started = std::time::Instant::now();
    let (mut engine, mut rx) = Engine::new(count * 2 + 4);

    println!(
        "engine started: {count} slow promises (think {think_ms}ms, deadline {deadline_ms}ms)"
    );
    println!("reaper interval: {reaper_interval_ms}ms");

    for n in 1..=count {
        // Attach the deadline to the promise, but submit WITHOUT a per-task
        // deadline (Engine::submit, not submit_with_deadline). The reaper
        // will catch these when is_overdue() fires.
        let promise = Promise::submit(AgentId::new(agent), format!("slow task #{n}"))
            .with_context(|| format!("building slow task #{n}"))?
            .with_deadline(Duration::from_millis(deadline_ms));
        let task = AgentTask::completing(
            Duration::from_millis(think_ms),
            format!("result of task #{n}"),
        );
        let id = engine.submit(promise, task).await;
        println!("  submitted: [{id}] (think: {think_ms}ms, stored deadline: {deadline_ms}ms)");
    }

    // Start the reaper. It will fire at every interval and call is_overdue()
    // on all Running promises.
    let (reaper_handle, stop_tx) = engine.spawn_reaper(Duration::from_millis(reaper_interval_ms));
    println!("reaper started (interval: {reaper_interval_ms}ms)");

    let watcher = tokio::spawn(async move {
        while let Some(update) = rx.recv().await {
            print_update(&update);
        }
    });

    // Wait for all engine tasks (they will all be cancelled by the reaper or
    // the engine's cancellation channel once forced to TimedOut — but the
    // task itself is still running! The reaper only changes the store state;
    // it does not cancel the spawned future. We need to cancel each promise
    // explicitly so wait_all() does not block forever.
    //
    // In a real engine this is handled by coupling the reaper's time_out call
    // to the per-task cancel channel. For this demo, we wait long enough for
    // the reaper to fire, then stop it and cancel remaining tasks.
    tokio::time::sleep(Duration::from_millis(
        deadline_ms * 2 + reaper_interval_ms * 3,
    ))
    .await;

    // Stop the reaper.
    let _ = stop_tx.send(());
    let _ = reaper_handle.await;

    // The tasks are still awaiting their slow sleep. Drop the engine handles
    // by consuming the engine — the spawned tasks will be cancelled when
    // their JoinHandles are dropped.
    engine.wait_all().await;

    watcher.await.with_context(|| "watcher panicked")?;

    println!("done in ~{}ms", started.elapsed().as_millis());
    Ok(())
}

/// Demonstrate cooperative cancellation: submit a slow promise, wait briefly,
/// then call Engine::cancel to send the cancellation signal.
async fn run_cancel(agent: &str, think_ms: u64, wait_ms: u64) -> Result<()> {
    let (mut engine, mut rx) = Engine::new(8);

    let promise = Promise::submit(AgentId::new(agent), "long-running task")
        .with_context(|| "building promise")?;
    let task = AgentTask::completing(
        Duration::from_millis(think_ms),
        "would have been a great result",
    );

    println!("submitted: think {think_ms}ms, will cancel after {wait_ms}ms");
    let id = engine.submit(promise, task).await;
    println!("  promise id: [{id}]");

    // Let the task start.
    tokio::time::sleep(Duration::from_millis(wait_ms)).await;

    println!("  sending cancel signal...");
    let sent = engine.cancel(id).await;
    println!("  cancel sent: {sent}");

    // Drain the status channel while tasks run.
    let watcher = tokio::spawn(async move {
        while let Some(update) = rx.recv().await {
            print_update(&update);
        }
    });

    engine.wait_all().await;
    watcher.await.with_context(|| "watcher panicked")?;

    Ok(())
}

async fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Submit {
            agent,
            task,
            think_ms,
            fail_times,
        } => submit(&agent, task, think_ms, fail_times).await,
        Command::Batch {
            agent,
            count,
            capacity,
        } => submit_batch(&agent, count, capacity),
        Command::Concurrent {
            agent,
            count,
            base_ms,
        } => run_concurrent(&agent, count, base_ms).await,
        Command::Watch {
            agent,
            count,
            base_ms,
        } => run_watch(&agent, count, base_ms).await,
        Command::Deadline {
            agent,
            count,
            base_ms,
            deadline_ms,
        } => run_deadline(&agent, count, base_ms, deadline_ms).await,
        Command::Reaper {
            agent,
            count,
            think_ms,
            deadline_ms,
            reaper_interval_ms,
        } => run_reaper(&agent, count, think_ms, deadline_ms, reaper_interval_ms).await,
        Command::Cancel {
            agent,
            think_ms,
            wait_ms,
        } => run_cancel(&agent, think_ms, wait_ms).await,
    }
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    if let Err(err) = run(cli).await {
        eprintln!("pk: {err:#}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn demo_policy_has_expected_shape() {
        let p = demo_policy();
        assert_eq!(p.max_attempts, 3);
        assert_eq!(p.jitter, Jitter::Full);
        assert!(matches!(p.backoff, BackoffStrategy::Exponential { .. }));
    }

    #[tokio::test]
    async fn submit_resolves_on_happy_path() {
        let result = submit("researcher", "summarize".to_string(), 1, None).await;
        assert!(result.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn deadline_command_runs_without_error() {
        let result = run_deadline("researcher", 4, 100, 250).await;
        assert!(result.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn cancel_command_runs_without_error() {
        let result = run_cancel("researcher", 5000, 50).await;
        assert!(result.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn watch_completes_without_error() {
        let result = run_watch("researcher", 4, 10).await;
        assert!(result.is_ok());
    }
}
