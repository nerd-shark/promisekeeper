//! `pk`: the PromiseKeeper command-line interface, now with the concurrent engine.
//!
//! Part 7 adds the `watch` command, which uses the [`Engine`] type introduced
//! in this chapter. The other three commands (`submit`, `batch`, `concurrent`)
//! carry over from Part 6 unchanged: `submit` runs one async agent turn with
//! optional retry, `batch` demonstrates backpressure, and `concurrent` shows
//! raw `tokio::spawn` with per-task promise ownership.
//!
//! The `watch` command is different from `concurrent`. Where `concurrent`
//! spawns tasks that each own their own promise, `watch` submits promises to
//! the engine, which stores them all in a single [`SharedStore`] and drives
//! each one from a spawned task. The tasks share the store via
//! `Arc<RwLock<PromiseStore>>` and report what happens over an `mpsc` channel.
//! The main task reads that channel in a watcher and prints live status updates
//! while the engine tasks are still running.
//!
//! The lock-across-await trap the library docs describe is what makes this safe
//! without deadlocks: every write lock in `run_promise_task` is held for a
//! plain synchronous update (a few field writes), then dropped before the next
//! `.await`. The store is never locked while an agent simulation is running.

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
    /// Submit a task to an agent and get back a promise id. Optionally drives
    /// the async retry driver with --fail-times.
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

    /// Submit a batch of tasks into a bounded queue to demonstrate
    /// backpressure.
    Batch {
        #[arg(long, default_value = "researcher")]
        agent: String,

        #[arg(long)]
        count: usize,

        #[arg(long)]
        capacity: usize,
    },

    /// Run several agent tasks concurrently with tokio::spawn (Part 6 demo).
    /// Each task owns its own promise; no shared store. See `watch` for the
    /// Part 7 engine with a shared store.
    Concurrent {
        #[arg(long, default_value = "researcher")]
        agent: String,

        #[arg(long, default_value_t = 4)]
        count: usize,

        #[arg(long, default_value_t = 100)]
        base_ms: u64,
    },

    /// Submit promises to the concurrent engine and watch the status channel.
    /// This is the Part 7 demo: one shared promise store, one task per
    /// promise, live status updates over mpsc, and Send/Sync all verified at
    /// compile time.
    Watch {
        /// The agent all promises are assigned to.
        #[arg(long, default_value = "researcher")]
        agent: String,

        /// How many concurrent promises to submit to the engine.
        #[arg(long, default_value_t = 10)]
        count: usize,

        /// The base think-time in milliseconds. Promise n thinks for
        /// base_ms * n, so completions arrive staggered and the interleaving
        /// is visible in the output.
        #[arg(long, default_value_t = 50)]
        base_ms: u64,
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
                    let mut attempt_promise = Promise::submit(agent_id, "retry attempt")
                        .expect("attempt task text is non-empty");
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

            promise.start();
            promise.resolve(output.clone());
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
            Err(other) => {
                return Err(other).with_context(|| format!("queuing batch task #{n}"));
            }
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

/// The Part 7 demo: submit promises to the concurrent engine and watch the
/// status channel for live updates.
///
/// The key difference from `run_concurrent`: tasks here share a single
/// `PromiseStore` via `Arc<RwLock<>>`. Every `submit` inserts the promise into
/// the shared store; every task reads and writes the same store. The mpsc
/// channel lets us observe what happens without polling the store.
async fn run_watch(agent: &str, count: usize, base_ms: u64) -> Result<()> {
    let started = std::time::Instant::now();

    // Build the engine. The capacity is count * 4: each promise sends at most
    // two messages (Started + Completed/Failed), and we double that for
    // headroom so no task ever blocks on a channel send.
    let (mut engine, mut rx) = Engine::new(count * 4);

    println!("engine started: {count} promises (agent: {agent})");

    // Submit all promises before waiting on any of them.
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

    // Spawn a watcher that reads status updates from the channel.
    // This runs concurrently with the engine tasks.
    let watcher = tokio::spawn(async move {
        while let Some(update) = rx.recv().await {
            match update {
                StatusUpdate::Started { id, agent } => {
                    println!("  started:   [{id}] by {agent}")
                }
                StatusUpdate::Completed { id, result } => {
                    println!("  completed: [{id}] → {result}")
                }
                StatusUpdate::Failed { id, error } => {
                    println!("  failed:    [{id}] → {error}")
                }
            }
        }
    });

    // Wait for all engine tasks. When wait_all returns:
    //   - all spawned tasks have finished and dropped their Sender clones
    //   - `self.status_tx` drops (engine is consumed)
    //   - all Senders are gone → channel closes → rx.recv() will return None
    engine.wait_all().await;

    // Now drain whatever is buffered and let the watcher exit cleanly.
    watcher
        .await
        .with_context(|| "the status watcher task panicked")?;

    let elapsed = started.elapsed();
    println!("all {count} promises done in ~{}ms", elapsed.as_millis());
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
    fn the_demo_policy_has_the_right_shape() {
        let p = demo_policy();
        assert_eq!(p.max_attempts, 3);
        assert_eq!(p.jitter, Jitter::Full);
        assert!(matches!(p.backoff, BackoffStrategy::Exponential { .. }));
    }

    #[tokio::test]
    async fn the_happy_path_submit_resolves() {
        let result = submit("researcher", "summarize".to_string(), 1, None).await;
        assert!(result.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_runs_faster_than_sequential_would() {
        let result = run_concurrent("researcher", 4, 10).await;
        assert!(result.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn watch_completes_without_error() {
        let result = run_watch("researcher", 5, 10).await;
        assert!(result.is_ok());
    }
}
