//! `pk-trace-demo`: run six promises that end six different ways, then print
//! how long each one spent running versus waiting.
//!
//! ```text
//! cargo run -p promisekeeper-telemetry --bin pk-trace-demo
//! PK_OTLP=1 cargo run -p promisekeeper-telemetry --bin pk-trace-demo   # also export spans
//! PK_LOG_FORMAT=compact cargo run -p promisekeeper-telemetry --bin pk-trace-demo
//! ```
//!
//! Log lines go to stderr; the timing table goes to stdout.
use std::process::ExitCode;
use std::time::Duration;

use promisekeeper::{
    drive_promise, Agent, AgentId, AgentTask, BackoffStrategy, Engine, Jitter, Promise,
    PromiseError, PromiseId, RetryPolicy, Rng,
};
use promisekeeper_telemetry::{init, TelemetryConfig};

/// Fails twice with a tool error, then succeeds. Deterministic on purpose.
struct FlakyAgent {
    calls: std::sync::atomic::AtomicU32,
}

impl Agent for FlakyAgent {
    async fn run(&self, _task: &str) -> Result<String, PromiseError> {
        let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(30)).await;
        if call < 2 {
            Err(PromiseError::tool_failed("search", "upstream returned 503"))
        } else {
            Ok("found 12 filings".to_string())
        }
    }
}

fn promise(agent: &str, task: &str) -> Promise {
    Promise::submit(AgentId::new(agent), task).expect("demo tasks are valid")
}

#[tokio::main]
async fn main() -> ExitCode {
    let telemetry = match init(&TelemetryConfig::from_env("pk-trace-demo")) {
        Ok(guard) => guard,
        Err(err) => {
            eprintln!("pk-trace-demo: {err}");
            return ExitCode::FAILURE;
        }
    };

    let (mut engine, _status_rx) = Engine::new(64);
    let (reaper, stop_reaper) = engine.spawn_reaper(Duration::from_millis(250));

    let mut rows: Vec<(&str, PromiseId, &str)> = Vec::new();

    let p = promise("researcher", "summarize the Q3 10-K filings");
    let id = engine
        .submit(
            p,
            AgentTask::completing(Duration::from_millis(120), "summary ready"),
        )
        .await;
    rows.push(("completes", id, "researcher"));

    let p = promise("analyst", "rank the filings by risk");
    let id = engine
        .submit_with_deadline(
            p,
            AgentTask::completing(Duration::from_millis(400), "ranked"),
            Duration::from_millis(150),
        )
        .await;
    rows.push(("deadline fires", id, "analyst"));

    let p =
        promise("writer", "draft the executive summary").with_deadline(Duration::from_millis(100));
    let id = engine
        .submit(p, AgentTask::completing(Duration::from_secs(2), "drafted"))
        .await;
    rows.push(("reaper times out", id, "writer"));

    let p = promise("crawler", "fetch the SEC index");
    let id = engine
        .submit(p, AgentTask::completing(Duration::from_secs(5), "fetched"))
        .await;
    rows.push(("cancelled", id, "crawler"));

    let p = promise("reviewer", "check the citations");
    let id = engine
        .submit(p, AgentTask::timing_out(Duration::from_millis(90), 30))
        .await;
    rows.push(("agent timeout", id, "reviewer"));

    // The cancel arrives while the crawler is still thinking.
    tokio::time::sleep(Duration::from_millis(80)).await;
    let cancelled_id = rows[3].1;
    engine.cancel(cancelled_id).await;

    // One promise that retries. It goes through `drive_promise`, which is
    // instrumented with `#[tracing::instrument]`, not through the engine.
    let mut retrying = promise("searcher", "find the revenue tables");
    let retrying_id = retrying.id();
    let agent = FlakyAgent {
        calls: std::sync::atomic::AtomicU32::new(0),
    };
    let policy = RetryPolicy {
        max_attempts: 3,
        backoff: BackoffStrategy::exponential(
            Duration::from_millis(40),
            Duration::from_millis(200),
        ),
        jitter: Jitter::None,
    };
    let started = std::time::Instant::now();
    let retry_outcome = drive_promise(&mut retrying, &agent, &policy, &mut Rng::new(7)).await;

    let store = engine.store();
    engine.wait_all().await;
    let _ = stop_reaper.send(());
    let _ = reaper.await;

    println!(
        "{:<18} {:<11} {:<10} {:>8} {:>8} {:>8}",
        "scenario", "agent", "state", "wall ms", "busy ms", "wait ms"
    );
    let guard = store.read().await;
    for (scenario, id, agent) in &rows {
        let state = guard.get(id).map_or("?", |p| p.state().name());
        match guard.timing(id) {
            Some(t) => println!(
                "{:<18} {:<11} {:<10} {:>8} {:>8} {:>8}",
                scenario,
                agent,
                state,
                t.wall.as_millis(),
                t.busy.as_millis(),
                t.wait().as_millis()
            ),
            None => println!("{scenario:<18} {agent:<11} {state:<10} (no timing)"),
        }
    }
    println!(
        "{:<18} {:<11} {:<10} {:>8}   (drive_promise, {} attempts: {:?}; id {})",
        "retries twice",
        "searcher",
        retrying.state().name(),
        started.elapsed().as_millis(),
        agent.calls.load(std::sync::atomic::Ordering::SeqCst),
        retry_outcome.as_deref().map_err(|e| e.kind()),
        retrying_id
    );
    drop(guard);

    telemetry.shutdown();
    ExitCode::SUCCESS
}
