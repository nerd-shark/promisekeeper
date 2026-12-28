//! `pk-bench`: run a fixed workload through the real engine and print one JSON line.
//!
//! The agents are simulated: each one sleeps for `think_ms`, then reports a
//! canned outcome. That keeps the comparison on the engine. Promise `i` ends
//! as follows, so a run is deterministic:
//!
//! - `i % 10` in 0..=7: the agent completes after `think_ms` (resolved)
//! - `i % 10 == 8`: the agent reports a tool error after `think_ms` (failed)
//! - `i % 10 == 9`: the agent would take `slow_ms`, so the deadline fires (timed out)
//!
//! OS-level CPU time and peak memory are measured by the harness
//! (`bench/run_benchmark.py`), identically for this binary and the Python baseline.

use std::time::{Duration, Instant};

use clap::Parser;
use promisekeeper::{AgentId, AgentOutcome, AgentTask, Engine, Promise, PromiseId};
use promisekeeper_bench::Ledger;

#[derive(Parser, Debug)]
#[command(
    name = "pk-bench",
    about = "Part 18 workload for the PromiseKeeper engine"
)]
struct Args {
    /// How many promises to submit.
    #[arg(long, default_value_t = 10_000)]
    promises: u32,
    /// How long a simulated agent thinks before answering, in milliseconds.
    #[arg(long, default_value_t = 50)]
    think_ms: u64,
    /// Per-promise deadline, in milliseconds.
    #[arg(long, default_value_t = 200)]
    deadline_ms: u64,
    /// How long the slow agents would take, in milliseconds.
    #[arg(long, default_value_t = 1000)]
    slow_ms: u64,
    /// Tokio worker threads. One matches a one-vCPU container.
    #[arg(long, default_value_t = 1)]
    worker_threads: usize,
}

fn task_for(index: u32, args: &Args) -> AgentTask {
    let think = Duration::from_millis(args.think_ms);
    match index % 10 {
        0..=7 => AgentTask::completing(think, "ok"),
        8 => AgentTask {
            think_time: think,
            outcome: AgentOutcome::ToolError {
                tool: "search".to_owned(),
                reason: "upstream returned 502".to_owned(),
            },
        },
        _ => AgentTask::completing(Duration::from_millis(args.slow_ms), "too late"),
    }
}

async fn run(args: &Args) -> String {
    let (mut engine, mut updates) = Engine::new(1024);
    let drain = tokio::spawn(async move {
        let mut seen = 0u64;
        while updates.recv().await.is_some() {
            seen += 1;
        }
        seen
    });
    let store = engine.store();
    let deadline = Duration::from_millis(args.deadline_ms);
    let agent = AgentId::new("bench");

    let started = Instant::now();
    let mut ids: Vec<PromiseId> = Vec::with_capacity(args.promises as usize);
    for index in 0..args.promises {
        let promise =
            Promise::submit(agent.clone(), format!("task {index}")).expect("task text is valid");
        let id = engine
            .submit_with_deadline(promise, task_for(index, args), deadline)
            .await;
        ids.push(id);
    }
    engine.wait_all().await;
    let wall = started.elapsed();
    let status_updates = drain.await.expect("drain task");

    let ledger = Ledger::collect(&store, &ids).await;
    format!(
        concat!(
            "{{\"impl\":\"rust\",\"promises\":{},\"resolved\":{},\"failed\":{},\"timed_out\":{},",
            "\"other\":{},\"status_updates\":{},\"wall_s\":{:.6},\"engine_busy_s\":{:.6},",
            "\"engine_busy_ms_total\":{},\"worker_threads\":{}}}"
        ),
        ledger.promises,
        ledger.tally.resolved,
        ledger.tally.failed,
        ledger.tally.timed_out,
        ledger.tally.other,
        status_updates,
        wall.as_secs_f64(),
        ledger.busy.as_secs_f64(),
        ledger.busy_millis().get(),
        args.worker_threads,
    )
}

fn main() {
    let args = Args::parse();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.worker_threads.max(1))
        .enable_all()
        .build()
        .expect("tokio runtime");
    println!("{}", runtime.block_on(run(&args)));
}
