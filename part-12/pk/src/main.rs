//! `pk`: the PromiseKeeper CLI, Part 12 (unchanged from Part 11).
//!
//! Commands:
//!
//! - `submit`: one task, wait for it.
//! - `batch FILE`: many tasks from a JSON file, one line per event.
//! - `watch FILE`: the same run with a live terminal dashboard.
//! - `validate FILE`: check a task file and time the check.
//!
//! The engine runs inside the process, so `status` is the summary printed at
//! the end of every run and `cancel` is `--cancel NUMBER@MS`.

mod exit;
mod report;
mod run;
mod tasks;

use std::io::IsTerminal;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::{Args, Parser, Subcommand};

use exit::{exit_for, Exit, InputError};
use report::{print_summary, Live, Plain, Reporter};
use run::{run_tasks, CancelAt, Fate, RunOptions};
use tasks::TaskSpec;

#[derive(Parser)]
#[command(
    name = "pk",
    version,
    about = "PromiseKeeper: track what your agents promised to do",
    after_help = "Exit codes: 0 all resolved, 1 internal error, 2 usage error, \
                  3 invalid task file, 4 a promise failed or timed out, 5 a promise was cancelled"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Args)]
struct RunArgs {
    /// Deadline for every task that does not set its own `deadline_ms`.
    #[arg(long)]
    deadline_ms: Option<u64>,
    /// Cancel task NUMBER (1-based, file order) MS after the run starts.
    /// Repeatable, for example `--cancel 3@250`.
    #[arg(long = "cancel", value_name = "NUMBER@MS")]
    cancels: Vec<CancelAt>,
    /// Validate on one thread instead of the rayon pool.
    #[arg(long)]
    sequential: bool,
}

impl RunArgs {
    fn options(&self) -> RunOptions {
        RunOptions {
            deadline: self.deadline_ms.map(Duration::from_millis),
            cancels: self.cancels.clone(),
        }
    }
}

#[derive(Subcommand)]
enum Command {
    /// Submit one task and wait for it to finish.
    Submit {
        #[arg(long)]
        agent: String,
        #[arg(long)]
        task: String,
        #[arg(long, default_value_t = 200)]
        think_ms: u64,
        #[arg(long)]
        deadline_ms: Option<u64>,
        /// Make the simulated agent give up instead of answering.
        #[arg(long)]
        fail: bool,
    },

    /// Submit every task in a JSON file and print one line per event.
    Batch {
        file: String,
        #[command(flatten)]
        args: RunArgs,
    },

    /// Submit every task in a JSON file and show a live dashboard.
    Watch {
        file: String,
        #[command(flatten)]
        args: RunArgs,
    },

    /// Check a task file without running it, and print how long that took.
    Validate {
        file: String,
        #[arg(long)]
        sequential: bool,
    },
}

fn live_or_plain() -> Box<dyn Reporter> {
    // A dashboard written to a pipe is just escape-code noise.
    if std::io::stderr().is_terminal() {
        Box::new(Live::new())
    } else {
        Box::new(Plain)
    }
}

async fn run_and_summarize(
    specs: Vec<TaskSpec>,
    options: RunOptions,
    reporter: Box<dyn Reporter>,
) -> Result<Exit> {
    let outcomes = run_tasks(specs, options, reporter).await?;
    print_summary(&outcomes);
    let fates: Vec<Fate> = outcomes.into_iter().map(|o| o.fate).collect();
    Ok(exit_for(&fates))
}

async fn run(cli: Cli) -> Result<Exit> {
    match cli.command {
        Command::Submit {
            agent,
            task,
            think_ms,
            deadline_ms,
            fail,
        } => {
            let spec = TaskSpec {
                agent,
                task,
                think: Duration::from_millis(think_ms),
                deadline: deadline_ms.map(Duration::from_millis),
                fail,
            };
            // Same validation as the file path, one entry long.
            tasks::validate_all(
                &[tasks::RawTask {
                    agent: spec.agent.clone(),
                    task: spec.task.clone(),
                    think_ms,
                    deadline_ms,
                    fail,
                }],
                true,
            )?;
            run_and_summarize(vec![spec], RunOptions::default(), Box::new(Plain)).await
        }
        Command::Batch { file, args } => {
            let specs = tasks::load(&file, args.sequential)?;
            run_and_summarize(specs, args.options(), Box::new(Plain)).await
        }
        Command::Watch { file, args } => {
            let specs = tasks::load(&file, args.sequential)?;
            run_and_summarize(specs, args.options(), live_or_plain()).await
        }
        Command::Validate { file, sequential } => {
            let raw = tasks::read_raw(&file)?;
            let started = Instant::now();
            let specs = tasks::validate_all(&raw, sequential)?;
            let mode = if sequential { "sequential" } else { "rayon" };
            println!(
                "{} task(s) valid ({mode}, {} thread(s) available): validated in {:?}",
                specs.len(),
                rayon::current_num_threads(),
                started.elapsed()
            );
            Ok(Exit::Ok)
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli).await {
        Ok(exit) => exit.into(),
        Err(err) => {
            eprintln!("pk: {err:#}");
            // An input mistake is the user's to fix; anything else is ours.
            match err.downcast_ref::<InputError>() {
                Some(_) => Exit::InvalidInput.into(),
                None => Exit::Internal.into(),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_definition_is_consistent() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
    }

    #[tokio::test(start_paused = true)]
    async fn submit_of_an_empty_task_is_an_input_error() {
        let cli = Cli::parse_from(["pk", "submit", "--agent", "a", "--task", " "]);
        let err = run(cli).await.unwrap_err();
        assert!(err.downcast_ref::<InputError>().is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn submit_that_resolves_exits_zero() {
        let cli = Cli::parse_from(["pk", "submit", "--agent", "a", "--task", "t"]);
        assert_eq!(run(cli).await.unwrap(), Exit::Ok);
    }

    #[tokio::test(start_paused = true)]
    async fn submit_that_fails_exits_four() {
        let cli = Cli::parse_from(["pk", "submit", "--agent", "a", "--task", "t", "--fail"]);
        assert_eq!(run(cli).await.unwrap(), Exit::PromisesFailed);
    }
}
