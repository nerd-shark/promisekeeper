//! `pk-store-demo`: watch promises survive a restart.
//!
//! Run each command as its own process, so the "restart" is real:
//!
//! ```text
//! DATABASE_URL=postgres://... pk-store-demo seed      # four promises, left mid-flight
//! DATABASE_URL=postgres://... pk-store-demo list      # what the next process sees
//! DATABASE_URL=postgres://... pk-store-demo recover   # startup recovery
//! DATABASE_URL=postgres://... pk-store-demo reset     # delete every row
//! ```

use std::process::ExitCode;

use promisekeeper::{AgentId, Promise, StoredState};
use promisekeeper_store::{Record, Store, StoreError};

#[tokio::main]
async fn main() -> ExitCode {
    let command = std::env::args().nth(1).unwrap_or_default();
    match run(&command).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("pk-store-demo: {message}");
            ExitCode::FAILURE
        }
    }
}

async fn run(command: &str) -> Result<(), String> {
    let url = std::env::var("DATABASE_URL").map_err(|_| "DATABASE_URL is not set".to_string())?;
    let store = Store::connect_with_retry(&url).await.map_err(show)?;
    store.migrate().await.map_err(show)?;
    match command {
        "seed" => seed(&store).await.map_err(show)?,
        "list" => print_all(&store).await.map_err(show)?,
        "recover" => recover(&store).await.map_err(show)?,
        "reset" => reset(&url).await?,
        _ => return Err("usage: pk-store-demo <seed|list|recover|reset>".to_string()),
    }
    Ok(())
}

fn show(e: StoreError) -> String {
    e.to_string()
}

/// Four promises: one finished, one mid-run, two not started.
async fn seed(store: &Store) -> Result<(), StoreError> {
    let mut done = promise("researcher", "summarize the Q3 filings");
    done.start().expect("pending -> running");
    done.resolve("summary ready").expect("running -> resolved");
    let mut mid_run = promise("coder", "refactor the billing module");
    mid_run.start().expect("pending -> running");
    let queued_a = promise("researcher", "compare two vendor contracts");
    let queued_b = promise("reviewer", "check the release notes");
    for p in [&done, &mid_run, &queued_a, &queued_b] {
        // `insert` stores the promise in whatever state it is in.
        store.insert(p).await?;
    }
    println!("seeded 4 promises. This process is about to exit; the next command starts with empty memory.");
    print_all(store).await
}

fn promise(agent: &str, task: &str) -> Promise {
    Promise::submit(AgentId::new(agent), task).expect("valid task")
}

async fn recover(store: &Store) -> Result<(), StoreError> {
    let report = store.recover().await?;
    println!(
        "recovery: {} interrupted (running -> failed), {} pending to resubmit",
        report.interrupted.len(),
        report.pending.len()
    );
    for id in &report.interrupted {
        println!("  interrupted {id}");
    }
    for record in &report.pending {
        println!(
            "  resubmit    {} ({}: {})",
            record.id, record.agent, record.task
        );
    }
    print_all(store).await
}

async fn print_all(store: &Store) -> Result<(), StoreError> {
    let rows = store.list().await?;
    println!("{} promise(s) in the database:", rows.len());
    for record in &rows {
        println!("  {}", line(record));
    }
    Ok(())
}

fn line(record: &Record) -> String {
    let detail = match &record.state {
        StoredState::Pending => "pending".to_string(),
        StoredState::Running { .. } => "running".to_string(),
        StoredState::Resolved { result, .. } => format!("resolved ({result})"),
        StoredState::Failed { error, .. } => format!("failed ({error})"),
        StoredState::TimedOut { deadline_ms } => format!("timed_out after {deadline_ms} ms"),
        StoredState::Cancelled { .. } => "cancelled".to_string(),
    };
    format!("{}  {:<10} {}", record.id, record.agent, detail)
}

async fn reset(url: &str) -> Result<(), String> {
    let pool = sqlx::PgPool::connect(url)
        .await
        .map_err(|e| e.to_string())?;
    sqlx::query("TRUNCATE promises")
        .execute(&pool)
        .await
        .map_err(|e| e.to_string())?;
    println!("promises table emptied");
    Ok(())
}
