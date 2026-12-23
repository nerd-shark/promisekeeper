//! Drive a batch of tasks through the engine and report what happens.
//!
//! The engine lives inside this process. A later part moves it behind an HTTP
//! service; until then `status` is the summary at the end of a run and `cancel`
//! is a scheduled signal (`--cancel NUMBER@MS`).

use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Context, Result};
use promisekeeper::{Engine, PromiseId, StatusUpdate};

use crate::exit::InputError;
use crate::report::Reporter;
use crate::tasks::TaskSpec;

/// How a promise ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fate {
    Resolved(String),
    Failed(String),
    TimedOut,
    Cancelled,
}

/// `Started` is not an ending, so it has no fate.
pub fn fate_of(update: &StatusUpdate) -> Option<Fate> {
    match update {
        StatusUpdate::Started { .. } => None,
        StatusUpdate::Completed { result, .. } => Some(Fate::Resolved(result.clone())),
        StatusUpdate::Failed { error, .. } => Some(Fate::Failed(error.to_string())),
        StatusUpdate::TimedOut { .. } => Some(Fate::TimedOut),
        StatusUpdate::Cancelled { .. } => Some(Fate::Cancelled),
    }
}

pub fn update_id(update: &StatusUpdate) -> PromiseId {
    match update {
        StatusUpdate::Started { id, .. }
        | StatusUpdate::Completed { id, .. }
        | StatusUpdate::Failed { id, .. }
        | StatusUpdate::TimedOut { id }
        | StatusUpdate::Cancelled { id } => *id,
    }
}

/// Cancel task `number` (1-based) `after` the run starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CancelAt {
    pub number: usize,
    pub after: Duration,
}

impl std::str::FromStr for CancelAt {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (number, ms) = s
            .split_once('@')
            .ok_or_else(|| format!("expected NUMBER@MS, got '{s}'"))?;
        let number: usize = number
            .parse()
            .map_err(|_| format!("'{number}' is not a task number"))?;
        let ms: u64 = ms
            .parse()
            .map_err(|_| format!("'{ms}' is not a number of milliseconds"))?;
        if number == 0 {
            return Err("task numbers start at 1".to_string());
        }
        Ok(CancelAt {
            number,
            after: Duration::from_millis(ms),
        })
    }
}

#[derive(Debug, Default)]
pub struct RunOptions {
    /// Applied to every task that does not set its own `deadline_ms`.
    pub deadline: Option<Duration>,
    pub cancels: Vec<CancelAt>,
}

/// One row of the final summary.
#[derive(Debug)]
pub struct Outcome {
    pub number: usize,
    pub id: PromiseId,
    pub task: String,
    pub fate: Fate,
}

pub async fn run_tasks(
    specs: Vec<TaskSpec>,
    options: RunOptions,
    mut reporter: Box<dyn Reporter>,
) -> Result<Vec<Outcome>> {
    if let Some(bad) = options.cancels.iter().find(|c| c.number > specs.len()) {
        return Err(InputError::CancelOutOfRange {
            number: bad.number,
            count: specs.len(),
        }
        .into());
    }

    // Build every promise first so the reporter knows each id before any
    // update can arrive.
    let entries: Vec<_> = specs
        .iter()
        .map(|spec| (spec.promise(), spec.agent_task()))
        .collect();
    let numbers: HashMap<PromiseId, usize> = entries
        .iter()
        .enumerate()
        .map(|(i, (promise, _))| (promise.id(), i + 1))
        .collect();
    reporter.begin(
        &specs
            .iter()
            .zip(&entries)
            .map(|(spec, (promise, _))| (promise.id(), spec.task.clone()))
            .collect::<Vec<_>>(),
    );

    // Each promise sends at most a start and one ending.
    let (mut engine, mut rx) = Engine::new(specs.len() * 2 + 4);
    let watched = numbers.clone();
    let watcher = tokio::spawn(async move {
        let mut fates: HashMap<PromiseId, Fate> = HashMap::new();
        while let Some(update) = rx.recv().await {
            let id = update_id(&update);
            reporter.update(watched[&id], &update);
            if let Some(fate) = fate_of(&update) {
                fates.insert(id, fate);
            }
        }
        reporter.finish();
        fates
    });

    let mut ids = Vec::with_capacity(entries.len());
    for (spec, (promise, task)) in specs.iter().zip(entries) {
        let deadline = spec.deadline.or(options.deadline);
        let id = match deadline {
            Some(d) => engine.submit_with_deadline(promise, task, d).await,
            None => engine.submit(promise, task).await,
        };
        ids.push(id);
    }

    let store = engine.store();
    for cancel in &options.cancels {
        let id = ids[cancel.number - 1];
        let store = store.clone();
        let after = cancel.after;
        tokio::spawn(async move {
            tokio::time::sleep(after).await;
            if let Some(tx) = store.write().await.take_cancel_tx(&id) {
                let _ = tx.send(());
            }
        });
    }

    engine.wait_all().await;
    let mut fates = watcher.await.context("the status watcher panicked")?;

    Ok(specs
        .iter()
        .zip(ids)
        .enumerate()
        .map(|(i, (spec, id))| Outcome {
            number: i + 1,
            id,
            task: spec.task.clone(),
            // A promise with no ending update was refused by the lifecycle
            // checks; the engine reported nothing, so show it as failed.
            fate: fates
                .remove(&id)
                .unwrap_or_else(|| Fate::Failed("no final status was reported".to_string())),
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::Silent;

    fn spec(task: &str, think_ms: u64) -> TaskSpec {
        TaskSpec {
            agent: "researcher".into(),
            task: task.into(),
            think: Duration::from_millis(think_ms),
            deadline: None,
            fail: false,
        }
    }

    #[test]
    fn cancel_at_parses_number_at_ms() {
        let c: CancelAt = "3@250".parse().unwrap();
        assert_eq!(c.number, 3);
        assert_eq!(c.after, Duration::from_millis(250));
        assert!("3".parse::<CancelAt>().is_err());
        assert!("0@10".parse::<CancelAt>().is_err());
        assert!("x@10".parse::<CancelAt>().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_plain_batch_resolves_everything() {
        let specs = vec![spec("a", 10), spec("b", 20)];
        let out = run_tasks(specs, RunOptions::default(), Box::new(Silent))
            .await
            .unwrap();
        assert_eq!(out.len(), 2);
        assert!(out.iter().all(|o| matches!(o.fate, Fate::Resolved(_))));
        assert_eq!(out[1].number, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn the_default_deadline_times_out_slow_tasks() {
        let specs = vec![spec("fast", 10), spec("slow", 5_000)];
        let options = RunOptions {
            deadline: Some(Duration::from_millis(100)),
            cancels: vec![],
        };
        let out = run_tasks(specs, options, Box::new(Silent)).await.unwrap();
        assert!(matches!(out[0].fate, Fate::Resolved(_)));
        assert_eq!(out[1].fate, Fate::TimedOut);
    }

    #[tokio::test(start_paused = true)]
    async fn a_scheduled_cancel_stops_only_that_task() {
        let specs = vec![spec("keeps going", 500), spec("cancelled", 5_000)];
        let options = RunOptions {
            deadline: None,
            cancels: vec!["2@50".parse().unwrap()],
        };
        let out = run_tasks(specs, options, Box::new(Silent)).await.unwrap();
        assert!(matches!(out[0].fate, Fate::Resolved(_)));
        assert_eq!(out[1].fate, Fate::Cancelled);
    }

    #[tokio::test(start_paused = true)]
    async fn an_agent_that_gives_up_is_failed() {
        let mut bad = spec("gives up", 10);
        bad.fail = true;
        let out = run_tasks(vec![bad], RunOptions::default(), Box::new(Silent))
            .await
            .unwrap();
        assert!(matches!(out[0].fate, Fate::Failed(_)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancel_for_a_missing_task_is_an_input_error() {
        let options = RunOptions {
            deadline: None,
            cancels: vec!["9@10".parse().unwrap()],
        };
        let err = run_tasks(vec![spec("only", 10)], options, Box::new(Silent))
            .await
            .unwrap_err();
        assert!(matches!(
            err.downcast_ref::<InputError>(),
            Some(InputError::CancelOutOfRange {
                number: 9,
                count: 1
            })
        ));
    }
}
