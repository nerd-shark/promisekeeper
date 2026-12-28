//! The task file: read it, parse it, validate every entry.
//!
//! Parsing is one sequential `serde_json` call. Validation is per-entry and
//! independent, so it can run on `rayon`'s thread pool. `validate_all` takes a
//! flag so `pk validate --sequential` can time both paths on the same file.

use std::fs;
use std::time::Duration;

use promisekeeper::{AgentId, AgentTask, Promise};
use rayon::prelude::*;
use serde::Deserialize;

use crate::exit::InputError;

/// One entry exactly as it appears in the JSON file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawTask {
    pub agent: String,
    pub task: String,
    #[serde(default = "default_think_ms")]
    pub think_ms: u64,
    #[serde(default)]
    pub deadline_ms: Option<u64>,
    /// The simulated agent gives up instead of answering.
    #[serde(default)]
    pub fail: bool,
}

fn default_think_ms() -> u64 {
    200
}

/// A validated entry, ready to become a `Promise` and an `AgentTask`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskSpec {
    pub agent: String,
    pub task: String,
    pub think: Duration,
    pub deadline: Option<Duration>,
    pub fail: bool,
}

impl TaskSpec {
    pub fn promise(&self) -> Promise {
        Promise::submit(AgentId::new(&self.agent), &self.task)
            .expect("validated when the TaskSpec was built")
    }

    pub fn agent_task(&self) -> AgentTask {
        if self.fail {
            AgentTask::timing_out(self.think, 30)
        } else {
            AgentTask::completing(self.think, format!("result of: {}", self.task))
        }
    }
}

pub fn read_raw(path: &str) -> Result<Vec<RawTask>, InputError> {
    let text = fs::read_to_string(path).map_err(|source| InputError::Read {
        path: path.to_string(),
        source,
    })?;
    serde_json::from_str(&text).map_err(|source| InputError::Parse {
        path: path.to_string(),
        source,
    })
}

fn validate_one(number: usize, raw: &RawTask) -> Result<TaskSpec, String> {
    if raw.agent.trim().is_empty() {
        return Err(format!("task {number}: agent is empty"));
    }
    // `Promise::submit` owns the rules for what a task may say.
    Promise::submit(AgentId::new(&raw.agent), &raw.task)
        .map_err(|err| format!("task {number}: {err}"))?;
    Ok(TaskSpec {
        agent: raw.agent.clone(),
        task: raw.task.clone(),
        think: Duration::from_millis(raw.think_ms),
        deadline: raw.deadline_ms.map(Duration::from_millis),
        fail: raw.fail,
    })
}

/// Validate every entry and report all the problems at once, in file order.
pub fn validate_all(raw: &[RawTask], sequential: bool) -> Result<Vec<TaskSpec>, InputError> {
    let results: Vec<Result<TaskSpec, String>> = if sequential {
        raw.iter()
            .enumerate()
            .map(|(i, r)| validate_one(i + 1, r))
            .collect()
    } else {
        raw.par_iter()
            .enumerate()
            .map(|(i, r)| validate_one(i + 1, r))
            .collect()
    };

    let mut specs = Vec::with_capacity(results.len());
    let mut errors = Vec::new();
    for result in results {
        match result {
            Ok(spec) => specs.push(spec),
            Err(message) => errors.push(message),
        }
    }
    if errors.is_empty() {
        Ok(specs)
    } else {
        Err(InputError::Invalid(errors))
    }
}

/// Read, parse and validate in one step.
pub fn load(path: &str, sequential: bool) -> Result<Vec<TaskSpec>, InputError> {
    let raw = read_raw(path)?;
    if raw.is_empty() {
        return Err(InputError::Empty(path.to_string()));
    }
    validate_all(&raw, sequential)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(json: &str) -> Vec<RawTask> {
        serde_json::from_str(json).expect("test json parses")
    }

    #[test]
    fn defaults_fill_in() {
        let raw = parse(r#"[{"agent":"researcher","task":"summarize"}]"#);
        let specs = validate_all(&raw, false).unwrap();
        assert_eq!(specs[0].think, Duration::from_millis(200));
        assert_eq!(specs[0].deadline, None);
        assert!(!specs[0].fail);
    }

    #[test]
    fn unknown_field_is_a_parse_error() {
        let result: Result<Vec<RawTask>, _> =
            serde_json::from_str(r#"[{"agent":"a","task":"t","thnk_ms":5}]"#);
        assert!(result.is_err());
    }

    #[test]
    fn every_problem_is_reported_in_file_order() {
        let raw = parse(
            r#"[{"agent":"a","task":"ok"},
                {"agent":"","task":"no agent"},
                {"agent":"a","task":"   "}]"#,
        );
        let Err(InputError::Invalid(errors)) = validate_all(&raw, false) else {
            panic!("expected validation errors");
        };
        assert_eq!(errors.len(), 2);
        assert!(errors[0].starts_with("task 2:"));
        assert!(errors[1].starts_with("task 3:"));
    }

    #[test]
    fn parallel_and_sequential_agree() {
        let json: Vec<String> = (0..500)
            .map(|n| {
                let task = if n % 50 == 0 { " " } else { "work" };
                format!(r#"{{"agent":"a","task":"{task}"}}"#)
            })
            .collect();
        let raw = parse(&format!("[{}]", json.join(",")));
        let par = validate_all(&raw, false).unwrap_err().to_string();
        let seq = validate_all(&raw, true).unwrap_err().to_string();
        assert_eq!(par, seq);
    }

    #[test]
    fn failing_entry_builds_a_failing_agent_task() {
        let raw = parse(r#"[{"agent":"a","task":"t","fail":true}]"#);
        let spec = validate_all(&raw, true).unwrap().remove(0);
        assert!(matches!(
            spec.agent_task().outcome,
            promisekeeper::AgentOutcome::TimedOut { .. }
        ));
    }
}
