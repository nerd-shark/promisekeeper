//! The wire format. These types are the boundary: JSON comes in as
//! `SubmitRequest`, goes out as `PromiseView`, and neither is a domain type.

use std::time::Duration;

use promisekeeper::{AgentTask, Promise, PromiseState};
use serde::{Deserialize, Serialize};

use crate::error::ApiError;

pub const MAX_AGENT_LEN: usize = 64;
pub const MAX_THINK_MS: u64 = 60_000;

/// Body of `POST /promises`. Unknown fields are rejected, so a typo such as
/// `"deadline"` fails loudly instead of being ignored.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitRequest {
    pub agent: String,
    pub task: String,
    /// How long the simulated agent "thinks". Default 100 ms.
    #[serde(default)]
    pub think_ms: Option<u64>,
    #[serde(default)]
    pub deadline_ms: Option<u64>,
    /// Make the simulated agent give up, as `fail` does in `pk`'s task files.
    #[serde(default)]
    pub fail: bool,
}

impl SubmitRequest {
    /// Check the rules this API adds, then build the domain values.
    /// `Promise::submit` still enforces the task rules from Part 4.
    pub fn into_domain(self) -> Result<(Promise, AgentTask, Option<Duration>), ApiError> {
        let agent = self.agent.trim();
        if agent.is_empty() || agent.chars().count() > MAX_AGENT_LEN {
            return Err(ApiError::BadRequest("agent must be 1 to 64 characters"));
        }
        let think = self.think_ms.unwrap_or(100);
        if think > MAX_THINK_MS {
            return Err(ApiError::BadRequest("think_ms must be at most 60000"));
        }
        if self.deadline_ms == Some(0) {
            return Err(ApiError::BadRequest("deadline_ms must be greater than 0"));
        }
        let promise = Promise::submit(promisekeeper::AgentId::new(agent), &self.task)?;
        let think = Duration::from_millis(think);
        let task = if self.fail {
            AgentTask::timing_out(think, 30)
        } else {
            AgentTask::completing(think, format!("result of: {}", self.task))
        };
        Ok((promise, task, self.deadline_ms.map(Duration::from_millis)))
    }
}

/// Response of `POST /promises`.
#[derive(Debug, Serialize)]
pub struct Submitted {
    pub id: String,
}

/// One promise as the API shows it. The task text is not included.
#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct PromiseView {
    pub id: String,
    pub agent: String,
    pub state: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<u64>,
}

/// Stable names for the wire. `PromiseState::name` is for humans and has a
/// space in "timed out"; clients should not have to match on that.
pub fn wire_state(state: &PromiseState) -> &'static str {
    match state {
        PromiseState::Pending => "pending",
        PromiseState::Running { .. } => "running",
        PromiseState::Resolved { .. } => "resolved",
        PromiseState::Failed { .. } => "failed",
        PromiseState::TimedOut { .. } => "timed_out",
        PromiseState::Cancelled { .. } => "cancelled",
    }
}

impl PromiseView {
    pub fn of(promise: &Promise) -> Self {
        let (result, error) = match promise.state() {
            PromiseState::Resolved { result, .. } => (Some(result.clone()), None),
            PromiseState::Failed { error, .. } => (None, Some(error.to_string())),
            _ => (None, None),
        };
        PromiseView {
            id: promise.id().to_string(),
            agent: promise.agent().to_string(),
            state: wire_state(promise.state()),
            result,
            error,
            deadline_ms: promise.deadline().map(|d| d.as_millis() as u64),
        }
    }
}

/// Response of `DELETE /promises/{id}`: the signal was sent.
#[derive(Debug, Serialize)]
pub struct CancelRequested {
    pub id: String,
    pub cancel: &'static str,
}
