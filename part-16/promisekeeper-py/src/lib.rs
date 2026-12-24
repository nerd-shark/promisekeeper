//! Part 16: the promise engine as a Python module.
//!
//! Python sees one class, `Engine`, with `submit(agent, task) -> id` and `status(id) -> dict`.
//! Underneath, each submission is a [`promisekeeper::Promise`] driven by a [`CToolAgent`] on a
//! tokio runtime that the `Engine` owns. The Python caller never touches a Rust pointer and never
//! sees `unsafe`; the only `unsafe` in this stack is the C wrapper in `promisekeeper-ffi`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use promisekeeper::{
    drive_promise, AgentId, Promise, PromiseError, PromiseState, RetryPolicy, Rng,
};
use promisekeeper_ffi::CToolAgent;
use pyo3::exceptions::{PyKeyError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyDict;

/// What Python can see about one promise. Plain owned data: nothing here points into Rust state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    pub state: &'static str,
    pub result: Option<String>,
    pub error: Option<String>,
}

impl Snapshot {
    fn pending() -> Self {
        Snapshot {
            state: "pending",
            result: None,
            error: None,
        }
    }

    fn from_promise(promise: &Promise) -> Self {
        let (result, error) = match promise.state() {
            PromiseState::Resolved { result, .. } => (Some(result.clone()), None),
            PromiseState::Failed { error, .. } => (None, Some(error.to_string())),
            _ => (None, None),
        };
        Snapshot {
            state: promise.state().name(),
            result,
            error,
        }
    }
}

type Records = Arc<Mutex<HashMap<String, Snapshot>>>;

/// The Rust core of the Python `Engine`. No pyo3 types, so it is testable with plain `cargo test`.
pub struct Hub {
    runtime: tokio::runtime::Runtime,
    records: Records,
    tool: String,
}

impl Hub {
    pub fn new(tool: &str) -> std::io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()?;
        Ok(Hub {
            runtime,
            records: Arc::default(),
            tool: tool.to_owned(),
        })
    }

    /// Validate, register as pending and start driving. Returns the promise id as a string.
    pub fn submit(&self, agent: &str, task: &str) -> Result<String, PromiseError> {
        let mut promise = Promise::submit(AgentId::new(agent), task)?;
        let id = promise.id().to_string();
        lock(&self.records).insert(id.clone(), Snapshot::pending());

        let records = Arc::clone(&self.records);
        let agent = CToolAgent::new(self.tool.clone());
        let key = id.clone();
        self.runtime.spawn(async move {
            set(
                &records,
                &key,
                Snapshot {
                    state: "running",
                    ..Snapshot::pending()
                },
            );
            let policy = RetryPolicy::default_for_agents();
            let mut rng = Rng::new(7);
            // The outcome is also recorded on the promise itself, so the Result is not needed here.
            let _ = drive_promise(&mut promise, &agent, &policy, &mut rng).await;
            set(&records, &key, Snapshot::from_promise(&promise));
        });
        Ok(id)
    }

    pub fn status(&self, id: &str) -> Option<Snapshot> {
        lock(&self.records).get(id).cloned()
    }
}

fn lock(records: &Records) -> MutexGuard<'_, HashMap<String, Snapshot>> {
    // A panic while holding the lock cannot leave a half-written Snapshot, so keep going.
    records
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn set(records: &Records, id: &str, snapshot: Snapshot) {
    lock(records).insert(id.to_owned(), snapshot);
}

/// The promise engine, driving a C tool. Create one, `submit` work, poll with `status`.
#[pyclass(name = "Engine")]
struct PyEngine {
    hub: Hub,
}

#[pymethods]
impl PyEngine {
    /// `Engine(tool="digest")`. `tool` is the C tool every promise runs ("digest" or "upper").
    #[new]
    #[pyo3(signature = (tool = "digest"))]
    fn new(tool: &str) -> PyResult<Self> {
        // Fail at construction, not on the first promise, if the C library has no such tool.
        promisekeeper_ffi::CTool::open(tool).map_err(|e| PyValueError::new_err(e.to_string()))?;
        let hub = Hub::new(tool).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        Ok(PyEngine { hub })
    }

    /// Submit a task for `agent`. Returns the promise id (a string). Raises ValueError if the
    /// task is rejected up front (empty, too long, and so on).
    fn submit(&self, agent: &str, task: &str) -> PyResult<String> {
        self.hub
            .submit(agent, task)
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }

    /// One promise's state as a dict: `state`, plus `result` or `error` once it has finished.
    /// Raises KeyError for an id this engine never issued.
    fn status<'py>(&self, py: Python<'py>, id: &str) -> PyResult<Bound<'py, PyDict>> {
        let snap = self
            .hub
            .status(id)
            .ok_or_else(|| PyKeyError::new_err(format!("no promise with id {id}")))?;
        let dict = PyDict::new(py);
        dict.set_item("state", snap.state)?;
        if let Some(result) = snap.result {
            dict.set_item("result", result)?;
        }
        if let Some(error) = snap.error {
            dict.set_item("error", error)?;
        }
        Ok(dict)
    }
}

/// PromiseKeeper's engine, implemented in Rust.
#[pymodule]
mod promisekeeper_py {
    #[pymodule_export]
    use super::PyEngine;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn wait_for_end(hub: &Hub, id: &str) -> Snapshot {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let snap = hub.status(id).expect("known id");
            if snap.state != "pending" && snap.state != "running" {
                return snap;
            }
            assert!(Instant::now() < deadline, "promise never finished");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn a_submitted_task_resolves_through_the_c_tool() {
        let hub = Hub::new("upper").unwrap();
        let id = hub
            .submit("researcher", "summarize the Q3 filings")
            .unwrap();
        let snap = wait_for_end(&hub, &id);
        assert_eq!(snap.state, "resolved");
        assert_eq!(snap.result.as_deref(), Some("SUMMARIZE THE Q3 FILINGS"));
    }

    #[test]
    fn a_rejected_task_never_gets_an_id() {
        let hub = Hub::new("digest").unwrap();
        assert!(hub.submit("researcher", "   ").is_err());
    }

    #[test]
    fn a_c_failure_becomes_a_failed_promise_with_a_fixed_label() {
        let hub = Hub::new("digest").unwrap();
        let too_long = "x".repeat(promisekeeper_ffi::MAX_INPUT_BYTES + 1);
        let id = hub.submit("researcher", &too_long).unwrap();
        let snap = wait_for_end(&hub, &id);
        assert_eq!(snap.state, "failed");
        assert_eq!(
            snap.error.as_deref(),
            Some("tool 'digest' failed: input_too_long")
        );
    }

    #[test]
    fn an_unknown_id_has_no_status() {
        let hub = Hub::new("digest").unwrap();
        assert!(hub.status("not-an-id").is_none());
    }
}
