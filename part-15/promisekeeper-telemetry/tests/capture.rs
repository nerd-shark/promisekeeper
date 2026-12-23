//! What the engine actually emits, read back from a captured JSON log.
//!
//! Each test installs a subscriber for its own thread with `set_default`.
//! `#[tokio::test]` runs on a current-thread runtime, so every spawned task
//! runs on that same thread and sees the subscriber.
use std::io;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use promisekeeper::{
    drive_promise, Agent, AgentId, AgentTask, BackoffStrategy, Engine, Jitter, Promise,
    PromiseError, RetryPolicy, Rng,
};
use serde_json::Value;
use tracing_subscriber::fmt::MakeWriter;

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

struct CaptureWriter(Arc<Mutex<Vec<u8>>>);

impl io::Write for CaptureWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("capture lock").extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Capture {
    type Writer = CaptureWriter;
    fn make_writer(&'a self) -> Self::Writer {
        CaptureWriter(Arc::clone(&self.0))
    }
}

impl Capture {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().expect("capture lock").clone()).expect("utf-8 log")
    }

    fn lines(&self) -> Vec<Value> {
        self.text()
            .lines()
            .map(|l| serde_json::from_str(l).expect("every log line is JSON"))
            .collect()
    }
}

fn capture_subscriber() -> (Capture, tracing::subscriber::DefaultGuard) {
    let capture = Capture::default();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_current_span(true)
        .with_writer(capture.clone())
        .finish();
    (capture, tracing::subscriber::set_default(subscriber))
}

fn message(line: &Value) -> &str {
    line["fields"]["message"].as_str().unwrap_or("")
}

struct FlakyAgent {
    calls: AtomicU32,
}

impl Agent for FlakyAgent {
    async fn run(&self, _task: &str) -> Result<String, PromiseError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) < 2 {
            Err(PromiseError::tool_failed(
                "search",
                "token=SECRET-IN-REASON",
            ))
        } else {
            Ok("done".to_string())
        }
    }
}

#[tokio::test]
async fn every_transition_event_sits_inside_its_promise_span() {
    let (capture, _guard) = capture_subscriber();
    let (mut engine, _rx) = Engine::new(8);
    let promise = Promise::submit(AgentId::new("researcher"), "summarize the filings").unwrap();
    let id = engine
        .submit(
            promise,
            AgentTask::completing(Duration::from_millis(10), "ok"),
        )
        .await;
    engine.wait_all().await;

    let lines = capture.lines();
    let transitions: Vec<&Value> = lines
        .iter()
        .filter(|l| message(l) == "state transition")
        .collect();
    assert_eq!(
        transitions.len(),
        2,
        "pending->running and running->resolved"
    );
    for line in transitions {
        assert_eq!(line["span"]["name"], "promise");
        assert_eq!(line["span"]["promise_id"], id.to_string());
        assert_eq!(line["span"]["agent"], "researcher");
    }
}

#[tokio::test]
async fn task_text_and_error_reasons_never_reach_the_log() {
    let (capture, _guard) = capture_subscriber();

    let (mut engine, _rx) = Engine::new(8);
    let secret_task = "email the report using password=hunter2";
    let promise = Promise::submit(AgentId::new("mailer"), secret_task).unwrap();
    engine
        .submit(
            promise,
            AgentTask::completing(Duration::from_millis(5), "sent"),
        )
        .await;
    engine.wait_all().await;

    let mut promise = Promise::submit(AgentId::new("searcher"), secret_task).unwrap();
    let agent = FlakyAgent {
        calls: AtomicU32::new(0),
    };
    let policy = RetryPolicy {
        max_attempts: 3,
        backoff: BackoffStrategy::exponential(Duration::from_millis(1), Duration::from_millis(5)),
        jitter: Jitter::None,
    };
    drive_promise(&mut promise, &agent, &policy, &mut Rng::new(1))
        .await
        .unwrap();

    let text = capture.text();
    assert!(
        text.contains("attempt failed, backing off"),
        "retry events were logged"
    );
    assert!(
        !text.contains("hunter2"),
        "task text leaked into a span or event"
    );
    assert!(
        !text.contains("SECRET-IN-REASON"),
        "error reason leaked into a span or event"
    );
    assert!(text.contains("\"error_kind\":\"tool_failed\""));
}

#[tokio::test]
async fn retries_produce_one_attempt_span_each() {
    let (capture, _guard) = capture_subscriber();
    let mut promise = Promise::submit(AgentId::new("searcher"), "find tables").unwrap();
    let agent = FlakyAgent {
        calls: AtomicU32::new(0),
    };
    let policy = RetryPolicy {
        max_attempts: 3,
        backoff: BackoffStrategy::exponential(Duration::from_millis(1), Duration::from_millis(5)),
        jitter: Jitter::None,
    };
    drive_promise(&mut promise, &agent, &policy, &mut Rng::new(1))
        .await
        .unwrap();

    let lines = capture.lines();
    let backoffs: Vec<&Value> = lines
        .iter()
        .filter(|l| message(l) == "attempt failed, backing off")
        .collect();
    assert_eq!(
        backoffs.len(),
        2,
        "attempts 0 and 1 failed; attempt 2 succeeded"
    );
    // The backoff event is emitted from the retry function's span, not from inside an attempt.
    assert_eq!(backoffs[0]["span"]["name"], "run_with_retry_async");
    assert_eq!(backoffs[0]["fields"]["attempt"], 0);
    assert_eq!(backoffs[1]["fields"]["attempt"], 1);
}

#[tokio::test]
async fn the_reaper_event_is_recorded_inside_the_promise_it_timed_out() {
    let (capture, _guard) = capture_subscriber();
    let (mut engine, _rx) = Engine::new(8);
    let (reaper, stop) = engine.spawn_reaper(Duration::from_millis(15));

    let promise = Promise::submit(AgentId::new("writer"), "draft the summary")
        .unwrap()
        .with_deadline(Duration::from_millis(30));
    let id = engine
        .submit(
            promise,
            AgentTask::completing(Duration::from_secs(5), "never"),
        )
        .await;

    let store = engine.store();
    engine.wait_all().await;
    let _ = stop.send(());
    let _ = reaper.await;

    let lines = capture.lines();
    let forced = lines
        .iter()
        .find(|l| message(l) == "reaper forced timeout")
        .expect("the reaper logged its action");
    assert_eq!(forced["span"]["name"], "promise");
    assert_eq!(forced["span"]["promise_id"], id.to_string());
    assert_eq!(forced["fields"]["deadline_ms"], 30);
    assert!(store.read().await.timing(&id).is_some());
}

#[tokio::test]
async fn timing_separates_waiting_from_running() {
    let (_capture, _guard) = capture_subscriber();
    let (mut engine, _rx) = Engine::new(8);
    let promise = Promise::submit(AgentId::new("researcher"), "summarize").unwrap();
    let id = engine
        .submit(
            promise,
            AgentTask::completing(Duration::from_millis(80), "ok"),
        )
        .await;
    let store = engine.store();
    engine.wait_all().await;

    let timing = store.read().await.timing(&id).expect("timing recorded");
    assert!(timing.wall >= Duration::from_millis(70), "{timing:?}");
    assert!(timing.wait() >= Duration::from_millis(60), "{timing:?}");
    assert!(timing.busy < timing.wall / 2, "{timing:?}");
}
