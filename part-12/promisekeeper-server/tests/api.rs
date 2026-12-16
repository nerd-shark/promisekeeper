//! End-to-end tests: real requests through the real router, no sockets.
//! Time is paused, so a "5 second" task finishes instantly and the tests are
//! deterministic.

use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use promisekeeper::{AgentId, PromiseError};
use promisekeeper_server::error::classify;
use promisekeeper_server::{app, new_state, Config};
use serde_json::{json, Value};
use tower::ServiceExt;

fn router(config: Config) -> Router {
    app(new_state(config))
}

async fn call(
    app: &Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, axum::http::HeaderMap, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let request = match body {
        Some(json) => builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    };
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, headers, value)
}

async fn submit(app: &Router, body: Value) -> String {
    let (status, _, value) = call(app, Method::POST, "/promises", None, Some(body)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{value}");
    value["id"].as_str().unwrap().to_string()
}

async fn state_of(app: &Router, id: &str) -> Value {
    let (status, _, value) = call(app, Method::GET, &format!("/promises/{id}"), None, None).await;
    assert_eq!(status, StatusCode::OK);
    value
}

#[tokio::test(start_paused = true)]
async fn a_submitted_promise_runs_and_resolves() {
    let app = router(Config::default());
    let id = submit(
        &app,
        json!({"agent": "researcher", "task": "summarize", "think_ms": 50}),
    )
    .await;

    // The spawned task may or may not have been polled yet.\n    let early = state_of(&app, &id).await;\n    assert!(matches!(early["state"].as_str(), Some("pending" | "running")));
    tokio::time::sleep(Duration::from_millis(200)).await;

    let done = state_of(&app, &id).await;
    assert_eq!(done["state"], "resolved");
    assert_eq!(done["result"], "result of: summarize");
    assert!(done.get("task").is_none(), "the task text is not echoed");
}

#[tokio::test(start_paused = true)]
async fn a_slow_task_with_a_deadline_times_out() {
    let app = router(Config::default());
    let id = submit(
        &app,
        json!({"agent": "a", "task": "slow", "think_ms": 5000, "deadline_ms": 100}),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let view = state_of(&app, &id).await;
    assert_eq!(view["state"], "timed_out");
    assert_eq!(view["deadline_ms"], 100);
}

#[tokio::test(start_paused = true)]
async fn an_agent_that_gives_up_is_failed_with_its_error() {
    let app = router(Config::default());
    let id = submit(
        &app,
        json!({"agent": "a", "task": "t", "think_ms": 10, "fail": true}),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let view = state_of(&app, &id).await;
    assert_eq!(view["state"], "failed");
    assert_eq!(view["error"], "agent 'a' timed out after 30s");
}

#[tokio::test(start_paused = true)]
async fn delete_cancels_a_running_promise() {
    let app = router(Config::default());
    let id = submit(&app, json!({"agent": "a", "task": "t", "think_ms": 5000})).await;

    let (status, _, body) =
        call(&app, Method::DELETE, &format!("/promises/{id}"), None, None).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(body["cancel"], "requested");

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(state_of(&app, &id).await["state"], "cancelled");
}

#[tokio::test(start_paused = true)]
async fn cancelling_a_finished_promise_is_a_conflict() {
    let app = router(Config::default());
    let id = submit(&app, json!({"agent": "a", "task": "t", "think_ms": 10})).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (status, _, body) =
        call(&app, Method::DELETE, &format!("/promises/{id}"), None, None).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "illegal_transition");
    assert_eq!(
        body["error"]["message"],
        "illegal transition: 'cancel' while resolved"
    );
}

#[tokio::test(start_paused = true)]
async fn an_unknown_id_is_404_for_status_and_cancel() {
    let app = router(Config::default());
    let (status, _, body) = call(&app, Method::GET, "/promises/not-an-id", None, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "not_found");
    assert!(
        !body.to_string().contains("not-an-id"),
        "the input is not echoed"
    );

    let (status, _, _) = call(&app, Method::DELETE, "/promises/not-an-id", None, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test(start_paused = true)]
async fn list_returns_promises_in_submission_order() {
    let app = router(Config::default());
    let first = submit(&app, json!({"agent": "a", "task": "one"})).await;
    let second = submit(&app, json!({"agent": "b", "task": "two"})).await;
    let (status, _, body) = call(&app, Method::GET, "/promises", None, None).await;
    assert_eq!(status, StatusCode::OK);
    let ids: Vec<&str> = body
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec![first.as_str(), second.as_str()]);
}

#[tokio::test(start_paused = true)]
async fn bad_bodies_are_refused_at_the_edge() {
    let app = router(Config::default());
    let secret = "SECRET-TASK-TEXT";

    // Empty task: the Part 4 rule, now a 422.
    let (status, _, body) = call(
        &app,
        Method::POST,
        "/promises",
        None,
        Some(json!({"agent": "a", "task": "  "})),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["code"], "invalid_task");

    // Oversized task.
    let big = "x".repeat(9_000);
    let (status, _, _) = call(
        &app,
        Method::POST,
        "/promises",
        None,
        Some(json!({"agent": "a", "task": big})),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

    // Rules this API adds.
    for bad in [
        json!({"agent": "", "task": secret}),
        json!({"agent": "a", "task": secret, "think_ms": 600000}),
        json!({"agent": "a", "task": secret, "deadline_ms": 0}),
    ] {
        let (status, _, body) = call(&app, Method::POST, "/promises", None, Some(bad)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            !body.to_string().contains(secret),
            "task text must not be echoed"
        );
    }

    // Unknown field and wrong type are rejected by serde before any handler code.
    let (_, _, body) = call(
        &app,
        Method::POST,
        "/promises",
        None,
        Some(json!({"agent": "a", "task": "SECRET-TASK-TEXT", "deadline": 5})),
    )
    .await;
    assert_eq!(body["error"]["code"], "malformed_body");
    assert!(!body.to_string().contains("SECRET"));
    let (status, _, _) = call(
        &app,
        Method::POST,
        "/promises",
        None,
        Some(json!({"agent": "a", "task": "t", "deadline": 5})),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, _, _) = call(
        &app,
        Method::POST,
        "/promises",
        None,
        Some(json!({"agent": "a", "task": 7})),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

    // Nothing above created a promise.
    let (_, _, list) = call(&app, Method::GET, "/promises", None, None).await;
    assert_eq!(list.as_array().unwrap().len(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_body_over_the_limit_is_413() {
    let app = router(Config::default());
    let huge = "y".repeat(40_000);
    let (status, _, _) = call(
        &app,
        Method::POST,
        "/promises",
        None,
        Some(json!({"agent": "a", "task": huge})),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test(start_paused = true)]
async fn a_full_service_answers_503() {
    let app = router(Config {
        api_token: None,
        max_promises: 2,
    });
    submit(&app, json!({"agent": "a", "task": "1"})).await;
    submit(&app, json!({"agent": "a", "task": "2"})).await;
    let (status, _, body) = call(
        &app,
        Method::POST,
        "/promises",
        None,
        Some(json!({"agent": "a", "task": "3"})),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error"]["code"], "queue_full");
}

#[tokio::test(start_paused = true)]
async fn the_token_gates_promises_but_not_health() {
    let app = router(Config {
        api_token: Some("s3cret".into()),
        ..Config::default()
    });

    let (status, _, _) = call(&app, Method::GET, "/health", None, None).await;
    assert_eq!(status, StatusCode::OK);

    let (status, headers, body) = call(&app, Method::GET, "/promises", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(headers[header::WWW_AUTHENTICATE], "Bearer");
    assert_eq!(body["error"]["code"], "unauthorized");

    let (status, _, _) = call(&app, Method::GET, "/promises", Some("wrong"), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, _, _) = call(&app, Method::GET, "/promises", Some("s3cret"), None).await;
    assert_eq!(status, StatusCode::OK);
}

#[test]
fn every_promise_error_has_a_status() {
    let id = promisekeeper::PromiseId::new();
    let cases = [
        (
            PromiseError::InvalidTask(promisekeeper::InvalidTask::Empty),
            422,
            "invalid_task",
        ),
        (PromiseError::NotFound { id }, 404, "not_found"),
        (PromiseError::QueueFull { capacity: 1 }, 503, "queue_full"),
        (
            PromiseError::RateLimited {
                retry_after_secs: 7,
            },
            429,
            "rate_limited",
        ),
        (
            PromiseError::AgentTimeout {
                agent: AgentId::new("a"),
                waited_secs: 1,
            },
            504,
            "agent_timeout",
        ),
        (PromiseError::tool_failed("t", "r"), 502, "tool_failed"),
        (
            PromiseError::IllegalTransition {
                from: "resolved",
                event: "cancel",
            },
            409,
            "illegal_transition",
        ),
    ];
    for (err, status, code) in cases {
        let (got_status, got_code) = classify(&err);
        assert_eq!((got_status.as_u16(), got_code), (status, code), "{err}");
    }
}

#[tokio::test]
async fn rate_limited_sets_retry_after() {
    use axum::response::IntoResponse;
    let response = promisekeeper_server::error::ApiError::Promise(PromiseError::RateLimited {
        retry_after_secs: 7,
    })
    .into_response();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(response.headers()[header::RETRY_AFTER], "7");
}
