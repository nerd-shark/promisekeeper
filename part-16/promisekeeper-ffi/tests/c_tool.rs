//! Tests of the safe wrapper against the real compiled C library (no mocks).

use promisekeeper::{drive_promise, AgentId, Promise, PromiseState, RetryPolicy, Rng};
use promisekeeper_ffi::{CTool, CToolAgent, CToolError, MAX_INPUT_BYTES};

/// An independent FNV-1a 64 in Rust. If the C code and this disagree, one of them is wrong.
fn fnv1a64(s: &str) -> u64 {
    s.bytes().fold(0xcbf29ce484222325, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x100000001b3)
    })
}

#[test]
fn digest_matches_an_independent_rust_implementation() {
    let tool = CTool::open("digest").unwrap();
    let input = "summarize the Q3 10-K filings";
    let expected = format!("fnv1a64:{:016x}:{}", fnv1a64(input), input.len());
    assert_eq!(tool.run(input).unwrap(), expected);
}

#[test]
fn upper_changes_ascii_and_leaves_other_utf8_alone() {
    let tool = CTool::open("upper").unwrap();
    assert_eq!(tool.run("héllo, wörld").unwrap(), "HéLLO, WöRLD");
}

#[test]
fn one_handle_can_run_many_times() {
    let tool = CTool::open("upper").unwrap();
    for i in 0..1_000 {
        assert_eq!(tool.run(&format!("job {i}")).unwrap(), format!("JOB {i}"));
    }
}

#[test]
fn an_unknown_tool_is_a_typed_error() {
    assert_eq!(
        CTool::open("nope").unwrap_err(),
        CToolError::UnknownTool("nope".to_owned())
    );
}

#[test]
fn a_nul_byte_is_refused_before_the_call() {
    let tool = CTool::open("digest").unwrap();
    assert_eq!(tool.run("ab\0cd").unwrap_err(), CToolError::InteriorNul(2));
    assert_eq!(
        CTool::open("di\0gest").unwrap_err(),
        CToolError::InteriorNul(2)
    );
}

#[test]
fn c_status_codes_map_to_labels() {
    let tool = CTool::open("digest").unwrap();
    assert_eq!(tool.run("").unwrap_err().label(), "empty_input");
    let at_limit = "x".repeat(MAX_INPUT_BYTES);
    assert!(tool.run(&at_limit).is_ok());
    let over = "x".repeat(MAX_INPUT_BYTES + 1);
    let err = tool.run(&over).unwrap_err();
    assert_eq!(err.label(), "input_too_long");
    assert_eq!(
        err.to_string(),
        "C tool failed: input longer than PK_MAX_INPUT (status 3)"
    );
}

#[tokio::test]
async fn the_agent_resolves_a_promise_through_the_c_library() {
    let mut promise = Promise::submit(AgentId::new("researcher"), "audit the vendor list").unwrap();
    let agent = CToolAgent::new("upper");
    let mut rng = Rng::new(1);
    let out = drive_promise(
        &mut promise,
        &agent,
        &RetryPolicy::default_for_agents(),
        &mut rng,
    )
    .await
    .unwrap();
    assert_eq!(out, "AUDIT THE VENDOR LIST");
    assert!(matches!(promise.state(), PromiseState::Resolved { .. }));
}

#[tokio::test]
async fn a_c_failure_becomes_a_failed_promise_with_a_fixed_reason() {
    let task = "x".repeat(MAX_INPUT_BYTES + 1);
    let mut promise = Promise::submit(AgentId::new("researcher"), task).unwrap();
    let agent = CToolAgent::new("digest");
    let mut rng = Rng::new(1);
    let err = drive_promise(
        &mut promise,
        &agent,
        &RetryPolicy::default_for_agents(),
        &mut rng,
    )
    .await
    .unwrap_err();
    assert_eq!(err.to_string(), "tool 'digest' failed: input_too_long");
    assert!(matches!(promise.state(), PromiseState::Failed { .. }));
}
