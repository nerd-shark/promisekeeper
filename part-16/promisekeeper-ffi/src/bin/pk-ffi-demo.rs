//! `pk-ffi-demo`: call the C tool library through the safe wrapper, show how its failures arrive
//! as typed errors, then drive a promise through the engine with a C tool as the agent.
//!
//! ```text
//! cargo run -p promisekeeper-ffi --bin pk-ffi-demo
//! ```

use promisekeeper::{drive_promise, AgentId, Promise, RetryPolicy, Rng};
use promisekeeper_ffi::{CTool, CToolAgent, MAX_INPUT_BYTES};

#[tokio::main]
async fn main() -> std::process::ExitCode {
    println!("-- C tools through the safe wrapper --");
    for (tool, input) in [
        ("digest", "summarize the Q3 10-K filings"),
        ("upper", "héllo, wörld"),
    ] {
        match CTool::open(tool).and_then(|t| t.run(input)) {
            Ok(out) => println!("{tool:<7} {input:?} -> {out}"),
            Err(err) => {
                eprintln!("pk-ffi-demo: {err}");
                return std::process::ExitCode::FAILURE;
            }
        }
    }

    println!("\n-- failures arrive as typed errors, not null pointers --");
    let digest = CTool::open("digest").expect("digest exists");
    let too_long = "x".repeat(MAX_INPUT_BYTES + 1);
    let cases: [(&str, &str); 3] = [
        ("empty input", ""),
        ("input with a NUL byte", "ab\0cd"),
        ("input over the C limit", &too_long),
    ];
    for (label, input) in cases {
        match digest.run(input) {
            Ok(out) => println!("{label:<24} -> unexpected success: {out}"),
            Err(err) => println!("{label:<24} -> {err} [label: {}]", err.label()),
        }
    }
    match CTool::open("nope") {
        Ok(_) => println!("unknown tool             -> unexpected success"),
        Err(err) => println!("{:<24} -> {err} [label: {}]", "unknown tool", err.label()),
    }

    println!("\n-- the C tool as an engine Agent --");
    let agent = CToolAgent::new("digest");
    let policy = RetryPolicy::default_for_agents();
    let mut rng = Rng::new(7);
    for task in ["summarize the Q3 10-K filings".to_owned(), too_long] {
        let mut promise = Promise::submit(AgentId::new("researcher"), task).expect("valid task");
        let outcome = drive_promise(&mut promise, &agent, &policy, &mut rng).await;
        let shown = match outcome {
            Ok(out) => format!("resolved: {out}"),
            Err(err) => format!("failed: {err} (retryable: {})", err.is_retryable()),
        };
        println!("promise {} -> {shown}", &promise.id().to_string()[..8]);
    }
    std::process::ExitCode::SUCCESS
}
