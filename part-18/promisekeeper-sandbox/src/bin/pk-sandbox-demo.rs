//! `pk-sandbox-demo`: run the probe tool through the sandbox, first with no
//! grants, then with one explicit grant at a time, then past its budgets.
//!
//! ```text
//! cargo run -p promisekeeper-sandbox --bin pk-sandbox-demo
//! ```
use std::time::Duration;

use promisekeeper::{
    drive_promise, AgentId, BackoffStrategy, Jitter, Promise, PromiseState, RetryPolicy, Rng,
};
use promisekeeper_sandbox::{Grants, Limits, SandboxedTool, WasmTool};

const PROBE: &[u8] = include_bytes!("../../tools/probe.wasm");

fn main() -> std::process::ExitCode {
    let tool = match WasmTool::new("probe", PROBE) {
        Ok(tool) => tool,
        Err(err) => {
            eprintln!("pk-sandbox-demo: {err}");
            return std::process::ExitCode::FAILURE;
        }
    };
    let dir = std::env::temp_dir().join("pk-sandbox-demo");
    std::fs::create_dir_all(&dir).expect("scratch dir");
    std::fs::write(dir.join("report.txt"), "Q3 revenue: 4.2M").expect("scratch file");
    std::env::set_var("PK_DEMO_SECRET", "hunter2");

    let none = Grants::default();
    let granted = Grants::default()
        .with_env("PK_REGION", "eu-west-1")
        .with_dir(&dir, "/data", false);
    let host_path = dir.join("report.txt").display().to_string();
    let small = Limits {
        fuel: 2_000_000,
        memory_bytes: 8 << 20,
        max_output_bytes: 4096,
    };

    let cases: Vec<(&str, String, &Grants, Limits)> = vec![
        (
            "benign work, no grants",
            "words the quick brown fox".into(),
            &none,
            small,
        ),
        (
            "read host env secret, no grants",
            "env PK_DEMO_SECRET".into(),
            &none,
            small,
        ),
        (
            "read host file by path, no grants",
            format!("read {host_path}"),
            &none,
            small,
        ),
        (
            "read file, /data granted read-only",
            "read /data/report.txt".into(),
            &granted,
            small,
        ),
        (
            "write file, /data granted read-only",
            "write /data/out.txt".into(),
            &granted,
            small,
        ),
        (
            "read env PK_REGION, granted",
            "env PK_REGION".into(),
            &granted,
            small,
        ),
        ("infinite loop, 2M fuel", "spin".into(), &none, small),
        (
            "allocate 64 MiB, 8 MiB ceiling",
            "alloc 64".into(),
            &none,
            small,
        ),
        (
            "print 1 MiB, 4 KiB output cap",
            "flood 1".into(),
            &none,
            small,
        ),
    ];

    println!("{:<38} {:>10}  result", "case", "fuel used");
    for (label, input, grants, limits) in &cases {
        match tool.run(input, grants, limits) {
            Ok(run) => println!("{label:<38} {:>10}  {}", run.fuel_used, run.stdout.trim()),
            Err(err) => println!("{label:<38} {:>10}  ERROR {} ({err})", "-", err.kind()),
        }
    }

    println!("\nThe same tool as an engine Agent, driven through a promise:");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(async {
        let policy = RetryPolicy {
            max_attempts: 1,
            backoff: BackoffStrategy::exponential(
                Duration::from_millis(10),
                Duration::from_millis(10),
            ),
            jitter: Jitter::None,
        };
        for task in ["words promises are code", "spin"] {
            let agent = SandboxedTool::new(tool.clone(), none.clone(), small);
            let mut promise = Promise::submit(AgentId::new("sandbox"), task).expect("task");
            let _ = drive_promise(&mut promise, &agent, &policy, &mut Rng::new(1)).await;
            match promise.state() {
                PromiseState::Resolved { result, .. } => {
                    println!("  {task:<26} resolved: {result}")
                }
                PromiseState::Failed { error, .. } => {
                    println!("  {task:<26} failed:   {} ({})", error.kind(), error)
                }
                other => println!("  {task:<26} {other:?}"),
            }
        }
    });
    std::process::ExitCode::SUCCESS
}
