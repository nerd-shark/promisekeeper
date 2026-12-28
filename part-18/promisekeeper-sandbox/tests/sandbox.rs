//! The sandbox, tested against the real compiled probe tool (`tools/probe.wasm`).
use promisekeeper::{Agent, PromiseError};
use promisekeeper_sandbox::{Grants, Limits, SandboxError, SandboxedTool, WasmTool};

const PROBE: &[u8] = include_bytes!("../tools/probe.wasm");

fn probe() -> WasmTool {
    WasmTool::new("probe", PROBE).expect("probe.wasm compiles")
}

fn run(input: &str, grants: &Grants, limits: &Limits) -> Result<String, SandboxError> {
    probe()
        .run(input, grants, limits)
        .map(|r| r.stdout.trim().to_string())
}

fn scratch_dir(name: &str, file: &str, text: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("pk-part15-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(file), text).unwrap();
    dir
}

#[test]
fn benign_tool_runs_and_reports_fuel() {
    let run = probe()
        .run(
            "words one two three",
            &Grants::default(),
            &Limits::default(),
        )
        .unwrap();
    assert_eq!(run.stdout.trim(), "OK 3");
    assert!(run.fuel_used > 0);
}

#[test]
fn host_environment_is_invisible_by_default() {
    std::env::set_var("PK_PART15_SECRET", "hunter2");
    let out = run(
        "env PK_PART15_SECRET",
        &Grants::default(),
        &Limits::default(),
    )
    .unwrap();
    assert!(out.starts_with("DENIED"), "{out}");
    assert!(!out.contains("hunter2"));
}

#[test]
fn granted_env_var_is_visible_and_only_that_one() {
    std::env::set_var("PK_PART15_OTHER", "nope");
    let grants = Grants::default().with_env("PK_REGION", "eu-west-1");
    let limits = Limits::default();
    assert_eq!(
        run("env PK_REGION", &grants, &limits).unwrap(),
        "OK PK_REGION=eu-west-1"
    );
    assert!(run("env PK_PART15_OTHER", &grants, &limits)
        .unwrap()
        .starts_with("DENIED"));
}

#[test]
fn no_file_access_without_a_preopen() {
    let dir = scratch_dir("denied", "note.txt", "top secret");
    let path = dir.join("note.txt");
    let out = run(
        &format!("read {}", path.display()),
        &Grants::default(),
        &Limits::default(),
    )
    .unwrap();
    assert!(out.starts_with("DENIED"), "{out}");
    assert!(!out.contains("top secret"));
}

#[test]
fn read_only_grant_allows_reads_and_blocks_writes() {
    let dir = scratch_dir("ro", "note.txt", "hello from the host");
    let grants = Grants::default().with_dir(&dir, "/data", false);
    let limits = Limits::default();
    let read = run("read /data/note.txt", &grants, &limits).unwrap();
    assert_eq!(read, "OK 19 bytes: hello from the host");
    let write = run("write /data/new.txt", &grants, &limits).unwrap();
    assert!(write.starts_with("DENIED"), "{write}");
    assert!(!dir.join("new.txt").exists());
}

#[test]
fn granted_directory_does_not_expose_its_parent() {
    let dir = scratch_dir("escape", "note.txt", "inside");
    std::fs::write(
        dir.parent().unwrap().join("pk-part15-outside.txt"),
        "outside",
    )
    .unwrap();
    let grants = Grants::default().with_dir(&dir, "/data", false);
    let out = run(
        "read /data/../pk-part15-outside.txt",
        &grants,
        &Limits::default(),
    )
    .unwrap();
    assert!(out.starts_with("DENIED"), "{out}");
}

#[test]
fn writable_grant_allows_writes_inside_the_directory() {
    let dir = scratch_dir("rw", "note.txt", "x");
    let grants = Grants::default().with_dir(&dir, "/data", true);
    let out = run("write /data/out.txt", &grants, &Limits::default()).unwrap();
    assert_eq!(out, "OK wrote /data/out.txt");
    assert_eq!(
        std::fs::read_to_string(dir.join("out.txt")).unwrap(),
        "written by the tool"
    );
}

#[test]
fn infinite_loop_runs_out_of_fuel() {
    let limits = Limits {
        fuel: 1_000_000,
        ..Limits::default()
    };
    let err = run("spin", &Grants::default(), &limits).unwrap_err();
    assert!(matches!(err, SandboxError::OutOfFuel), "{err:?}");
}

#[test]
fn memory_hog_hits_the_ceiling() {
    let limits = Limits {
        memory_bytes: 8 * 1024 * 1024,
        ..Limits::default()
    };
    let err = run("alloc 64", &Grants::default(), &limits).unwrap_err();
    assert!(matches!(err, SandboxError::MemoryLimit { .. }), "{err:?}");
}

#[test]
fn modest_allocation_fits_under_the_ceiling() {
    let out = run("alloc 2", &Grants::default(), &Limits::default()).unwrap();
    assert_eq!(out, "OK allocated 2 MiB");
}

#[test]
fn output_flood_is_stopped() {
    let limits = Limits {
        max_output_bytes: 4096,
        ..Limits::default()
    };
    let err = run("flood 1", &Grants::default(), &limits).unwrap_err();
    assert!(matches!(err, SandboxError::Trap(_)), "{err:?}");
}

#[test]
fn garbage_bytes_are_a_load_error() {
    assert!(matches!(
        WasmTool::new("bad", b"not wasm"),
        Err(SandboxError::Load(_))
    ));
}

#[tokio::test]
async fn sandboxed_tool_is_an_agent_and_maps_failures_to_tool_failed() {
    let limits = Limits {
        fuel: 1_000_000,
        ..Limits::default()
    };
    let tool = SandboxedTool::new(probe(), Grants::default(), limits);
    assert_eq!(tool.run("words a b").await.unwrap(), "OK 2");
    match tool.run("spin").await.unwrap_err() {
        PromiseError::ToolFailed { tool, reason } => {
            assert_eq!(tool, "probe");
            assert_eq!(reason, "out_of_fuel");
        }
        other => panic!("unexpected {other:?}"),
    }
}
