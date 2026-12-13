# Part 11: The Orchestrator CLI

The code from Part 11: *The Orchestrator CLI: Submit, Watch, Cancel, Ship*.

Parts 7 and 8 built an engine you could only drive from demo commands. Part 11 gives `pk` a command surface you would put in a script: a JSON task file, a live terminal view, exit codes a shell can branch on, and a release workflow that builds binaries. The library (`promisekeeper/`) is unchanged from Part 10. Every change is in `pk/`.

This part builds on Part 10 (`part-10/`), which is on `feature/part-10-testing-proptest` and not yet merged to `main`.

## What Part 11 adds

**Commands**

| Command | What it does |
|---|---|
| `pk submit --agent A --task T` | One task, wait for it. Same validation and exit codes as a batch. |
| `pk batch FILE` | Every task in a JSON file, one line per engine event, then a summary table. |
| `pk watch FILE` | The same run with a live `indicatif` dashboard: one spinner row per promise and an overall bar. |
| `pk validate FILE` | Check a file without running it and print how long the check took. |

Common flags on `batch` and `watch`: `--deadline-ms N` (default deadline), `--cancel NUMBER@MS` (repeatable), `--sequential` (validate on one thread).

**The engine runs inside the process.** There is no `pk status <id>` or `pk cancel <id>` as separate commands, because a second `pk` process would have no way to reach the first one's engine. Part 11 keeps the proposal's vocabulary like this: *status* is the summary table printed after every run, and *cancel* is `--cancel NUMBER@MS`, which sends the Part 8 cancellation signal to that task. Separate commands arrive when the engine becomes a service in Part 12.

**Exit codes**

| Code | Meaning |
|---|---|
| 0 | every promise resolved |
| 1 | internal error (I/O failure, panicked task) |
| 2 | usage error (from `clap`) |
| 3 | the task file or a flag is invalid (you can fix it) |
| 4 | at least one promise failed or timed out |
| 5 | nothing failed, but at least one promise was cancelled |

**Task file** (`examples/tasks.json`): a JSON array of `{ "agent", "task", "think_ms"?, "deadline_ms"?, "fail"? }`. Unknown fields are rejected. `fail: true` makes the simulated agent give up. Validation reports every bad entry at once, in file order.

**`rayon`.** Validation of the entries runs on the `rayon` pool (`par_iter`), because each entry is independent. Parsing the JSON, and the engine itself (async, `tokio`), stay as they were. See the measurements in the article's run output: on this 8-thread machine there is no measurable difference at 1,000 tasks, and the parallel path is roughly 3 to 5 times faster at 100,000 and 1,000,000. The engine's submit path is not parallelised.

**Release workflow.** `.github/workflows/release-pk.yml` (repo root) builds `pk` for four targets on a `pk-v*` tag and attaches archives to a GitHub Release.

## Layout

```
part-11/
  Cargo.toml                   # adds indicatif and rayon to [workspace.dependencies]
  examples/tasks.json          # six tasks: resolve, time out, fail, cancel
  promisekeeper/               # unchanged from Part 10 (engine, lifecycle, tests)
  pk/
    src/main.rs                # clap surface, command dispatch, exit code mapping
    src/tasks.rs               # task file: parse, validate (rayon), TaskSpec
    src/run.rs                 # run a batch through the engine; Fate, CancelAt
    src/report.rs              # Plain, Live (indicatif) and the summary table
    src/exit.rs                # Exit codes, InputError, exit_for
```

## Run it

From inside `part-11/`:

```bash
cargo test                                                   # 63 tests
cargo run -p pk -- batch examples/tasks.json --deadline-ms 2000 --cancel 6@800
cargo run -p pk -- watch examples/tasks.json --deadline-ms 2000
cargo run -p pk -- submit --agent researcher --task "summarize the Q3 filings"
echo $?                                                      # the exit code
```

Install it from a checkout: `cargo install --path part-11/pk`.

## Verification

Run from `part-11/` (Rust 1.95.0, Windows, `x86_64-pc-windows-msvc`):

- `cargo fmt --check`: exit 0
- `cargo clippy --all-targets -- -D warnings`: exit 0
- `cargo test`: exit 0, 63 passed (22 in `pk`, 38 in `promisekeeper`, 3 doctests)
- `cargo build --release -p pk`: exit 0, 1,583,616 bytes on Windows

## Caveats

- **No live frames were captured.** `watch` draws only when stderr is a terminal and falls back to the `batch` output otherwise. The dashboard is covered by one test that checks its counters without a terminal; I did not record a screenshot or GIF of it.
- **The release workflow has not been run.** `cross` is not installed on the machine that built this part, so the Linux and macOS targets and the GitHub Release step are configuration only. The Windows binary above is the only one built.
- **`cargo install --git` does not work for this repo.** Every `part-NN/` has its own `pk` package, so Cargo cannot pick one. Use `--path`, or the release archives once the workflow has run.
- **Simulated agents.** `think_ms` is a sleep and `fail` is a canned outcome, as in earlier parts. There are no API keys and nothing to stub.
- **Task numbers in `--cancel` are 1-based file positions**, not promise ids.
- Part 10's `pk` demo commands (`concurrent`, `deadline`, `reaper`, `batch --capacity`) are gone from this part's `pk`. Their library code is still in `promisekeeper/`, and `part-10/` still runs them.

## Where this goes

Part 12 wraps the engine in an `axum` HTTP service, and `pk` becomes a client of it. That is where separate `status` and `cancel` commands become possible.
