# Part 8 — Timeouts and Cancellation

The code from Part 8: *Timeouts and Cancellation — The Reaper That Kills Hung Agents*.

Part 7 gave us one shared promise store, one spawned task per promise, and an `mpsc` channel for live status. That engine had no concept of time. A promise in `Running` could stay there forever if the agent never returned. Part 8 fixes that with two complementary mechanisms and adds cooperative cancellation via a `oneshot` channel.

## What Part 8 adds

**Two new terminal states**:
- `PromiseState::TimedOut`: the deadline elapsed before the agent produced a result.
- `PromiseState::Cancelled`: an explicit cancel was sent via `Engine::cancel`.

**Two new fields on `Promise`** (and two new methods):
- `running_since: Option<Instant>`: set by `start()`; used by the reaper to check `is_overdue()`.
- `deadline: Option<Duration>`: attached via `Promise::with_deadline(d)`.
- `time_out()` / `cancel()`: transition methods for the new terminal states.

**Three-arm `select!` in `run_promise_task`**: the core pattern of Part 8.
```
agent work ──────────── fires: apply outcome → Resolved or Failed
deadline timer ──────── fires: → TimedOut
cancel receiver ─────── fires: → Cancelled
```
When no deadline is supplied, it falls back to two arms (agent work vs. cancellation); the reaper handles timeouts for those promises.

**`Engine::cancel(id)`**: retrieves the stored `oneshot::Sender`, fires the signal, and returns whether the signal was sent. Returns `false` once the promise has already reached a terminal state (the sender was cleaned up by the terminal-state helper).

**`Engine::spawn_reaper(interval)`**: background task that calls `PromiseStore::overdue_running()` every `interval` and forces matching promises to `TimedOut`. It also fires the cancellation signal so the still-running task exits cleanly. The reaper is the safety net for tasks whose `select!` missed the deadline (task panic, no per-task deadline set, etc.).

**Two new CLI commands**:
- `pk deadline`: submits promises with per-task deadlines; some resolve, some time out.
- `pk cancel`: submits a slow promise, waits briefly, then cancels it.
- `pk reaper`: submits slow promises without per-task deadlines; the reaper forces them to `TimedOut`.

## Layout

```
part-08/
  Cargo.toml                # [workspace], same deps as Part 7 — no new crates
  promisekeeper/
    src/lib.rs              # all Part 7 types + TimedOut/Cancelled states,
                            #   time_out_promise/cancel_promise helpers,
                            #   three-arm select! in run_promise_task,
                            #   Engine::cancel, Engine::spawn_reaper
  pk/
    src/main.rs             # all Part 7 commands + deadline, cancel, reaper
```

## Run it

From inside `part-08/`.

### Deadline demo (select! in action)

Six promises with think-times 150ms … 900ms against a 500ms deadline. The first three resolve; the last three time out:

```bash
cargo run -p pk -- deadline --count 6 --base-ms 150 --deadline-ms 500
```

```
engine started: 6 promises, deadline 500ms (agent: researcher)
  submitted: [d168eff8-...] (think: 150ms, deadline: 500ms — should resolve)
  submitted: [de4c4ed5-...] (think: 300ms, deadline: 500ms — should resolve)
  submitted: [8371cff0-...] (think: 450ms, deadline: 500ms — should resolve)
  submitted: [5475c41b-...] (think: 600ms, deadline: 500ms — should time out)
  submitted: [deb9c6e0-...] (think: 750ms, deadline: 500ms — should time out)
  submitted: [6cb67b96-...] (think: 900ms, deadline: 500ms — should time out)
  started:   [d168eff8-...] by researcher
  started:   [de4c4ed5-...] by researcher
  ...
  completed: [d168eff8-...] -> result of task #1
  completed: [de4c4ed5-...] -> result of task #2
  completed: [8371cff0-...] -> result of task #3
  timed out: [6cb67b96-...]
  timed out: [5475c41b-...]
  timed out: [deb9c6e0-...]
done in ~516ms
```

### Cancellation demo

```bash
cargo run -p pk -- cancel --think-ms 5000 --wait-ms 100
```

```
submitted: think 5000ms, will cancel after 100ms
  promise id: [303fc583-...]
  sending cancel signal...
  cancel sent: true
  started:   [303fc583-...] by researcher
  cancelled: [303fc583-...]
```

### Reaper demo

Slow promises with no per-task deadline; the reaper forces them:

```bash
cargo run -p pk -- reaper --count 3 --think-ms 2000 --deadline-ms 400 --reaper-interval-ms 100
```

## Verification

Run from inside `part-08/`. All pass clean, no warnings:

```
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo build
cargo test
```

Recorded results (Rust 1.95.0, tokio 1.54.1):

- `cargo fmt --check` — exit 0
- `cargo clippy --all-targets -- -D warnings` — exit 0, `Finished dev profile`
- `cargo build` — exit 0, `Finished dev profile`
- `cargo test` — exit 0, 18 passed (13 in `promisekeeper`, 5 in `pk`), 0 failed.
  Two tests (`cancel_returns_false_after_promise_resolves` and `reaper_forces_overdue_promise_to_timed_out`) use real wall time because `Promise::is_overdue()` calls `std::time::Instant::elapsed()`, which does not respect tokio's virtual clock. Total real time: ~400ms.

## Where this goes

**Part 9** turns the six promise states (`Pending`, `Running`, `Resolved`, `Failed`, `TimedOut`, `Cancelled`) into a compiler-enforced state machine. Invalid transitions — `Pending` directly to `Resolved`, or `TimedOut` to `Cancelled` — become type errors rather than runtime panics. The `run_promise_task` function becomes impossible to write incorrectly.
