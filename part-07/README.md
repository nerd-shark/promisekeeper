# Part 7 — The Concurrent Engine

The code from Part 7: *The Concurrent Engine: Shared State Without Data Races in Rust*.

Part 6 gave every spawned task its own `Promise`, so there was no shared state and no lock. That worked for learning async mechanics. This chapter replaces it with the real engine: one shared promise store, one spawned task per in-flight promise, and an `mpsc` channel feeding live status updates. The same ownership rules that prevented two function calls from aliasing the same value in Part 2 now prevent data races across threads — enforced at compile time.

## What Part 7 adds

- **`PromiseState::Failed(PromiseError)`** and **`Promise::fail()`**: a terminal failure state for promises the engine could not complete. Part 9 makes the state transitions a compiler-enforced state machine; this chapter adds the states.
- **`StatusUpdate`**: the `enum` for mpsc messages. Each spawned task sends one `Started`, then one `Completed` or `Failed`. The watcher reads these without touching the store.
- **`PromiseStore`**: a `HashMap<PromiseId, Promise>` wrapped in `Arc<RwLock<>>`. Not visible in construction; callers go through `Engine::new`.
- **`SharedStore`**: a type alias for `Arc<RwLock<PromiseStore>>`. Written once, cloned cheaply.
- **`run_promise_task`** (private): the async function spawned per promise. Embodies the core design rule: every write lock is scoped to a `{}` block with no `.await` inside. The `std::sync::Mutex` guard held across `.await` is a compile error; this function uses `tokio::sync::RwLock` and scoped guards to avoid it.
- **`Engine`**: holds the `SharedStore`, the status sender, and every `JoinHandle`. `submit` inserts a promise and spawns a task; `wait_all` awaits all handles and drops `self`, closing the channel.
- **`pk watch`**: the new subcommand. Submits promises to the engine, spawns a watcher that reads the status channel, and prints live updates.

## Layout

```
part-07/
  Cargo.toml                # [workspace], adds tokio's `sync` feature
  promisekeeper/
    src/lib.rs              # all Part 6 types + StatusUpdate, PromiseStore,
                            #   Engine, run_promise_task
  pk/
    src/main.rs             # all Part 6 commands + watch
```

## Run it

From inside `part-07/`.

The main demo is `watch`. It submits five promises to the engine and prints live status updates as they complete:

```bash
cargo run -p pk -- watch --count 5 --base-ms 100
```

```
engine started: 5 promises (agent: researcher)
  submitted: [4be35e42-...] (think: 100ms)
  submitted: [21dd4e23-...] (think: 200ms)
  submitted: [d0f5b647-...] (think: 300ms)
  submitted: [540880f0-...] (think: 400ms)
  submitted: [d99402ce-...] (think: 500ms)
  started:   [4be35e42-...] by researcher
  started:   [21dd4e23-...] by researcher
  started:   [d0f5b647-...] by researcher
  started:   [540880f0-...] by researcher
  started:   [d99402ce-...] by researcher
  completed: [4be35e42-...] → result of task #1
  completed: [21dd4e23-...] → result of task #2
  completed: [d0f5b647-...] → result of task #3
  completed: [540880f0-...] → result of task #4
  completed: [d99402ce-...] → result of task #5
all 5 promises done in ~505ms
```

All five tasks start immediately, complete in staggered order, and the total wall time is close to the slowest task (500ms), not the sum (1,500ms). The store is shared across all five tasks; the channel is the only place state leaks out.

The other three commands carry over from Part 6 unchanged. `submit --fail-times N` drives the async retry policy, `batch` demonstrates backpressure, and `concurrent` shows raw `tokio::spawn` with per-task promise ownership.

## Verification

Run from inside `part-07/`. All pass clean, no warnings:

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
- `cargo test` — exit 0, 17 passed (13 in `promisekeeper`, 4 in `pk`), 0 failed. The engine tests use `#[tokio::test(start_paused = true)]` so timers complete in virtual time.
- Real CLI runs: `watch --count 5 --base-ms 100` (all 5 promises resolved, ~505ms, exit 0); `submit`, `batch`, `concurrent` all pass as before.

## Where this goes

**Part 8** adds timeouts and cancellation via `tokio::select!`: a promise task races against a deadline, and the engine has a reaper that cancels stragglers and marks them `Failed`. The `run_promise_task` function in this chapter is what Part 8 wraps in a `select!` branch.
