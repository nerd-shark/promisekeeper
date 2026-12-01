# Part 9 — The Lifecycle State Machine

The code from Part 9: *The Lifecycle State Machine: Making Illegal Promise States Impossible*.

Part 8 gave `PromiseState` six variants, but nothing tied them together. Any method could move a promise from any state to any other, and `running_since` rode along on every promise whether or not it meant anything. Part 9 makes each state own only the data valid in that state, and sends every change through one checked function.

## What Part 9 adds

**Data-carrying `PromiseState`**: each variant holds only what is true in that state.

```rust
pub enum PromiseState {
    Pending,
    Running { started_at: Instant },
    Resolved { result: String, finished_at: Instant },
    Failed { error: PromiseError, finished_at: Instant },
    TimedOut { deadline: Duration },
    Cancelled { finished_at: Instant },
}
```

A `Resolved` value cannot exist without its `result`. `Promise::running_since` is gone; the start time lives in `Running`.

**`transition(state, event)`**: the one place a state changes. It matches on the pair and returns `Err(Box<BadTransition>)` for any illegal one. The legal pairs are `Pending + Start` and `Running + Finish | Fail | Expire | Cancel`. `Promise::start`, `resolve`, `fail`, `time_out`, and `cancel` now return `Result<(), Box<BadTransition>>` and leave the state untouched on an illegal move.

**Newtypes**: `TokenCount` and `ComputeMillis` join `PromiseId` and `AgentId` (Part 18 uses them for cost accounting).

**Typestate `Task<S>`**: `Task<Submitted>` -> `Task<InFlight>` -> `Task<Done>`. `resolve` exists only on `Task<InFlight>`, and each step consumes the old value. Two `compile_fail` doctests prove it. The shared store keeps the runtime enum, because many readers share it.

**`StoredState` (serde)**: the same lifecycle with wall-clock milliseconds, because `Instant` cannot be persisted. `PromiseState::to_stored(&WallClock)` converts. Deserializing a `resolved` row with no `result` fails. Sets up Part 13.

**Two error variants**: `PromiseError::NotFound` replaces Part 8's use of `InvalidTask::Empty` for a missing promise id, and `PromiseError::IllegalTransition` carries a rejected transition into the engine's status updates.

**Engine behavior change**: `time_out_promise` and `cancel_promise` return `Option<StatusUpdate>`. A timer or cancel that arrives after a promise has finished is dropped instead of overwriting the finished state.

## Layout

```
part-09/
  Cargo.toml                # [workspace]; adds serde (derive) and serde_json (tests)
  promisekeeper/
    src/lib.rs              # PromiseState, Event, transition, BadTransition,
                            #   TokenCount, ComputeMillis, Task<S>,
                            #   StoredState, WallClock + Part 8 engine on top
  pk/
    src/main.rs             # Part 8 commands; handles the new Result returns
```

## Run it

From inside `part-09/`. The `pk` commands behave as in Part 8:

```bash
cargo run -p pk -- deadline --count 6 --base-ms 150 --deadline-ms 500
cargo run -p pk -- cancel --think-ms 5000 --wait-ms 100
```

## Verification

Run from inside `part-09/`:

```
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo build
cargo test
```

Recorded results (Rust 1.95.0, tokio 1.54.1):

- `cargo fmt --check`: exit 0
- `cargo clippy --all-targets -- -D warnings`: exit 0
- `cargo build`: exit 0
- `cargo test`: exit 0, 38 passed (30 unit tests in `promisekeeper`, 5 in `pk`, 3 doctests), 0 failed.
  Two engine tests (`cancel_returns_false_after_promise_resolves` and `reaper_forces_overdue_promise_to_timed_out`) still use real wall time because `Promise::is_overdue()` calls `std::time::Instant::elapsed()`.
  `every_state_and_event_pair_is_classified` walks all 30 state and event pairs and asserts exactly five are legal.

## Where this goes

**Part 10** tests PromiseKeeper with `proptest`. The transition grid here is the first property: for any state and event, `transition` either succeeds or returns `BadTransition`, and no event sequence reaches an illegal state.
