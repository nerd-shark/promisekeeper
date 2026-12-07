# Part 10: Testing PromiseKeeper

The code from Part 10: *Testing PromiseKeeper: Property Tests Find the Bug You'd Have Shipped*.

Part 9 made illegal states unrepresentable. It did not prove the transitions around them behave. Part 10 adds the test suite: engine unit tests, `proptest` properties over the lifecycle, a `mockall` agent that fails on command, and async tests that run on paused time. One of the properties found a real bug in Part 9's engine, and this part fixes it.

## What Part 10 adds

**`trait Agent` and `MockAgent`.** One attempt at a task, returning `Result<String, PromiseError>`. `#[cfg_attr(test, mockall::automock)]` generates `MockAgent`, so a test can script "rate-limited twice, then succeed". `call_with_retry` and `drive_promise` run an agent under a `RetryPolicy` and record `Resolved` or `Failed` on the promise.

**Two properties** (`proptest`):
- `terminal_states_are_final`: for any sequence of the five promise calls, a terminal state never changes, and a refused event leaves the promise exactly as it was.
- `a_promise_reports_exactly_one_final_update`: for any race of agent outcome, deadline and cancel on a running promise, the store emits exactly one status update, it matches the stored state, and the cancel token is freed.

**The bug the second property found.** `PromiseStore::apply_outcome` turned a correctly refused transition into a second status update (`Completed`, then `Failed { IllegalTransition }`). It now returns `Option<StatusUpdate>` like `time_out_promise` and `cancel_promise`. The shrunk input is saved in `promisekeeper/proptest-regressions/tests_p10.txt` and replays on every run.

**Unit and async tests**: resolve, reject and time out a promise and assert the cancel token is freed; three `mockall` retry tests (`#[tokio::test(start_paused = true)]`, so two 2-second server back-offs take no real time).

## Layout

```
part-10/
  Cargo.toml                          # adds proptest and mockall to [workspace.dependencies]
  promisekeeper/
    Cargo.toml                        # dev-dependencies: proptest, mockall
    src/lib.rs                        # Part 9 code + Agent trait, call_with_retry,
                                      #   drive_promise; apply_outcome fix
    src/tests_p10.rs                  # Part 10 unit, mockall and proptest tests
    proptest-regressions/tests_p10.txt  # the saved shrunk counterexample
  pk/                                 # unchanged from Part 9
```

## Run it

From inside `part-10/`:

```bash
cargo test                       # 46 tests
cargo test -p promisekeeper tests_p10   # just the Part 10 tests
cargo run -p pk -- deadline --count 6 --base-ms 150 --deadline-ms 500
```

To watch the bug come back, change `apply_outcome` to return `Some(...)` unconditionally (wrap the result and remove the `already_final` early return). `a_promise_reports_exactly_one_final_update` fails and proptest prints the two-event counterexample.

## Verification

Run from `part-10/` (Rust 1.95.0, proptest 1.12, mockall 0.15):

- `cargo fmt --check`: exit 0
- `cargo clippy --all-targets -- -D warnings`: exit 0
- `cargo build`: exit 0
- `cargo test`: exit 0, 46 passed (5 in `pk`, 38 in `promisekeeper`, 3 doctests), 0 failed

## Caveats

- `proptest` and `mockall` are dev-dependencies only. The shipped crate gains one trait (`Agent`) and two small functions.
- `Agent` uses a native `async fn` in a trait, so it carries `#[allow(async_fn_in_trait)]`. Generic callers (`call_with_retry<A: Agent>`) work; `dyn Agent` does not.
- `use proptest::prelude::*` exports a trait named `Rng`. `tests_p10.rs` imports `super::Rng` explicitly to keep PromiseKeeper's own `Rng`.
- Two Part 9 engine tests still use real wall time because `Promise::is_overdue()` reads `std::time::Instant`. They are unchanged.

## Where this goes

The property tests here stay in place as the regression net for the parts that follow.
