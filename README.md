# PromiseKeeper

A promise engine for AI agents, built in Rust, one chapter at a time.

This is the companion code for **Rust for Systems Architects**, an 18-part build series. An orchestrator decides *what* agents should do; PromiseKeeper tracks *whether they did it*, holding every agent task as a promise with a full lifecycle (pending → running → resolved / rejected / timed-out), plus retries, timeouts, resource accounting, and sandboxed tool execution.

By the end of the series, `pk` does this:

```bash
pk submit --agent researcher --task "summarize the Q3 10-K filings"
pk watch                      # live view of in-flight promises
pk status <promise-id>        # one promise's lifecycle and cost
pk cancel <promise-id>
```

## How this repo is organized

Each chapter has its own self-contained, runnable folder. You can open any `part-NN/` directory and run it on its own, or diff two chapters side by side to see exactly what changed.

```
part-01/   The decision + a runnable "promise lifecycle" taste
part-02/   Ownership: who owns an in-flight promise
part-03/   Cargo workspace + the first real `pk submit`
part-04/   Typed failures: error handling for agents and tools
part-05/   Retry, backoff, and backpressure
part-06/   Async foundations: tokio and .await
part-07/   The concurrent engine: shared state without data races
part-08/   Timeouts, cancellation, and the reaper task
part-09/   The lifecycle state machine: illegal promise states don't compile
part-10/   Testing: proptest, mockall, and paused-time async tests
part-11/   The orchestrator CLI: batch, live watch, exit codes, releases
part-12/   The engine as a service: axum, the HTTP API, typed errors as statuses
part-13/   Durable promises: sqlx, Postgres, migrations, startup recovery
part-14/   Observability: tracing spans, JSON logs, OpenTelemetry export, per-promise timing
part-15/   Sandboxing agent tools: wasmtime, WASI capabilities, fuel and memory limits
part-16/   FFI: a safe wrapper over C (bindgen) and the engine as a Python module (PyO3)
...
part-18/   Capstone: cost, compute, and carbon per task vs. Python
```

Each chapter's commit is also tagged (`part-01`, `part-02`, …), so if you prefer `git checkout part-07` over opening a folder, that works too.

## Running the code

Each part is an ordinary Cargo project. Install the Rust toolchain with [rustup](https://rustup.rs/), then:

```bash
cd part-01
cargo run
```

From Part 3 on, a chapter can be a cargo **workspace** with more than one crate. Those run the same way, you just name the binary:

```bash
cd part-03
cargo run -p pk -- submit --agent researcher --task "summarize the Q3 10-K filings"
```

## The series

| Part | Article | Code |
|------|---------|------|
| 1 | [Build a Promise Engine for AI Agents in Rust (Why This, Why Rust)](https://medium.com/gitconnected/build-a-promise-engine-for-ai-agents-in-rust-fcdd3bb698c3) | [`part-01/`](part-01/) |
| 2 | [Who Owns an In-Flight Promise? Ownership and Borrowing in Practice](https://medium.com/gitconnected/rust-promise-engine-part-2-who-owns-an-in-flight-promise-ownership-in-rust-afda5fddca7d) | [`part-02/`](part-02/) |
| 3 | [Project Skeleton: Cargo Workspace, First Type, First Command](https://medium.com/gitconnected/cargo-workspace-to-first-pk-submit-a-rust-skeleton-63ed0e82b0d9) | [`part-03/`](part-03/) |
| 4 | [Typed Failures: When Agents and Tools Let You Down](https://medium.com/gitconnected/typed-failures-error-handling-in-rust-for-agents-1e2d8f3ce9c2) | [`part-04/`](part-04/) |
| 5 | [Retry, Backoff, and Backpressure: Keeping a Flaky Swarm Alive](https://levelup.gitconnected.com/retry-backoff-and-backpressure-in-rust-for-agents-0832849d17f1) | [`part-05/`](part-05/) |
| 6 | [Async Foundations: tokio and .await Without the Hand-Waving](https://medium.com/gitconnected/async-foundations-tokio-and-await-in-rust-for-agents-a0aa98f58666) | [`part-06/`](part-06/) |
| 7 | [The Concurrent Engine: Tracking Many Agents Without Data Races](https://levelup.gitconnected.com/the-concurrent-engine-shared-state-without-data-races-in-rust-23bdbc9e7b94) | [`part-07/`](part-07/) |
| 8 | [Timeouts and Cancellation: The Reaper That Kills Hung Agents](https://the-architect-ds.medium.com/rust-tokio-timeout-killing-hung-agents-with-select-a2164e8785a3) | [`part-08/`](part-08/) |
| 9 | [The Lifecycle State Machine: Making Illegal Promise States Impossible](https://medium.com/@the-architect-ds/rust-typestate-pattern-make-illegal-promise-states-unrepresentable-c3b4975864bc) | [`part-09/`](part-09/) |
| 10 | [Rust Property Testing with proptest: Find Bugs Unit Tests Miss](https://the-architect-ds.medium.com/rust-property-testing-with-proptest-find-bugs-unit-tests-miss-c5530527195a) | [`part-10/`](part-10/): `proptest` properties over the lifecycle, a `mockall` agent, paused-time async tests, and the engine bug they found |
| 11 | [Rust CLI Tutorial: Build a Batch Orchestrator with clap and rayon](https://the-architect-ds.medium.com/rust-cli-tutorial-build-a-batch-orchestrator-with-clap-and-rayon-44f9bc31c2d2) | [`part-11/`](part-11/): `pk` with batch submit, a live `watch` dashboard, exit codes a script can branch on, `rayon` validation, and a release workflow |

| 12 | [Rust Axum Tutorial: Put the PromiseKeeper Engine Behind an HTTP API](https://medium.com/gitconnected/rust-axum-tutorial-put-the-promisekeeper-engine-behind-an-http-api-b57b6401793b) | [`part-12/`](part-12/): the engine behind an `axum` API (submit, status, cancel, list), `PromiseError` mapped to HTTP statuses, body validation, an optional bearer token |
| 13 | [Rust sqlx Tutorial: Durable Promises with Postgres and Checked SQL](https://the-architect-ds.medium.com/rust-sqlx-tutorial-durable-promises-with-postgres-and-checked-sql-343ce805ef98) | [`part-13/`](part-13/): a Postgres promise store with `sqlx` checked queries, migrations, CHECK constraints that mirror the lifecycle enum, and startup recovery for promises that were `running` at a crash |
| 14 | [Rust Tracing Tutorial: Follow One Promise Through Its Whole Life](https://the-architect-ds.medium.com/rust-tracing-tutorial-follow-one-promise-through-its-whole-life-6e40488bd230) | [`part-14/`](part-14/): `tracing` spans and events across the promise lifecycle, a reaper event recorded inside the promise's own span, JSON logs, optional OpenTelemetry export (OTLP to Jaeger), and per-promise wall, busy and wait time for Part 18 |
| 15 | [Untrusted Agent Tools Can Read Your Secrets. Rust Wasm Stops Them](https://the-architect-ds.medium.com/untrusted-agent-tools-can-read-your-secrets-rust-wasm-stops-them-b2cdf258f492) | [`part-15/`](part-15/): `wasmtime` runs a tool module with no environment, files or sockets unless granted, plus fuel, memory and output limits, and a `SandboxedTool` that plugs into the engine as an `Agent` |
| 16 | FFI: Talking to the Python and C You Already Have *(coming soon)* | [`part-16/`](part-16/): a safe Rust wrapper over a C library (`bindgen`, one thin `unsafe` layer) that plugs in as an `Agent`, and the engine as a PyO3 module so a Python orchestrator can `submit` and poll `status` |
Links are added as each article publishes.

## Code standards

Every part follows the same conventions, enforced by config at the repo root:

- **Formatting**: `cargo fmt` (see `rustfmt.toml`, stable-only options, 100-column width).
- **Linting**: `cargo clippy -- -D warnings` must pass (see `clippy.toml`).
- **Editors**: `.editorconfig` keeps whitespace and line endings consistent.

From Part 13 on, the store crate also needs a Postgres database; see [`part-13/README.md`](part-13/README.md). From Part 14 on, [`part-14/README.md`](part-14/README.md) shows how to send traces to Jaeger (optional; the logs work without it). From Part 15 on, [`part-15/README.md`](part-15/README.md) explains the `wasm32-wasip1` target for the sample tool (only needed if you rebuild it). From Part 16 on, [`part-16/README.md`](part-16/README.md) covers the extra tools: a C compiler, and Python with `maturin` for the PyO3 module.

Run both from inside any part directory:

```bash
cargo fmt --check
cargo clippy -- -D warnings
```

## License

Licensed under the [MIT License](LICENSE).

## A note on provenance

PromiseKeeper is original, public teaching code written from scratch for this series. It is not a reproduction of any proprietary or internal system.
