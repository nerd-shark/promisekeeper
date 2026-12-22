# Part 14: Observability

The code from Part 14: *Observability: Watching a Promise's Whole Life*.

Through Part 13 the engine reported what happened with `println!` in the binaries and nothing in the library. Part 14 makes the engine emit `tracing` spans and events, adds a small crate that decides where they go (JSON logs, optionally OpenTelemetry), and records how long each promise spent running versus waiting.

This part builds on Part 13 (`part-13/`), which is on `feature/part-13-durable-promises-sqlx`. `pk`, `promisekeeper-server` and `promisekeeper-store` are unchanged from Part 13; the engine crate and one new crate carry the change.

## What it shows

- **A span per promise.** `Engine::submit` opens an `info_span!("promise", ...)` with the promise id, agent, task length in characters, and deadline. The promise's spawned task runs inside it with `.instrument(span)`.
- **Events for every legal state change.** `Promise::apply` emits one `state transition` event with `from` and `to`. It does not know about spans; the event lands in whichever span is current.
- **`#[instrument]` on the async functions that need it.** `run_with_retry_async` (with a child `attempt` span per try and a `backing off` event with the delay), `Engine::cancel`, and `drive_promise`.
- **Correlation across tasks.** The reaper is a different task from the promise's, so it cannot inherit the promise span. The store keeps a clone of each running promise's span, and the reaper records `reaper forced timeout` inside it with `span.in_scope`. The span is dropped from the store when the task finishes, so it can close and export.
- **Per-promise timing.** `Timed<F>` wraps the promise's task and sums the time spent inside `poll` (`busy`). Wall time minus busy time is `wait`. The three numbers are recorded as span fields and kept in the store (`PromiseStore::timing`). Part 18 reads them.
- **Setup in one place.** `promisekeeper-telemetry` builds the subscriber: an env filter, a JSON (or compact) log layer on stderr, and an OpenTelemetry layer when `PK_OTLP=1`.
- **What stays out.** Spans and events carry ids, sizes, state names and `PromiseError::kind()`. They never carry the task text or the `Display` text of an error, because `reason` and `tool` come from outside the engine. A test sends a fake password through a task and a tool failure and asserts it is absent from the captured log.

## Layout

```
part-14/
  Cargo.toml                          # adds tracing + OpenTelemetry crates; new workspace member
  promisekeeper/
    src/timing.rs                     # PromiseTiming, Timed<F>
    src/lib.rs                        # spans, events, #[instrument], PromiseError::kind
  promisekeeper-telemetry/
    src/lib.rs                        # init(), TelemetryConfig, TelemetryGuard
    src/main.rs                       # pk-trace-demo
    tests/capture.rs                  # reads the engine's JSON log back and checks it
  pk/  promisekeeper-server/  promisekeeper-store/   # unchanged from Part 13
```

## Run it

The demo runs six promises that end six different ways (completes, deadline fires, reaper times out, cancelled, agent timeout, and one that retries twice) and prints a timing table.

```bash
cd part-14
cargo run -p promisekeeper-telemetry --bin pk-trace-demo                          # JSON logs on stderr, table on stdout
PK_LOG_FORMAT=compact cargo run -p promisekeeper-telemetry --bin pk-trace-demo    # one readable line per event
```

(On Windows PowerShell use `$env:PK_LOG_FORMAT = "compact"` and `Remove-Item Env:PK_LOG_FORMAT` to unset.)

**See a trace.** Jaeger accepts OTLP directly. Start it, run the demo with export on, and open the UI:

```bash
docker run -d --name pk-jaeger -p 16686:16686 -p 4318:4318 jaegertracing/jaeger:latest
PK_OTLP=1 cargo run -p promisekeeper-telemetry --bin pk-trace-demo
# open http://localhost:16686 and pick the service "pk-trace-demo"
```

`OTEL_EXPORTER_OTLP_ENDPOINT` overrides the default `http://localhost:4318`. `RUST_LOG` overrides the default `info` filter.

**Tests.**

```bash
cargo test -p promisekeeper -p promisekeeper-telemetry     # no database needed
cargo test                                                 # whole workspace; the store tests need Postgres (see part-13/README.md)
```

## Verification

Run from `part-14/` (Rust 1.95.0, Windows, Jaeger and `postgres:16-alpine` in Docker). Real output is in the article's run-output file.

- `cargo fmt --check`: exit 0
- `cargo clippy --all-targets -- -D warnings`: exit 0
- `cargo test`: exit 0, 95 passed (22 in `pk`, 41 in `promisekeeper`, 13 in `promisekeeper-server`, 10 in `promisekeeper-store`, 5 in `promisekeeper-telemetry`, 4 doctests)
- `pk-trace-demo` with `PK_OTLP=1` against Jaeger: 7 traces came back from Jaeger's `/api/v3/traces`, each with the expected spans and events

## Caveats

- **Only the engine is instrumented.** `promisekeeper-server` and `promisekeeper-store` emit no spans. A request that crosses the HTTP handler, the engine and a SQL query is not one trace in this part, and nothing reads a trace context from an incoming HTTP header. The server is still not wired to the store (Part 13 caveat).
- **`Engine::cancel` is its own trace.** The call runs in the caller's task, outside the promise span, so it shows up as a separate one-span trace with the promise id as a field. Linking it to the promise's trace (for example with a span link) is not done.
- **The retrying promise does not go through the engine.** The engine's tasks carry a canned outcome and never retry. The retry path is `drive_promise`, which is `#[instrument]`ed and has no timing record, so it has a `promise` span and `attempt` children but no `busy`/`wait` fields.
- **`busy` includes tracing overhead.** `Timed` sums the time inside `poll`, so the cost of the log and OpenTelemetry layers running on that thread is counted as busy. The demo is a debug build; the busy numbers are small and noisy (0 to 21 ms across runs). Treat them as a measurement method, not a benchmark.
- **`busy` is wall time inside `poll`, not CPU time.** A thread that is preempted mid-poll still counts. Part 18's methodology has to say so.
- **Timers are coarse.** The reaper scans every 250 ms in the demo, so a 100 ms deadline is enforced at about 260 ms. That is the Part 8 design showing up in a trace, not a tracing bug.
- **Span storage.** The store holds one `Span` clone per running promise and removes it when the task ends. A promise task that panics before `record_timing` runs would leave its span (and an unexported trace) behind; the engine does not handle that.
- **Ids and agent names are in every span.** They are not secrets here. If agent names can be user-supplied in your system, treat `agent` as input to sanitize.
- **OTLP over plain HTTP, default `reqwest` blocking client.** No TLS and no auth headers are configured. `TelemetryGuard::shutdown` blocks while it flushes.
- **OpenTelemetry crates move quickly.** `tracing-opentelemetry` 0.34 pairs with `opentelemetry` / `opentelemetry_sdk` / `opentelemetry-otlp` 0.33; keep them in step if you upgrade. The OTLP trace exporter is documented as beta at 0.33.1.
- The run was verified against `jaegertracing/jaeger:latest` as of 2026-11-05 (image creation date); other backends were not tried.

## Where this goes

Part 15 puts agent tools in a WebAssembly sandbox. Part 18 reads the per-promise `wall`, `busy` and `wait` numbers this part records.
