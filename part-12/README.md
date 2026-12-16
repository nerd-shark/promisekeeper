# Part 12: The Engine as a Service

The code from Part 12: *The Engine as a Service: axum and the HTTP API*.

Through Part 11 the engine lived inside one process, so a promise ended when the terminal closed. Part 12 puts the same engine behind an HTTP API with `axum`. `promisekeeper` (the engine) and `pk` (the CLI) are unchanged from Part 11. Everything new is in `promisekeeper-server/`.

This part builds on Part 11 (`part-11/`), which is on `feature/part-11-orchestrator-cli` and not yet merged to `main`.

## The API

| Method and path | What it does | Success |
|---|---|---|
| `POST /promises` | Submit a task. Body: `{ "agent", "task", "think_ms"?, "deadline_ms"?, "fail"? }` | `202` and `{ "id" }` |
| `GET /promises/{id}` | One promise: `id`, `agent`, `state`, and `result` or `error` when there is one | `200` |
| `GET /promises` | Every promise, in submission order | `200` |
| `DELETE /promises/{id}` | Send the cancel signal (Part 8) | `202` |
| `GET /health` | Liveness, no authentication | `200` |

`state` is one of `pending`, `running`, `resolved`, `failed`, `timed_out`, `cancelled`. The task text is never returned.

**`PromiseError` to HTTP status** (`src/error.rs`, an exhaustive `match`, so a new variant will not compile until it has a status):

| `PromiseError` | Status | `error.code` |
|---|---|---|
| `InvalidTask` | 422 | `invalid_task` |
| `NotFound` | 404 | `not_found` |
| `QueueFull` | 503 | `queue_full` |
| `RateLimited` | 429 (plus `Retry-After`) | `rate_limited` |
| `AgentTimeout` | 504 | `agent_timeout` |
| `ToolFailed` | 502 | `tool_failed` |
| `IllegalTransition` | 409 | `illegal_transition` |

The API adds `400 bad_request` (its own field rules), `400/413/415/422 malformed_body` (not JSON this endpoint accepts), `404 not_found` for an unknown id, and `401 unauthorized`. Errors always look like `{ "error": { "code", "message" } }`.

**Boundary rules**
- Unknown JSON fields are rejected (`deny_unknown_fields`), so a typo fails instead of being ignored.
- Bodies over 16 KiB get `413`. `agent` is 1 to 64 characters, `think_ms` is at most 60,000, `deadline_ms` must be above 0, and the task rules from Part 4 still apply (non-empty, at most 8,192 characters).
- Error messages never include the request body or the id the client sent. A test checks this.
- With `PK_API_TOKEN` set, every `/promises` route needs `Authorization: Bearer <token>` (compared in constant time). This is one shared token, enough to show where authentication sits. It is not a user system.

## Layout

```
part-12/
  Cargo.toml                          # adds axum, tower, http-body-util; new workspace member
  promisekeeper/                      # unchanged from Part 11 (engine, lifecycle, tests)
  pk/                                 # unchanged from Part 11
  promisekeeper-server/
    src/lib.rs                        # AppState, router, handlers, bearer-token middleware
    src/dto.rs                        # SubmitRequest, PromiseView: the wire types
    src/error.rs                      # ApiError and the PromiseError -> status table
    src/main.rs                       # pk-server binary: env config, graceful shutdown
    tests/api.rs                      # 13 tests through the real router, time paused
```

## Run it

From inside `part-12/`:

```bash
cargo test                                            # 76 tests

PK_API_TOKEN=demo-token cargo run -p promisekeeper-server
# in another terminal:
curl -s -H "Authorization: Bearer demo-token" -H "Content-Type: application/json" \
  -X POST http://127.0.0.1:3000/promises \
  -d '{"agent":"researcher","task":"summarize the Q3 filings","think_ms":300}'
curl -s -H "Authorization: Bearer demo-token" http://127.0.0.1:3000/promises
```

Environment variables: `PK_ADDR` (default `127.0.0.1:3000`), `PK_API_TOKEN` (default unset: no authentication, and the server says so on start), `PK_MAX_PROMISES` (default 10000; past it `POST` returns 503).

The agents are simulated, as in every earlier part (`think_ms` is a sleep, `fail` is a canned outcome). There are no API keys and nothing to stub.

## Verification

Run from `part-12/` (Rust 1.95.0, Windows):
- `cargo fmt --check`: exit 0
- `cargo clippy --all-targets -- -D warnings`: exit 0
- `cargo test`: exit 0, 76 passed (22 in `pk`, 38 in `promisekeeper`, 13 in `promisekeeper-server`, 3 doctests)
- A live run of `pk-server` with `curl`: see the article's run output.

## Caveats

- **Nothing is stored.** Promises live in the engine's memory. Stop the process and every promise is gone. On `Ctrl+C` the server stops accepting requests and prints how many unfinished promises it abandoned. I did not exercise that shutdown path in the live run (the process was killed from a script, which skips it). Durable state is Part 13.
- **`pk` is not an HTTP client yet.** Part 11 said `pk status` and `pk cancel` would arrive with the service. This part ships the service and the `curl` calls above; the `pk` client commands are not written.
- **"Watch" is polling.** `GET /promises` returns a snapshot. There is no streaming endpoint.
- **The server keeps every promise it has ever accepted** (up to `PK_MAX_PROMISES`) and the engine keeps every task handle. That is fine for a demo and is the reason the cap exists. Real eviction needs the storage from Part 13.
- **The index lives in the server.** `PromiseId` cannot be built from text, so the server records the ids it created and looks them up by their printed form. A promise created any other way would not be visible to the API.
- **One shared bearer token** and no TLS. Run it on localhost or behind something that terminates TLS.
- **Cancellation is asynchronous.** `DELETE` returns `202` when the signal was sent; the state becomes `cancelled` a moment later.

## Where this goes

Part 13 gives the service durable state so promises survive a restart.
