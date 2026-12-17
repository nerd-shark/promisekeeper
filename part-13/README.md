# Part 13: Durable Promises

The code from Part 13: *Durable Promises: sqlx, Postgres, and Compile-Time-Checked SQL*.

Through Part 12 every promise lived in the engine's memory, so a restart erased all of them. Part 13 adds `promisekeeper-store`, a Postgres-backed store built on `sqlx`. `promisekeeper` (the engine), `pk` and `promisekeeper-server` are unchanged from Part 12; this directory is Part 12 plus one new crate.

This part builds on Part 12 (`part-12/`), which is on `feature/part-12-engine-as-service-axum`.

## What it shows

- **Compile-time-checked SQL.** Every query is a `sqlx::query!` or `query_as!` macro. `cargo build` sends each statement to a database (or reads the committed `.sqlx/` cache) and fails on an unknown column or a wrong type.
- **The `StoredState` enum as rows.** `migrations/0001_create_promises.sql` stores the Part 9 lifecycle as a `state` column plus the columns that variant owns. CHECK constraints repeat the enum's rules, so a `resolved` row with no `result` is rejected by Postgres, not only by Rust.
- **Migrations.** `sqlx::migrate!` embeds the `migrations/` directory in the binary; `Store::migrate()` applies what is missing.
- **Pooling and connect retry.** `Store` wraps a `PgPool` (5 connections, 3 s acquire timeout). `connect_with_retry` reuses the Part 5 `run_with_retry_async` and `RetryPolicy`, reporting a connection failure as a retryable `ToolFailed`.
- **Startup recovery.** `Store::recover()` runs once before accepting work. It turns every `running` row into `failed` (`interrupted: process restarted while running`) and returns the `pending` rows for resubmission. It runs in one transaction and a second call changes nothing.
- **A guarded update.** `save_state` only updates rows that are still `pending` or `running`, so a final state cannot be overwritten.

## Layout

```
part-13/
  Cargo.toml                          # adds sqlx; new workspace member
  .sqlx/                              # committed query metadata, so builds work without a database
  promisekeeper/  pk/  promisekeeper-server/   # unchanged from Part 12
  promisekeeper-store/
    migrations/0001_create_promises.sql   # the table, CHECK constraints, partial index
    src/lib.rs                        # Store: connect, migrate, insert, save_state, load, list, recover
    src/main.rs                       # pk-store-demo: seed / list / recover / reset
    tests/store.rs                    # 10 tests against a real Postgres
```

## Run it

You need Rust and a Postgres you can create databases in. With Docker:

```bash
docker run -d --name pk-pg -e POSTGRES_PASSWORD=pk -e POSTGRES_DB=promisekeeper -p 55432:5432 postgres:16-alpine
export DATABASE_URL=postgres://postgres:pk@localhost:55432/promisekeeper
```

(On Windows PowerShell use `$env:DATABASE_URL = "..."`.)

**Tests.** `#[sqlx::test]` creates a throwaway database per test, applies the migrations, and drops it afterwards, so the user in `DATABASE_URL` needs the `CREATEDB` right.

```bash
cd part-13
cargo test                      # 86 tests, 10 of them need Postgres
```

**Build without a database.** The `.sqlx/` directory holds the checked-query metadata. With no `DATABASE_URL`, set `SQLX_OFFLINE=true` and `cargo build` uses it. Tests still need Postgres.

**Watch a restart.** Each command is its own process, so the restart is real:

```bash
cargo run -p promisekeeper-store -- seed      # 4 promises: 1 resolved, 1 running, 2 pending
cargo run -p promisekeeper-store -- list      # a new process sees the same rows
cargo run -p promisekeeper-store -- recover   # running -> failed; pending returned
cargo run -p promisekeeper-store -- recover   # second run: nothing left to change
cargo run -p promisekeeper-store -- reset     # empty the table
```

The demo applies the migration itself on start. Compiling the `query!` macros needs the table to exist (or the `.sqlx/` cache), so on a brand-new database apply the migration once first, for example `psql "$DATABASE_URL" -f promisekeeper-store/migrations/0001_create_promises.sql`, or build offline. Do not do both on the same database: `sqlx` records applied migrations in its own table, and it will try to apply `0001` again.

**See the compile-time check fail.** In `promisekeeper-store/src/lib.rs`, change `result` to `reslt` in the `SELECT` inside `load`, then run `cargo build -p promisekeeper-store` with `DATABASE_URL` set. The build stops with `column "reslt" does not exist`. Undo the edit afterwards.

Regenerating `.sqlx/` after you change a query: with `sqlx-cli` installed, `cargo sqlx prepare --workspace`. The files here were produced without the CLI, by building with `SQLX_OFFLINE_DIR` pointing at `part-13/.sqlx` and `DATABASE_URL` set (a `sqlx` 0.8 feature; check the current docs if your version differs).

## Verification

Run from `part-13/` (Rust 1.95.0, Windows, `postgres:16-alpine` in Docker). Real output is in the article's run-output file.

- `cargo fmt --check`: exit 0
- `cargo clippy --all-targets -- -D warnings`: exit 0
- `cargo test`: exit 0, 86 passed (22 in `pk`, 38 in `promisekeeper`, 13 in `promisekeeper-server`, 10 in `promisekeeper-store`, 3 doctests)
- Offline `cargo check -p promisekeeper-store` with no `DATABASE_URL`: exit 0
- `pk-store-demo` seed, list, recover, recover against a fresh database: as described above
- Breaking a column name in `load`: the build fails as described above

## Caveats

- **The server does not use the store yet.** `promisekeeper-server` still keeps promises in memory. Part 13 builds and tests the store and shows recovery in the demo; wiring `POST /promises` and `GET /promises` through it is not done here.
- **Recovery fails `running` rows instead of resuming them.** An agent call dies with the process, so there is nothing to resume. Retrying an interrupted promise is a policy decision this code does not make.
- **Pending rows come back as data, not as running work.** `recover()` returns them. Resubmitting them to the `Engine` would create new `Promise` values with new ids, because `Promise` has no constructor that takes an existing id. That gap is not closed here.
- **The Part 8 reaper is not re-attached.** Recovered promises are not handed back to a reaper in this part, and `deadline_ms` is stored but nothing reads it back into an engine.
- **Two writers can still race on `pending` to `running`.** The `WHERE state IN ('pending','running')` guard protects final states only. Multiple server instances would need a claim step such as `SELECT ... FOR UPDATE SKIP LOCKED`.
- **Timestamps are unix milliseconds in `bigint`**, matching `StoredState`. Values above `i64::MAX` are clamped.
- **The connection has no TLS.** `sqlx` is built without a TLS feature, which is fine for localhost and not for a remote database.
- **`pk-store-demo reset` truncates the table** in whatever database `DATABASE_URL` names.
- Nothing here has been run against a Postgres other than 16 in Docker.

## Where this goes

Part 14 adds observability: watching one promise through its whole life.
