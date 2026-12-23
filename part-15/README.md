# Part 15: Sandboxing Agent Tools with WebAssembly
The code from Part 15: *Sandboxing Agent Tools with WebAssembly*.
Through Part 14 a tool was a Rust function the engine trusted. Part 15 runs a tool as a WebAssembly module under `wasmtime`. The module starts with no environment variables, no files and no sockets, and the host grants specific capabilities one at a time. Fuel, memory and output caps bound what it can consume.

This part builds on Part 14 (`part-14/`). It is a copy of that workspace plus one new crate and one tool project. `promisekeeper`, `pk`, `promisekeeper-server`, `promisekeeper-store` and `promisekeeper-telemetry` are unchanged.

## What it shows
- **Default deny.** `Grants::default()` hands the tool nothing. `WasiCtxBuilder` is never told to inherit the host's environment, arguments or file system.
- **Explicit grants.** `Grants::with_env` exposes one variable; `Grants::with_dir` maps one host directory to a guest path, read-only or read-write. Tests show the tool cannot name a path outside the mapped directory (`/data/../x` is refused).
- **Fuel.** The engine runs with `consume_fuel(true)`; each run gets `Limits::fuel`. An infinite loop stops with `SandboxError::OutOfFuel`. A benign call in the demo used about 17,000 units.
- **Memory.** A `ResourceLimiter` refuses growth past `Limits::memory_bytes` and records that it did, so the host reports `MemoryLimit` instead of a generic trap.
- **Output cap.** Stdout is a bounded in-memory pipe. A tool that prints without end is stopped.
- **The engine seam.** `SandboxedTool` implements `Agent`: the task string is the tool's stdin, stdout is the result, and any `SandboxError` becomes `PromiseError::ToolFailed` whose `reason` is a fixed label such as `out_of_fuel` (never guest text).
- **A hostile sample tool.** `wasm-tools/probe` is a small Rust program with commands `words`, `env`, `read`, `write`, `spin`, `alloc` and `flood`. It tries to reach whatever you name; what it gets back is the sandbox's answer.

## Layout
```
part-15/
  Cargo.toml                              # adds wasmtime + wasmtime-wasi, new workspace member
  promisekeeper-sandbox/
    src/lib.rs                            # Grants, Limits, WasmTool, SandboxedTool, SandboxError
    src/bin/pk-sandbox-demo.rs            # the demo table
    tests/sandbox.rs                      # 13 tests against the real compiled tool
    tools/probe.wasm                      # the compiled sample tool (checked in, ~64 KB)
  wasm-tools/probe/                       # source of probe.wasm; its own workspace, wasm32-wasip1 only
  (the other crates are unchanged from Part 14)
```
## Run it
```bash
cd part-15
cargo run --release -p promisekeeper-sandbox --bin pk-sandbox-demo
cargo test -p promisekeeper-sandbox
```
The first build compiles wasmtime and Cranelift (about 400 crates). On the machine used here that took roughly 2.5 minutes in debug and nearly 14 minutes in release; later builds are quick.

**Rebuild the tool** (only if you edit `wasm-tools/probe`):
```bash
rustup target add wasm32-wasip1
cd part-15/wasm-tools/probe
cargo build --release --target wasm32-wasip1
cp target/wasm32-wasip1/release/probe.wasm ../../promisekeeper-sandbox/tools/probe.wasm
```
## Caveats
- **wasmtime 48, not the newest.** wasmtime 52 needs Rust 1.98; this repo builds on 1.95, so `Cargo.toml` pins the 48 line. The code uses `wasmtime_wasi::p1` and `p2::pipe`; newer releases may move these.
- **Fuel counts guest instructions only.** Time the tool spends inside a host call (a slow granted directory, say) is not metered. Part 8's timeout still applies around the whole call.
- **Output-cap overrun shows up as a generic trap.** The pipe refuses the write and the Rust guest aborts, so the host sees `trap`, not a dedicated variant. The demo prints this honestly.
- **No network case.** WASI preview 1 (`wasm32-wasip1`) has no sockets, so the tool cannot try one at all; that is a property of the target, not something the sandbox decided.
- **Blocking run.** `WasmTool::run` is synchronous; `SandboxedTool` calls it from `spawn_blocking`. Each run instantiates a fresh module; the demo does not measure start-up cost.
- **Windows paths.** The "read host file by path" case reports `No such file or directory` because the path does not exist in the guest's world, not because it was found and refused.
- Tests set process environment variables, which is fine for these single-purpose tests but not something to copy into a shared test binary.
