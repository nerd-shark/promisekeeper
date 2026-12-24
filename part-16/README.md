# Part 16: FFI, Talking to the Python and C You Already Have

The code from Part 16: *FFI: Talking to the Python and C You Already Have*.

Through Part 15 every agent and tool was Rust. Part 16 puts the engine into a stack that is mostly something else. A C tool library sits underneath it and a Python orchestrator sits on top, and the only `unsafe` in the whole path is one small file.

This part builds on Part 15 (`part-15/`). It is a copy of that workspace plus two new crates. `promisekeeper`, `pk`, `promisekeeper-server`, `promisekeeper-store`, `promisekeeper-telemetry` and `promisekeeper-sandbox` are unchanged.

## What it shows

- **A C library to wrap.** `promisekeeper-ffi/c/pk_tools.{h,c}` has two tools (`digest`, an FNV-1a 64-bit fingerprint standing in for an embedding, and `upper`). Its contract is four lines in the header: who frees what, and what `NULL` means.
- **Bindings from the header.** `bindgen` turns `pk_tools.h` into `src/bindings.rs`. The generated file is committed, so building needs only a C compiler. Regenerating needs libclang (see below).
- **One thin `unsafe` layer.** `CTool` owns the C handle and frees it on drop. The string C allocates is wrapped in a private guard that calls `pk_string_free`, so every path frees it exactly once, including error paths. Each `unsafe` block has a `SAFETY:` comment naming the invariant it relies on.
- **C failures as typed errors.** `pk_status` codes, `NULL` handles, and NUL bytes in Rust strings (which a C string cannot carry) all come back as `CToolError`, with a fixed `label()` that is safe to log.
- **The wrapper is not `Send`.** `CTool` holds a raw pointer, so the compiler refuses to move it across threads. `CToolAgent` opens a handle inside `spawn_blocking`, uses it and closes it, so no pointer crosses an `.await`.
- **The C tool as an engine `Agent`.** `CToolAgent` implements `Agent`; a C failure becomes `PromiseError::ToolFailed` with a label such as `input_too_long`.
- **The engine in Python.** `promisekeeper-py` is a PyO3 module. `Engine(tool)` has `submit(agent, task) -> id` and `status(id) -> dict`. The Rust side owns a tokio runtime; Python only ever holds strings and dicts.
- **A Python script driving it all.** `examples/drive_engine.py` submits work from Python, polls `status`, and shows a C failure arriving as a failed promise.

## Layout

```
part-16/
  Cargo.toml                          # adds promisekeeper-ffi and promisekeeper-py as members
  promisekeeper-ffi/
    c/pk_tools.h, c/pk_tools.c        # the C library
    build.rs                          # compiles the C (cc crate); runs bindgen with the feature on
    src/bindings.rs                   # bindgen output, committed
    src/lib.rs                        # CTool, CToolError, CToolAgent: all the unsafe lives here
    src/bin/pk-ffi-demo.rs            # the demo
    tests/c_tool.rs                   # 8 tests against the real compiled C library
  promisekeeper-py/
    src/lib.rs                        # Hub (pure Rust, 4 unit tests) + the PyO3 Engine class
    pyproject.toml                    # maturin build config
    python/tests/test_engine.py       # 9 pytest tests against the built module
    examples/drive_engine.py          # Python orchestrator driving the Rust engine
  (the other crates are unchanged from Part 15)
```

## Run it

You need the Rust toolchain, a C compiler (MSVC Build Tools on Windows, `gcc` or `clang` elsewhere) and Python 3.9 or newer.

```bash
cd part-16

# The C wrapper: tests and the demo
cargo test -p promisekeeper-ffi
cargo run -p promisekeeper-ffi --bin pk-ffi-demo

# The Python module
cd promisekeeper-py
python -m venv .venv
.venv/Scripts/activate            # Windows; on Linux/macOS: source .venv/bin/activate
pip install maturin pytest
maturin develop                   # builds the extension and installs it into the venv
python -m pytest
python examples/drive_engine.py

# The Hub unit tests (no Python module needed at runtime)
cd ..
cargo test -p promisekeeper-py
```

**Regenerate the bindings** (only if you edit `pk_tools.h`). This needs libclang. Install LLVM, or on a machine without it `pip install libclang` and point `LIBCLANG_PATH` at the `clang/native` folder inside site-packages.

```bash
LIBCLANG_PATH=/path/to/libclang/dir cargo build -p promisekeeper-ffi --features regenerate-bindings
# copy target/debug/build/promisekeeper-ffi-*/out/bindings.rs over promisekeeper-ffi/src/bindings.rs
```

## Caveats

- **The C library is a teaching stand-in.** `digest` is a non-cryptographic fingerprint, not an embedding model. The point is the boundary, not the tool. While writing the tests, an independent Rust FNV-1a caught a mistyped constant in the C file (an offset basis missing a digit), which is the kind of bug a wrapper cannot see.
- **`ToolFailed` is retryable in the engine.** Part 4 classes it that way, so a permanent failure like `input_too_long` is retried with backoff before the promise fails (the demo output shows `retryable: true`). A real deployment would map permanent C errors to a non-retryable error; this part leaves the core unchanged.
- **`status` reports `pending`, `running`, `resolved` or `failed`.** The Python `Engine` keeps its own records and does not use Part 8's reaper, cancel or deadlines, and it does not persist anything (Part 13's store is not wired in).
- **Polling, not awaiting.** Python polls `status`. An async `wait` that releases the GIL is the obvious next step and is not built here.
- **Handles are opened per call.** `CToolAgent` opens and closes a C handle on every attempt. That is cheap for these tools and keeps the wrapper non-`Send`; a tool with expensive setup would want a pool.
- **PyO3 0.30 and maturin.** The `extension-module` feature is deprecated, so the crate does not use it; `maturin` 1.9.4 or newer handles linking. The module uses the declarative `#[pymodule]` style from the current guide.
- **Python 3.14 on Windows.** Run here on CPython 3.14 with MSVC. Linux and macOS are not tested in this part.
- **A Python virtualenv in the tree.** `promisekeeper-py/.venv` is gitignored. Do not commit it.
