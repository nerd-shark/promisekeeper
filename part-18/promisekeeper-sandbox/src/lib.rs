//! Part 15: run an agent tool as a WebAssembly module with no ambient authority.
//!
//! A tool starts with nothing: no environment variables, no directories, no
//! sockets, no clock beyond what WASI always provides. [`Grants`] says what the
//! host hands over, and [`Limits`] caps how much CPU (fuel), memory and output
//! the tool may use. [`SandboxedTool`] plugs the whole thing into the engine as
//! an [`Agent`].
use std::path::PathBuf;
use std::sync::Arc;

use promisekeeper::{Agent, PromiseError};
use wasmtime::{Config, Engine, Linker, Module, ResourceLimiter, Store, Trap};
use wasmtime_wasi::p1::{self, WasiP1Ctx};
use wasmtime_wasi::p2::pipe::{MemoryInputPipe, MemoryOutputPipe};
use wasmtime_wasi::{I32Exit, WasiCtxBuilder};

/// What the host hands to one tool run. `Grants::default()` hands over nothing.
#[derive(Debug, Clone, Default)]
pub struct Grants {
    /// Environment variables the tool can see. Nothing is inherited from the host.
    pub env: Vec<(String, String)>,
    /// Host directories mapped into the tool's file system. The tool cannot name
    /// any path outside these.
    pub dirs: Vec<DirGrant>,
}

/// One directory the tool may open, under the name `guest_path`.
#[derive(Debug, Clone)]
pub struct DirGrant {
    pub host_path: PathBuf,
    pub guest_path: String,
    pub writable: bool,
}

impl Grants {
    pub fn with_env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.push((key.into(), value.into()));
        self
    }

    pub fn with_dir(
        mut self,
        host_path: impl Into<PathBuf>,
        guest_path: impl Into<String>,
        writable: bool,
    ) -> Self {
        self.dirs.push(DirGrant {
            host_path: host_path.into(),
            guest_path: guest_path.into(),
            writable,
        });
        self
    }
}

/// Resource ceilings for one tool run.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Wasm instructions' worth of fuel. Roughly one unit per instruction.
    pub fuel: u64,
    /// Most linear memory the module may hold, in bytes.
    pub memory_bytes: usize,
    /// Most bytes the tool may write to stdout before the run is stopped.
    pub max_output_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            fuel: 50_000_000,
            memory_bytes: 16 * 1024 * 1024,
            max_output_bytes: 64 * 1024,
        }
    }
}

/// Why a tool run did not produce output. Each variant is a different operational
/// story: a budget ran out, the tool crashed, or the host could not set it up.
#[derive(Debug, thiserror::Error)]
pub enum SandboxError {
    #[error("fuel budget exhausted")]
    OutOfFuel,
    #[error("memory ceiling of {limit_bytes} bytes reached")]
    MemoryLimit { limit_bytes: usize },
    #[error("tool exited with status {0}")]
    Exit(i32),
    #[error("tool trapped: {0}")]
    Trap(String),
    #[error("could not load tool: {0}")]
    Load(String),
    #[error("could not grant directory {path}: {reason}")]
    Grant { path: String, reason: String },
}

impl SandboxError {
    /// A short, stable label for logs and metrics. Never contains guest text.
    pub fn kind(&self) -> &'static str {
        match self {
            SandboxError::OutOfFuel => "out_of_fuel",
            SandboxError::MemoryLimit { .. } => "memory_limit",
            SandboxError::Exit(_) => "nonzero_exit",
            SandboxError::Trap(_) => "trap",
            SandboxError::Load(_) => "load",
            SandboxError::Grant { .. } => "grant",
        }
    }
}

/// What a successful run produced and what it cost.
#[derive(Debug, Clone)]
pub struct ToolRun {
    pub stdout: String,
    pub fuel_used: u64,
}

/// Per-run state: the WASI context plus our own limiter.
struct State {
    wasi: WasiP1Ctx,
    limiter: Limiter,
}

/// Refuses memory growth past the ceiling and remembers that it did, so the
/// host can tell "ran out of memory" from any other trap.
struct Limiter {
    limit_bytes: usize,
    denied: bool,
}

impl ResourceLimiter for Limiter {
    fn memory_growing(
        &mut self,
        _current: usize,
        desired: usize,
        _maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        if desired > self.limit_bytes {
            self.denied = true;
            return Ok(false);
        }
        Ok(true)
    }

    fn table_growing(
        &mut self,
        _current: usize,
        desired: usize,
        _maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        Ok(desired <= 10_000)
    }
}

/// A compiled tool module. Cheap to clone; the compiled code is shared.
#[derive(Clone)]
pub struct WasmTool {
    name: Arc<str>,
    engine: Engine,
    module: Module,
}

impl WasmTool {
    /// Compile `wasm` (a `.wasm` binary or `.wat` text) once. Fuel metering is
    /// switched on for the engine, which is what makes [`Limits::fuel`] work.
    pub fn new(name: impl AsRef<str>, wasm: &[u8]) -> Result<Self, SandboxError> {
        let mut config = Config::new();
        config.consume_fuel(true);
        let engine = Engine::new(&config).map_err(|e| SandboxError::Load(e.to_string()))?;
        let module = Module::new(&engine, wasm).map_err(|e| SandboxError::Load(e.to_string()))?;
        Ok(WasmTool {
            name: Arc::from(name.as_ref()),
            engine,
            module,
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Run the tool once. `input` goes to its stdin; whatever it prints to stdout
    /// comes back. Blocking: call from `spawn_blocking` inside async code.
    pub fn run(
        &self,
        input: &str,
        grants: &Grants,
        limits: &Limits,
    ) -> Result<ToolRun, SandboxError> {
        let stdout = MemoryOutputPipe::new(limits.max_output_bytes);
        let wasi = build_wasi(input, grants, stdout.clone())?;
        let mut store = Store::new(
            &self.engine,
            State {
                wasi,
                limiter: Limiter {
                    limit_bytes: limits.memory_bytes,
                    denied: false,
                },
            },
        );
        store.limiter(|state| &mut state.limiter);
        store
            .set_fuel(limits.fuel)
            .map_err(|e| SandboxError::Load(e.to_string()))?;

        let outcome = self.call_start(&mut store);
        let fuel_used = limits.fuel - store.get_fuel().unwrap_or(0);
        let memory_denied = store.data().limiter.denied;
        match outcome {
            Ok(()) => Ok(ToolRun {
                stdout: String::from_utf8_lossy(&stdout.contents()).into_owned(),
                fuel_used,
            }),
            Err(err) => Err(classify(&err, memory_denied, limits)),
        }
    }

    fn call_start(&self, store: &mut Store<State>) -> wasmtime::Result<()> {
        let mut linker: Linker<State> = Linker::new(&self.engine);
        p1::add_to_linker_sync(&mut linker, |state: &mut State| &mut state.wasi)?;
        let instance = linker.instantiate(&mut *store, &self.module)?;
        let start = instance.get_typed_func::<(), ()>(&mut *store, "_start")?;
        start.call(&mut *store, ())
    }
}

fn build_wasi(
    input: &str,
    grants: &Grants,
    stdout: MemoryOutputPipe,
) -> Result<WasiP1Ctx, SandboxError> {
    let mut builder = WasiCtxBuilder::new();
    builder
        .stdin(MemoryInputPipe::new(input.as_bytes().to_vec()))
        .stdout(stdout);
    for (key, value) in &grants.env {
        builder.env(key, value);
    }
    for dir in &grants.dirs {
        let perms = if dir.writable {
            wasmtime_wasi::FsPerms::ReadWrite
        } else {
            wasmtime_wasi::FsPerms::ReadOnly
        };
        builder
            .preopened_dir(&dir.host_path, &dir.guest_path, perms)
            .map_err(|e| SandboxError::Grant {
                path: dir.host_path.display().to_string(),
                reason: e.to_string(),
            })?;
    }
    Ok(builder.build_p1())
}

fn classify(err: &wasmtime::Error, memory_denied: bool, limits: &Limits) -> SandboxError {
    if let Some(exit) = err.downcast_ref::<I32Exit>() {
        return SandboxError::Exit(exit.0);
    }
    if err.downcast_ref::<Trap>() == Some(&Trap::OutOfFuel) {
        return SandboxError::OutOfFuel;
    }
    if memory_denied {
        return SandboxError::MemoryLimit {
            limit_bytes: limits.memory_bytes,
        };
    }
    SandboxError::Trap(
        err.downcast_ref::<Trap>()
            .map(|t| t.to_string())
            .unwrap_or_else(|| "host error".to_string()),
    )
}

/// A tool plus the grants and limits it runs under, usable wherever the engine
/// wants an [`Agent`]. The task string is the tool's stdin.
#[derive(Clone)]
pub struct SandboxedTool {
    pub tool: WasmTool,
    pub grants: Grants,
    pub limits: Limits,
}

impl SandboxedTool {
    pub fn new(tool: WasmTool, grants: Grants, limits: Limits) -> Self {
        SandboxedTool {
            tool,
            grants,
            limits,
        }
    }
}

impl Agent for SandboxedTool {
    async fn run(&self, task: &str) -> Result<String, PromiseError> {
        let this = self.clone();
        let input = task.to_owned();
        let joined =
            tokio::task::spawn_blocking(move || this.tool.run(&input, &this.grants, &this.limits))
                .await;
        match joined {
            Ok(Ok(run)) => Ok(run.stdout.trim_end().to_string()),
            Ok(Err(err)) => Err(PromiseError::tool_failed(self.tool.name(), err.kind())),
            Err(_) => Err(PromiseError::tool_failed(self.tool.name(), "host_panic")),
        }
    }
}
