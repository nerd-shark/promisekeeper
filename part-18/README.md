# Part 18: Capstone, What a Promise Actually Costs

The code from Part 18: *Capstone: What a Promise Actually Costs*.

This part is a copy of the Part 16 workspace plus one new crate and a `bench/` folder. Every other crate is unchanged. (Parts 17 and 19 have no folder of their own here: Part 17 is a decision chapter with no code.)

## What it adds

- **`promisekeeper-bench/src/lib.rs`**: a `Ledger` that totals the per-promise timing from Part 14 (`PromiseTiming`) with the Part 9 `ComputeMillis` newtype, and a `Model` that turns a measured `Usage` (CPU time, wall time, peak memory) into an estimated cost and operational carbon. Five unit tests, including one worked example checked by hand.
- **`promisekeeper-bench/src/main.rs`** (`pk-bench`): runs a fixed workload through the real `Engine` and prints one JSON line.
- **`bench/baseline.py`**: a Python asyncio tracker with the same states, the same checked transitions, the same deadline and the same bounded status queue. Standard library only.
- **`bench/model.json`**: the prices and energy coefficients, read by both the Rust crate and the harness. Sources and dates are in the article.
- **`bench/run_benchmark.py`**: runs both implementations as fresh processes and measures CPU time and peak memory from the operating system, the same way for both. Results land in `bench/results/`.

## The workload

Agents are simulated, so the comparison isolates the engine. Promise `i` ends like this:

| `i % 10` | Agent behavior | Ends as |
| --- | --- | --- |
| 0 to 7 | answers after `think_ms` | resolved |
| 8 | reports a tool error after `think_ms` | failed |
| 9 | would take `slow_ms`, deadline fires first | timed out |

The harness fails the run if any implementation ends with a different 80/10/10 split.

## Run it

```bash
cd part-18
cargo test -p promisekeeper-bench
cargo build --release -p promisekeeper-bench
python bench/run_benchmark.py            # 15 runs per cell, 3 scenarios
```

One run of the engine by hand:

```bash
cargo run --release -p promisekeeper-bench -- --promises 10000 --think-ms 50
```

## What the numbers mean

- CPU time is user plus kernel time of the whole process. The operating system charges it in ticks of about 15.6 ms, so the harness averages over runs and subtracts the mean of an empty run (start-up) from each implementation.
- Wall time is measured by the program around the workload, so start-up is excluded.
- The estimate prices a reserved 1 vCPU, 0.5 GiB instance for the workload's wall time. It is an estimate with stated assumptions, not a bill. It excludes embodied carbon, networking, storage and the agents' own work (model inference).
- `rust-8-threads` is reported for CPU and throughput only. It uses more than one vCPU, which the one-vCPU reservation does not model.
- The Windows branch of the harness (`GetProcessTimes`, `GetProcessMemoryInfo`) is the one that was run. The POSIX branch uses `getrusage` and has not been run.
