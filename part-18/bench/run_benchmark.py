"""Run pk-bench and the Python baseline on identical workloads and measure them the same way.

Every run is a fresh process. CPU time (user + kernel) and peak working set come from the
operating system for the whole process, so interpreter and runtime start-up are included for
both sides. The cost and carbon estimates apply bench/model.json to the run statistics.

    cargo build --release -p promisekeeper-bench
    python bench/run_benchmark.py

Measured on Windows (GetProcessTimes, GetProcessMemoryInfo). The POSIX branch uses
getrusage and has not been run by the author.
"""

import argparse
import json
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MODEL = json.loads((ROOT / "bench" / "model.json").read_text())
RUST_EXE = ROOT / "target" / "release" / ("pk-bench.exe" if sys.platform == "win32" else "pk-bench")
BASELINE = ROOT / "bench" / "baseline.py"

SCENARIOS = {
    # A small fleet of agents that take 50 ms each; the agents set the wall time.
    "agent-bound": {"promises": 500, "think_ms": 50, "deadline_ms": 200, "slow_ms": 1000},
    # The same agents, 20 times as many promises; the engine starts to matter.
    "mixed": {"promises": 10_000, "think_ms": 50, "deadline_ms": 200, "slow_ms": 1000},
    # Agents answer instantly; the engine sets the wall time.
    "engine-bound": {"promises": 50_000, "think_ms": 0, "deadline_ms": 250, "slow_ms": 1000},
}


def flags(params):
    out = []
    for key in ("promises", "think_ms", "deadline_ms", "slow_ms"):
        out += ["--" + key.replace("_", "-"), str(params[key])]
    return out


def commands(params):
    return {
        "rust-1-thread": [str(RUST_EXE), *flags(params), "--worker-threads", "1"],
        "rust-8-threads": [str(RUST_EXE), *flags(params), "--worker-threads", "8"],
        "python": [sys.executable, str(BASELINE), *flags(params)],
    }


if sys.platform == "win32":
    import ctypes
    from ctypes import wintypes

    _k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _k32.OpenProcess.restype = wintypes.HANDLE
    _k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    _k32.CloseHandle.argtypes = [wintypes.HANDLE]
    _k32.GetProcessTimes.argtypes = [wintypes.HANDLE] + [ctypes.POINTER(wintypes.FILETIME)] * 4

    class _Counters(ctypes.Structure):
        _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD),
                    ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t), ("PeakPagefileUsage", ctypes.c_size_t)]

    _k32.K32GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.POINTER(_Counters), wintypes.DWORD]

    def _seconds(ft):
        return ((ft.dwHighDateTime << 32) | ft.dwLowDateTime) / 1e7

    def measure(cmd):
        started = time.perf_counter()
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True)
        # 0x0400 query information, 0x0010 vm read: enough for times and memory counters.
        handle = _k32.OpenProcess(0x0410, False, proc.pid)
        out, _ = proc.communicate()
        wall = time.perf_counter() - started
        creation, exit_, kernel, user = (wintypes.FILETIME() for _ in range(4))
        _k32.GetProcessTimes(handle, creation, exit_, kernel, user)
        counters = _Counters()
        counters.cb = ctypes.sizeof(_Counters)
        _k32.K32GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb)
        _k32.CloseHandle(handle)
        if proc.returncode != 0:
            raise RuntimeError(f"{cmd[0]} exited with {proc.returncode}")
        return {"process_wall_s": wall, "cpu_s": _seconds(kernel) + _seconds(user),
                "peak_mib": counters.PeakWorkingSetSize / 2**20, "report": json.loads(out)}
else:
    import resource

    def measure(cmd):
        before = resource.getrusage(resource.RUSAGE_CHILDREN)
        started = time.perf_counter()
        out = subprocess.run(cmd, stdout=subprocess.PIPE, text=True, check=True).stdout
        wall = time.perf_counter() - started
        after = resource.getrusage(resource.RUSAGE_CHILDREN)
        cpu = (after.ru_utime + after.ru_stime) - (before.ru_utime + before.ru_stime)
        scale = 1024 if sys.platform != "darwin" else 1
        return {"process_wall_s": wall, "cpu_s": cpu,
                "peak_mib": after.ru_maxrss * scale / 2**20, "report": json.loads(out)}


def estimate(cpu_s, wall_s, peak_gib):
    """The same formulas as promisekeeper_bench::Model::estimate (see lib.rs)."""
    m = MODEL
    vcpus = m["reserved_vcpus"]
    util = min(1.0, cpu_s / (wall_s * vcpus)) if wall_s > 0 else 0.0
    wall_h = wall_s / 3600
    span = m["cpu_watts_max"] - m["cpu_watts_min"]
    cpu_kwh = vcpus * (m["cpu_watts_min"] + util * span) * wall_h / 1000
    mem_kwh = m["memory_kwh_per_gb_hour"] * m["reserved_gib"] * wall_h
    energy = (cpu_kwh + mem_kwh) * m["pue"]
    dynamic = vcpus * util * span * wall_h / 1000 * m["pue"]
    grid = m["grid_g_co2e_per_kwh"]
    return {
        "reserved_cost_usd": wall_s * (vcpus * m["price_per_vcpu_second_usd"]
                                       + m["reserved_gib"] * m["price_per_gib_second_usd"]),
        "attributed_cost_usd": cpu_s * m["price_per_vcpu_second_usd"]
                               + peak_gib * wall_s * m["price_per_gib_second_usd"],
        "carbon_g": energy * grid,
        "dynamic_carbon_g": dynamic * grid,
        "exceeds_reservation": cpu_s > wall_s * vcpus * 1.05,
    }


def self_check():
    """Pin this copy of the model to the hand calculation in promisekeeper-bench/src/lib.rs."""
    e = estimate(0.5, 1.0, 0.1)
    assert abs(e["reserved_cost_usd"] - 0.000019) < 1e-12
    assert abs(e["attributed_cost_usd"] - 0.0000092) < 1e-12
    assert abs(e["carbon_g"] - 3.3834e-4) < 1e-7
    assert abs(e["dynamic_carbon_g"] - 2.2400e-4) < 1e-7


def expected_counts(n):
    return {"resolved": n * 8 // 10, "failed": n // 10, "timed_out": n // 10, "other": 0}


def summarize(name, params, runs, empty_runs):
    """Steady-state view: the workload's CPU is the process total minus an empty run's total,
    and the wall time is the one the program measured around the workload itself. Start-up
    (the Python interpreter and asyncio import, the Rust runtime) is reported separately."""
    n = params["promises"]
    med = lambda key: statistics.median(r[key] for r in runs)
    # The OS charges CPU time in ticks of about 15.6 ms, so a single run is coarse. The mean
    # over many runs is the better estimate; wall time and memory use the median.
    startup_cpu = statistics.mean(r["cpu_s"] for r in empty_runs)
    cpu_total, peak_mib = statistics.mean(r["cpu_s"] for r in runs), med("peak_mib")
    cpu_s = max(0.0, cpu_total - startup_cpu)
    workload_wall = statistics.median(r["report"]["wall_s"] for r in runs)
    wall_s = workload_wall
    est = estimate(cpu_s, wall_s, peak_mib / 1024)
    want = expected_counts(n)
    counts_ok = all(all(r["report"][k] == v for k, v in want.items()) for r in runs)
    row = {
        "impl": name, "runs": len(runs), "promises": n,
        "workload_wall_s": workload_wall, "cpu_s": cpu_s, "cpu_total_s": cpu_total,
        "startup_cpu_s": startup_cpu,
        "peak_mib": peak_mib, "promises_per_s": n / workload_wall,
        "cpu_us_per_promise": cpu_s / n * 1e6,
        "counts_ok": counts_ok, "counts_seen": [
            {k: r["report"][k] for k in want} for r in runs],
    }
    if "engine_busy_s" in runs[0]["report"]:
        row["engine_busy_s"] = statistics.median(r["report"]["engine_busy_s"] for r in runs)
    # Only the one-worker runs fit the one-vCPU reservation the model prices.
    if not name.endswith("threads") and not est["exceeds_reservation"]:
        per_million = 1e6 / n
        row["reserved_cost_usd_per_million"] = est["reserved_cost_usd"] * per_million
        row["attributed_cost_usd_per_million"] = est["attributed_cost_usd"] * per_million
        row["carbon_g_per_million"] = est["carbon_g"] * per_million
        row["dynamic_carbon_g_per_million"] = est["dynamic_carbon_g"] * per_million
    return row


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=15)
    parser.add_argument("--scenarios", nargs="*", default=list(SCENARIOS))
    parser.add_argument("--out", default=str(ROOT / "bench" / "results"))
    args = parser.parse_args()
    self_check()
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    result = {"model": MODEL, "python": sys.version.split()[0], "platform": sys.platform,
              "runs_per_cell": args.runs, "scenarios": {}}
    for scenario in args.scenarios:
        params = SCENARIOS[scenario]
        cmds = commands(params)
        for cmd in cmds.values():  # one unmeasured warm-up each
            measure(cmd)
        empty = commands({**params, "promises": 0})
        raw = {name: [] for name in cmds}
        raw_empty = {name: [] for name in cmds}
        for _ in range(args.runs):  # interleave so drift hits every implementation alike
            for name, cmd in cmds.items():
                raw[name].append(measure(cmd))
                raw_empty[name].append(measure(empty[name]))
        rows = [summarize(name, params, raw[name], raw_empty[name]) for name in cmds]
        result["scenarios"][scenario] = {"params": params, "rows": rows, "raw": raw,
                                         "raw_empty": raw_empty}
        for row in rows:
            print(scenario, row["impl"], f'wall={row["workload_wall_s"]:.3f}s cpu={row["cpu_s"]:.3f}s (startup {row["startup_cpu_s"]:.3f}s) '
                  f'peak={row["peak_mib"]:.1f}MiB counts_ok={row["counts_ok"]}')
    (out_dir / "results.json").write_text(json.dumps(result, indent=2))
    columns = ["scenario", "impl", "promises", "workload_wall_s", "cpu_s", "startup_cpu_s",
               "peak_mib", "promises_per_s", "cpu_us_per_promise", "reserved_cost_usd_per_million",
               "attributed_cost_usd_per_million", "carbon_g_per_million",
               "dynamic_carbon_g_per_million", "counts_ok"]
    lines = [",".join(columns)]
    for scenario, data in result["scenarios"].items():
        for row in data["rows"]:
            row = {**row, "scenario": scenario}
            lines.append(",".join(
                f"{row[c]:.6g}" if isinstance(row.get(c), float) else str(row.get(c, ""))
                for c in columns))
    (out_dir / "results.csv").write_text("\n".join(lines) + "\n")
    if not all(r["counts_ok"] for s in result["scenarios"].values() for r in s["rows"]):
        print("COUNT MISMATCH: a run did not end with the expected 80/10/10 split", file=sys.stderr)
        sys.exit(2)


if __name__ == "__main__":
    main()
