"""A Python orchestrator driving the Rust engine end to end.

The orchestration stays in Python. Each promise runs in the Rust engine, which calls the C
tool library underneath. Run `maturin develop` first, then:

    python examples/drive_engine.py
"""

import time

from promisekeeper_py import Engine

TASKS = [
    ("researcher", "summarize the Q3 10-K filings"),
    ("researcher", "list the vendors named in the audit"),
    ("analyst", "x" * 5000),  # longer than the C library accepts
]


def wait(engine: Engine, promise_id: str) -> dict:
    while True:
        status = engine.status(promise_id)
        if status["state"] not in ("pending", "running"):
            return status
        time.sleep(0.005)


def main() -> None:
    engine = Engine("digest")
    ids = [(engine.submit(agent, task), agent, task) for agent, task in TASKS]
    print(f"submitted {len(ids)} promises")
    for promise_id, agent, task in ids:
        status = wait(engine, promise_id)
        shown = status.get("result") or status.get("error")
        print(f"{promise_id[:8]}  {agent:<10} {task[:30]!r:<34} {status['state']:<9} {shown}")

    try:
        engine.submit("researcher", "")
    except ValueError as err:
        print(f"rejected at submit: {err}")
    try:
        engine.status("00000000-0000-0000-0000-000000000000")
    except KeyError as err:
        print(f"unknown id: {err}")


if __name__ == "__main__":
    main()
