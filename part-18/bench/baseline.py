"""The Python baseline: an asyncio promise tracker with the same workload as pk-bench.

It does what the Rust engine does for each promise, with the same rules:
  * a promise is Pending, then Running, then exactly one of Resolved, Failed or TimedOut
  * an illegal move raises (the Rust engine enforces this with `transition`)
  * a deadline cancels the agent and marks the promise TimedOut
  * every state change is published on a bounded status queue that one consumer drains
Agents are simulated the same way: sleep, then report a canned outcome.
Standard library only.
"""

import argparse
import asyncio
import json
import time

LEGAL = {
    "pending": {"running"},
    "running": {"resolved", "failed", "timed_out"},
}


class Promise:
    __slots__ = ("id", "agent", "task", "state", "result", "error")

    def __init__(self, pid, agent, task):
        self.id = pid
        self.agent = agent
        self.task = task
        self.state = "pending"
        self.result = None
        self.error = None

    def move(self, new_state):
        if new_state not in LEGAL.get(self.state, ()):
            raise RuntimeError(f"illegal transition {self.state} -> {new_state}")
        self.state = new_state


class Tracker:
    def __init__(self, queue_capacity=1024):
        self.promises = {}
        self.updates = asyncio.Queue(maxsize=queue_capacity)
        self.tasks = []

    async def submit(self, pid, agent, task, work, deadline):
        promise = Promise(pid, agent, task)
        self.promises[pid] = promise
        self.tasks.append(asyncio.create_task(self._drive(promise, work, deadline)))
        return pid

    async def _drive(self, promise, work, deadline):
        promise.move("running")
        await self.updates.put(("started", promise.id))
        try:
            outcome = await asyncio.wait_for(work(), timeout=deadline)
        except asyncio.TimeoutError:
            promise.move("timed_out")
            await self.updates.put(("timed_out", promise.id))
            return
        kind, value = outcome
        if kind == "ok":
            promise.result = value
            promise.move("resolved")
            await self.updates.put(("completed", promise.id))
        else:
            promise.error = value
            promise.move("failed")
            await self.updates.put(("failed", promise.id))

    async def wait_all(self):
        await asyncio.gather(*self.tasks)


def work_for(index, think, slow):
    async def agent():
        slot = index % 10
        if slot <= 7:
            await asyncio.sleep(think)
            return ("ok", "ok")
        if slot == 8:
            await asyncio.sleep(think)
            return ("error", "upstream returned 502")
        await asyncio.sleep(slow)
        return ("ok", "too late")

    return agent


async def run(args):
    tracker = Tracker()
    seen = 0

    async def drain():
        nonlocal seen
        while True:
            item = await tracker.updates.get()
            if item is None:
                return
            seen += 1

    drainer = asyncio.create_task(drain())
    think = args.think_ms / 1000
    slow = args.slow_ms / 1000
    deadline = args.deadline_ms / 1000

    started = time.perf_counter()
    for index in range(args.promises):
        await tracker.submit(index, "bench", f"task {index}", work_for(index, think, slow), deadline)
    await tracker.wait_all()
    await tracker.updates.put(None)
    await drainer
    wall = time.perf_counter() - started

    counts = {"resolved": 0, "failed": 0, "timed_out": 0, "other": 0}
    for promise in tracker.promises.values():
        counts[promise.state if promise.state in counts else "other"] += 1
    return {
        "impl": "python",
        "promises": len(tracker.promises),
        **counts,
        "status_updates": seen,
        "wall_s": round(wall, 6),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--promises", type=int, default=10_000)
    parser.add_argument("--think-ms", type=int, default=50)
    parser.add_argument("--deadline-ms", type=int, default=200)
    parser.add_argument("--slow-ms", type=int, default=1000)
    args = parser.parse_args()
    print(json.dumps(asyncio.run(run(args))))


if __name__ == "__main__":
    main()
