"""Tests of the Rust engine as Python sees it. Build first: `maturin develop`."""

import time

import pytest

from promisekeeper_py import Engine


def wait_for_end(engine: Engine, promise_id: str, timeout: float = 5.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status = engine.status(promise_id)
        if status["state"] not in ("pending", "running"):
            return status
        time.sleep(0.005)
    raise AssertionError(f"promise {promise_id} never finished")


def test_submit_returns_an_id_and_the_promise_resolves():
    engine = Engine("upper")
    promise_id = engine.submit("researcher", "summarize the Q3 filings")
    assert isinstance(promise_id, str)
    status = wait_for_end(engine, promise_id)
    assert status == {"state": "resolved", "result": "SUMMARIZE THE Q3 FILINGS"}


def test_default_tool_is_digest():
    engine = Engine()
    status = wait_for_end(engine, engine.submit("researcher", "abc"))
    assert status["state"] == "resolved"
    assert status["result"].startswith("fnv1a64:")
    assert status["result"].endswith(":3")


def test_an_empty_task_is_rejected_at_submit():
    engine = Engine()
    with pytest.raises(ValueError, match="invalid task"):
        engine.submit("researcher", "")


def test_a_c_failure_shows_up_as_a_failed_promise():
    engine = Engine("digest")
    promise_id = engine.submit("researcher", "x" * 5000)
    status = wait_for_end(engine, promise_id)
    assert status == {"state": "failed", "error": "tool 'digest' failed: input_too_long"}


def test_status_of_an_unknown_id_raises_key_error():
    with pytest.raises(KeyError):
        Engine().status("not-an-id")


def test_an_unknown_c_tool_fails_at_construction():
    with pytest.raises(ValueError, match="unknown C tool"):
        Engine("nope")


def test_many_promises_from_python_all_resolve():
    engine = Engine("upper")
    ids = [engine.submit("researcher", f"job {i}") for i in range(200)]
    results = {wait_for_end(engine, i)["result"] for i in ids}
    assert results == {f"JOB {i}" for i in range(200)}


def test_non_ascii_text_round_trips():
    engine = Engine("upper")
    status = wait_for_end(engine, engine.submit("researcher", "héllo wörld"))
    assert status["result"] == "HéLLO WöRLD"


def test_a_nul_byte_in_the_task_fails_the_promise_not_the_process():
    engine = Engine("digest")
    status = wait_for_end(engine, engine.submit("researcher", "ab\0cd"))
    assert status["state"] == "failed"
    assert "interior_nul" in status["error"]
