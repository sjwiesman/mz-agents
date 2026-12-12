"""Observations answered inside the invoke loop: a run that waits only
on calls it made for the first time has them answered inline and runs again at
once. What is recorded matches what the `open_calls` loop records, failures
and timeouts follow the same rules, and a crash mid-call recovers through the
`open_calls` loop.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest

from mz_workflows import Ctx, ObservableError, PermanentError, Retry, RetryableError, Workflow, observable
from mz_workflows.runtime import caller as caller_module
from mz_workflows.runtime.caller import Caller
from mz_workflows.runtime.dispatch import Lease
from mz_workflows.runtime.invoker import Invoker
from mz_workflows.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")

WAIT = timedelta(seconds=60)


@observable("eager.lookup", version="1", retry=Retry(max_attempts=2, backoff=timedelta(seconds=1)))
async def lookup(q: str) -> str:
    return q


@observable("eager.say", version="1")
async def say(text: str) -> str:
    return text


chain = Workflow("eager_chain")


@chain.run
async def run_chain(ctx: Ctx, inp: dict) -> dict:
    found = await ctx.observe(lookup, inp["q"])
    try:
        again = await ctx.observe(lookup, f"{found}!")
    except ObservableError as e:
        again = f"failed: {e}"
    reply = await ctx.observe(say, f"say {again}")
    return ctx.end({"found": found, "again": again, "reply": reply})


def answer(q: str) -> str:
    """Echoes `q`, except that a follow-up lookup (ending in "!") of "permanent" or "retryable" fails so."""
    if q.endswith("!") and "permanent" in q:
        raise PermanentError("no such thing")
    if q.endswith("!") and "retryable" in q:
        raise RetryableError("try later")
    return f"<{q}>"


def scripted(sim: Simulation) -> Simulation:
    sim.observable(lookup).returns(answer)
    sim.observable(say).returns("said")
    return sim


@pytest.fixture(scope="module")
def eager() -> Iterator[Simulation]:
    with Simulation(chain, observables=[lookup, say], time_scale=60) as s:
        yield scripted(s)


@pytest.fixture(scope="module")
def plain() -> Iterator[Simulation]:
    with Simulation(chain, observables=[lookup, say], time_scale=60, eager_calls=0) as s:
        yield scripted(s)


@pytest.fixture
def answered(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The fingerprint of every call the runtime answered, prefixed `inline:` for one answered inside the
    invoke loop and `call:` for one answered through `open_calls`."""
    seen: list[str] = []
    real = Caller._answer

    async def spy(self: Caller, row: tuple, lease: Lease | None = None) -> None:
        task = asyncio.current_task()
        assert task is not None
        seen.append(task.get_name())
        await real(self, row, lease)

    monkeypatch.setattr(Caller, "_answer", spy)
    return seen


def ledger(sim: Simulation, case_id: str) -> tuple[list[tuple], list[tuple]]:
    """The case's requests, `(fingerprint, kind, request)`, and their distinct results, `(fingerprint, result,
    error, expires after ms)`, in a form two Simulations can compare. An error result is re-asked each time it
    expires, so how often it repeats depends on wall time and is left out."""
    requests = sim._query(
        "SELECT fingerprint, kind, request FROM requests WHERE request ->> 'case' = %s ORDER BY fingerprint", [case_id]
    )
    results = sim._query(
        "SELECT DISTINCT r.fingerprint, r.result, r.error, r.expires_at::text::bigint - r.at::text::bigint "
        "FROM results r "
        "WHERE r.fingerprint IN (SELECT fingerprint FROM requests WHERE request ->> 'case' = %s) "
        "ORDER BY r.fingerprint",
        [case_id],
    )
    return requests, results


def test_inline_calls_are_recorded_as_open_calls_records_them(
    eager: Simulation, plain: Simulation, answered: list[str]
) -> None:
    """All three observations of a case are answered inline, and
    the requests, results and output match a runtime that answers every call
    through `open_calls`."""
    for sim in (eager, plain):
        assert sim.start(chain, "same", {"q": "same"}).result(WAIT).output == {
            "found": "<same>",
            "again": "<<same>!>",
            "reply": "said",
        }
    assert ledger(eager, "same") == ledger(plain, "same")
    requests, results = ledger(eager, "same")
    assert sorted(kind for _, kind, _ in requests) == ["observe", "observe", "observe"]
    assert len(results) == 3
    inline = [name for name in answered if name.startswith("inline:")]
    assert sorted(inline) == sorted(f"inline:{fp}" for fp, _, _ in requests)
    assert [c for (c,) in eager.observable(lookup).calls()].count("same") == 1


def test_a_failed_inline_call_is_an_error_result(eager: Simulation, plain: Simulation) -> None:
    """An observable that fails permanently is answered at once with an error that
    expires after `error_retry`. One that fails transiently is retried per its
    Retry policy first. Either way the body sees ObservableError, and the requests
    and results match a runtime that answers through `open_calls`."""
    for q in ("permanent", "retryable"):
        for sim in (eager, plain):
            out = sim.start(chain, q, {"q": q}).result(WAIT).output
            assert out["again"].startswith("failed: "), out
        assert ledger(eager, q) == ledger(plain, q)
        _, results = ledger(eager, q)
        failed = [(error, expires) for _, _, error, expires in results if error is not None]
        assert len(failed) == 1 and failed[0][1] == 5 * 60_000 // 60  # error_retry, at the 60-fold time scale
    attempts = [c for (c,) in eager.observable(lookup).calls()]
    assert attempts.count("<permanent>!") == 1
    assert attempts.count("<retryable>!") == 2  # max_attempts


def test_a_timed_out_inline_call_is_retried(eager: Simulation, answered: list[str]) -> None:
    """An observe request that times out is retried per the observable's Retry policy,
    inline as through `open_calls`, and its answer is recorded once."""
    eager.fail_requests("observe", timeout=True)
    assert eager.start(chain, "slow", {"q": "slow"}).result(WAIT).output == {
        "found": "<slow>",
        "again": "<<slow>!>",
        "reply": "said",
    }
    assert [c for (c,) in eager.observable(lookup).calls()].count("slow") == 1  # The timed-out attempt never arrived.
    _, results = ledger(eager, "slow")
    assert len(results) == 3 and all(error is None for _, _, error, _ in results)
    assert all(name.startswith("inline:") for name in answered)


def test_a_crash_mid_inline_call_recovers_through_open_calls(
    eager: Simulation, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A runtime that stops after making an inline call but before recording
    its answer leaves the call open. The next runtime answers it through
    `open_calls`, and the case finishes with one request and one result per
    call."""
    stuck: list[str] = []
    real = caller_module.record_result

    async def stop_before_recording(conn: Any, fingerprint: str, *args: Any) -> None:
        if not stuck:
            stuck.append(fingerprint)
            await asyncio.Event().wait()  # Until the runtime stops.
        await real(conn, fingerprint, *args)

    monkeypatch.setattr(caller_module, "record_result", stop_before_recording)
    handle = eager.start(chain, "crash", {"q": "crash"})
    deadline = time.monotonic() + 30
    while not stuck:
        assert time.monotonic() < deadline, "the first call was never answered inline"
        time.sleep(0.05)
    eager.restart()
    assert eager.result(chain, "crash") is None
    assert handle.result(WAIT).output == {"found": "<crash>", "again": "<<crash>!>", "reply": "said"}
    assert [c for (c,) in eager.observable(lookup).calls()].count("crash") == 2  # Made again: its answer was lost.
    requests, results = ledger(eager, "crash")
    assert len(requests) == 3 and len(results) == 3
    assert stuck[0] in [fp for fp, _, _ in requests]


def test_a_call_listed_before_its_run_commits_returns_is_answered_once(
    eager: Simulation, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`open_calls` can list a call before the commit of the run that asks
    for it returns to the invoker. The call is reserved before that commit,
    so the `open_calls` loop waits for the inline answer instead of calling
    again."""
    real = Invoker._record

    async def slow_ack(self: Invoker, *args: Any) -> None:
        await real(self, *args)
        await asyncio.sleep(3)  # Past the subscription's latency: `open_calls` lists the call meanwhile.

    monkeypatch.setattr(Invoker, "_record", slow_ack)
    assert eager.start(chain, "late-ack", {"q": "late-ack"}).result(WAIT).output == {
        "found": "<late-ack>",
        "again": "<<late-ack>!>",
        "reply": "said",
    }
    assert [c for (c,) in eager.observable(lookup).calls()].count("late-ack") == 1
    assert [c for (c,) in eager.observable(lookup).calls()].count("<late-ack>!") == 1
    requests, results = ledger(eager, "late-ack")
    assert len(requests) == 3 and len(results) == 3
