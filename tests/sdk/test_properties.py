"""Hypothesis properties of the SDK, through the attempts of an Invocation.

The main property drives a generic workflow that interprets a random *program* of
ctx operations, under a simulated runtime that answers every fetch with random
present or absent values. Every attempt must be:

- deterministic: the same request gives the same response;
- verified: the runtime's checks (verify_invoke) accept the response;
- grammatical: every key read or asked for matches docs/keys.abnf;
- convergent: the fetches end.

The later properties are regression tests for bugs an SDK review found.
"""

from __future__ import annotations

import dataclasses
import os
import subprocess
import sys
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from hypothesis import HealthCheck, event, example, given, settings, strategies as st
from pydantic import BaseModel

from mz_workflows import (
    App,
    Ctx,
    EffectError,
    Idempotent,
    Workflow,
    action,
    observable,
    view,
)
from mz_workflows.protocol import InvokeRequest, InvokeResponse, Snapshot, verify_invoke
from mz_workflows.protocol.keys import InvalidKey, after_key, deadline_of, input_key, parse_key, row_key
from mz_workflows.sdk.errors import UsageError
from mz_workflows.sdk.invoke import Invocation, Miss, handle_invoke
from mz_workflows.sdk.jsonable import to_json
from mz_workflows.sdk.timescale import ms
from tests.protocol.abnf import matches


class Thing(BaseModel):
    a: Any = None
    b: Any = None


THINGS = view("s.t", key="id", row=Thing)
T0 = 1_793_905_200_000


class Args(BaseModel):
    id: str
    n: int


class Kind(BaseModel):
    kind: str


@action("x.do", key=("id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
async def do(args: Args, idempotency_key: str) -> None: ...


@observable("t.look", version="1")
async def look(q: str) -> int:
    return len(q)


@observable("t.classify", version="1")
async def classify(prompt: str) -> Kind:
    raise NotImplementedError


@observable("t.say", version="1")
async def say(prompt: str) -> Any: ...


wf = Workflow("prop")
kid = Workflow("kid")


@kid.run
async def only(ctx: Ctx, inp: Any) -> Any:
    return inp


@wf.run
async def run(ctx: Ctx, inp: dict) -> list:
    """Interprets inp["ops"], one ctx operation each."""
    out: list = []
    for op in inp["ops"]:
        k = op["op"]
        if k == "read":
            row = ctx.rows(THINGS, fields=op["fields"]).get(op["id"])
            out.append(None if row is None else {f: getattr(row, f) for f in op["fields"]})
        elif k == "ask":
            out.append(to_json(await ctx.observe(classify if op["typed"] else say, op["prompt"])))
        elif k == "observable":
            out.append(await ctx.observe(look, op["arg"]))
        elif k == "all":
            out.append([to_json(x) for x in await ctx.all(*(ctx.observe(say, p) for p in op["prompts"]))])
        elif k == "act":
            handle = ctx.commit(
                do, {"id": op["id"], "n": op["n"]}, timeout=timedelta(minutes=5) if op["timeout"] else None
            )
            if op["wait"]:
                try:
                    await handle
                    out.append("confirmed")
                except EffectError as e:
                    out.append(type(e).__name__)
        elif k == "approve":
            d = await ctx.approval(
                op["name"],
                show={"amount": op["amount"], "note": "x"},
                material=("amount",),
                timeout=timedelta(hours=1) if op["timeout"] else None,
            )
            out.append(d.outcome)
        elif k == "sleep":
            await ctx.sleep(timedelta(seconds=op["seconds"]), name=op["name"])
            out.append("woke")
        elif k == "events":
            out.append(ctx.events(op["name"]))
        elif k == "child":
            out.append(to_json(await ctx.child("kid", op["key"], {"q": 1})))
        elif k == "log":
            ctx.log("step", n=len(out))
        elif k == "fail":
            raise ValueError("boom")
    return out


APP = App([wf, kid], actions=[do], observables=[look, classify, say], views=[THINGS], code_version="prop")
MANIFEST = APP.manifest()

# --- strategies ------------------------------------------------------------------

names = st.text(alphabet=st.characters(exclude_categories=("Cs",)), min_size=1, max_size=6)
small = st.integers(0, 3)
ops = st.one_of(
    st.fixed_dictionaries({"op": st.just("read"), "id": names, "fields": st.sampled_from([["a"], ["b"], ["a", "b"]])}),
    st.fixed_dictionaries({"op": st.just("ask"), "prompt": names, "typed": st.booleans()}),
    st.fixed_dictionaries({"op": st.just("observable"), "arg": names}),
    st.fixed_dictionaries({"op": st.just("all"), "prompts": st.lists(names, min_size=1, max_size=3)}),
    st.fixed_dictionaries(
        {"op": st.just("act"), "id": names, "n": small, "wait": st.booleans(), "timeout": st.booleans()}
    ),
    st.fixed_dictionaries({"op": st.just("approve"), "name": names, "amount": small, "timeout": st.booleans()}),
    st.fixed_dictionaries({"op": st.just("sleep"), "name": names, "seconds": st.integers(1, 10_000)}),
    st.fixed_dictionaries({"op": st.just("events"), "name": names}),
    st.fixed_dictionaries({"op": st.just("child"), "key": names}),
    st.just({"op": "log"}),
    st.just({"op": "fail"}),
)
programs = st.lists(ops, min_size=1, max_size=8)

ANSWERS = [
    {"result": {"kind": "k"}, "error": None},
    {"result": "text", "error": None},
    {"result": 3, "error": None},
    {"result": None, "error": "boom"},
    *(
        {"result": {"outcome": o, "note": None, "approver": "a", "edited": e}, "error": None}
        for o, e in (("approved", None), ("rejected", None), ("edited", {"amount": 2, "note": "y"}))
    ),
]
OUTCOMES = [
    {"state": s, "result": None, "error": None if s == "confirmed" else "boom"}
    for s in ("confirmed", "failed", "unknown", "superseded")
]


def value_for(key: str, data: st.DataObject) -> Any:
    """A plausible present value for a key, by its prefix."""
    prefix = parse_key(key).prefix
    pick = {
        "row:": st.one_of(st.none(), st.integers(-5, 5)),
        "result:": st.sampled_from(ANSWERS),
        "race:": st.sampled_from([{"timed_out": True}, *ANSWERS, *OUTCOMES]),
        "outcome:": st.sampled_from(OUTCOMES),
        "decision:": st.sampled_from(
            [{"choice": c, "result": None, "decided_by": "ops", "note": None} for c in ("done", "reissue", "abandon")]
        ),
        "released:": st.sampled_from([{"by": "undo"}, {"by": "update"}, {"by": "decision"}]),
        "obligation:": st.just([]),
        "after:": st.just({"fired_at": 1}),
        "events:": st.lists(st.integers(0, 3), max_size=3),
        "result:case:": st.just({"status": "done", "output": {"verdict": "ok"}, "error": None, "input": {"q": 1}}),
    }[prefix]
    return data.draw(pick)


def request(values: dict, absent: list, invocation: str, timers: dict[str, int] | None = None) -> InvokeRequest:
    return InvokeRequest(
        timers=timers or {},
        invocation_id=invocation,
        code_version="prop",
        workflow="prop",
        case_id="c-1",
        reason="property",
        read_at=T0,
        snapshot=Snapshot(values=values, absent=absent),
    )


# --- the main property -------------------------------------------------------------


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(program=programs, data=st.data())
def test_random_programs_are_deterministic_verified_and_convergent(program: list, data: st.DataObject) -> None:
    values: dict[str, Any] = {input_key("prop", "c-1"): {"ops": program}}
    absent: list[str] = []
    timers: dict[str, int] = {}
    invocation = str(uuid.UUID(int=0))
    for n in range(1, 100):
        req = request(values, absent, invocation, timers)
        res = Invocation(APP, req).attempt()
        again = Invocation(APP, req).attempt()
        if isinstance(res, Miss):
            assert res == again, "not deterministic"
            for key in res.keys:
                timed = deadline_of(key)
                assert matches("key", timed or key), f"{key!r} is outside docs/keys.abnf"
                assert not req.snapshot.knows(key), f"missed {key!r}, which the snapshot holds"
                if timed is not None and data.draw(st.booleans(), label=f"recorded {key}"):
                    timers[timed] = T0 + data.draw(st.integers(-5000, 5000), label=f"deadline {key}")
                elif timed is None and data.draw(st.booleans(), label=f"present {key}"):
                    values[key] = value_for(key, data)
                else:
                    absent.append(key)
            continue
        assert isinstance(again, InvokeResponse)
        assert res.model_dump(mode="json") == again.model_dump(mode="json"), "not deterministic"
        assert verify_invoke(MANIFEST, req, res) == [], "the runtime would reject this response"
        for r in res.reads:
            assert matches("key", r.key), f"{r.key!r} is outside docs/keys.abnf"
        event(f"final status: {res.status}")
        event(f"attempts: {'1' if n == 1 else '2-3' if n <= 3 else '4+'}")
        for e in ("effects", "calls", "approvals", "children"):
            if getattr(res, e):
                event(f"emitted {e}")
        return
    pytest.fail("the body did not reach an answer in 100 attempts")


# --- regressions for the review's bugs ---------------------------------------------


@given(st.text(max_size=3), st.text(max_size=3), st.text(max_size=3))
def test_key_builders_only_build_grammatical_keys(a: str, b: str, c: str) -> None:
    """Review issue 3: a builder refuses what docs/keys.abnf forbids."""
    for build, args in ((row_key, (a, b, c)), (after_key, (a, b, c))):
        try:
            key = build(*args)
        except InvalidKey:
            assert "" in args
        else:
            assert matches("key", key)


def test_empty_read_key_fails_the_run_instead_of_raising() -> None:
    w = Workflow("empty")

    @w.run
    def read_empty(ctx: Ctx, inp: Any) -> Any:
        return ctx.rows(THINGS, fields=("a",)).get("")

    ep = App([w], views=[THINGS], code_version="v")
    req = InvokeRequest(
        invocation_id=str(uuid.UUID(int=0)),
        code_version="v",
        workflow="empty",
        case_id="c",
        reason="t",
        read_at=T0,
        snapshot=Snapshot(values={input_key("empty", "c"): {}}),
    )
    assert handle_invoke(ep, req, lambda keys: {}).status == "failed"


class FlagArgs(BaseModel):
    k: bool | int | str


@given(st.booleans() | st.integers(-3, 3) | names)
def test_effect_keys_agree_with_verify(key_value: Any) -> None:
    @action("f.bump", key=("k",))
    def bump(args: FlagArgs, key: str) -> None: ...

    w = Workflow("flags")

    @w.run
    def go(ctx: Ctx, inp: Any) -> None:
        ctx.commit(bump, {"k": key_value})

    ep = App([w], actions=[bump], code_version="v")
    req = InvokeRequest(
        invocation_id=str(uuid.UUID(int=0)),
        code_version="v",
        workflow="flags",
        case_id="c",
        reason="t",
        read_at=T0,
        snapshot=Snapshot(values={input_key("flags", "c"): {}}),
    )
    invocation = Invocation(ep, req)
    res = invocation.run(lambda keys: {})  # The effect's outcome is absent: it was never sent.
    assert res.status == "done"
    assert verify_invoke(ep.manifest(), invocation.request, res) == []


@given(st.integers(0, 10**9))
@example(1001)  # About 1% of values are off by one; pin a known one so the property cannot miss.
def test_ms_is_exact(n: int) -> None:
    assert ms(timedelta(milliseconds=n)) == n


def _in_subprocess(code: str, env: dict[str, str]) -> str:
    return subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=True,
        env={**os.environ, **env},
        cwd=os.getcwd(),
    ).stdout.strip()


def test_aware_sleep_until_is_host_independent() -> None:
    code = (
        "from datetime import datetime, UTC; from mz_workflows.sdk.timescale import ms_of; "
        "print(ms_of(datetime(2026, 11, 17, tzinfo=UTC)))"
    )
    assert len({_in_subprocess(code, {"TZ": tz}) for tz in ("UTC", "America/New_York")}) == 1
    assert int(_in_subprocess(code, {})) == int(datetime(2026, 11, 17, tzinfo=UTC).timestamp() * 1000)


@dataclasses.dataclass
class _Box:
    inner: Any


class _Model(BaseModel):
    inner: Any


_wrappers = st.sampled_from([lambda v: [v], lambda v: (v,), lambda v: {"k": v}, _Box, lambda v: _Model(inner=v)])


@given(
    st.sets(st.text(max_size=3), max_size=3) | st.frozensets(st.integers(), max_size=3), st.lists(_wrappers, max_size=4)
)
def test_to_json_rejects_sets_at_any_depth(s: Any, wrappers: list) -> None:
    value = s
    for wrap in wrappers:
        value = wrap(value)
    with pytest.raises(UsageError, match="sets are not allowed"):
        to_json(value)
    to_json(value, allow_sets=True)  # observable and action results may hold sets
