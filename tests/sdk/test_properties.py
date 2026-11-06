"""Hypothesis properties of the SDK, through handle_invoke.

The main property drives a generic workflow that interprets a random *program* of
ctx operations, under a simulated runtime that answers every `needs` with random
present or absent values. Every round must be:

- deterministic: the same request gives the same response;
- verified: the runtime's checks (verify_invoke) accept the response;
- grammatical: every key read or asked for matches docs/keys.abnf;
- convergent: the round loop ends.

Properties that fail on known bugs are strict xfails pointing at
docs/reviews/2026-11-05-sdk-review.md, so fixing a bug turns its test red until
the marker is removed.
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
from hypothesis import HealthCheck, event, example, given, settings
from hypothesis import strategies as st
from pydantic import BaseModel

from mz_agents.protocol import InvokeRequest, InvokeResponse, Snapshot, verify_invoke
from mz_agents.protocol.keys import after_key, input_key, parse_key, row_key
from mz_agents.sdk import (
    Ctx,
    EffectFailed,
    EffectTimeout,
    Endpoint,
    Idempotent,
    View,
    Workflow,
    Writes,
    action,
    handle_invoke,
    tool,
)
from mz_agents.sdk.errors import SdkError
from mz_agents.sdk.jsonable import to_json
from mz_agents.sdk.timescale import ms
from tests.protocol.abnf import matches

THINGS = View("s.t", "id", ("a", "b"))
T0 = 1_793_905_200_000


class Args(BaseModel):
    id: str
    n: int


class Kind(BaseModel):
    kind: str


@action("x.do", key=("id",), idempotency=Idempotent(ttl=timedelta(hours=1)),
        writes=[Writes(THINGS, "id", "a", lambda cur, a: (cur if isinstance(cur, int) else 0) + a.n)])
async def do(args: Args, idempotency_key: str) -> None: ...


@tool("t.look", version="1")
async def look(q: str) -> int:
    return len(q)


wf = Workflow("prop")
wf.view(THINGS.relation, key=THINGS.key, columns=THINGS.columns)
kid = Workflow("kid")


@kid.step
async def only(ctx: Ctx[str], inp: Any) -> Any:
    return inp


@wf.step
async def run(ctx: Ctx[str], inp: dict) -> list:
    """Interprets inp["ops"], one ctx operation each."""
    out: list = []
    for op in inp["ops"]:
        k = op["op"]
        if k == "read":
            row = ctx.read(THINGS, op["id"], fields=op["fields"])
            out.append(None if row is None else row.as_dict())
        elif k == "model":
            out.append(to_json(await ctx.model(op["prompt"], output=Kind if op["typed"] else None)))
        elif k == "tool":
            out.append(await ctx.tool(look, op["arg"]))
        elif k == "all":
            out.append([to_json(x) for x in await ctx.all(*(ctx.model(p) for p in op["prompts"]))])
        elif k == "act":
            handle = ctx.act(do, {"id": op["id"], "n": op["n"]})
            if op["wait"]:
                try:
                    await ctx.confirmed(handle, timeout=timedelta(minutes=5) if op["timeout"] else None)
                    out.append("confirmed")
                except (EffectFailed, EffectTimeout) as e:
                    out.append(type(e).__name__)
        elif k == "approve":
            d = await ctx.approval(op["name"], show={"amount": op["amount"], "note": "x"}, material=("amount",),
                                   timeout=timedelta(hours=1) if op["timeout"] else None)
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
        elif k == "finish":
            ctx.finish()
    return out


ENDPOINT = Endpoint([wf, kid], actions=[do], tools=[look], code_version="prop")
MANIFEST = ENDPOINT.manifest()

# --- strategies ------------------------------------------------------------------

names = st.text(alphabet=st.characters(exclude_categories=("Cs",)), min_size=1, max_size=6)
small = st.integers(0, 3)
ops = st.one_of(
    st.fixed_dictionaries({"op": st.just("read"), "id": names,
                           "fields": st.sampled_from([["a"], ["b"], ["a", "b"]])}),
    st.fixed_dictionaries({"op": st.just("model"), "prompt": names, "typed": st.booleans()}),
    st.fixed_dictionaries({"op": st.just("tool"), "arg": names}),
    st.fixed_dictionaries({"op": st.just("all"), "prompts": st.lists(names, min_size=1, max_size=3)}),
    st.fixed_dictionaries({"op": st.just("act"), "id": names, "n": small, "wait": st.booleans(),
                           "timeout": st.booleans()}),
    st.fixed_dictionaries({"op": st.just("approve"), "name": names, "amount": small, "timeout": st.booleans()}),
    st.fixed_dictionaries({"op": st.just("sleep"), "name": names, "seconds": st.integers(1, 10_000)}),
    st.fixed_dictionaries({"op": st.just("events"), "name": names}),
    st.fixed_dictionaries({"op": st.just("child"), "key": names}),
    st.just({"op": "log"}),
    st.just({"op": "fail"}),
    st.just({"op": "finish"}),
)
programs = st.lists(ops, min_size=1, max_size=8)

ANSWERS = [
    {"result": {"kind": "k"}, "error": None}, {"result": "text", "error": None}, {"result": 3, "error": None},
    {"result": None, "error": "boom"},
    {"result": {"outcome": "approved", "note": None, "approver": "a", "edited": None}, "error": None},
]


def value_for(key: str, data: st.DataObject) -> Any:
    """A plausible present value for a key, by its prefix."""
    prefix = parse_key(key).prefix
    pick = {
        "row:": st.one_of(st.none(), st.integers(-5, 5)),
        "result:": st.sampled_from(ANSWERS),
        "race:": st.sampled_from([{"timed_out": True}, *ANSWERS, "confirmed", "failed"]),
        "outcome:": st.sampled_from(["confirmed", "failed", "unknown", "superseded"]),
        "after:": st.just({"fired_at": 1}),
        "events:": st.lists(st.integers(0, 3), max_size=3),
        "result:case:": st.just({"verdict": "ok"}),
    }[prefix]
    return data.draw(pick)


def request(values: dict, absent: list, rnd: int, invocation: str) -> InvokeRequest:
    return InvokeRequest(protocol=0, invocation_id=invocation, round=rnd, code_version="prop", workflow="prop",
                         case_id="c-1", step="run", reason="property", read_at=T0,
                         snapshot=Snapshot(values=values, absent=absent), models={"default": "m1"})


# --- the main property -------------------------------------------------------------


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(program=programs, data=st.data())
def test_random_programs_are_deterministic_verified_and_convergent(program: list, data: st.DataObject) -> None:
    values: dict[str, Any] = {input_key("prop", "c-1"): {"ops": program}}
    absent: list[str] = []
    invocation = str(uuid.UUID(int=0))
    for rnd in range(1, 100):
        req = request(values, absent, rnd, invocation)
        res = handle_invoke(ENDPOINT, req)
        again = handle_invoke(ENDPOINT, req)
        assert res.model_dump(mode="json") == again.model_dump(mode="json"), "not deterministic"
        assert verify_invoke(MANIFEST, req, res) == [], "the runtime would reject this response"
        for key in [*res.missing, *(r.key for r in res.reads)]:
            assert matches("key", key), f"{key!r} is outside docs/keys.abnf"
        if res.status != "needs":
            event(f"final status: {res.status}")
            event(f"rounds: {'1' if rnd == 1 else '2-3' if rnd <= 3 else '4+'}")
            for e in ("effects", "calls", "approvals", "children", "writes"):
                if getattr(res, e):
                    event(f"emitted {e}")
            return
        for key in res.missing:
            if data.draw(st.booleans(), label=f"present {key}"):
                values[key] = value_for(key, data)
            else:
                absent.append(key)
    pytest.fail("the round loop did not converge in 100 rounds")


# --- properties of known bugs (strict xfails) ----------------------------------------


@pytest.mark.xfail(strict=True, reason="key builders accept empty components, which docs/keys.abnf forbids "
                                      "(review issue 3)")
@given(st.text(max_size=3), st.text(max_size=3), st.text(max_size=3))
def test_key_builders_only_build_grammatical_keys(a: str, b: str, c: str) -> None:
    for key in (row_key(a, b, c), after_key(a, b, c, a)):
        assert matches("key", key)


@pytest.mark.xfail(strict=True, reason="an empty key component raises out of handle_invoke instead of failing "
                                      "the run (review issue 3)")
def test_empty_read_key_fails_the_run_instead_of_raising() -> None:
    w = Workflow("empty")
    w.view(THINGS.relation, key=THINGS.key, columns=THINGS.columns)

    @w.step
    def read_empty(ctx: Ctx[str], inp: Any) -> Any:
        return ctx.read(THINGS, "", fields=("a",))

    ep = Endpoint([w], code_version="v")
    req = InvokeRequest(protocol=0, invocation_id=str(uuid.UUID(int=0)), round=1, code_version="v", workflow="empty",
                        case_id="c", step="read_empty", reason="t", read_at=T0, models={},
                        snapshot=Snapshot(values={input_key("empty", "c"): {}}))
    assert handle_invoke(ep, req).status == "failed"


@pytest.mark.xfail(strict=True, reason="verify.py renders a bool key_arg as 'True', the SDK and SQL as 'true', "
                                      "so a valid response is rejected (review issue 5)")
@given(st.booleans() | st.integers(-3, 3) | names)
def test_predicted_write_keys_agree_with_verify(key_value: Any) -> None:
    flags = View("s.f", "k", ("cnt",))

    class FlagArgs(BaseModel):
        k: bool | int | str

    @action("f.bump", key=("k",), writes=[Writes(flags, "k", "cnt", lambda cur, a: 1)])
    def bump(args: FlagArgs, key: str) -> None: ...

    w = Workflow("flags")
    w.view(flags.relation, key=flags.key, columns=flags.columns)

    @w.step
    def go(ctx: Ctx[str], inp: Any) -> None:
        ctx.act(bump, {"k": key_value})

    ep = Endpoint([w], actions=[bump], code_version="v")
    base = {input_key("flags", "c"): {}}
    req = InvokeRequest(protocol=0, invocation_id=str(uuid.UUID(int=0)), round=1, code_version="v", workflow="flags",
                        case_id="c", step="go", reason="t", read_at=T0, models={}, snapshot=Snapshot(values=base))
    res = handle_invoke(ep, req)
    req = InvokeRequest(**{**req.model_dump(), "round": 2,
                           "snapshot": Snapshot(values=base, absent=res.missing)})
    res = handle_invoke(ep, req)
    assert res.status == "done"
    assert verify_invoke(ep.manifest(), req, res) == []


@pytest.mark.xfail(strict=True, reason="timescale.ms truncates: ms(timedelta(milliseconds=1001)) == 1000 "
                                      "(review, other findings)")
@given(st.integers(0, 10**9))
@example(1001)  # About 1% of values are off by one; pin a known one so the property cannot miss.
def test_ms_is_exact(n: int) -> None:
    assert ms(timedelta(milliseconds=n)) == n


def _in_subprocess(code: str, env: dict[str, str]) -> str:
    return subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True,
                          env={**os.environ, **env}, cwd=os.getcwd()).stdout.strip()


@pytest.mark.xfail(strict=True, reason="sleep_until with a naive datetime uses the host's timezone, so fire_at "
                                      "differs between hosts (review issue 5)")
def test_sleep_until_deadline_does_not_depend_on_the_host_timezone() -> None:
    code = ("from datetime import datetime; from mz_agents.sdk.ctx import ms_of; "
            "print(ms_of(datetime(2026, 11, 17)))")
    deadlines = {_in_subprocess(code, {"TZ": tz}) for tz in ("UTC", "America/New_York", "Asia/Tokyo")}
    assert len(deadlines) == 1, deadlines


def test_aware_sleep_until_is_host_independent() -> None:
    """The control for the xfail above: an aware datetime is unambiguous."""
    code = ("from datetime import datetime, UTC; from mz_agents.sdk.ctx import ms_of; "
            "print(ms_of(datetime(2026, 11, 17, tzinfo=UTC)))")
    assert len({_in_subprocess(code, {"TZ": tz}) for tz in ("UTC", "America/New_York")}) == 1
    assert int(_in_subprocess(code, {})) == int(datetime(2026, 11, 17, tzinfo=UTC).timestamp() * 1000)


@dataclasses.dataclass
class _Box:
    inner: Any


class _Model(BaseModel):
    inner: Any


_wrappers = st.sampled_from([lambda v: [v], lambda v: (v,), lambda v: {"k": v}, _Box, lambda v: _Model(inner=v)])


@given(st.sets(st.text(max_size=3), max_size=3) | st.frozensets(st.integers(), max_size=3),
       st.lists(_wrappers, max_size=4))
def test_to_json_rejects_sets_at_any_depth(s: Any, wrappers: list) -> None:
    value = s
    for wrap in wrappers:
        value = wrap(value)
    with pytest.raises(SdkError, match="sets are not allowed"):
        to_json(value)
    to_json(value, allow_sets=True)  # tool and action results may hold sets
