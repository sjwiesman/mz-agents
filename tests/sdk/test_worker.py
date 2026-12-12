"""The SDK worker, driven by a dispatcher over an in-memory session."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from decimal import Decimal
from typing import Any

import pytest
from pydantic import BaseModel

from mz_workflows import (
    App,
    Idempotent,
    NotIdempotent,
    OutcomeUnknownError,
    PermanentError,
    RetryableError,
    UsageError,
    Workflow,
    action,
    observable,
    view,
)
from mz_workflows.protocol import ActFailure, InvokeResponse, ObserveFailure, wire
from mz_workflows.protocol.keys import deadline_key, row_key
from mz_workflows.protocol.v2 import codec, pb
from mz_workflows.runtime.dispatch import (
    Dispatcher,
    Kind,
    Lost,
    ProtocolViolation,
    Refused,
    Restart,
    serve_invocation,
)
from mz_workflows.runtime.local import Link, link
from mz_workflows.runtime.registry import Registry
from mz_workflows.sdk.timescale import scaled
from mz_workflows.sdk.worker import Capacity, Worker
from tests.protocol.fixtures import OUT
from tests.sdk import blender_app


def _as_sent(m: pb.Invoke) -> codec.SentInvoke:
    """The Invoke `m` as `serve_invocation` takes one."""
    return codec.SentInvoke(
        invocation_id=m.invocation_id,
        code_version=m.code_version,
        workflow=m.workflow,
        case_id=m.case_id,
        reason=m.reason,
        read_at=m.read_at,
        values={e.key: e.value.decode() for e in m.values},
        absent=frozenset(m.absent),
        timers=dict(m.timers),
    )


class Session:
    """The runtime's side of one worker connection. `seen` holds every message the worker sent after its
    Hello, and `told` every message the runtime sent after its Welcome."""

    def __init__(self, dispatcher: Dispatcher, joined: Link) -> None:
        self.dispatcher = dispatcher
        self.link = joined
        self.pool = joined.code_version
        self.seen: list[pb.WorkerMessage] = []
        self.told: list[pb.RuntimeMessage] = []
        joined.runtime_end.incoming = self._incoming
        joined.runtime_end.outgoing = self._outgoing

    def _incoming(self, data: bytes) -> bytes:
        self.seen.append(pb.WorkerMessage.FromString(data))
        return data

    def _outgoing(self, data: bytes) -> bool:
        self.told.append(pb.RuntimeMessage.FromString(data))
        return True

    def bodies(self, messages: list, kind: str) -> list:
        """The `kind` messages among `messages`, `seen` or `told`."""
        return [getattr(m, kind) for m in messages if m.WhichOneof("body") == kind]

    def send(self, kind: Kind, message: Any) -> asyncio.Future:
        lease = self.dispatcher.try_lease(self.pool, kind)
        assert lease is not None, f"no {kind.value} credit"
        return self.dispatcher.send(lease, message)

    async def invoke(self, message: pb.Invoke) -> pb.RoundResult:
        """Sends an Invoke that carries every key its body reads."""
        return await self.send(Kind.INVOKE, message)

    async def serve(self, message: pb.Invoke, world: dict[str, str] | None = None, **limits: Any) -> InvokeResponse:
        """Runs an invocation with `serve_invocation`. A fetched key has its JSON text in `world`, or is
        absent."""
        lease = self.dispatcher.try_lease(self.pool, Kind.INVOKE)
        assert lease is not None, "no invoke credit"
        found = world or {}
        try:
            _, res = await serve_invocation(
                lease, _as_sent(message), lambda keys: {k: found[k] for k in keys if k in found}, **limits
            )
            return res
        finally:
            lease.release()

    async def observe(self, message: pb.Observe) -> pb.ObserveResult:
        return await self.send(Kind.OBSERVE, message)

    async def act(self, message: pb.Act) -> pb.ActResult:
        return await self.send(Kind.ACT, message)


@asynccontextmanager
async def connected(app: App, **dispatcher: Any) -> AsyncGenerator[Session]:
    d = Dispatcher(Registry([app.manifest()]).pool_of, **dispatcher)
    joined = await link(d, app)
    assert joined.connected
    try:
        yield Session(d, joined)
    finally:
        joined.kill()
        await joined.closed()
        joined.worker.close()
        await d.close()


def run[T](app: App, scenario: Callable[[Session], Awaitable[T]], **dispatcher: Any) -> T:
    async def go() -> T:
        async with connected(app, **dispatcher) as s:
            return await scenario(s)

    return asyncio.run(go())


def fixture(name: str) -> dict:
    return json.loads((OUT / name).read_text())


def sent(name: str, message: Any) -> Any:
    return message.FromString(bytes.fromhex(fixture(name)["wire"]["request"]))


def test_a_worker_whose_manifest_is_not_deployed_is_refused() -> None:
    other = App(blender_app.APP.workflows, code_version="other")

    async def scenario() -> None:
        d = Dispatcher(Registry([blender_app.APP.manifest()]).pool_of)
        joined = await link(d, other)
        closed = await joined.worker_closed()
        assert not joined.connected and closed.code == 4404 and "not deployed" in closed.reason
        joined.worker.close()
        await d.close()

    asyncio.run(scenario())


def test_invoke_round_trip() -> None:
    fx = fixture("02-run1-pending-warm.json")
    got = run(blender_app.APP, lambda s: s.invoke(sent("02-run1-pending-warm.json", pb.Invoke)))
    assert codec.invoke_response(got) == InvokeResponse.model_validate(fx["response"])
    assert got.timing.run_us > 0 and got.timing.wait_us == 0


def _world(fx: dict) -> dict[str, str]:
    """The JSON text of every key a fixture's fetches find present."""
    return {k: wire.dumps(v) for f in fx.get("fetches", []) for k, v in f["values"].items()}


@pytest.mark.parametrize("name", sorted(p.name for p in OUT.glob("*run*.json")))
def test_one_invoke_and_one_answer_per_invocation(name: str) -> None:
    """A body that reads keys its Invoke lacks fetches them and runs again on the worker: the runtime sends
    one Invoke and gets one answer, whatever the body reads, and the messages are the fixture's."""
    fx = fixture(name)

    async def scenario(s: Session) -> None:
        res = await s.serve(sent(name, pb.Invoke), _world(fx))
        assert res == InvokeResponse.model_validate(fx["response"])
        assert s.dispatcher.sent[Kind.INVOKE] == 1
        assert len(s.bodies(s.told, "invoke")) == 1 and len(s.bodies(s.seen, "round")) == 1
        fetches, values = s.bodies(s.seen, "fetch"), s.bodies(s.told, "values")
        assert [list(f.keys) for f in fetches] == [f["keys"] for f in fx.get("fetches", [])]
        assert [(list(v.absent), v.read_at, v.more) for v in values] == [
            (f["absent"], fx["request"]["read_at"], False) for f in fx.get("fetches", [])
        ]
        assert not s.bodies(s.told, "cancel")
        (answer,) = s.bodies(s.seen, "round")
        assert (answer.timing.wait_us > 0) == bool(fetches) and answer.timing.run_us >= answer.timing.wait_us

    run(blender_app.APP, scenario)


def _reader(ran: list | None = None) -> tuple[App, Callable[[int], str]]:
    """A workflow whose body reads row `n` only after rows 0 to n-1, each a miss of its own, up to the
    count its input names."""

    class Cell(BaseModel):
        v: int

    cells = view("s.cells", key="id", row=Cell)
    wf = Workflow("w")

    @wf.run
    def go(ctx, inp) -> object:
        if ran is not None:
            ran.append(1)
        return sum(ctx.rows(cells, fields=("v",)).get(str(i)).v for i in range(inp["n"]))

    return App([wf], views=[cells], code_version="v"), lambda i: row_key("s.cells", str(i), "v")


def _reading(n: int) -> pb.Invoke:
    m = _invoke_message("c")
    m.values[0].value = json.dumps({"n": n}).encode()
    return m


def test_a_missed_key_reruns_the_body_on_the_worker() -> None:
    ran: list = []
    app, cell = _reader(ran)

    async def scenario(s: Session) -> None:
        res = await s.serve(_reading(3), {cell(i): str(i + 1) for i in range(3)})
        assert (res.status, res.output) == ("done", 6)
        assert len(ran) == 4  # Three misses, each run again from the top.
        assert [list(f.keys) for f in s.bodies(s.seen, "fetch")] == [[cell(0)], [cell(1)], [cell(2)]]
        assert s.dispatcher.sent[Kind.INVOKE] == 1 and len(s.bodies(s.seen, "round")) == 1

    run(app, scenario)


def test_a_fetch_past_the_limit_restarts_the_invocation() -> None:
    """The runtime cancels an invocation whose read reached its limit, and the worker gives it up: its
    credit comes back, and a new Invoke that carries the learned keys runs to its answer."""
    app, cell = _reader()
    world = {cell(i): "1" for i in range(4)}

    async def scenario(s: Session) -> None:
        with pytest.raises(Restart) as restart:
            await s.serve(_reading(4), world, max_fetches=2)
        assert restart.value.learned == [cell(0), cell(1), cell(2)] and restart.value.fetches == 2
        await restart.value.given_up()
        (cancel,) = s.bodies(s.told, "cancel")
        assert cancel.reason == pb.Cancel.RESTART
        (gone,) = s.bodies(s.seen, "round")  # The cancelled invocation's one terminal message.
        assert gone.error.type == pb.ItemError.DEADLINE and gone.timing.wait_us > 0
        assert s.link.in_flight("invoke") == 0
        again = _reading(4)
        again.invocation_id = "00000000-0000-0000-0000-000000000001"
        again.values.extend(pb.Entry(key=k, value=world[k].encode()) for k in restart.value.learned)
        res = await s.serve(again, world, max_fetches=2)
        assert (res.status, res.output) == ("done", 4)
        assert s.dispatcher.sent[Kind.INVOKE] == 2 and len(s.bodies(s.seen, "round")) == 2

    run(app, scenario)


def test_a_read_held_too_long_restarts_at_the_next_fetch() -> None:
    app, cell = _reader()

    async def scenario(s: Session) -> None:
        with pytest.raises(Restart) as restart:
            await s.serve(_reading(2), {}, max_hold=0.0)
        assert restart.value.learned == [cell(0)] and restart.value.fetches == 0

    run(app, scenario)


def test_a_read_held_too_long_counts_from_when_it_opened() -> None:
    """A read opened before the Invoke was sent counts its hold from when it opened."""
    app, _ = _reader()

    async def scenario(s: Session) -> None:
        with pytest.raises(Restart):
            await s.serve(_reading(2), {}, max_hold=60.0, opened=time.monotonic() - 61)

    run(app, scenario)


def test_values_larger_than_one_message_are_split() -> None:
    class Doc(BaseModel):
        a: str
        b: str
        c: str

    docs = view("s.docs", key="id", row=Doc)
    wf = Workflow("w")

    @wf.run
    def go(ctx, inp) -> object:
        doc = ctx.rows(docs).get("d")
        return [len(doc.a), len(doc.b), len(doc.c)]

    big = {row_key("s.docs", "d", f): json.dumps("x" * 60_000) for f in "abc"}

    async def scenario(s: Session) -> None:
        for conns in s.dispatcher.pools.values():
            for c in conns:
                c.max_message_bytes = 64 * 1024 + 100_000  # Room for one of the values, not two.
        res = await s.serve(_invoke_message("c"), big)
        assert (res.status, res.output) == ("done", [60_000] * 3)
        (fetch,) = s.bodies(s.seen, "fetch")
        assert sorted(fetch.keys) == sorted(big)
        values = s.bodies(s.told, "values")
        assert [(len(v.present), v.more) for v in values] == [(1, True), (1, True), (1, False)]

    run(App([wf], views=[docs], code_version="v"), scenario)


def test_fetching_only_keys_already_sent_breaks_the_protocol() -> None:
    """Such a Fetch fails its own invocation and leaves the connection open."""
    from mz_workflows.runtime.local import stub

    manifest = blender_app.APP.manifest()

    async def scenario() -> None:
        d = Dispatcher(Registry([manifest]).pool_of)
        made = await stub(d, manifest, lambda kind, message: None)
        lease = d.try_lease(manifest.code_version, Kind.INVOKE)
        assert lease is not None
        message = sent("02-run1-pending-warm.json", pb.Invoke)
        task = asyncio.create_task(serve_invocation(lease, _as_sent(message), lambda keys: {}))
        await asyncio.sleep(0.01)
        (request_id,) = [i for c in d.pools[manifest.code_version] for i in c.items]
        made.worker_end.send(
            pb.WorkerMessage(id=request_id, fetch=pb.Fetch(keys=[message.values[0].key])).SerializeToString()
        )
        with pytest.raises(ProtocolViolation, match="no key that was not sent"):
            await task
        assert d.connected(manifest.code_version)
        lease.release()
        made.kill()
        await made.ended()
        await d.close()

    asyncio.run(scenario())


def test_each_refused_item_is_answered_alone() -> None:
    """A refusal answers its own item, beside the items that ran."""
    other = fixture("02-run1-pending-warm.json")

    async def scenario(s: Session) -> list:
        unknown, malformed, stale = (sent("02-run1-pending-warm.json", pb.Invoke) for _ in range(3))
        unknown.workflow = "nope"
        malformed.values[0].value = b"{not json"
        stale.code_version = "other"
        good = sent("02-run1-pending-warm.json", pb.Invoke)
        return await asyncio.gather(*(s.invoke(m) for m in (unknown, malformed, stale, good)), return_exceptions=True)

    *refused, good = run(blender_app.APP, scenario, headroom=4)  # Four invocations in flight at once.
    assert [r.type for r in refused if isinstance(r, Refused)] == ["not_found", "bad_request", "code_version"]
    assert codec.invoke_response(good) == InvokeResponse.model_validate(other["response"])


def test_observe() -> None:
    fx = fixture("09-observable-track-ok.json")

    async def scenario(s: Session) -> None:
        got = await s.observe(sent("09-observable-track-ok.json", pb.Observe))
        assert codec.observe_response(got).model_dump(mode="json") == fx["response"]
        old = sent("09-observable-track-ok.json", pb.Observe)
        old.version = "1"
        with pytest.raises(Refused) as refused:
            await s.observe(old)
        assert refused.value.type == "not_found"

    run(blender_app.APP, scenario)


def test_act() -> None:
    blender_app.SENT.clear()
    fx = fixture("07-act-email-ok.json")
    got = run(blender_app.APP, lambda s: s.act(sent("07-act-email-ok.json", pb.Act)))
    assert codec.act_response(got).model_dump(mode="json") == fx["response"]
    assert [("email.send", fx["request"]["args"], fx["request"]["idempotency_key"])] == blender_app.SENT


WRITES: list[str] = []


def _failing_app(exc: Exception, retryable: tuple[type[BaseException], ...] = ()) -> App:
    @action("a.idem", key=("id",), idempotency=Idempotent(ttl=timedelta(hours=1)), retryable=retryable)
    def idem(args: dict, idempotency_key: str) -> None:
        WRITES.append(idempotency_key)  # The write happens, then the body raises.
        raise exc

    @action("a.once", key=("id",), idempotency=NotIdempotent(), retryable=retryable)
    def once(args: dict, idempotency_key: str) -> None:
        WRITES.append(idempotency_key)
        raise exc

    @observable("t.flaky")
    def flaky(x: str) -> str:
        raise exc

    wf = Workflow("w")
    wf.run(lambda ctx, inp: None)
    return App([wf], actions=[idem, once], observables=[flaky], code_version="v")


def _act_message(name: str, args: Any) -> pb.Act:
    eid = "0" * 32
    return pb.Act(
        workflow="w",
        action=name,
        effect_id=eid,
        idempotency_key=eid,
        args=codec.dumps(args),
        attempt=1,
        code_version="v",
    )


def _observe_message(name: str, args: list, n: int = 0, deadline_ms: int = 0) -> pb.Observe:
    return pb.Observe(
        workflow="w",
        observable=name,
        version="1",
        args=codec.dumps(args),
        fingerprint=f"{n:032x}",
        attempt=1,
        code_version="v",
        deadline_ms=deadline_ms,
    )


def _act(app: App, name: str) -> str:
    res = codec.act_response(run(app, lambda s: s.act(_act_message(name, {"id": "1"}))))
    assert isinstance(res, ActFailure)
    return res.error_class


def _observe(app: App) -> str:
    res = codec.observe_response(run(app, lambda s: s.observe(_observe_message("t.flaky", ["x"]))))
    assert isinstance(res, ObserveFailure)
    return res.error_class


@pytest.mark.parametrize(
    "exc, idempotent, not_idempotent, observable_class",
    [
        (RetryableError("x"), "retryable", "retryable", "retryable"),
        (PermanentError("x"), "permanent", "permanent", "permanent"),
        (OutcomeUnknownError("x"), "unknown", "unknown", "retryable"),
        (ConnectionResetError("x"), "unknown", "unknown", "retryable"),
        (TimeoutError("x"), "unknown", "unknown", "retryable"),
    ],
)
def test_failure_classes(exc: Exception, idempotent: str, not_idempotent: str, observable_class: str) -> None:
    """An exception the action does not classify may hide a write, so it is `unknown` for both classes."""
    e = _failing_app(exc)
    assert _act(e, "a.idem") == idempotent
    assert _act(e, "a.once") == not_idempotent
    assert _observe(e) == observable_class


def test_a_listed_retryable_type_is_retryable() -> None:
    e = _failing_app(ConnectionRefusedError("x"), retryable=(ConnectionRefusedError,))
    assert _act(e, "a.idem") == "retryable"
    assert _act(e, "a.once") == "retryable"
    # An unlisted sibling stays unknown.
    assert _act(_failing_app(TimeoutError("x"), retryable=(ConnectionRefusedError,)), "a.idem") == "unknown"


@pytest.mark.parametrize(
    "permanent, retryable",
    [((ValueError,), (ValueError,)), ((ConnectionError,), (ConnectionRefusedError,)), ((KeyError,), (LookupError,))],
)
def test_permanent_and_retryable_must_not_overlap(
    permanent: tuple[type[BaseException], ...], retryable: tuple[type[BaseException], ...]
) -> None:
    with pytest.raises(UsageError, match="overlap"):

        @action("a.both", key=("id",), permanent=permanent, retryable=retryable)
        def both(args: dict, idempotency_key: str) -> None: ...


class Amount(BaseModel):
    id: str
    n: int


def _classifying_app(calls: list, big: int = 0) -> App:
    @action("a.once", key=("id",), idempotency=NotIdempotent())
    def once(args: Amount, idempotency_key: str) -> object:
        calls.append(args)
        return "x" * big if big else object()  # object() has no JSON form.

    @observable("t.add")
    def add(a: int, b: int) -> int:
        calls.append((a, b))
        return a + b

    @observable("t.big")
    def large(n: int) -> str:
        return "x" * n

    wf = Workflow("w")
    wf.run(lambda ctx, inp: None)
    return App([wf], actions=[once], observables=[add, large], code_version="v")


def test_undecodable_action_args_are_permanent_and_never_run() -> None:
    calls: list = []
    message = _act_message("a.once", {"id": "1", "n": "not a number"})
    res = codec.act_response(run(_classifying_app(calls), lambda s: s.act(message)))
    assert isinstance(res, ActFailure) and res.error_class == "permanent" and calls == []


def test_an_action_that_ran_is_ok_even_if_its_result_has_no_json_form() -> None:
    calls: list = []
    message = _act_message("a.once", {"id": "1", "n": 2})
    res = codec.act_response(run(_classifying_app(calls), lambda s: s.act(message)))
    assert res.status == "ok" and res.result is None and len(calls) == 1


@pytest.mark.parametrize("args", [[1], [1, 2, 3], [1, "x"]])
def test_bad_observable_arguments_are_permanent_and_never_run(args: list) -> None:
    calls: list = []
    res = codec.observe_response(run(_classifying_app(calls), lambda s: s.observe(_observe_message("t.add", args))))
    assert isinstance(res, ObserveFailure) and res.error_class == "permanent" and calls == []


def test_an_unknown_action_is_refused_before_any_body_runs() -> None:
    async def scenario(s: Session) -> str:
        with pytest.raises(Refused) as refused:
            await s.act(_act_message("a.nope", {"id": "1"}))
        return refused.value.type

    assert run(_classifying_app([]), scenario) == "not_found"


@pytest.mark.parametrize(
    "failure, expected",
    [(RetryableError, "retryable"), (PermanentError, "permanent"), (OutcomeUnknownError, "unknown")],
)
def test_oversized_action_errors_keep_their_class(failure: type[Exception], expected: str) -> None:
    async def scenario(s: Session) -> None:
        acted = await s.act(_act_message("a.once", {"id": "1"}))
        assert acted.HasField("failure")
        assert s.seen[-1].ByteSize() <= 1024
        response = codec.act_response(acted)
        assert response.status == "error" and response.error_class == expected

    run(_failing_app(failure("界" * 10000)), scenario, max_message_bytes=1024)


def test_no_truthful_action_answer_fits() -> None:
    async def scenario(s: Session) -> None:
        with pytest.raises(Lost):
            await s.act(_act_message("a.once", {"id": "1"}))
        assert (await s.link.worker_closed()).code == 1009

    run(_failing_app(OutcomeUnknownError("x")), scenario, max_message_bytes=1)


def test_an_answer_too_large_for_the_runtime() -> None:
    """An action that ran is confirmed with a null result and a warning, never failed: failing it would
    send it again. An observation's answer is refused as too large."""
    calls: list = []

    async def scenario(s: Session) -> None:
        acted = await s.act(_act_message("a.once", {"id": "1", "n": 2}))
        assert acted.WhichOneof("outcome") == "result" and acted.result == b"null" and "dropped" in acted.warning
        with pytest.raises(Refused) as refused:
            await s.observe(_observe_message("t.big", [200_000]))
        assert refused.value.type == "too_large"

    run(_classifying_app(calls, big=200_000), scenario, max_message_bytes=100_000)
    assert len(calls) == 1


def test_sync_bodies_do_not_block_the_connection() -> None:
    """A sync observable sleeping in one item must not delay another item."""
    started, release = threading.Event(), threading.Event()

    @observable("t.block")
    def block(x: str) -> str:
        started.set()
        release.wait(5)
        return x

    @observable("t.quick")
    async def quick(x: str) -> str:
        return x

    wf = Workflow("w")
    wf.run(lambda ctx, inp: None)

    async def scenario(s: Session) -> None:
        slow = s.send(Kind.OBSERVE, _observe_message("t.block", ["x"]))
        await asyncio.to_thread(started.wait, 5)
        fast = await asyncio.wait_for(s.observe(_observe_message("t.quick", ["x"], 1)), timeout=2)
        assert fast.result == b'"x"' and not slow.done()
        release.set()
        assert (await slow).result == b'"x"'

    run(App([wf], observables=[block, quick], code_version="v"), scenario)


class Debit(BaseModel):
    id: str
    amount: Decimal


def test_numerics_round_trip_exactly_through_the_worker() -> None:
    """A numeric read from Materialize reaches user code as a Decimal. The output goes back as an exact
    JSON number, and effect args built from it keep every digit."""

    class Ledger(BaseModel):
        balance: Decimal

    ledger = view("s.ledger", key="id", row=Ledger)

    @action("ledger.debit", key=("id",))
    def debit(args: Debit, idempotency_key: str) -> None: ...

    seen: list = []
    wf = Workflow("w")

    @wf.run
    def go(ctx, inp) -> object:
        row = ctx.rows(ledger, fields=("balance",)).get("acct")
        seen.append(row.balance)
        ctx.commit(debit, {"id": "acct", "amount": row.balance - Decimal("0.10")})
        return {"balance": row.balance}

    balance = row_key("s.ledger", "acct", "balance")

    # 12345678901234567.01 has more digits than a double carries.
    message = pb.Invoke(
        invocation_id="00000000-0000-0000-0000-000000000000",
        code_version="v",
        workflow="w",
        case_id="c",
        reason="t",
        read_at=1793905200000,
        values=[pb.Entry(key="input:w/c", value=b"{}"), pb.Entry(key=balance, value=b"12345678901234567.01")],
    )

    async def scenario(s: Session) -> pb.RoundResult:
        # The first attempt fetches the debit's outcome: it was never sent.
        await s.serve(message)
        (answer,) = s.bodies(s.seen, "round")
        return answer

    got = run(App([wf], actions=[debit], views=[ledger], code_version="v"), scenario)
    assert seen == [Decimal("12345678901234567.01")] * 2
    raw = got.SerializeToString()
    assert b'"balance":12345678901234567.01' in raw  # the output, as an exact number
    assert b'"amount":"12345678901234566.91"' in raw  # the effect's args, every digit kept
    res = codec.invoke_response(got)
    assert res.status == "done" and res.output == {"balance": Decimal("12345678901234567.01")}


def _sleepy_app(seconds: float) -> App:
    @observable("t.sleep")
    def sleep(x: str) -> str:
        time.sleep(seconds)
        return x

    @observable("t.nap")
    async def nap(x: str) -> str:
        await asyncio.sleep(seconds)
        return x

    wf = Workflow("w")

    @wf.run
    def slow(ctx, inp) -> object:
        time.sleep(seconds)
        return None

    return App([wf], observables=[sleep, nap], code_version="v")


def test_observations_run_concurrently() -> None:
    """Ten sync observables sleeping 0.2 s answer in about 0.2 s, not 2 s."""

    async def scenario(s: Session) -> list[bytes]:
        started = time.monotonic()
        results = await asyncio.gather(*(s.observe(_observe_message("t.sleep", [str(i)], i)) for i in range(10)))
        assert time.monotonic() - started < 1.0
        return [r.result for r in results]

    assert run(_sleepy_app(0.2), scenario) == [wire.dumps(str(i)).encode() for i in range(10)]


def test_an_observation_past_its_deadline_is_lost() -> None:
    async def scenario(s: Session) -> None:
        started = time.monotonic()
        with pytest.raises(Lost, match="deadline"):
            await s.observe(_observe_message("t.nap", ["x"], deadline_ms=100))
        assert time.monotonic() - started < 2

    run(_sleepy_app(5), scenario)


def _invoke_message(case: str, deadline_ms: int = 0) -> pb.Invoke:
    return pb.Invoke(
        invocation_id="00000000-0000-0000-0000-000000000000",
        code_version="v",
        workflow="w",
        case_id=case,
        reason="t",
        read_at=1793905200000,
        values=[pb.Entry(key=f"input:w/{case}", value=b"null")],
        deadline_ms=deadline_ms,
    )


def test_an_invocation_not_started_by_its_deadline_is_lost_and_never_runs() -> None:
    """Invocations run one after another on the body thread. One still queued at its deadline is answered
    without running."""

    async def scenario(s: Session) -> None:
        first = s.send(Kind.INVOKE, _invoke_message("a"))
        with pytest.raises(Lost, match="not started before its deadline"):
            await s.invoke(_invoke_message("b", deadline_ms=50))
        assert codec.invoke_response(await first).status == "done"

    run(_sleepy_app(0.3), scenario)


def test_invocations_keep_the_time_scale() -> None:
    """Every body runs under the time scale the worker was started with: at 1/3600 a one-hour sleep fires
    one second after the snapshot."""
    wf = Workflow("w")

    @wf.run
    async def go(ctx, inp) -> object:
        await ctx.sleep(timedelta(hours=1), name="nap")

    def message(case: str) -> pb.Invoke:
        m = _invoke_message(case)
        m.absent.extend([f"after:w/{case}/nap", deadline_key(f"after:w/{case}/nap")])
        return m

    async def scenario(s: Session) -> list[int | None]:
        rounds = await asyncio.gather(s.invoke(message("a")), s.invoke(message("b")))
        responses = [codec.invoke_response(r) for r in rounds]
        return [next(rd.fire_at for rd in res.reads if rd.key.startswith("after:")) for res in responses]

    async def go_scaled() -> list[int | None]:
        with scaled(1 / 3600):
            async with connected(App([wf], code_version="v")) as s:
                return await scenario(s)

    assert asyncio.run(go_scaled()) == [1793905200000 + 1000] * 2


def test_a_drained_worker_finishes_what_is_in_flight_and_closes() -> None:
    async def scenario() -> None:
        app = _sleepy_app(0.2)
        d = Dispatcher(Registry([app.manifest()]).pool_of)
        joined = await link(d, app)
        slow = d.send(d.try_lease("v", Kind.OBSERVE), _observe_message("t.nap", ["x"]))  # ty: ignore[invalid-argument-type]
        await asyncio.sleep(0.05)
        joined.worker.drain()
        await asyncio.sleep(0.05)
        assert d.try_lease("v", Kind.OBSERVE) is None  # No new work goes to a draining worker.
        assert (await slow).result == b'"x"'
        closed = await joined.worker_closed()
        assert closed.code == 1000
        joined.worker.close()
        await d.close()

    asyncio.run(scenario())


def test_a_hung_body_drains_the_worker() -> None:
    """A body still running `grace` past its deadline cannot be stopped: the worker drains, closes and
    calls `on_hung`."""
    release = threading.Event()

    @action("a.hang", key=("id",), idempotency=NotIdempotent())
    def hang(args: dict, idempotency_key: str) -> None:
        release.wait(10)

    wf = Workflow("w")
    wf.run(lambda ctx, inp: None)
    app = App([wf], actions=[hang], code_version="v")
    hung = asyncio.Event()

    async def scenario() -> None:
        from mz_workflows.protocol.session import memory_pair

        d = Dispatcher(Registry([app.manifest()]).pool_of)
        worker = Worker(app, capacity=Capacity(), grace=0.05, on_hung=hung.set)
        worker_end, runtime_end = memory_pair()
        tasks = [asyncio.create_task(d.serve(runtime_end)), asyncio.create_task(worker.serve(worker_end))]
        while not d.connected("v"):
            await asyncio.sleep(0.01)
        message = _act_message("a.hang", {"id": "1"})
        message.deadline_ms = 50
        answer = d.send(d.try_lease("v", Kind.ACT), message)  # ty: ignore[invalid-argument-type]
        await asyncio.wait_for(hung.wait(), 5)
        closed = await asyncio.wait_for(tasks[1], 5)
        assert closed is not None and closed.code == 1001
        with pytest.raises(Lost):
            await answer
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        worker.close()
        await d.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("finish", [True, False])
def test_timed_out_sync_observation_stays_on_the_watchdog(finish: bool) -> None:
    release = threading.Event()
    started = threading.Event()

    @observable("t.block")
    def block(x: str) -> str:
        started.set()
        release.wait(5)
        return x

    wf = Workflow("w")
    wf.run(lambda ctx, inp: None)
    app = App([wf], observables=[block], code_version="v")

    async def scenario() -> None:
        async with connected(app) as s:
            worker = s.link.worker
            hung = asyncio.Event()
            worker.on_hung = hung.set
            worker.grace = 0.25
            try:
                with pytest.raises(Lost, match="deadline"):
                    await s.observe(_observe_message("t.block", ["x"], deadline_ms=100))
                assert started.is_set() and worker._threads
                if finish:
                    release.set()
                    async with asyncio.timeout(2):
                        while worker._threads:
                            await asyncio.sleep(0.01)
                    assert not hung.is_set()
                else:
                    s.link.kill()
                    await s.link.closed()
                    await asyncio.wait_for(hung.wait(), 2)
                assert len(s.bodies(s.seen, "observed")) == 1
            finally:
                release.set()

    asyncio.run(scenario())
