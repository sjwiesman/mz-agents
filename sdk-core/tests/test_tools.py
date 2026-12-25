"""Drive tools, their remembered requests and compensation through native Rust and Wasm.

`Mirror` gives each operation to the Python core as well. Both builds have to send the same facts and return
the same answers. Each test also states the outcome that it is about.
"""

from collections.abc import Callable, Generator
from contextlib import contextmanager
from importlib import import_module
from typing import Any

import pytest
from google.protobuf.json_format import ParseDict
from test_decisions import reject, start
from test_effects import Exchange, frame

from mz_workflows_contracts import (
    application_pb2 as app_pb,
    encode_application,
    rules_pb2 as rules,
    schema_pb2 as schema,
)
from mz_workflows_contracts.application import Names
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_core.events import (
    Answered,
    Blocked,
    Enter,
    Event,
    Finished,
    Left,
    Refused,
    Returned,
    Row,
    Unknown,
)
from mz_workflows_core.invocation import Invocation
from mz_workflows_core.tools import Declined, Effect
from tests.conformance.replay import fixture
from tests.contracts.vectors import application as shop

PEN = '{"order":"o1","sku":"pen","units":2}'
MORE = '{"order":"o1","sku":"pen","units":3}'
INK = '{"order":"o1","sku":"ink","units":1}'
CHARGE = '{"cents":500,"order":"o1"}'
OTHER = '{"cents":500,"order":"o2"}'
RECEIPT = '"r1"'
DONE = '"done"'

BUY = app_pb.Function(name="buy", commit=["purchase"])
PAY = app_pb.Function(name="pay", maintain=["charge"], commit=["charge", "purchase"])
THINK = app_pb.Function(name="think")


def application() -> app_pb.Application:
    """The application of the conformance suite, and a compute that acts for the agent."""
    spec = shop()
    spec.MergeFrom(ParseDict(fixture("application"), app_pb.Application()))
    text = schema.Type(text=schema.Text())
    args = schema.Schema(root=schema.Type(tuple=schema.Tuple(items=[text])))
    restock = app_pb.Function(name="restock", compute=app_pb.Compute(args=args), commit=["purchase"])
    restock.result.root.CopyFrom(text)
    spec.functions.append(restock)
    spec.functions.sort(key=lambda fn: fn.name)
    next(fn for fn in spec.functions if fn.name == "support").calls.append("restock")
    return spec


NAMES = Names.of(application())


@pytest.fixture
def worker(host, engines) -> Generator[Exchange]:
    exchange = Exchange(host, engines, encode_application(application()))
    try:
        yield exchange
    finally:
        exchange.close()


class Mirror:
    """One assignment in the Rust session and in the Python core.

    A method returns the event of the Python core once the output of Rust agrees with it. A request that both
    refuse raises the error of the Python core, and `code` is then the code from Rust. Handles are Rust's.
    """

    def __init__(self, worker: Exchange, fn: str = "support", *, epoch: int = 10):
        self.host, self.worker, self.epoch = worker.host, worker, epoch
        self.core = Invocation(NAMES, fn, "{}", read_at=epoch)
        # The token and the core's number of each running call.
        self.stack = [(start(worker, fn, epoch=epoch, args="{}"), self.core.root.call)]
        self.handles: dict[int, int] = {}
        self.facts: list[pb.Fact] = []
        self.code = ""

    @property
    def token(self) -> int:
        return self.stack[-1][0]

    # Operations

    def enter(self, tool: app_pb.Function, effects: dict[str, Effect] | None = None):
        effects = effects or {}
        known = {key: self._remembered(effect) for key, effect in effects.items()}
        operation = self._operation("enter_tool", function=tool.SerializeToString(), effects=known)
        self._try(lambda call: self.core.enter_tool(call, tool, effects), operation)
        self._resume(self.host.Resume(token=self.token), operation)

    def leave(self) -> Event | None:
        return self._ask(self.core.leave_tool, "leave_tool")

    def declare(self, action: str, target: str, *, maintain: bool = False, delay: int | None = None) -> int:
        """Run the policy only for a request that is new, as the Python binding does."""
        kind = "maintain" if maintain else "commit"
        operation = self._operation("declare", action=action, target=target, maintain=maintain, promote_after_ms=delay)
        known = self._try(lambda call: self.core.claim(call, action, kind, target, delay), operation)
        if known is not None:
            return self._handle(known, operation)
        quoted = None
        if NAMES.actions[action].provider.HasField("rules"):
            quoted = rules.Rules()
            policy = self.worker.step("policy", **operation)
            assert (policy.name, policy.payload) == (action, target)
            operation = {"policy_result": {"token": policy.token, "rules": b""}}
        call = self.stack[-1][1]
        number = self.core.declare(call, action, kind, target, promote_after_ms=delay, rules=quoted)
        return self._handle(number, operation)

    def compensate(self, handle: int) -> int:
        operation = self._operation("compensate", handle=handle)
        known = self.handles.get(handle, 0)
        return self._handle(self._try(lambda call: self.core.compensate(call, known), operation), operation)

    def observe(self, name: str, args: str) -> int:
        operation = self._operation("observe", name=name, args=args)
        return self._handle(self._try(lambda call: self.core.observe(call, name, args), operation), operation)

    def inspect(self, handle: int) -> pb.Answer | None:
        """What the handle has led to. An answer without an outcome says that nobody has waited for it."""
        answer = self.core.answer(self.stack[-1][1], self.handles[handle])
        resume = self.worker.step("resume", **self._operation("inspect", handle=handle))
        assert resume.token == self.token
        assert resume.answer == (self.host.Answer() if answer is None else self._answer(answer))
        return answer

    def wait(self, *handles: int) -> Event | None:
        known = [self.handles[handle] for handle in handles]
        return self._ask(lambda call: self.core.wait(call, known, []), "wait", handles=handles)

    def read(self, source: str, key: str) -> Event | None:
        return self._ask(lambda call: self.core.read(call, source, key), "read", source=source, key=key)

    def call(self, fn: str, args: str) -> Event | None:
        return self._ask(lambda call: self.core.call(call, fn, args), "call", fn=fn, args=args)

    def complete(self, result: str) -> Event | None:
        return self._ask(lambda call: self.core.complete(call, result), "complete", ends=True, result=result)

    def unwound(self) -> Event | None:
        return self._ask(self.core.suspend, "unwound", ends=True)

    def reply(self, **message: Any) -> Event | None:
        event = self.core.receive(pb.Frame(**message))
        return self._settle(event, {"frame": frame(self.epoch, **message)})

    def answer(self, *answers: pb.Answer) -> Event | None:
        return self.reply(values=pb.Values(answers=answers))

    @contextmanager
    def refuses(self, code: str | None = None) -> Generator[None]:
        """Name the code only where host.proto settles which one it is."""
        with pytest.raises(ProtocolError):
            yield
        assert code in (None, self.code)

    # Comparison

    def _operation(self, name: str, /, **fields: Any) -> dict[str, Any]:
        return {name: {"token": self.token, **fields}}

    def _try(self, command: Callable[[int], Any], operation: dict[str, Any]) -> Any:
        """Run the command in the Python core. If that refuses, Rust has to refuse and send nothing."""
        token, call = self.stack[-1]
        try:
            return command(call)
        except (Declined, ProtocolError) as error:
            refusal = self.worker.step("rejected", **operation)
            assert refusal.token == token
            self.code = self.host.Rejected.Code.Name(refusal.code)
            if isinstance(error, Declined):
                # The model reads this text, so it is part of the behavior.
                assert (self.code, refusal.message) == ("CODE_DECLINED", str(error))
            else:
                assert self.code not in ("CODE_UNSPECIFIED", "CODE_DECLINED") and refusal.message
            raise

    def _ask(self, command: Callable[[int], Any], name: str, *, ends: bool = False, **fields: Any) -> Event | None:
        operation = self._operation(name, **fields)
        event = self._try(command, operation)
        if ends:
            self.stack.pop()
        return self._settle(event, operation)

    def _sent(self) -> list[pb.Frame]:
        batches = list(iter(self.core.take, None))
        self.facts = [fact for batch in batches for fact in batch.facts]
        return [frame(self.epoch, batch=batch) for batch in batches]

    def _settle(self, event: Event | None, operation: dict[str, Any]) -> Event | None:
        match event:
            case None:
                self.worker.step("await_reply", *self._sent(), **operation)
            case Blocked():
                assert self.worker.step("unwind", *self._sent(), **operation).token == self.token
            case Finished(count):
                finish = frame(self.epoch, finish=pb.Finish(count=count))
                self.worker.step("idle", *self._sent(), finish, **operation)
            case Enter(call, fn, args):
                run = self.worker.step("run", *self._sent(), **operation)
                assert (run.fn, run.args) == (fn, args)
                self.stack.append((run.token, call))
            case _:
                self._resume(self._expected(event), operation)
        return event

    def _resume(self, expected: Any, operation: dict[str, Any]):
        assert self.worker.step("resume", *self._sent(), **operation) == expected

    def _handle(self, known: int, operation: dict[str, Any]) -> int:
        """Rust and Python number handles differently, but a repeated request has one handle in both."""
        resume = self.worker.step("resume", *self._sent(), **operation)
        assert resume.HasField("handle")
        assert resume == self.host.Resume(token=self.token, handle=resume.handle)
        assert self.handles.setdefault(resume.handle, known) == known
        assert len(set(self.handles.values())) == len(self.handles)
        return resume.handle

    def _expected(self, event: Event) -> Any:
        match event:
            case Row(payload):
                fields = {"value": payload}
            case Returned(value):
                fields = {"value": value}
            case Answered(results):
                fields = {"results": results}
            case Refused(reason, observation):
                fields = {"refusal": reason, "observation_failed": observation}
            case Unknown(reason):
                fields = {"unknown": reason}
            case Left(effects, unknown, refusal):
                known = {key: self._remembered(effect) for key, effect in effects.items()}
                fields = {"left": self.host.Left(effects=known, unknown=unknown, refusal=refusal)}
            case _:
                raise AssertionError(f"{event} is not an answer")
        return self.host.Resume(token=self.token, **fields)

    def _answer(self, answer: pb.Answer) -> Any:
        kind = answer.WhichOneof("terminal")
        terminal = {} if kind is None else {kind: getattr(answer, kind)}
        return self.host.Answer(acquired=answer.acquired, **terminal)

    def _remembered(self, effect: Effect) -> Any:
        return self.host.Remembered(
            kind=effect.kind,
            target=effect.target,
            promote_after_ms=effect.promote_after_ms,
            answer=self._answer(effect.answer),
        )


def commit(target: str, **outcome: Any) -> Effect:
    return Effect("commit", target, **outcome)


def declared(action: str, payload: str, **fields: Any) -> pb.Fact:
    return pb.Fact(declare=pb.Declaration(action=action, payload=payload, kind="commit", **fields))


def fetched(fn: str, *effects: int) -> pb.Fact:
    return pb.Fact(fetch=pb.Fetch(fn=fn, effects=effects))


# Requests of a run


@pytest.mark.parametrize(
    ("answer", "reported"),
    [
        (pb.Answer(result=RECEIPT), {}),
        (pb.Answer(refusal="sold out"), {"refusal": "sold out"}),
        (pb.Answer(unknown="timed out"), {"unknown": "timed out"}),
    ],
    ids=["result", "refusal", "unknown"],
)
def test_leaving_waits_for_what_the_tool_did_not(worker, answer, reported):
    """An equal request adds no fact. An observation that nobody waits for is never asked."""
    run = Mirror(worker)
    tool = app_pb.Function(name="buy", commit=["purchase"], observes=["model"])
    run.enter(tool)
    handle = run.declare("purchase", PEN)
    assert run.declare("purchase", PEN) == handle
    run.observe("model", '["hi"]')
    assert run.leave() is None
    assert run.facts == [declared("purchase", PEN), fetched("support", 1)]
    outcome = {answer.WhichOneof("terminal"): getattr(answer, answer.WhichOneof("terminal"))}
    assert run.answer(answer) == Left({"purchase/o1/pen": commit(PEN, **outcome)}, **reported)
    assert run.complete(DONE) == Finished(3)


def test_a_tool_that_asks_for_nothing(worker):
    run = Mirror(worker)
    run.enter(THINK)
    assert run.leave() == Left({})
    run.enter(BUY)
    assert run.leave() == Left({})


def test_suspend_replay_and_recall(worker):
    """A replay makes the same request again. A later tool of the run gets its answer without a fact."""
    first = Mirror(worker)
    first.enter(BUY)
    first.declare("purchase", PEN)
    assert first.leave() is None
    assert first.answer(pb.Answer()) == Blocked()
    stale = first.token
    reject(worker, "CODE_STOPPED", leave_tool={"token": stale})
    assert first.unwound() == Finished(3)
    assert first.facts == [pb.Fact(end=pb.End(suspended=True))]

    again = Mirror(worker, epoch=11)
    reject(worker, "CODE_INACTIVE_TOKEN", leave_tool={"token": stale})
    again.enter(BUY)
    again.declare("purchase", PEN)
    assert again.leave() is None
    left = again.answer(pb.Answer(result=RECEIPT))
    assert left == Left({"purchase/o1/pen": commit(PEN, result=RECEIPT)})

    assert isinstance(left, Left)
    again.enter(BUY, left.effects)
    handle = again.declare("purchase", PEN)
    assert again.declare("purchase", PEN) == handle
    assert again.inspect(handle) == pb.Answer(result=RECEIPT)
    assert again.wait(handle) == Answered((RECEIPT,))
    ink = again.declare("purchase", INK)
    assert again.wait(ink, handle, ink) is None
    assert again.facts == [declared("purchase", INK), fetched("support", 3)]
    assert again.answer(pb.Answer(result='"r2"')) == Answered(('"r2"', RECEIPT, '"r2"'))
    assert again.leave() == Left(
        {"purchase/o1/pen": commit(PEN, result=RECEIPT), "purchase/o1/ink": commit(INK, result='"r2"')}
    )
    assert again.complete(DONE) == Finished(5)


def test_an_earlier_refusal_is_reported_until_the_tool_sees_it(worker):
    run = Mirror(worker)
    effects = {"purchase/o1/pen": commit(PEN, refusal="sold out")}
    run.enter(BUY, effects)
    assert run.leave() == Left(effects)
    run.enter(BUY, effects)
    run.declare("purchase", PEN)
    assert run.leave() == Left(effects, refusal="sold out")
    run.enter(BUY, effects)
    assert run.wait(run.declare("purchase", PEN)) == Refused("sold out", False)
    assert run.leave() == Left(effects)


@pytest.mark.parametrize(
    ("first", "changed", "key"),
    [
        (("purchase", PEN, {}), (MORE, {}), "purchase/o1/pen"),
        (("charge", CHARGE, {}), (CHARGE, {"maintain": True}), "charge/o1"),
        (("charge", CHARGE, {"maintain": True}), (CHARGE, {"maintain": True, "delay": 5}), "charge/o1"),
    ],
    ids=["target", "kind", "promotion"],
)
@pytest.mark.parametrize("later", [False, True], ids=["same tool", "later tool"])
def test_other_terms_are_declined(worker, first, changed, key, later):
    """The core declines before it asks for a policy. The first request still stands."""
    (action, target, options), (other, terms) = first, changed
    run = Mirror(worker)
    run.enter(PAY)
    handle = run.declare(action, target, **options)
    if later:
        assert run.leave() is None
        left = run.answer(pb.Answer(result=RECEIPT))
        assert isinstance(left, Left)
        run.enter(PAY, left.effects)
        handle = run.declare(action, target, **options)
    with pytest.raises(Declined) as caught:
        run.declare(action, other, **terms)
    assert str(caught.value) == (f"This run already asked for {key} with other terms. It cannot change or repeat that.")
    assert run.declare(action, target, **options) == handle


@pytest.mark.parametrize("later", [False, True], ids=["same tool", "later tool"])
def test_an_unknown_outcome_holds_back_the_action(worker, later):
    """No other commit of the action goes ahead. Holds and other actions do."""
    run = Mirror(worker)
    unknown = commit(CHARGE, unknown="timed out")
    run.enter(PAY, {"charge/o1": unknown} if later else {})
    handle = run.declare("charge", CHARGE)
    if not later:
        assert run.wait(handle) is None
        assert run.answer(pb.Answer(unknown="timed out")) == Unknown("timed out")
    with pytest.raises(Declined) as caught:
        run.declare("charge", OTHER)
    assert str(caught.value) == ("Not attempted. Nobody knows yet whether charge/o1 happened. Say that in your answer.")
    assert run.declare("charge", CHARGE) == handle
    assert run.wait(handle) == Unknown("timed out")
    hold, pen = run.declare("charge", OTHER, maintain=True), run.declare("purchase", PEN)
    assert run.wait(hold, pen) is None
    assert run.answer(pb.Answer(result=RECEIPT), pb.Answer(result=RECEIPT)) == Answered((RECEIPT, RECEIPT))
    left = run.leave()
    assert isinstance(left, Left)
    assert left.effects["charge/o1"] == unknown and left.unknown is None


def test_a_refusal_does_not_hide_an_unknown_outcome(worker):
    """Inspecting the unknown outcome does not count as telling the model about it."""
    run = Mirror(worker)
    run.enter(BUY)
    pen, ink = run.declare("purchase", PEN), run.declare("purchase", INK)
    assert run.inspect(ink) is None
    assert run.wait(pen, ink) is None
    answers = pb.Answer(refusal="sold out"), pb.Answer(unknown="timed out")
    assert run.answer(*answers) == Refused("sold out", False)
    assert (run.inspect(pen), run.inspect(ink)) == answers
    assert run.leave() == Left(
        {"purchase/o1/pen": commit(PEN, refusal="sold out"), "purchase/o1/ink": commit(INK, unknown="timed out")},
        unknown="timed out",
    )


# Grants


def test_a_tool_has_only_its_own_grants(worker):
    """A refused operation changes nothing. The grants of the function come back when the tool ends."""
    run = Mirror(worker)
    with run.refuses("CODE_NOT_GRANTED"):
        run.enter(app_pb.Function(name="spy", views=["app.orders"]))
    with run.refuses("CODE_NOT_GRANTED"):
        run.enter(app_pb.Function(name="stock", calls=["restock"]))
    with run.refuses():
        run.leave()
    reject(worker, enter_tool={"token": run.token, "function": b"\xff"})

    run.enter(THINK)
    for ask in (
        lambda: run.read("app.accounts", "ann"),
        lambda: run.read("@admit", "o1"),
        lambda: run.call("quote", '["pen",1]'),
        lambda: run.observe("model", '["hi"]'),
        lambda: run.declare("purchase", PEN),
        lambda: run.declare("charge", CHARGE, maintain=True),
    ):
        with run.refuses("CODE_NOT_GRANTED"):
            ask()
    with run.refuses():
        run.enter(THINK)
    with run.refuses():
        run.complete(DONE)
    assert run.leave() == Left({})

    assert run.read("app.accounts", "ann") is None
    assert run.reply(values=pb.Values(read_id=1, payload='{"limit_cents":9}')) == Row('{"limit_cents":9}')
    run.declare("purchase", PEN)
    assert run.complete(DONE) == Finished(3)


def test_a_compute_does_not_run_inside_the_tool_that_calls_it(worker):
    """The compute has its own grants and makes its own requests. The tool goes on when it returns."""
    run = Mirror(worker)
    run.enter(app_pb.Function(name="stock", calls=["restock"], commit=["purchase"]))
    handle = run.declare("purchase", PEN)
    assert run.call("restock", '["pen"]') is None
    child = run.reply(found=pb.Found(reference=pb.Reference(position=1, occurrence="1")))
    assert isinstance(child, Enter) and child.fn == "restock"
    with run.refuses():
        run.leave()
    with run.refuses():
        run.compensate(handle)
    assert run.declare("purchase", PEN) != handle
    assert run.declare("purchase", MORE) != handle
    assert run.complete('"ok"') == Returned('"ok"')
    assert run.declare("purchase", PEN) == handle
    assert run.leave() is None
    assert run.facts[-1] == fetched("support", 1)
    left = run.answer(pb.Answer(result=RECEIPT))
    assert left == Left({"purchase/o1/pen": commit(PEN, result=RECEIPT)})


# Tools of a generated agent step

STEP = '[0,"0","null"]'
RANGE = '[0,2,"0","null"]'


@pytest.fixture
def agent(host, engines) -> Generator[Exchange]:
    """An agent with a tool that runs a loop, one that commits and one that proposes. `support` runs the loop too."""
    expansion = import_module("mz_workflows_host.expansion_pb2")
    text = schema.Schema(root=schema.Type(text=schema.Text()))
    spec = application()
    next(fn for fn in spec.functions if fn.name == "support").calls.append("climb")

    def tool(name: str, **fields: Any) -> Any:
        return expansion.Tool(name=name, description="Do it.", parameters_json_schema="{}", **fields)

    buyer = expansion.Agent(
        name="buyer",
        case=text,
        model="planner",
        output=text,
        output_json_schema="{}",
        tools=[
            tool("walk", grants=expansion.Grants(calls=["climb"])),
            tool("buy", grants=expansion.Grants(commit=["purchase"])),
            tool("suggest", proposes="purchase"),
        ],
    )
    request = expansion.Expansion(
        application=spec,
        models=[expansion.Model(name="planner", version="1")],
        loops=[expansion.Loop(name="climb", state=text, inputs=text)],
        agents=[buyer],
    )
    native, wasm = (engine.expand(request.SerializeToString()) for engine in engines)
    assert native == wasm
    built = host.BuildResult.FromString(native)
    assert not built.error, built.error
    exchange = Exchange(host, engines, built.artifact)
    try:
        yield exchange
    finally:
        exchange.close()


def entry(token: int, name: str, **grants: Any) -> dict[str, Any]:
    return {"token": token, "function": app_pb.Function(name=name, **grants).SerializeToString()}


def test_a_generated_tool_can_run_the_ranges_of_its_loop(agent):
    """The host names only the loop. The artifact adds the range."""
    token = start(agent, "buyer$turn", args="{}")
    agent.step("resume", enter_tool=entry(token, "walk", calls=["climb"]))
    reached = '[true,1,"0"]'
    for position, (fn, args) in enumerate([("climb$range", RANGE), ("climb", STEP)], 1):
        lookup = pb.Fact(lookup=pb.Lookup(caller="buyer$turn", fn=fn, args=args))
        asked = frame(10, batch=pb.Batch(first=position, facts=[lookup]))
        agent.step("await_reply", asked, call={"token": token, "fn": fn, "args": args})
        found = pb.Found(result=reached, reference=pb.Reference(position=position, occurrence="1"))
        assert agent.step("resume", frame=frame(10, found=found)).value == reached
    assert agent.step("resume", leave_tool={"token": token}).HasField("left")


def test_a_generated_tool_has_only_the_grants_of_its_name(agent):
    """The step has the grants of every tool, and the host cannot lend one tool those of another."""
    token = start(agent, "buyer$turn", args="{}")
    wider: list[tuple[str, dict[str, list[str]]]] = [
        ("walk", {"calls": ["climb"], "commit": ["purchase"]}),
        ("walk", {"observes": ["planner"]}),
        ("buy", {"calls": ["climb"], "commit": ["purchase"]}),
        ("suggest", {"commit": ["purchase"]}),
        ("other", {}),
    ]
    for name, grants in wider:
        reject(agent, "CODE_NOT_GRANTED", enter_tool=entry(token, name, **grants))

    purchase = {"declare": {"token": token, "action": "purchase", "target": PEN}}
    climb = {"call": {"token": token, "fn": "climb$range", "args": RANGE}}
    own: list[tuple[str, dict[str, list[str]], list[dict[str, Any]]]] = [
        ("walk", {"calls": ["climb"]}, [purchase]),
        ("buy", {"commit": ["purchase"]}, [climb]),
        ("suggest", {}, [purchase, climb]),
    ]
    for name, grants, denied in own:
        agent.step("resume", enter_tool=entry(token, name, **grants))
        for operation in denied:
            reject(agent, "CODE_NOT_GRANTED", **operation)
        agent.step("resume", leave_tool={"token": token})

    agent.step("resume", enter_tool=entry(token, "buy", commit=["purchase"]))
    assert agent.step("resume", **purchase).HasField("handle")


def test_a_tool_of_an_ordinary_function_has_what_the_host_lists(agent):
    token = start(agent, "support", args="{}")
    climb = {"token": token, "fn": "climb$range", "args": RANGE}
    agent.step("resume", enter_tool=entry(token, "walk", calls=["climb"]))
    reject(agent, "CODE_NOT_GRANTED", call=climb)
    agent.step("resume", leave_tool={"token": token})
    agent.step("resume", enter_tool=entry(token, "walk", calls=["climb", "climb$range"]))
    lookup = pb.Fact(lookup=pb.Lookup(caller="support", fn="climb$range", args=RANGE))
    agent.step("await_reply", frame(10, batch=pb.Batch(first=1, facts=[lookup])), call=climb)


# Compensation


@pytest.mark.parametrize(
    ("answer", "event"),
    [
        (pb.Answer(result="null"), Answered(("null",))),
        (pb.Answer(refusal="too late"), Refused("too late", False)),
        (pb.Answer(unknown="timed out"), Unknown("timed out")),
    ],
    ids=["result", "refusal", "unknown"],
)
def test_reverse_an_acquired_commit(worker, answer, event):
    run = Mirror(worker, "sell")
    charge = run.declare("charge", CHARGE)
    assert run.inspect(charge) is None
    with run.refuses():
        run.compensate(charge)
    assert run.wait(charge, charge) is None
    assert run.facts == [declared("charge", CHARGE, rules=rules.Rules()), fetched("sell", 1)]
    acquired = pb.Answer(result=RECEIPT, acquired=True)
    assert run.answer(acquired) == Answered((RECEIPT, RECEIPT))

    # Nothing is open, so a second reply cannot replace the first.
    duplicate = frame(10, values=pb.Values(answers=[pb.Answer(refusal="late")]))
    assert worker.step("rejected", frame=duplicate).code == worker.host.Rejected.CODE_UNEXPECTED_INPUT
    assert run.inspect(charge) == run.inspect(charge) == acquired
    assert run.wait(charge) == Answered((RECEIPT,))
    assert run.facts == []

    reversal = run.compensate(charge)
    assert reversal != charge and run.inspect(reversal) is None
    # The saga planner emits one reversal. A faulty host cannot cause a second one.
    again = worker.step("rejected", compensate=dict(token=run.token, handle=charge))
    assert again.code == worker.host.Rejected.CODE_NOT_GRANTED
    assert run.wait(reversal) is None
    assert run.facts == [pb.Fact(compensate=1), fetched("sell", 3)]
    assert run.answer(answer) == event
    assert run.inspect(reversal) == answer
    with run.refuses():
        run.compensate(reversal)
    assert run.complete(DONE) == Finished(5)


@pytest.mark.parametrize(
    "answer",
    [pb.Answer(result=RECEIPT), pb.Answer(refusal="declined"), pb.Answer(unknown="timed out")],
    ids=["result", "refusal", "unknown"],
)
def test_only_an_acquired_commit_can_be_reversed(worker, answer):
    run = Mirror(worker, "sell")
    charge = run.declare("charge", CHARGE)
    assert run.wait(charge) is None
    run.answer(answer)
    assert run.inspect(charge) == answer
    with run.refuses():
        run.compensate(charge)
    with run.refuses():
        run.compensate(charge + 1)
    assert run.complete(DONE) == Finished(3)


def test_a_recalled_commit_cannot_be_reversed(worker):
    """Another step obtained it. This call has no declaration to name in the fact."""
    run = Mirror(worker)
    run.enter(PAY, {"charge/o1": commit(CHARGE, result=RECEIPT)})
    charge = run.declare("charge", CHARGE)
    assert run.wait(charge) == Answered((RECEIPT,))
    with run.refuses():
        run.compensate(charge)


# Tokens


@pytest.mark.parametrize(
    ("name", "fields"),
    [
        ("inspect", {"handle": 1}),
        ("compensate", {"handle": 1}),
        ("enter_tool", {"function": THINK.SerializeToString()}),
        ("leave_tool", {}),
    ],
)
def test_only_the_active_callback_has_control(worker, name, fields):
    def refused(token: int, code: str):
        reject(worker, code, **{name: {"token": token, **fields}})

    refused(1, "CODE_UNEXPECTED_INPUT")
    token = start(worker, "sell", args="{}")
    refused(token + 1, "CODE_INACTIVE_TOKEN")
    policy = worker.step("policy", declare={"token": token, "action": "charge", "target": CHARGE})
    refused(token, "CODE_INACTIVE_TOKEN")
    refused(policy.token, "CODE_UNEXPECTED_INPUT")
    handle = worker.step("resume", policy_result={"token": policy.token, "rules": b""}).handle
    refused(policy.token, "CODE_INACTIVE_TOKEN")

    facts = [declared("charge", CHARGE, rules=rules.Rules()), fetched("sell", 1)]
    asked = frame(10, batch=pb.Batch(first=1, facts=facts))
    worker.step("await_reply", asked, wait={"token": token, "handles": [handle]})
    refused(token, "CODE_UNEXPECTED_INPUT")
    worker.step("unwind", frame=frame(10, values=pb.Values(answers=[pb.Answer()])))
    refused(token, "CODE_STOPPED")
    ended = frame(10, batch=pb.Batch(first=3, facts=[pb.Fact(end=pb.End(suspended=True))]))
    worker.step("idle", ended, frame(10, finish=pb.Finish(count=3)), unwound={"token": token})
    refused(token, "CODE_UNEXPECTED_INPUT")

    assert start(worker, "sell", epoch=11, args="{}") > policy.token
    refused(token, "CODE_INACTIVE_TOKEN")
    worker.step("closed", abort={"reason": "REASON_CANCELLED"})
    worker.step("closed", **{name: {"token": token, **fields}})
