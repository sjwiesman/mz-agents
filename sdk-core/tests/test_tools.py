"""Drive tools, their remembered requests and compensation through native Rust and Wasm.

Each test spells out the facts that go on the wire and the answers that come back. `Exchange` holds both builds
to them, and to the same bytes.
"""

from collections.abc import Generator
from typing import Any

import pytest
from google.protobuf.json_format import ParseDict
from test_decisions import ended, last, reject, start
from test_effects import Exchange, frame

from mz_workflows_contracts import (
    application_pb2 as app_pb,
    encode_application,
    rules_pb2 as rules,
    schema_pb2 as schema,
)
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_host import expansion_pb2 as expansion, host_pb2
from tests.conformance import fixture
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


@pytest.fixture
def worker(host, engines) -> Generator[Exchange]:
    exchange = Exchange(host, engines, encode_application(application()))
    try:
        yield exchange
    finally:
        exchange.close()


class Run:
    """The callback that has control. A method takes one step and checks the kind of transfer that follows."""

    def __init__(self, worker: Exchange, fn: str = "support", *, epoch: int = 10):
        self.worker, self.epoch = worker, epoch
        self.token = start(worker, fn, epoch=epoch, args="{}")

    def step(self, expected: str, name: str, /, *frames: pb.Frame, **fields: Any) -> Any:
        return self.worker.step(expected, *frames, **{name: {"token": self.token, **fields}})

    def enter(self, tool: app_pb.Function, effects: dict[str, host_pb2.Remembered] | None = None):
        resume = self.step("resume", "enter_tool", function=tool.SerializeToString(), effects=effects or {})
        assert resume == self.resumed()

    def leave(self) -> host_pb2.Resume:
        """End a tool whose requests all have answers."""
        return self.step("resume", "leave_tool")

    def declare(self, action: str, target: str, *, policy: bool = False, **terms: Any) -> int:
        """The handle of a request. `policy` says whether the core has to ask for its rules first."""
        if not policy:
            return self.handle(self.step("resume", "declare", action=action, target=target, **terms))
        asked = self.step("policy", "declare", action=action, target=target, **terms)
        assert asked == host_pb2.RunPolicy(token=asked.token, name=action, payload=target)
        return self.handle(self.worker.step("resume", policy_result={"token": asked.token, "rules": b""}))

    def compensate(self, handle: int) -> int:
        return self.handle(self.step("resume", "compensate", handle=handle))

    def handle(self, resume: host_pb2.Resume) -> int:
        assert resume.HasField("handle") and resume == self.resumed(handle=resume.handle)
        return resume.handle

    def inspect(self, handle: int) -> host_pb2.Answer:
        """What the handle has led to. The answer is absent, and so reads as empty, before anybody has waited for it."""
        resume = self.step("resume", "inspect", handle=handle)
        known = {"answer": resume.answer} if resume.HasField("answer") else {}
        assert resume == self.resumed(**known)
        return resume.answer

    def wait(self, *handles: int) -> host_pb2.Resume:
        """Wait for answers that the core already has."""
        return self.step("resume", "wait", handles=handles)

    def ask(self, name: str, /, *facts: pb.Fact, first: int = 1, **fields: Any):
        """Take a step that the runtime has to answer, after a batch of exactly these facts."""
        self.step("await_reply", name, frame(self.epoch, batch=pb.Batch(first=first, facts=facts)), **fields)

    def reply(self, *answers: pb.Answer) -> host_pb2.Resume:
        return self.worker.step("resume", frame=frame(self.epoch, values=pb.Values(answers=answers)))

    def complete(self, *facts: pb.Fact, first: int):
        """End the job. The facts come before its end in the last batch."""
        done = last(*facts, ended(result=DONE), first=first, epoch=self.epoch)
        self.step("idle", "complete", *done, result=DONE)

    def refuse(self, code: str | None, name: str, /, **fields: Any):
        """Name the code only where host.proto settles which one it is."""
        reject(self.worker, code, **{name: {"token": self.token, **fields}})

    def decline(self, message: str, action: str, target: str, **terms: Any):
        """The model reads the message, so it is part of the behavior."""
        refusal = self.step("rejected", "declare", action=action, target=target, **terms)
        code = host_pb2.Rejected.CODE_DECLINED
        assert refusal == host_pb2.Rejected(token=self.token, code=code, message=message)

    # Expected answers

    def resumed(self, **fields: Any) -> host_pb2.Resume:
        return host_pb2.Resume(token=self.token, **fields)

    def left(self, effects: dict[str, host_pb2.Remembered], **reported: str) -> host_pb2.Resume:
        return self.resumed(left=host_pb2.Left(effects=effects, **reported))


def remembered(kind: str, target: str, *, promote_after_ms: int | None = None, **outcome: Any) -> host_pb2.Remembered:
    answer = host_pb2.Answer(**outcome)
    return host_pb2.Remembered(kind=kind, target=target, promote_after_ms=promote_after_ms, answer=answer)


def commit(target: str, **outcome: Any) -> host_pb2.Remembered:
    return remembered("commit", target, **outcome)


def declared(action: str, payload: str, *, kind: str = "commit", **fields: Any) -> pb.Fact:
    return pb.Fact(declare=pb.Declaration(action=action, payload=payload, kind=kind, **fields))


def fetched(fn: str, *effects: int) -> pb.Fact:
    return pb.Fact(fetch=pb.Fetch(fn=fn, effects=effects))


# Requests of a run


@pytest.mark.parametrize(
    ("outcome", "reported"),
    [
        ({"result": RECEIPT}, {}),
        ({"refusal": "sold out"}, {"refusal": "sold out"}),
        ({"unknown": "timed out"}, {"unknown": "timed out"}),
    ],
    ids=["result", "refusal", "unknown"],
)
def test_leaving_waits_for_what_the_tool_did_not(worker, outcome, reported):
    """An equal request adds no fact. An observation that nobody waits for is never asked."""
    run = Run(worker)
    run.enter(app_pb.Function(name="buy", commit=["purchase"], observes=["model"]))
    handle = run.declare("purchase", PEN)
    assert run.declare("purchase", PEN) == handle
    assert run.handle(run.step("resume", "observe", name="model", args='["hi"]')) != handle
    run.ask("leave_tool", declared("purchase", PEN), fetched("support", 1))
    assert run.reply(pb.Answer(**outcome)) == run.left({"purchase/o1/pen": commit(PEN, **outcome)}, **reported)
    run.complete(first=3)


def test_a_tool_that_asks_for_nothing(worker):
    run = Run(worker)
    run.enter(THINK)
    assert run.leave() == run.left({})
    run.enter(BUY)
    assert run.leave() == run.left({})


def test_suspend_replay_and_recall(worker):
    """A replay makes the same request again. A later tool of the run gets its answer without a fact."""
    asked = declared("purchase", PEN), fetched("support", 1)
    first = Run(worker)
    first.enter(BUY)
    first.declare("purchase", PEN)
    first.ask("leave_tool", *asked)
    missing = frame(10, values=pb.Values(answers=[pb.Answer()]))
    assert worker.step("unwind", frame=missing).token == first.token
    first.refuse("CODE_STOPPED", "leave_tool")
    first.step("idle", "unwound", *last(ended(suspended=True), first=3))

    again = Run(worker, epoch=11)
    first.refuse("CODE_INACTIVE_TOKEN", "leave_tool")
    again.enter(BUY)
    again.declare("purchase", PEN)
    again.ask("leave_tool", *asked)
    effects = {"purchase/o1/pen": commit(PEN, result=RECEIPT)}
    assert again.reply(pb.Answer(result=RECEIPT)) == again.left(effects)

    again.enter(BUY, effects)
    pen = again.declare("purchase", PEN)
    assert again.declare("purchase", PEN) == pen
    assert again.inspect(pen) == host_pb2.Answer(result=RECEIPT)
    assert again.wait(pen) == again.resumed(results=[RECEIPT])
    ink = again.declare("purchase", INK)
    assert ink != pen
    again.ask("wait", declared("purchase", INK), fetched("support", 3), first=3, handles=[ink, pen, ink])
    assert again.reply(pb.Answer(result='"r2"')) == again.resumed(results=['"r2"', RECEIPT, '"r2"'])
    assert again.leave() == again.left(effects | {"purchase/o1/ink": commit(INK, result='"r2"')})
    again.complete(first=5)


def test_an_earlier_refusal_is_reported_until_the_tool_sees_it(worker):
    run = Run(worker)
    effects = {"purchase/o1/pen": commit(PEN, refusal="sold out")}
    run.enter(BUY, effects)
    assert run.leave() == run.left(effects)
    run.enter(BUY, effects)
    run.declare("purchase", PEN)
    assert run.leave() == run.left(effects, refusal="sold out")
    run.enter(BUY, effects)
    assert run.wait(run.declare("purchase", PEN)) == run.resumed(refusal="sold out")
    assert run.leave() == run.left(effects)


HOLD = {"maintain": True}
PROMOTED = {"maintain": True, "promote_after_ms": 5}


@pytest.mark.parametrize(
    ("first", "changed", "key", "fact", "effect"),
    [
        (
            ("purchase", PEN, {}),
            (MORE, {}),
            "purchase/o1/pen",
            declared("purchase", PEN),
            commit(PEN, result=RECEIPT),
        ),
        (
            ("charge", CHARGE, {}),
            (CHARGE, HOLD),
            "charge/o1",
            declared("charge", CHARGE, rules=rules.Rules()),
            commit(CHARGE, result=RECEIPT),
        ),
        (
            ("charge", CHARGE, HOLD),
            (CHARGE, PROMOTED),
            "charge/o1",
            declared("charge", CHARGE, kind="maintain", rules=rules.Rules()),
            remembered("maintain", CHARGE, result=RECEIPT),
        ),
        (
            ("charge", CHARGE, PROMOTED),
            (CHARGE, HOLD),
            "charge/o1",
            declared("charge", CHARGE, kind="maintain", promote_after_ms=5, rules=rules.Rules()),
            remembered("maintain", CHARGE, promote_after_ms=5, result=RECEIPT),
        ),
    ],
    ids=["target", "kind", "promotion", "no promotion"],
)
@pytest.mark.parametrize("later", [False, True], ids=["same tool", "later tool"])
def test_other_terms_are_declined(worker, first, changed, key, fact, effect, later):
    """The core declines before it asks for a policy. The first request still stands."""
    (action, target, terms), (other, others) = first, changed
    run = Run(worker)
    run.enter(PAY)
    handle = run.declare(action, target, policy=action == "charge", **terms)
    if later:
        run.ask("leave_tool", fact, fetched("support", 1))
        assert run.reply(pb.Answer(result=RECEIPT)) == run.left({key: effect})
        run.enter(PAY, {key: effect})
        handle = run.declare(action, target, **terms)
    message = f"This run already asked for {key} with other terms. It cannot change or repeat that."
    run.decline(message, action, other, **others)
    assert run.declare(action, target, **terms) == handle


@pytest.mark.parametrize("later", [False, True], ids=["same tool", "later tool"])
def test_an_unknown_outcome_holds_back_the_action(worker, later):
    """No other commit of the action goes ahead. Holds and other actions do."""
    run = Run(worker)
    unknown = commit(CHARGE, unknown="timed out")
    run.enter(PAY, {"charge/o1": unknown} if later else {})
    charge = run.declare("charge", CHARGE, policy=not later)
    if not later:
        facts = declared("charge", CHARGE, rules=rules.Rules()), fetched("support", 1)
        run.ask("wait", *facts, handles=[charge])
        assert run.reply(pb.Answer(unknown="timed out")) == run.resumed(unknown="timed out")
    message = "Not attempted. Nobody knows yet whether charge/o1 happened. Say that in your answer."
    run.decline(message, "charge", OTHER)
    assert run.declare("charge", CHARGE) == charge
    assert run.wait(charge) == run.resumed(unknown="timed out")

    hold, pen = run.declare("charge", OTHER, policy=True, maintain=True), run.declare("purchase", PEN)
    assert len({charge, hold, pen}) == 3
    requests = declared("charge", OTHER, kind="maintain", rules=rules.Rules()), declared("purchase", PEN)
    first, second = (1, 2) if later else (3, 4)
    run.ask("wait", *requests, fetched("support", first, second), first=first, handles=[hold, pen])
    answers = pb.Answer(result=RECEIPT), pb.Answer(result='"r2"')
    assert run.reply(*answers) == run.resumed(results=[RECEIPT, '"r2"'])
    assert run.leave() == run.left(
        {
            "charge/o1": unknown,
            "charge/o2": remembered("maintain", OTHER, result=RECEIPT),
            "purchase/o1/pen": commit(PEN, result='"r2"'),
        }
    )


def test_a_refusal_does_not_hide_an_unknown_outcome(worker):
    """Inspecting the unknown outcome does not count as telling the model about it."""
    run = Run(worker)
    run.enter(BUY)
    pen, ink = run.declare("purchase", PEN), run.declare("purchase", INK)
    assert run.inspect(ink) == host_pb2.Answer()
    requests = declared("purchase", PEN), declared("purchase", INK)
    run.ask("wait", *requests, fetched("support", 1, 2), handles=[pen, ink])
    answers = pb.Answer(refusal="sold out"), pb.Answer(unknown="timed out")
    assert run.reply(*answers) == run.resumed(refusal="sold out")
    assert run.inspect(pen) == host_pb2.Answer(refusal="sold out")
    assert run.inspect(ink) == host_pb2.Answer(unknown="timed out")
    assert run.leave() == run.left(
        {"purchase/o1/pen": commit(PEN, refusal="sold out"), "purchase/o1/ink": commit(INK, unknown="timed out")},
        unknown="timed out",
    )


# Grants


def test_a_tool_has_only_its_own_grants(worker):
    """A refused operation changes nothing. The grants of the function come back when the tool ends."""
    run = Run(worker)
    for tool in (app_pb.Function(name="spy", views=["app.orders"]), app_pb.Function(name="stock", calls=["restock"])):
        run.refuse("CODE_NOT_GRANTED", "enter_tool", function=tool.SerializeToString())
    run.refuse(None, "leave_tool")
    run.refuse(None, "enter_tool", function=b"\xff")

    run.enter(THINK)
    denied: list[tuple[str, dict[str, Any]]] = [
        ("read", {"source": "app.accounts", "key": "ann"}),
        ("read", {"source": "@admit", "key": "o1"}),
        ("call", {"fn": "quote", "args": '["pen",1]'}),
        ("observe", {"name": "model", "args": '["hi"]'}),
        ("declare", {"action": "purchase", "target": PEN}),
        ("declare", {"action": "charge", "target": CHARGE, "maintain": True}),
    ]
    for name, fields in denied:
        run.refuse("CODE_NOT_GRANTED", name, **fields)
    run.refuse(None, "enter_tool", function=THINK.SerializeToString())
    run.refuse(None, "complete", result=DONE)
    assert run.leave() == run.left({})

    fetch = pb.Fetch(fn="support", source="app.accounts", key="ann")
    run.ask("read", pb.Fact(fetch=fetch), source=fetch.source, key=fetch.key)
    row = frame(10, values=pb.Values(read_id=1, payload='{"limit_cents":9}'))
    assert worker.step("resume", frame=row) == run.resumed(value='{"limit_cents":9}')
    run.declare("purchase", PEN)
    run.complete(declared("purchase", PEN), first=2)


def test_a_compute_does_not_run_inside_the_tool_that_calls_it(worker):
    """The compute has its own grants and makes its own requests. The tool goes on when it returns."""
    run = Run(worker)
    run.enter(app_pb.Function(name="stock", calls=["restock"], commit=["purchase"]))
    handle = run.declare("purchase", PEN)
    call = pb.Lookup(caller="support", fn="restock", args='["pen"]')
    run.ask("call", declared("purchase", PEN), pb.Fact(lookup=call), fn=call.fn, args=call.args)
    found = pb.Found(reference=pb.Reference(position=2, occurrence="1"))
    child = worker.step("run", frame=frame(10, found=found))
    assert child == host_pb2.Run(token=child.token, fn=call.fn, args=call.args)

    caller, run.token = run.token, child.token
    run.refuse(None, "leave_tool")
    run.refuse(None, "compensate", handle=handle)
    assert len({handle, run.declare("purchase", PEN), run.declare("purchase", MORE)}) == 3
    returned = run.step("resume", "complete", result='"ok"')
    run.token = caller
    assert returned == run.resumed(value='"ok"')

    assert run.declare("purchase", PEN) == handle
    inner = declared("purchase", PEN), declared("purchase", MORE), ended(result='"ok"')
    run.ask("leave_tool", *inner, fetched("support", 1), first=3)
    effects = {"purchase/o1/pen": commit(PEN, result=RECEIPT)}
    assert run.reply(pb.Answer(result=RECEIPT)) == run.left(effects)


# Tools of a generated agent step

STEP = '[0,"0","null"]'
RANGE = '[0,2,"0","null"]'


@pytest.fixture
def agent(host, engines) -> Generator[Exchange]:
    """An agent with a tool that runs a loop, one that commits and one that proposes. `support` runs the loop too."""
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
    ("outcome", "event"),
    [
        ({"result": "null"}, {"results": ["null"]}),
        ({"refusal": "too late"}, {"refusal": "too late"}),
        ({"unknown": "timed out"}, {"unknown": "timed out"}),
    ],
    ids=["result", "refusal", "unknown"],
)
def test_reverse_an_acquired_commit(worker, outcome, event):
    run = Run(worker, "sell")
    charge = run.declare("charge", CHARGE, policy=True)
    assert run.inspect(charge) == host_pb2.Answer()
    run.refuse(None, "compensate", handle=charge)
    facts = declared("charge", CHARGE, rules=rules.Rules()), fetched("sell", 1)
    run.ask("wait", *facts, handles=[charge, charge])
    assert run.reply(pb.Answer(result=RECEIPT, acquired=True)) == run.resumed(results=[RECEIPT, RECEIPT])

    # Nothing is open, so a second reply cannot replace the first.
    duplicate = frame(10, values=pb.Values(answers=[pb.Answer(refusal="late")]))
    assert worker.step("rejected", frame=duplicate).code == host_pb2.Rejected.CODE_UNEXPECTED_INPUT
    acquired = host_pb2.Answer(result=RECEIPT, acquired=True)
    assert run.inspect(charge) == run.inspect(charge) == acquired
    assert run.wait(charge) == run.resumed(results=[RECEIPT])

    reversal = run.compensate(charge)
    assert reversal != charge and run.inspect(reversal) == host_pb2.Answer()
    # The saga planner emits one reversal. A faulty host cannot cause a second one.
    run.refuse("CODE_NOT_GRANTED", "compensate", handle=charge)
    run.ask("wait", pb.Fact(compensate=1), fetched("sell", 3), first=3, handles=[reversal])
    assert run.reply(pb.Answer(**outcome)) == run.resumed(**event)
    assert run.inspect(reversal) == host_pb2.Answer(**outcome)
    run.refuse(None, "compensate", handle=reversal)
    run.complete(first=5)


@pytest.mark.parametrize(
    ("outcome", "event"),
    [
        ({"result": RECEIPT}, {"results": [RECEIPT]}),
        ({"refusal": "declined"}, {"refusal": "declined"}),
        ({"unknown": "timed out"}, {"unknown": "timed out"}),
    ],
    ids=["result", "refusal", "unknown"],
)
def test_only_an_acquired_commit_can_be_reversed(worker, outcome, event):
    run = Run(worker, "sell")
    charge = run.declare("charge", CHARGE, policy=True)
    facts = declared("charge", CHARGE, rules=rules.Rules()), fetched("sell", 1)
    run.ask("wait", *facts, handles=[charge])
    assert run.reply(pb.Answer(**outcome)) == run.resumed(**event)
    assert run.inspect(charge) == host_pb2.Answer(**outcome)
    run.refuse(None, "compensate", handle=charge)
    run.refuse(None, "compensate", handle=charge + 1)
    run.complete(first=3)


def test_a_recalled_commit_cannot_be_reversed(worker):
    """Another step obtained it. This call has no declaration to name in the fact."""
    run = Run(worker)
    run.enter(PAY, {"charge/o1": commit(CHARGE, result=RECEIPT)})
    charge = run.declare("charge", CHARGE)
    assert run.wait(charge) == run.resumed(results=[RECEIPT])
    run.refuse(None, "compensate", handle=charge)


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
    worker.step("idle", *last(ended(suspended=True), first=3), unwound={"token": token})
    refused(token, "CODE_UNEXPECTED_INPUT")

    assert start(worker, "sell", epoch=11, args="{}") > policy.token
    refused(token, "CODE_INACTIVE_TOKEN")
    worker.step("closed", abort={"reason": "REASON_CANCELLED"})
    worker.step("closed", **{name: {"token": token, **fields}})
