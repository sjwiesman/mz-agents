"""Run action assignments through native Rust and Wasm, comparing every transfer and wire frame."""

from collections.abc import Generator
from contextlib import contextmanager
from typing import Any

import pytest

from mz_workflows_contracts import application_id, application_pb2 as app_pb, encode_application, rules_pb2 as rules
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from tests.protocol.traces import app, traces

TARGET = '"West"'
RECEIPT = '"truck-1"'


def frame(epoch: int, **fields: Any) -> pb.Frame:
    return pb.Frame(assignment=pb.AssignmentId(slot=1, epoch=epoch), **fields)


class Exchange:
    """One session on each target. Assert exact bytes, then check them against the expected behavior."""

    def __init__(self, host, engines, artifact: bytes):
        self.host = host
        self.engines = engines
        opened = [engine.open(artifact) for engine in engines]
        self.sessions = [session for session, _ in opened]
        assert all(self.sessions)
        hello = pb.Frame(hello=pb.Hello(version=5, manifest=application_id(artifact)))
        self.check([data for _, data in opened], "idle", [hello])
        self.token = 0

    def check(self, outputs, expected: str, frames: list[pb.Frame]):
        native, wasm = outputs
        assert native == wasm
        result = self.host.Output.FromString(native)
        assert result.WhichOneof("transfer") == expected, result
        assert [pb.Frame.FromString(raw) for raw in result.frames] == frames
        transfer = getattr(result, expected)
        if expected in ("run", "policy", "provider"):
            assert transfer.token > self.token
            self.token = transfer.token
        return transfer

    def step(self, expected: str, *frames: pb.Frame, **operation: Any):
        if "frame" in operation:
            operation["frame"] = operation["frame"].SerializeToString()
        data = self.host.Input(**operation).SerializeToString()
        outputs = [engine.step(key, data) for engine, key in zip(self.engines, self.sessions, strict=True)]
        return self.check(outputs, expected, list(frames))

    def close(self):
        for engine, key in zip(self.engines, self.sessions, strict=True):
            engine.close(key)


@contextmanager
def session(host, engines, *, policy=False, lookup=False, observations=False) -> Generator[Exchange]:
    spec = app_pb.Application.FromString(app.build_artifact())
    if policy:
        spec.pools.add(name="trucks", fixed=5)
        spec.actions[0].provider.rules.reserve_after_ms = 0
    if lookup:
        spec.actions[0].provider.lookup_ms = 30_000
    if observations:
        ship = next(fn for fn in spec.functions if fn.name == "ship")
        ship.observes.append("estimate")
        ship.maintain.append("book")
        spec.actions[0].provider.undo = True
        spec.actions[0].provider.update = True
        query = spec.observables.add(name="estimate", version="v1", timeout_ms=3000)
        query.args.root.tuple.items.add().text.SetInParent()
        query.result.root.text.SetInParent()
        query.rules.SetInParent()
    exchange = Exchange(host, engines, encode_application(spec))
    try:
        yield exchange
    finally:
        exchange.close()


def test_suspend_apply_replay(host, engines):
    """Use the saved Python trace until suspension, then drive a separate assignment and replay."""
    (_, _), (_, invoke), (_, declare), (_, missing), (_, end), (_, finish) = traces()["missing receipt"]
    with session(host, engines) as worker:
        run = worker.step("run", frame=invoke)
        request = dict(token=run.token, action="book", target=TARGET)
        granted = worker.step("resume", declare=request)
        assert granted.token == run.token and granted.HasField("handle")
        worker.step("await_reply", declare, wait=dict(token=run.token, handles=[granted.handle]))
        assert worker.step("unwind", frame=missing).token == run.token
        worker.step("idle", end, finish, unwound=dict(token=run.token))

        act = pb.Act(action="book", target=TARGET, owner="ship:A", key="West", operation="unique")
        provider = worker.step("provider", frame=frame(11, act=act))
        assert provider.kind == host.RunProvider.APPLY
        assert provider.operation == "unique" and provider.target == TARGET
        assert provider.timeout_ms == 10_000
        outcome = frame(11, outcome=pb.Outcome(result=RECEIPT))
        worker.step("idle", outcome, provider_result=dict(token=provider.token, returned=RECEIPT))

        for message in (invoke, declare, missing, end, finish):
            message.assignment.epoch = 12
        token = worker.step("run", frame=invoke).token
        granted = worker.step("resume", declare={**request, "token": token})
        worker.step("await_reply", declare, wait=dict(token=token, handles=[granted.handle]))
        missing.values.answers[0].result = RECEIPT
        resumed = worker.step("resume", frame=missing)
        assert resumed.token == token and list(resumed.results) == [RECEIPT]
        end.batch.facts[0].end.result = RECEIPT
        worker.step("idle", end, finish, complete=dict(token=token, result=RECEIPT))


@pytest.mark.parametrize("failure", ["unknown", "refusal"])
def test_policy_and_group(host, engines, failure):
    _, (_, invoke), (_, declare), (_, reply), (_, end), (_, finish) = traces()["missing receipt"]
    with session(host, engines, policy=True) as worker:
        token = worker.step("run", frame=invoke).token
        request = dict(token=token, action="book", target=TARGET)
        policy = worker.step("policy", declare=request)
        assert policy.name == "book" and policy.payload == TARGET
        assert not policy.observation
        logical = rules.Rules()
        logical.rules.add().take.CopyFrom(rules.Take(pool="trucks", key="all", units=rules.Amount(constant=2)))
        data = logical.SerializeToString()
        worker.step("rejected", policy_result=dict(token=token, rules=data))
        response = worker.step("resume", policy_result=dict(token=policy.token, rules=data))
        assert response.token == token and response.HasField("handle")
        declare.batch.facts[0].declare.rules.CopyFrom(logical)
        wait = dict(token=token, handles=[response.handle, response.handle])
        worker.step("await_reply", declare, wait=wait)
        setattr(reply.values.answers[0], failure, "unavailable")
        answer = worker.step("resume", frame=reply)
        assert getattr(answer, failure) == "unavailable"
        if failure == "unknown":
            end.batch.facts[0].end.paused = True
            worker.step("idle", end, finish, pause=dict(token=token))
        else:
            end.batch.facts[0].end.result = '"declined"'
            worker.step("idle", end, finish, complete=dict(token=token, result='"declined"'))


@pytest.mark.parametrize(
    ("event", "expected"),
    [
        (dict(returned=RECEIPT, usage=0), pb.Outcome(result=RECEIPT, usage=0)),
        (dict(returned=RECEIPT, usage=-1), pb.Outcome(unknown="the usage was invalid")),
        (dict(returned="123"), pb.Outcome(unknown="the receipt was invalid")),
        (dict(invalid=True, usage=1), pb.Outcome(unknown="the receipt was invalid", usage=1)),
        (dict(refusal="sold out"), pb.Outcome(refusal="sold out")),
        (dict(timed_out=True), pb.Outcome(unknown="no answer within 10 seconds")),
        (dict(retryable="busy"), pb.Outcome(retryable="busy")),
    ],
)
def test_provider_outcomes(host, engines, event, expected):
    with session(host, engines, lookup=True) as worker:
        act = pb.Act(action="book", target=TARGET, owner="ship:A", key="West", operation="unique")
        request = worker.step("provider", frame=frame(1, act=act))
        worker.step("rejected", provider_result=dict(token=request.token + 1, **event))
        worker.step("idle", frame(1, outcome=expected), provider_result=dict(token=request.token, **event))
        lookup = worker.step("provider", frame=frame(2, inquire=act))
        assert lookup.kind == host.RunProvider.LOOKUP and lookup.operation == request.operation
        worker.step(
            "idle",
            frame(2, outcome=pb.Outcome(unknown="busy")),
            provider_result=dict(token=lookup.token, retryable="busy"),
        )
        worker.step("provider", frame=frame(3, act=act))
        worker.step("closed", abort=dict(reason="REASON_CANCELLED"))
        worker.step("closed", provider_result=dict(token=worker.token, returned=RECEIPT))


@pytest.mark.parametrize("sealed", [True, False])
def test_freeze(host, engines, sealed):
    _, (_, invoke), (_, lookup), (_, reply), *_ = traces()["nested call and repeat"]
    with session(host, engines) as worker:
        token = worker.step("run", frame=invoke).token
        lookup.batch.facts[0].lookup.step = True
        worker.step("await_reply", lookup, call=dict(token=token, fn="price", args='["West"]', freeze=True))
        reply.found.result = "4"
        reply.found.sealed = sealed
        if sealed:
            reply.found.ClearField("reference")
            assert worker.step("resume", frame=reply).value == "4"
        else:
            assert worker.step("unwind", frame=reply).token == token
            end = frame(10, batch=pb.Batch(first=2, facts=[pb.Fact(end=pb.End(step=True))]))
            worker.step("idle", end, frame(10, finish=pb.Finish(count=2)), unwound=dict(token=token))


def test_observations_and_holds_share_one_fetch(host, engines):
    """Observe one logical query twice. Each occurrence keeps its place in the ordered results."""
    _, (_, invoke), *_ = traces()["missing receipt"]
    with session(host, engines, observations=True) as worker:
        token = worker.step("run", frame=invoke).token
        args = '["West"]'
        query = dict(token=token, name="estimate", args=args)
        a = worker.step("resume", observe=query)
        b = worker.step("resume", observe=query)
        hold = dict(token=token, action="book", target=TARGET, maintain=True, promote_after_ms=1000)
        c = worker.step("resume", declare=hold)
        wait = dict(token=token, handles=[a.handle, c.handle, b.handle, c.handle])
        policy = worker.step("policy", wait=wait)
        assert policy.observation and policy.name == "estimate" and policy.payload == args
        declaration = pb.Declaration(action="book", payload=TARGET, kind="maintain", promote_after_ms=1000)
        observation = pb.Query(name="estimate", args=args, rules=rules.Rules())
        fetch = pb.Fetch(fn="ship", effects=[1], observations=[observation])
        batch = pb.Batch(first=1, facts=[pb.Fact(declare=declaration), pb.Fact(fetch=fetch)])
        worker.step("await_reply", frame(10, batch=batch), policy_result=dict(token=policy.token, rules=b""))
        values = pb.Values(answers=[pb.Answer(result=RECEIPT)], observations=[pb.Answer(result='"4"')])
        answer = worker.step("resume", frame=frame(10, values=values))
        assert list(answer.results) == ['"4"', RECEIPT, '"4"', RECEIPT]
        assert worker.step("resume", wait=wait) == answer


def test_provider_kinds(host, engines):
    with session(host, engines, observations=True) as worker:
        act = pb.Act(action="book", owner="ship:A", operation="op", key="West", receipt=RECEIPT, previous=TARGET)
        act.target = TARGET
        update = worker.step("provider", frame=frame(1, act=act))
        assert update.kind == host.RunProvider.UPDATE
        assert update.target == TARGET and update.receipt == RECEIPT
        result = pb.Outcome(result=RECEIPT)
        worker.step("idle", frame(1, outcome=result), provider_result=dict(token=update.token, returned=RECEIPT))
        act.ClearField("target")
        undo = worker.step("provider", frame=frame(2, act=act))
        assert undo.kind == host.RunProvider.UNDO and undo.receipt == RECEIPT and not undo.HasField("target")
        worker.step(
            "idle", frame(2, outcome=pb.Outcome(result="null")), provider_result=dict(token=undo.token, returned="null")
        )
        observe = pb.Observe(query=pb.Query(name="estimate", args='["West"]'))
        request = worker.step("provider", frame=frame(3, observe=observe))
        assert request.kind == host.RunProvider.OBSERVE and request.args == observe.query.args
        assert request.timeout_ms == 3000
        worker.step("idle", frame(3, outcome=result), provider_result=dict(token=request.token, returned=RECEIPT))


def test_call_budget_is_local_to_one_assignment(host, engines):
    _, (_, invoke), (_, lookup), (_, miss), *_ = traces()["nested call and repeat"]
    worker = Exchange(host, engines, app.build_artifact())
    try:
        worker.step("rejected", frame=invoke, call_budget=1025)
        token = worker.step("run", frame=invoke, call_budget=0).token
        request = dict(token=token, fn="price", args='["West"]')
        worker.step("await_reply", lookup, call=request)
        worker.step("rejected", frame=miss, call_budget=1)
        worker.step("unwind", frame=miss)
        ends = [pb.Fact(end=pb.End(gap=True)), pb.Fact(end=pb.End(suspended=True))]
        worker.step(
            "idle",
            frame(10, batch=pb.Batch(first=2, facts=ends)),
            frame(10, finish=pb.Finish(count=3)),
            unwound=dict(token=token),
        )
        request["token"] = worker.step("run", frame=invoke).token
        worker.step("await_reply", lookup, call=request)
        assert worker.step("run", frame=miss).fn == "price"
    finally:
        worker.close()
