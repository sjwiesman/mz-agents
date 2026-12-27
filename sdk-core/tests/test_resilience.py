"""Fuzz the byte interface of the core through its three adapters: the C ABI, Wasm and the Python extension.

Each case is a pure function of its seed, and a failure names the seed. To run one again, or many more:

    MZ_SDK_FUZZ_SEED=17 MZ_SDK_FUZZ_CASES=1 uv run --locked pytest -q sdk-core/tests/test_resilience.py
    MZ_SDK_FUZZ_CASES=20000 uv run --locked pytest -q sdk-core/tests/test_resilience.py

The C ABI answers a contained panic with a status that conftest.py refuses, a trap ends the Wasm process, and
the extension raises. So a run that passes contains no panic.

As a program, this writes the calls of the same cases and their answers to a file. sdk-core/ffi/src/tests/replay.rs
makes those calls again under a sanitizer:

    PYTHONPATH=. uv run --locked python sdk-core/tests/test_resilience.py corpus.bin
"""

import json
import os
import random
import struct
import sys
import threading
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest
from conftest import NATIVE, Native
from google.protobuf.json_format import ParseDict
from google.protobuf.message import Message
from test_decisions import application as deciding
from test_expansion import described
from test_plans import cases

from mz_workflows_contracts import application_pb2 as app_pb, encode_application
from mz_workflows_contracts.protocol import packet_pb2, runtime_pb2 as pb
from mz_workflows_contracts.rules_pb2 import Rules
from mz_workflows_host import _native, host_pb2
from tests.contracts.test_contracts import RULES
from tests.contracts.vectors import application as shop

SEED = int(os.environ.get("MZ_SDK_FUZZ_SEED", "0"))
CASES = int(os.environ.get("MZ_SDK_FUZZ_CASES", "1000"))
MAX_STEPS = 100
# With this many cases or more, the tests also check that they reach every state.
ENOUGH = 1000
MAX_FRAME = 8 << 20
# The transfers after which a callback has control.
RUNNING = ("run", "resume")
TARGET, RECEIPT = '"West"', '"truck-1"'
STATELESS = ("build", "expand", "plan", "rules")

# An input of a session and its output.
type Transcript = list[tuple[bytes, bytes]]


class Extension:
    """The Python extension, with the methods of the other engines. It has no `rules`."""

    build = staticmethod(_native.build)
    expand = staticmethod(_native.expand)
    plan = staticmethod(_native.plan)
    open = staticmethod(_native.open)

    def step(self, session: _native.Session, data: bytes) -> bytes:
        return session.step(data)

    def close(self, session: _native.Session) -> None:
        session.close()

    link = staticmethod(_native.Link)

    def link_step(self, link: _native.Link, data: bytes) -> bytes:
        return link.step(data)

    def link_close(self, link: _native.Link) -> None:
        """It ends with its last reference."""


@pytest.fixture
def adapters(engines) -> list[Any]:
    return [*engines, Extension()]


def seeds() -> range:
    return range(SEED, SEED + CASES)


def mutate(rng: random.Random, data: bytes) -> bytes:
    """Damage the data in a few places. Slices of the data itself keep some of the result well formed."""
    raw = bytearray(data)
    for _ in range(rng.randint(1, 3)):
        start = rng.randrange(len(raw) + 1)
        end = min(len(raw), start + rng.choice((1, 2, 8, 64)))
        match rng.randrange(6):
            case 0 if raw:
                raw[rng.randrange(len(raw))] ^= 1 << rng.randrange(8)
            case 1:
                raw[start:end] = rng.randbytes(rng.randint(0, 8))
            case 2:
                del raw[start:]
            case 3:
                del raw[start:end]
            case 4:
                raw[start:start] = raw[start:end] * rng.choice((1, 2, 500))
            case _:
                other = rng.randrange(len(raw) + 1)
                raw[start:end] = raw[other : other + 16]
    return bytes(raw)


def reshape(rng: random.Random, message: Message) -> None:
    """Drop, repeat or reorder something at a random depth. The result still decodes."""
    fields = message.ListFields()
    if not fields:
        return
    field, value = rng.choice(fields)
    if field.message_type and rng.random() < 0.8:
        reshape(rng, rng.choice(value) if field.is_repeated else value)
    elif field.is_repeated and rng.random() < 0.7:
        items = list(value)
        items = items[::-1] if rng.random() < 0.5 else [*items, items[0]]
        message.ClearField(field.name)
        getattr(message, field.name).extend(items)
    else:
        message.ClearField(field.name)


def reshape_json(rng: random.Random, value: Any) -> Any:
    """Replace a value at a random depth."""
    if value and isinstance(value, dict | list) and rng.random() < 0.9:
        key = rng.choice(list(value)) if isinstance(value, dict) else rng.randrange(len(value))
        value[key] = reshape_json(rng, value[key])
        return value
    return rng.choice((None, True, -1, 2**63 - 1, 0.5, "", "[", [], {}, [value]))


def application() -> bytes:
    """An application in which one function or another can use nearly every operation."""
    spec = deciding()
    ship = next(fn for fn in spec.functions if fn.name == "ship")
    ship.calls.append("price")
    ship.views.append("app.rates")
    ship.observes.append("estimate")
    ship.maintain.append("book")
    ship.commit.append("book$compensate")
    provider = spec.actions[0].provider
    provider.rules.reserve_after_ms = 0
    provider.undo = provider.update = True
    provider.lookup_ms = 30_000
    inverse = spec.actions.add(name="book$compensate", inverse=app_pb.Inverse(action="book"))
    fields = inverse.target.root.record.fields
    for name in ("operation", "receipt", "target"):
        fields.add(name=name).type.text.SetInParent()
    inverse.identity.fields.append("operation")
    query = spec.observables.add(name="estimate", version="v1", timeout_ms=3000)
    query.args.root.tuple.items.add().text.SetInParent()
    query.result.root.text.SetInParent()
    query.rules.SetInParent()
    return encode_application(spec)


class Walk:
    """One session on every adapter, driven by random inputs that are valid, hostile or late.

    It knows from host.proto who has control, so it can say which inputs the core has to refuse.
    """

    def __init__(self, host: Any, adapters: list[Any], artifact: bytes, seed: int):
        self.host, self.adapters, self.rng = host, adapters, random.Random(seed)
        opened = [adapter.open(artifact) for adapter in adapters]
        self.sessions = [session for session, _ in opened]
        assert all(self.sessions)
        self.opened = opened[0][1]
        assert all(output == self.opened for _, output in opened)
        self.turn, self.token, self.last_token = "idle", 0, 0
        self.handles: dict[int, list[int]] = {}
        self.epoch = self.facts = 0
        self.question = pb.Fact()
        self.log: Transcript = []
        self.accepted: Transcript = []
        self.seen: set[str] = set()

    def run(self) -> None:
        try:
            for _ in range(self.rng.randint(1, MAX_STEPS)):
                self.advance()
                if self.turn == "closed":
                    # A late answer changes nothing.
                    self.send(self.operation("complete", self.token))
                    break
        finally:
            for adapter, session in zip(self.adapters, self.sessions, strict=True):
                adapter.close(session)

    def advance(self) -> None:
        rng = self.rng
        chance = rng.random()
        if chance < 0.01:
            reason = rng.choice(("REASON_CANCELLED", "REASON_HOST_FAILED"))
            had_job = self.turn != "idle"
            output = self.send(self.host.Input(abort=dict(reason=reason)))
            assert output.closed.code == getattr(self.host.Closed, reason.replace("REASON", "CODE"))
            failed = [pb.Frame.FromString(raw).HasField("failure") for raw in output.frames]
            assert failed == [True] * (had_job and reason == "REASON_HOST_FAILED")
        elif chance < 0.03:
            self.send(self.damaged())
        elif chance < 0.30:
            self.refuse(self.hostile())
        else:
            self.send(self.valid())

    def send(self, message: Any) -> Any:
        data = message if isinstance(message, bytes) else message.SerializeToString()
        outputs = [step.step(session, data) for step, session in zip(self.adapters, self.sessions, strict=True)]
        assert all(output == outputs[0] for output in outputs)
        self.log.append((data, outputs[0]))
        output = self.host.Output.FromString(outputs[0])
        name = output.WhichOneof("transfer")
        assert name
        self.seen.add(name)
        if name == "rejected":
            code = self.host.Rejected.Code.Name(output.rejected.code)
            assert code != "CODE_UNSPECIFIED" and not output.frames
            self.seen.add(code)
            return output
        self.accepted.append((data, outputs[0]))
        if not isinstance(message, bytes):
            self.seen.add(message.WhichOneof("operation"))
        if self.turn == "closed":
            previous = self.host.Output.FromString(self.accepted[-2][1])
            assert output.closed == previous.closed and not output.frames
        if self.turn == "idle":
            self.facts = 0
            self.handles.clear()
        for raw in output.frames:
            self.count(raw)
        self.turn = name
        transfer = getattr(output, name)
        if name in ("run", "policy", "provider"):
            assert transfer.token > self.last_token
            self.last_token = transfer.token
        if name in (*RUNNING, "unwind", "policy", "provider"):
            self.token = transfer.token
        if name == "resume" and transfer.HasField("handle"):
            self.handles.setdefault(self.token, []).append(transfer.handle)
        return output

    def count(self, raw: bytes) -> None:
        """The facts of a job have consecutive numbers, whatever was refused in between."""
        assert len(raw) <= MAX_FRAME
        frame = pb.Frame.FromString(raw)
        if frame.HasField("batch"):
            assert frame.batch.first == self.facts + 1 and frame.batch.facts
            self.facts += len(frame.batch.facts)
            self.question = frame.batch.facts[-1]
        elif frame.HasField("finish"):
            assert frame.finish.count == self.facts
        else:
            # An idle worker can ask for its farewell at any time.
            allowed = ("outcome", "failure", "leave") if self.last_token else ("hello", "leave")
            assert frame.WhichOneof("message") in allowed

    def refuse(self, message: Any) -> None:
        output = self.send(message)
        assert output.WhichOneof("transfer") == "rejected", (self.turn, message, output)

    # Inputs that the core has to refuse

    def hostile(self) -> Any:
        rng = self.rng
        choices: list[Callable[[], Any]] = [
            lambda: rng.choice((b"", b"\xff", b"\x0a\x05a", b"\xfa\x3f\x00")),
            lambda: self.operation(self.any_operation(), self.stale_token()),
        ]
        if self.last_token:
            choices.append(self.introduction)
        if self.turn != "idle":
            choices.append(lambda: self.host.Input(leave=self.host.Leave()))
        if self.turn not in ("idle", "await_reply"):
            choices.append(lambda: self.receive(invoke=pb.Invoke(owner="total:A", fn="total", args="{}")))
        if self.turn in RUNNING:
            wrong = ("unwound", "policy_result", "provider_result")
            choices += [lambda: self.operation(rng.choice(wrong), self.token), self.foreign_handle]
        elif self.turn in ("unwind", "policy", "provider"):
            own = {"unwind": "unwound", "policy": "policy_result", "provider": "provider_result"}[self.turn]
            # The rules of a policy can raise an error, like the code of a function.
            also = "fail" if self.turn == "policy" else ""
            choices.append(lambda: self.operation(self.any_operation(own, also), self.token))
        return rng.choice(choices)()

    def stale_token(self) -> int:
        """A token that has ended, waits for another callback or never existed. None is valid before a reply."""
        used = [token for token in range(1, self.last_token + 1) if token != self.token or self.turn == "idle"]
        return self.rng.choice([0, -1, self.last_token + 1, 2**63 - 1, *used])

    def foreign_handle(self) -> Any:
        """Handles belong to one callback, so one of its caller or of an earlier job is as bad as a made up one."""
        mine = self.handles.get(self.token, [])
        others = [number for number in range(1, 9) if number not in mine]
        bad = self.rng.choice([0, -1, 2**63 - 1, *others])
        name = self.rng.choice(("wait", "inspect", "compensate"))
        fields = dict(handles=[*mine, bad]) if name == "wait" else dict(handle=bad)
        return self.host.Input(**{name: dict(token=self.token, **fields)})

    def damaged(self) -> bytes:
        """The core may refuse this, close the session or make sense of it."""
        message = self.valid()
        if message.HasField("frame") and self.rng.random() < 0.7:
            message.frame = mutate(self.rng, message.frame)
            return message.SerializeToString()
        return mutate(self.rng, message.SerializeToString())

    # Inputs that fit the state

    def valid(self) -> Any:
        rng = self.rng
        match self.turn:
            case "idle" if not self.last_token and rng.random() < 0.3:
                return self.introduction()
            case "idle" if rng.random() < 0.1:
                return self.host.Input(leave=self.host.Leave())
            case "idle":
                return self.assignment()
            case "await_reply":
                return self.reply()
            case "unwind":
                return self.operation("unwound", self.token)
            case "policy" if rng.random() < 0.1:
                return self.operation("fail", self.token)
            case "policy" | "provider":
                return self.operation(f"{self.turn}_result", self.token)
            case _:
                return self.operation(self.any_operation("unwound"), self.token)

    def receive(self, **message: Any) -> Any:
        assignment = pb.AssignmentId(slot=1, epoch=self.epoch)
        return self.host.Input(frame=pb.Frame(assignment=assignment, **message).SerializeToString())

    def introduction(self) -> Any:
        """Valid until the first assignment, and any number of times."""
        return self.host.Input(introduce=dict(language=self.rng.choice(("", "python")), code="c"))

    def assignment(self) -> Any:
        rng = self.rng
        self.epoch += rng.randint(1, 9)
        if rng.random() < 0.8:
            fn = rng.choice(("total", "ship", "ship", "ship", "offer", "award", "settle"))
            args = '{"items":[{"id":"a"}]}' if fn == "settle" else '{"zone":"West"}'
            return self.receive(invoke=pb.Invoke(owner=f"{fn}:A", fn=fn, args=args))
        act = pb.Act(action="book", owner="ship:A", operation="op", key="West", target=TARGET)
        return rng.choice(
            (
                lambda: self.receive(act=act),
                lambda: self.receive(inquire=act),
                lambda: self.receive(observe=pb.Observe(query=pb.Query(name="estimate", args='["West"]'))),
            )
        )()

    def reply(self) -> Any:
        rng, asked = self.rng, self.question
        if asked.HasField("lookup"):
            result = "4" if rng.random() < 0.5 else None
            if asked.lookup.step and result:
                return self.receive(found=pb.Found(result=result, sealed=True))
            return self.receive(found=pb.Found(result=result, reference=pb.Reference(occurrence="1")))
        if asked.fetch.source:
            if rng.random() < 0.1:
                return self.receive(values=pb.Values(read_id=1, blocked=True))
            payload = rng.choice((None, '{ "price": 4 }'))
            return self.receive(values=pb.Values(read_id=rng.randint(1, 9), payload=payload))
        return self.receive(
            values=pb.Values(
                answers=[self.answer() for _ in asked.fetch.effects],
                observations=[self.answer() for _ in asked.fetch.observations],
            )
        )

    def answer(self) -> pb.Answer:
        known = [pb.Answer(result=RECEIPT, acquired=True)] * 5
        return self.rng.choice([*known, pb.Answer(refusal="full"), pb.Answer(unknown="lost"), pb.Answer()])

    def any_operation(self, *but: str) -> str:
        """Only a sender with control may use one, and the function may still lack the grant."""
        names = "read call declare declare observe wait wait inspect compensate compensate complete pause fail"
        names += " clock sleep decide enter_tool leave_tool unwound"
        return self.rng.choice([name for name in names.split() if name not in but])

    def operation(self, name: str, token: int) -> Any:
        rng = self.rng
        mine = self.handles.get(token) or [1]
        args = rng.choice(('["West"]', '["East"]', "[7]", "["))
        tool = app_pb.Function(name="tool", views=["app.rates"], maintain=["book"], commit=["book"])
        fields: dict[str, Any] = {}
        match name:
            case "read":
                fields = dict(source=rng.choice(("app.rates", "app.votes", "@total", "")), key=rng.choice(("a", "b")))
            case "call":
                fields = dict(fn="price", args=args, freeze=rng.random() < 0.3)
            case "declare":
                fields = dict(action="book", target=rng.choice((TARGET, '"East"', "7")), maintain=rng.random() < 0.3)
                if fields["maintain"]:
                    fields["promote_after_ms"] = rng.choice((None, 1000, -1))
            case "observe":
                fields = dict(name="estimate", args=args)
            case "wait":
                fields = dict(handles=rng.choices(mine, k=rng.randint(0, 3)))
            case "inspect" | "compensate":
                fields = dict(handle=rng.choice(mine))
            case "complete":
                fields = dict(result=rng.choice(("4", RECEIPT, "null")))
            case "fail":
                fields = dict(reason=rng.choice(("KeyError", "")))
            case "sleep":
                fields = dict(deadline_ms=rng.choice((0, self.epoch, 10**9)))
            case "decide":
                fields = dict(result=rng.choice(('"yes"', '["a"]')), otherwise=rng.choice((None, '"no"', "[]")))
            case "enter_tool":
                fields = dict(function=tool.SerializeToString())
            case "policy_result":
                fields = dict(rules=rng.choice((b"", b"", b"\xff")))
            case "provider_result":
                event = rng.choice((dict(returned=RECEIPT), dict(unknown="lost"), dict(timed_out=True), {}))
                fields = dict(usage=rng.choice((None, 0, 3, -1)), **event)
        return self.host.Input(**{name: dict(token=token, **fields)})


def replay(step: Callable[[bytes], bytes], transcript: Transcript) -> None:
    for data, output in transcript:
        assert step(data) == output


def test_hostile_sessions(host, adapters):
    artifact = application()
    seen: set[str] = set()
    for seed in seeds():
        walk = Walk(host, adapters, artifact, seed)
        try:
            walk.run()
            # Without the refused inputs everything else has the same answer, so a refusal changes nothing.
            for adapter in adapters:
                session, _ = adapter.open(artifact)
                replay(lambda data, a=adapter, s=session: a.step(s, data), walk.accepted)
                adapter.close(session)
        except BaseException as error:
            error.add_note(f"MZ_SDK_FUZZ_SEED={seed} MZ_SDK_FUZZ_CASES=1")
            raise
        seen |= walk.seen
    if CASES >= ENOUGH:
        # The walks are worth little if they stop reaching a state.
        expected = {field.name for field in host.Output.DESCRIPTOR.oneofs_by_name["transfer"].fields}
        expected |= {field.name for field in host.Input.DESCRIPTOR.oneofs_by_name["operation"].fields}
        expected |= {name for name in host.Rejected.Code.DESCRIPTOR.values_by_name if name != "CODE_UNSPECIFIED"}
        assert expected <= seen, sorted(expected - seen)


class Links:
    """One connection of a process on every adapter, driven by a host and a runtime that make mistakes.

    tests/runtime/test_packets.py checks what a link does for two ends that make none.
    """

    def __init__(self, host: Any, adapters: list[Any], seed: int):
        self.host, self.adapters, self.rng = host, adapters, random.Random(seed)
        self.links = [adapter.link() for adapter in adapters]
        self.opened = 0
        self.over: set[int] = set()
        self.broken = ""
        self.log: Transcript = []
        self.seen: set[str] = set()

    def run(self) -> None:
        try:
            for _ in range(self.rng.randint(1, MAX_STEPS)):
                self.advance()
            # Whatever happened, the messages run out.
            for _ in range(10 * MAX_STEPS):
                if self.send(self.host.LinkInput(next={})) != "message":
                    break
            else:
                raise AssertionError("the link never falls silent")
        finally:
            for adapter, link in zip(self.adapters, self.links, strict=True):
                adapter.link_close(link)

    def send(self, given: Any) -> str:
        data = given if isinstance(given, bytes) else given.SerializeToString()
        outputs = [step.link_step(link, data) for step, link in zip(self.adapters, self.links, strict=True)]
        assert all(output == outputs[0] for output in outputs)
        self.log.append((data, outputs[0]))
        output = self.host.LinkOutput.FromString(outputs[0])
        name = output.WhichOneof("output")
        assert name
        self.seen.add(name)
        if self.broken:
            # The first reason stands, and nothing works any more.
            assert output.broken == self.broken
        self.broken = output.broken
        match name:
            case "opened":
                self.opened += 1
                assert output.opened == self.opened
            case "message":
                packet = packet_pb2.Packet.FromString(output.message.data)
                assert 0 < packet.worker <= self.opened and packet.worker not in self.over
                assert packet.WhichOneof("kind") in ("open", "data", "end")
                assert output.message.sent in (0, packet.worker)
            case "frame":
                assert output.frame.worker not in self.over
            case "over":
                assert output.over.worker not in self.over
                self.over.add(output.over.worker)
        return name

    def advance(self) -> None:
        rng = self.rng
        if rng.random() < 0.01:
            self.send(mutate(rng, self.valid().SerializeToString()))
        else:
            self.send(self.valid())

    def valid(self) -> Any:
        """Mostly. A few packets are damaged, or name a worker that was never there."""
        rng, given = self.rng, self.host.LinkInput
        live = [number for number in range(1, self.opened + 1) if number not in self.over]
        if not live or rng.random() < 0.1:
            return given(open=rng.randbytes(rng.choice((0, 5, 65_537 if rng.random() < 0.02 else 9))))
        worker = rng.choice(live)
        match rng.randrange(8):
            case 0 | 1:
                return given(send=dict(worker=worker, frame=self.piece()))
            case 2 if rng.random() < 0.3:
                # The host may name a worker that is over, but none that never was.
                return given(end=rng.randint(1, self.opened) if rng.random() < 0.97 else self.opened + 1)
            case 3 | 4 | 5:
                return given(next={})
            case _:
                packet = packet_pb2.Packet(worker=worker if rng.random() < 0.99 else self.opened + 1)
                match rng.choices(("data", "credit", "end", "open", ""), (60, 20, 10, 0.3, 0.3))[0]:
                    case "data":
                        packet.data.piece, packet.data.more = self.piece(), rng.random() < 0.4
                    case "credit":
                        packet.credit = rng.choice((0, 100, 1 << 20, 2**32 - 1))
                    case "end":
                        # The last cause is one that this version does not know.
                        cause: Any = rng.choice([*packet_pb2.Cause.values(), 77])
                        packet.end.MergeFrom(packet_pb2.Ended(cause=cause, reason=rng.choice(("", "why"))))
                    case "open":
                        packet.open = b"hello"
                raw = packet.SerializeToString()
                return given(received=mutate(rng, raw) if rng.random() < 0.01 else raw)

    def piece(self) -> bytes:
        size = self.rng.choice((0, 1, 100)) if self.rng.random() < 0.9 else self.rng.choice((65_536, 65_537, 300_000))
        return self.rng.randbytes(1) * size


def test_hostile_links(host, adapters):
    seen: set[str] = set()
    for seed in seeds():
        links = Links(host, adapters, seed)
        try:
            links.run()
        except BaseException as error:
            error.add_note(f"MZ_SDK_FUZZ_SEED={seed} MZ_SDK_FUZZ_CASES=1")
            raise
        seen |= links.seen
    if CASES >= ENOUGH:
        # `failed` takes a frame of 8 MiB, which sdk-core/core/tests/link.rs sends.
        expected = {field.name for field in host.LinkOutput.DESCRIPTOR.oneofs_by_name["output"].fields}
        assert seen == expected - {"failed"}


def corpus(native: Any) -> dict[str, list[Any]]:
    """Valid requests to each stateless function, and artifacts to open."""
    applications = [shop(), app_pb.Application.FromString(application())]
    logical = [ParseDict(data, Rules()) for data in RULES["valid"].values()]
    plans = []
    for case in cases():
        machine, steps = case.values
        state = None
        for step in steps:
            event = {name: value for name, value in step.items() if name not in ("gives", "error")}
            plans.append(dict(machine=machine, state=state, event=event))
            state = json.loads(native.plan(json.dumps(plans[-1]).encode())).get("state", state)
    return dict(build=applications, open=applications, expand=[described()], rules=logical, plan=plans)


def damaged_requests(host: Any, native: Any) -> Iterator[tuple[int, str, bytes]]:
    """Each case damages one request to every function, in its bytes or in its structure."""
    artifact = encode_application(shop())
    requests = corpus(native)
    for seed in seeds():
        rng = random.Random(seed)
        for name, valid in requests.items():
            request, whole = deepcopy(rng.choice(valid)), rng.random() < 0.7
            if name == "plan":
                # The state is trusted, so only the event changes shape.
                if whole:
                    request["event"] = reshape_json(rng, request["event"])
                data = json.dumps(request).encode()
            else:
                if whole:
                    reshape(rng, request)
                data = request.SerializeToString(deterministic=True)
            if name == "rules":
                data = host.RuleRequest(artifact=artifact, rules=data).SerializeToString()
            yield seed, name, data if whole else mutate(rng, data)


def check_result(host: Any, adapter: Any, name: str, raw: bytes) -> bool:
    """Whether the request was accepted. An answer is a result or an error, and never both or neither."""
    if name == "plan":
        reply = json.loads(raw)
        assert set(reply) in ({"error"}, {"state", "next"})
        return "error" not in reply
    if name == "rules":
        result = host.RuleResult.FromString(raw)
        assert result.WhichOneof("result")
        return result.HasField("rules")
    result = host.BuildResult.FromString(raw)
    if result.error:
        assert not result.artifact and not result.fingerprint
        return False
    assert result.fingerprint
    # The builder accepts what it wrote and leaves it alone, and a session opens on it.
    assert adapter.build(result.artifact) == raw
    session, _ = adapter.open(result.artifact)
    assert session
    adapter.close(session)
    return True


def test_damaged_requests(host, adapters):
    native = adapters[0]
    accepted: dict[str, set[bool]] = {}
    for seed, name, data in damaged_requests(host, native):
        able = [adapter for adapter in adapters if hasattr(adapter, name)]
        try:
            if name == "open":
                opened = [adapter.open(data) for adapter in able]
                outputs = [output for _, output in opened]
                refused = host.Output.FromString(outputs[0]).HasField("closed")
                assert all(bool(session) != refused for session, _ in opened)
                for adapter, (session, _) in zip(able, opened, strict=True):
                    if session:
                        adapter.close(session)
            else:
                outputs = [getattr(adapter, name)(data) for adapter in able]
                accepted.setdefault(name, set()).add(check_result(host, native, name, outputs[0]))
            assert all(output == outputs[0] for output in outputs)
        except BaseException as error:
            error.add_note(f"{name} with MZ_SDK_FUZZ_SEED={seed} MZ_SDK_FUZZ_CASES=1")
            raise
    if CASES >= ENOUGH:
        assert accepted == {name: {True, False} for name in STATELESS}


def test_native_sessions_are_independent_and_can_change_threads(host):
    """The C ABI allows both. ctypes releases the GIL, so calls on different sessions do overlap."""
    artifact, workers = application(), 8
    walks = [Walk(host, [Native(NATIVE)], artifact, seed) for seed in range(workers)]
    for walk in walks:
        walk.run()
    ready = threading.Barrier(workers)

    def own_session(walk: Walk) -> None:
        native = Native(NATIVE)
        ready.wait()
        for _ in range(20):
            session, output = native.open(artifact)
            assert output == walk.opened
            replay(lambda data, session=session: native.step(session, data), walk.log)
            native.close(session)

    with ThreadPoolExecutor(workers) as pool:
        list(pool.map(own_session, walks))

    with ThreadPoolExecutor(1) as one, ThreadPoolExecutor(1) as two:
        for walk in walks:
            native = Native(NATIVE)
            session, _ = native.open(artifact)
            threads = [one, two]

            def step(data: bytes, native=native, session=session, threads=threads) -> bytes:
                threads.reverse()
                return threads[0].submit(native.step, session, data).result()

            replay(step, walk.log)
            two.submit(native.close, session).result()


def test_one_of_many_racing_completions_wins(host):
    """Python threads can share a session of the extension. The core still takes each completion once."""
    session, _ = _native.open(application())
    assert session
    workers = 8
    ready = threading.Barrier(workers)
    with ThreadPoolExecutor(workers) as pool:
        for epoch in range(1, 101):
            invoke = pb.Invoke(owner="total:A", fn="total", args='{"zone":"West"}')
            frame = pb.Frame(assignment=pb.AssignmentId(slot=1, epoch=epoch), invoke=invoke)
            run = host.Output.FromString(session.step(host.Input(frame=frame.SerializeToString()).SerializeToString()))
            complete = host.Input(complete=dict(token=run.run.token, result="4")).SerializeToString()

            def race(_: int, data: bytes = complete) -> str:
                ready.wait()
                return host.Output.FromString(session.step(data)).WhichOneof("transfer")

            assert sorted(pool.map(race, range(workers))) == ["idle"] + ["rejected"] * (workers - 1)
    session.close()


def test_a_closed_session_of_the_extension_is_safe_to_use():
    session, _ = _native.open(application())
    assert session
    session.close()
    session.close()
    for data in (b"", b"\xff"):
        with pytest.raises(RuntimeError, match="closed"):
            session.step(data)


def record(path: Path) -> None:
    """Write every call as the first letter of its name, two lengths, the input and the expected output."""
    native, artifact = Native(NATIVE), application()

    with path.open("wb") as out:

        def write(name: str, data: bytes, output: bytes) -> None:
            out.write(struct.pack("<cII", name[0].encode(), len(data), len(output)) + data + output)

        for _, name, data in damaged_requests(host_pb2, native):
            if name == "open":
                session, output = native.open(data)
                native.close(session)
                write("open", data, output)
                write("close", b"", b"")
            else:
                write(name, data, getattr(native, name)(data))
        for seed in seeds():
            walk = Walk(host_pb2, [native], artifact, seed)
            walk.run()
            write("open", artifact, walk.opened)
            for data, output in walk.log:
                write("step", data, output)
            write("close", b"", b"")
        for seed in range(SEED, SEED + CASES // 10):
            links = Links(host_pb2, [native], seed)
            links.run()
            write("link", b"", b"")
            for data, output in links.log:
                write("take", data, output)
            write("drop", b"", b"")
    native._release()


if __name__ == "__main__":
    record(Path(sys.argv[1]))
