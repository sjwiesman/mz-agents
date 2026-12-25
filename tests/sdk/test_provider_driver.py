"""How the worker carries out a command of the core: native values in, one neutral event out."""

import asyncio
from datetime import timedelta
from typing import Annotated, Any

import pytest
from pydantic import AfterValidator, BaseModel

from mz_workflows import ActionCtx, App, EffectFailed, Measured, ObservationFailed, Retryable
from mz_workflows.sdk import worker
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError

PIN = pb.AssignmentId(slot=1, epoch=3)


class Load(BaseModel):
    id: str
    goods: str


def carrier() -> tuple[App, list[Any]]:
    app, seen = App("carrier"), []

    @app.action(key="id")
    async def book(ctx: ActionCtx, load: Load) -> Measured[int]:
        seen.append(("apply", ctx, load.goods))
        return Measured(1, 0)

    @book.update
    async def change(receipt: int, load: Load) -> int:
        seen.append(("update", receipt, load.goods))
        return receipt + 1

    @book.undo
    async def cancel(ctx: ActionCtx, receipt: int) -> None:
        seen.append(("undo", ctx, receipt))

    @book.lookup(every=timedelta(seconds=1))
    async def find(ctx: ActionCtx, load: Load) -> Measured[int]:
        seen.append(("lookup", ctx, load.goods))
        return Measured(1, 5)

    @app.observable()
    async def rate(currency: str, day: int) -> int:
        seen.append(("observe", currency, day))
        return 120

    return app, seen


class Socket:
    """Stands in for the connection of a worker. The runtime sends these frames and hangs up."""

    def __init__(self, frames: list[pb.Frame]):
        self.frames, self.sent = frames, []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return None

    async def __aiter__(self):
        for frame in self.frames:
            yield frame.SerializeToString()

    async def send(self, raw: bytes):
        self.sent.append(pb.Frame.FromString(raw))


def test_a_worker_answers_each_request_with_its_own_handler(monkeypatch):
    app, seen = carrier()
    first = '{"goods":"a","id":"a"}'
    changed = '{"goods":"b","id":"a"}'
    terms = {"action": "book", "operation": "op", "owner": "ship:a", "key": "a"}
    socket = Socket(
        [
            pb.Frame(id="1", assignment=PIN, act=pb.Act(**terms, target=first)),
            pb.Frame(id="2", assignment=PIN, act=pb.Act(**terms, target=changed, previous=first, receipt="1")),
            pb.Frame(id="3", assignment=PIN, act=pb.Act(**terms, previous=changed, receipt="2")),
            pb.Frame(id="4", assignment=PIN, inquire=pb.Act(**terms, target=changed, previous=first, receipt="1")),
            pb.Frame(id="5", assignment=PIN, observe=pb.Observe(query=pb.Query(name="rate", args='["EUR",7]'))),
        ]
    )
    monkeypatch.setattr(worker, "connect", lambda url, **options: socket)
    asyncio.run(worker.serve(app, "ws://test"))

    ctx = ActionCtx("op", "ship:a", "a")
    assert seen == [
        ("apply", ctx, "a"),
        ("update", 1, "b"),
        ("undo", ctx, 2),
        ("lookup", ctx, "b"),
        ("observe", "EUR", 7),
    ]
    hello, *replies = socket.sent
    assert hello.hello.manifest == app.fingerprint
    outcomes = [
        pb.Outcome(result="1", usage=0),
        pb.Outcome(result="2"),
        pb.Outcome(result="null"),
        pb.Outcome(result="1"),
        pb.Outcome(result="120"),
    ]
    assert replies == [
        pb.Frame(id=str(number), assignment=PIN, outcome=outcome) for number, outcome in enumerate(outcomes, 1)
    ]


def test_a_worker_rejects_the_wrong_key_before_running_any_handler(monkeypatch):
    app, seen = carrier()
    act = pb.Act(action="book", key="b", target='{"goods":"a","id":"a"}')
    socket = Socket([pb.Frame(id="1", assignment=PIN, act=act)])
    monkeypatch.setattr(worker, "connect", lambda url, **options: socket)
    with pytest.raises(ProtocolError, match="key"):
        asyncio.run(worker.serve(app, "ws://test"))
    assert not seen


def test_a_worker_starts_its_observables_before_it_connects(monkeypatch):
    app, seen = App("starts"), []

    @app.observable(start=lambda: seen.append("first"))
    async def first(key: str) -> str:
        return key

    @app.observable(start=lambda: seen.append("second"))
    async def second(key: str) -> str:
        return key

    def connect(url, **options):
        seen.append("connect")
        return Socket([])

    monkeypatch.setattr(worker, "connect", connect)
    assert app.build_artifact()
    assert not seen
    asyncio.run(worker.serve(app, "ws://test"))
    assert seen == ["first", "second", "connect"]


def test_a_failed_start_ends_the_worker_before_it_connects(monkeypatch):
    app, connected = App("starts"), []

    def start() -> None:
        raise RuntimeError("no credential")

    @app.observable(start=start)
    async def ask(key: str) -> str:
        return key

    monkeypatch.setattr(worker, "connect", lambda url, **options: connected.append(url))
    with pytest.raises(RuntimeError, match="no credential"):
        asyncio.run(worker.serve(app, "ws://test"))
    assert not connected


def test_a_start_hook_stays_out_of_the_artifact():
    def fingerprint(start) -> str:
        app = App("starts")

        @app.observable(start=start)
        async def ask(key: str) -> str:
            return key

        return app.fingerprint

    assert fingerprint(lambda: None) == fingerprint(None)


async def begin() -> None: ...


@pytest.mark.parametrize("start", [begin, "begin"])
def test_a_start_hook_is_a_synchronous_function(start):
    with pytest.raises(ValueError, match="synchronous"):
        App("starts").observable(start=start)


def ends(says: Any, *, observe: bool = False) -> pb.Outcome:
    """Run a handler that raises or returns this, and give what the runtime would hear."""
    app = App("ends")

    async def handler(key: str) -> int:
        if isinstance(says, BaseException):
            raise says
        return says

    if observe:
        app.observable()(handler)
        frame = pb.Frame(observe=pb.Observe(query=pb.Query(name="handler", args='["a"]')))
    else:
        app.action(key="self")(handler)
        frame = pb.Frame(act=pb.Act(action="handler", target='"a"'))
    return asyncio.run(worker.perform(app, frame))


class Full(EffectFailed):
    """Handlers can raise their own kinds of the errors of the SDK."""


@pytest.mark.parametrize(
    ("says", "observe", "expected"),
    [
        (Full("full"), False, pb.Outcome(refusal="full")),
        (Full("full"), True, pb.Outcome(unknown="the provider failed")),
        (ObservationFailed("none"), True, pb.Outcome(refusal="none")),
        (ObservationFailed("none"), False, pb.Outcome(unknown="the provider failed")),
        (Retryable("busy"), False, pb.Outcome(retryable="busy")),
        (TimeoutError("secret"), False, pb.Outcome(unknown="no answer within 10 seconds")),
        (ConnectionError("secret"), False, pb.Outcome(unknown="the provider failed")),
        (Measured("x", 3), False, pb.Outcome(unknown="the receipt was invalid", usage=3)),
    ],
)
def test_native_ends_become_events(says, observe, expected):
    assert ends(says, observe=observe) == expected


def test_an_invalid_observation_stops_the_worker():
    with pytest.raises(ProtocolError, match="observation was invalid"):
        ends("x", observe=True)


BAD_UNITS: list[Any] = [-1, True, 1.5, 10**15 + 1, None]


@pytest.mark.parametrize("units", BAD_UNITS)
def test_an_observation_with_an_invalid_usage_stops_the_worker(units):
    with pytest.raises(ProtocolError, match="expected a usage"):
        ends(Measured(1, units), observe=True)


def reject(value: int) -> int:
    raise TypeError("secret")


def test_a_worker_outlives_unusable_answers_to_writes(monkeypatch):
    app, units = App("unusable"), [*BAD_UNITS, 7]

    @app.action(key="self")
    async def spend(i: int) -> Measured[int]:
        return Measured(1, units[i])

    @spend.lookup()
    async def find(i: int) -> Measured[int]:
        return Measured(1, units[i])

    @app.action(key="self")
    async def picky(i: int) -> Annotated[int, AfterValidator(reject)]:
        return i

    @app.action(key="self")
    async def opaque(i: int) -> Any:
        return object()

    asked = [
        pb.Frame(act=pb.Act(action="picky", target="0", key="0")),
        pb.Frame(act=pb.Act(action="opaque", target="0", key="0")),
        *(pb.Frame(inquire=pb.Act(action="spend", target=str(i), key=str(i))) for i in range(len(BAD_UNITS))),
        *(pb.Frame(act=pb.Act(action="spend", target=str(i), key=str(i))) for i in range(len(units))),
    ]
    for number, frame in enumerate(asked):
        frame.id = str(number)
        frame.assignment.CopyFrom(PIN)
    socket = Socket(asked)
    monkeypatch.setattr(worker, "connect", lambda url, **options: socket)
    asyncio.run(worker.serve(app, "ws://test"))

    outcomes = [
        *[pb.Outcome(unknown="the receipt was invalid")] * 2,
        *[pb.Outcome(result="1")] * len(BAD_UNITS),
        *[pb.Outcome(unknown="the usage was invalid")] * len(BAD_UNITS),
        pb.Outcome(result="1", usage=7),
    ]
    assert socket.sent[1:] == [
        pb.Frame(id=str(number), assignment=PIN, outcome=outcome) for number, outcome in enumerate(outcomes)
    ]


def test_a_cancelled_worker_reports_nothing():
    with pytest.raises(asyncio.CancelledError):
        ends(asyncio.CancelledError())
