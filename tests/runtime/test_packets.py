"""Both ends of the connection of a worker process, without a socket.

One end is the Rust core, which every SDK embeds, and the other one belongs to the runtime. Neither has a copy of
the other's limits to check itself against, so most tests here let the two talk.
"""

import random
from collections import defaultdict, deque
from hashlib import sha256
from pathlib import Path
from typing import Any

import pytest

from mz_workflows_contracts.protocol.packet_pb2 import Cause, Data, Ended, Packet
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_host import host_pb2 as pb
from mz_workflows_host._native import Link
from mz_workflows_runtime import packets
from mz_workflows_runtime.packets import (
    FRAME,
    MESSAGE,
    OVERHEAD,
    PIECE,
    WINDOW,
    WORKERS,
    Arrived,
    Closed,
    Opened,
    Packets,
)


class Process:
    """The end of the SDKs."""

    def __init__(self):
        self.link = Link()

    def step(self, **given) -> pb.LinkOutput:
        return pb.LinkOutput.FromString(self.link.step(pb.LinkInput(**given).SerializeToString()))

    def open(self, hello: bytes = b"hello") -> int:
        return self.step(open=hello).opened

    def send(self, worker: int, frame: bytes) -> pb.LinkOutput:
        return self.step(send=pb.Carried(worker=worker, frame=frame))

    def next(self) -> pb.Message | None:
        output = self.step(next=pb.Next())
        return output.message if output.HasField("message") else None

    def drain(self) -> list[Packet]:
        messages = iter(self.next, None)
        return [Packet.FromString(message.data) for message in messages]


def drain(runtime: Packets) -> list[Packet]:
    return [Packet.FromString(message) for _, message in iter(runtime.next, None)]


def packet(worker: int, **kind) -> bytes:
    return Packet(worker=worker, **kind).SerializeToString()


def opened(*workers: int) -> Packets:
    runtime = Packets()
    for worker in workers:
        assert runtime.receive(packet(worker, open=b"hello")) == Opened(worker, b"hello")
    return runtime


def brief(frame: bytes) -> tuple[int, str]:
    """What identifies a frame. In CI pytest explains a failure in full, and never finishes with megabytes."""
    return len(frame), sha256(frame).hexdigest()


def converse(seed: int, runtime: Packets):
    """Two ends talk at random, over two pipes that hold messages for any time."""
    rng = random.Random(seed)
    process = Process()
    up: deque[bytes] = deque()
    down: deque[bytes] = deque()
    said, heard = defaultdict(list), defaultdict(list)
    told, got = defaultdict(list), defaultdict(list)
    taken: deque[Arrived | Closed] = deque()
    ended: set[int] = set()
    over: dict[int, pb.Over] = {}
    causes: dict[int, Cause] = {}
    workers = 0

    def frame() -> bytes:
        size = rng.choice([0, 1, 100, PIECE - 1, PIECE, PIECE + 1, 3 * PIECE, WINDOW + PIECE])
        return rng.randbytes(8) * (size // 8) + rng.randbytes(size % 8)

    def act(name: str):
        nonlocal workers
        live = [n for n in range(1, workers + 1) if n not in ended and n not in over]
        match name:
            case "open" if len(live) < 5:
                workers += 1
                assert process.open(b"hello %d" % workers) == workers
            case "say" if live:
                worker, data = rng.choice(live), frame()
                process.send(worker, data)
                said[worker].append(brief(data))
            case "leave" if live:
                worker = rng.choice(live)
                process.step(end=worker)
                ended.add(worker)
            case "up" if message := process.next():
                assert len(message.data) <= MESSAGE
                up.append(message.data)
            case "arrive" if up:
                event = runtime.receive(up.popleft())
                if isinstance(event, Opened):
                    assert event.hello == b"hello %d" % event.worker
                elif event:
                    taken.append(event)
            case "consume" if taken:
                event = taken.popleft()
                if isinstance(event, Closed):
                    causes.setdefault(event.worker, Cause.CAUSE_UNSPECIFIED)
                    runtime.end(event.worker)
                else:
                    assert event.cost, "a correct process breaks no limit"
                    heard[event.worker].append(brief(event.frame))
                    runtime.consumed(event)
            case "tell" if runtime.lanes:
                worker, data = rng.choice(list(runtime.lanes)), frame()
                if not runtime.lanes[worker].ending:
                    told[worker].append(brief(data))
                runtime.send(worker, data)
            case "dismiss" if runtime.lanes:
                worker = rng.choice(list(runtime.lanes))
                causes.setdefault(worker, Cause.CAUSE_EXPIRED)
                runtime.end(worker, Cause.CAUSE_EXPIRED, "too slow")
            case "down" if following := runtime.next():
                _, message = following
                assert len(message) <= MESSAGE
                down.append(message)
            case "hear" if down:
                output = process.step(received=down.popleft())
                if output.HasField("frame"):
                    got[output.frame.worker].append(brief(output.frame.frame))
                elif output.HasField("over"):
                    over[output.over.worker] = output.over
                else:
                    assert output.HasField("quiet")

    names = ["open", "say", "leave", "up", "arrive", "consume", "tell", "dismiss", "down", "hear"]
    weights = [2, 6, 1, 20, 20, 12, 4, 0.3, 12, 12]
    for name in rng.choices(names, weights, k=3000):
        act(name)
    for _ in range(3000):
        for name in ("up", "arrive", "consume", "down", "hear"):
            act(name)
    assert not up and not down and not taken and not process.drain() and not drain(runtime)
    assert workers > 5
    for worker in range(1, workers + 1):
        assert heard[worker] == said[worker][: len(heard[worker])]
        assert got[worker] == told[worker][: len(got[worker])]
        if causes.get(worker) != Cause.CAUSE_EXPIRED:
            assert heard[worker] == said[worker], "the runtime missed something"
        if worker not in ended:
            assert got[worker] == told[worker], "the worker missed something"
    assert {n: o.cause for n, o in over.items()} == causes
    assert ended <= over.keys() and not runtime.lanes.keys() & over.keys()


@pytest.mark.parametrize("seed", range(30))
def test_every_frame_arrives_whole_and_in_order(seed):
    converse(seed, Packets())


def interrupt(runtime: Packets):
    """A short frame gets its turn while two workers send long ones."""
    process = Process()
    for worker in (1, 2, 3):
        runtime.receive(packet(worker, open=b"hello"))
    for _ in range(3):
        process.open()
    process.drain()
    for end in (process, runtime):
        end.send(1, bytes(FRAME))
        end.send(3, bytes(3 * PIECE))
    first, second = process.next(), runtime.next()
    assert first and second
    # Three workers have something to send, so each has a turn among the next three.
    process.send(2, b"short")
    runtime.send(2, b"short")
    assert 2 in [Packet.FromString(m.data).worker for _ in range(3) if (m := process.next())]
    assert 2 in [m[0] for _ in range(3) if (m := runtime.next())]


def test_a_long_frame_holds_nobody_up():
    interrupt(Packets())


@pytest.mark.parametrize(
    ("old", "new"),
    [
        pytest.param("(begins and lane.credit <= 0)", "lane.credit <= 0", id="a limit that stops within a frame"),
        pytest.param("            lane.credit += event.cost\n", "", id="credit that the runtime forgets"),
        pytest.param("            lane.returned += event.cost\n", "", id="credit that never returns"),
        pytest.param("end = lane.sent + PIECE", "end = len(first)", id="frames that are not cut"),
        pytest.param(
            "self.turns.append(number)\n        return", "self.turns.appendleft(number)\n        return", id="turns"
        ),
        pytest.param("lane.out.append(Ended(", "lane.out.appendleft(Ended(", id="an end that overtakes a frame"),
        pytest.param("            del self.lanes[number]\n", "", id="a worker that is never over"),
        pytest.param("lane.pieces.clear()\n        lane.size", "lane.size", id="pieces of the frame before"),
    ],
)
def test_a_planted_bug_does_not_stay_hidden(old, new):
    """A test that no bug can break proves nothing."""
    source = Path(packets.__file__).read_text()
    assert source.count(old) == 1
    space = {"__name__": packets.__name__}
    exec(compile(source.replace(old, new), packets.__file__, "exec"), space)
    space.update({kind.__name__: kind for kind in (Opened, Arrived, Closed)})
    broken: Any = space["Packets"]
    with pytest.raises((AssertionError, KeyError, IndexError)):
        interrupt(broken())
        for seed in range(30):
            converse(seed, broken())


def test_a_worker_without_credit_waits_alone():
    process = Process()
    process.open()
    process.open()
    process.drain()
    big = bytes(WINDOW)
    for _ in range(3):
        process.send(1, big)
    # One frame may exceed the limit. The next one does not begin.
    sent = process.drain()
    assert b"".join(p.data.piece for p in sent) == big
    process.send(2, b"free")
    assert [p.worker for p in process.drain()] == [2]
    process.step(received=packet(1, credit=WINDOW + 16 * OVERHEAD))
    assert b"".join(p.data.piece for p in process.drain()) == big


def test_the_runtime_enforces_what_the_core_keeps_to():
    def flood(runtime: Packets) -> list:
        full = packet(1, data=Data(piece=bytes(PIECE)))
        return [e for _ in range(WINDOW // PIECE + 1) if (e := runtime.receive(full))]

    runtime = opened(1, 2)
    events = flood(runtime)
    assert events[-1] == Arrived(1, b"", 0) and all(event.frame for event in events[:-1])
    # Nothing that it still says counts, and its neighbor goes on.
    assert runtime.receive(packet(1, data=Data(piece=b"x"))) is None
    assert runtime.receive(packet(2, data=Data(piece=b"x"))) == Arrived(2, b"x", 1 + OVERHEAD)
    for piece in (Data(piece=bytes(PIECE + 1)), Data(piece=b"x", more=True)):
        assert opened(1).receive(packet(1, data=piece)) == Arrived(1, b"", 0)

    runtime = opened(1)
    pieces = [runtime.receive(packet(1, data=Data(piece=bytes(PIECE), more=True))) for _ in range(FRAME // PIECE + 1)]
    assert pieces == [None] * (FRAME // PIECE) + [Arrived(1, b"", 0)]


@pytest.mark.parametrize(
    "message",
    [
        "text",
        b"\xff\xff",
        b"",
        packet(1),
        packet(0, end=Ended()),
        packet(3, data=Data(piece=b"x")),
        packet(1, open=b"again"),
        packet(4, open=b"a gap"),
        packet(1, credit=5),
    ],
)
def test_a_packet_from_nobody_ends_the_connection(message):
    with pytest.raises(ProtocolError):
        opened(1, 2).receive(message)


def test_a_process_has_a_limited_number_of_workers():
    runtime, process = opened(*range(1, WORKERS + 1)), Process()
    with pytest.raises(ProtocolError):
        runtime.receive(packet(WORKERS + 1, open=b"hello"))
    # The place is free as soon as the end is on its way.
    runtime.end(7)
    runtime.next()
    assert runtime.receive(packet(WORKERS + 1, open=b"hello"))
    for _ in range(WORKERS):
        process.open()
    assert process.step(open=b"hello").broken == process.step(next=pb.Next()).broken == "a process has too many workers"


def test_the_core_refuses_what_it_cannot_carry():
    process = Process()
    process.open()
    process.drain()
    assert process.send(1, bytes(FRAME + 1)).failed == 1
    full = packet(1, data=Data(piece=bytes(PIECE), more=True))
    outputs = [process.step(received=full) for _ in range(FRAME // PIECE + 1)]
    assert outputs[-1].failed == 1 and all(output.HasField("quiet") for output in outputs[:-1])
    # The host ends the worker, and only the answer of the runtime makes room for another one.
    process.step(end=1)
    assert process.drain() == [Packet(worker=1, end=Ended())]
    reply = Ended(cause=Cause.CAUSE_FAILED, reason="why")
    assert process.step(received=packet(1, end=reply)).over == pb.Over(
        worker=1, cause=pb.Over.CAUSE_FAILED, reason="why"
    )
    assert process.step(received=packet(1, end=reply)).broken


def test_credit_returns_in_lumps():
    runtime = opened(1)
    frame = packet(1, data=Data(piece=bytes(1000)))
    returned = []
    for _ in range(3 * WINDOW // (1000 + OVERHEAD)):
        event = runtime.receive(frame)
        assert isinstance(event, Arrived) and event.cost, "the worker ran out of credit"
        runtime.consumed(event)
        while following := runtime.next():
            returned.append(Packet.FromString(following[1]).credit)
    assert 11 <= len(returned) <= 12 and min(returned) >= WINDOW // 4
