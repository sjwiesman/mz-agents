"""The end of a worker process's connection that belongs to the runtime, without the socket.

A process has one WebSocket for all of its workers. Each message is a packet: the number of a worker, and a new
worker, a piece of a frame, credit or an end.

    process                          runtime
    1 open, hello            ->      Opened(1, hello)
    2 open, hello            ->      Opened(2, hello)
    1 data 64 KiB, more      ->      .
    2 data 1 KiB             ->      Arrived(2, frame)
                             <-      2 credit 1088
    1 data 22 KiB            ->      Arrived(1, frame)
    1 end                    ->      Closed(1)
                             <-      1 end

Workers must not notice each other. So nothing here waits, frames go out in pieces and in turns, and what a
worker does wrong ends only that worker. Its next frame is then an empty one, which the engine refuses. A packet
that nobody can read ends the connection, because it could be from any of them.

What arrives is bounded by credit. A worker begins a frame only while it has some, and gets back what a frame has
cost once the engine is done with it. The cost of its last frame can exceed what was left, because the engine
takes only whole frames, and a limit that stopped a worker in the middle would never end.

The runtime ends every worker exactly once, and that is the last packet for it. It answers the end of a process
in the same way. The process opens another worker in that place only then, so it cannot open and end workers
faster than the engine follows.

The other half is sdk-core/core/src/link.rs.
"""

from collections import deque
from dataclasses import dataclass, field

from mz_workflows_contracts.protocol.packet_pb2 import Cause, Data, Ended, Packet
from mz_workflows_contracts.protocol.session import ProtocolError, unpack

# The largest frame, the largest piece of one, and the largest message of the socket.
FRAME = 8 << 20
PIECE = 64 << 10
MESSAGE = PIECE + 1024
# What a worker may have on its way when it begins a frame. Each piece costs its size and OVERHEAD.
WINDOW = 1 << 20
OVERHEAD = 64
# A worker hears of credit in lumps. It never waits for less, because it has the rest.
LUMP = WINDOW // 4
# The most workers of one process that are not over.
WORKERS = 1024


@dataclass(frozen=True)
class Opened:
    worker: int
    hello: bytes


@dataclass(frozen=True)
class Arrived:
    worker: int
    frame: bytes
    # What to give back once the engine is done with it.
    cost: int


@dataclass(frozen=True)
class Closed:
    """The process has ended this worker. Everything that it had to say has arrived."""

    worker: int


type Event = Opened | Arrived | Closed


@dataclass
class Lane:
    """One worker."""

    out: deque[bytes | Ended] = field(default_factory=deque)
    # How much of the first frame has left.
    sent: int = 0
    # What it has left, and how much of that it does not know yet.
    credit: int = WINDOW
    returned: int = 0
    # The pieces of a frame that is not complete, and what they have cost.
    pieces: list[bytes] = field(default_factory=list)
    size: int = 0
    cost: int = 0
    # Nothing that it still says counts.
    deaf: bool = False
    ending: bool = False
    # Whether it is in turns.
    queued: bool = False


class Packets:
    def __init__(self):
        self.lanes: dict[int, Lane] = {}
        # The number of the newest worker. A lower one is in lanes, or it is over.
        self.last = 0
        # The workers that have something to send, each once. The first one is next.
        self.turns: deque[int] = deque()

    def receive(self, message: str | bytes) -> Event | None:
        packet = unpack(message)
        number, kind = packet.worker, packet.WhichOneof("kind")
        if kind == "open":
            if number != self.last + 1:
                raise ProtocolError("the workers are not numbered in order")
            if len(self.lanes) == WORKERS:
                raise ProtocolError("the process has too many workers")
            self.last = number
            self.lanes[number] = Lane()
            return Opened(number, packet.open)
        if not 0 < number <= self.last or kind not in ("data", "end"):
            raise ProtocolError("unexpected packet")
        # The runtime can have ended a worker while this was on its way.
        lane = self.lanes.get(number)
        if lane is None or lane.deaf:
            return None
        if kind == "data":
            return self.data(number, lane, packet.data)
        lane.deaf = True
        lane.pieces.clear()
        return Closed(number)

    def data(self, number: int, lane: Lane, data: Data) -> Arrived | None:
        begins, size = not lane.cost, len(data.piece)
        lane.size += size
        # Only the last piece can be smaller. Otherwise empty ones could go on forever.
        if (begins and lane.credit <= 0) or size > PIECE or (data.more and size < PIECE) or lane.size > FRAME:
            lane.deaf = True
            lane.pieces.clear()
            return Arrived(number, b"", 0)
        cost = size + OVERHEAD
        lane.credit -= cost
        lane.cost += cost
        lane.pieces.append(data.piece)
        if data.more:
            return None
        arrived = Arrived(number, b"".join(lane.pieces), lane.cost)
        lane.pieces.clear()
        lane.size = lane.cost = 0
        return arrived

    def ready(self, number: int):
        lane = self.lanes[number]
        if not lane.queued:
            lane.queued = True
            self.turns.append(number)

    def consumed(self, event: Arrived):
        """Give the credit for a frame back."""
        if event.cost and (lane := self.lanes.get(event.worker)) and not lane.ending:
            lane.credit += event.cost
            lane.returned += event.cost
            if lane.returned >= LUMP:
                self.ready(event.worker)

    def send(self, number: int, frame: bytes):
        if (lane := self.lanes.get(number)) and not lane.ending:
            lane.out.append(frame)
            self.ready(number)

    def end(self, number: int, cause: Cause = Cause.CAUSE_UNSPECIFIED, reason: str = ""):
        """End a worker after the frames that it already has. A second end changes nothing."""
        if (lane := self.lanes.get(number)) and not lane.ending:
            lane.ending = lane.deaf = True
            lane.pieces.clear()
            lane.out.append(Ended(cause=cause, reason=reason[:200]))
            self.ready(number)

    def waits(self, number: int) -> bool:
        """Whether something for this worker has not left yet."""
        return number in self.lanes and bool(self.lanes[number].out)

    def next(self) -> tuple[int, bytes] | None:
        """A worker and its next message for the socket. All that have something to send take turns."""
        if not self.turns:
            return None
        number = self.turns.popleft()
        lane = self.lanes[number]
        packet = Packet(worker=number)
        if lane.returned >= LUMP:
            # A worker that waits for credit can have nothing better to do.
            packet.credit, lane.returned = lane.returned, 0
        elif isinstance(first := lane.out[0], Ended):
            packet.end.CopyFrom(first)
            del self.lanes[number]
            return number, packet.SerializeToString()
        else:
            end = lane.sent + PIECE
            packet.data.piece = first[lane.sent : end]
            packet.data.more = end < len(first)
            lane.sent = end if packet.data.more else 0
            if not packet.data.more:
                lane.out.popleft()
        lane.queued = bool(lane.out)
        if lane.out:
            self.turns.append(number)
        return number, packet.SerializeToString()
