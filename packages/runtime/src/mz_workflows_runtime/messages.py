"""What the engine and its shards tell each other.

The engine decides about cuts, and it alone writes to the dataflow. A shard has some of the connections, and does
everything for the jobs of their workers. Messages between two of them arrive in the order they were sent, at any
time after that. Nobody waits for an answer.

    a worker says hello       Joining      ->   the engine gives it a slot
                              <-           Admitted, or Rejected
    workers have answered     Answers        ->   a fence, and then the first cut that covers it
                              <-           Taken: the cut has these replies
    the outputs are read      Finished     ->   the engine knows which jobs are still open
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from mz_workflows_contracts.protocol.packet_pb2 import Cause

from .inputs import AssignmentId, Greeting, Slot, WorkerEvent


@dataclass(frozen=True)
class Joining:
    shard: int
    process: int
    greeting: Greeting


@dataclass(frozen=True)
class Withdrawn:
    """This worker is gone, and may not have a slot yet."""

    shard: int
    peer: int


@dataclass(frozen=True)
class Answers:
    """Replies, with the facts that belong to them. The engine does not look inside the rows."""

    shard: int
    # These slots get no more jobs. That needs no fence.
    closed: Sequence[Slot]
    # As Server.pack returns them. They count only at the time of the cut that takes them.
    rows: Any
    # Completed runs, with the number of their facts. The engine numbers those of a cut across all shards.
    finishes: Sequence[tuple[AssignmentId, int]]
    # How many jobs end with this.
    ended: int
    # What happened to workers, for introspection. Both stay empty if nobody publishes that.
    notes: Sequence[tuple[int, int | None, str | None, str]] = ()
    events: Sequence[WorkerEvent] = ()

    @property
    def fenced(self) -> bool:
        return bool(self.ended or self.rows)


@dataclass(frozen=True)
class Finished:
    """The shard has read everything through this time."""

    shard: int
    time: int
    started: int
    # The start of its oldest open job.
    oldest: int | None
    slots: int


@dataclass(frozen=True)
class Learned:
    """A build that workers can have from now on."""

    fingerprint: str
    artifact: bytes


@dataclass(frozen=True)
class Admitted:
    peer: int
    slot: Slot


@dataclass(frozen=True)
class Rejected:
    peer: int
    cause: Cause
    reason: str


@dataclass(frozen=True)
class Taken:
    """A cut was committed with the next closed slots and the next batches of this shard."""

    time: int
    closed: int
    batches: int


type Message = Joining | Withdrawn | Answers | Finished | Learned | Admitted | Rejected | Taken
