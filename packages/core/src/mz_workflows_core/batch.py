"""Order the facts of one invocation and group them into bounded batches."""

from collections import deque

from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import MAX_BATCH, MAX_FACTS, ProtocolError

# Only a fact at the end of a batch asks for something.
ANSWERS = {"fetch": "values", "lookup": "found"}


def answer_kind(batch: pb.Batch) -> str | None:
    """The kind of frame that answers this batch, or None if the runtime sends nothing back."""
    return ANSWERS.get(batch.facts[-1].WhichOneof("site") or "")


class Batch:
    """The sequence number of a declaration is its ID for the rest of the invocation.

    A full batch waits in `ready` until the binding takes it.
    """

    def __init__(self):
        self.count = 0
        self.pending = pb.Batch(first=1)
        self.ready: deque[pb.Batch] = deque()

    def emit(self, fact: pb.Fact) -> int:
        if self.count >= MAX_FACTS:
            raise ProtocolError("invocation fact limit exceeded")
        if len(self.pending.facts) >= MAX_BATCH or self.pending.ByteSize() + fact.ByteSize() > 65536:
            self.flush()
        self.count += 1
        self.pending.facts.append(fact)
        return self.count

    def flush(self):
        if self.pending.facts:
            self.ready.append(self.pending)
            self.pending = pb.Batch(first=self.count + 1)

    def take(self) -> pb.Batch | None:
        return self.ready.popleft() if self.ready else None
