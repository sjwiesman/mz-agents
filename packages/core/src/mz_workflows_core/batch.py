"""Order the facts of one invocation and group them into bounded batches."""

from collections.abc import Callable

from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import MAX_BATCH, MAX_FACTS, ProtocolError


class Batch:
    """The sequence number of a declaration is its ID for the rest of the invocation."""

    def __init__(self, send: Callable[[pb.Batch], pb.Frame | None]):
        self.send = send
        self.count = 0
        self.pending = pb.Batch(first=1)

    def emit(self, fact: pb.Fact) -> int:
        if self.count >= MAX_FACTS:
            raise ProtocolError("invocation fact limit exceeded")
        if len(self.pending.facts) >= MAX_BATCH or self.pending.ByteSize() + fact.ByteSize() > 65536:
            self.flush()
        self.count += 1
        self.pending.facts.append(fact)
        return self.count

    def flush(self) -> pb.Frame | None:
        if not self.pending.facts:
            return None
        batch, self.pending = self.pending, pb.Batch(first=self.count + 1)
        return self.send(batch)

    def ask(self, fact: pb.Fact) -> pb.Frame:
        self.emit(fact)
        answer = self.flush()
        if answer is None:
            raise ProtocolError("missing lookup response")
        return answer
