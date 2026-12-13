"""Each connection carries one invocation at a time."""

from typing import Any

from mz_workflows.protocol import runtime_pb2 as pb


class ProtocolError(ValueError):
    pass


def decode(raw: str | bytes, *kinds: str, pin: pb.Frame | None = None) -> pb.Frame:
    if not isinstance(raw, bytes):
        raise ProtocolError("expected a binary frame")
    frame = pb.Frame.FromString(raw)
    if frame.WhichOneof("message") not in kinds:
        raise ProtocolError("unexpected message")
    if pin is not None and (frame.id != pin.id or frame.read_at != pin.read_at):
        raise ProtocolError("wrong invocation or snapshot")
    return frame


def reply(pin: pb.Frame, **payload: Any) -> bytes:
    return pb.Frame(id=pin.id, read_at=pin.read_at, **payload).SerializeToString()
