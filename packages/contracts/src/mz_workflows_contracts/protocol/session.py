"""Each connection carries one invocation at a time."""

from typing import Any

from google.protobuf.message import DecodeError

from mz_workflows_contracts.protocol import runtime_pb2 as pb

VERSION = 5
MAX_BATCH = 64
MAX_FACTS = 1 << 18


class ProtocolError(ValueError):
    pass


def decode(raw: str | bytes, *kinds: str, pin: pb.Frame | None = None) -> pb.Frame:
    if not isinstance(raw, bytes):
        raise ProtocolError("expected a binary frame")
    try:
        frame = pb.Frame.FromString(raw)
    except DecodeError as error:
        raise ProtocolError("malformed frame") from error
    if frame.WhichOneof("message") not in kinds:
        raise ProtocolError("unexpected message")
    if pin is not None and (frame.id != pin.id or frame.assignment != pin.assignment):
        raise ProtocolError("wrong invocation or snapshot")
    return frame


def reply(pin: pb.Frame, **payload: Any) -> bytes:
    frame = pb.Frame(id=pin.id, **payload)
    if pin.HasField("assignment"):
        frame.assignment.CopyFrom(pin.assignment)
    return frame.SerializeToString()
