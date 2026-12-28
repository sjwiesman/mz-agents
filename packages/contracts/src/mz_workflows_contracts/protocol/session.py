"""Each worker runs one invocation at a time."""

from typing import Any

from google.protobuf.message import DecodeError

from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.packet_pb2 import Packet

VERSION = 8
# The WebSocket subprotocol of a worker process, whose messages are the packets of packet.proto.
SUBPROTOCOL = "mz-workflows.process.1"
MAX_BATCH = 64
MAX_FACTS = 1 << 18
# A worker that wants no more jobs sends these bytes. The message is empty, so every encoder writes the same.
LEAVE = pb.Frame(leave=pb.Leave()).SerializeToString()


class ProtocolError(ValueError):
    pass


def unpack(message: str | bytes) -> Packet:
    """Read one message of the connection of a worker process."""
    if not isinstance(message, bytes):
        raise ProtocolError("expected a binary message")
    try:
        return Packet.FromString(message)
    except DecodeError as error:
        raise ProtocolError("malformed packet") from error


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
