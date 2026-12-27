"""A message that is well formed and wrong, as a buggy or hostile worker could send it."""

from collections.abc import Callable, Iterator
from typing import Any

from google.protobuf.message import Message

from mz_workflows_contracts.protocol import runtime_pb2 as pb

type Change = Callable[[], None]


def other(value: Any) -> list[Any]:
    match value:
        case bool():
            return [not value]
        case int():
            return [0, value + 1, 1 << 31]
        case str():
            return ["", value + "x", "root", value + "\0", "1e+300"]
        case _:
            return [b"", b"null", b"{", b"\xff"]


def changes(message: Message) -> Iterator[Change]:
    """Every way to change one field of this message or of a message in it."""
    for field, value in message.ListFields():
        name = field.name
        yield lambda name=name: message.ClearField(name)
        if field.is_repeated:
            yield lambda value=value: value.extend(list(value))
            yield lambda value=value: value.pop()
            if field.message_type:
                for item in value:
                    yield from changes(item)
            else:
                for i, item in enumerate(value):
                    for less in other(item):
                        yield lambda value=value, i=i, less=less: value.__setitem__(i, less)
        elif field.message_type:
            yield from changes(value)
        else:
            for less in other(value):
                yield lambda name=name, less=less: setattr(message, name, less)


def corrupt(data: bytes, choice: int) -> bytes:
    frame = pb.Frame.FromString(data)
    ways = list(changes(frame))
    if ways:
        # The stride spreads neighboring choices over the message.
        ways[choice * 7919 % len(ways)]()
    try:
        return frame.SerializeToString()
    except ValueError:
        return data
