"""A message that is well formed and wrong, as a buggy or hostile worker could send it."""

from collections.abc import Callable, Iterator
from typing import Any

from google.protobuf.message import Message

from mz_workflows_contracts.protocol import runtime_pb2 as pb

# Where the change is and what it does, and how to make it.
type Change = tuple[str, Callable[[], None]]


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


def changes(message: Message, path: str = "") -> Iterator[Change]:
    """Every way to change one field of this message or of a message in it. A saved schedule relies on the order."""
    for field, value in message.ListFields():
        name, at = field.name, f"{path}{field.name}"
        yield f"{at} cleared", lambda name=name: message.ClearField(name)
        if field.is_repeated:
            yield f"{at} doubled", lambda value=value: value.extend(list(value))
            yield f"{at} shortened", lambda value=value: value.pop()
            if field.message_type:
                for item in value:
                    yield from changes(item, f"{at}.")
            else:
                for i, item in enumerate(value):
                    for n, less in enumerate(other(item)):
                        yield f"{at} replaced {n}", lambda value=value, i=i, less=less: value.__setitem__(i, less)
        elif field.message_type:
            yield from changes(value, f"{at}.")
        else:
            for n, less in enumerate(other(value)):
                yield f"{at} replaced {n}", lambda name=name, less=less: setattr(message, name, less)


# The stride spreads neighboring choices over the message.
STRIDE = 7919


def corrupt(data: bytes, choice: int) -> tuple[bytes, str]:
    """Return the message with one change, and the name of the change."""
    frame = pb.Frame.FromString(data)
    ways = list(changes(frame))
    label = "nothing to change"
    if ways:
        label, change = ways[choice * STRIDE % len(ways)]
        change()
    try:
        return frame.SerializeToString(), label
    except ValueError:
        return data, label


def choices(data: bytes) -> dict[str, int]:
    """The number to pass to corrupt for each kind of change that this message allows."""
    labels = [label for label, _ in changes(pb.Frame.FromString(data))]
    found: dict[str, int] = {}
    for choice in range(len(labels)):
        found.setdefault(labels[choice * STRIDE % len(labels)], choice)
    return found
