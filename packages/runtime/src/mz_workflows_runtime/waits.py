"""Resolve a wait against the receipt arrangement retained by an assignment."""

import asyncio
from collections.abc import Awaitable, Callable, Iterable
from typing import NamedTuple

from .codec import OneOf, Update, checked, term
from .inputs import AssignmentId, ReceiptKey, Variant
from .programs import source
from .providers import ANSWER, Answer, receipt
from .server import Server, ServerError

FEED_BYTES = 1 << 20
# The query shares the declarations of ReceiptKey and Answer with the main program.
QUERY = source("types", "waits")


class WaitResult(Variant):
    """One row of the result. All rows of a result have the same variant."""

    ANSWER_AT, MISSING_AT, AMBIGUOUS = range(3)


WAIT_RESULT = OneOf(((int, ANSWER), int, ()))


class Group(NamedTuple):
    # Ready groups carry all answers. Pending groups carry only missing positions.
    waiting: bool
    members: dict[int, Answer | None]


def decode(rows: list[Update], size: int) -> Group:
    if not rows:
        raise ServerError("missing wait result")
    kinds = set()
    members: dict[int, Answer | None] = {}
    for row in rows:
        try:
            result = checked(WAIT_RESULT, row.value)
        except ValueError as exc:
            raise ServerError("invalid wait result") from exc
        kind = WaitResult.of(result)
        if kind is WaitResult.AMBIGUOUS:
            raise ServerError("ambiguous receipt")
        i, answer = result.payload if kind is WaitResult.ANSWER_AT else (result.payload, None)
        if row.key != () or row.diff != 1:
            raise ServerError("invalid wait result")
        if i in members or not 0 <= i < size:
            raise ServerError("invalid wait position")
        kinds.add(kind)
        members[i] = None if answer is None else Answer(*answer)
    if len(kinds) != 1:
        raise ServerError("partial disclosure")
    waiting = kinds == {WaitResult.MISSING_AT}
    if not waiting and len(members) != size:
        raise ServerError("incomplete ready group")
    return Group(waiting, members)


async def query(
    request: Callable[[str], Awaitable[list[Update]]], assignment: AssignmentId, questions: Iterable[ReceiptKey]
) -> Group:
    # Each slot runs one fetch at a time and drops its query before reusing the name.
    name = f"group{assignment.slot}"
    pin = assignment.epoch
    try:
        await request(f"load {name} receipts=mw::receipts begin\n{QUERY}\n{name} end-load")
    except asyncio.CancelledError:
        # Server.request writes before its first suspension. Queue cleanup behind the load.
        await request(f"drop {name}")
        raise
    try:
        # A key can include a large target. Bound the encoded batch and keep
        # the input open until every position has arrived.
        feeds = []
        size = count = 0
        for q in questions:
            line = f"feed {name} members {count} val={term(q)} time={pin}"
            if feeds and size + len(line) > FEED_BYTES:
                await request("\n".join(["open", *feeds, "shut"]))
                feeds.clear()
                size = 0
            feeds.append(line)
            size += len(line)
            count += 1
        await request("\n".join(["open", *feeds, f"seal {name} members []", "shut"]))
        return decode(await request(f"peek {name}::result as-of {pin} as corgi"), count)
    finally:
        await request(f"drop {name}")


async def resolve(db: Server, assignment: AssignmentId, members: list[ReceiptKey]) -> Group:
    if len(members) == 1:
        answer = await receipt(db, assignment.epoch, members[0])
        return Group(answer is None, {0: answer})
    return await query(db.request, assignment, members)
