"""Resolve a wait against the receipt arrangement retained by an assignment."""

import asyncio  # noqa: TID251 - only to release the query when the whole runtime stops
from collections.abc import Awaitable, Callable, Iterable
from typing import NamedTuple

from .codec import Update, checked, term
from .inputs import AssignmentId
from .programs import source
from .providers import ANSWER, Answer, receipt
from .server import Server, ServerError

FEED_BYTES = 1 << 20
QUERY = source("waits")
type Member = tuple[str, str, int]
type ReceiptKey = tuple[str, str, int, tuple[str, str]]


class Group(NamedTuple):
    # Ready groups carry all answers. Pending groups carry only missing positions.
    waiting: bool
    members: dict[int, Answer | None]


def decode(rows: list[Update], size: int) -> Group:
    if not rows:
        raise ServerError("missing wait result")
    disposition = rows[0].key
    if disposition not in (0, 1):
        raise ServerError("ambiguous receipt")
    waiting = disposition == 1
    members: dict[int, Answer | None] = {}
    for row in rows:
        if row.key != disposition or row.diff != 1 or not isinstance(row.value, tuple) or len(row.value) != 2:
            raise ServerError("invalid wait result")
        i, raw = row.value
        if not isinstance(i, int) or i in members or not 0 <= i < size:
            raise ServerError("invalid wait position")
        if waiting:
            if raw != ("", 0, "", ("", "")):
                raise ServerError("partial disclosure")
            members[i] = None
        else:
            members[i] = Answer(*checked(ANSWER, raw))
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
            line = f"feed {name} members {assignment.slot} val={term((count, q))} time={pin}"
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


async def resolve(db: Server, assignment: AssignmentId, owner: tuple[str, str], members: list[Member]) -> Group:
    if len(members) == 1:
        answer = await receipt(db, assignment.epoch, owner, *members[0])
        return Group(answer is None, {0: answer})
    return await query(db.request, assignment, ((*member, owner) for member in members))
