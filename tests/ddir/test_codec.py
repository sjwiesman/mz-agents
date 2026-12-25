"""The private encoding of DDIR terms, against hand-written frames and the vendored server."""

import asyncio
import struct
from typing import Any

import pytest

from mz_workflows_runtime.codec import (
    NONE,
    Items,
    ListOf,
    OneOf,
    Tagged,
    Update,
    checked,
    option,
    optional,
    present,
    some,
    term,
    updates,
)
from mz_workflows_runtime.server import point, server

# Descriptors, as the format defines them. They come before the ends, the tags and the integers.
MAGIC = int.from_bytes(b"CORGIAR2", "little")
UNIT = (1, 0)
BYTES = (0, 0)
WORDS = (0, 1)


def lane(*tags: int) -> int:
    """Up to eight one-byte numbers in one word."""
    return int.from_bytes(bytes(tags).ljust(8, b"\0"), "little")


def frame(rows: int, vals: tuple[int, ...], keys: tuple[int, ...] = UNIT, times: tuple[int, ...] = ()) -> bytes:
    sections = [(MAGIC, rows, *section) for section in (keys, vals)]
    header = rows, 1 if times else 0, *(8 * len(section) for section in sections)
    words = [*header, *sections[0], *sections[1], *[1] * rows, *times]
    return struct.pack(f"<{len(words)}q", *words)


@pytest.mark.parametrize(
    "value, text, reply",
    [
        # A sum is kind 3, its number of variants and 0, followed by a tag for each row.
        (NONE, "inject(0,tuple())", (3, 2, 0, *UNIT, *WORDS, lane(0))),
        (some(0), "inject(1,0)", (3, 2, 0, *UNIT, *WORDS, lane(1), 0)),
        # The third word 1 says that every row has the tag that follows.
        (some(-7), "inject(1,-7)", (3, 2, 1, 1, *UNIT, *WORDS, -7)),
        # A list is kind 2. Code 5 stands for ends of one byte, and 2 for one length for all lists.
        (some(""), "inject(1,list())", (3, 2, 1, 1, *UNIT, 2, 5, *BYTES, lane(0))),
        (some("hi"), "inject(1,list(104,105))", (3, 2, 1, 1, *UNIT, 2, 2, 2, *BYTES, lane(104, 105))),
        (some(NONE), "inject(1,inject(0,tuple()))", (3, 2, 1, 1, *UNIT, 3, 2, 1, 0, *UNIT, *WORDS)),
        # Integer code 9 is one number for every row, stored as the base.
        (
            (4, Tagged(2, (5, ""))),
            "tuple(4,inject(2,tuple(5,list())))",
            (1, 2, 0, 9, 4, 3, 3, 1, 2, *UNIT, *WORDS, 1, 2, 0, 9, 5, 2, 2, 0, *BYTES),
        ),
        (
            Items((some(3), NONE)),
            "list(inject(1,3),inject(0,tuple()))",
            (2, 5, 3, 2, 0, *UNIT, *WORDS, lane(2), lane(1, 0), 3),
        ),
        (Items(), "list()", (2, 5, 3, 2, 0, *UNIT, *WORDS, lane(0))),
    ],
)
def test_a_term_and_its_reply(value, text, reply):
    assert term(value) == text
    [row] = updates(frame(1, reply))
    assert row == Update((), value) and type(row.value) is type(value)


def test_tags_select_payloads_in_row_order():
    # Three variants. No row selects the middle one, and the tag of the last repeats.
    reply = (3, 3, 0, *UNIT, *WORDS, 0, 5, 100, lane(2, 0, 2, 2), lane(1, 0, 3))
    assert [row.value for row in updates(frame(4, reply))] == [
        Tagged(2, 101),
        Tagged(0),
        Tagged(2, 100),
        Tagged(2, 103),
    ]
    # A column without rows still describes every variant.
    assert list(updates(frame(0, (3, 2, 0, *UNIT, 2, 5, *BYTES)))) == []


VALID = (3, 2, 0, *UNIT, *WORDS, lane(1, 0), 3)


@pytest.mark.parametrize(
    "reply, error",
    [
        ((3, 2, 0, *UNIT, *WORDS, lane(1, 2), 3), "unknown variant"),
        ((3, 2, 1, 2, *UNIT, *WORDS), "descriptor"),
        ((3, 2, 2, *UNIT, *WORDS, lane(1, 0), 3), "descriptor"),
        ((3, 0, 0), "descriptor"),
        ((3, 257, 0), "descriptor"),
        ((4, 0), "descriptor"),
        ((0, 2, 0, 0), "descriptor"),
        ((2, 0, *BYTES, 0), "descriptor"),
        ((3, 2, 0, *UNIT, *WORDS, lane(1, 0, 1), 3), "padding"),
        ((*VALID, 0), "column length"),
        ((3, 2, 0, *UNIT, *WORDS, lane(1, 1), 3), "column length"),
        ((2, 5, *BYTES, lane(2, 1), lane(104)), "out of order"),
        ((2, 2, 1, *WORDS, 104, 256), "range"),
        ((2, 2, 1, *BYTES, lane(104, 255)), "utf-8"),
        ((0, 5, 2**63 - 1, lane(0, 1)), "range"),
    ],
)
def test_a_malformed_column_is_refused(reply, error):
    assert [row.value for row in updates(frame(2, VALID))] == [some(3), NONE]
    with pytest.raises(ValueError, match=error):
        list(updates(frame(2, reply)))


def test_a_frame_of_the_wrong_length_is_refused():
    whole = frame(2, VALID, times=(5, 6))
    assert [row.time for row in updates(whole)] == [5, 6]
    for size in range(0, len(whole), 8):
        with pytest.raises(ValueError):
            list(updates(whole[:size]))
    for damaged in (whole[:-1], whole + bytes(8)):
        with pytest.raises(ValueError):
            list(updates(damaged))


def test_a_shape_checks_the_selected_payload():
    shape = OneOf(((), int, (str, option(int)), ListOf((str, int))))
    for value in (
        Tagged(0),
        Tagged(1, 0),
        Tagged(2, ("", NONE)),
        Tagged(2, ("", some(0))),
        Tagged(3, Items()),
        Tagged(3, Items((("a", 1), ("b", 2)))),
    ):
        assert checked(shape, value) is value
    for value in (
        Tagged(4),
        Tagged(-1),
        Tagged(True, 0),
        Tagged(1),
        Tagged(0, 0),
        Tagged(2, ("", 0)),
        Tagged(2, ("", some(""))),
        Tagged(2, Items(("", NONE))),
        Tagged(3, (("a", 1),)),
        Tagged(3, Items((("a", ""),))),
        (1, 0),
        0,
        None,
    ):
        with pytest.raises(ValueError):
            checked(shape, value)


def test_presence_is_not_truth():
    assert [optional(v) for v in (None, 0, "")] == [NONE, some(0), some("")]
    assert [present(v) for v in (NONE, some(0), some(""), some(NONE))] == [None, 0, "", NONE]
    invalid: list[Any] = [None, True, Tagged(-1), Tagged(256), Tagged(1, None)]  # ty: ignore[invalid-argument-type]
    for value in invalid:
        with pytest.raises(ValueError):
            term(value)


CASES = """
enum Case = Nothing | Count int | Named (Text, Option(int)) | Terms List((Text, Option(int)));
type Text = List(int);
let cases = input "cases" : (int, Case);
output "all" = cases;
let nested = input "nested" : (int, Option(Option(int)));
output "nested" = nested;
-- Every row takes one branch, so no row shows what the other one would hold.
output "absent" = cases | map((k, _) -> (k, (0, 0) branch Option map_variant None (_ -> ())));
output "counts" = cases | map((k, c) -> (k, c match (Nothing (_ -> (0, 0) branch Option map_variant None (_ -> ())),
    Count (n -> n inject Some), Named ((_, n) -> n),
    Terms (_ -> (0, 0) branch Option map_variant None (_ -> ())))));
"""
IMPORTED = """
enum Case = Nothing | Count int | Named (Text, Option(int)) | Terms List((Text, Option(int)));
type Text = List(int);
let counts = input "counts" : (int, Option(int));
let asked = input "asked" : (int, ());
output "answers" = asked(k, _) * counts(k, n) |- (k, n);
"""


def test_the_server_keeps_every_variant_apart():
    # Later variants first, repeated tags, and payloads that a loose encoding would confuse.
    rows = {
        1: Tagged(3, Items((("é", some(0)), ("", NONE), ("x", some(-1))))),
        2: Tagged(2, ("", some(0))),
        3: Tagged(1, 0),
        4: Tagged(0),
        5: Tagged(2, ("", NONE)),
        6: Tagged(1, -(2**63)),
        7: Tagged(3, Items()),
        8: Tagged(1, 2**63 - 1),
    }
    counts = {2: some(0), 3: some(0), 6: some(-(2**63)), 8: some(2**63 - 1)}
    counts = {k: counts.get(k, NONE) for k in rows}

    async def run():
        async with server(CASES, ("cases", "nested")) as db:
            tails = {name: await db.tail(name) for name in ("all", "absent", "counts")}
            await db.advance([("cases", Update(k, v)) for k, v in rows.items()])
            expected = {"all": rows, "absent": dict.fromkeys(rows, NONE), "counts": counts}
            for name, found in expected.items():
                assert set(await db.peek(name, 1)) == {Update(k, v) for k, v in found.items()}
                assert set(tails[name].drain(1)) == {Update(k, v, 1, 1) for k, v in found.items()}
            assert await point(db, "counts", 1, 4) == NONE
            assert await point(db, "counts", 1, 9) is None

            # Reading an arrangement of another program must not lose the difference either.
            await db.request(f"load other counts=mw::counts begin\n{IMPORTED}\nother end-load")
            await db.request(
                "\n".join(["open", *(f"feed other asked {k} time=1" for k in (2, 4, 9)), "seal other asked []", "shut"])
            )
            assert set(await db.request("peek other::answers as-of 1 as corgi")) == {
                Update(2, some(0)),
                Update(4, NONE),
            }
            await db.request("drop other")

            nested = [NONE, some(NONE), some(some(0))]
            await db.advance([("nested", Update(k, v)) for k, v in enumerate(nested)])
            assert [await point(db, "nested", 2, k) for k in range(4)] == [*nested, None]

            # Replacing a present zero by an absent value is a change.
            await db.advance([("cases", Update(2, rows[2], -1)), ("cases", Update(2, Tagged(2, ("", NONE))))])
            assert set(tails["counts"].drain(3)) == {Update(2, some(0), -1, 3), Update(2, NONE, 1, 3)}
            assert tails["absent"].drain(3) == []
            assert await point(db, "counts", 1, 2) == some(0) and await point(db, "counts", 3, 2) == NONE

    asyncio.run(run())
