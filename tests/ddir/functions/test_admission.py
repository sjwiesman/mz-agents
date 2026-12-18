import asyncio
import subprocess
from pathlib import Path
from random import Random

import pytest

from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.programs import source
from mz_workflows.runtime.server import binary

from .harness import check


def test_paired_sums():
    asyncio.run(
        check(
            "totals",
            ("totals",),
            ([("debits", Update(42, 3, 2))], {"actual": [Update(42, (6, 0))]}),
            ([("credits", Update(42, 2))], {"actual": [Update(42, (6, 2))]}),
            ([("debits", Update(42, 3, -2))], {"actual": [Update(42, (0, 2))]}),
            ([("credits", Update(42, -2))], {"actual": []}),
        )
    )


def test_two_transfers_can_cancel_independently():
    lane = ("seats", "42")
    other = ("seats", "43")
    asyncio.run(
        check(
            "transfers",
            ("totals",),
            (
                [
                    ("take", Update(lane, 3)),
                    ("take", Update(lane, -3)),
                    ("give", Update(lane, 2)),
                    ("take", Update(other, 1)),
                    ("give", Update(other, 0)),
                ],
                {
                    "outbound": [Update(lane, (0, 2)), Update(other, (1, 0))],
                    "inbound": [Update(lane, (2, 0)), Update(other, (0, 1))],
                },
            ),
        )
    )


def test_paired_sums_requires_one_key_type(tmp_path):
    planner = binary().with_name("ddir-plan")
    if not planner.exists():
        pytest.skip("build ddir-plan alongside ddir_server")
    caller = Path(__file__).with_name("ddp") / "incompatible.ddp"
    path = tmp_path / "incompatible.ddp"
    path.write_text(source("functions/totals") + caller.read_text())
    result = subprocess.run([planner, path], capture_output=True, text=True)
    assert result.returncode != 0
    assert "parameter `K` was Int, got (Int, Int)" in result.stderr


def test_backing():
    west = ("seats", "west")
    east = ("seats", "east")
    debit = Update(1, (0, west, 2, 0), 2)
    credit = Update(1, (1, east, 4, 1))
    legs = [Update(1, (west, 4, 0)), Update(1, (east, 0, 4))]
    other = Update(1, (("meals", "west"), 0, 1))
    asyncio.run(
        check(
            "backing",
            ("totals", "admission"),
            ([("terms", debit), ("terms", credit)], {"legs": legs, "backed": legs, "unbacked": []}),
            (
                [("terms", Update(1, (2, ("meals", "west"), 1, 1)))],
                {"legs": [*legs, other], "backed": [], "unbacked": [Update(1)]},
            ),
        )
    )


def test_review_at_new_price():
    lane = ("seats", "42")
    hold = ("booking", (lane, 10, 30))
    initial = [
        ("units", Update(lane, 5)),
        ("holds", Update(*hold)),
        ("legs", Update(1, (lane, 3, 1))),
        ("proposals", Update(1, ("new", 1, 1, ("", "", ""), "full"))),
    ]

    def priced(price, room, live, reserved, cap):
        return {
            "room": [Update(lane, (room, price))],
            "waiting": [],
            "priced": [Update(1, (lane, 3 * price, 2, 0, price, room))],
            "units_after": [Update(lane, live)],
            "balance": [Update(lane, (cap, price, live, reserved))],
        }

    asyncio.run(
        check(
            "capacity",
            ("totals", "admission"),
            (
                initial,
                {"room": [], "waiting": [Update(1)], "priced": [], "units_after": [Update(lane, 5)], "balance": []},
            ),
            ([("supply", Update(lane, (45, 3)))], priced(3, 0, 5, 30, 45)),
            ([("supply", Update(lane, (45, 3), -1)), ("supply", Update(lane, (100, 4)))], priced(4, 50, 5, 30, 100)),
            (
                [("holds", Update(*hold, -1)), ("converted", Update(lane, 10)), ("booked", Update(lane, 2))],
                priced(4, 40, 17, 0, 100),
            ),
        )
    )


def test_ordered_bookings_against_serial_execution():
    """A shortage still writes its keys. Only purchases spend room."""
    rng = Random(42)
    lane = ("seats", "42")
    steps = []
    previous = []
    # Each case supplies keys, reads of missing keys, debit, credit and review bit.
    cases = [
        (1, [("A", "", 2, 0, 0), ("AB", "", 1, 0, 0), ("B", "", 1, 0, 0), ("C", "A", 0, 0, 0)]),
        (2, [("A", "", 2, 1, 0), ("B", "", 1, 0, 0)]),
        (2, [("A", "", 2, 1, 1), ("B", "", 1, 0, 0)]),
    ]
    for _ in range(30):
        requests = []
        for _ in range(10):
            keys = "".join(rng.sample("ABCDEFGHIJK", rng.randint(1, 2)))
            debit = rng.randrange(5)
            requests.append((keys, rng.choice(["", "A", "B"]), debit, rng.randint(0, debit), rng.randrange(2)))
        cases.append((rng.randrange(10), requests))

    for capacity, requests in cases:
        changes = []
        taken = set()
        remaining = capacity
        winners, paying = [], []
        for ticket, (keys, missing, debit, credit, pending) in enumerate(requests, 1):
            changes.append(("possible", Update(ticket)))
            changes.extend(("claims", Update(("book", key), ticket)) for key in keys)
            if missing:
                changes.append(("absence", Update(("book", missing), ticket)))
            changes.append(("needs", Update(lane, ticket)))
            changes.append(("priced", Update(ticket, (lane, debit, debit - credit, pending, 1, capacity))))
            if taken.intersection(keys) or missing in taken:
                continue
            taken.update(keys)
            winners.append(Update(ticket))
            if remaining >= debit:
                paying.append(Update(ticket))
                remaining -= debit if pending else debit - credit

        edits = [(name, Update(row.key, row.value, -1)) for name, row in previous] + changes
        rng.shuffle(edits)
        steps.append((edits, {"winners": winners, "paying": paying}))
        previous = changes
    asyncio.run(check("order", ("totals", "admission"), *steps))
