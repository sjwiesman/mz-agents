import asyncio

from mz_workflows.runtime.codec import Update

from .harness import check


def test_winner_must_win_every_lane():
    # 2 loses to 1 but still blocks 3. Resource 4 needs no lane.
    offers = [("eligible", Update(i)) for i in range(1, 5)]
    races = [("races", Update(k, r)) for k, r in [(1, 1), (1, 2), (2, 2), (2, 3)]]
    asyncio.run(
        check(
            "lanes",
            ("competition",),
            (offers + races, {"selected": [Update(1), Update(4)]}),
            ([("races", Update(2, 2, -1))], {"selected": [Update(1), Update(3), Update(4)]}),
        )
    )


def test_reservation_changes_only_on_success():
    west, east = ("seats", "west"), ("seats", "east")
    initial = [
        ("prior", Update("R", (west, 2))),
        ("units", Update(west, 2)),
        ("available", Update(east, (10, 2, 0, 0))),
        ("terms", Update(1, (("book", ""), (1, "R", "new", east, 1, "")))),
        ("terms", Update(1, (("book", ""), (2, "R", "new", east, 1, "")))),
    ]
    changes = {
        "differences": [Update(("R", west), -2), Update(("R", east), 2)],
        "increases": [Update(east, ("R", 2))],
    }
    asyncio.run(
        check(
            "allocations",
            ("allocations",),
            (initial, {**changes, "balances": [Update(east, (10, 2, 0, 0))], "next": [Update(west, 2)]}),
            (
                [("wins", Update("R"))],
                {**changes, "balances": [Update(east, (10, 2, 2, 0))], "next": [Update(east, 2)]},
            ),
        )
    )
