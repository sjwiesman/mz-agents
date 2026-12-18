import asyncio

from mz_workflows.runtime.codec import Update

from .harness import check


def test_winner_must_win_every_lane():
    # 2 loses to 1 but still blocks 3. Resource 4 needs no budget.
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


def test_reservation_gives_way_to_charge():
    slot = (2, 7)
    large = Update("oversize")
    asyncio.run(
        check(
            "budget",
            ("budgets",),
            (
                [("requested", Update("oversize", 101)), ("requested", Update("next", 50))],
                {"spent": [], "over": [large]},
            ),
            ([("open", Update(slot, 60))], {"spent": [Update("tokens", 60)], "over": [large, Update("next")]}),
            (
                [("open", Update(slot, 60, -1)), ("charged", Update(slot, 35))],
                {"spent": [Update("tokens", 35)], "over": [large]},
            ),
            ([("charged", Update(slot, 35, -1))], {"spent": [], "over": [large]}),
        )
    )
