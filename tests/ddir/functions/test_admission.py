import asyncio

from mz_workflows.runtime.codec import Update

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
