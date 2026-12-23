"""Each saga rule has a call that breaks only that rule and a nearby call that is valid."""

import asyncio
from collections.abc import Iterator
from typing import NamedTuple

import pytest

from mz_workflows.runtime.codec import Change, Update

from .harness import check

# OWNED is a success this call obtained. SHARED is a success it may read but never undo.
OWNED, SHARED, REFUSED = 1, 2, 3


class Step(NamedTuple):
    action: str
    status: int
    undoes: int | None = None


class Call(NamedTuple):
    steps: tuple[Step, ...]
    fn: str = "trip"
    waiting: bool = False
    # Sites beyond the declaration and use of each step.
    unpaired: int = 0
    # Distance from a declaration to its use.
    gap: int = 1


def call(*steps: Step, **options) -> Call:
    return Call(steps, **options)


book, pay, ship = Step("book", OWNED), Step("pay", OWNED), Step("ship", REFUSED)
# In every call below, book is at site 0 and pay is at site 2.
unbook, unpay = Step("unbook", SHARED, 0), Step("unpay", SHARED, 2)


def refused(step: Step) -> Step:
    return step._replace(status=REFUSED)


# rule -> (violation, repair)
RULES = {
    "every site belongs to a pair": (call(book, unpaired=2), call(book)),
    "a use directly follows its declaration": (call(book, gap=2), call(book)),
    # Waiting excuses the debt, so only the early undo is wrong.
    "an undo follows a refusal": (
        call(book, unbook, ship, waiting=True),
        call(book, ship, unbook, waiting=True),
    ),
    "an undo cites the action it reverses": (
        call(book, ship, unpay._replace(undoes=0), waiting=True),
        call(book, ship, waiting=True),
    ),
    "an undo cites an owned success": (
        call(Step("book", SHARED), ship, unbook),
        call(Step("book", SHARED), ship),
    ),
    "a refusal ends forward progress": (call(ship, Step("book", SHARED)), call(Step("book", SHARED), ship)),
    "undos run newest first": (call(book, pay, ship, unbook, unpay), call(book, pay, ship, unpay, unbook)),
    "an action is undone once": (call(book, ship, unbook, unbook), call(book, ship, unbook)),
    "an undo cannot skip a later success": (
        call(book, pay, ship, refused(unbook)),
        call(book, pay, ship, unpay, refused(unbook)),
    ),
    "a refused undo stops the unwind": (
        call(book, pay, ship, refused(unpay), unbook),
        call(book, pay, ship, refused(unpay)),
    ),
    "a finished call owes nothing": (call(book, ship), call(book, ship, waiting=True)),
    "only sagas owe anything": (call(book, ship), call(book, ship, fn="quote")),
    "an empty saga is complete": (call(unpaired=1), call()),
}


def rows(ticket: int, call: Call, diff: int = 1, handle: str = "") -> Iterator[Change]:
    at = (ticket, handle)
    size = 2 * len(call.steps) + call.unpaired
    yield "ends", Update(at, (100, ((call.fn, ""), ("", 0, 0), size, 0)), diff)
    if call.waiting:
        yield "awaits", Update(at, (), diff)
    for p, step in zip(range(0, size, 2), call.steps, strict=False):
        intent = (p, "resource", (2, step.action, "key", "target", -1), 0, "", 0)
        yield "effects", Update((at, p), intent, diff)
        yield "uses", Update((at, p), (p + call.gap, p, f"op{p}", step.status, f"receipt{p}"), diff)
        if step.undoes is not None:
            yield "reversals", Update(at, (p, step.undoes), diff)


def earned(ticket: int, call: Call) -> list[Update]:
    if call.fn != "trip" or call.gap != 1:
        return []
    return [
        Update(((ticket, ""), step.action), (2 * i, (f"op{2 * i}", "target", f"receipt{2 * i}")))
        for i, step in enumerate(call.steps)
        if step.status == OWNED
    ]


REGISTRY = [
    ("sagas", Update("trip")),
    ("inverses", Update("unbook", ("book", ""))),
    ("inverses", Update("unpay", ("pay", ""))),
]


@pytest.mark.parametrize("rule", RULES)
def test_rule(rule):
    # The violation and its repair arrive as neighboring tickets and then trade places. The error
    # must follow the violation, which checks retraction and that tickets stay independent.
    violation, repair = RULES[rule]
    before, after = (violation, repair), (repair, violation)

    def outputs(calls: tuple[Call, Call], rejected: int) -> dict[str, list[Update]]:
        # A single row shows that the violation breaks no other rule.
        return {
            "errors": [Update(rejected)],
            "earned": [row for ticket, c in enumerate(calls, 1) for row in earned(ticket, c)],
        }

    swap = [row for t in (1, 2) for row in (*rows(t, before[t - 1], -1), *rows(t, after[t - 1]))]
    arrive = [row for t in (1, 2) for row in rows(t, before[t - 1])]
    asyncio.run(
        check("saga", ("traversal", "validation"), (REGISTRY + arrive, outputs(before, 1)), (swap, outputs(after, 2)))
    )


def test_calls_unwind_separately():
    # The root owns the booking at site 0. Its child cites the same site without having earned it.
    root, child = call(book, ship, waiting=True), call(ship, unbook)
    asyncio.run(
        check(
            "saga",
            ("traversal", "validation"),
            (
                [*REGISTRY, *rows(1, root), *rows(1, child, handle="child")],
                {"errors": [Update(1)], "earned": earned(1, root)},
            ),
        )
    )
