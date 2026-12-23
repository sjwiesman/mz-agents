"""A fixture declares the inputs and exports of a small caller of production functions."""

import re
from collections import Counter
from collections.abc import Callable, Iterable
from pathlib import Path

from mz_workflows.runtime.codec import Change, Update
from mz_workflows.runtime.programs import source
from mz_workflows.runtime.server import server

type Step = tuple[list[Change], dict[str, list[Update]]]


async def check(name: str, libraries: tuple[str, ...], *steps: Step):
    caller = (Path(__file__).with_name("ddp") / f"{name}.ddp").read_text()
    definitions = source("types", *(f"functions/{part}" for part in libraries))
    inputs = tuple(re.findall(r'input "(\w+)"', caller))
    outputs = re.findall(r'output "(\w+)"', caller)
    async with server(definitions + "\n" + caller, inputs) as db:
        tails = {label: await db.tail(label) for label in outputs}
        previous = {label: {} for label in outputs}
        for changes, expected in steps:
            epoch = await db.advance(changes)
            assert expected.keys() == tails.keys()
            for label, rows in expected.items():
                assert Counter(await db.peek(label, epoch)) == Counter(rows), (epoch, label)
                # Peeks consolidate equal rows. Preserve signed weights and check
                # retractions as well as the state at the end of the timestamp.
                old = previous[label]
                new = {(row.key, row.value): row.diff for row in rows}
                assert len(new) == len(rows)
                delta = [
                    Update(k, v, new.get((k, v), 0) - old.get((k, v), 0), epoch)
                    for k, v in new.keys() | old.keys()
                    if old.get((k, v), 0) != new.get((k, v), 0)
                ]
                assert Counter(tails[label].drain(epoch)) == Counter(delta), (epoch, label)
                previous[label] = new


def swap[T](
    rows: Callable[[int, T, int], Iterable[Change]], violation: T, repair: T
) -> tuple[list[Change], list[Change]]:
    """Feed a violation as ticket 1 beside its repair as ticket 2, then trade their places.

    The errors must follow the violation. That checks retraction and that tickets stay independent.
    """
    arrive = [*rows(1, violation, 1), *rows(2, repair, 1)]
    trade = [*rows(1, violation, -1), *rows(1, repair, 1), *rows(2, repair, -1), *rows(2, violation, 1)]
    return arrive, trade
