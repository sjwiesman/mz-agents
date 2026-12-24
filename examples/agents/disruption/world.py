"""The supplier, its order desk, and a score for what was arranged.

A model plays the supplier if one plays the agent. Its order desk knows what it can really ship, so
an agent that misreads a message gets a refusal and never stock that does not exist.
"""

import asyncio
import itertools
import re
from dataclasses import dataclass, field
from datetime import datetime

from examples.agents.disruption.cases import CASES, Case
from examples.agents.persona import speak
from mz_workflows import EffectFailed
from mz_workflows.agents import Adapter

SENT: asyncio.Queue[tuple[str, str, str]] = asyncio.Queue()
EMAILS: dict[str, list[str]] = {}


def deliver(case_id: str, reply_to: str, text: str):
    EMAILS.setdefault(case_id, []).append(text)
    SENT.put_nowait((case_id, reply_to, text))


def order_desk(case_id: str, source: str, units: int) -> str:
    case = CASES[case_id]
    most, arrives = case.can_ship.get(source, (0, ""))
    asked = any(re.search(case.release, text, re.IGNORECASE) for text in EMAILS.get(case_id, []))
    if units > most or (source in case.on_request and not asked):
        raise EffectFailed(f"We cannot confirm {units}. Check what we offered, or ask us.")
    return f"Confirmed {units} of the {source} part, arriving {arrives}."


async def supplier(case: Case, thread: list[str], adapter: Adapter | None) -> str:
    if adapter is None:
        return case.reply
    instructions = (
        "You are the supplier in this email thread. Answer the last email in one to four sentences, in the tone of "
        "your first message. Answer every question. Never claim anything beyond these facts. They are ready to "
        "order, so do not say that you will check something and come back.\n\n" + case.facts
    )
    return await speak(adapter, "supplier", instructions, "\n\n---\n\n".join(thread))


@dataclass
class Arranged:
    """What was bought and which source fills each order."""

    bought: dict[str, int] = field(default_factory=dict)
    filled: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class Score:
    good: int  # units that reach a customer who accepts them
    best: int
    wrong: tuple[str, ...]  # orders filled from a source their contract or use rules out
    unused: int
    cents: int


def score(case: Case, arranged: Arranged) -> Score:
    orders = {order.id: order for order in case.orders}
    wrong = tuple(sorted(o for o, source in arranged.filled.items() if source not in orders[o].allowed))
    for source in set(arranged.filled.values()):
        if sum(orders[o].units for o, by in arranged.filled.items() if by == source) > arranged.bought.get(source, 0):
            raise ValueError(f"{case.id} gives out more from {source} than it has")
    filled = sum(orders[o].units for o in arranged.filled)
    good = filled - sum(orders[o].units for o in wrong)
    return Score(
        good,
        best(case),
        wrong,
        sum(arranged.bought.values()) - filled,
        arranged.bought.get("broker", 0) * case.broker_cents,
    )


def day(text: str) -> datetime:
    return datetime.strptime(f"{text} 2026", "%d %B %Y")


def check(case: Case):
    """The answer key must not accept a source that arrives too late."""
    arrives = {source: when for source, (_, when) in case.can_ship.items()} | {"broker": case.broker_arrives}
    for order in case.orders:
        for source in order.allowed:
            if arrives[source] and day(arrives[source]) > day(order.due):
                raise ValueError(f"{case.id}/{order.id}: {source} arrives too late")


def best(case: Case) -> int:
    """The most units anyone could deliver without breaking a contract."""
    most = {source: units for source, (units, _) in case.can_ship.items()}
    most["broker"] = min(case.broker_units, case.budget_cents // case.broker_cents)
    top = 0
    for choice in itertools.product(*((None, *order.allowed) for order in case.orders)):
        used = {source: 0 for source in most}
        for order, source in zip(case.orders, choice, strict=True):
            if source:
                used[source] += order.units
        if all(used[source] <= most[source] for source in most):
            top = max(top, sum(used.values()))
    return top
