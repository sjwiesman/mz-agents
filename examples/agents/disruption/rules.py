"""The same job without a model: patterns for the messages and keywords for the contracts.

It is careful. It takes the first quantity the supplier says it has or ships of each part. It
offers the alternative only to customers whose contract welcomes one, and its keywords cover every
contract in the cases. It asks nothing, because it could not read the answer.
"""

import re

from examples.agents.disruption.cases import Case, Source
from examples.agents.disruption.world import Arranged, order_desk
from mz_workflows import EffectFailed

QUANTITY = re.compile(r"(?<![\w-])(\d{1,3}(?:,\d{3})+|\d{2,4})(?![\w/]|\s*(?:Hz|mm|V\b|W\b))")
OFFERED = re.compile(r"\b(?:have|ship|send|get)\s(?:another\s)?(\d{2,4})(?!\s*(?:Hz|mm))")
ALTERNATIVE = re.compile(r"\b(rev|version|alternative|instead|type|older|grade|colou?r|jacket|also|uncoated)\b", re.I)
NEGATIVE = re.compile(r"\b(rest|balance|others|cannot|not|due|typo|told|PO)\b")
FLEXIBLE = re.compile(r"form, fit and function|equivalent|either|any build|irrelevant|or thicker", re.I)
MANUFACTURER = re.compile(r"from the manufacturer|resellers", re.I)
RESTRICTED = re.compile(r"\bonly\b|must|as drawn|no change|critical|not adaptable", re.I)


def offers(message: str) -> dict[Source, int]:
    """The first quantity in a sentence about each part."""
    found: dict[Source, int] = {}
    for sentence in re.split(r"(?<=[.!?])\s+|, but |; ", message):
        source: Source = "alternative" if ALTERNATIVE.search(sentence) else "original"
        clean = re.sub(r"\bPO \d+", "", sentence)
        match = OFFERED.search(clean)
        if not match and (first := QUANTITY.search(clean)) and not NEGATIVE.search(clean[: first.start()]):
            match = first
        if match:
            found.setdefault(source, int(match[1].replace(",", "")))
    return found


def arrange(case: Case) -> Arranged:
    left: dict[Source, int] = {}
    for source, units in offers(case.message).items():
        try:
            order_desk(case.id, source, units)
            left[source] = units
        except EffectFailed:
            pass
    left["broker"] = min(case.broker_units, case.budget_cents // case.broker_cents)
    result = Arranged()

    def choices(contract: str) -> list[Source]:
        flexible = FLEXIBLE.search(contract) and not RESTRICTED.search(contract)
        sources: list[Source] = ["alternative"] if flexible else []
        sources.append("original")
        if not MANUFACTURER.search(contract):
            sources.append("broker")
        return sources

    # Customers with the fewest choices go first, and the largest of them before the others.
    for order in sorted(case.orders, key=lambda o: (len(choices(o.contract)), -o.units)):
        for source in choices(order.contract):
            if left.get(source, 0) >= order.units:
                left[source] -= order.units
                result.filled[order.id] = source
                result.bought[source] = result.bought.get(source, 0) + order.units
                break
    return result
