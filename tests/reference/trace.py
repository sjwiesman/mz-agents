"""Cold evaluation over scripted values. No recorded graph or cached decisions."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Decision:
    result: str | None
    reads: frozenset[tuple[str, str]]
    holds: frozenset[str]
    waits: frozenset[str] = frozenset()


def review(inputs: dict[str, str], *, parent_owns: bool) -> Decision:
    reads = {("guard", inputs["guard"])}
    if inputs["guard"] == "off":
        return Decision("skipped", frozenset(reads), frozenset())
    route = inputs["route"]
    reads.update({("route", route), (route, inputs[route])})
    approved = inputs[route] == "yes"
    holds = frozenset({"hold"}) if approved and (parent_owns or route == "A") else frozenset()
    return Decision("approved" if approved else "denied", frozenset(reads), holds)


def book(receipts: dict[str, str]) -> Decision:
    requested = frozenset({"hotel", "flight"})
    pending = requested.difference(receipts)
    result = "unavailable" if "refused" in receipts.values() else "booked"
    return Decision(None if pending else result, frozenset({("allowed", "yes"), *receipts.items()}), requested, pending)
