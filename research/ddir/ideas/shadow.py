"""Pure replay of evidence visible at a closed decision. No provider or grant handle."""

from dataclasses import dataclass

from .queue_policy import Order, allocate


@dataclass(frozen=True)
class Evidence:
    order: Order
    compatible: bool | None


@dataclass(frozen=True)
class Cut:
    stamp: int
    room: int
    candidates: tuple[Evidence, ...]

    def compare(self):
        known = [e.order for e in self.candidates if e.compatible]
        unknown = [e.order for e in self.candidates if e.compatible is None]
        return {p: allocate(known, self.room, self.stamp, policy=p) for p in ("strict", "first_fit")}, unknown

    def explain(self, key: str):
        # For debit-only first fit retain exactly the prior winners and
        # the capacity at the skipped request. Later bookings are irrelevant.
        if any(e.order.units <= 0 for e in self.candidates):
            raise ValueError("credit-bearing queues need a fill trace")
        item = next(e for e in self.candidates if e.order.key == key)
        if item.compatible is None:
            return "unknown"
        if not item.compatible:
            return "incompatible"
        if not item.order.arrived <= self.stamp < item.order.deadline:
            return "outside window"
        cases, _ = self.compare()
        filled = {f.key for f in cases["first_fit"][0]}
        if key in filled:
            return "booked"

        def rank(o):
            return (o.priority, o.arrived, o.key)

        before = [e.order for e in self.candidates if e.order.key in filled and rank(e.order) < rank(item.order)]
        return {
            "at": self.stamp,
            "winners": tuple(sorted(o.key for o in before)),
            "free": self.room - sum(o.units for o in before),
            "required": item.order.units,
        }
