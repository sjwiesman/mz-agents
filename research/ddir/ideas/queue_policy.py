"""Serial control for a single waiting queue. Positive amounts use room, negative restore it."""

from dataclasses import dataclass, replace


@dataclass(frozen=True)
class Order:
    key: str
    priority: int
    arrived: int
    units: int
    deadline: int


@dataclass(frozen=True)
class Fill:
    key: str
    at: int
    units: int


def allocate(
    orders: list[Order],
    room: int,
    now: int,
    *,
    policy: str,
    age_every: int | None = None,
    protect_after: int | None = None,
):
    if policy not in ("strict", "first_fit", "partial"):
        raise ValueError("unknown policy")
    if len(set(o.key for o in orders)) != len(orders) or any(o.units == 0 for o in orders):
        raise ValueError("unique nonempty orders required")
    if room < 0 or (age_every is not None and age_every <= 0):
        raise ValueError("invalid limits")

    def rank(o):
        age = (now - o.arrived) // age_every if age_every else 0
        return (max(0, o.priority - age), o.arrived, o.key)

    queue = sorted((o for o in orders if o.arrived <= now < o.deadline), key=rank)
    fills = []
    while queue:
        protected = False
        for i, o in enumerate(queue):
            if protected and o.units > 0:
                continue
            if o.units <= room or (policy == "partial" and room):
                amount = min(room, o.units)
                fills.append(Fill(o.key, now, amount))
                room -= amount
                if amount == o.units:
                    queue.pop(i)
                else:
                    queue[i] = replace(o, units=o.units - amount)
                break
            if policy == "strict":
                return fills, queue, room
            if protect_after is not None and now - o.arrived >= protect_after:
                protected = True
        else:
            break
    return fills, queue, room
