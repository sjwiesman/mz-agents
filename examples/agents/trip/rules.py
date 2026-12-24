"""The same job without a model: times and family words in the notes, then the cheapest seats that fit.

It asks nobody, because it could not read the answer.
"""

import re

from examples.agents.trip.cases import Flight, Traveller, Trip

DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
TIME = re.compile(r"\b(?:at|from|until|about)\s+(?:(\w+day)\s+)?(?:at\s+)?(\d{1,2})(?::(\d\d))?\b")
RELATED = re.compile(r"\b(\w+)'s (?:daughter|son|assistant|mother|father)")
LATE = re.compile(r"\bparty|evening|celebration|dinner|meal after", re.I)


def minutes(day: str, hour: int, minute: int = 0) -> int:
    return (DAYS.index(day) * 24 + hour) * 60 + minute


def clock(text: str) -> int:
    day, _, time = text.partition(" ")
    hour, _, minute = time.partition(":")
    return minutes(day, int(hour), int(minute))


def deadline(trip: Trip, who: Traveller) -> int:
    match = re.search(r"on (\w+day)\b[^.]*? at (\d+):(\d+)|from (\w+day) (\d+):(\d+)", trip.event)
    assert match
    day, hour, minute = [part for part in match.groups() if part]
    start = minutes(day, int(hour), int(minute))
    if LATE.search(who.note):
        return start + 5 * 60
    times = [minutes(found[1] or day, int(found[2]), int(found[3] or 0)) for found in TIME.finditer(who.note)]
    earlier = [time for time in times if start - 12 * 60 < time < start]
    return min(earlier, default=start) - 60


def arrange(trip: Trip) -> dict[str, str]:
    left = {flight.id: flight.seats for flight in trip.flights}
    budget, seats = trip.budget_cents, dict[str, str]()
    names = {who.name for who in trip.travellers}

    def fits(flight: Flight, who: Traveller) -> bool:
        return clock(flight.arrives) <= deadline(trip, who) and left[flight.id] > 0

    # Whoever has to be there first chooses first.
    for who in sorted(trip.travellers, key=lambda who: deadline(trip, who)):
        related = RELATED.search(who.note)
        options = sorted((flight for flight in trip.flights if fits(flight, who)), key=lambda flight: flight.cents)
        if related and related[1] in names and related[1] in seats:
            options = [flight for flight in options if flight.id == seats[related[1]]] or options
        if options and options[0].cents <= budget:
            seats[who.name] = options[0].id
            left[options[0].id] -= 1
            budget -= options[0].cents
    return seats
