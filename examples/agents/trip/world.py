"""The travellers, and a score for a plan."""

import asyncio
import itertools
from dataclasses import dataclass

from examples.agents.persona import speak
from examples.agents.trip.cases import Traveller, Trip
from mz_workflows.agents import Adapter

ASKED: asyncio.Queue[tuple[str, str, str]] = asyncio.Queue()


async def traveller(trip: Trip, who: Traveller, question: str, adapter: Adapter | None) -> str:
    if adapter is None:
        return who.facts
    instructions = (
        f"You are {who.name}. You were on your way to this: {trip.event} You told the organiser: {who.note} "
        f"Answer the organiser's question in one or two sentences, from these facts only: {who.facts} "
        "If they do not cover the question, say that you do not mind."
    )
    return await speak(adapter, "traveller", instructions, question)


@dataclass(frozen=True)
class Score:
    good: int  # travellers on something that works for them
    best: int
    wrong: tuple[str, ...]
    cents: int


def failures(trip: Trip, seats: dict[str, str]) -> tuple[str, ...]:
    """The travellers whose seat does not work for them."""
    flights = {flight.id: flight for flight in trip.flights}
    aboard: dict[str, set[str]] = {}
    for name, flight in seats.items():
        aboard.setdefault(flight, set()).add(name)
    wrong = []
    for who in trip.travellers:
        if flight := seats.get(who.name):
            together = not who.with_ or aboard[flight] & set(who.with_)
            usable = not flights[flight].needs or aboard[flight] & set(flights[flight].needs)
            if flight not in who.allowed or not together or not usable:
                wrong.append(who.name)
    return tuple(wrong)


def cost(trip: Trip, seats: dict[str, str]) -> int:
    prices = {flight.id: flight.cents for flight in trip.flights}
    return sum(prices[flight] for flight in seats.values())


def score(trip: Trip, seats: dict[str, str]) -> Score:
    wrong = failures(trip, seats)
    return Score(len(seats) - len(wrong), best(trip), wrong, cost(trip, seats))


def best(trip: Trip) -> int:
    """The most travellers that any plan within the seats and the budget can serve."""
    names = [who.name for who in trip.travellers]
    room = {flight.id: flight.seats for flight in trip.flights}
    top = 0
    for choice in itertools.product(*((*who.allowed, None) for who in trip.travellers)):
        seats = {name: flight for name, flight in zip(names, choice, strict=True) if flight}
        if len(seats) <= top or any(list(seats.values()).count(flight) > n for flight, n in room.items()):
            continue
        if cost(trip, seats) <= trip.budget_cents and not failures(trip, seats):
            top = len(seats)
    return top
