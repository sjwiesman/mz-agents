"""Offline walkthrough of shared staffing, rebooking and late receipts."""

import asyncio
from dataclasses import replace

from research.agents.model import Tape
from research.responsibilities.judgment import PATH, TRIPS

from . import oncall, travel
from .admission import best, greedy
from .settlement import Confirmed, Ledger, Refused
from .travel import Book, Flight, Trip


async def staffing():
    judge = oncall.recorded(Tape())
    plans = {}
    for key, case in (("checkout", "page"), ("release", "green")):
        task = oncall.DUTIES[key]
        signals = oncall.signals(case)
        finding = await oncall.assess(oncall.RULES[task.kind], signals.__getitem__, judge)
        plans[key] = oncall.recommend(task, finding)

    for select in (greedy, best):
        outcome = oncall.staff(plans, oncall.DUTIES, oncall.APPROVED, oncall.AVAILABLE, select=select)
        staffed = {b.proposal.key: b.proposal.target.engineer for b in outcome.accepted}
        print(select.__name__, staffed, "value", sum(b.terms.value for b in outcome.accepted))


async def journey():
    interpret = travel.recorded(Tape(path=PATH))
    ledger: Ledger[travel.Command, str] = Ledger()
    flights = (
        Flight("transfer", 100, False, True),
        Flight("morning", 195, True, True),
        Flight("evening", 360, True, False),
    )
    grant = tuple(Book(1, flight, "direct") for flight in flights)
    trip = Trip(TRIPS[0][0], 1, 420, flights, grant)

    async def tick(event: str):
        plan = await travel.plan(trip, ledger.history, interpret)
        batch = travel.dispatch(trip, ledger, plan)
        print(f"{event:31}  {plan.status}")
        for attempt in batch.issued:
            proposal = attempt.bid.proposal
            order = proposal.target
            if isinstance(order, Book):
                detail = f"{order.flight.code} flight for {order.flight.fare}"
            else:
                detail = f"recover {order.amount} for {order.ticket}"
            print(f"  {proposal.key}   attempt {attempt.number}   {detail}")
        return batch.issued

    # A definitive refusal frees the money but leaves the goal open.
    (morning,) = await tick("Nonstop flight requested")
    ledger.settle(morning.number, Refused("sold out"))
    (evening,) = await tick("Morning flight refused")
    trip = replace(trip, approved=())
    await tick("Spending permission withdrawn")
    ledger.settle(evening.number, Confirmed("ticket-7"))
    await tick("Late booking receipt arrives")

    # The desk has continuing permission to recover a cancelled fare.
    trip = replace(trip, cancelled=frozenset({"ticket-7"}), offers=())
    (refund,) = await tick("Carrier cancels")
    await tick("Refund still missing")
    ledger.settle(refund.number, Confirmed("cash-8"))
    await tick("Money returned")

    flight = Flight("replacement", 390, True, True)
    trip = replace(trip, offers=(flight,), approved=(Book(1, flight, "direct"),))
    (replacement,) = await tick("Replacement approved")
    ledger.settle(replacement.number, Confirmed("ticket-9"))
    trip = replace(trip, arrived=True)
    await tick("Traveler arrives")
    return ledger.history


async def main():
    await staffing()
    await journey()


if __name__ == "__main__":
    asyncio.run(main())
