"""Rebook a group whose flight was cancelled. Everyone's needs are in a note they wrote.

The model works out what each note means for each flight, and asks whoever left something open. Code then
finds the cheapest plan among the flights it says work. The model changes nothing. The workflow holds
every seat of the plan together. If a seat was sold in the meantime nothing is held, and the model
hears which flight is short.
"""

import itertools
import json

from pydantic import BaseModel, Field

from examples.agents import provider
from examples.agents.trip.script import reply
from examples.agents.trip.world import ASKED
from mz_workflows import App, Ctx, EffectFailed, Live
from mz_workflows.agents import Limits, ToolError


class Flight(BaseModel):
    id: str
    route: str
    arrives: str
    cents: int
    seats: int
    remarks: str


class Traveller(BaseModel):
    name: str
    note: str


class Trip(BaseModel):
    id: str
    event: str
    budget_cents: int
    flights: list[Flight]
    travellers: list[Traveller]


class Inventory(BaseModel):
    flight: str  # trip/flight
    seats: Live


class Answer(BaseModel):
    id: str  # trip/traveller
    question: str
    text: str


class Question(BaseModel):
    trip: str
    name: str
    text: str


class Plan(BaseModel):
    trip: str
    attempt: int
    seats: dict[str, str]


class Report(BaseModel):
    waiting_for: list[str] = Field(description="Travellers you asked who have not answered yet")
    compromises: list[str] = Field(description="What somebody has to put up with, one sentence each")


class Rebooked(BaseModel):
    seats: dict[str, str] | None
    note: str


app = App("trip-1")
trips = app.view("app.trips", "id", Trip)
inventory = app.view("app.inventory", "flight", Inventory)
answers = app.view("app.answers", "id", Answer)
model = app.model("model", provider.adapter(reply))
seats = app.pool("seats", over=inventory, limit="seats")


# All or nothing. A new plan for the same attempt replaces the old one, which stays held if the new
# one does not fit.
@app.allocation(key=lambda plan: f"{plan.trip}/{plan.attempt}")
def hold(plan: Plan):
    for flight in sorted(set(plan.seats.values())):
        yield seats.take(f"{plan.trip}/{flight}", list(plan.seats.values()).count(flight))


@app.action(key=lambda question: f"{question.trip}/{question.name}")
async def ask(question: Question) -> str:
    print(f"  To {question.name}: {question.text}")
    ASKED.put_nowait((question.trip, question.name, question.text))
    return "Asked."


@app.tool(uses=[answers], commit=[ask])
async def ask_traveller(ctx: Ctx, case: Trip, name: str, question: str) -> dict[str, str]:
    """Ask a traveller one question. You get one for each of them, so ask only about what would change the plan.

    If there is no answer yet, end your run. You go on from here once it arrives.
    """
    if name not in {who.name for who in case.travellers}:
        raise ToolError(f"There is no traveller {name}.")
    answer = ctx.read(answers, f"{case.id}/{name}")
    if answer is None:
        await ctx.commit(ask, Question(trip=case.id, name=name, text=question))
        return {"status": "Asked. No answer yet."}
    return {"you_asked": answer.question, "answer": answer.text}


class Verdict(BaseModel):
    """One traveller. Go through every flight before you list the ones that work."""

    name: str
    needs: str = Field(description="What this traveller needs, from the note and any answer")
    ruled_out: dict[str, str] = Field(description="Each flight that does not work, with the reason")
    works: list[str] = Field(description="The ids of all the flights that work")
    unsure: dict[str, str] = Field(
        description="A flight in works that could still turn out not to work for this person, and what you would have "
        "to ask. Empty if the note or the answer settles it"
    )
    same_flight_as: list[str] = Field(description="Travellers who must be on the same flight, or nobody")


@app.tool(proposes=hold)
def propose_plan(case: Trip, verdicts: list[Verdict], somebody_stays_behind: bool = False) -> Plan:
    """Propose seats for the whole group. You judge which flights work, and this finds the cheapest plan that fits.

    Give a verdict on every traveller. Set somebody_stays_behind only after this told you that no plan serves everyone.
    """
    names, flights = {who.name for who in case.travellers}, {flight.id for flight in case.flights}
    judged = {verdict.name: verdict for verdict in verdicts}
    if missing := names - set(judged):
        raise ToolError(f"There is no verdict on {', '.join(sorted(missing))}.")
    for verdict in verdicts:
        if unknown := {verdict.name, *verdict.same_flight_as} - names | set(verdict.works) - flights:
            raise ToolError(f"There is no {', '.join(sorted(unknown))}.")
        if unclear := flights - set(verdict.works) - set(verdict.ruled_out):
            raise ToolError(f"Does {', '.join(sorted(unclear))} work for {verdict.name}?")
    seats = cheapest(case, {v.name: v.works for v in verdicts}, {v.name: v.same_flight_as for v in verdicts})
    doubts = [f"{name} on {flight}: {judged[name].unsure.get(flight)}" for name, flight in seats.items()]
    if doubts := [doubt for doubt in doubts if not doubt.endswith(": None")]:
        raise ToolError(f"The best plan rests on things you do not know. Ask first, or decide: {'; '.join(doubts)}")
    if (behind := names - set(seats)) and not somebody_stays_behind:
        raise ToolError(f"This leaves {', '.join(sorted(behind))} behind. Check whether you ruled out too much.")
    # The workflow sets the attempt.
    return Plan(trip=case.id, attempt=0, seats=seats)


def cheapest(trip: Trip, works: dict[str, list[str]], together: dict[str, list[str]]) -> dict[str, str]:
    """The cheapest of the plans that serve the most travellers."""
    room = {flight.id: flight.seats for flight in trip.flights}
    price = {flight.id: flight.cents for flight in trip.flights}
    top: dict[str, str] = {}
    best = (0, 0)
    for choice in itertools.product(*((*flights, None) for flights in works.values())):
        seats = {name: flight for name, flight in zip(works, choice, strict=True) if flight}
        cents = sum(price[flight] for flight in seats.values())
        fits = cents <= trip.budget_cents and all(choice.count(flight) <= n for flight, n in room.items())
        joined = all(seats.get(other) == seats[name] for name in seats for other in together[name])
        if fits and joined and (len(seats), -cents) > best:
            top, best = seats, (len(seats), -cents)
    return top


planner = app.agent(
    "planner",
    case=Trip,
    model=model,
    output=Report,
    instructions="""Get this group to the event. Every traveller left a note. Most say what they do there and not what \
they need, so work out what each of them needs from a flight.

1. For each traveller, go through all the flights and decide which ones work and why. Think of when they have to be \
there and be ready, of the transfer to the venue, of what the route asks of them, of what they carry, and of who \
has to be with them. A flight works if they arrive in time for their own part, in a state to do it, with what they \
bring. Something that makes them ill rules it out, and a wish does not. If they said they would settle for less, take \
them at their word.
2. Where a flight or its remarks could be a problem for somebody and the note does not settle it, ask. Papers, \
health, what they carry and when they are free are typical. Ask everyone you need to ask in one turn. If somebody \
has not answered yet, end your run and list them. An answer counts for more than the note.
3. Always finish with propose_plan. Without it nobody travels.
4. Then report what somebody has to put up with.""",
    tools=[ask_traveller, propose_plan],
    limits=Limits(turns=12, calls=30),
)


def question(trip: Trip, problems: list[str]) -> str:
    text = [f"Event: {trip.event}", f"Budget: {trip.budget_cents} cents"]
    text += ["Flights:", *(json.dumps(flight.model_dump()) for flight in trip.flights)]
    text += ["Travellers:", *(f"{who.name}: {who.note}" for who in trip.travellers)]
    if problems:
        text += ["You tried this before, and it did not work out:", *problems]
    return "\n".join(text)


@app.workflow(over=trips, uses=[planner, answers], maintain=[hold], commit=[ask])
async def rebook(ctx: Ctx, trip: Trip) -> Rebooked:
    problems: list[str] = []
    for attempt in range(3):
        run = await ctx.call(planner, trip, question(trip, problems))
        if run.stopped:
            return Rebooked(seats=None, note=f"needs a person: {run.stopped}")
        plans = run.proposed(hold)
        if not plans:
            # A model can forget to propose, or say it waits for somebody who has answered.
            if waiting := [name for name in run.output.waiting_for if not ctx.read(answers, f"{trip.id}/{name}")]:
                return Rebooked(seats=None, note=f"waiting for {', '.join(waiting)}")
            problems.append("You ended without a plan, and nobody owes you an answer. Call propose_plan.")
            continue
        plan = plans[-1].model_copy(update={"attempt": attempt})
        try:
            await ctx.maintain(hold, plan)
        except EffectFailed as exc:
            problems.append(f"Seats were sold in the meantime. {json.dumps(plan.seats)} could not be held: {exc}")
            continue
        return Rebooked(seats=plan.seats, note=" ".join(run.output.compromises))
    return Rebooked(seats=None, note="needs a person: no plan held after three attempts")
