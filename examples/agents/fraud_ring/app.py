"""Find fraud rings when no input says which claims belong together.

One agent judges a pair of claims. SQL joins related pairs into rings, so the identity of a case
is a query result that can merge or split. A second agent profiles each ring.
"""

from typing import Literal

from pydantic import BaseModel, Field

from examples.agents import provider
from examples.agents.ambient import Look, Undecided, agent, keep_standing
from mz_workflows import App, Budget, Ctx
from mz_workflows.agents import Reply, Request


class Evidence(BaseModel):
    first_statement: str
    second_statement: str
    shared: str


class Pair(Evidence):
    revision: int


class Link(BaseModel):
    related: bool
    reason: str = Field(min_length=1)


class Finding(Link):
    # Payment requires a finding for this exact evidence. The published answer can trail its inputs.
    revision: int


class Suspect(BaseModel):
    claim: str


class RingBrief(BaseModel):
    claims: list[str]
    total_cents: int


class Ring(RingBrief):
    ring: str


class Statement(BaseModel):
    statement: str


class ClaimRef(BaseModel):
    claim: str


class Profile(BaseModel):
    pattern: Literal["staged_collision", "inflated_repair", "unclear"]


class Case(BaseModel):
    ring: str
    claims: list[str]
    pattern: str


class Payment(BaseModel):
    claim: str
    amount_cents: int


app = App("fraud-ring-1")
pairs = app.view("app.pairs", "pair", Pair)
suspects = app.view("app.suspects", "claim", Suspect)
rings = app.view("app.rings", "ring", Ring)
statements = app.view("app.ring_statements", "member", Statement)
payable = app.view("app.payable", "claim", Payment)


@app.observable(version=provider.VERSION, calls=Budget("fraud", 60, 600_000), timeout_ms=provider.TIMEOUT_MS)
async def model(request: Request) -> Reply:
    return await provider.complete(request)


matcher = agent(
    app,
    "matcher",
    shows=Evidence,
    gives=Link,
    model=model,
    instructions="Decide whether two insurance claims were arranged by the same people. A shared public "
    "business is weak evidence. A shared private contact is strong evidence unless it changed hands.",
)

profiler = agent(
    app,
    "profiler",
    shows=RingBrief,
    binds=Ring,
    gives=Profile,
    model=model,
    instructions="Classify how these related claims were staged. Read a statement before deciding.",
    # The model discovers which claim to read. The key confines it to this ring.
    looks={
        "statement": Look(
            statements,
            "The claimant's statement for one claim in this ring.",
            asks=ClaimRef,
            key=lambda ring, asked: f"{ring.ring}/{asked.claim}",
        )
    },
)


@app.action(key=lambda suspect: suspect.claim)
async def hold_payout(suspect: Suspect) -> str:
    print("Hold payout", suspect.claim)
    return suspect.claim


@hold_payout.undo
async def release_payout(claim: str) -> None:
    print("Release payout", claim)


@app.action(key=lambda case: case.ring)
async def open_case(case: Case) -> str:
    print("Open case", case.ring, case.claims)
    return case.ring


@open_case.update
async def revise_case(receipt: str, case: Case) -> str:
    print("Revise case", case.ring, case.claims)
    return receipt


@open_case.undo
async def close_case(receipt: str) -> None:
    print("Close case", receipt)


@app.action(key=lambda payment: payment.claim)
async def pay(payment: Payment) -> str:
    print("Pay", payment.claim, payment.amount_cents)
    return payment.claim


@app.workflow(over=pairs, calls=[matcher])
async def compare(ctx: Ctx, pair: Pair) -> Finding:
    evidence = Evidence.model_validate(pair.model_dump(exclude={"revision"}))
    link = await ctx.compute(matcher, evidence)
    if isinstance(link, Undecided):
        # An earlier link keeps its holds. SQL treats the pair as unsettled and withholds payment.
        await keep_standing(ctx)
    return Finding(revision=pair.revision, **link.model_dump())


@app.workflow(over=suspects, maintain=[hold_payout])
async def contain(ctx: Ctx, suspect: Suspect) -> str:
    # The target omits the ring, so a merge or split leaves existing holds alone.
    return await ctx.maintain(hold_payout, suspect)


@app.workflow(over=rings, calls=[profiler], maintain=[open_case])
async def investigate(ctx: Ctx, ring: Ring) -> str:
    profile = await ctx.compute(profiler, RingBrief(claims=ring.claims, total_cents=ring.total_cents), ring)
    # An unprofiled ring still needs an investigator.
    pattern = "unclear" if isinstance(profile, Undecided) else profile.pattern
    await ctx.maintain(open_case, Case(ring=ring.ring, claims=ring.claims, pattern=pattern))
    return pattern


@app.workflow(over=payable, commit=[pay])
async def settle(ctx: Ctx, payment: Payment) -> str:
    return await ctx.commit(pay, payment)
