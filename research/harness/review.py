"""Consult the incident desk only when the release fails its checks."""

import asyncio

from research.agents.model import Tape
from research.harness.lead import PATH, Route, lead, translate
from research.harness.oncall import (
    APPROVED,
    AVAILABLE,
    DUTIES,
    RULES,
    Kind,
    Recommendation,
    assess,
    recommend,
    recorded,
    signals,
    staff,
)


def specialists(release: str):
    judge = recorded(Tape())

    async def inspect(kind: Kind) -> Recommendation:
        if kind == "release":
            duty, evidence = DUTIES["release"], signals(release)
        else:
            duty, evidence = DUTIES["checkout"], signals("page")

        read = dict(enumerate(evidence)).get
        finding = await assess(RULES[kind], read, judge)
        return recommend(duty, finding)

    return inspect


async def main():
    instruction = "Review the release. If it fails, check whether customers are affected."
    route = await translate(Tape(path=PATH), instruction)
    scope = Route(first="release", then_on="blocked")

    for case in ("green", "red", "waiting"):
        review = await lead(instruction, route.choose, specialists(case), scope=scope)
        path = " -> ".join(f"{kind} {plan.status.verdict}" for kind, plan in review.reports)
        decision = staff(review.plans(), DUTIES, APPROVED, AVAILABLE)
        board = {bid.proposal.key: bid.proposal.target.engineer for bid in decision.accepted}
        print(case, path, review.state, board, sep=" | ")


if __name__ == "__main__":
    asyncio.run(main())
