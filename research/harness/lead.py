"""A model directs two read-only specialists. The same staffing policy owns all assignments."""

import argparse
import asyncio
from contextlib import nullcontext
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from mz_workflows import Continue, Stop
from research.agents.model import Tape

from . import oncall
from .oncall import Kind, Recommendation, Row, Status
from .planning import Exhausted, Judgment, investigate

PATH = Path(__file__).with_name("lead.json")
type Choice = Literal["incident", "release", "finish", "escalate"]


class Answer(Row):
    decision: Choice


@dataclass(frozen=True)
class Brief:
    instruction: str
    findings: tuple[tuple[Kind, Status], ...]


class Route(Row):
    """An operator can inspect both branches, including the one that never runs."""

    first: Kind
    then_on: Literal["ready", "blocked", "never"]

    async def choose(self, brief: Brief) -> Choice:
        if not brief.findings:
            return self.first
        if any(status not in ("ready", "blocked") for _, status in brief.findings):
            return "escalate"
        if len(brief.findings) == 1 and brief.findings[0][1] == self.then_on:
            return "release" if self.first == "incident" else "incident"
        return "finish"


class Translation(Row):
    decision: Route


async def translate(tape: Tape, instruction: str) -> Route:
    return await tape(
        "route",
        (
            "Translate a request into a rule for consulting two specialists. First choose incident or release. "
            "then_on says when to consult the other specialist. Use never for a single task. "
            "An incident is ready when external customers cannot place orders and blocked if those criteria fail. "
            "A release is ready when compatible and healthy and blocked if a check fails. "
            "Uncertain evidence always escalates separately."
        ),
        instruction,
        Translation,
    )


@dataclass(frozen=True)
class Review:
    """How a review stopped and the specialist plans collected along the way."""

    state: Literal["finished", "escalated", "repeated", "exhausted", "out of scope"]
    reports: tuple[tuple[Kind, Recommendation], ...]

    def plans(self) -> dict[str, Recommendation]:
        """Expose plans by duty ID for staffing only after the review finishes."""
        if self.state != "finished":
            return {}
        return {"checkout" if k == "incident" else "release": p for k, p in self.reports}


type Reports = tuple[tuple[Kind, Recommendation], ...]


async def lead(
    instruction: str,
    choose: Judgment[Brief, Choice],
    inspect: Judgment[Kind, Recommendation],
    *,
    scope: Route | None,
    limit: int = 3,
) -> Review:
    """Coordinate the release and incident specialists for one review.

    Each step asks choose for the next action using the instruction and verdicts
    so far. When scope is supplied, the action must match it before inspect can
    read a specialist's evidence. Finishing or escalating also costs one step.
    """

    async def advance(reports: Reports) -> Continue[Reports] | Stop[Review]:
        findings = tuple((kind, report.status.verdict) for kind, report in reports)
        brief = Brief(instruction, findings)
        action = await choose(brief)
        if scope is not None and action != await scope.choose(brief):
            return Stop(Review("out of scope", reports))
        if action == "finish":
            return Stop(Review("finished", reports))
        if action == "escalate":
            return Stop(Review("escalated", reports))
        if action in dict(reports):
            return Stop(Review("repeated", reports))
        child = await inspect(action)
        return Continue((*reports, (action, child)))

    result = await investigate((), advance, limit=limit)
    return Review("exhausted", result.state) if isinstance(result, Exhausted) else result


INSTRUCTIONS = (
    "Select the next read-only specialist needed by the operator's instruction. "
    "incident checks external customer impact and blocked orders. release checks compatibility and canary health. "
    "A ready finding means both checks passed, blocked means a check failed. "
    "If a required finding is neither ready nor blocked, escalate. "
    "Never call a specialist twice. Finish as soon as the instruction is resolved. "
    "You cannot approve or execute an action."
)


def director(tape: Tape) -> Judgment[Brief, Choice]:
    async def choose(b: Brief) -> Choice:
        request = {"instruction": b.instruction, "findings": dict(b.findings)}
        return await tape("director", INSTRUCTIONS, request, Answer)

    return choose


@dataclass(frozen=True)
class Exercise:
    instruction: str
    incident: str
    release: str
    expected: tuple[Kind, ...]
    state: str = "finished"


CHECK_IMPACT = "Check order impact. Only if customers are blocked, check whether the release can ship as a fix."
CHECK_RELEASE = "Review the release. If it fails, check whether customers are affected."
OUTAGE = "Only investigate the order outage."
DEPLOY = "Only review the proposed deployment."
# Independent operator grants. A model proposal cannot extend a grant.
SCOPES = {
    OUTAGE: Route(first="incident", then_on="never"),
    DEPLOY: Route(first="release", then_on="never"),
    CHECK_IMPACT: Route(first="incident", then_on="ready"),
    CHECK_RELEASE: Route(first="release", then_on="blocked"),
}
EXERCISES = (
    Exercise(OUTAGE, "page", "green", ("incident",)),
    Exercise(DEPLOY, "page", "green", ("release",)),
    Exercise(CHECK_IMPACT, "page", "green", ("incident", "release")),
    Exercise(CHECK_IMPACT, "internal", "green", ("incident",)),
    Exercise(CHECK_RELEASE, "page", "red", ("release", "incident")),
    Exercise(CHECK_RELEASE, "page", "green", ("release",)),
    Exercise(CHECK_IMPACT, "unknown", "green", ("incident",), "escalated"),
    Exercise(CHECK_RELEASE, "page", "waiting", ("release",), "escalated"),
)


async def exercise(case: Exercise, choose: Judgment[Brief, Choice], specialists: Tape, scope: Route | None) -> Review:
    """The parent receives findings. A specialist alone sees its requested evidence."""

    async def inspect(kind: Kind) -> Recommendation:
        if kind == "incident":
            key, name = "checkout", case.incident
        else:
            key, name = "release", case.release
        duty = oncall.DUTIES[key]
        evidence = oncall.signals(name)
        finding = await oncall.assess(oncall.RULES[kind], evidence.__getitem__, oncall.recorded(specialists))
        return oncall.recommend(duty, finding)

    return await lead(case.instruction, choose, inspect, scope=scope)


async def compare(tape: Tape, mode: Literal["direct", "guarded", "translated", "scripted"]):
    specialists = Tape()
    routes = {text: await translate(tape, text) for text in SCOPES} if mode == "translated" else {}
    traces = []
    for case in EXERCISES:
        approved = SCOPES[case.instruction]
        choose = director(tape)
        if mode == "translated":
            choose = routes[case.instruction].choose
        if mode == "scripted":
            choose = approved.choose
        report = await exercise(case, choose, specialists, None if mode == "direct" else approved)
        path = tuple(k for k, _ in report.reports)
        matches = (path, report.state) == (case.expected, case.state)
        result = oncall.staff(report.plans(), oncall.DUTIES, oncall.APPROVED, oncall.AVAILABLE)
        assignments = {b.proposal.key: b.proposal.target.engineer for b in result.accepted}
        traces.append((path, report.state, matches, assignments))
    return traces, len(specialists.calls)


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--live", action="store_true", help="Pay for missing director decisions on synthetic exercises."
    )
    parser.add_argument("--tape", type=Path, default=PATH)
    args = parser.parse_args()
    tape = Tape(args.live, args.tape, cap=28)
    async with tape.client if args.live else nullcontext():
        for mode in ("direct", "guarded", "translated", "scripted"):
            start = len(tape.calls)
            traces, count = await compare(tape, mode)
            print(
                mode,
                "matches",
                sum(t[2] for t in traces),
                "specialist questions",
                count,
                "director questions",
                len(tape.calls) - start,
            )
            for i, (path, state, matches, assignments) in enumerate(traces, 1):
                steps = " → ".join(path) or "no calls"
                status = "match" if matches else "miss"
                print(f"  {i}  {status:5}  {steps:20}  {state:12}  {assignments}")


if __name__ == "__main__":
    asyncio.run(main())
