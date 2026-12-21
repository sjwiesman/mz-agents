"""An incident and a release share an on-call pool. Neither planner owns an engineer."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Literal

from pydantic import BaseModel, ConfigDict

from mz_workflows import Continue, Stop
from research.agents.judgments import POLICY, Result, Verdict, cases
from research.agents.model import Tape

from .admission import Claim, Decision, Selector, Terms, admit, best
from .planning import Exhausted, Judgment, Plan, Proposal, investigate

type Kind = Literal["incident", "release"]
type Status = Literal["ready", "blocked", "unclear", "missing", "exhausted"]


class Row(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class Duty(Row):
    id: str
    kind: Kind
    revision: int
    primary: str
    backup: str | None = None


class Signal(Row):
    revision: int
    text: str


class Question(Row):
    rule: str
    evidence: str


class Approval(Row):
    revision: int
    versions: tuple[int, ...]


@dataclass(frozen=True)
class Finding:
    verdict: Status
    versions: tuple[int, ...]


@dataclass(frozen=True)
class Assignment:
    duty: str
    engineer: str
    basis: Approval


type Recommendation = Plan[Finding, Assignment]
type Lookup = Callable[[int], Signal | None]


def recorded(tape: Tape) -> Judgment[Question, Verdict]:
    async def ask(question: Question) -> Verdict:
        return await tape("specialist", POLICY, [question.model_dump()], Result)

    return ask


async def assess(
    rules: tuple[str, ...], read: Lookup, judge: Judgment[Question, Verdict], *, limit: int = 4
) -> Finding:
    """Read one gate at a time. Never project the roster, approval or priority to the judge."""
    if not rules:
        raise ValueError("an empty policy cannot authorize a request")

    async def advance(versions: tuple[int, ...]) -> Continue[tuple[int, ...]] | Stop[Finding]:
        position = len(versions)
        signal = read(position)
        if signal is None:
            return Stop(Finding("missing", versions))
        basis = (*versions, signal.revision)
        answer = await judge(Question(rule=rules[position], evidence=signal.text))
        if answer != "ready" or len(basis) == len(rules):
            return Stop(Finding(answer, basis))
        return Continue(basis)

    result = await investigate((), advance, limit=limit)
    if isinstance(result, Exhausted):
        return Finding("exhausted", result.state)
    return result


def recommend(duty: Duty, finding: Finding) -> Recommendation:
    if finding.verdict != "ready":
        return Plan(finding)
    basis = Approval(revision=duty.revision, versions=finding.versions)
    options = tuple(
        Proposal(duty.id, Assignment(duty.id, person, basis)) for person in (duty.primary, duty.backup) if person
    )
    return Plan(finding, options)


def staff(
    plans: Mapping[str, Recommendation],
    duties: Mapping[str, Duty],
    approvals: Mapping[str, Approval],
    available: tuple[str, ...],
    *,
    select: Selector[Assignment] = best,
) -> Decision[Assignment]:
    """The incident lead approves either eligible engineer for an exact evidence revision."""

    def authorized(p: Proposal[Assignment]) -> str | None:
        task = duties.get(p.key)
        a = p.target
        if not task or a.duty != p.key or a.engineer not in (task.primary, task.backup):
            return "ineligible engineer"
        plan = plans.get(p.key)
        if not plan or plan.status != Finding("ready", a.basis.versions) or p not in plan.proposals:
            return "missing current finding"
        if task.revision != a.basis.revision or approvals.get(p.key) != a.basis:
            return "needs current approval"
        return None

    def quote(p: Proposal[Assignment]) -> Terms:
        task = duties[p.key]
        priority = 100 if task.kind == "incident" else 60
        return Terms(priority - int(p.target.engineer != task.primary), (Claim(p.target.engineer),))

    return admit(
        (p for plan in plans.values() for p in plan.proposals),
        guards=(authorized,),
        quote=quote,
        limits=dict.fromkeys(available, 1),
        select=select,
    )


# Fixtures reuse the authored rules and evidence. No gold labels enter the workflow.
SCENARIOS = {c.name: c for c in cases() if c.domain in ("incident", "release")}
RULES = {c.domain: (c.a.rule, c.b.rule) for c in SCENARIOS.values()}


def signals(name: str, revision: int = 1) -> tuple[Signal, Signal]:
    case = SCENARIOS[name]
    return Signal(text=case.a.evidence, revision=revision), Signal(text=case.b.evidence, revision=revision)


DUTIES = {
    "checkout": Duty(id="checkout", kind="incident", revision=1, primary="Jo", backup="Sam"),
    "release": Duty(id="release", kind="release", revision=1, primary="Jo"),
}
APPROVED = dict.fromkeys(DUTIES, Approval(revision=1, versions=(1, 1)))
AVAILABLE = ("Jo", "Sam")
