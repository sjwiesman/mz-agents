"""Account health: the model explains a usage drop, and the customer team's work follows it.

    body:  investigate (step, keyed by account and week)  ->  CSM task, bug link, outreach draft (maintain)

Each row of `cs.usage_drops` is a case: an account whose sessions this week
fell more than 30% below last week's. `investigate` asks three observables at once
(usage by feature, the account's recent tickets, the week's release notes), and
the model reads all three and explains the drop. The step's arguments are the
account and the week, not the size of the drop: usage ticks in during the week,
which re-runs the body, but the sealed investigation answers without asking the
model again, and the work it declared is unchanged, so nothing is edited.
A drop in a later week is a new investigation.

For each effect, ask: if the reason for this goes away, should it be taken back?

- The CSM's task: yes. If usage recovers, nobody should chase a solved problem.
  Maintained, closed by its `undo=`, edited in place by its `update=`.
- The bug link, declared only when the model finds a bug behind the drop: yes.
  The link says "this account is hurt by this bug", which stops being true when
  the account recovers. Maintained.
- The outreach draft: yes. It is a draft for the CSM to send or not; an
  apology for a problem the customer no longer has should not be waiting in
  their outbox. Maintained.

Nothing is committed: every effect is a picture of the account's current
health. The case ends when the account's row leaves the view, and the engine
undoes what it maintained.
"""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any

from pydantic import BaseModel

from mz_agents.sdk import Ctx, Endpoint, Idempotent, Workflow, action, observable, view


class Drop(BaseModel):
    week: int
    drop_pct: int  # Moves as usage ticks in. Not an argument of the investigation.


class Account(BaseModel):
    name: str
    csm: str


class Findings(BaseModel):
    cause: str
    bug_id: str | None = None
    outreach: str


class Task(BaseModel):
    account_id: str
    owner: str
    text: str


class BugLink(BaseModel):
    account_id: str
    bug_id: str


class Draft(BaseModel):
    account_id: str
    to: str
    text: str


usage_drops = view("cs.usage_drops", key="account_id", row=Drop)
accounts = view("cs.accounts", key="account_id", row=Account)

wf = Workflow("account_health", cases=usage_drops, grace=timedelta(0))

# Stand-ins for the outside world, so the demo can steer and inspect them.
FEATURES: dict[tuple[str, int], dict[str, list[int]]] = {}  # (account, week) -> feature -> [last week, this week]
TICKETS: dict[str, list[dict]] = {}  # account -> [{week, subject}]
RELEASES: dict[int, list[dict]] = {}  # week -> [{version, feature, known_issue}]
TASKS: dict[str, str] = {}  # account -> task text
BUGS: set[tuple[str, str]] = set()  # (account, bug_id)
DRAFTS: dict[str, str] = {}  # account -> draft text
LOG: list[str] = []  # Every action and observable body that ran, in order.
PROMPTS: list[str] = []  # Every prompt the model was asked, so the demo can count what was paid for.


@observable("analytics.usage_by_feature", version="1")
async def usage_by_feature(account_id: str, week: int) -> dict[str, list[int]]:
    LOG.append("usage_by_feature")
    return FEATURES.get((account_id, week), {})


@observable("support.recent_tickets", version="1")
async def recent_tickets(account_id: str, week: int) -> list[dict]:
    LOG.append("recent_tickets")
    return [t for t in TICKETS.get(account_id, []) if week - 1 <= t["week"] <= week]


@observable("eng.release_notes", version="1")
async def release_notes(week: int) -> list[dict]:
    LOG.append("release_notes")
    return RELEASES.get(week, [])


def claude(prompt: str) -> Any:
    """A stand-in model: finds the feature that fell furthest, and blames a release when a ticket agrees."""
    PROMPTS.append(prompt)
    usage, tickets, releases = (json.loads(line.split(": ", 1)[1]) for line in prompt.splitlines()[1:4])
    falls = {f: (before - now) / before for f, (before, now) in usage.items() if before}
    worst = max(falls, key=lambda f: falls[f])
    if max(falls.values()) - min(falls.values()) < 0.2:  # Every feature fell alike: not a product problem.
        return {
            "cause": "usage fell evenly across features: a quiet week (holiday)",
            "outreach": "Hope the team had a good break. Anything we can help with as you ramp back up?",
        }
    for r in releases:
        if r["feature"] == worst and any(worst in t["subject"].lower() for t in tickets):
            return {
                "cause": f"{worst} fell {falls[worst]:.0%} after release {r['version']}; tickets report it",
                "bug_id": r["known_issue"],
                "outreach": f"We know {worst} has failed since {r['version']}; fix tracked as {r['known_issue']}.",
            }
    return {
        "cause": f"{worst} fell {falls[worst]:.0%}; no release or ticket explains it",
        "outreach": "How is it going?",
    }


@observable("llm.diagnose", version="fake-1")
async def diagnose(prompt: str) -> Findings:
    return claude(prompt)


def diagnose_prompt(account: str, week: int, usage: dict, tickets: list, releases: list) -> str:
    return (
        f"Explain why account {account}'s usage dropped in week {week}.\n"
        f"Usage by feature (last week, this week): {json.dumps(usage, sort_keys=True)}\n"
        f"Recent tickets: {json.dumps(tickets)}\n"
        f"Releases this week: {json.dumps(releases)}\n"
        f"Give the cause, the known issue to link if a bug explains it, and a short note to the customer."
    )


SETTLE = timedelta(seconds=1)
ONCE = Idempotent(ttl=timedelta(hours=24))


@action("crm.close_task", key=("account_id",), idempotency=ONCE)
async def close_task(args: Task, idempotency_key: str) -> None:
    LOG.append("close_task")
    TASKS.pop(args.account_id, None)


@action("crm.edit_task", key=("account_id",), idempotency=ONCE)
async def edit_task(args: Task, idempotency_key: str) -> None:
    LOG.append("edit_task")
    TASKS[args.account_id] = args.text


@action("crm.open_task", key=("account_id",), settle=SETTLE, idempotency=ONCE, undo=close_task, update=edit_task)
async def open_task(args: Task, idempotency_key: str) -> None:
    LOG.append("open_task")
    TASKS[args.account_id] = args.text


@action("bugs.unlink", key=("account_id", "bug_id"), idempotency=ONCE)
async def unlink_bug(args: BugLink, idempotency_key: str) -> None:
    LOG.append("unlink_bug")
    BUGS.discard((args.account_id, args.bug_id))


@action("bugs.link", key=("account_id", "bug_id"), settle=SETTLE, idempotency=ONCE, undo=unlink_bug)
async def link_bug(args: BugLink, idempotency_key: str) -> None:
    LOG.append("link_bug")
    BUGS.add((args.account_id, args.bug_id))


@action("email.discard_draft", key=("account_id",), idempotency=ONCE)
async def discard_draft(args: Draft, idempotency_key: str) -> None:
    LOG.append("discard_draft")
    DRAFTS.pop(args.account_id, None)


@action("email.edit_draft", key=("account_id",), idempotency=ONCE)
async def edit_draft(args: Draft, idempotency_key: str) -> None:
    LOG.append("edit_draft")
    DRAFTS[args.account_id] = args.text


@action("email.draft", key=("account_id",), settle=SETTLE, idempotency=ONCE, undo=discard_draft, update=edit_draft)
async def save_draft(args: Draft, idempotency_key: str) -> None:
    LOG.append("draft")
    DRAFTS[args.account_id] = args.text


@wf.step
async def investigate(ctx: Ctx, account_id: str, week: int) -> Findings:
    """Sealed once it returns: this week's explanation is never re-derived, however usage ticks."""
    usage, tickets, releases = await ctx.all(  # Independent lookups, asked in one round.
        ctx.observe(usage_by_feature, account_id, week),
        ctx.observe(recent_tickets, account_id, week),
        ctx.observe(release_notes, week),
    )
    return await ctx.observe(diagnose, diagnose_prompt(account_id, week, usage, tickets, releases))


@wf.run
async def watch(ctx: Ctx, drop: Drop) -> str:
    acct = ctx.rows(accounts)[ctx.key]
    found = await ctx.step(investigate, ctx.key, drop.week)
    ctx.maintain(open_task, Task(account_id=ctx.key, owner=acct.csm, text=f"Week {drop.week}: {found.cause}"))
    if found.bug_id is not None:
        ctx.maintain(link_bug, BugLink(account_id=ctx.key, bug_id=found.bug_id))
    ctx.maintain(save_draft, Draft(account_id=ctx.key, to=acct.name, text=found.outreach))
    return found.cause


ENDPOINT = Endpoint(
    [wf],
    actions=[open_task, edit_task, close_task, link_bug, unlink_bug, save_draft, edit_draft, discard_draft],
    observables=[usage_by_feature, recent_tickets, release_notes, diagnose],
    views=[usage_drops, accounts],
    code_version="account-health-1",
)
