"""Incident triage: the model queries the telemetry until it knows the cause, then pages the owning team.

    body:  ctx.loop (model picks a read-only query, or concludes)  ->  status update (commit)
           ->  page the owning team's on-call (maintain)  ->  end on resolution

Each row of `ops.incidents_opened` is a case. The rows are written once and
never change, so the case's input never changes. That matters for the loop: a
`ctx.loop` is reused only while the body's input and `init` are unchanged.

The model investigates in a `ctx.loop`. Each iteration asks it for the next
move, a SQL query against the telemetry (run by `run_query`, read-only), or a
conclusion: the cause, the owning team and the severity. Each iteration is a
sealed checkpoint. Once the conclusion's iteration is sealed, every later run
skips the loop: an on-call handoff re-runs the body and re-routes the page
without asking the model, or querying the telemetry, again. Telemetry keeps
arriving, but the body never reads it with `ctx` (only the query observable does, and
its answers are recorded), so it wakes nothing.

For each effect, ask: if the reason for this goes away, should it be taken back?

- The status update: no. Customers have read "we are investigating"; it is
  part of the incident's record. Committed, once per incident and kind.
- The page: yes. A page asks a person to act now. When the incident resolves,
  or the on-call rotation hands over, the old page must be resolved, not left
  ringing. Maintained, with `undo=` resolving it. When a resolution row
  appears, the body commits a "resolved" update and returns `ctx.end` without
  declaring the page, so the engine resolves it.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta
from typing import Any, Literal

import psycopg
from pydantic import BaseModel

from mz_workflows import Ctx, Endpoint, Idempotent, PermanentError, Workflow, action, observable, view
from mz_workflows.runtime.sqltext import trusted

MAX_STEPS = 8  # Model moves per investigation, at most.


class Incident(BaseModel):
    service: str
    title: str
    opened_at: datetime


class Conclusion(BaseModel):
    cause: str
    team: str
    severity: Literal["sev1", "sev2", "sev3"]


class Move(BaseModel):
    kind: Literal["query", "conclude"]
    sql: str | None = None
    conclusion: Conclusion | None = None


class Notebook(BaseModel):
    """The loop's state: every query so far with its rows, then the conclusion."""

    queries: list[dict] = []
    conclusion: Conclusion | None = None


class OnCall(BaseModel):
    engineer: str


class Resolution(BaseModel):
    note: str


class Status(BaseModel):
    incident_id: str
    kind: Literal["investigating", "resolved"]
    text: str


class Page(BaseModel):
    incident_id: str
    team: str
    engineer: str
    severity: str
    summary: str


incidents = view("ops.incidents_opened", key="incident_id", row=Incident)
oncall = view("ops.oncall", key="team", row=OnCall)
resolutions = view("ops.resolutions", key="incident_id", row=Resolution)

wf = Workflow("incident_triage", cases=incidents, grace=timedelta(0))

# Stand-ins for the outside world, so the demo can steer and inspect them.
DATABASE_URL: str = ""  # Where run_query reads the telemetry. The demo sets it.
QUERIES: list[str] = []  # Every query run_query ran.
STATUS: list[dict] = []
PAGES: set[tuple[str, str]] = set()  # (incident, engineer) paged and not yet resolved
LOG: list[str] = []
PROMPTS: list[str] = []  # Every prompt the model was asked, so the demo can count what was paid for.


@observable("telemetry.run_query", version="1")
async def run_query(sql: str) -> list[list[Any]]:
    """Runs one SELECT in a read-only transaction. Values come back as JSON: ints and floats stay, the rest are text."""
    if not re.match(r"\s*select\b", sql, re.IGNORECASE) or ";" in sql:
        raise PermanentError("only a single SELECT is allowed")
    QUERIES.append(sql)
    async with await psycopg.AsyncConnection.connect(DATABASE_URL) as conn:
        await conn.set_read_only(True)
        rows = await (await conn.execute(trusted(sql))).fetchall()  # The model wrote it; it is one SELECT, read-only.
    return [[v if isinstance(v, int | float) or v is None else str(v) for v in row] for row in rows]


def claude(prompt: str) -> Any:
    """A stand-in model: finds the noisiest service, its latest deploy and its owner, then concludes."""
    PROMPTS.append(prompt)
    results = [json.loads(line.split(" -> ", 1)[1]) for line in prompt.splitlines() if " -> " in line]
    if not results:
        return {
            "kind": "query",
            "sql": "SELECT service, sum(errors) AS n FROM ops.errors GROUP BY service ORDER BY n DESC LIMIT 3",
        }
    service, errors = results[0][0]
    if len(results) == 1:
        latest = "ORDER BY deployed_at DESC LIMIT 1"
        sql = f"SELECT version, deployed_at FROM ops.deploys WHERE service = '{service}' {latest}"
        return {"kind": "query", "sql": sql}
    if len(results) == 2:
        return {"kind": "query", "sql": f"SELECT team FROM ops.service_owners WHERE service = '{service}'"}
    (version, deployed_at), (team,) = results[1][0], results[2][0]
    cause = f"{service} is failing ({errors} errors) since deploy {version} at {deployed_at[11:16]}"
    severity = "sev1" if errors >= 500 else "sev2"
    return {"kind": "conclude", "conclusion": {"cause": cause, "team": team, "severity": severity}}


@observable("llm.next_query", version="fake-1")
async def next_query(prompt: str) -> Move:
    return claude(prompt)


def prompt_for(inc: Incident, notebook: Notebook) -> str:
    lines = [f"Incident on {inc.service}: {inc.title}. Find the cause with read-only SQL over ops.*, then conclude."]
    lines += [f"{q['sql']} -> {json.dumps(q['rows'])}" for q in notebook.queries]
    return "\n".join(lines)


ONCE = Idempotent(ttl=timedelta(hours=24))


@action("statuspage.post", key=("incident_id", "kind"), settle=timedelta(seconds=1), idempotency=ONCE)
async def post_status(args: Status, idempotency_key: str) -> None:
    LOG.append(f"status {args.kind}")
    STATUS.append(args.model_dump())


@action("pager.resolve", key=("incident_id",), idempotency=ONCE)
async def resolve_page(args: Page, idempotency_key: str) -> None:
    LOG.append(f"resolve {args.engineer}")
    PAGES.discard((args.incident_id, args.engineer))


@action("pager.page", key=("incident_id",), settle=timedelta(seconds=1), idempotency=ONCE, undo=resolve_page)
async def page(args: Page, idempotency_key: str) -> None:
    LOG.append(f"page {args.engineer}")
    PAGES.add((args.incident_id, args.engineer))


@wf.run
async def triage(ctx: Ctx, inc: Incident) -> str:
    investigation = ctx.loop("investigate", init=Notebook())
    async for it in investigation:
        move = await ctx.observe(next_query, prompt_for(inc, it.state))
        if move.kind == "conclude" or move.sql is None or len(it.state.queries) >= MAX_STEPS:
            it.state = Notebook(queries=it.state.queries, conclusion=move.conclusion)
            it.stop()
            continue
        rows = await ctx.observe(run_query, move.sql)
        it.state = Notebook(queries=[*it.state.queries, {"sql": move.sql, "rows": rows}])
    found = investigation.state.conclusion
    if found is None:
        return "no conclusion"  # Left for a person: nothing is paged.

    summary = f"{found.severity}: {found.cause}"
    ctx.commit(post_status, Status(incident_id=ctx.key, kind="investigating", text=f"Investigating: {inc.title}."))
    resolved = ctx.rows(resolutions).get(ctx.key)
    if resolved is not None:
        ctx.commit(post_status, Status(incident_id=ctx.key, kind="resolved", text=f"Resolved: {resolved.note}"))
        return ctx.end(summary)  # The page is not declared, so the engine resolves it.
    who = ctx.rows(oncall)[found.team]
    ctx.maintain(
        page,
        Page(incident_id=ctx.key, team=found.team, engineer=who.engineer, severity=found.severity, summary=summary),
    )
    return summary


ENDPOINT = Endpoint(
    [wf],
    actions=[post_status, page, resolve_page],
    observables=[run_query, next_query],
    views=[incidents, oncall, resolutions],
    code_version="incident-triage-1",
)
