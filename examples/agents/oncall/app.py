"""On-call triage: a model asks three slow, flaky outside services at once, and pages from what they say.

    cases: ops.firing_alerts (an alert that is firing)
    turn 1:  error_rate (refreshed) | recent_deploys (may fail) | cloud_status (may hang)   -- in parallel
    then:    last_change (a view), page_oncall (maintained, severity updated in place)  ->  Assessment

Restate's AI agent material is about tool calls that misbehave: a call that
fails and is retried, a call that never answers and is raced against a timer,
several calls fanned out at once, and an agent that keeps working on a problem
over time. This is that agent on `mz_workflows.agents`. Each firing alert is a
case. The model triages it with three `@observable`s, all asked in its first turn,
and pages the on-call team at a severity it picks.

What the entries show:

- `Observe(error_rate, bind=..., expire_after=REFRESH)`. The error rate is an
  observation, not a judgment: it expires and is fetched again. A refreshed
  answer equal to the last one changes nothing, and no model is asked. One
  that differs re-runs the body, every model turn before the one that saw it
  replays from the record, and the model is asked again from there. So the
  page follows the error rate with no table changing at all: it is raised to
  sev1 in place (`update=`), and resolved (`undo=`) when the service recovers.
- `Observe(recent_deploys, ..., show_errors=True)`. The deploy tracker does not
  know services that ship from the legacy pipeline, and says so with
  `PermanentError`: an error answer, recorded, which the model is told in the
  tracker's own words. For another service the tracker drops the connection
  once: `retry=` tries again, and the model sees only the answer. When the
  tracker cannot help, the model falls back on the change calendar, a view.
- `Observe(cloud_status, ..., timeout=VENDOR_TIMEOUT, show_errors=True)`. The
  cloud vendor's status page can hang. Past the timeout the model is told it
  got no answer and goes on without it. The deadline is fixed when the call is
  first awaited, so an answer that arrives later is never shown.
- `Maintain(page, bind={"alert_id", "team"})`. The case fixes which alert and
  which team; the model chooses the severity and writes the note. Severity is
  part of what a page is, so a new one goes through the action's `update=`.
  The note is `detail=`: worded differently on a later run, it changes nothing.

For each effect, ask: if the reason for this goes away, should it be taken back?

- The page: yes. Maintained, resolved by `undo=` when the model no longer asks
  for it or the alert stops firing.

The model is a deterministic stand-in, `moves`. Settle windows are a second so the demo runs quickly.
"""

from __future__ import annotations

import asyncio
import re
from collections import Counter
from datetime import timedelta
from typing import Any, Literal

from pydantic import BaseModel, Field

from examples.models import model
from mz_workflows import Ctx, Endpoint, Idempotent, PermanentError, Retry, Workflow, action, observable, view
from mz_workflows.agents import Maintain, Observe, Read, run_agent
from mz_workflows.agents.testing import Turn

REFRESH = timedelta(seconds=15)  # How often the error rate is fetched again while an alert fires.
VENDOR_TIMEOUT = timedelta(seconds=5)  # How long to wait for the cloud vendor's status page.
SEV1_PCT, SEV2_PCT = 20.0, 2.0  # The stand-in model's thresholds, in percent of requests failing.

SYSTEM = (
    "You are the on-call triage assistant. An alert is firing. Check the service's error rate, its most "
    "recent deploy and the cloud provider's status for its region; ask for all three at once. Some of these "
    "services are slow or unreliable: if one fails or does not answer, work with what you have, and when the "
    "deploy tracker cannot help, look at the change calendar instead. Page the on-call team at sev1 when "
    "customers are broadly affected, sev2 when the service is degraded, and do not page when it is healthy. "
    "Then give your assessment."
)


class Alert(BaseModel):
    service: str
    region: str
    signal: str
    team: str


class Change(BaseModel):
    summary: str
    at: str


class Assessment(BaseModel):
    """The triage of the alert."""

    severity: Literal["sev1", "sev2", "none"]
    summary: str


class Page(BaseModel):
    alert_id: str
    team: str
    severity: Literal["sev1", "sev2"] = Field(description="sev1: customers broadly affected. sev2: degraded.")
    note: str = Field(description="What the responder should know first, in a sentence or two.")


firing_alerts = view("ops.firing_alerts", key="alert_id", row=Alert)
last_change = view(
    "ops.last_change",
    key="service",
    row=Change,
    description="The most recent entry in the change calendar for this alert's service.",
)

wf = Workflow("oncall_triage", cases=firing_alerts, grace=timedelta(0))

# Stand-ins for the outside world, so the demo can steer and inspect them.
ERROR_RATE: dict[str, float] = {}  # service -> percent of requests failing now
DEPLOYS: dict[str, dict] = {}  # service -> its most recent deploy
LEGACY: set[str] = set()  # services the deploy tracker does not know
FLAKY: Counter[str] = Counter()  # service -> how many more times the deploy tracker drops the connection
STATUS: dict[str, str] = {}  # region -> what the vendor's status page says
SLOW: set[str] = set()  # regions whose status page hangs until VENDOR is set
VENDOR: asyncio.Event | None = None  # Set by the demo: a hanging status page answers at last.
RAN: Counter[str] = Counter()  # How often each observable body ran.
PAGES: dict[str, str] = {}  # alert_id -> severity, as the paging system sees it
LOG: list[str] = []  # Every paging call, in order.
SENT: list[dict] = []  # The args of every page and repage, as the paging system got them.
PROMPTS: list[dict] = []  # Every request the model was asked, so the demo can count what was paid for.


@observable(
    "metrics.error_rate",
    version="1",
    description="The service's error rate now: the percent of requests that failed in the last five minutes.",
)
async def error_rate(service: str) -> dict:
    RAN["error_rate"] += 1
    return {"service": service, "errors_pct": ERROR_RATE[service]}


@observable(
    "deploys.recent",
    version="1",
    retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=200)),
    description="The service's most recent deploy, from the deploy tracker: version and minutes ago.",
)
async def recent_deploys(service: str) -> dict:
    RAN["recent_deploys"] += 1
    if service in LEGACY:
        raise PermanentError(f"{service} ships from the legacy pipeline, which the deploy tracker does not record")
    if FLAKY[service] > 0:
        FLAKY[service] -= 1
        raise ConnectionError("deploy tracker: connection reset by peer")
    return DEPLOYS[service]


@observable(
    "vendor.cloud_status",
    version="1",
    description="The cloud provider's public status page for this alert's region.",
)
async def cloud_status(region: str) -> str:
    RAN["cloud_status"] += 1
    if region in SLOW and VENDOR is not None:
        await VENDOR.wait()
    return STATUS.get(region, "all systems operational")


SETTLE = timedelta(seconds=1)
ONCE = Idempotent(ttl=timedelta(hours=24))


@action("oncall.resolve", key=("alert_id",), idempotency=ONCE)
async def resolve(args: Page, idempotency_key: str) -> None:
    LOG.append(f"resolve {args.alert_id}")
    PAGES.pop(args.alert_id, None)


@action("oncall.repage", key=("alert_id",), idempotency=ONCE)
async def repage(args: Page, idempotency_key: str) -> None:
    LOG.append(f"repage {args.alert_id} {args.severity}")
    SENT.append(args.model_dump())
    PAGES[args.alert_id] = args.severity


@action(
    "oncall.page",
    key=("alert_id",),
    settle=SETTLE,
    idempotency=ONCE,
    undo=resolve,
    update=repage,
    detail=("note",),  # Wording: a page with another note is the same page.
    description="Page this alert's on-call team.",
)
async def page(args: Page, idempotency_key: str) -> None:
    LOG.append(f"page {args.alert_id} {args.severity}")
    SENT.append(args.model_dump())
    PAGES[args.alert_id] = args.severity


def moves(turn: Turn) -> list[tuple[str, Any]] | str:
    """A stand-in model: asks the three services at once, falls back on the change calendar when the
    deploy tracker fails, then pages by the error rate. For payments it first tries to check another
    region's status page, which the entry does not allow, and asks again without it."""
    facts = dict(re.findall(r"(\w+)=(\S+)", turn.brief))
    if turn.number == 0:
        status = {"region": "us-east-1"} if facts["service"] == "payments" else {}
        return [("error_rate", {}), ("recent_deploys", {}), ("cloud_status", status)]
    if "not permitted" in str(turn.seen.get("cloud_status")) and len(turn.calls) == 3:
        return [("cloud_status", {})]
    if "recent_deploys" in turn.errors and "last_change" not in turn.seen:
        return [("last_change", {})]
    pct = turn.ok["error_rate"]["errors_pct"]
    severity = "sev1" if pct >= SEV1_PCT else "sev2" if pct >= SEV2_PCT else "none"
    known = [f"{pct}% of requests failing"]
    if "recent_deploys" in turn.ok:
        known.append(
            f"deployed {turn.ok['recent_deploys']['version']} {turn.ok['recent_deploys']['minutes_ago']} min ago"
        )
    elif isinstance(turn.seen.get("last_change"), dict):
        known.append(f"last change: {turn.seen['last_change']['summary']}")
    known.append("cloud status unknown" if "cloud_status" in turn.errors else f"cloud: {turn.ok['cloud_status']}")
    summary = "; ".join(known)
    answer = ("final_result", {"severity": severity, "summary": summary})
    if severity == "none":
        return [answer]
    return [("page_oncall", {"severity": severity, "note": summary}), answer]


LLM = model("llm.triage", moves, version="triage-stand-in-1", asked=PROMPTS)


@wf.run
async def triage(ctx: Ctx, alert: Alert) -> Assessment:
    result = await run_agent(
        ctx,
        LLM,
        f"alert={ctx.key} service={alert.service} region={alert.region} signal={alert.signal}",
        instructions=SYSTEM,
        output=Assessment,
        tools=[
            Observe(error_rate, bind={"service": alert.service}, expire_after=REFRESH),
            Observe(recent_deploys, bind={"service": alert.service}, show_errors=True),
            Observe(cloud_status, bind={"region": alert.region}, timeout=VENDOR_TIMEOUT, show_errors=True),
            Read(last_change, key=alert.service, fields=("summary", "at"), missing="no change recorded"),
            Maintain(page, bind={"alert_id": ctx.key, "team": alert.team}, name="page_oncall"),
        ],
    )
    return result.output


ENDPOINT = Endpoint(
    [wf],
    actions=[page, repage, resolve],
    observables=[LLM, error_rate, recent_deploys, cloud_status],
    views=[firing_alerts, last_change],
    code_version="agent-oncall-1",
)
