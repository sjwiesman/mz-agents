"""Cloud environments: the lifecycle of a Materialize environment, from trial to paid or wiped.

    plan    -> limits (maintain, changed in place)
    ending  -> trial_ending email (commit)
    expired -> suspension (maintain) + trial_expired email (commit)
    wipe    -> wipe (commit, awaited), ctx.end("wiped")

Each environment is a case for as long as it exists. Its row in `cloud.lifecycle`
joins the environment with its billing plan, its trial grant and any request to
delete it, so the body sees one current picture: the plan ("trial_small",
"trial_large" or "paid"), where the trial is in its lifecycle, and whether a wipe
was asked for. Sales upgrades and extends trials by editing the trial grant. A
customer pays by getting a paid plan. No model is involved: the same engine runs
plain business logic.

For each effect, ask: if the reason for this goes away, should it be taken back?

- **Resource limits: yes, maintain.** They are a picture of the plan. When sales
  upgrades a trial or the customer pays, the case maintains the same business key
  with other args, and `update=change_limits` changes the limits in place rather
  than clearing them and setting them again.
- **Suspension: yes, maintain.** It holds because the trial ran out. When sales
  extends the trial, the phase goes back to "ending", the next run no longer
  declares the suspension, and the engine undoes it with `undo=resume`.
- **Emails: no, commit.** An email is a decision at a moment. Extending the trial
  does not unsend the warning, and a run that declares the warning again declares
  the same effect of the same case, so it is not sent twice.
- **Wipe: no, commit, and end.** Deleting data cannot be taken back. The body
  awaits the wipe, so the case's result "wiped" says the wipe happened, not only
  that it was decided. Then it commits the limits and the suspension, so the
  suspension of a lapsed trial stays, and returns `ctx.end("wiped")`: ending keeps
  nothing by itself. A customer's own deletion ends the case the
  same way; that run maintains nothing, so the case's limits are cleared as it ends.

The deadlines are in the cases view, not in the body. `phase` is computed with
temporal filters (`mz_now() >= ends_at - warn_before`, ...), so the row changes
when the clock passes a deadline, and a moved trial end moves every deadline.
The body never waits: every run returns, and every phase acts by itself. A body
that slept until each deadline in turn would make each later step wait for the
one before it. See `examples/workflows/dunning` for a body that sleeps through a schedule
whose steps do follow one another.

Serve it with `mz-workflows serve examples.workflows.cloud_environments.app:ENDPOINT`.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from mz_workflows import Ctx, Endpoint, Idempotent, NotIdempotent, Retry, Workflow, action, view

Plan = Literal["trial_small", "trial_large", "paid"]


class Environment(BaseModel):
    customer: str
    plan: Plan
    phase: Literal["active", "ending", "expired", "wipe"]  # Always "active" once paid.
    wipe_requested: bool


class Limits(BaseModel):
    env_id: str
    plan: Plan
    max_cluster_size: str
    max_clusters: int


class Suspension(BaseModel):
    env_id: str


class Wipe(BaseModel):
    env_id: str


class Email(BaseModel):
    env_id: str
    kind: Literal["trial_ending", "trial_expired"]
    customer: str


LIMITS: dict[Plan, tuple[str, int]] = {"trial_small": ("25cc", 1), "trial_large": ("200cc", 2), "paid": ("3200cc", 50)}

lifecycle = view("cloud.lifecycle", key="env_id", row=Environment)

wf = Workflow("environment", cases=lifecycle, grace=timedelta(0))

# Stand-in for the cloud control plane and the mailer, so the demo can inspect what was done.
SENT: list[tuple[str, dict]] = []  # (action, args), in the order they ran.

RETRY = Retry(max_attempts=5, backoff=timedelta(seconds=1))
SETTLE = timedelta(seconds=1)  # Production would wait longer, say a minute, so a quick correction sends nothing.
DAY = timedelta(days=1)


@action("cloud.clear_limits", key=("env_id",), idempotency=Idempotent(ttl=DAY), retry=RETRY)
async def clear_limits(args: Limits, idempotency_key: str) -> None:
    SENT.append(("cloud.clear_limits", args.model_dump()))


@action("cloud.change_limits", key=("env_id",), idempotency=Idempotent(ttl=DAY), retry=RETRY)
async def change_limits(args: Limits, idempotency_key: str) -> None:
    SENT.append(("cloud.change_limits", args.model_dump()))


@action(
    "cloud.set_limits",
    key=("env_id",),
    settle=SETTLE,
    idempotency=Idempotent(ttl=DAY),
    retry=RETRY,
    undo=clear_limits,
    update=change_limits,
)
async def set_limits(args: Limits, idempotency_key: str) -> None:
    SENT.append(("cloud.set_limits", args.model_dump()))


@action("cloud.resume", key=("env_id",), idempotency=Idempotent(ttl=DAY), retry=RETRY)
async def resume(args: Suspension, idempotency_key: str) -> None:
    SENT.append(("cloud.resume", args.model_dump()))


@action("cloud.suspend", key=("env_id",), settle=SETTLE, idempotency=Idempotent(ttl=DAY), retry=RETRY, undo=resume)
async def suspend(args: Suspension, idempotency_key: str) -> None:
    SENT.append(("cloud.suspend", args.model_dump()))


@action("cloud.wipe", key=("env_id",), settle=SETTLE, idempotency=Idempotent(ttl=DAY), retry=RETRY)
async def wipe(args: Wipe, idempotency_key: str) -> None:
    SENT.append(("cloud.wipe", args.model_dump()))


@action("email.send", key=("env_id", "kind"), settle=SETTLE, idempotency=NotIdempotent())
async def send_email(args: Email, idempotency_key: str) -> None:
    SENT.append(("email.send", args.model_dump()))


@wf.run
async def run_environment(ctx: Ctx, env: Environment) -> str:
    if env.wipe_requested:
        await ctx.commit(wipe, Wipe(env_id=ctx.key))
        return ctx.end("wiped")

    size, clusters = LIMITS[env.plan]
    limits = Limits(env_id=ctx.key, plan=env.plan, max_cluster_size=size, max_clusters=clusters)
    ctx.maintain(set_limits, limits)
    if env.plan == "paid":
        return "paid"
    if env.phase == "active":
        return "trial"

    ctx.commit(send_email, Email(env_id=ctx.key, kind="trial_ending", customer=env.customer))
    if env.phase == "ending":
        return "trial ending"

    suspension = Suspension(env_id=ctx.key)
    ctx.maintain(suspend, suspension)
    ctx.commit(send_email, Email(env_id=ctx.key, kind="trial_expired", customer=env.customer))
    if env.phase == "expired":
        return "suspended"

    await ctx.commit(wipe, Wipe(env_id=ctx.key))
    ctx.commit(set_limits, limits)  # Ending keeps nothing by itself: what stays is committed.
    ctx.commit(suspend, suspension)
    return ctx.end("wiped")


ENDPOINT = Endpoint(
    [wf],
    actions=[set_limits, change_limits, clear_limits, suspend, resume, wipe, send_email],
    views=[lifecycle],
    code_version="cloud-environments-1",
)
