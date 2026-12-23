"""Take unhealthy hosts out of service, but never too many at once.

The agent reads what it needs, drains a host if the ledger allows it, and pages a person if not.
A recovered host leaves the view, and that puts it back in service.
"""

from pydantic import BaseModel

from examples.agents import provider
from examples.agents.oncall.script import reply
from mz_workflows import App, Ctx, EffectFailed, Live, ReadCtx
from mz_workflows.agents import ToolError


class Alert(BaseModel):
    host: str
    cluster: str
    symptom: str


class Cluster(BaseModel):
    cluster: str
    may_drain: Live


class Deploy(BaseModel):
    host: str
    version: str
    minutes_ago: int


class Drain(BaseModel):
    host: str
    cluster: str


class Page(BaseModel):
    host: str
    summary: str


class Report(BaseModel):
    cause: str
    drained: bool


app = App("oncall-1")
alerts = app.view("app.alerts", "host", Alert)
clusters = app.view("app.clusters", "cluster", Cluster)
deploys = app.view("app.latest_deploys", "host", Deploy)
model = app.model("model", provider.adapter(reply))
out_of_service = app.pool("out_of_service", over=clusters, limit="may_drain")


@app.allocation(key=lambda drain: drain.host)
def permit(drain: Drain):
    yield out_of_service.take(drain.cluster, 1)


@app.action(key=lambda drain: drain.host)
async def drain(target: Drain) -> Drain:
    print("Drain", target.host)
    return target


@drain.undo
async def restore(target: Drain) -> None:
    print("Restore", target.host)


@app.action(key=lambda page: page.host)
async def page(target: Page) -> str:
    print("Page someone about", target.host, target.summary)
    return target.host


@app.tool(uses=[deploys])
def latest_deploy(ctx: ReadCtx, case: Alert) -> Deploy | None:
    """Look up what was last deployed to this host, and when."""
    return ctx.read(deploys, case.host)


@app.tool(maintain=[permit, drain])
async def drain_host(ctx: Ctx, case: Alert) -> str:
    """Take this host out of service until its alert clears."""
    target = Drain(host=case.host, cluster=case.cluster)
    try:
        await ctx.maintain(permit, target)
    except EffectFailed as exc:
        raise ToolError(f"Too many hosts in {case.cluster} are already out of service.") from exc
    # The drain starts only once the ledger has room for it.
    await ctx.maintain(drain, target)
    return f"{case.host} is out of service."


@app.tool(commit=[page])
async def page_someone(ctx: Ctx, case: Alert, summary: str) -> str:
    """Page the person on call. Do this only when the host cannot be drained."""
    await ctx.commit(page, Page(host=case.host, summary=summary))
    return "Paged."


responder = app.agent(
    "responder",
    over=alerts,
    prompt=lambda alert: f"{alert.host} reports: {alert.symptom}",
    model=model,
    output=Report,
    instructions="Find the likely cause, then drain the host. If that is refused, page someone.",
    tools=[latest_deploy, drain_host, page_someone],
    maintain=[permit, drain],
    commit=[page],
)
