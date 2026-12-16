"""Share two GPUs between wildfire response and routine satellite imagery."""

from datetime import timedelta

from pydantic import BaseModel, Field, PositiveInt

from mz_workflows import App, Ctx, EffectFailed, Measured


class Alert(BaseModel):
    incident: str


class Scene(BaseModel):
    project: str
    scene: str
    devices: int = Field(ge=1, le=2)
    max_seconds: PositiveInt
    label: str


app = App("imagery")
alerts = app.view("app.alerts", "id", Alert)
scenes = app.view("app.scenes", "id", Scene)

# Response teams keep a device ready even between images. Batch jobs can
# borrow any remaining devices until their provider call finishes.
devices = app.resource("gpus", limit=2)
compute = app.resource("gpu_seconds", limit=600, window=timedelta(hours=1))


@app.claim(key=lambda alert: alert.incident)
def standby(alert: Alert):
    return devices.consume()


@app.workflow(over=alerts, maintain=[standby])
async def protect(ctx: Ctx, alert: Alert) -> str:
    try:
        await ctx.maintain(standby, alert)
    except EffectFailed:
        # An active render keeps its devices until completion. The refused
        # claim watches this pool and can retry when devices return.
        return "waiting"
    return "ready"


def cost(project: str, scene: str, count: int, seconds: int):
    yield devices.hold(count)
    yield compute.reserve(count * seconds, key=project)


@app.observable(admission=cost)
async def render(project: str, scene: str, count: int, seconds: int) -> Measured[str]:
    # The simulated renderer completes in half the allowed wall time.
    # A real renderer reports total device time in its response.
    return Measured(f"{project}/{scene}.tif", count * max(1, seconds // 2))


@app.workflow(over=scenes, observes=[render])
async def publish(ctx: Ctx, row: Scene) -> str:
    image = await ctx.observe(render, row.project, row.scene, row.devices, row.max_seconds)
    # A label correction edits the catalog without renting GPUs again.
    return f"{row.label}: {image}"
