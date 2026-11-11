"""Spans the runtime emits when the OpenTelemetry API is importable."""

from __future__ import annotations

from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_agents.sdk import Ctx, Workflow, action
from mz_agents.testing import Simulation

pytest.importorskip("opentelemetry.sdk.trace")

from opentelemetry import trace  # noqa: E402
from opentelemetry.sdk.trace import TracerProvider  # noqa: E402
from opentelemetry.sdk.trace.export import SimpleSpanProcessor  # noqa: E402
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter  # noqa: E402

pytestmark = pytest.mark.usefixtures("mz")


class Args(BaseModel):
    id: str


traced = Workflow("traced")


@action("t.traced", key=("id",))
def mark(args: Args, idempotency_key: str) -> None: ...


@traced.step
async def double(ctx: Ctx, n: int) -> int:
    return 2 * n


@traced.run
async def traced_body(ctx: Ctx, inp: dict) -> int:
    await ctx.act(mark, Args(id=ctx.key))
    return await ctx.step(double, 21)


def test_spans_emitted(mz: str) -> None:
    """A case with an effect and a step yields `invoke`, `admit`, `act` and `seal` spans. The case seal is
    reserved and the step's seal is not."""
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    with Simulation(traced, actions=[mark]) as sim:
        sim.start(traced, "s1", {})
        assert sim.case(traced, "s1").result(timedelta(seconds=60)).output == 42
        sim.settle()
    spans = exporter.get_finished_spans()
    names = {s.name for s in spans}
    assert {"invoke", "admit", "act", "seal"} <= names
    invokes = [s for s in spans if s.name == "invoke"]
    assert all(s.attributes["mz_agents.workflow"] == "traced" for s in invokes)
    admits = [s for s in spans if s.name == "admit"]
    assert [s.attributes["mz_agents.admitted"] for s in admits] == [True]
    acts = [s for s in spans if s.name == "act"]
    assert [(s.attributes["mz_agents.action"], s.attributes["mz_agents.attempt"]) for s in acts] == [("t.traced", 1)]
    seals = {(s.attributes["mz_agents.scope"], s.attributes["mz_agents.reserved"]) for s in spans if s.name == "seal"}
    assert ("", True) in seals
    assert any(scope.startswith("step:") and not reserved for scope, reserved in seals)
