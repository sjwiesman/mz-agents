"""Agents are workflows whose steps a model chooses.

    from mz_workflows import App, Ctx, Live
    from mz_workflows.agents import ToolError
    from mz_workflows.agents.anthropic import Claude

    app = App("build-1")
    loads = app.view("app.loads", "id", Load)
    docks = app.view("app.docks", "dock", Dock)        # spaces: Live
    room = app.pool("room", over=docks, limit="spaces")
    placed = app.pool("placed", limit=1)
    claude = app.model("claude", Claude("claude-opus-5-6"))

    @app.allocation(key=("load", "dock"))
    def reserve(slot: Slot):
        yield room.take(slot.dock, 1)
        yield placed.take(slot.load, 1)                # one dock for each load

    @app.tool(uses=[docks], maintain=[reserve])
    async def hold_dock(ctx: Ctx, case: Load, dock: str) -> str:
        \"\"\"Hold a dock for this load. If it is full, try another.\"\"\"
        if ctx.rows(docks).get(dock) is None:
            raise ToolError(f"There is no dock {dock}.")
        await ctx.maintain(reserve, Slot(load=case.id, dock=dock))
        return "Held."

    dispatcher = app.agent(
        "dispatcher", over=loads, prompt=lambda load: load.notes, model=claude, output=Plan,
        instructions="Hold one dock.", tools=[hold_dock], maintain=[reserve],
    )

The result of a row is a Run. If a dock is full, the model hears that and tries another. If the
load leaves the view, its dock is free again. If a run found nothing and a dock opens, the run
goes on from the refusal, and the model sees that it now has the dock.

What makes an agent safe:

- Take from case whatever the model must not choose, such as the id, the amount or the account.
- Let rules enforce limits. placed keeps a load from getting two docks, whatever the model does.
- Give each alternative its own key, with the load and the dock in it. A run can ask for a key
  once.
- Put everything that one step needs into one allocation. A hold can end when the run resumes, so
  another hold must not rely on it. A commit stays.
- Read the row first if the model names a key. A pool without that row makes the run wait.

To choose the kind of tool, see app.tool. To decide in code after the model has answered, use a
tool with proposes, and an agent with case= that a workflow runs.

Import Claude from mz_workflows.agents.anthropic and OpenAI from mz_workflows.agents.openai. Test
with Scripted from mz_workflows.agents.testing. For another provider, implement Adapter.
"""

from mz_workflows.agents.agent import Agent, AgentStopped, Proposed, Run
from mz_workflows.agents.model import Adapter, Call, Exchange, Model, Reply, Request, Result, Turn
from mz_workflows.agents.state import Limits
from mz_workflows.agents.tools import Tool, ToolError

__all__ = [
    "Adapter",
    "Agent",
    "AgentStopped",
    "Call",
    "Exchange",
    "Limits",
    "Model",
    "Proposed",
    "Reply",
    "Request",
    "Result",
    "Run",
    "Tool",
    "ToolError",
    "Turn",
]
