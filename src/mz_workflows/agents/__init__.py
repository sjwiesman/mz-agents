"""Agents are workflows whose steps a model chooses.

    claude = app.model("claude", Claude("claude-opus-5-6"))

    @app.tool(maintain=[reserve])
    async def hold_dock(ctx: Ctx, case: Load, dock: str) -> Slot:
        \"\"\"Hold a dock for this load.\"\"\"
        return await ctx.maintain(reserve, Slot(load=case.id, dock=dock))

    dispatcher = app.agent(
        "dispatcher", over=loads, prompt=lambda load: load.notes, model=claude, output=Plan,
        instructions="Hold a dock.", tools=[hold_dock], maintain=[reserve],
    )

Import Claude from mz_workflows.agents.anthropic and OpenAI from mz_workflows.agents.openai.
Scripted in mz_workflows.agents.testing plays fixed answers.
"""

from mz_workflows.agents.agent import Agent, AgentStopped, Limits, Proposed, Run
from mz_workflows.agents.model import Adapter, Call, Exchange, Model, Reply, Request, Result, Turn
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
