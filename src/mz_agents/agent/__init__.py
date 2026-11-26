"""Offer views, tools and actions to a model, and run the model over them.

    from mz_agents.agent import Commit, Maintain, Read, model_tool, run_agent

    clerk = model_tool("llm.clerk", anthropic("claude-opus-5-5"), version="1")

    @wf.run
    async def review(ctx: Ctx, inv: Invoice) -> Verdict:
        result = await run_agent(ctx, clerk, brief(ctx.key, inv), instructions=SYSTEM, output=Verdict, tools=[
            Read(purchase_orders, description="The purchase order: quantity ordered and unit price."),
            vendor_directory,
            Maintain(hold, bind={"invoice_id": ctx.key}),
            Commit(email, bind={"invoice_id": ctx.key, "vendor_id": inv.vendor_id}, approval="ap"),
        ])
        return result.output

    ENDPOINT = Endpoint([wf], tools=[clerk, vendor_directory], actions=[hold, release, email], ...)

An entry is one item of a model's tool list, named after what a call does on the ctx:

- `Read(view)` reads a row. A change to it re-runs the body, and the model is asked again from the
  turn that saw it.
- A `@tool`, or `Call(tool)`, calls an outside service, recorded like the model.
- `Maintain(action)` and `Commit(action)` ask for an effect. `bind=` fixes the fields the case
  decides, such as the business key, and the model never sees them.
- A function over `ctx` is the escape hatch: `async def check_vendor(ctx, *, vendor_id: str) -> str`.

The model's effect requests are recorded and declared when the loop ends, the last request for each
business key. So nothing is sent while the model is still deciding, and a model that asks twice does
not conflict with itself. A loop that does not finish asks for nothing new: by default what the case
last decided stands.

`run_agent(tools=...)` registers nothing: the views, `@tool`s and actions its entries use are
registered on the endpoint as always. A hand-written loop uses a `Toolbox` directly: `specs()`,
`call()` for each tool call, and `await declare()` when the model is done.
"""

from mz_agents.agent._entries import Approval, Call, Commit, Entry, Function, Maintain, Read, Refused, Request
from mz_agents.agent._loop import FAIL, FINAL, KEEP, AgentResult, AgentTurnLimitError, model_tool, run_agent
from mz_agents.agent._policy import Permit, Policy, withdraw
from mz_agents.agent._toolbox import Toolbox, tool_result

__all__ = [
    "FAIL",
    "FINAL",
    "KEEP",
    "AgentResult",
    "AgentTurnLimitError",
    "Approval",
    "Call",
    "Commit",
    "Entry",
    "Function",
    "Maintain",
    "Permit",
    "Policy",
    "Read",
    "Refused",
    "Request",
    "Toolbox",
    "model_tool",
    "run_agent",
    "tool_result",
    "withdraw",
]
