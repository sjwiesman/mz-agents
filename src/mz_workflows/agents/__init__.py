"""Materialized agents: offer views, observables and actions to a model, and run the model over them.
Built only on the workflow primitives in `mz_workflows` (`ctx.rows`, `ctx.observe`, `ctx.maintain`,
`ctx.commit`), so anything here can be written by hand in a workflow body.

    from mz_workflows.agents import Commit, Maintain, Read, model, run_agent

    clerk = model("llm.clerk", anthropic("claude-opus-5-5"), version="1")

    @wf.run
    async def review(ctx: Ctx, inv: Invoice) -> Verdict:
        result = await run_agent(ctx, clerk, brief(ctx.key, inv), name="review", instructions=SYSTEM,
                                 output=Verdict, tools=[
            Read(purchase_orders, fields=("qty", "unit_cents"), description="The purchase order."),
            vendor_directory,
            Maintain(hold, bind={"invoice_id": ctx.key}),
            Commit(email, bind={"invoice_id": ctx.key, "vendor_id": inv.vendor_id}, approval="ap"),
        ])
        return result.output

    APP = App([wf], observables=[clerk, vendor_directory], actions=[hold, release, email], ...)

An entry is one item of a model's tool list, named after what a call does on the ctx:

- `Read(view, fields=...)` reads a row. A change to those fields re-runs the body, and the model is
  asked again from the turn that saw it.
- `Peek(view, fields=...)` reads a row the model is told and the case does not follow: a change to it
  alone runs nothing, and the next run for another reason tells the model the new row.
- An `@observable`, or `Observe(observable)`, observes an outside service, recorded like the model.
- `Maintain(action)` and `Commit(action)` ask for an effect. `bind=` fixes the fields the case
  decides, such as the business key, and the model never sees them.
- `Function(fn, bind=..., state=...)`, or a bare function, is the escape hatch:
  `async def check_vendor(r, bound, state, *, vendor_id: str) -> tuple[str, Any]`. It reads and observes
  through `r`, a `ReplayCtx`, and keeps what it learns in `state`.

The model's effect requests are recorded and declared when the loop ends, the last request for each
business key. So nothing is sent while the model is still deciding, and a model that asks twice does
not conflict with itself. The model's turns are a `ctx.fold`: a run reuses every turn an earlier run
recorded whose request, reads and tool states still hold, so each new answer or changed row costs the
turns from the first it changes. A loop that does not finish asks for nothing new: it raises
AgentTurnLimitError, a NoDecision, and left uncaught what the case last decided stands.

`run_agent(tools=...)` registers nothing: the views, `@observable`s and actions its entries use are
registered on the app as always. A hand-written loop uses a `Toolbox` directly: `specs()`,
`call()` for each tool call, and `await declare()` when the model is done.

Model adapters and framework integrations live in submodules, each needing its own extra:
`anthropic` (`mz-workflows[anthropic]`), `openai` (`mz-workflows[openai]`), `langchain`
(`mz-workflows[langchain]`), `openai_agents` (`mz-workflows[openai-agents]`) and `mcp`
(`mz-workflows[mcp]`).
"""

from mz_workflows.agents._entries import Approval, Commit, Function, Maintain, Observe, Peek, Read, Refused
from mz_workflows.agents._loop import AgentResult, AgentTurnLimitError, model, run_agent
from mz_workflows.agents._policy import Policy, withdraw
from mz_workflows.agents._toolbox import Toolbox, tool_result

__all__ = [
    "AgentResult",
    "AgentTurnLimitError",
    "Approval",
    "Commit",
    "Function",
    "Maintain",
    "Observe",
    "Peek",
    "Policy",
    "Read",
    "Refused",
    "Toolbox",
    "model",
    "run_agent",
    "tool_result",
    "withdraw",
]
