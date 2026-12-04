"""Run a LangChain or LangGraph agent inside a materialized agent's body. Needs `mz-workflows[langchain]`.

Declare the model as an observable, register it on the endpoint, and build and run the
agent in the body, on every run:

    LLM = model("llm.clerk", init_chat_model("anthropic:claude-opus-5-5"), version="opus-5-5.1")

    @wf.run
    async def review(ctx: Ctx, inv: Invoice) -> Verdict:
        agent = create_agent(
            chat_model(ctx, LLM),
            tools=tools_for(ctx, inv),
            middleware=[HumanInTheLoopMiddleware(interrupt_on={"email_vendor": True}, interrupt_mode="per_call")],
        )
        messages = [{"role": "user", "content": brief(inv)}]
        state = await run_agent(ctx, agent, {"messages": messages}, approval_queue="ap")
        return state["structured_response"]

    ENDPOINT = Endpoint([wf], observables=[LLM], ...)

Every model turn is a call of the model observable, recorded per case by its request:
the transcript, the bound tool schemas and the binding options. A re-run of the
body replays the agent from recorded answers up to the first turn whose request
changed, and asks the model only from there. Bump the observable's `version` when the
model, its settings or the system prompt change.

The agent's tools are LangChain tools written in the body, closing over `ctx`.
What a tool's body calls on the ctx says what kind of tool it is:

- `ctx.rows` reads a view. A change to the row re-runs the body, the tool returns
  the new row, and the model is asked again from the turn that saw it.
- `await ctx.observe(...)` calls an outside service, recorded like the model.
- `ctx.maintain` or `ctx.commit` declares an effect. The gate sends it after its
  settle window, so the tool returns that it is requested, not that it is done.
  A maintained effect stays in effect while the agent keeps calling the tool,
  and is undone when a later run stops calling it.

A tool gated by `HumanInTheLoopMiddleware` in `per_call` mode is asked as
`ctx.approval` in `approval_queue`, named after the tool and a digest of its
arguments: a call made again with equal arguments reads the answer already
given. Approved, the call runs. Anything else, the model is told the call was not made.

The agent's graph state lives for one run. `run_agent` gives the graph a fresh
`InMemorySaver` of its own, which it needs to pause at an interrupt and resume,
and drops it when the run ends: the engine's record is what survives a run, and
a re-run starts the graph from the top against current data. Build the agent
without a checkpointer. A persistent one, such as a Postgres or SQLite saver,
raises UsageError: resuming its saved state would carry on from a transcript
that may no longer match the data.
Turn tracing off (LANGSMITH_TRACING) where the body runs, and keep volatile
values such as timestamps out of the prompt, or every run asks the model again.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any

from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, SystemMessage, ToolMessage
from langchain_core.utils.function_calling import convert_to_openai_tool
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command
from pydantic import ConfigDict, Field

from mz_workflows.agents._entries import approval_name
from mz_workflows.sdk import Ctx, Observable, UsageError, observable

__all__ = ["chat_model", "model", "run_agent"]


def _canonical(m: BaseMessage) -> dict[str, Any]:
    """`m` as the JSON a model turn is recorded by. IDs and metadata are left out:
    LangGraph gives every message a fresh ID on every run."""
    d: dict[str, Any] = {"role": m.type, "content": m.content}
    if isinstance(m, AIMessage) and m.tool_calls:
        d["tool_calls"] = [{"name": c["name"], "args": c["args"], "id": c["id"]} for c in m.tool_calls]
    if isinstance(m, ToolMessage):
        d["tool_call_id"] = m.tool_call_id
    return d


def _message(d: dict[str, Any]) -> BaseMessage:
    match d["role"]:
        case "system":
            return SystemMessage(d["content"])
        case "human":
            return HumanMessage(d["content"])
        case "ai":
            return AIMessage(d["content"], tool_calls=d.get("tool_calls", []))
        case _:
            return ToolMessage(d["content"], tool_call_id=d["tool_call_id"])


def model(name: str, chat: BaseChatModel, *, version: str) -> Observable[[dict[str, Any]], dict[str, Any]]:
    """An observable that asks `chat` for one turn. Register it with `Endpoint(observables=...)`
    and hand it to the agent through `chat_model`. Its body runs in the endpoint
    only for a request the case has not recorded."""

    async def ask(request: dict[str, Any]) -> dict[str, Any]:
        bound = chat.bind_tools(request["tools"], **request["options"]) if request["tools"] else chat
        return _canonical(await bound.ainvoke([_message(m) for m in request["messages"]]))

    return observable(name, version=version)(ask)


class _Recorded(BaseChatModel):
    """A chat model whose every turn is a call of a model observable."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    ctx: Any = Field(exclude=True)
    llm: Any = Field(exclude=True)
    tools: list[dict[str, Any]] = Field(default_factory=list)
    options: dict[str, Any] = Field(default_factory=dict)

    @property
    def _llm_type(self) -> str:
        return "mz-workflows-recorded"

    def bind_tools(self, tools: Sequence[Any], **options: Any) -> _Recorded:
        options = {k: v for k, v in options.items() if v is not None}
        return self.model_copy(update={"tools": [convert_to_openai_tool(t) for t in tools], "options": options})

    # BaseChatModel.agenerate swallows a BaseException, which is how a run stops to wait, so
    # the turn is taken here rather than in `_agenerate`.
    async def ainvoke(self, input: Any, config: Any = None, **_: Any) -> AIMessage:  # type: ignore[override]
        messages = [_canonical(m) for m in self._convert_input(input).to_messages()]
        request = {"messages": messages, "tools": self.tools, "options": self.options}
        message = _message(await self.ctx.observe(self.llm, request))
        assert isinstance(message, AIMessage)  # The recorded answer is the model's turn.
        return message

    def _generate(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("run the agent with run_agent, which calls the model with ainvoke")


def chat_model(ctx: Ctx, llm: Observable[[dict[str, Any]], dict[str, Any]]) -> BaseChatModel:
    """A chat model for an agent built in the body, whose every turn is a call of `llm`, a `model`."""
    return _Recorded(ctx=ctx, llm=llm)


async def run_agent(ctx: Ctx, agent: Any, input: Any, *, approval_queue: str = "default") -> Any:
    """Runs a compiled LangGraph graph, such as `create_agent` returns, to the end and
    returns its final state. Each interrupt of `HumanInTheLoopMiddleware(interrupt_mode="per_call")`
    is asked with `ctx.approval` in `approval_queue`, and the graph resumes with the answers.

    The graph runs within this call, on an event loop of its own: a body may not yield.
    A turn or approval the case has no answer for yet ends this run of the body, which
    runs again from the top when the answer is recorded.

    The graph runs with a fresh `InMemorySaver` that lasts for this call only, in place of
    any checkpointer it was compiled with. Raises UsageError if it was compiled with a
    persistent checkpointer."""
    agent = _per_run(agent)
    config = {"configurable": {"thread_id": ctx.case_id}}
    state = asyncio.run(agent.ainvoke(input, config))
    while interrupts := state.get("__interrupt__"):
        # A request is named by what it asks, not by the call ID: a re-sampled call with equal
        # arguments reuses the answer already given.
        asks = [
            ctx.approval(
                approval_name(i.value["name"], show),
                show=show,
                queue=approval_queue,
            )
            for i in interrupts
            for show in [{"tool": i.value["name"], "arguments": i.value["args"]}]
        ]
        decisions = await ctx.all(*asks)
        answers = {
            i.id: {"type": "approve"}
            if d.outcome == "approved"
            else {"type": "reject", "message": f"The call was not made: a reviewer answered {d.outcome}."}
            for i, d in zip(interrupts, decisions, strict=True)
        }
        state = asyncio.run(agent.ainvoke(Command(resume=answers), config))
    return state


def _per_run(agent: Any) -> Any:
    """A copy of the compiled graph `agent` whose checkpointer is a fresh `InMemorySaver`.

    The graph needs a checkpointer to pause at an interrupt and resume within one run.
    A fresh one per run means no state outlives the run, even for a graph built once and
    reused: thread IDs are case IDs, so a shared saver would resume an earlier run. A
    persistent checkpointer is refused rather than replaced, because whoever configured
    it expects its state to last."""
    saver = getattr(agent, "checkpointer", None)
    if isinstance(saver, BaseCheckpointSaver) and not isinstance(saver, InMemorySaver):
        raise UsageError(
            f"run_agent: the agent is compiled with a {type(saver).__name__} checkpointer. Build it without "
            "one. Each run starts the graph from the top against current data, replaying recorded model turns, "
            "and run_agent gives the graph an in-memory checkpointer for that run. Resuming a persisted "
            "graph state would continue from a transcript that may no longer match the data."
        )
    return agent.copy(update={"checkpointer": InMemorySaver()})
