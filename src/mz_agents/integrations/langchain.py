"""Run a LangChain or LangGraph agent as the decision of a materialized agent.

The agent runs inside the workflow body, from the top on every run, and
everything it does outside the process goes through the engine:

- Each model turn is a tool call (`model_tool`), recorded per case by the
  transcript, the bound tool schemas and the binding options. A run that
  reaches the same transcript reads the recorded turn instead of asking the
  model, so a re-run replays the agent to the first turn whose input changed.
- A LangChain tool that reads an outside service becomes an mz-agents tool
  (`remote_tool`), recorded per case by its arguments.
- An action becomes a LangChain tool the model calls (`Bridge.maintain`,
  `Bridge.commit`). Calling it declares the effect. The gate sends it, and a
  later run whose agent no longer calls it withdraws it or, once sent and
  maintained, undoes it.
- A LangChain tool that reads a view with `ctx.read` is ordinary code. What it
  reads is a premise of the run, so a change to it re-runs the body.
- A LangGraph interrupt, such as `HumanInTheLoopMiddleware` raises, becomes an
  approval request (`Bridge.run`), and the reviewer's answer resumes the graph.

    LLM = model_tool("llm.clerk", lambda: init_chat_model("anthropic:claude-opus-5-5"), version="opus-5-5.1")
    VENDOR = remote_tool(vendor_profile, version="1")  # vendor_profile is a LangChain BaseTool

    @wf.run
    async def review(ctx: Ctx, inv: Invoice) -> dict:
        lc = Bridge(ctx)
        agent = create_agent(
            lc.model(LLM),
            tools=[
                lc.tool(VENDOR),
                lc.maintain(hold, name="hold_payment", description="...", fixed={"invoice_id": ctx.key}),
            ],
            middleware=[HumanInTheLoopMiddleware(interrupt_on={"hold_payment": True})],
            checkpointer=InMemorySaver(),
        )
        state = await lc.run(agent, {"messages": [{"role": "user", "content": brief(inv)}]}, queue="ap")
        return state["messages"][-1].content

    ENDPOINT = Endpoint([wf], actions=[hold, release], tools=[LLM, VENDOR], code_version="ap-1")

Rules an agent run this way keeps:

- Build the agent in the body, on every run. Its graph state lives for one
  run: give it no checkpointer, or a fresh `InMemorySaver` if it interrupts.
  A persistent checkpointer would resume a thread the body replays from the
  top. The engine's record is what survives a run.
- Route everything outside the process through this module. A LangChain tool
  that calls a service directly runs again on every run, and what it changes is
  neither gated nor undone.
- Keep each model's input free of volatile values. Message IDs and response
  metadata are left out of the memo key, but a timestamp in a prompt asks the
  model again on every run.
- Turn tracing off (LANGSMITH_TRACING) where the body runs: every run, replays
  included, would be traced as a new conversation.

Needs the `langchain` extra: `uv sync --extra langchain`.
"""

from __future__ import annotations

import asyncio
import contextvars
import json
from collections.abc import Callable, Coroutine, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, SystemMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import BaseTool, StructuredTool
from langchain_core.utils.function_calling import convert_to_openai_tool
from langgraph.types import Command
from pydantic import BaseModel, ConfigDict, Field, create_model

from mz_agents.sdk import Action, Ctx, Decision, Pending, Retry, Tool, tool

__all__ = ["Bridge", "RemoteTool", "hitl_resume", "model_tool", "remote_tool", "transcript"]


def transcript(messages: Sequence[BaseMessage]) -> list[dict[str, Any]]:
    """`messages` as the JSON a model turn is recorded by: role, content, name,
    tool calls and tool results. IDs and metadata are left out, since LangGraph
    gives every input message a fresh ID on every run."""
    return [_canonical(m) for m in messages]


def _canonical(m: BaseMessage) -> dict[str, Any]:
    d: dict[str, Any] = {"role": m.type, "content": m.content}
    if m.name:
        d["name"] = m.name
    if isinstance(m, AIMessage) and m.tool_calls:
        d["tool_calls"] = [{"name": c["name"], "args": c["args"], "id": c["id"]} for c in m.tool_calls]
    if isinstance(m, ToolMessage):
        d["tool_call_id"] = m.tool_call_id
        if m.status == "error":
            d["status"] = "error"
    return d


def _message(d: Mapping[str, Any]) -> BaseMessage:
    common: dict[str, Any] = {"content": d["content"]}
    if "name" in d:
        common["name"] = d["name"]
    match d["role"]:
        case "system":
            return SystemMessage(**common)
        case "human":
            return HumanMessage(**common)
        case "ai":
            return AIMessage(**common, tool_calls=d.get("tool_calls", []))
        case "tool":
            return ToolMessage(**common, tool_call_id=d["tool_call_id"], status=d.get("status", "success"))
    raise ValueError(f"cannot rebuild a {d['role']!r} message")


def model_tool(
    name: str, model: BaseChatModel | Callable[[], BaseChatModel], *, version: str, retry: Retry | None = None
) -> Tool[..., dict[str, Any]]:
    """Declares a model as an mz-agents tool. Register it with `Endpoint(tools=...)`
    and hand it to the agent through `Bridge.model`.

    The tool's body runs `model` (an instance, or a factory called per turn) in
    the endpoint, with the tools the agent bound, and records its reply. Bump
    `version` when the model, its settings or the system prompt change, so
    recorded turns stop being reused.

        LLM = model_tool("llm.clerk", lambda: init_chat_model("anthropic:claude-opus-5-5"), version="opus-5-5.1")
    """

    async def turn(messages: list[dict[str, Any]], tools: list[dict[str, Any]], options: dict[str, Any]) -> dict:
        llm = model if isinstance(model, BaseChatModel) else model()
        bound = llm.bind_tools(tools, **options) if tools else llm
        return _canonical(await bound.ainvoke([_message(m) for m in messages]))

    return tool(name, version=version, retry=retry)(turn)


class RemoteTool(Tool[..., Any]):
    """A LangChain tool that reads an outside service, declared as an mz-agents
    tool. Made by `remote_tool`."""

    def __init__(self, source: BaseTool, name: str, *, version: str, retry: Retry) -> None:
        async def call(args: dict[str, Any]) -> Any:
            return await source.ainvoke(args)

        super().__init__(call, name, version=version, retry=retry)
        self.source = source


def remote_tool(
    source: BaseTool, *, name: str | None = None, version: str = "1", retry: Retry | None = None
) -> RemoteTool:
    """Declares an existing LangChain tool as an mz-agents tool, named `name`
    (default `lc.<tool name>`). Register it with `Endpoint(tools=...)` and hand
    it to the agent through `Bridge.tool`.

    Its answer is recorded per case by the arguments the model passes, so it
    must be a read that is safe to repeat and return JSON. A tool that changes
    the world is an action: declare it with `@action` and use `Bridge.commit`
    or `Bridge.maintain`.

        VENDOR = remote_tool(vendor_profile, version="1")
    """
    return RemoteTool(source, name or f"lc.{source.name}", version=version, retry=retry or Retry())


class _Recorded(BaseChatModel):
    """A chat model whose every turn is a call of a `model_tool`, recorded per case."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    ctx: Any = Field(exclude=True)
    llm: Any = Field(exclude=True)
    tools: list[dict[str, Any]] = Field(default_factory=list)
    options: dict[str, Any] = Field(default_factory=dict)

    @property
    def _llm_type(self) -> str:
        return "mz-agents-recorded"

    def bind_tools(self, tools: Sequence[Any], *, tool_choice: Any = None, **kwargs: Any) -> _Recorded:
        options = {k: v for k, v in {"tool_choice": tool_choice, **kwargs}.items() if v is not None and _is_json(v)}
        return self.model_copy(update={"tools": [convert_to_openai_tool(t) for t in tools], "options": options})

    def _turn(self, input: Any) -> Pending[dict[str, Any]]:
        messages = self._convert_input(input).to_messages()
        return self.ctx.tool(self.llm, transcript(messages), self.tools, self.options)

    # `invoke` and `ainvoke` are overridden, not `_generate`: BaseChatModel.agenerate gathers with
    # return_exceptions=True and mishandles a BaseException, which is how a run stops to wait.
    async def ainvoke(self, input: Any, config: Any = None, **_: Any) -> AIMessage:  # type: ignore[override]
        return _message(await self._turn(input))  # type: ignore[return-value]

    def invoke(self, input: Any, config: Any = None, **_: Any) -> AIMessage:  # type: ignore[override]
        return _message(_now(self._turn(input)))  # type: ignore[return-value]

    def _generate(self, messages: list[BaseMessage], stop: Any = None, run_manager: Any = None, **_: Any):
        return _result(_now(self._turn(messages)))


def _is_json(v: Any) -> bool:
    try:
        json.dumps(v)
    except TypeError:
        return False
    return True


def _result(reply: dict[str, Any]) -> ChatResult:
    return ChatResult(generations=[ChatGeneration(message=_message(reply))])


def _now(p: Pending[Any]) -> Any:
    """Resolves a Pending from synchronous code. ctx awaits never yield: they
    return, or end the run by raising."""
    steps = p.__await__()
    try:
        next(steps)
    except StopIteration as done:
        return done.value
    raise RuntimeError("a ctx await yielded")


def _drive(coro: Coroutine[Any, Any, Any]) -> Any:
    """Runs a coroutine on a loop of its own. A body runs with no event loop, so
    this is the body's thread unless the caller already has one running."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    with ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(contextvars.copy_context().run, asyncio.run, coro).result()


def hitl_resume(value: Any, decision: Decision) -> Any:
    """The value that resumes the interrupt `value` given a reviewer's `decision`.

    Understands `HumanInTheLoopMiddleware` requests in both modes. A reviewer who
    edits replaces `show`, the interrupt's value, and the edited tool calls are
    taken from it. Any other interrupt resumes with the decision as a dict."""
    if isinstance(value, dict) and "action_requests" in value:
        requests = decision.edited["action_requests"] if decision.outcome == "edited" else value["action_requests"]
        return {"decisions": [_hitl_decision(decision, r) for r in requests]}
    if isinstance(value, dict) and value.get("type") == "tool_approval":
        return _hitl_decision(decision, decision.edited if decision.outcome == "edited" else value)
    return {"outcome": decision.outcome, "note": decision.note, "edited": decision.edited}


def _hitl_decision(decision: Decision, request: Mapping[str, Any]) -> dict[str, Any]:
    if decision.outcome == "approved":
        return {"type": "approve"}
    if decision.outcome == "edited":
        return {"type": "edit", "edited_action": {"name": request["name"], "args": request["args"]}}
    return {"type": "reject", "message": decision.note or f"a reviewer answered {decision.outcome}"}


class Bridge:
    """Hands one run's `ctx` to a LangChain agent. Make one per run, in the body."""

    def __init__(self, ctx: Ctx) -> None:
        self.ctx = ctx

    def model(self, llm: Tool[..., dict[str, Any]]) -> BaseChatModel:
        """A chat model for the agent whose every turn is a call of `llm`, a
        `model_tool`: asked once per case and transcript, then replayed."""
        return _Recorded(ctx=self.ctx, llm=llm)

    def tool(self, remote: RemoteTool) -> BaseTool:
        """The LangChain tool `remote` wraps, with each call made through `ctx.tool`."""

        async def call(**kwargs: Any) -> Any:
            return await self.ctx.tool(remote, kwargs)

        src = remote.source
        return StructuredTool(name=src.name, description=src.description, args_schema=src.args_schema, coroutine=call)

    def maintain(
        self,
        action: Action[Any, Any],
        *,
        name: str,
        description: str,
        fixed: Mapping[str, Any] | None = None,
        **options: Any,
    ) -> BaseTool:
        """A LangChain tool whose call maintains an effect of `action`: in effect
        while the agent, run after run, keeps calling it with these args, and
        undone through the action's `undo=` once a run's agent stops.

        The model fills the action's args, except `fixed`, which the body sets
        and the model never sees, such as the case's own key. `options` go to
        `ctx.maintain`. The tool answers the model with what it declared, never
        with the effect's outcome, so the transcript does not change when the
        effect confirms."""
        return self._effect(self.ctx.maintain, action, name, description, fixed, options)

    def commit(
        self,
        action: Action[Any, Any],
        *,
        name: str,
        description: str,
        fixed: Mapping[str, Any] | None = None,
        **options: Any,
    ) -> BaseTool:
        """A LangChain tool whose call commits an effect of `action`: sent once
        per case and business key, and never taken back once sent. As for
        `maintain`, `fixed` args are set by the body and `options` go to
        `ctx.commit`."""
        return self._effect(self.ctx.commit, action, name, description, fixed, options)

    def _effect(
        self,
        declare: Callable[..., Any],
        action: Action[Any, Any],
        name: str,
        description: str,
        fixed: Mapping[str, Any] | None,
        options: Mapping[str, Any],
    ) -> BaseTool:
        args_type: type[BaseModel] = action.args_type
        pinned = dict(fixed or {})
        schema = create_model(
            f"{args_type.__name__}Request",
            **{f: (info.annotation, info) for f, info in args_type.model_fields.items() if f not in pinned},
        )

        def call(**kwargs: Any) -> str:
            args = args_type.model_validate({**kwargs, **pinned})
            declare(action, args, **options)
            return f"{name} requested: {args.model_dump_json()}"

        async def acall(**kwargs: Any) -> str:
            return call(**kwargs)

        return StructuredTool(name=name, description=description, args_schema=schema, func=call, coroutine=acall)

    async def run(
        self,
        agent: Any,
        input: Any,
        *,
        config: Mapping[str, Any] | None = None,
        queue: str = "default",
        resume: Callable[[Any, Decision], Any] = hitl_resume,
    ) -> Any:
        """Runs a compiled LangGraph graph (such as `create_agent` returns) to the
        end and returns its final state.

        Each interrupt becomes an approval request named `interrupt:<n>` in
        `queue`, showing the interrupt's value. The run waits for the answers,
        then resumes the graph with `resume(value, decision)`. An agent that
        interrupts needs a checkpointer: give it a fresh `InMemorySaver` per run.

            state = await lc.run(agent, {"messages": [{"role": "user", "content": brief}]}, queue="ap")
        """
        cfg: dict[str, Any] = {**(config or {})}
        cfg["configurable"] = {"thread_id": self.ctx.case_id, **cfg.get("configurable", {})}
        state = _drive(agent.ainvoke(input, cfg))
        asked = 0
        while interrupts := state.get("__interrupt__"):
            decisions = await self.ctx.all(
                *(
                    self.ctx.approval(f"interrupt:{asked + i}", show=it.value, queue=queue)
                    for i, it in enumerate(interrupts)
                )
            )
            asked += len(interrupts)
            answers = {it.id: resume(it.value, d) for it, d in zip(interrupts, decisions, strict=True)}
            state = _drive(agent.ainvoke(Command(resume=answers), cfg))
        return state
