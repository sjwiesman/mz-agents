"""Run OpenAI Agents SDK agents inside a materialized agent's body.

Install the extra (`mz-agents[openai-agents]`). Declare the model as an mz-agents tool, register
it on the endpoint, and run the agent from the body:

    from agents import Agent, OpenAIProvider
    from mz_agents.integrations.openai_agents import model_tool, run_agent

    model = model_tool("llm.clerk", version="gpt-5.1-1", provider=OpenAIProvider())
    clerk = Agent(name="clerk", instructions="...", tools=[...], model="gpt-5.1")

    @wf.run
    async def handle(ctx: Ctx, invoice: Invoice) -> str:
        result = await run_agent(ctx, model, clerk, prompt_for(invoice), context=Desk(ctx, invoice))
        return result.final_output

    ENDPOINT = Endpoint([wf], tools=[model], ...)

Every model turn is a call of `model`, recorded per case by its request: the instructions, the
transcript, the tool and handoff schemas, the output schema and the settings. A re-run of the body
replays the agent from recorded answers up to the first turn whose request changed, and asks the
model only from there. Bump the tool's `version` when the model behind the provider changes.

Function tools run in the body, so they reach the case through the run context the application
passes (`context=`). What a tool's body calls on the ctx says what kind of tool it is:

- `ctx.read` reads a view. A change to the row re-runs the body, the tool returns the new row, and
  the model is asked again from the turn that saw it.
- `await ctx.tool(...)` calls an outside service, recorded like the model.
- `ctx.maintain` or `ctx.commit` declares an effect. The gate sends it after its settle window, so
  the tool returns that it is requested, not that it is done. A maintained effect stays in effect
  while the agent keeps calling the tool, and is undone when a later run stops calling it.

A function tool with `needs_approval` is asked as `ctx.approval` in `approval_queue`, named after
the tool and its call ID. Approved, the call runs. Rejected or timed out, the model is told so.
The SDK has no approval with edits, so an edit is told to the model as a rejection that carries the
reviewer's arguments.

The run cannot use what would differ between runs of the body or live outside the case: tracing
is off, the run's group is the case, `previous_response_id`, `conversation_id` and sessions are
refused, and streaming is not supported. Every agent must name its model by string, so the
provider routes it through `model`.
"""

from __future__ import annotations

import asyncio
import contextvars
import json
from collections.abc import AsyncIterator, Coroutine
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, TypeVar

from agents import (
    Agent,
    AgentOutputSchemaBase,
    FunctionTool,
    Handoff,
    Model,
    ModelProvider,
    ModelResponse,
    ModelSettings,
    ModelTracing,
    RunConfig,
    RunContextWrapper,
    Runner,
    RunResult,
    ToolApprovalItem,
    Usage,
)
from agents.items import TResponseOutputItem
from pydantic import TypeAdapter

from mz_agents.sdk import Ctx, Decision, Retry, Tool, UsageError, tool

T = TypeVar("T")

_OUTPUT: TypeAdapter[list[TResponseOutputItem]] = TypeAdapter(list[TResponseOutputItem])
_SETTINGS: TypeAdapter[ModelSettings] = TypeAdapter(ModelSettings)


def model_tool(
    name: str, *, version: str, provider: ModelProvider, retry: Retry | None = None
) -> Tool[[dict[str, Any]], dict[str, Any]]:
    """An mz-agents tool that asks `provider`'s model for one turn. Pass it to `run_agent` and to
    `Endpoint(tools=[...])`. Its body runs in the endpoint only for a request the case has not
    recorded, with the agent's tools and handoffs rebuilt from their schemas. A failed request is
    retried per `retry`."""

    async def ask(request: dict[str, Any]) -> dict[str, Any]:
        response = await provider.get_model(request["model"]).get_response(
            system_instructions=request["instructions"],
            input=request["input"],
            model_settings=_SETTINGS.validate_python(request["settings"]),
            tools=[_function_tool(t) for t in request["tools"]],
            output_schema=None if request["output"] is None else _OutputSchema(**request["output"]),
            handoffs=[_handoff(h) for h in request["handoffs"]],
            tracing=ModelTracing.DISABLED,
            previous_response_id=None,
            conversation_id=None,
            prompt=None,
        )
        u = response.usage
        return {
            "output": [item.model_dump(mode="json", exclude_unset=True) for item in response.output],
            "usage": {"input_tokens": u.input_tokens, "output_tokens": u.output_tokens, "total_tokens": u.total_tokens},
        }

    return tool(name, version=version, retry=retry)(ask)


async def run_agent(
    ctx: Ctx,
    model: Tool[[dict[str, Any]], dict[str, Any]],
    agent: Agent[Any],
    input: str | list[Any],
    *,
    context: Any = None,
    max_turns: int = 10,
    approval_queue: str = "default",
) -> RunResult:
    """Runs `agent` on `input` with `Runner.run`, asking every model turn through `model`, and
    returns the run's result. `context` is the run context function tools receive. Tool calls that
    need approval are asked with `ctx.approval` in `approval_queue`, and the run resumes with the
    answers.

    The run finishes within this call, on an event loop of its own: awaiting it never yields to the
    body's caller. A turn or approval the case has no answer for yet ends this run of the body,
    which runs again from the top when the answer is recorded."""
    _check_models(agent)
    config = RunConfig(
        model_provider=_Provider(ctx, model),
        tracing_disabled=True,
        trace_include_sensitive_data=False,
        workflow_name=ctx.workflow.name,
        group_id=ctx.case_id,
    )
    return _complete(_run(ctx, agent, input, context, max_turns, config, approval_queue))


async def _run(
    ctx: Ctx, agent: Agent[Any], input: Any, context: Any, max_turns: int, config: RunConfig, queue: str
) -> RunResult:
    result = await Runner.run(agent, input, context=context, max_turns=max_turns, run_config=config)
    while result.interruptions:
        state = result.to_state()
        asks = [ctx.approval(_approval_name(i), show=_show(i), queue=queue) for i in result.interruptions]
        decisions: tuple[Decision, ...] = await ctx.all(*asks)
        for item, decision in zip(result.interruptions, decisions, strict=True):
            if decision.outcome == "approved":
                state.approve(item)
            else:
                state.reject(item, rejection_message=_rejection(decision))
        result = await Runner.run(result.last_agent, state, max_turns=max_turns, run_config=config)
    return result


def _complete(coro: Coroutine[Any, Any, T]) -> T:
    """Runs `coro` to completion on a new event loop, in a worker thread if this thread runs one.
    An interrupt of the body (a wait or a missing key) propagates out unchanged."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="mz-agents-openai-agents") as pool:
        return pool.submit(contextvars.copy_context().run, asyncio.run, coro).result()


def _check_models(agent: Agent[Any]) -> None:
    seen: set[int] = set()
    todo = [agent]
    while todo:
        a = todo.pop()
        if id(a) in seen:
            continue
        seen.add(id(a))
        if isinstance(a.model, Model):
            raise UsageError(f"agent {a.name!r} has a Model object: name its model by string so its turns are recorded")
        todo.extend(h for h in a.handoffs if isinstance(h, Agent))


def _approval_name(item: ToolApprovalItem) -> str:
    return f"{item.tool_name}:{item.call_id}"


def _show(item: ToolApprovalItem) -> dict[str, Any]:
    return {"agent": item.agent.name, "tool": item.tool_name, "arguments": json.loads(item.arguments or "{}")}


def _rejection(decision: Decision) -> str:
    if decision.outcome == "timed_out":
        return "No reviewer answered in time, so the call was not made."
    if decision.outcome == "edited":
        return (
            f"A reviewer did not approve this call as asked and proposed these arguments: {json.dumps(decision.edited)}"
        )
    return f"A reviewer rejected this call{': ' + decision.note if decision.note else '.'}"


class _Provider(ModelProvider):
    def __init__(self, ctx: Ctx, model: Tool[[dict[str, Any]], dict[str, Any]]) -> None:
        self._ctx, self._model = ctx, model

    def get_model(self, model_name: str | None) -> Model:
        return _RecordedModel(self._ctx, self._model, model_name)


class _RecordedModel(Model):
    """A model whose every turn is a recorded call of an mz-agents tool."""

    def __init__(self, ctx: Ctx, model: Tool[[dict[str, Any]], dict[str, Any]], name: str | None) -> None:
        self._ctx, self._model, self.model = ctx, model, name

    async def get_response(
        self,
        system_instructions: str | None,
        input: Any,
        model_settings: ModelSettings,
        tools: list[Any],
        output_schema: AgentOutputSchemaBase | None,
        handoffs: list[Handoff],
        tracing: ModelTracing,
        *,
        previous_response_id: str | None,
        conversation_id: str | None,
        prompt: Any,
    ) -> ModelResponse:
        if previous_response_id or conversation_id or prompt:
            raise UsageError("server-side conversations and stored prompts cannot be replayed; leave them unset")
        settings = model_settings.to_json_dict()
        if isinstance(settings.get("extra_args"), dict):
            settings["extra_args"].pop("prompt_cache_key", None)  # Generated per Runner.run, so it differs every run.
        request = {
            "model": self.model,
            "instructions": system_instructions,
            "input": input,
            "settings": settings,
            "tools": [_tool_schema(t) for t in tools],
            "handoffs": [
                {
                    "tool_name": h.tool_name,
                    "tool_description": h.tool_description,
                    "input_json_schema": h.input_json_schema,
                    "agent_name": h.agent_name,
                    "strict_json_schema": h.strict_json_schema,
                }
                for h in handoffs
            ],
            "output": None
            if output_schema is None or output_schema.is_plain_text()
            else {
                "type_name": output_schema.name(),
                "schema": output_schema.json_schema(),
                "strict": output_schema.is_strict_json_schema(),
            },
        }
        answer = await self._ctx.tool(self._model, request)
        return ModelResponse(
            output=_OUTPUT.validate_python(answer["output"]),
            usage=Usage(requests=1, **answer["usage"]),
            response_id=None,
        )

    def stream_response(self, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
        raise UsageError("streamed runs are not supported: each model turn is one recorded answer")


def _tool_schema(t: Any) -> dict[str, Any]:
    if not isinstance(t, FunctionTool):
        raise UsageError(f"{type(t).__name__} {getattr(t, 'name', '')!r} is not supported; use function tools")
    return {
        "name": t.name,
        "description": t.description,
        "params_json_schema": t.params_json_schema,
        "strict_json_schema": t.strict_json_schema,
    }


async def _never(_ctx: RunContextWrapper[Any], _input: str) -> Any:
    raise RuntimeError("tools and handoffs run in the body, not in the model tool")


def _function_tool(t: dict[str, Any]) -> FunctionTool:
    return FunctionTool(on_invoke_tool=_never, **t)


def _handoff(h: dict[str, Any]) -> Handoff[Any, Any]:
    return Handoff(on_invoke_handoff=_never, **h)


@dataclass
class _OutputSchema(AgentOutputSchemaBase):
    """The output schema the model is asked to follow. The body validates the answer."""

    type_name: str
    schema: dict[str, Any]
    strict: bool

    def is_plain_text(self) -> bool:
        return False

    def name(self) -> str:
        return self.type_name

    def json_schema(self) -> dict[str, Any]:
        return self.schema

    def is_strict_json_schema(self) -> bool:
        return self.strict

    def validate_json(self, json_str: str) -> Any:
        raise NotImplementedError("the body validates the model's answer")
