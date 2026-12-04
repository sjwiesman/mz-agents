"""Run an OpenAI Agents SDK agent inside a materialized agent's body. Needs `mz-workflows[openai-agents]`.

Declare the model as an observable, register it on the endpoint, and run the agent from the body:

    LLM = model("llm.clerk", OpenAIProvider(), version="gpt-5.1-1")
    clerk = Agent(name="clerk", instructions="...", tools=[...], model="gpt-5.1")

    @wf.run
    async def handle(ctx: Ctx, inv: Invoice) -> str:
        result = await run_agent(ctx, LLM, clerk, brief(inv), context=Desk(ctx, inv), approval_queue="ap")
        return result.final_output

    ENDPOINT = Endpoint([wf], observables=[LLM], ...)

Every model turn is a call of the model observable, recorded per case by its request: the instructions,
the transcript, the tool and handoff schemas, the output schema and the settings. A re-run of the
body replays the agent from recorded answers up to the first turn whose request changed, and asks
the model only from there. Bump the observable's `version` when the model behind the provider changes.

Function tools run in the body and reach the case through the run context (`context=`). What a
tool's body calls on the ctx says what kind of tool it is:

- `ctx.rows` reads a view. A change to the row re-runs the body, the tool returns the new row, and
  the model is asked again from the turn that saw it.
- `await ctx.observe(...)` calls an outside service, recorded like the model.
- `ctx.maintain` or `ctx.commit` declares an effect. The gate sends it after its settle window, so
  the tool returns that it is requested, not that it is done. A maintained effect stays in effect
  while the agent keeps calling the tool, and is undone when a later run stops calling it.

A function tool with `needs_approval` is asked as `ctx.approval` in `approval_queue`, named after
the tool and a digest of its arguments: a call made again with equal arguments reads the answer
already given. Approved, the call runs. Anything else, the model is told the call was
not made.

Only function tools and handoffs are supported, and every agent names its model by string, so the
provider routes it through the model observable. Streaming, sessions, `previous_response_id` and
`conversation_id` live outside the case and cannot be replayed.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from typing import Any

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
    Runner,
    RunResult,
    Tool,
    Usage,
)
from agents.items import TResponseOutputItem
from pydantic import TypeAdapter

from mz_workflows.agents._entries import approval_name
from mz_workflows.sdk import Ctx, Observable, UsageError, observable

__all__ = ["model", "run_agent"]

_OUTPUT: TypeAdapter[list[TResponseOutputItem]] = TypeAdapter(list[TResponseOutputItem])
_SETTINGS: TypeAdapter[ModelSettings] = TypeAdapter(ModelSettings)


def model(name: str, provider: ModelProvider, *, version: str) -> Observable[[dict[str, Any]], list[dict[str, Any]]]:
    """An observable that asks `provider`'s model for one turn. Register it with `Endpoint(observables=...)`
    and pass it to `run_agent`. Its body runs in the endpoint only for a request the case has not
    recorded, with the agent's tools and handoffs rebuilt from their schemas."""

    async def ask(request: dict[str, Any]) -> list[dict[str, Any]]:
        out = request["output"]
        response = await provider.get_model(request["model"]).get_response(
            system_instructions=request["instructions"],
            input=request["input"],
            model_settings=_SETTINGS.validate_python(request["settings"]),
            tools=[FunctionTool(on_invoke_tool=_never, **t) for t in request["tools"]],
            output_schema=None if out is None else _OutputSchema(**out),
            handoffs=[Handoff(on_invoke_handoff=_never, **h) for h in request["handoffs"]],
            tracing=ModelTracing.DISABLED,
            previous_response_id=None,
            conversation_id=None,
            prompt=None,
        )
        return [item.model_dump(mode="json", exclude_unset=True) for item in response.output]

    return observable(name, version=version)(ask)


async def run_agent(
    ctx: Ctx,
    llm: Observable[[dict[str, Any]], list[dict[str, Any]]],
    agent: Agent[Any],
    input: str | list[Any],
    *,
    context: Any = None,
    approval_queue: str = "default",
) -> RunResult:
    """Runs `agent` on `input` with `Runner.run`, asking every model turn through `llm`, a
    `model`, and returns the run's result. `context` is the run context function tools
    receive. Each tool call that needs approval is asked with `ctx.approval` in `approval_queue`,
    and the run resumes with the answers.

    The run finishes within this call, on an event loop of its own: a body may not yield.
    A turn or approval the case has no answer for yet ends this run of the body, which runs again
    from the top when the answer is recorded."""
    config = RunConfig(model_provider=_Provider(ctx, llm), tracing_disabled=True)

    async def run() -> RunResult:
        result = await Runner.run(agent, input, context=context, run_config=config)
        while result.interruptions:
            state = result.to_state()
            # A request is named by what it asks, not by the call ID: a re-sampled call with equal
            # arguments reuses the answer already given.
            asks = [
                ctx.approval(approval_name(i.tool_name or "", show), show=show, queue=approval_queue)
                for i in result.interruptions
                for show in [{"tool": i.tool_name, "arguments": json.loads(i.arguments or "{}")}]
            ]
            decisions = await ctx.all(*asks)
            for i, d in zip(result.interruptions, decisions, strict=True):
                if d.outcome == "approved":
                    state.approve(i)
                else:
                    state.reject(i, rejection_message=f"The call was not made: a reviewer answered {d.outcome}.")
            result = await Runner.run(result.last_agent, state, run_config=config)
        return result

    return asyncio.run(run())


class _Provider(ModelProvider):
    def __init__(self, ctx: Ctx, llm: Observable[..., Any]) -> None:
        self.ctx, self.llm = ctx, llm

    def get_model(self, model_name: str | None) -> Model:
        return _Recorded(self.ctx, self.llm, model_name)


class _Recorded(Model):
    """A model whose every turn is a call of a model observable."""

    def __init__(self, ctx: Ctx, llm: Observable[..., Any], name: str | None) -> None:
        self.ctx, self.llm, self.name = ctx, llm, name

    async def get_response(
        self,
        system_instructions: str | None,
        input: Any,
        model_settings: ModelSettings,
        tools: list[Tool],
        output_schema: AgentOutputSchemaBase | None,
        handoffs: list[Handoff],
        tracing: ModelTracing,
        **_: Any,
    ) -> ModelResponse:
        settings = model_settings.to_json_dict()
        # The SDK generates a prompt_cache_key per Runner.run, so it differs on every run of the body.
        (settings.get("extra_args") or {}).pop("prompt_cache_key", None)
        plain = output_schema is None or output_schema.is_plain_text()
        functions = [t for t in tools if isinstance(t, FunctionTool)]
        if len(functions) != len(tools):
            raise UsageError("run_agent supports function tools and handoffs only")
        request = {
            "model": self.name,
            "instructions": system_instructions,
            "input": input,
            "settings": settings,
            "tools": [
                {
                    "name": t.name,
                    "description": t.description,
                    "params_json_schema": t.params_json_schema,
                    "strict_json_schema": t.strict_json_schema,
                }
                for t in functions
            ],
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
            if plain
            else {
                "type_name": output_schema.name(),
                "schema": output_schema.json_schema(),
                "strict": output_schema.is_strict_json_schema(),
            },
        }
        output = await self.ctx.observe(self.llm, request)
        return ModelResponse(output=_OUTPUT.validate_python(output), usage=Usage(requests=1), response_id=None)

    def stream_response(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("each model turn is one recorded answer: run the agent with run_agent")


async def _never(*_: Any) -> Any:
    raise RuntimeError("tools and handoffs run in the body, not in the model observable")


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
