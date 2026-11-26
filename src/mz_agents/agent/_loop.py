"""`model_tool` and `run_agent`: a model as a recorded tool, and a loop over a toolbox."""

from __future__ import annotations

import inspect
import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from pydantic import TypeAdapter, ValidationError

from mz_agents.agent._entries import NESTED, _errors
from mz_agents.agent._policy import withdraw
from mz_agents.agent._toolbox import Toolbox
from mz_agents.sdk._pending import EffectHandle
from mz_agents.sdk.declarations import Retry, Tool, tool
from mz_agents.sdk.errors import MzAgentsError, PermanentError, UsageError
from mz_agents.sdk.jsonable import json_schema, to_json

if TYPE_CHECKING:
    from mz_agents.sdk.ctx import Ctx

T = TypeVar("T")

FINAL = "final_result"  # The tool a model calls with its answer when `output=` is set.
_MAX_SAFE = 2**53  # Beyond it an integer has no canonical JSON form, and a request holding one cannot be hashed.


class _Fail:
    def __repr__(self) -> str:
        return "FAIL"


FAIL: Any = _Fail()
"""`on_limit=FAIL`: a loop that reaches `max_turns` raises AgentTurnLimitError."""


class _Keep:
    def __repr__(self) -> str:
        return "KEEP"


KEEP: Any = _Keep()
"""`on_limit=KEEP`: a loop that reaches `max_turns` decides nothing. What the case last decided
stands: its effects are declared again as they were, and its last output is the output."""


class AgentTurnLimitError(MzAgentsError):
    """`run_agent` reached `max_turns` before the model finished, with `on_limit=FAIL`, or in a step
    or an iteration with the default: nothing stands there to keep. Nothing the model asked for in
    this run was declared. Left uncaught, the run fails: the case's effects are frozen as they
    are until something the run read changes."""


@dataclass
class AgentResult(Generic[T]):
    """What `run_agent` returns.

    output     the validated `output=` instance, or the model's final text. When the loop reached
               `max_turns`: the case's last output with `on_limit=KEEP` (None if it has none),
               else `on_limit`'s value.
    messages   the transcript. Pass it back as `input` to continue the conversation.
    effects    the handles of the effects declared, in the order the model asked for them. To act
               on their outcomes, read `confirmed` on them and return: do not await them, or
               an effect that replaces another is never sent.
    usage      token counts summed over the turns, as the model tool reported them.
    turns      how many model turns the loop took.
    completed  False when the loop reached `max_turns`.
    """

    output: T
    messages: list[dict[str, Any]]
    effects: list[EffectHandle[Any]] = field(default_factory=list)
    usage: dict[str, int] = field(default_factory=dict)
    turns: int = 0
    completed: bool = True


def model_tool(
    name: str,
    ask: Callable[[dict[str, Any]], Any],
    *,
    version: str,
    retry: Retry | None = None,
) -> Tool[[dict[str, Any]], dict[str, Any]]:
    """A `@tool` that asks a model for one turn. Register it with `Endpoint(tools=...)` and pass it
    to `run_agent`. Its body runs in the endpoint only for a request the case has not recorded.

        clerk = model_tool("llm.clerk", anthropic("claude-opus-5-5"), version="1")

    `ask` is `(request) -> answer`, sync or async. The request is `{"instructions", "messages",
    "tools", "output"}`: the messages hold `text`, `tool_use` and `tool_result` blocks, `tools` the
    specs, and `output` the name of the tool the model must finish with, or None. The answer is
    `{"content": [blocks], "stop_reason", "usage"}`, or just the blocks. A stand-in for a test is a
    plain function.

    The whole request is what an answer is recorded by, so new instructions, another transcript or
    other specs ask again by themselves. `version` covers what the request does not hold: the model
    and its settings. An `ask` with a `digest` attribute, as `mz_agents.agent.anthropic.anthropic`
    returns, has it appended to the version.

    An answer cut off at `max_tokens`, or a refusal, is an error answer: `run_agent` raises
    ToolError. `retry` defaults to three attempts. An error answer is asked again after five
    minutes while a live case still reads it."""
    digest = getattr(ask, "digest", None)

    async def turn(request: dict[str, Any]) -> dict[str, Any]:
        answer = ask(request)
        if inspect.isawaitable(answer):
            answer = await answer
        answer = {"content": answer} if isinstance(answer, list) else dict(answer)
        content = list(answer.get("content") or [])
        called = any(b.get("type") == "tool_use" for b in content)
        stop = answer.get("stop_reason") or ("tool_use" if called else "end_turn")
        if stop == "refusal":
            raise PermanentError("the model declined to answer")
        if stop == "max_tokens":
            raise PermanentError("the model's answer was cut off at max_tokens")
        return {"content": content, "stop_reason": stop, "usage": dict(answer.get("usage") or {})}

    return tool(
        name,
        version=version if digest is None else f"{version}+{digest}",
        retry=Retry(max_attempts=3) if retry is None else retry,
    )(turn)


def _safe(value: Any) -> Any:
    """`value` with every integer that has no canonical JSON form as text. A model may write one
    in a tool call, and the next request would then fail to hash on every run."""
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and abs(value) > _MAX_SAFE:
        return str(value)
    if isinstance(value, dict):
        return {k: _safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_safe(v) for v in value]
    return value


def _text(value: Any) -> str:
    return value if isinstance(value, str) else json.dumps(value, sort_keys=True, default=str)


def _messages(input: Any) -> list[dict[str, Any]]:
    if isinstance(input, list) and input and all(isinstance(m, dict) and "role" in m for m in input):
        return list(input)
    return [{"role": "user", "content": _text(to_json(input))}]


def _final_spec(output: Any) -> tuple[dict[str, Any], bool]:
    """The spec of the tool a model answers with, and whether the answer is wrapped in `value`."""
    schema = dict(json_schema(output))
    schema.pop("title", None)
    wrapped = schema.get("type") != "object"
    if wrapped:
        defs = schema.pop("$defs", None)
        schema = {"type": "object", "properties": {"value": schema}, "required": ["value"]}
        if defs:
            schema["$defs"] = defs
    spec = {"name": FINAL, "description": "Give your final answer. Call this once, when you are done.",
            "input_schema": schema}  # fmt: skip
    return json.loads(json.dumps(spec)), wrapped


async def run_agent(
    ctx: Ctx,
    model: Tool[[dict[str, Any]], dict[str, Any]],
    input: Any,
    *,
    tools: Toolbox | Sequence[Any],
    instructions: str | None = None,
    output: Any = None,
    max_turns: int = 8,
    on_limit: Any = KEEP,
) -> AgentResult[Any]:
    """Lets a model work with a list of entries until it answers, then declares the effects it
    asked for. Returns an AgentResult.

        result = await run_agent(ctx, clerk, brief(inv), instructions=SYSTEM, output=Verdict, tools=[
            Read(purchase_orders, description="A purchase order."),
            vendor_directory,
            Maintain(hold, bind={"invoice_id": ctx.key}),
            Commit(email, bind={"invoice_id": ctx.key}, approval="ap"),
        ])
        return result.output

    model         a `model_tool`. Every turn is a recorded call of it, so a later run of the body
                  replays the loop from recorded answers and asks the model only from the first
                  turn whose request changed.
    input         what the model is asked: text, a JSON-able value, or the messages of an earlier
                  result to continue. Keep it to what the decision depends on.
    tools         entries, or a Toolbox: `Read`, `Call` or a bare `@tool`, `Maintain`, `Commit`,
                  or a function over `ctx`.
    instructions  the system prompt.
    output        the type of the answer. The model finishes by calling `final_result` with it.
                  Without it the answer is the text of the first turn that calls no tool.
    max_turns     model turns, at most.
    on_limit      what reaching `max_turns` does. KEEP (the default) decides nothing: what the
                  case last decided stands (`ctx.keep`), its last output is the output, and
                  `completed` is False. In a step, an iteration, or an agent run from another
                  agent's function entry, nothing stands to keep, and KEEP raises
                  AgentTurnLimitError there. FAIL always raises it, which fails the
                  run and freezes the case's effects. Any other value is returned as the output:
                  the run then declares nothing, so what an earlier run maintained is taken
                  back, subject to the entries' `retract=` guards.

    Reads and `@tool` calls happen as the model makes them. `Maintain` and `Commit` calls are
    recorded and declared when the loop ends, so nothing is sent while the model is deciding.
    Raises ToolError when the model tool's answer is an error, and UsageError for a `Maintain`
    entry inside a step or an iteration."""
    kit = tools if isinstance(tools, Toolbox) else Toolbox(tools)
    specs = kit.specs()
    final: TypeAdapter[Any] | None = None
    wrapped = False
    if output is not None:
        if FINAL in kit.entries:
            raise UsageError(f"an entry is named {FINAL!r}, the name of the tool the model answers with")
        spec, wrapped = _final_spec(output)
        specs.append(spec)
        final = TypeAdapter(output)
    # What earlier turns read under a grant that has gone is not shown to the model again.
    messages = withdraw(ctx, _messages(input))
    usage: dict[str, int] = {}

    async def done(value: Any, turns: int) -> AgentResult[Any]:
        return AgentResult(value, messages, await kit.declare(ctx), usage, turns)

    for turn in range(1, max_turns + 1):
        request = {
            "instructions": instructions,
            "messages": messages,
            "tools": specs,
            "output": None if final is None else FINAL,
        }
        answer = await ctx.tool(model, request)
        content = _safe(answer.get("content") or [])
        for k, v in (answer.get("usage") or {}).items():
            if isinstance(v, int) and not isinstance(v, bool):
                usage[k] = usage.get(k, 0) + v
        messages = [*messages, {"role": "assistant", "content": content}]
        calls = [b for b in content if isinstance(b, dict) and b.get("type") == "tool_use"]
        if not calls:
            if final is None:
                text = "".join(b.get("text", "") for b in content if isinstance(b, dict) and b.get("type") == "text")
                return await done(text, turn)
            messages.append({"role": "user", "content": f"Finish by calling {FINAL} with your answer."})
            continue
        answers = [c for c in calls if final is not None and c.get("name") == FINAL]
        others = [c for c in calls if c not in answers]
        ran = iter(await kit.call_all(ctx, [(c.get("name", ""), c.get("input")) for c in others]))
        results: list[dict[str, Any]] = []
        value: Any = FAIL
        for c in calls:
            if c in answers:
                assert final is not None
                try:
                    given = c.get("input")
                    value = final.validate_python(given.get("value") if wrapped and isinstance(given, dict) else given)
                    out = {"content": "Recorded.", "is_error": False}
                except ValidationError as e:
                    out = {"content": f"The answer is not valid: {_errors(e)}", "is_error": True}
            else:
                out = next(ran)
            block = {"type": "tool_result", "tool_use_id": c.get("id"), "content": _text(out["content"])}
            if "permit" in out:
                block["permit"] = out["permit"]
            if out["is_error"]:
                block["is_error"] = True
            results.append(block)
        messages = [*messages, {"role": "user", "content": results}]
        if value is not FAIL:
            return await done(value, turn)
    # What stands is the case's last decision. A step, an iteration, or an agent run from inside
    # another agent's function entry has no decision of its own to keep.
    if on_limit is FAIL or (on_limit is KEEP and (ctx._round.scope is not None or NESTED.get())):
        raise AgentTurnLimitError(
            f"the model did not finish in {max_turns} turns"
            + (
                ""
                if on_limit is FAIL
                else ". Pass on_limit= a value to return: a step, an iteration or an agent inside another keeps nothing"
            )
        )
    if on_limit is not KEEP:
        await kit.declare(ctx, nothing=True)
        return AgentResult(on_limit, messages, [], usage, max_turns, completed=False)
    stood = ctx.keep().output
    ctx.log("the model did not finish: kept what the case last decided", level="warning", turns=max_turns)
    if final is not None and stood is not None:
        try:
            stood = final.validate_python(stood)
        except ValidationError:
            pass  # An output of another shape, from before the code changed: returned as it is.
    return AgentResult(stood, messages, [], usage, max_turns, completed=False)
