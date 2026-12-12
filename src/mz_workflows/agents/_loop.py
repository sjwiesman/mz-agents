"""`model` and `run_agent`: a model as a recorded observable, and a loop over a toolbox."""

from __future__ import annotations

import inspect
import json
import uuid
from collections.abc import Callable, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from pydantic import TypeAdapter, ValidationError

from mz_workflows.agents._describe import Opaque
from mz_workflows.agents._entries import _UNSET, Maintain, _errors
from mz_workflows.agents._policy import withdrawn
from mz_workflows.agents._toolbox import Toolbox, as_text, tool_result
from mz_workflows.sdk._fold import Continue, ReplayCtx, Stop
from mz_workflows.sdk._pending import EffectHandle
from mz_workflows.sdk.declarations import Observable, Retry, observable
from mz_workflows.sdk.errors import NoDecision, PermanentError, UsageError
from mz_workflows.sdk.history import History
from mz_workflows.sdk.jsonable import json_schema, to_json

if TYPE_CHECKING:
    from mz_workflows.sdk.ctx import Ctx

T = TypeVar("T")

FINAL = "final_result"  # The tool a model calls with its answer when `output=` is set.


class AgentTurnLimitError(NoDecision):
    """`run_agent` reached `max_turns` before the model finished. Nothing the model asked for in this
    run was declared. It is a NoDecision: left uncaught, the run decides nothing, and what the
    case last decided stands, its effects and its output. Catch it to decide something else, or
    pass `on_limit=` a value to return."""


@dataclass
class AgentResult(Generic[T]):
    """What `run_agent` returns.

    output     the validated `output=` instance, or the model's final text. When the loop reached
               `max_turns`: `on_limit`'s value.
    history    the transcript, a History of messages. Pass it back as `input` to continue the
               conversation: it is stored once, however long it grows.
    effects    the handles of the effects declared, in the order the model asked for them. To act
               on their outcomes, read `confirmed` on them and return: do not await them, or
               an effect that replaces another is never sent.
    usage      token counts summed over the turns, as the model observable reported them.
    turns      how many model turns the loop took.
    completed  False when the loop reached `max_turns`.
    """

    output: T
    history: History
    effects: list[EffectHandle[Any]] = field(default_factory=list)
    usage: dict[str, int] = field(default_factory=dict)
    turns: int = 0
    completed: bool = True


@dataclass
class AgentState:
    """The state of a `run_agent` fold after a turn: the transcript, what the toolbox gathered, the usage
    summed, the turns taken, and, once the model finished, its answer as JSON."""

    history: History
    kit: dict[str, Any]
    usage: dict[str, int] = field(default_factory=dict)
    turns: int = 0
    done: bool = False
    value: Any = None


# The live objects of each `run_agent` running, by name: what its transitions use and its seed names.
_LIVE: ContextVar[dict[str, tuple[Toolbox, Observable[..., Any], TypeAdapter[Any] | None]] | None] = ContextVar(
    "agents_live", default=None
)


def model(
    name: str,
    ask: Callable[[dict[str, Any]], Any],
    *,
    version: str,
    retry: Retry | None = None,
) -> Observable[[dict[str, Any]], dict[str, Any]]:
    """An `@observable` that asks a model for one turn. Register it with `App(observables=...)` and pass it
    to `run_agent`. Its body runs in a worker only for a request the case has not recorded.

        clerk = model("llm.clerk", anthropic("claude-opus-5-5"), version="1")

    `ask` is `(request) -> answer`, sync or async. The request is `{"instructions", "messages",
    "tools", "output"}`: the messages hold `text`, `tool_use` and `tool_result` blocks, `tools` the
    specs, and `output` the name of the tool the model must finish with, or None. The answer is
    `{"content": [blocks], "stop_reason", "usage"}`, or just the blocks. A stand-in for a test is a
    plain function.

    The whole request is what an answer is recorded by, so new instructions, another transcript or
    other specs ask again by themselves. `version` covers what the request does not hold: the model
    and its settings. An `ask` with a `digest` attribute, as `mz_workflows.agents.anthropic.anthropic`
    returns, has it appended to the version.

    An answer cut off at `max_tokens`, or a refusal, is an error answer: `run_agent` raises
    ObservableError. `retry` defaults to three attempts. An error answer is asked again after five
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

    return observable(
        name,
        version=version if digest is None else f"{version}+{digest}",
        retry=Retry(max_attempts=3) if retry is None else retry,
    )(turn)


def _history(input: Any) -> History:
    if isinstance(input, History):
        return input
    if isinstance(input, list) and input and all(isinstance(m, dict) and "role" in m for m in input):
        return History(input)
    return History([{"role": "user", "content": as_text(to_json(input))}])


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
    ctx: Ctx | ReplayCtx,
    model: Observable[[dict[str, Any]], dict[str, Any]],
    input: Any,
    *,
    name: str,
    tools: Toolbox | Sequence[Any],
    instructions: str | None = None,
    output: Any = None,
    max_turns: int = 8,
    on_limit: Any = _UNSET,
) -> AgentResult[Any]:
    """Lets a model work with a list of entries until it answers, then declares the effects it
    asked for. Returns an AgentResult.

        result = await run_agent(ctx, clerk, brief(inv), name="review", instructions=SYSTEM, output=Verdict, tools=[
            Read(purchase_orders, fields=("qty",), description="A purchase order."),
            vendor_directory,
            Maintain(hold, bind={"invoice_id": ctx.key}),
            Commit(email, bind={"invoice_id": ctx.key}, approval="ap"),
        ])
        return result.output

    model         a `model`. Every turn is a recorded call of it.
    input         what the model is asked: text, a JSON-able value, or the `history` of an earlier
                  result (or a list of messages) to continue. Keep it to what the decision depends on.
    name          the loop's name, unique where it is awaited: its turns are a `ctx.fold` of that name.
    tools         entries, or a Toolbox: `Read`, `Observe` or a bare `@observable`, `Maintain`, `Commit`,
                  or a function entry.
    instructions  the system prompt.
    output        the type of the answer. The model finishes by calling `final_result` with it.
                  Without it the answer is the text of the first turn that calls no tool.
    max_turns     model turns, at most.
    on_limit      a value to return as the output when the model has not finished in
                  `max_turns`, with `completed` False. The run then declares nothing the model
                  asked for, so what an earlier run maintained is taken back, subject to the
                  entries' `retract=` guards. Without it the loop raises AgentTurnLimitError,
                  a NoDecision: left uncaught, what the case last decided stands.

    The turns are the transitions of `ctx.fold(name)`. A run reuses each turn whose request, tool
    reads and tool states are those an earlier run of the case recorded, so a run after a new answer or
    a changed row runs only the turns from the first that changed. A turn that asks a person for
    approval always runs. Entries are described into the fold's seed, functions with the values they
    capture; an entry whose settings cannot be described makes every turn run.

    Reads and `@observable` calls happen as the model makes them. `Maintain` and `Commit` calls are
    recorded and declared when the loop ends, so nothing is sent while the model is deciding. Called
    with a `ReplayCtx`, inside another fold's transition, its toolbox may only read and observe.
    Raises ObservableError when the model observable's answer is an error, and UsageError when a `Maintain`
    entry's effect is declared inside a step."""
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
    history = await withdrawn(ctx, _history(input), name=name)
    try:
        entries: Any = kit.describe()
    except Opaque:
        entries = {"opaque": uuid.uuid4().hex}  # Never equal to an earlier run's: every turn runs.
    seed = {
        "agent": name,
        "model": [model.name, model.version],
        "instructions": instructions,
        "specs": specs,
        "output": None if final is None else FINAL,
        "wrapped": wrapped,
        "max_turns": max_turns,
        "entries": entries,
    }
    token = _LIVE.set({**(_LIVE.get() or {}), name: (kit, model, final)})
    try:
        state = await ctx.fold(name, init=AgentState(history, kit.state()), inputs=seed, step=_turn)
    finally:
        _LIVE.reset(token)
    kit.load(state.kit)
    if state.done:
        value = state.value if final is None else final.validate_python(state.value)
        return AgentResult(value, state.history, await _declare(kit, ctx), state.usage, state.turns)
    if on_limit is _UNSET:
        raise AgentTurnLimitError(f"the model did not finish in {max_turns} turns")
    kit.discard()
    await _declare(kit, ctx)
    return AgentResult(on_limit, state.history, [], state.usage, max_turns, completed=False)


async def _declare(kit: Toolbox, ctx: Ctx | ReplayCtx) -> list[EffectHandle[Any]]:
    """Declares what the model asked for. In a transition only a toolbox with nothing to declare may end."""
    if isinstance(ctx, ReplayCtx):
        if kit.requests or any(isinstance(e, Maintain) and e.retract is not None for e in kit.entries.values()):
            raise UsageError(
                "run_agent in a ctx.fold transition declares nothing: offer its model Read, Observe and function "
                "entries, and declare effects where the fold is awaited"
            )
        return []
    return await kit.declare(ctx)


async def _turn(
    r: ReplayCtx, i: int, state: AgentState, seed: dict[str, Any]
) -> Continue[AgentState] | Stop[AgentState]:
    """One model turn of `run_agent`: ask the model, run the tools it calls, and record what they told it."""
    if i >= seed["max_turns"]:
        return Stop(state)
    live = _LIVE.get()
    assert live is not None, "a run_agent turn runs only inside run_agent"
    kit, model, final = live[seed["agent"]]
    kit.load(state.kit)
    request = {"instructions": seed["instructions"], "messages": state.history, "tools": seed["specs"],
               "output": seed["output"]}  # fmt: skip
    answer = await r.observe(model, request)
    content = answer.get("content") or []
    usage = dict(state.usage)
    for k, v in (answer.get("usage") or {}).items():
        if isinstance(v, int) and not isinstance(v, bool):
            usage[k] = usage.get(k, 0) + v
    history = state.history.append({"role": "assistant", "content": content})
    turns = i + 1
    calls = [b for b in content if isinstance(b, dict) and b.get("type") == "tool_use"]
    if not calls:
        if final is None:
            text = "".join(b.get("text", "") for b in content if isinstance(b, dict) and b.get("type") == "text")
            return Stop(AgentState(history, kit.state(), usage, turns, True, text))
        history = history.append({"role": "user", "content": f"Finish by calling {FINAL} with your answer."})
        return Continue(AgentState(history, kit.state(), usage, turns))
    answers = [c for c in calls if final is not None and c.get("name") == FINAL]
    others = [c for c in calls if c not in answers]
    ran = iter(await kit.call_all(r, [(c.get("name", ""), c.get("input")) for c in others]))
    results: list[dict[str, Any]] = []
    value: Any = _UNSET
    for c in calls:
        if c in answers:
            assert final is not None
            try:
                given = c.get("input")
                value = final.validate_python(
                    given.get("value") if seed["wrapped"] and isinstance(given, dict) else given
                )
                out = {"content": "Recorded.", "is_error": False}
            except ValidationError as e:
                out = {"content": f"The answer is not valid: {_errors(e)}", "is_error": True}
        else:
            out = next(ran)
        results.append(tool_result(c.get("id"), out))
    history = history.append({"role": "user", "content": results})
    if value is not _UNSET:
        return Stop(AgentState(history, kit.state(), usage, turns, True, to_json(value)))
    return Continue(AgentState(history, kit.state(), usage, turns))
