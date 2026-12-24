"""Run a model in a loop whose every step the engine can keep, repeat or resume."""

import json
import logging
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from functools import cached_property
from typing import TYPE_CHECKING, Any, cast

from pydantic import BaseModel, ConfigDict, Field, JsonValue, TypeAdapter, ValidationError

from mz_workflows.agents.model import Call, Exchange, Model, Request, Result, Stopped, ToolSpec
from mz_workflows.agents.tools import PROPOSED, UNKNOWN, Effect, Effects, Tool, ToolError, content, grants, identity
from mz_workflows.protocol.framed import digest
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.sdk.app import Action, Compute, EffectFailed, EffectUnknown, Loop, View, Workflow, encode
from mz_workflows.sdk.policy import ObservationFailed
from mz_workflows.sdk.spans import Continue, Iteration, Stop, signature
from mz_workflows.sdk.worker import Ctx, HelperCtx

if TYPE_CHECKING:
    from mz_workflows.sdk.app import App

log = logging.getLogger(__name__)


class AgentStopped(Exception):
    """The run ended without an answer, and something read its output. Check Run.stopped first."""


@dataclass(frozen=True)
class Limits:
    """When to stop a run.

    Args:
        turns: How often the model is asked. The run then stops with limit.
        calls: How many tool calls it can make. After that the model is told to answer.
        proposals: How many targets it can propose.
        request_bytes: The size of one request. A larger one stops the run with limit.
    """

    turns: int = 12
    calls: int = 24
    proposals: int = 4
    request_bytes: int = 262_144

    def __post_init__(self):
        for name, n in asdict(self).items():
            if type(n) is not int or n < (name in ("turns", "request_bytes")):
                raise ValueError(f"invalid agent limit for {name}")


class Proposed(BaseModel):
    """One target that the model proposed. Run.proposed gives them with their types."""

    action: str
    target: JsonValue


class Run[T: BaseModel](BaseModel):
    """How a run of an agent ended.

        run = await ctx.call(buyer, case, case.bulletin)
        if run.stopped:
            return "needs a person"
        return run.output.part

    stopped is None if there is an answer. Otherwise it is limit, refused, truncated, schema or
    failed, and detail says more. What the run held or committed stands either way.
    """

    model_config = ConfigDict(serialize_by_alias=True, validate_by_name=True, validate_by_alias=True)

    answer: T | None = Field(alias="output")
    stopped: Stopped | None = None
    detail: str = ""
    proposals: list[Proposed] = Field(default_factory=list)

    @property
    def output(self) -> T:
        """The final answer, as the output model of the agent. Raises AgentStopped if the run has none."""
        if self.answer is None:
            raise AgentStopped(f"{self.stopped}: {self.detail}")
        return self.answer

    def proposed[A](self, action: Action[A, Any]) -> list[A]:
        """The targets the model proposed for this action, with their types.

        Check them and pass them to ctx.maintain or ctx.commit. The list is empty if the run stopped. A
        later proposal for the same key replaces an earlier one.
        """
        if self.stopped:
            return []
        return [
            action.payload.validate_json(json.dumps(p.target), strict=True)
            for p in self.proposals
            if p.action == action.name
        ]


class Inputs(BaseModel):
    prompt: str
    case: str


class State(BaseModel):
    """What one step hands to the next. Two equal states continue in the same way."""

    history: list[Exchange] = Field(default_factory=list)
    calls: int = 0
    effects: dict[str, Effect] = Field(default_factory=dict)
    proposals: dict[str, Proposed] = Field(default_factory=dict)
    output: JsonValue = None
    stopped: Stopped | None = None
    detail: str = ""

    def stop(self, reason: Stopped, detail: str = "") -> "Stop[State]":
        self.stopped, self.detail = reason, detail
        return Stop(self)

    def pending(self) -> Call | None:
        """The next call of the last turn without a result."""
        if not self.history:
            return None
        last = self.history[-1]
        return last.reply.calls[len(last.results)] if len(last.results) < len(last.reply.calls) else None


def explain(exc: ValidationError) -> str:
    return "; ".join(f"{'.'.join(map(str, e['loc'])) or 'value'}: {e['msg']}" for e in exc.errors())


@dataclass(frozen=True, eq=False)
class Steps:
    """The body of the loop. A turn and each of its calls take one step apiece.

    A changed result then repeats its own call and the turns after it, and leaves everything
    before it alone.
    """

    name: str
    model: Model
    case: type[BaseModel]
    output: type[BaseModel]
    instructions: str
    tools: tuple[Tool, ...]
    account: Callable[[Any], str] | None
    limits: Limits

    @property
    def __name__(self) -> str:
        return self.name

    @cached_property
    def specs(self) -> list[ToolSpec]:
        return [tool.spec for tool in self.tools]

    @cached_property
    def schema(self) -> dict[str, JsonValue]:
        return self.output.model_json_schema()

    @cached_property
    def signature(self) -> list:
        """What the runtime and its workers must agree on."""
        specs = [spec.model_dump() for spec in self.specs]
        return [self.model.name, self.instructions, specs, self.schema, asdict(self.limits)]

    async def __call__(self, ctx: Ctx, i: int, state: State, inputs: Inputs) -> Iteration[State]:
        case = self.case.model_validate_json(inputs.case, strict=True)
        if call := state.pending():
            state.history[-1].results.append(await self.use(ctx, state, case, call))
            state.calls += 1
            return Continue(state)
        if len(state.history) >= self.limits.turns:
            note = state.history[-1].note
            return state.stop("schema" if note else "limit", note or f"no answer in {self.limits.turns} turns")
        request = Request(
            agent=self.name,
            account=self.account(case) if self.account else self.name,
            instructions=self.instructions,
            prompt=inputs.prompt,
            history=state.history,
            tools=self.specs,
            output=self.schema,
        )
        if (size := len(request.model_dump_json().encode())) > self.limits.request_bytes:
            return state.stop("limit", f"the request reached {size} bytes")
        try:
            reply = await ctx.call(self.model, request)
        except ObservationFailed as exc:
            return state.stop("failed", str(exc))
        if reply.stopped:
            return state.stop(reply.stopped, reply.detail)
        exchange = Exchange(reply=reply)
        state.history.append(exchange)
        if not reply.calls:
            try:
                answer = self.output.model_validate_json(json.dumps(reply.output), strict=True, extra="forbid")
            except ValidationError as exc:
                exchange.note = f"That is not a valid answer. {explain(exc)}"
                return Continue(state)
            state.output = answer.model_dump(mode="json")
            return Stop(state)
        return Continue(state)

    async def use(self, ctx: Ctx, state: State, case: BaseModel, call: Call) -> Result:
        """Run one call. Whatever goes wrong with it is the model's to hear about."""

        def failed(text: str) -> Result:
            return Result(id=call.id, tool=call.tool, content=text, error=True)

        tool = next((tool for tool in self.tools if tool.name == call.tool), None)
        if tool is None:
            return failed(f"There is no tool {call.tool}.")
        if state.calls >= self.limits.calls:
            return failed("The limit on tool calls is reached. Give the final answer.")
        effects = ctx.effects = Effects(tool, state.effects)
        try:
            arguments = tool.parameters.model_validate_json(json.dumps(call.arguments), strict=True)
            value = await tool.run(ctx, case, arguments)
            await effects.settle(ctx)
            result = self.propose(tool.proposes, state, value) if tool.proposes else content(tool, value)
        except ProtocolError:
            raise
        except ValidationError as exc:
            return failed(f"Invalid arguments. {explain(exc)}")
        except EffectUnknown as exc:
            await self.settled(effects, ctx)
            return failed(f"{UNKNOWN} ({exc})")
        except (ToolError, EffectFailed, ObservationFailed) as exc:
            # The tool may have started more than the part that failed.
            await self.settled(effects, ctx)
            return failed(str(exc) or type(exc).__name__)
        except Exception as exc:
            # The arguments come from the model, so a tool that chokes on them must not stop the
            # other workflows. Its message could hold anything, so only the log gets it.
            log.exception("Tool %s failed", tool.name)
            await self.settled(effects, ctx)
            return failed(f"The tool failed with {type(exc).__name__}.")
        finally:
            ctx.effects = None
        return Result(id=call.id, tool=call.tool, content=result)

    @staticmethod
    async def settled(effects: Effects, ctx: Ctx):
        try:
            await effects.settle(ctx)
        except (EffectFailed, EffectUnknown):
            pass

    def propose(self, action: Action, state: State, target: Any) -> str:
        raw = encode(action.payload, target)
        key = identity(action, raw)
        if key not in state.proposals and len(state.proposals) >= self.limits.proposals:
            raise ToolError(f"A run can make {self.limits.proposals} proposals.")
        replaced = key in state.proposals and state.proposals[key].target != json.loads(raw)
        state.proposals[key] = Proposed(action=action.name, target=json.loads(raw))
        return f"{PROPOSED} It replaces the earlier proposal for {key}." if replaced else PROPOSED


class Agent[B: BaseModel, T: BaseModel](Compute[[B, str], Run[T]]):
    """What app.agent returns when it has case=.

        run = await ctx.call(tracer, order, f"Parcel {order.tracking}")

    List it in uses=. If its tools only read or propose, computes can call it and ctx.freeze can keep
    its answer. If they act, only a workflow or an acting tool can call it, and that one lists the
    actions too.
    """


def register_agent(
    app: "App",
    name: str,
    *,
    model: Model,
    output: type[BaseModel],
    instructions: str,
    over: View | None,
    prompt: Callable[[Any], str] | None,
    case: type[BaseModel] | None,
    tools: Sequence[Tool],
    maintain: Sequence[Action],
    commit: Sequence[Action],
    account: Callable[[Any], str] | None,
    limits: Limits | None,
) -> Workflow | Agent:
    if (over is None) == (case is None) or (over is None) != (prompt is None):
        raise ValueError("an agent takes over= with prompt=, or case=")
    tools = tuple(tools)
    if len({tool.name for tool in tools}) != len(tools):
        raise ValueError("tool names must be unique")
    subject = over.model if over else case
    assert subject
    for tool in tools:
        if tool.case is not None and not issubclass(subject, tool.case):
            raise ValueError(f"tool {tool.name} takes a {tool.case.__name__} but {name} works on a {subject.__name__}")
    uses, holds, commits = grants(tools)
    steps = Steps(name, model, subject, output, instructions, tools, account, limits or Limits())
    state, inputs = signature(steps)
    acts = bool(holds or commits)
    if name in app.loops:
        raise ValueError(f"duplicate loop: {name}")
    loop = Loop(name, steps, state, inputs, app._uses([model, *uses]), acts, holds, commits)
    app.loops[name] = loop
    result: Any = Run.__class_getitem__(output)

    async def run(ctx: HelperCtx, row: Any, question: str) -> Run:
        raw = encode(TypeAdapter(subject), row)
        # One workflow can run an agent on several cases. Each needs a loop of its own.
        part = digest("agent", [question, raw])
        end = await ctx.loop(loop, init=State(), inputs=Inputs(prompt=question, case=raw), name=f"{name}/{part}")
        return result(
            answer=None if end.stopped else output.model_validate_json(json.dumps(end.output), strict=True),
            stopped=end.stopped,
            detail=end.detail,
            proposals=list(end.proposals.values()),
        )

    if over:

        async def follow(ctx, row):
            assert prompt
            return await run(ctx, row, prompt(row))

        follow.__name__ = name
        follow.__annotations__ = {"row": subject, "return": result}
        return app._register(Workflow, over, [loop], tuple(maintain), tuple(commit))(follow)

    if maintain or commit:
        raise ValueError("list the actions of an agent with case= on the workflow that runs it")
    run.__name__ = name
    run.__annotations__ = {"row": subject, "question": str, "return": result}
    if not acts:
        return cast(Agent, app._register(Agent, None, [loop])(run))
    # A compute only reads, so an agent that acts runs inside the workflow that calls it.
    types = TypeAdapter(tuple[subject, str])
    return Agent(name, run, None, (), (), (), {}, types, TypeAdapter(result), step=loop)
