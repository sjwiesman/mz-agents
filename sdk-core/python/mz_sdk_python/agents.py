"""Run an agent, one step for each turn of the model and for each tool call.

The core decides what a step does, what the model hears and what a tool may do. This module asks the
model, runs the tools and converts their values.
"""

import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import GenericAlias
from typing import TYPE_CHECKING, Any, Literal

from mz_workflows_host import host_pb2 as pb  # ty: ignore[import-not-found]
from pydantic import BaseModel, Field, JsonValue, TypeAdapter, ValidationError

from mz_workflows_contracts import application_pb2, decode_application, dumps, loads

from .actions import EffectRefused, EffectUnknown, ObservationFailed, attempt, require_plain
from .codec import encode
from .declarations import Action, Agent, Application, Model, Tool, View, build, identity
from .errors import RequestRejected
from .loops import walk
from .planning import Plan, PlanError, outcome

if TYPE_CHECKING:
    from .worker import Context

log = logging.getLogger(__name__)

ANY: TypeAdapter[Any] = TypeAdapter(Any)


class ToolError(Exception):
    """Raise this in a tool to tell the model why its call cannot work. The run goes on.

    The model reads the message. Of an unexpected exception it learns only the type.
    """


class Call(BaseModel):
    """A tool that the model wants to use. Nobody has checked the arguments yet."""

    id: str
    tool: str
    arguments: JsonValue


class Result(BaseModel):
    """What the model is told about one of its calls."""

    id: str
    tool: str
    content: JsonValue
    error: bool


class Reply(BaseModel):
    """One turn of a model. It has calls, or output, or stopped.

    raw is the provider's own form of the turn, which the next request returns unchanged.
    """

    calls: list[Call] = Field(default_factory=list)
    output: JsonValue = None
    stopped: Literal["refused", "truncated", "schema"] | None = None
    detail: str = ""
    raw: JsonValue = None


class Exchange(BaseModel):
    """A past turn and the results of its calls. note says what was wrong with its answer."""

    reply: Reply
    results: list[Result]
    note: str


class ToolSpec(BaseModel):
    """A tool as the model sees it. parameters is a JSON schema."""

    name: str
    description: str
    parameters: dict[str, JsonValue]


class ModelRequest(BaseModel):
    """Everything that a model gets to see in one turn. output is the JSON schema of the answer.

    agent and account say who asks. Do not send them to the model.
    """

    agent: str
    account: str
    instructions: str
    prompt: str
    history: list[Exchange]
    tools: list[ToolSpec]
    output: dict[str, JsonValue]


class Proposed(BaseModel):
    """A target that the model proposed. AgentRun.proposed gives it its type."""

    action: str
    target: JsonValue


class AgentRun[O: BaseModel](BaseModel):
    """How a run of an agent ended. What its tools committed stands either way.

    run = ctx.run(ADVISOR, order, f"Advise on order {order.id}")
    if run.output is None:
        return f"needs a person: {run.detail}"
    """

    output: O | None
    # Why there is no output. None if there is one.
    stopped: Literal["limit", "refused", "truncated", "schema", "failed"] | None
    detail: str
    proposals: list[Proposed]

    def proposed[T](self, action: Action[T, Any]) -> list[T]:
        """The targets that the model proposed for an action, or none if the run stopped.

        Check them, and commit the ones to carry out.
        """
        if self.stopped:
            return []
        target: TypeAdapter[T] = TypeAdapter(action.target)
        found = [proposal.target for proposal in self.proposals if proposal.action == action.name]
        return [target.validate_json(dumps(value), strict=True) for value in found]


type Ask = Callable[[ModelRequest], Reply]
# Takes the context, the row or the case of the run, and the arguments that the model wrote.
type ToolBody = Callable[[Context, Any, Any], Any]


class BoundModel:
    """A model with the code that asks it."""

    arguments: TypeAdapter[tuple[ModelRequest]] = TypeAdapter(tuple[ModelRequest])
    reply = TypeAdapter(Reply)

    def __init__(self, model: Model, ask: Ask):
        require_plain(ask)
        self.model, self.ask = model, ask

    def perform(self, run: pb.RunProvider) -> pb.ProviderResult:
        (request,) = self.arguments.validate_json(run.args, strict=True)
        return attempt(run, lambda: self._answer(request), self.reply)

    def _answer(self, request: ModelRequest) -> Reply:
        try:
            return self.ask(request)
        except ObservationFailed as failed:
            raise EffectRefused(str(failed)) from failed


@dataclass(frozen=True)
class _Settings:
    """What the artifact says about the steps of an agent."""

    specs: list[dict[str, Any]]
    output: dict[str, Any]
    limits: dict[str, int]
    # The serialized grants of each tool.
    grants: dict[str, bytes]


class BoundAgent[I: BaseModel, O: BaseModel]:
    """An agent with the code that this worker has for it."""

    def __init__(self, agent: Agent[I, O], prompt: Callable[[I], str] | None, tools: Mapping[Tool[Any], ToolBody]):
        if (prompt is not None) != isinstance(agent.over, View):
            raise ValueError(f"agent {agent.name}: bind prompt exactly if it is over a view")
        if set(tools) != set(agent.tools):
            raise ValueError(f"agent {agent.name}: bind exactly the tools that it declares")
        for body in (prompt, *tools.values()):
            if body is not None:
                require_plain(body)
        self.agent, self.prompt = agent, prompt
        self.tools = {tool.name: (tool, body) for tool, body in tools.items()}
        self.turn = f"{agent.name}$turn"
        self.settings = _settings(agent, self.turn)
        self.row: TypeAdapter[I] = TypeAdapter(agent.case)
        # What a caller passes to an agent with a case, and what it gets back.
        arguments: Any = GenericAlias(tuple, (agent.case, str))
        result: Any = AgentRun.__class_getitem__(agent.output)
        self.arguments: TypeAdapter[Any] = TypeAdapter(arguments)
        self.result: TypeAdapter[Any] = TypeAdapter(result)
        self.output: TypeAdapter[O] = TypeAdapter(agent.output)

    def run(self, ctx: "Context", raw: str) -> str:
        """Start the run of a row or a case, and return how it ended."""
        if self.prompt is None:
            case, prompt = self.arguments.validate_json(raw, strict=True)
        else:
            case = self.row.validate_json(raw, strict=True)
            prompt = self.prompt(case)
        inputs = dumps({"case": encode(self.row, case), "prompt": prompt})
        start = Plan("agent", limits=self.settings.limits, state={}).send("state")["state"]
        end = loads(walk(ctx, self.turn, state=dumps(start), inputs=inputs)["state"])
        return dumps(
            {
                "output": None if end["stopped"] else end["output"],
                "stopped": end["stopped"],
                "detail": end["detail"],
                "proposals": list(end["proposals"].values()),
            }
        )

    def step(self, ctx: "Context", position: int, state: str, inputs: str) -> tuple[bool, str]:
        """Do what the core says for one step."""
        given, settings = loads(inputs), self.settings
        run = Plan("agent", limits=settings.limits, state=loads(state))
        found = run.send("next", tools=list(self.tools))
        if "use" in found:
            case = self.row.validate_json(given["case"], strict=True)
            found = self._use(ctx, run, case, found["use"]["call"])
        elif "prepare" in found:
            task = {
                "agent": self.agent.name,
                "account": self.agent.name,
                "instructions": self.agent.instructions,
                "prompt": given["prompt"],
                "tools": settings.specs,
                "output": settings.output,
            }
            found = run.send("request", task=task)
            if "ask" in found:
                found = self._ask(ctx, run, found["ask"]["request"])
        return found["stepped"]["stop"], dumps(run.send("state")["state"])

    def _ask(self, ctx: "Context", run: Plan, request: str) -> dict[str, Any]:
        """Get the next turn of the model, and check an answer against the output type."""
        try:
            reply = ctx._observe(self.agent.model.name, f"[{request}]")
        except ObservationFailed as failed:
            return run.send("unanswered", reason=str(failed))
        found = run.send("replied", reply=loads(reply))
        if "check" not in found:
            return found
        try:
            answer = self.output.validate_json(dumps(found["check"]["output"]), strict=True, extra="forbid")
            output = loads(encode(self.output, answer))
        except ValueError as error:
            return run.send("rejected", reason=_explain(error))
        return run.send("accepted", output=output)

    def _use(self, ctx: "Context", run: Plan, case: I, call: dict[str, Any]) -> dict[str, Any]:
        """Run one call with the grants of its tool. The model hears of whatever goes wrong with it."""
        tool, body = self.tools[call["tool"]]
        effects = run.send("state")["state"]["effects"]
        remembered = {key: _remembered(effect) for key, effect in effects.items()}
        grants = self.settings.grants[tool.name]
        ctx._ask(enter_tool=pb.EnterTool(token=ctx._token, function=grants, effects=remembered))
        told: dict[str, Any] = {}
        doubt = None
        try:
            told["content"] = self._run_tool(ctx, run, case, tool, body, call["arguments"])
        except EffectUnknown as unknown:
            doubt = str(unknown)
        except RequestRejected as rejected:
            # Any other rejection is a mistake in the tool, and the model cannot correct it.
            if rejected.code != pb.Rejected.CODE_DECLINED:
                raise
            told["failure"] = rejected.message
        except (ToolError, EffectRefused, ObservationFailed, PlanError) as error:
            told["failure"] = str(error) or type(error).__name__
        except Exception as error:
            # The model wrote the arguments, so a tool that chokes on them must not stop the other
            # workflows. The message could hold anything, so only the log gets it.
            log.exception("Tool %s failed", tool.name)
            told["failure"] = f"The tool failed with {type(error).__name__}."
        # This waits for everything that the tool started, however it ended.
        left = _left(ctx._ask(leave_tool=pb.LeaveTool(token=ctx._token)).left)
        if doubt is not None:
            left.setdefault("unknown", doubt)
        return run.send("used", left=left, **told)

    def _run_tool(self, ctx: "Context", run: Plan, case: I, tool: Tool[Any], body: ToolBody, written: Any) -> Any:
        try:
            arguments = tool.arguments.model_validate_json(dumps(written), strict=True, extra="forbid")
        except ValidationError as error:
            raise ToolError(f"Invalid arguments. {_explain(error)}") from error
        value = body(ctx, case, arguments)
        if action := tool.proposes:
            payload = encode(TypeAdapter(action.target), value)
            by = {"fields": list(identity(action).fields)}
            return run.send("propose", action=action.name, by=by, payload=payload)
        if value is None and tool.commits:
            return "Done."
        content = ANY.dump_python(value, mode="json")
        # A value without a wire form fails this call, and not the whole run.
        dumps(content)
        return content


def _settings(agent: Agent[Any, Any], turn: str) -> _Settings:
    """Let the core describe the agent, so that a worker asks exactly what the artifact declares."""
    app = decode_application(build(Application("binding", (agent,))).data)
    (step,) = (function for function in app.functions if function.name == turn)
    _, _, specs, output, limits, permissions = loads(step.settings)["body"]
    grants = {}
    for name, allowed in permissions.items():
        del allowed["proposes"]
        grants[name] = application_pb2.Function(name=name, **allowed).SerializeToString(deterministic=True)
    return _Settings(specs, output, limits, grants)


def _remembered(effect: dict[str, Any]) -> pb.Remembered:
    terminals = ("result", "refusal", "unknown")
    answer = pb.Answer(**{name: effect[name] for name in terminals if effect[name] is not None})
    return pb.Remembered(
        kind=effect["kind"], target=effect["target"], promote_after_ms=effect["promote_after_ms"], answer=answer
    )


def _left(left: pb.Left) -> dict[str, Any]:
    effects = {
        key: {
            "kind": effect.kind,
            "target": effect.target,
            "promote_after_ms": effect.promote_after_ms if effect.HasField("promote_after_ms") else None,
            **outcome(effect.answer),
        }
        for key, effect in left.effects.items()
    }
    missed = {name: getattr(left, name) for name in ("refusal", "unknown") if left.HasField(name)}
    return {"effects": effects, **missed}


def _explain(error: ValueError) -> str:
    if not isinstance(error, ValidationError):
        return str(error)
    return "; ".join(f"{'.'.join(map(str, e['loc'])) or 'value'}: {e['msg']}" for e in error.errors())
