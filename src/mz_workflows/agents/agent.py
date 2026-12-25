"""Run a model in a loop whose every step the engine can keep, repeat or resume.

The core decides what each step does and what the model hears. This module asks the model, runs the
tools and converts their values.
"""

import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from functools import cached_property, partial
from typing import TYPE_CHECKING, Any, cast

from mz_sdk_python.planning import Plan, PlanError
from mz_sdk_python.protocol import expansion_pb2
from pydantic import BaseModel, ConfigDict, Field, JsonValue, TypeAdapter

from mz_workflows.agents.model import Model, Request, Stopped
from mz_workflows.agents.state import Limits, State
from mz_workflows.agents.tools import Tool, ToolError, content, explain, failure, grants, scope
from mz_workflows.sdk.app import Action, Compute, View, Workflow, encode
from mz_workflows.sdk.loops import Continue, Iteration, Stop, build
from mz_workflows.sdk.policy import ObservationFailed
from mz_workflows.sdk.schemas import wire
from mz_workflows.sdk.worker import Ctx
from mz_workflows_contracts import dumps
from mz_workflows_contracts.application_pb2 import Function
from mz_workflows_contracts.protocol.session import ProtocolError

if TYPE_CHECKING:
    from mz_workflows.sdk.app import App

STATE = TypeAdapter(State)
# The fields of a Function that say what it may use.
GRANTS = ("views", "outputs", "calls", "observes", "maintain", "commit")


class AgentStopped(Exception):
    """The run ended without an answer, and something read its output. Check Run.stopped first."""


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


@dataclass(frozen=True, eq=False)
class Steps:
    """The body of the loop. The core says what each step does."""

    name: str
    model: Model
    case: type[BaseModel]
    output: type[BaseModel]
    instructions: str
    tools: tuple[Tool, ...]
    account: Callable[[Any], str] | None
    limits: Limits
    # What the core lets each tool use.
    scopes: Mapping[str, Function] = field(default_factory=dict)

    @property
    def __name__(self) -> str:
        return self.name

    @cached_property
    def specs(self) -> list[dict[str, Any]]:
        return [tool.spec.model_dump() for tool in self.tools]

    @cached_property
    def schema(self) -> dict[str, JsonValue]:
        return self.output.model_json_schema()

    @cached_property
    def answers(self) -> TypeAdapter[BaseModel]:
        return TypeAdapter(self.output)

    def describe(self, over: View | None, maintain: Sequence[Action], commit: Sequence[Action]) -> expansion_pb2.Agent:
        """What the runtime and its workers must agree on. The core writes the functions of the agent from it."""
        return expansion_pb2.Agent(
            name=self.name,
            over=over.name if over else None,
            case=None if over else wire(TypeAdapter(self.case)),
            model=self.model.name,
            instructions=self.instructions,
            output=wire(self.answers),
            output_json_schema=dumps(self.schema),
            tools=[self.permit(tool) for tool in self.tools],
            maintain=[action.name for action in maintain],
            commit=[action.name for action in commit],
            limits=expansion_pb2.Limits(**asdict(self.limits)),
        )

    def permit(self, tool: Tool) -> expansion_pb2.Tool:
        """What the model sees of a tool, and what the tool may use or propose."""
        allowed = self.scopes[tool.name]
        return expansion_pb2.Tool(
            name=tool.name,
            description=tool.description,
            parameters_json_schema=dumps(tool.spec.parameters),
            grants=expansion_pb2.Grants(**{grant: getattr(allowed, grant) for grant in GRANTS}),
            proposes=tool.proposes.name if tool.proposes else None,
        )

    async def __call__(self, ctx: Ctx, i: int, state: State, inputs: Inputs) -> Iteration[State]:
        case = self.case.model_validate_json(inputs.case, strict=True)
        before = STATE.dump_python(state, mode="json")
        run = Plan("agent", limits=asdict(self.limits), state=before)
        found = run.send("next", tools=[tool.name for tool in self.tools])
        if "use" in found:
            found = await self.use(ctx, run, case, before["effects"], found["use"]["call"])
        elif "prepare" in found:
            task = {
                "agent": self.name,
                "account": self.account(case) if self.account else self.name,
                "instructions": self.instructions,
                "prompt": inputs.prompt,
                "tools": self.specs,
                "output": self.schema,
            }
            found = run.send("request", task=task)
            if "ask" in found:
                found = await self.ask(ctx, run, found["ask"]["request"])
        after = STATE.validate_json(dumps(run.send("state")["state"]), strict=True)
        return Stop(after) if found["stepped"]["stop"] else Continue(after)

    async def ask(self, ctx: Ctx, run: Plan, request: str) -> dict[str, Any]:
        """Get the next turn of the model, and check an answer against the output model."""
        try:
            reply = await ctx.call(self.model, Request.model_validate_json(request, strict=True))
        except ObservationFailed as exc:
            return run.send("unanswered", reason=str(exc))
        found = run.send("replied", reply=reply.model_dump(mode="json"))
        if "check" not in found:
            return found
        try:
            written = json.dumps(found["check"]["output"])
            answer = self.output.model_validate_json(written, strict=True, extra="forbid")
            output = json.loads(encode(self.answers, answer))
        except ValueError as exc:
            return run.send("rejected", reason=explain(exc))
        return run.send("accepted", output=output)

    async def use(
        self, ctx: Ctx, run: Plan, case: BaseModel, effects: dict[str, Any], call: dict[str, Any]
    ) -> dict[str, Any]:
        """Run one call. Whatever goes wrong with it is the model's to hear about."""
        tool = next(tool for tool in self.tools if tool.name == call["tool"])
        ctx._enter_tool(self.scopes[tool.name], effects)
        told = problem = None
        try:
            value = await tool.run(ctx._for_tool(), case, call["arguments"])
            told = propose(run, tool.proposes, value) if tool.proposes else content(tool, value)
        except ProtocolError:
            raise
        except Exception as exc:  # noqa: BLE001
            problem = failure(tool, exc)
        # The tool may have started more than the part that failed.
        return run.send("used", left=ctx._leave_tool(), content=told, failure=problem)


def propose(run: Plan, action: Action, value: Any) -> str:
    """Record a target for the workflow, and return what the model hears."""
    payload = encode(action.payload, value)
    try:
        return run.send("propose", action=action.name, by={"fields": list(action.identity.fields)}, payload=payload)
    except PlanError as exc:
        # The run goes on without this proposal, for example because it has made too many.
        raise ToolError(str(exc)) from None


class Agent[B: BaseModel, T: BaseModel](Compute[[B, str], Run[T]]):
    """What app.agent returns when it has case=.

        run = await ctx.call(tracer, order, f"Parcel {order.tracking}")

    It is a compute, so list it in uses=. If its tools act, whatever calls it lists the actions too. If
    they only read or propose, ctx.freeze can keep its answer.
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
    scopes = {tool.name: scope(app, tool) for tool in tools}
    steps = Steps(name, model, subject, output, instructions, tools, account, limits or Limits(), scopes)
    loop = build(app, name, steps, [model, *uses], holds, commits, f"{name}$turn")
    result: Any = Run.__class_getitem__(output)
    cases = TypeAdapter(subject)

    async def run(ctx: Ctx, row: Any, question: str) -> Run:
        raw = encode(cases, row)
        end = await ctx.loop(loop, init=State(), inputs=Inputs(prompt=question, case=raw))
        return result(
            answer=None if end.stopped else output.model_validate_json(json.dumps(end.output), strict=True),
            stopped=end.stopped,
            detail=end.detail,
            proposals=[Proposed(action=p.action, target=p.target) for p in end.proposals.values()],
        )

    if over:

        async def follow(ctx, row):
            assert prompt
            return await run(ctx, row, prompt(row))

        follow.__name__ = name
        follow.__annotations__ = {"row": subject, "return": result}
        agent = app._register(Workflow, over, [loop], tuple(maintain), tuple(commit))(follow)
    else:
        if maintain or commit:
            raise ValueError("list the actions of an agent with case= on the workflow that runs it")
        run.__name__ = name
        run.__annotations__ = {"row": subject, "question": str, "return": result}
        agent = cast(Agent, app._register(Agent, None, [loop], holds, commits)(run))
    app.agents[name] = partial(steps.describe, over, tuple(maintain), tuple(commit))
    return agent
