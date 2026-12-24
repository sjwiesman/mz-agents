"""Turn a Python function into something a model can call."""

import inspect
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any, get_type_hints

from pydantic import BaseModel, ConfigDict, TypeAdapter, create_model

from mz_workflows.agents.model import ToolSpec
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.sdk.app import Action, Use
from mz_workflows.sdk.worker import EffectHandle, HelperCtx

PROPOSED = "Proposed. Not carried out."
UNKNOWN = (
    "Nobody knows yet whether this happened. Do not repeat it or do something else in its place. "
    "Say in your answer that somebody has to check it."
)


class ToolError(Exception):
    """Raise this in a tool to tell the model why its call cannot work. The run continues.

        raise ToolError(f"There is no dock {dock}.")

    The model reads the message. Of other exceptions it learns only the type, except for a refused
    action or observable, whose reason it sees.
    """


@dataclass(eq=False)
class Tool[B: BaseModel]:
    """What app.tool returns. Pass it to tools= of an agent."""

    name: str
    body: Callable[..., Any]
    spec: ToolSpec
    parameters: type[BaseModel]
    case: type[B] | None
    contextual: bool
    uses: tuple[Use, ...] = ()
    maintain: tuple[Action, ...] = ()
    commit: tuple[Action, ...] = ()
    proposes: Action | None = None

    async def run(self, ctx: HelperCtx, case: B, arguments: BaseModel) -> Any:
        """Check the arguments that a model wrote and run the function. The engine uses this."""
        args: list[Any] = [ctx] if self.contextual else []
        if self.case:
            args.append(case)
        value = self.body(*args, **{name: getattr(arguments, name) for name in self.parameters.model_fields})
        return await value if inspect.isawaitable(value) else value


def build_tool(
    body: Callable,
    uses: Iterable[Use],
    maintain: Iterable[Action],
    commit: Iterable[Action],
    proposes: Action | None,
) -> Tool:
    name = getattr(body, "__name__", "")
    uses, maintain, commit = tuple(uses), tuple(maintain), tuple(commit)
    description = inspect.getdoc(body)
    if not name.isidentifier() or not description:
        raise ValueError(f"tool {name or body!r} needs a name and a docstring that tells the model when to use it")
    if proposes and (uses or maintain or commit):
        raise ValueError(f"tool {name} proposes a target and cannot do anything else")
    if any(action.inverse_of for action in (*maintain, *commit)):
        raise ValueError("compensation requires a saga")
    hints = get_type_hints(body, include_extras=True)
    params = list(inspect.signature(body).parameters.values())
    if any(p.kind != p.POSITIONAL_OR_KEYWORD or (p.name not in hints and p is not params[0]) for p in params):
        raise ValueError(f"tool {name} needs annotated parameters without * or **")
    access = getattr(hints.get(params[0].name), "access", None) if params else None
    contextual = bool(params) and (access is not None or params[0].name == "ctx")
    if contextual:
        if access is not None and access > (2 if maintain or commit else 1):
            raise ValueError(f"tool {name} asks for Ctx but lists nothing in maintain= or commit=")
        if proposes:
            raise ValueError(f"tool {name} proposes a target and takes no context")
        params = params[1:]
    case = None
    if params and params[0].name == "case":
        case = hints["case"]
        params = params[1:]
    fields: dict[str, Any] = {
        p.name: (hints[p.name], ... if p.default is inspect.Parameter.empty else p.default) for p in params
    }
    parameters = create_model(name, __config__=ConfigDict(extra="forbid"), **fields)
    schema = parameters.model_json_schema()
    schema.pop("title", None)
    if proposes:
        description += "\n\nThis proposes a change for review. It does not carry it out."
    spec = ToolSpec(name=name, description=description, parameters=schema)
    return Tool(name, body, spec, parameters, case, contextual, uses, maintain, commit, proposes)


class Effect(BaseModel):
    """Something the run asked for, and what came of it."""

    kind: str
    target: str
    result: str | None = None
    refusal: str | None = None
    unknown: str | None = None


def identity(action: Action, raw: str) -> str:
    return f"{action.name}/{action.identify(raw)[1]}"


@dataclass
class Effects:
    """What earlier calls of the run asked for, and what the current one adds.

    One run can ask for each key once, because the engine keeps one target for each. The same
    request again is not a new one, so it gets the first answer. The model hears about any
    other request for a used key.

    While the outcome of a commit is unknown, the run cannot commit the same action under another
    key. A rule could refuse that for good, and a model tries it whatever its instructions say.
    Settling the outcome resumes the run from the first commit, so the second can then go ahead.
    """

    tool: Tool
    known: dict[str, Effect]
    fresh: dict[str, tuple[Effect, EffectHandle]] = field(default_factory=dict)

    def declare(
        self, ctx: HelperCtx, action: Action, kind: str, raw: str, declare: Callable[[], EffectHandle]
    ) -> EffectHandle:
        if action not in (self.tool.maintain if kind == "maintain" else self.tool.commit):
            raise ProtocolError(f"tool {self.tool.name} must list {action.name} in {kind}=")
        key = identity(action, raw)
        if key in self.fresh:
            effect, handle = self.fresh[key]
        elif effect := self.known.get(key):
            answer = pb.Answer(result=effect.result, refusal=effect.refusal, unknown=effect.unknown)
            handle = EffectHandle.answered(ctx, action, answer)
        elif kind == "commit" and (open_ := self.undecided(action)):
            raise ToolError(f"Not attempted. Nobody knows yet whether {open_} happened. Say that in your answer.")
        else:
            effect, handle = self.fresh[key] = Effect(kind=kind, target=raw), declare()
        if (effect.kind, effect.target) != (kind, raw):
            raise ToolError(f"This run already asked for {key} with other terms. It cannot change or repeat that.")
        return handle

    def undecided(self, action: Action) -> str | None:
        return next((key for key, e in self.known.items() if e.unknown and key.startswith(f"{action.name}/")), None)

    async def settle(self, ctx: HelperCtx):
        """Wait for everything the tool started, so that each later call knows how it went.

        This raises for a failure that the tool never looked at. One that it awaited and caught is
        its own to report.
        """
        try:
            await ctx.all(*(handle for _, handle in self.fresh.values() if not handle.answer))
        finally:
            for key, (effect, handle) in self.fresh.items():
                if handle.answer:
                    kind = handle.answer.WhichOneof("terminal")
                    self.known[key] = effect.model_copy(update={kind: getattr(handle.answer, kind)})


def grants(tools: Sequence[Tool]) -> tuple[list[Use], tuple[Action, ...], tuple[Action, ...]]:
    """Everything the tools use between them."""
    return (
        [use for tool in tools for use in tool.uses],
        tuple(dict.fromkeys(action for tool in tools for action in tool.maintain)),
        tuple(dict.fromkeys(action for tool in tools for action in tool.commit)),
    )


ANY = TypeAdapter(Any)


def content(tool: Tool, value: Any) -> Any:
    """What a tool returned, as JSON for the model. An action without a receipt is still done."""
    if value is None and (tool.maintain or tool.commit):
        return "Done."
    return ANY.dump_python(value, mode="json")
