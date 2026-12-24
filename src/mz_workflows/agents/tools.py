"""Turn a Python function into something a model can call.

The core holds a running tool to its grants and remembers what the run asked for. This module has the
functions and types behind that, and turns exceptions into what the model hears.
"""

import inspect
import json
import logging
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, get_type_hints

from pydantic import BaseModel, ConfigDict, JsonValue, TypeAdapter, ValidationError, create_model

from mz_workflows.agents.model import ToolSpec
from mz_workflows.sdk.app import Action, EffectFailed, EffectUnknown, Use, View
from mz_workflows.sdk.policy import ObservationFailed
from mz_workflows.sdk.worker import Ctx, EffectHandle
from mz_workflows_contracts import dumps
from mz_workflows_contracts.application_pb2 import Function
from mz_workflows_core.agent import UNKNOWN
from mz_workflows_core.events import Enter, Left
from mz_workflows_core.tools import Declined, Effect

if TYPE_CHECKING:
    from mz_workflows.sdk.app import App

log = logging.getLogger(__name__)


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

    async def run(self, ctx: Ctx, case: B, written: JsonValue) -> Any:
        """Check the arguments that a model wrote and run the function. The engine uses this."""
        arguments = self.parameters.model_validate_json(json.dumps(written), strict=True)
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


class ToolCtx(Ctx):
    """The context of a step while one of its tools runs."""

    def __init__(self, ctx: Ctx, tool: Function, effects: Mapping[str, Effect]):
        super().__init__(ctx.driver, Enter(ctx.id, ctx.fn.name, ctx.raw))
        self.core.enter_tool(self.id, tool, effects)

    def _declare[T, R](self, kind: str, action: Action[T, R], value: T, delay: int | None = None) -> EffectHandle[R]:
        try:
            return super()._declare(kind, action, value, delay)
        except Declined as exc:
            raise ToolError(str(exc)) from None

    def leave(self) -> Left:
        """Wait for everything the tool started, however it ended."""
        return self._settle(self.core.leave_tool(self.id))


def scope(app: "App", tool: Tool) -> Function:
    """What the core lets this tool use, whatever the other tools of the agent list."""
    used = app._uses(tool.uses)
    used.check(f"tool {tool.name}", tool.maintain, tool.commit)
    return Function(
        name=tool.name,
        views=[source.name for source in used.reads.values() if isinstance(source, View)],
        outputs=[source.name for source in used.reads.values() if not isinstance(source, View)],
        calls=used.calls,
        observes=used.observes,
        maintain=[action.name for action in tool.maintain],
        commit=[action.name for action in tool.commit],
    )


def explain(exc: ValueError) -> str:
    if not isinstance(exc, ValidationError):
        return str(exc)
    return "; ".join(f"{'.'.join(map(str, e['loc'])) or 'value'}: {e['msg']}" for e in exc.errors())


def failure(tool: Tool, exc: Exception) -> str:
    """What the model hears about an exception that left a tool."""
    match exc:
        case ValidationError():
            return f"Invalid arguments. {explain(exc)}"
        case EffectUnknown():
            return f"{UNKNOWN} ({exc})"
        case ToolError() | Declined() | EffectFailed() | ObservationFailed():
            return str(exc) or type(exc).__name__
        case _:
            # The arguments come from the model, so a tool that chokes on them must not stop the other
            # workflows. Its message could hold anything, so only the log gets it.
            log.error("Tool %s failed", tool.name, exc_info=exc)
            return f"The tool failed with {type(exc).__name__}."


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
    found = ANY.dump_python(value, mode="json")
    # A value without a wire form fails this call, and not the whole run.
    dumps(found)
    return found
