"""Declare an application, and build the artifact that the runtime and every worker read.

    RATES = View("app.rates", Rate, "zone")
    QUOTE = Compute("quote", Order, int, reads=(RATES,))
    SHIP = Workflow("ship", ORDERS, str, calls=(QUOTE,))

    artifact = build(Application("shipping-1", (SHIP,)))

A declaration is immutable and holds no code, so a build needs no service and no connection. Definitions
refer to each other as objects. Two objects with one name are different definitions, even if they are
otherwise the same.

This module says what the Python objects mean. The Rust core checks the application, sorts it and gives
it one encoding.
"""

import math
from collections.abc import Iterable
from dataclasses import KW_ONLY, dataclass
from datetime import timedelta
from types import GenericAlias
from typing import Any, Literal

from mz_workflows_host import host_pb2  # ty: ignore[import-not-found]
from pydantic import BaseModel, TypeAdapter
from pydantic.errors import PydanticUserError
from pydantic.json_schema import GenerateJsonSchema

from mz_workflows_contracts import ContractError, application_pb2 as pb, dumps, schema_pb2
from mz_workflows_contracts.application import VERSION

from . import _native


@dataclass(frozen=True, eq=False)
class View[R: BaseModel]:
    """A relation, as schema.relation, with the model of its rows and the column that identifies one."""

    name: str
    row: type[R]
    key: str


@dataclass(frozen=True, eq=False)
class Pool:
    """A fixed supply that the requests of an application share."""

    name: str
    limit: int

    def take(self, key: str, units: int) -> "Take":
        """A rule for a policy to return. The request waits until the units fit in the balance of the key."""
        return Take(self, key, units)


@dataclass(frozen=True)
class Take:
    """Units that a request takes from a pool."""

    pool: Pool
    key: str
    units: int


@dataclass(frozen=True, eq=False)
class Action[T, R]:
    """A change that a service makes, from a target to a receipt.

    The key is the field of the target that names what changes, or several fields. An empty tuple stands
    for a target that is itself the name.
    """

    name: str
    target: type[T]
    receipt: type[R]
    _: KW_ONLY
    key: str | tuple[str, ...]
    timeout: timedelta = timedelta(seconds=10)
    # The wait before each lookup of an unknown outcome. None if the service has no lookup.
    lookup_every: timedelta | None = None
    limited_by: tuple[Pool, ...] = ()


@dataclass(frozen=True, eq=False)
class Decision[I: BaseModel, O]:
    """A function that settles each row of a view once. Its result never changes.

    It reads views and other decisions, and can do nothing else. With limited_by, a worker binds rules
    that say what a row takes from the pools.
    """

    name: str
    over: View[I]
    output: type[O]
    _: KW_ONLY
    reads: "tuple[View[Any] | Decision[Any, Any], ...]" = ()
    limited_by: tuple[Pool, ...] = ()
    # Whether to wait for room in a pool. Otherwise a pool that is short refuses the proposal.
    wait: bool = False


@dataclass(frozen=True, eq=False)
class Compute[I, O]:
    """A function that others call. The grants list everything that it can use."""

    name: str
    input: type[I]
    output: type[O]
    _: KW_ONLY
    reads: tuple[View[Any] | Decision[Any, Any], ...] = ()
    calls: "tuple[Compute[Any, Any], ...]" = ()
    commits: tuple[Action[Any, Any], ...] = ()


@dataclass(frozen=True, eq=False)
class Workflow[I: BaseModel, O]:
    """A function that runs for each row of a view. The grants list everything else that it can use."""

    name: str
    over: View[I]
    output: type[O]
    _: KW_ONLY
    reads: tuple[View[Any] | Decision[Any, Any], ...] = ()
    calls: tuple[Compute[Any, Any], ...] = ()
    commits: tuple[Action[Any, Any], ...] = ()


type Function = Compute[Any, Any] | Workflow[Any, Any] | Decision[Any, Any]
type Definition = View[Any] | Pool | Action[Any, Any] | Function


@dataclass(frozen=True, eq=False)
class Application:
    """A build ID and the definitions of an application. Each brings in everything that it uses."""

    build_id: str
    parts: tuple[Definition, ...]


@dataclass(frozen=True)
class Artifact:
    """A canonical application, and the fingerprint that the runtime and its workers compare."""

    data: bytes
    fingerprint: str


def build(app: Application) -> Artifact:
    """Build the artifact. A declaration that breaks the contract raises ContractError."""
    declarations = _application(app).SerializeToString(deterministic=True)
    result = host_pb2.BuildResult.FromString(_native.build(declarations))
    if result.error:
        raise ContractError(result.error)
    return Artifact(result.artifact, result.fingerprint)


def _application(app: Application) -> pb.Application:
    """Describe every definition once, in no particular order."""
    found = pb.Application(version=VERSION, build=app.build_id)
    pending: list[Definition] = list(app.parts)
    seen: set[Definition] = set()
    while pending:
        part = pending.pop()
        if part in seen:
            continue
        seen.add(part)
        match part:
            case View():
                found.views.append(_view(part))
            case Pool():
                found.pools.append(pb.Pool(name=part.name, fixed=part.limit))
            case Action():
                found.actions.append(_action(part))
                pending += part.limited_by
            case Compute() | Workflow():
                found.functions.append(_function(part))
                pending += (*part.reads, *part.calls, *part.commits)
                if isinstance(part, Workflow):
                    pending.append(part.over)
            case Decision():
                found.functions.append(_decision(part))
                pending += (part.over, *part.reads, *part.limited_by)
            case _:
                raise TypeError(f"not a definition: {part!r}")
    return found


def _view(view: View[Any]) -> pb.View:
    # A worker only reads rows, so a computed field is not a column.
    row = _schema(f"view {view.name}: row", view.row, "validation")
    return pb.View(name=view.name, key_column=view.key, row=row)


def _function(fn: Compute[Any, Any] | Workflow[Any, Any]) -> pb.Function:
    compute = workflow = None
    if isinstance(fn, Workflow):
        where = f"workflow {fn.name}"
        workflow = pb.Workflow(over=fn.over.name)
    else:
        where = f"compute {fn.name}"
        # The arguments are a tuple, so one input is a tuple of one.
        compute = pb.Compute(args=_schema(f"{where}: input", GenericAlias(tuple, (fn.input,))))
    return pb.Function(
        name=fn.name,
        compute=compute,
        workflow=workflow,
        result=_schema(f"{where}: output", fn.output),
        views=_names(part for part in fn.reads if isinstance(part, View)),
        outputs=_names(part for part in fn.reads if isinstance(part, Decision)),
        calls=_names(fn.calls),
        commit=_names(fn.commits),
    )


def _decision(decision: Decision[Any, Any]) -> pb.Function:
    where = f"decision {decision.name}"
    if decision.wait and not decision.limited_by:
        raise ContractError(f"{where}: wait needs limited_by")
    rules = pb.RuleSettings(wait=decision.wait, reserve_after_ms=0) if decision.limited_by else None
    return pb.Function(
        name=decision.name,
        decision=pb.Decision(over=decision.over.name, rules=rules),
        result=_schema(f"{where}: output", decision.output),
        views=_names(part for part in decision.reads if isinstance(part, View)),
        outputs=_names(part for part in decision.reads if isinstance(part, Decision)),
    )


def _action(action: Action[Any, Any]) -> pb.Action:
    where = f"action {action.name}"
    every = action.lookup_every
    return pb.Action(
        name=action.name,
        target=_schema(f"{where}: target", action.target),
        identity=schema_pb2.Identity(fields=[action.key] if isinstance(action.key, str) else action.key),
        provider=pb.Provider(
            receipt=_schema(f"{where}: receipt", action.receipt),
            timeout_ms=milliseconds(f"{where}: timeout", action.timeout),
            lookup_ms=None if every is None else milliseconds(f"{where}: lookup_every", every),
            # Zero keeps room for a waiting request at once. An absent field would never keep it.
            rules=pb.RuleSettings(reserve_after_ms=0) if action.limited_by else None,
        ),
    )


def _names(used: Iterable[Definition]) -> list[str]:
    return [part.name for part in dict.fromkeys(used)]


def milliseconds(where: str, duration: timedelta) -> int:
    """The contract cannot say a fraction, and its zero means that there is no duration."""
    whole, rest = divmod(duration, timedelta(milliseconds=1))
    if rest or whole < 1:
        raise ContractError(f"{where}: expected whole milliseconds, at least one")
    return whole


# Pydantic knows how each type is written as JSON, so the rest translates the JSON schema that it makes.

REF = "#/$defs/"
ANNOTATIONS = {"title", "description", "default", "examples", "deprecated", "readOnly", "writeOnly", "discriminator"}
# The contract cannot say these. They narrow a value without changing its kind, and Pydantic checks them.
NARROWER = {
    "string": {"pattern", "contentMediaType", "contentSchema", "contentEncoding"},
    "integer": {"multipleOf"},
    "number": {"multipleOf", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"},
}
SCALARS = {"null": schema_pb2.Type.NULL, "boolean": schema_pb2.Type.BOOLEAN, "number": schema_pb2.Type.NUMBER}
FORMATS = {"date-time": schema_pb2.Type.TIMESTAMP, "decimal": schema_pb2.Type.DECIMAL}


class _Wire(GenerateJsonSchema):
    """Pydantic's JSON schema, adjusted to the values that a worker exchanges."""

    def model_schema(self, schema):
        # Values are written under their field names unless the model says otherwise.
        outer, self.by_alias = self.by_alias, bool(schema["cls"].model_config.get("serialize_by_alias"))
        try:
            return super().model_schema(schema)
        finally:
            self.by_alias = outer

    def field_is_required(self, field, total):
        # A default is written like any other value.
        optional = field["type"] == "typed-dict-field" and not field.get("required", total)
        return not optional and field.get("serialization_exclude_if") is None

    def decimal_schema(self, schema):
        return {"type": "string", "format": "decimal"}

    def bytes_schema(self, schema):
        # Its limits count bytes, and those of text count characters.
        return {"type": "string"}

    def emit_warning(self, kind, detail):
        if kind == "skipped-choice":
            raise ContractError(detail)


def _schema(where: str, of: Any, mode: Literal["serialization", "validation"] = "serialization") -> schema_pb2.Schema:
    try:
        root = TypeAdapter(of).json_schema(by_alias=False, mode=mode, schema_generator=_Wire)
        known = root.pop("$defs", {})
        return schema_pb2.Schema(
            root=_type(root),
            definitions=[schema_pb2.Definition(name=name, type=_type(part)) for name, part in known.items()],
        )
    except (ContractError, PydanticUserError) as exc:
        raise ContractError(f"{where}: {exc}") from exc


def _type(of: dict[str, Any] | bool) -> schema_pb2.Type:
    if of is False:
        raise ContractError("no value fits the type")
    rest = {} if of is True else {key: value for key, value in of.items() if key not in ANNOTATIONS}
    found = _convert(rest)
    if rest:
        raise ContractError(f"the wire format cannot express {', '.join(sorted(rest))}")
    return found


def _convert(rest: dict[str, Any]) -> schema_pb2.Type:
    """Take out of a JSON schema what the returned type says."""
    if not rest:
        return schema_pb2.Type(scalar=schema_pb2.Type.JSON)
    if ref := rest.pop("$ref", None):
        return schema_pb2.Type(ref=ref.removeprefix(REF))
    if options := rest.pop("anyOf", None) or rest.pop("oneOf", None):
        types = [_type(option) for option in options]
        return types[0] if len(types) == 1 else schema_pb2.Type(union=schema_pb2.Union(options=types))
    kind = rest.pop("type", None)
    if "enum" in rest or "const" in rest:
        values = rest.pop("enum") if "enum" in rest else [rest.pop("const")]
        return schema_pb2.Type(literal=schema_pb2.Literal(values=[dumps(value) for value in values]))
    for name in NARROWER.get(kind, ()):
        rest.pop(name, None)
    match kind:
        case "null" | "boolean" | "number":
            return schema_pb2.Type(scalar=SCALARS[kind])
        case "integer":
            return schema_pb2.Type(integer=_integer(rest))
        case "string":
            if scalar := FORMATS.get(rest.pop("format", "")):
                return schema_pb2.Type(scalar=scalar)
            low, high = rest.pop("minLength", None), rest.pop("maxLength", None)
            return schema_pb2.Type(text=schema_pb2.Text(min_length=low, max_length=high))
        case "array":
            low, high = rest.pop("minItems", None), rest.pop("maxItems", None)
            if "items" in rest:
                item = _type(rest.pop("items"))
                return schema_pb2.Type(list=schema_pb2.List(item=item, min_length=low, max_length=high))
            items = [_type(item) for item in rest.pop("prefixItems", [])]
            if high != len(items):
                raise ContractError("a tuple has a fixed length")
            return schema_pb2.Type(tuple=schema_pb2.Tuple(items=items))
        case "object" if "properties" in rest:
            return schema_pb2.Type(record=_record(rest))
        case "object":
            return schema_pb2.Type(map=_map(rest))
    raise ContractError(f"the wire format has no type {kind}")


def _integer(rest: dict[str, Any]) -> schema_pb2.Integer:
    low = [math.ceil(rest.pop("minimum"))] if "minimum" in rest else []
    high = [math.floor(rest.pop("maximum"))] if "maximum" in rest else []
    if "exclusiveMinimum" in rest:
        low.append(math.floor(rest.pop("exclusiveMinimum")) + 1)
    if "exclusiveMaximum" in rest:
        high.append(math.ceil(rest.pop("exclusiveMaximum")) - 1)
    return schema_pb2.Integer(minimum=max(low, default=None), maximum=min(high, default=None))


def _record(rest: dict[str, Any]) -> schema_pb2.Record:
    fields = rest.pop("properties")
    if optional := fields.keys() - set(rest.pop("required", [])):
        raise ContractError(f"a field is always present: {min(optional)}")
    if rest.get("additionalProperties") is False:
        del rest["additionalProperties"]
    return schema_pb2.Record(fields=[schema_pb2.Field(name=name, type=_type(part)) for name, part in fields.items()])


def _map(rest: dict[str, Any]) -> schema_pb2.Map:
    keys = rest.pop("propertyNames", {})
    if patterns := rest.pop("patternProperties", None):
        (values,) = patterns.values()
    else:
        values = rest.pop("additionalProperties", True)
    return schema_pb2.Map(
        key=_type(keys if "$ref" in keys else {"type": "string", **keys}),
        value=_type(values),
        min_length=rest.pop("minProperties", None),
        max_length=rest.pop("maxProperties", None),
    )
