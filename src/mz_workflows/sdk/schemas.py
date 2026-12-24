"""Describe the JSON of a Python type with a structural schema of the contracts.

Pydantic knows how each type is written as JSON, so this translates the JSON schema that it generates.
A keyword without a counterpart is an error. The SDK alone enforces a pattern, a multiple, and the
bounds of a number or decimal, because the structural schema cannot say them.
"""

import math
from functools import lru_cache
from typing import Any, Literal

from pydantic import TypeAdapter
from pydantic.errors import PydanticInvalidForJsonSchema
from pydantic.json_schema import GenerateJsonSchema

from mz_workflows_contracts import ContractError, check_identity, check_schema, dumps, schema_pb2 as pb
from mz_workflows_contracts.values import alternatives, definitions

REF = "#/$defs/"
ANNOTATIONS = {"title", "description", "default", "examples", "deprecated", "readOnly", "writeOnly", "discriminator"}
# These narrow a value without changing its kind.
NARROWER = {
    "string": {"pattern", "contentMediaType", "contentSchema", "contentEncoding"},
    "integer": {"multipleOf"},
    "number": {"multipleOf", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"},
}
SCALARS = {"null": pb.Type.NULL, "boolean": pb.Type.BOOLEAN, "number": pb.Type.NUMBER}
FORMATS = {"date-time": pb.Type.TIMESTAMP, "decimal": pb.Type.DECIMAL}
# The whole core schema of an int, bool or str that nothing customizes.
PLAIN = ({"type": "int"}, {"type": "bool"}, {"type": "str"})


class _Wire(GenerateJsonSchema):
    """Pydantic's JSON schema, adjusted to what the SDK writes."""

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


@lru_cache(maxsize=1024)
def wire(of: TypeAdapter[Any], mode: Literal["serialization", "validation"] = "serialization") -> pb.Schema:
    """The schema of what the SDK writes for a type. With validation it is what the SDK reads.

    Every value is checked against it, so it is kept for the adapters in recent use. Do not change it, and
    do not make adapters while serving. The limit lets go of adapters that a build made for itself.
    """
    try:
        found = of.json_schema(by_alias=False, mode=mode, schema_generator=_Wire)
    except PydanticInvalidForJsonSchema as exc:
        raise ContractError(exc.message) from exc
    known = found.pop("$defs", {})
    schema = pb.Schema(
        root=_type(found),
        definitions=[pb.Definition(name=name, type=_type(part)) for name, part in sorted(known.items())],
    )
    check_schema(schema)
    return schema


@lru_cache(maxsize=1024)
def plain(of: TypeAdapter[Any]) -> bool:
    """Whether a type is an int, bool or str, or a fixed tuple of these, with nothing added to it.

    Dumping a validated value of such a type changes nothing, except that JSON writes a tuple as a list.
    A constraint, a serializer or a JSON schema of its own adds a key to the core schema, so only an exact
    match counts. The config of an adapter is not in the core schema, so a caller still has to validate.
    """
    if type(of) is not TypeAdapter:
        return False
    core = of.core_schema
    if core in PLAIN:
        return True
    items = core.get("items_schema", [])
    return core == {"type": "tuple", "items_schema": items} and all(item in PLAIN for item in items)


def identity(key: str | tuple[str, ...], target: pb.Schema) -> pb.Identity:
    """A key is a field, several fields, or "self" for a target without fields."""
    fields = key if isinstance(key, tuple) else (key,)
    if not fields or not all(isinstance(name, str) for name in fields):
        raise ContractError('a key is a field of the target, a tuple of fields or "self"')
    kinds = {of.WhichOneof("kind") for of in alternatives(target.root, definitions(target))}
    found = pb.Identity(fields=[] if key == "self" and "record" not in kinds else fields)
    check_identity(found, target)
    return found


def _type(of: dict[str, Any] | bool) -> pb.Type:
    if of is True:
        return pb.Type(scalar=pb.Type.JSON)
    if of is False:
        raise ContractError("no value fits the type")
    rest = {key: value for key, value in of.items() if key not in ANNOTATIONS}
    found = _convert(rest)
    if rest:
        raise ContractError(f"the wire format cannot express {', '.join(sorted(rest))}")
    return found


def _convert(rest: dict[str, Any]) -> pb.Type:
    """Take out of a JSON schema what the returned type says."""
    if not rest:
        return pb.Type(scalar=pb.Type.JSON)
    if ref := rest.pop("$ref", None):
        return pb.Type(ref=ref.removeprefix(REF))
    if options := rest.pop("anyOf", None) or rest.pop("oneOf", None):
        types = [_type(option) for option in options]
        return types[0] if len(types) == 1 else pb.Type(union=pb.Union(options=types))
    kind = rest.pop("type", None)
    if "enum" in rest or "const" in rest:
        values = rest.pop("enum") if "enum" in rest else [rest.pop("const")]
        return pb.Type(literal=pb.Literal(values=sorted({dumps(value) for value in values})))
    for name in NARROWER.get(kind, ()):
        rest.pop(name, None)
    match kind:
        case "null" | "boolean" | "number":
            return pb.Type(scalar=SCALARS[kind])
        case "integer":
            return pb.Type(integer=_integer(rest))
        case "string":
            if scalar := FORMATS.get(rest.pop("format", "")):
                return pb.Type(scalar=scalar)
            return pb.Type(text=pb.Text(min_length=rest.pop("minLength", None), max_length=rest.pop("maxLength", None)))
        case "array":
            low, high = rest.pop("minItems", None), rest.pop("maxItems", None)
            if "items" in rest:
                return pb.Type(list=pb.List(item=_type(rest.pop("items")), min_length=low, max_length=high))
            items = [_type(item) for item in rest.pop("prefixItems", [])]
            if high != len(items):
                raise ContractError("a tuple has a fixed length")
            return pb.Type(tuple=pb.Tuple(items=items))
        case "object" if "properties" in rest:
            return pb.Type(record=_record(rest))
        case "object":
            return pb.Type(map=_map(rest))
    raise ContractError(f"the wire format has no type {kind}")


def _integer(rest: dict[str, Any]) -> pb.Integer:
    low = [math.ceil(rest.pop("minimum"))] if "minimum" in rest else []
    high = [math.floor(rest.pop("maximum"))] if "maximum" in rest else []
    if "exclusiveMinimum" in rest:
        low.append(math.floor(rest.pop("exclusiveMinimum")) + 1)
    if "exclusiveMaximum" in rest:
        high.append(math.ceil(rest.pop("exclusiveMaximum")) - 1)
    return pb.Integer(minimum=max(low, default=None), maximum=min(high, default=None))


def _record(rest: dict[str, Any]) -> pb.Record:
    fields = rest.pop("properties")
    if optional := fields.keys() - set(rest.pop("required", [])):
        raise ContractError(f"a field is always present: {min(optional)}")
    if rest.get("additionalProperties") is False:
        del rest["additionalProperties"]
    return pb.Record(fields=[pb.Field(name=name, type=_type(part)) for name, part in sorted(fields.items())])


def _map(rest: dict[str, Any]) -> pb.Map:
    keys = rest.pop("propertyNames", {})
    if patterns := rest.pop("patternProperties", None):
        (values,) = patterns.values()
    else:
        values = rest.pop("additionalProperties", True)
    return pb.Map(
        key=_type(keys if "$ref" in keys else {"type": "string", **keys}),
        value=_type(values),
        min_length=rest.pop("minProperties", None),
        max_length=rest.pop("maxProperties", None),
    )
