"""Canonical JSON, structural schemas and identity.

A value has one text. Equal text means equal values, so processes in different languages can compare
and hash it. A binding converts its own types to these plain values first.
"""

import hashlib
import json
import math
import re
from collections.abc import Iterable, Iterator
from datetime import datetime
from typing import Any

from mz_workflows_contracts import schema_pb2 as pb

FORMAT = "mz-workflows-1"
MAX_DEPTH = 100
# Zero has no sign.
DECIMAL = re.compile(r"(?!-0(\.0+)?$)-?(0|[1-9][0-9]*)(\.[0-9]+)?")

type Types = dict[str, pb.Type]


class ContractError(ValueError):
    """A message or value breaks the contract."""


def _plain(value: Any, depth: int = 0):
    if isinstance(value, list | dict) and depth == MAX_DEPTH:
        raise ContractError(f"a value has at most {MAX_DEPTH} levels")
    match value:
        case None | bool():
            pass
        case int():
            if not -(2**63) <= value < 2**63:
                raise ContractError("an integer has at most 64 bits")
        case float():
            if not math.isfinite(value):
                raise ContractError("a number is finite")
        case str():
            try:
                value.encode()
            except UnicodeEncodeError as exc:
                raise ContractError("text is valid Unicode") from exc
        case list():
            for item in value:
                _plain(item, depth + 1)
        case dict():
            for key, item in value.items():
                if not isinstance(key, str):
                    raise ContractError("object keys are text")
                _plain(key, depth + 1)
                _plain(item, depth + 1)
        case _:
            raise ContractError(f"not a JSON value: {type(value).__name__}")


def dumps(value: Any) -> str:
    """The canonical text of a plain value."""
    _plain(value)
    return json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":"))


def loads(text: str) -> Any:
    """Read canonical text. Any other spelling of the value is an error."""
    try:
        value = json.loads(text)
    except (ValueError, RecursionError) as exc:
        raise ContractError("invalid JSON") from exc
    # This also catches duplicate keys, because the parser keeps one of them.
    if dumps(value) != text:
        raise ContractError("expected canonical JSON")
    return value


def digest(namespace: str, value: Any) -> str:
    """The ID of a value. Namespaces keep the IDs of different things apart."""
    return hashlib.sha256(dumps([FORMAT, namespace, value]).encode()).hexdigest()


def encode(schema: pb.Schema, value: Any) -> str:
    """Check a plain value against a checked schema and return its canonical text."""
    text = dumps(value)
    _match(schema.root, value, definitions(schema), "value")
    return text


def decode(schema: pb.Schema, text: str) -> Any:
    """Read canonical text and check it against a checked schema."""
    value = loads(text)
    _match(schema.root, value, definitions(schema), "value")
    return value


def _timestamp(value: Any) -> bool:
    if type(value) is not str or not value.endswith("Z"):
        return False
    try:
        return datetime.fromisoformat(value).isoformat() == value[:-1] + "+00:00"
    except ValueError:
        return False


SCALARS = {
    pb.Type.JSON: lambda value: True,
    pb.Type.NULL: lambda value: value is None,
    pb.Type.BOOLEAN: lambda value: type(value) is bool,
    pb.Type.NUMBER: lambda value: type(value) is float,
    pb.Type.DECIMAL: lambda value: type(value) is str and DECIMAL.fullmatch(value) is not None,
    pb.Type.TIMESTAMP: _timestamp,
}


def _sized(of: pb.Text | pb.List | pb.Map, value: Any) -> bool:
    return of.min_length <= len(value) and (not of.HasField("max_length") or len(value) <= of.max_length)


def _match(of: pb.Type, value: Any, known: Types, path: str):
    kind = of.WhichOneof("kind")
    parts: list[tuple[pb.Type, Any, str]] = []
    match kind:
        case "ref":
            return _match(known[of.ref], value, known, path)
        case "scalar":
            ok = SCALARS[of.scalar](value)
        case "integer":
            low, high = of.integer.HasField("minimum"), of.integer.HasField("maximum")
            ok = (
                type(value) is int
                and (not low or of.integer.minimum <= value)
                and (not high or value <= of.integer.maximum)
            )
        case "text":
            ok = type(value) is str and _sized(of.text, value)
        case "literal":
            ok = not isinstance(value, list | dict) and dumps(value) in of.literal.values
        case "list":
            ok = type(value) is list and _sized(of.list, value)
            if ok:
                parts = [(of.list.item, item, f"{path}[{i}]") for i, item in enumerate(value)]
        case "tuple":
            ok = type(value) is list and len(value) == len(of.tuple.items)
            if ok:
                pairs = zip(of.tuple.items, value, strict=True)
                parts = [(part, item, f"{path}[{i}]") for i, (part, item) in enumerate(pairs)]
        case "map":
            ok = type(value) is dict and _sized(of.map, value)
            if ok:
                parts = [(of.map.key, key, f"{path} key") for key in value]
                parts += [(of.map.value, item, f"{path}.{key}") for key, item in value.items()]
        case "record":
            ok = type(value) is dict and value.keys() == {field.name for field in of.record.fields}
            if ok:
                parts = [(field.type, value[field.name], f"{path}.{field.name}") for field in of.record.fields]
        case "union":
            ok = any(_matches(option, value, known) for option in of.union.options)
        case _:
            ok = False
    if not ok:
        raise ContractError(f"{path}: not a valid {kind}")
    for part in parts:
        _match(part[0], part[1], known, part[2])


def _matches(of: pb.Type, value: Any, known: Types) -> bool:
    try:
        _match(of, value, known, "")
    except ContractError:
        return False
    return True


def definitions(schema: pb.Schema) -> Types:
    return {definition.name: definition.type for definition in schema.definitions}


def ordered(what: str, names: Iterable[str]):
    """Sorting by code point gives a set of names one spelling."""
    names = list(names)
    if "" in names or names != sorted(set(names)):
        raise ContractError(f"{what} must be nonempty, unique and sorted")


def alternatives(of: pb.Type, known: Types, seen: tuple[str, ...] = ()) -> Iterator[pb.Type]:
    """The types a value can have, behind references and unions."""
    match of.WhichOneof("kind"):
        case "ref":
            if of.ref not in known:
                raise ContractError(f"unknown definition: {of.ref}")
            if of.ref in seen:
                raise ContractError(f"{of.ref} refers to itself without a value in between")
            yield from alternatives(known[of.ref], known, (*seen, of.ref))
        case "union":
            for option in of.union.options:
                yield from alternatives(option, known, seen)
        case _:
            yield of


def only(of: pb.Type, known: Types, kind: str) -> Any:
    """The one type behind references, which must have this kind."""
    found = list(alternatives(of, known))
    if len(found) != 1 or found[0].WhichOneof("kind") != kind:
        raise ContractError(f"expected type {kind}")
    return getattr(found[0], kind)


def check_schema(schema: pb.Schema):
    ordered("definitions", (definition.name for definition in schema.definitions))
    known = definitions(schema)
    for of in (schema.root, *known.values()):
        _check_type(of, known)


def _check_type(of: pb.Type, known: Types):
    # Reaching every alternative finds unknown references and endless ones.
    for _ in alternatives(of, known):
        pass
    kind = of.WhichOneof("kind")
    parts: list[pb.Type] = []
    match kind:
        case None:
            raise ContractError("a type needs a kind")
        case "scalar":
            if of.scalar not in SCALARS:
                raise ContractError("unknown scalar")
        case "integer":
            bounds = of.integer
            if bounds.HasField("minimum") and bounds.HasField("maximum") and bounds.minimum > bounds.maximum:
                raise ContractError("no integer fits the bounds")
        case "literal":
            ordered("literal values", of.literal.values)
            if not of.literal.values or any(isinstance(loads(value), list | dict) for value in of.literal.values):
                raise ContractError("a literal needs scalar values")
        case "list":
            parts = [of.list.item]
        case "tuple":
            parts = list(of.tuple.items)
        case "map":
            if {_primitive(key) for key in alternatives(of.map.key, known)} != {"text"}:
                raise ContractError("map keys are text")
            parts = [of.map.key, of.map.value]
        case "record":
            ordered("fields", (field.name for field in of.record.fields))
            parts = [field.type for field in of.record.fields]
        case "union":
            if len(of.union.options) < 2:
                raise ContractError("a union needs two options")
            parts = list(of.union.options)
    if kind in ("text", "list", "map"):
        sizes = getattr(of, kind)
        if sizes.HasField("max_length") and sizes.min_length > sizes.max_length:
            raise ContractError("no length fits the bounds")
    for part in parts:
        _check_type(part, known)


def _primitive(of: pb.Type) -> str | None:
    """The kind of a value. A literal counts as text or integer if all its values are."""
    kind = of.WhichOneof("kind")
    if kind != "literal":
        return kind
    types = {type(loads(value)) for value in of.literal.values}
    return "text" if types == {str} else "integer" if types == {int} else None


def check_identity(identity: pb.Identity, target: pb.Schema):
    """Every part is always text or always an integer, so different values never share a key."""
    known = definitions(target)
    targets = list(alternatives(target.root, known))
    if len(set(identity.fields)) != len(identity.fields):
        raise ContractError("an identity names a field once")
    for name in identity.fields or [None]:
        found = targets
        if name is not None:
            found = [field.type for part in targets for field in part.record.fields if field.name == name]
        kinds = {_primitive(part) for of in found for part in alternatives(of, known)}
        if len(found) != len(targets) or kinds not in ({"text"}, {"integer"}):
            raise ContractError(f"an identity needs text or an integer: {name or 'target'}")


def identify(identity: pb.Identity, target: Any) -> str:
    """The key of a target that matches the schema of a checked identity."""
    parts = [str(target[name]) for name in identity.fields] or [str(target)]
    if not all(parts):
        raise ContractError("a key cannot be empty")
    if any("\0" in part for part in parts):
        raise ContractError("a key cannot contain NUL")
    if len(parts) == 1:
        return parts[0]
    # The escapes of JSON Pointer keep a/b and c apart from a and b/c.
    return "/".join(part.replace("~", "~0").replace("/", "~1") for part in parts)
