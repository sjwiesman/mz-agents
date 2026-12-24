"""Bring JSON that Materialize wrote into the canonical text of a schema.

Materialize keeps the numbers of jsonb as decimals and writes 1.0 as 1. It also puts spaces between the
parts and keeps timestamps as somebody typed them. Workers write canonical text and need none of this.
"""

import json
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from mz_workflows_contracts import ContractError, encode
from mz_workflows_contracts.schema_pb2 import Schema, Type
from mz_workflows_contracts.values import definitions


def from_sql(schema: Schema, raw: str) -> str:
    """The canonical text of a jsonb value, or a ContractError if it does not fit the schema."""
    return encode(schema, _convert(schema.root, json.loads(raw, parse_float=Decimal), schema))


def _convert(of: Type, value: Any, schema: Schema) -> Any:
    """Respell a value for a type. Whatever does not fit stays as it is, and encode rejects it."""
    match of.WhichOneof("kind"), value:
        case "ref", _:
            return _convert(definitions(schema)[of.ref], value, schema)
        case "union", _:
            # A value that already fits an option keeps its spelling.
            found = [value, *(_convert(option, value, schema) for option in of.union.options)]
            return next((option for option in found if _fits(of, option, schema)), value)
        case "scalar", _:
            return _scalar(of, value)
        case "list", list():
            return [_convert(of.list.item, item, schema) for item in value]
        case "tuple", list() if len(value) == len(of.tuple.items):
            return [_convert(part, item, schema) for part, item in zip(of.tuple.items, value, strict=True)]
        case "map", dict():
            return {key: _convert(of.map.value, item, schema) for key, item in value.items()}
        case "record", dict():
            types = {field.name: field.type for field in of.record.fields}
            return {key: _convert(types[key], item, schema) if key in types else item for key, item in value.items()}
    return value


def _fits(of: Type, value: Any, schema: Schema) -> bool:
    try:
        encode(Schema(root=of, definitions=schema.definitions), value)
    except ContractError:
        return False
    return True


def _scalar(of: Type, value: Any) -> Any:
    number = isinstance(value, int | Decimal) and not isinstance(value, bool)
    if of.scalar == Type.JSON:
        return _plain(value)
    if of.scalar == Type.NUMBER and number:
        return float(value)
    if of.scalar == Type.DECIMAL and number:
        return format(value, "f") if isinstance(value, Decimal) else str(value)
    if of.scalar == Type.TIMESTAMP and isinstance(value, str):
        try:
            when = datetime.fromisoformat(value)
        except ValueError:
            return value
        # Without an offset nobody can tell which moment it is.
        return when.astimezone(UTC).isoformat().replace("+00:00", "Z") if when.tzinfo else value
    return value


def _plain(value: Any) -> Any:
    match value:
        case Decimal():
            return float(value)
        case list():
            return [_plain(item) for item in value]
        case dict():
            return {key: _plain(item) for key, item in value.items()}
    return value
