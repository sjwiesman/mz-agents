"""What an agent's configuration is, as JSON: the part of a `ctx.fold` seed that names its entries."""

from __future__ import annotations

import dataclasses
import enum
import hashlib
import inspect
import types
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Any

from pydantic import BaseModel

from mz_workflows.sdk.declarations import Action, Observable, View


class Opaque(Exception):
    """A value `describe` cannot say anything about: a transition that depends on it is never reused."""


def describe(value: Any, _depth: int = 0) -> Any:
    """`value` as JSON that changes whenever what it does may change, for code of one version: data as
    itself, a declaration as its name, and a function as its code's identity with every value it
    captures or defaults to. Raises Opaque for anything else, such as an open client or a mutable object
    a function closes over by reference."""
    if _depth > 32:
        raise Opaque("nested too deeply")
    d = _depth + 1
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, Decimal):
        return {"decimal": str(value)}
    if isinstance(value, (datetime, date, time, timedelta)):
        return {type(value).__name__: str(value)}
    if isinstance(value, enum.Enum):
        return {"enum": _name(type(value)), "value": describe(value.value, d)}
    if isinstance(value, (list, tuple)):
        return [describe(v, d) for v in value]
    if isinstance(value, (set, frozenset)):
        return {"set": sorted((describe(v, d) for v in value), key=repr)}
    if isinstance(value, dict):
        return {"map": sorted(([describe(k, d), describe(v, d)] for k, v in value.items()), key=repr)}
    if isinstance(value, View):
        return {"view": value.relation}
    if isinstance(value, (Action, Observable)):
        return {"declared": value.name, "version": getattr(value, "version", None)}
    if isinstance(value, BaseModel):
        return {"model": _name(type(value)), "fields": describe(dict(value), d)}
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {
            "data": _name(type(value)),
            "fields": describe({f.name: getattr(value, f.name) for f in dataclasses.fields(value)}, d),
        }
    if isinstance(value, type):
        return {"type": _name(value)}
    if inspect.ismethod(value):
        return {"method": describe(value.__func__, d), "self": describe(value.__self__, d)}
    if inspect.isfunction(value):
        code = value.__code__
        cells = [describe(c.cell_contents, d) for c in value.__closure__ or ()]
        return {
            "function": _name(value),
            "code": _code_digest(code),
            "line": code.co_firstlineno,
            "closure": cells,
            "defaults": describe(value.__defaults__ or (), d),
            "kwdefaults": describe(value.__kwdefaults__ or {}, d),
        }
    if (own := getattr(value, "__describe__", None)) is not None:
        return {"object": _name(type(value)), "described": describe(own(), d)}
    raise Opaque(f"{type(value).__qualname__} is not data, a declaration or a function")


def _code_digest(code: types.CodeType) -> str:
    """A digest of what a code object does: its bytecode, names and constants, nested code included."""
    h = hashlib.sha256(code.co_code)
    h.update(repr(code.co_names).encode())
    for c in code.co_consts:
        h.update(_code_digest(c).encode() if isinstance(c, types.CodeType) else repr(c).encode())
    return h.hexdigest()[:16]


def _name(obj: Any) -> str:
    return f"{getattr(obj, '__module__', '?')}:{getattr(obj, '__qualname__', repr(obj))}"
