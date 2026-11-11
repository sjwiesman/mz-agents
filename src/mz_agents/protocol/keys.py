"""The key grammar: building, escaping and parsing the keys a body can read.

A key is `prefix:` followed by `/`-separated, escaped components. docs/keys.abnf is the normative grammar.
Components are never empty, and the `result:` and `outcome:` components are 32 lowercase hex digits.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

# Single-row views (key=None) use this row ID.
SINGLE_ROW_ID = "_"

# Ordered so that the longer `result:case:` prefix is tried before `result:`.
PREFIXES = (
    "result:case:",
    "row:",
    "input:",
    "result:",
    "after:",
    "race:",
    "outcome:",
    "events:",
    "version:",
    "undoable:",
    "sealed:",
)

# The number of components each prefix takes.
_ARITY = {
    "result:case:": 2,
    "row:": 3,
    "input:": 2,
    "result:": 1,
    "after:": 3,
    "race:": 3,
    "outcome:": 1,
    "events:": 3,
    "version:": 2,
    "undoable:": 2,
    "sealed:": 3,
}

# Keys whose reads carry `fire_at`. `race:` reads also carry `ref`.
TIMED_PREFIXES = ("after:", "race:")


class InvalidKey(ValueError):
    """A string is not a valid key."""


def escape(component: str) -> str:
    """Percent-encodes exactly `%`, `/` and `|`, and nothing else.

    The SQL that builds keys must apply the same rule:
    `replace(replace(replace(x, '%', '%25'), '/', '%2F'), '|', '%7C')`."""
    return component.replace("%", "%25").replace("/", "%2F").replace("|", "%7C")


def unescape(component: str) -> str:
    """Inverse of escape for a component that matches the grammar."""
    return component.replace("%2F", "/").replace("%7C", "|").replace("%25", "%")


# From docs/keys.abnf: an escaped component is one or more safe characters or escapes,
# and a fingerprint is 32 lowercase hex digits.
_COMPONENT = re.compile(r"(?:[^%/|]|%25|%2F|%7C)+", re.DOTALL)
_FINGERPRINT = re.compile(r"[0-9a-f]{32}")
_FINGERPRINT_PREFIXES = ("result:", "outcome:")


def row_id_text(value: Any) -> str:
    """A key column's value as SQL's `::text` renders it: the row ID of a row key."""
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _build(prefix: str, *components: str) -> str:
    """Escapes and joins raw components. Raises InvalidKey for an empty component or a bad fingerprint."""
    parts = [str(c) for c in components]
    if any(p == "" for p in parts):
        raise InvalidKey(f"{prefix} key components must be non-empty: {parts!r}")
    if prefix in _FINGERPRINT_PREFIXES and _FINGERPRINT.fullmatch(parts[0]) is None:
        raise InvalidKey(f"{prefix} takes a fingerprint (32 lowercase hex digits), not {parts[0]!r}")
    return prefix + "/".join(escape(p) for p in parts)


def row_key(relation: str, row_id: str | None, field: str) -> str:
    return _build("row:", relation, SINGLE_ROW_ID if row_id is None else row_id, field)


def input_key(workflow: str, case_id: str) -> str:
    return _build("input:", workflow, case_id)


def result_key(fingerprint: str) -> str:
    return _build("result:", fingerprint)


def child_result_key(workflow: str, case_id: str) -> str:
    return _build("result:case:", workflow, case_id)


def after_key(workflow: str, case_id: str, name: str) -> str:
    return _build("after:", workflow, case_id, name)


def race_key(workflow: str, case_id: str, name: str) -> str:
    return _build("race:", workflow, case_id, name)


def confirm_race_name(effect_id: str) -> str:
    """The race name `await ctx.act(..., timeout=)` uses for its `race:` key."""
    return f"confirm:{effect_id}"


def child_race_name(workflow: str, case_id: str) -> str:
    """The race name `await ctx.child(..., timeout=)` uses for its `race:` key."""
    return f"child:{escape(workflow)}/{escape(case_id)}"


def outcome_key(effect_id: str) -> str:
    return _build("outcome:", effect_id)


def events_key(workflow: str, case_id: str, name: str) -> str:
    return _build("events:", workflow, case_id, name)


def version_key(workflow: str, case_id: str) -> str:
    return _build("version:", workflow, case_id)


def undoable_key(workflow: str, case_id: str) -> str:
    """The key `ctx.undo()` reads: the case's confirmed effects that declare an undo."""
    return _build("undoable:", workflow, case_id)


def sealed_key(workflow: str, case_id: str, scope: str) -> str:
    """The key of a step or iteration's seal: its output and input once its scope is sealed."""
    return _build("sealed:", workflow, case_id, scope)


@dataclass(frozen=True)
class ParsedKey:
    prefix: str
    components: tuple[str, ...]


def parse_key(key: str) -> ParsedKey:
    """Splits a key into its prefix and unescaped components.

    Accepts exactly the keys docs/keys.abnf accepts and raises InvalidKey for anything else."""
    for prefix in PREFIXES:
        if key.startswith(prefix):
            parts = key[len(prefix):].split("/")
            if len(parts) != _ARITY[prefix]:
                raise InvalidKey(f"{key!r}: {prefix} takes {_ARITY[prefix]} components")
            for p in parts:
                if _COMPONENT.fullmatch(p) is None:
                    raise InvalidKey(f"{key!r}: component {p!r} is empty, or has a raw '|' or a bad escape")
            if prefix in _FINGERPRINT_PREFIXES and _FINGERPRINT.fullmatch(parts[0]) is None:
                raise InvalidKey(f"{key!r}: {prefix} takes a fingerprint (32 lowercase hex digits)")
            return ParsedKey(prefix, tuple(unescape(p) for p in parts))
    raise InvalidKey(f"{key!r} has no known prefix")


def is_timed(key: str) -> bool:
    return key.startswith(TIMED_PREFIXES)
