"""The key grammar: building, escaping and parsing the keys a body can read.

A key is `prefix:` followed by `/`-separated, escaped components. docs/keys.abnf is the normative grammar.
Components are never empty, and the `result:`, `outcome:`, `decision:`, `released:` and `obligation:` components
are 32 lowercase hex digits.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

# Ordered so that the longer `result:case:` prefix is tried before `result:`.
PREFIXES = (
    "result:case:",
    "row:",
    "input:",
    "result:",
    "after:",
    "race:",
    "outcome:",
    "decision:",
    "released:",
    "obligation:",
    "event_count:",
    "event_page:",
    "version:",
    "undoable:",
    "standing:",
    "sealed:",
    "checkpoint:",
    "object:",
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
    "decision:": 1,
    "released:": 1,
    "obligation:": 1,
    "event_count:": 3,
    "event_page:": 4,
    "version:": 2,
    "undoable:": 2,
    "standing:": 2,
    "sealed:": 3,
    "checkpoint:": 3,
    "object:": 1,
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
_FINGERPRINT_PREFIXES = ("result:", "outcome:", "decision:", "released:")
_FINGERPRINT_PREFIXES = ("result:", "outcome:", "decision:", "obligation:")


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


def row_key(relation: str, row_id: str, field: str) -> str:
    return _build("row:", relation, row_id, field)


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
    """The race name awaiting an effect declared with `timeout=` uses for its `race:` key."""
    return f"confirm:{effect_id}"


def child_race_name(workflow: str, case_id: str) -> str:
    """The race name `await ctx.child(..., timeout=)` uses for its `race:` key."""
    return f"child:{escape(workflow)}/{escape(case_id)}"


def outcome_key(effect_id: str) -> str:
    return _build("outcome:", effect_id)


def decision_key(effect_id: str) -> str:
    """An operator's decision on an `unknown` effect: `{"choice", "result", "decided_by", "note"}`."""
    return _build("decision:", effect_id)


def released_key(effect_id: str) -> str:
    """Present, as `{"by": "undo" | "update" | "decision"}`, exactly when the effect is `compensated` by the
    engine (an undo case or an update) or is `unknown` with an operator's decision `reissue`: a declaration
    of it then names its next issue. Absent otherwise."""
    return _build("released:", effect_id)


def obligation_key(obligation: str) -> str:
    """The effects `commitments` records for a commit obligation: a list of `{"issue", "effect_id",
    "args"}`, oldest issue first, `args` being what each was sent with. Absent while none is recorded."""
    return _build("obligation:", obligation)


# The number of events one `event_page:` key holds. The engine SQL pages with the same number.
EVENT_PAGE = 32


def event_count_key(workflow: str, case_id: str, name: str) -> str:
    """The number of published events `name` of the case. Absent while none is published."""
    return _build("event_count:", workflow, case_id, name)


def event_page_key(workflow: str, case_id: str, name: str, page: int) -> str:
    """The payloads of the published events `name` of the case at positions `page * EVENT_PAGE` up to
    `(page + 1) * EVENT_PAGE`, counted from 0, oldest first. Absent while none of them is published. A
    page changes only while it has fewer than `EVENT_PAGE` events, and only by growing at its end."""
    return _build("event_page:", workflow, case_id, name, str(page))


def version_key(workflow: str, case_id: str) -> str:
    return _build("version:", workflow, case_id)


def undoable_key(workflow: str, case_id: str) -> str:
    """The key `ctx.undo()` reads: the case's confirmed effects that declare an undo."""
    return _build("undoable:", workflow, case_id)


def standing_key(workflow: str, case_id: str) -> str:
    """The key `ctx.standing()` reads: what the case's newest done run returned and declared."""
    return _build("standing:", workflow, case_id)


def sealed_key(workflow: str, case_id: str, scope: str) -> str:
    """The key of a step or iteration's seal: its output and input once its scope is sealed."""
    return _build("sealed:", workflow, case_id, scope)


def checkpoint_key(workflow: str, case_id: str, loop: str) -> str:
    """The key of a loop's newest sealed iteration. `loop` is an iteration's scope without its index,
    `loop:<name>` or `each:<name>`, as `loop_of` returns it."""
    return _build("checkpoint:", workflow, case_id, loop)


def object_key(oid: str) -> str:
    """The key of an immutable object by its ID. Reading it is no premise: its value never changes."""
    return _build("object:", oid)


_OID = re.compile(r"[0-9a-f]{64}")
_ITERATION = re.compile(r"((?:loop|each):[^/]*):([0-9]+)")


def loop_of(scope: str) -> tuple[str, int] | None:
    """The loop and index of a scope that is an iteration of a body's `ctx.loop` or `ctx.each`, as
    (`loop:<name>`, i) for `loop:<name>:<i>`, else None. A generation suffix stays in the loop."""
    m = _ITERATION.fullmatch(scope)
    return None if m is None else (m[1], int(m[2]))


@dataclass(frozen=True)
class ParsedKey:
    prefix: str
    components: tuple[str, ...]


def parse_key(key: str) -> ParsedKey:
    """Splits a key into its prefix and unescaped components.

    Accepts exactly the keys docs/keys.abnf accepts and raises InvalidKey for anything else."""
    for prefix in PREFIXES:
        if key.startswith(prefix):
            parts = key[len(prefix) :].split("/")
            if len(parts) != _ARITY[prefix]:
                raise InvalidKey(f"{key!r}: {prefix} takes {_ARITY[prefix]} components")
            for p in parts:
                if _COMPONENT.fullmatch(p) is None:
                    raise InvalidKey(f"{key!r}: component {p!r} is empty, or has a raw '|' or a bad escape")
            if prefix in _FINGERPRINT_PREFIXES and _FINGERPRINT.fullmatch(parts[0]) is None:
                raise InvalidKey(f"{key!r}: {prefix} takes a fingerprint (32 lowercase hex digits)")
            if prefix == "object:" and _OID.fullmatch(parts[0]) is None:
                raise InvalidKey(f"{key!r}: object: takes an object ID (64 lowercase hex digits)")
            if prefix == "event_page:" and not (parts[3].isascii() and parts[3].isdigit()):
                raise InvalidKey(f"{key!r}: event_page: ends with a page number")
            return ParsedKey(prefix, tuple(unescape(p) for p in parts))
    raise InvalidKey(f"{key!r} has no known prefix")


def is_timed(key: str) -> bool:
    return key.startswith(TIMED_PREFIXES)


# A case of a case relation is one stay of its row. The first stay's case ID is the row key, and stay n
# after it is `<row key>~<n>`.
STAY_SEPARATOR = "~"
_STAY = re.compile(r"^(.*)~([1-9][0-9]*)$", re.DOTALL)


def stay_case_id(row_key: str, stay: int) -> str:
    """The case ID of stay `stay` (0 for the first) of the row `row_key`."""
    return row_key if stay == 0 else f"{row_key}{STAY_SEPARATOR}{stay}"


def split_stay(case_id: str) -> tuple[str, int]:
    """The row key and stay number of a case of a case relation."""
    m = _STAY.match(case_id)
    return (case_id, 0) if m is None else (m[1], int(m[2]))
