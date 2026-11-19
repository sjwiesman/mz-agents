"""Names for the parts of a workflow. A step has a name. So does each turn of a loop. These names are
called scopes. Each part has its own scope. That is how the workflow saves a part and finds it
again.

A scope is a path of segments joined by `/`, one per nested step or iteration: `step:<fn>:<label>`,
`each:<name>:<index>`, `loop:<name>:<index>` or `first:<name>`. The runtime keys a scope's seal by
this path, so these formats are part of the protocol.

An automatic undo that voids a scope's seal bumps its generation: the scope reached again is a new
one, named `<kind>:<name>~<generation>...`. Generation 0 has no suffix.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from mz_agents.protocol.identity import step_args_hash
from mz_agents.protocol.keys import escape, row_id_text
from mz_agents.sdk.jsonable import to_identity_json

if TYPE_CHECKING:
    from mz_agents.sdk.declarations import StepFn


def _generation(generation: int) -> str:
    return "" if generation == 0 else f"~{generation}"


def step_scope(step: StepFn[Any], args: Sequence[Any], key: Any = None, generation: int = 0) -> str:
    """The scope segment of `ctx.step(step, *args, key=key)`: `step:<fn>:<key>`, or with no key
    `step:<fn>:<hash of args>`. Called inside another step, the scope is that step's scope, `/`, and
    this segment."""
    label = step_args_hash(to_identity_json(list(args))) if key is None else row_id_text(key)
    return f"step:{step.name}{_generation(generation)}:{escape(label)}"


def loop_id(kind: str, name: str, generation: int = 0) -> str:
    """A `ctx.each` (kind "each") or `ctx.loop` (kind "loop") without an iteration index:
    `<kind>:<name>`. Its checkpoint is keyed by this."""
    return f"{kind}:{escape(name)}{_generation(generation)}"


def each_scope(name: str, index: int, generation: int = 0) -> str:
    """The scope of iteration `index` of `ctx.each(name, ...)`: `each:<name>:<index>`."""
    return f"{loop_id('each', name, generation)}:{index}"


def loop_scope(name: str, index: int, generation: int = 0) -> str:
    """The scope of iteration `index` of `ctx.loop(name, ...)`: `loop:<name>:<index>`."""
    return f"{loop_id('loop', name, generation)}:{index}"


def first_scope(name: str, generation: int = 0) -> str:
    """The scope segment of `ctx.first(..., name=name)`: `first:<name>`."""
    return f"first:{escape(name)}{_generation(generation)}"


def common_scope(a: str | None, b: str | None) -> str | None:
    """The innermost scope that contains both `a` and `b`, None for the body itself."""
    if a is None or b is None:
        return None
    pa, pb = a.split("/"), b.split("/")
    n = 0
    while n < min(len(pa), len(pb)) and pa[n] == pb[n]:
        n += 1
    return "/".join(pa[:n]) or None
