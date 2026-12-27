"""Tell two versions of the code apart that claim to be the same build.

The runtime trusts that workers of one build compute the same answers. Somebody who changes a function and
forgets to change the build breaks that. So each worker says which code it has, and the runtime refuses one that
differs from the first.
"""

import hashlib
import inspect
import sys
from collections.abc import Iterator
from functools import partial
from pathlib import Path
from typing import Any

from mz_workflows.sdk.export import Bindings


def _functions(value: Any, seen: set[int]) -> Iterator[Any]:
    """The functions in a registered handler. The SDK wraps the ones of a saga or an agent in one of its own."""
    if isinstance(value, partial):
        value = value.func
    value = inspect.unwrap(getattr(value, "__func__", value)) if callable(value) else value
    if not inspect.isfunction(value) or id(value) in seen:
        return
    seen.add(id(value))
    yield value
    for cell in value.__closure__ or ():
        try:
            yield from _functions(cell.cell_contents, seen)
        except ValueError:
            pass  # The cell is empty.


def digest(app: Bindings) -> str:
    """A hash of every source file that defines a handler. It is empty if one of them has no source.

    A handler can call into other modules. Those are not part of this. It is a safeguard against a common
    mistake and not proof that two workers are the same.
    """
    seen: set[int] = set()
    modules = set()
    for item in (*app.functions.values(), *app.actions.values(), *app.observables.values()):
        for value in (*vars(item).values(), item.rules.policy):
            modules |= {function.__module__ for function in _functions(value, seen)}
    contents = set()
    for name in modules:
        if name.partition(".")[0] == "mz_workflows":
            continue
        try:
            path = inspect.getsourcefile(sys.modules[name])
            contents.add(hashlib.sha256(Path(path or "").read_bytes()).hexdigest())
        except (KeyError, OSError, TypeError):
            return ""
    return hashlib.sha256("".join(sorted(contents)).encode()).hexdigest()[:32]
