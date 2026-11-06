"""Model backends. The runtime answers model calls itself, and they never reach the SDK endpoint.

A backend is registered under an alias with a version. The version goes into
every invocation's `models` map, and so into every model call's fingerprint:
changing it makes recorded answers miss the ledger.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Protocol

from mz_agents.protocol import ModelCallRequest


class ModelBackend(Protocol):
    async def complete(self, request: ModelCallRequest) -> Any:
        """Returns the answer as a JSON-compatible value, which must fit `request.output_schema` when one is
        set. Raising records the exception as the call's error."""


@dataclass
class FakeModel:
    """A deterministic backend for tests and demos.

    `answer(request)` returns the answer (sync or async). Every request it
    receives is kept in `calls`, so tests can count what was actually paid for.
    """

    answer: Callable[[ModelCallRequest], Any]
    calls: list[ModelCallRequest] = field(default_factory=list)

    async def complete(self, request: ModelCallRequest) -> Any:
        self.calls.append(request)
        result = self.answer(request)
        if inspect.isawaitable(result):
            result = await result
        return result


@dataclass(frozen=True)
class Model:
    """A backend registered on the runtime under `alias`. `version` must change whenever the backend's
    answers would, since it is part of every model call's fingerprint."""

    alias: str
    version: str
    backend: ModelBackend


def prompt_text(request: ModelCallRequest) -> str:
    """The concatenated message contents, for simple fake answers."""
    parts = []
    for m in request.messages:
        content = m.get("content") if isinstance(m, dict) else m
        parts.append(content if isinstance(content, str) else str(content))
    return "\n".join(parts)
