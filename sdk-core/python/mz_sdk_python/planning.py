"""Drive the state machines of the core that decide what a loop, a saga or an agent does next.

    plan = Plan("saga")
    plan.next                                            {"proceed": {}}
    plan.send("committed", action="charge", handle=2, answer={"refusal": "closed"})
    plan.next                                            {"compensated": {...}}

Events and answers are plain JSON. This module does not interpret them.
"""

import json
from typing import Any

from mz_workflows_host import host_pb2 as pb  # ty: ignore[import-not-found]

from mz_workflows_contracts import dumps

from . import _native


class PlanError(Exception):
    """The core refused an event, and the plan did not change."""


class Plan:
    """One machine. `next` is the answer to the last event that the core took."""

    def __init__(self, machine: str, **start: Any):
        self._machine, self._state = machine, None
        self.next: Any = self.send("start", **start)

    def send(self, event: str, **fields: Any) -> Any:
        self._state, self.next = advance(self._machine, self._state, event, fields)
        return self.next


def advance(machine: str, state: Any, event: str, fields: dict[str, Any]) -> tuple[Any, Any]:
    """Give a machine one event, and return its new state and what to do next."""
    request = dumps({"machine": machine, "state": state, "event": {event: fields}})
    answer = json.loads(_native.plan(request.encode()))
    if "error" in answer:
        raise PlanError(answer["error"])
    return answer["state"], answer["next"]


def outcome(answer: pb.Answer) -> dict[str, str]:
    """The outcome of a request as an event has it. It is empty if there is none."""
    terminal = answer.WhichOneof("terminal")
    return {} if terminal is None else {terminal: getattr(answer, terminal)}
