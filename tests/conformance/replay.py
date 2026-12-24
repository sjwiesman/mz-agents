"""Replay the commands of a case and compare each answer. docs/conformance.md describes the format."""

import json
from collections.abc import Callable
from dataclasses import is_dataclass, replace
from pathlib import Path
from typing import Any

from google.protobuf.json_format import MessageToDict, ParseDict
from google.protobuf.message import Message

from mz_workflows_contracts import ContractError, dumps
from mz_workflows_contracts.application_pb2 import Function, RuleSettings
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_contracts.rules_pb2 import Rules
from mz_workflows_contracts.schema_pb2 import Identity
from mz_workflows_core.agent import Call, Reply, Task
from mz_workflows_core.events import Left
from mz_workflows_core.loops import Reached
from mz_workflows_core.tools import Declined, Effect
from tests.contracts.vectors import fixture as contract

HERE = Path(__file__).parent
ERRORS: dict[type[Exception], str] = {
    ProtocolError: "protocol",
    ContractError: "contract",
    Declined: "declined",
    ValueError: "limit",
}
EXPECTED = ("gives", "error", "sends")

type Step = dict[str, Any]


def fixture(name: str) -> Any:
    return json.loads((HERE / f"{name}.json").read_text(encoding="utf-8"))


def message(kind: Callable[[], Message]) -> Callable[[Any], Any]:
    def parse(data: Any) -> Any:
        return None if data is None else ParseDict(data, kind())

    return parse


def rules(data: Any) -> Any:
    """Rules, a list of them, or the name of a valid case in tests/contracts/rules.json."""
    if isinstance(data, list):
        return [rules(item) for item in data]
    return message(Rules)(contract("rules")["valid"][data] if isinstance(data, str) else data)


def effects(data: Any) -> dict[str, Effect]:
    return {key: Effect(**effect) for key, effect in data.items()}


# The arguments that are more than plain JSON, by name.
ARGUMENTS: dict[str, Callable[[Any], Any]] = {
    "answer": message(pb.Answer),
    "by": message(Identity),
    "effects": effects,
    "final": message(pb.Final),
    "frame": message(pb.Frame),
    "left": lambda data: replace(Left(**data), effects=effects(data["effects"])),
    "reached": lambda data: Reached(**data),
    "reply": lambda data: replace(Reply(**data), calls=[Call(**call) for call in data.get("calls", [])]),
    "rules": rules,
    "settings": message(RuleSettings),
    "task": lambda data: Task(**data),
    "tool": message(Function),
}


def plain(value: Any) -> Any:
    if is_dataclass(value):
        return {name: plain(item) for name, item in vars(value).items() if item is not None}
    if isinstance(value, dict):
        return {key: plain(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [plain(item) for item in value]
    return value


def result(value: Any) -> Any:
    """What a command returned. An event is an object with its name as the only key."""
    if isinstance(value, Message):
        return MessageToDict(value, preserving_proto_field_name=True)
    if hasattr(value, "_asdict"):
        return {type(value).__name__.lower(): plain(value._asdict())}
    return {type(value).__name__.lower(): plain(value)} if is_dataclass(value) else plain(value)


def replay(steps: list[Step], *, start: Callable[..., tuple[Any, Any]] | None = None, machine: Any = None):
    """Run the steps on a machine, or on the one that a start step makes."""
    for number, step in enumerate(steps, 1):
        [(name, data)] = [(key, value) for key, value in step.items() if key not in EXPECTED]
        arguments = {key: ARGUMENTS[key](value) if key in ARGUMENTS else value for key, value in data.items()}
        begins = start is not None and name == "start"
        member = start if begins else getattr(machine, name)
        try:
            # The next step of a loop or saga is a field.
            value = member(**arguments) if callable(member) else member
        except tuple(ERRORS) as exc:
            found = {"error": {ERRORS[type(exc)]: str(exc)}}
        else:
            if begins:
                machine, value = value
            found = {} if value is None else {"gives": result(value)}
        expected = {key: step[key] for key in ("gives", "error") if key in step}
        assert dumps(found) == dumps(expected), f"step {number}: {name}"

        sent = []
        while hasattr(machine, "take") and (batch := machine.take()):
            sent.append(batch)
        assert sent == [ParseDict(batch, pb.Batch()) for batch in step.get("sends", [])], f"step {number}: {name}"
