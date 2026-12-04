"""Stand-ins for a model, for tests and demos that need no credentials.

def moves(turn: Turn) -> list[tuple[str, dict]] | str:
    if "get_order" not in turn.seen:
        return [("get_order", {"order_id": turn.brief})]
    return "done"

LLM = model("llm.agent", scripted(moves), version="stand-in-1")
"""

from __future__ import annotations

import asyncio
import inspect
import json
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from mz_workflows.sdk.declarations import Observable

__all__ = ["Turn", "recorded", "scripted"]


@dataclass
class Turn:
    """What a scripted model sees when it is asked for a turn.

    request  the request as the model observable got it.
    brief    the first user message's content.
    number   how many turns the model has taken before this one.
    seen     the latest result of each tool the model has called, by tool name: parsed JSON where
             the result is JSON, else its text.
    ok       like `seen`, but the latest result of each tool that was not an error.
    errors   the names of the tools whose latest result was an error.
    calls    every call made so far, `(name, input)` each, in order.
    results  every result so far, `(name, input, content, is_error)` each, in order: use it when a
             tool is called more than once, where `seen` keeps only the latest.
    """

    request: dict[str, Any]
    brief: Any = None
    number: int = 0
    seen: dict[str, Any] = field(default_factory=dict)
    ok: dict[str, Any] = field(default_factory=dict)
    errors: set[str] = field(default_factory=set)
    calls: list[tuple[str, Any]] = field(default_factory=list)
    results: list[tuple[str, Any, Any, bool]] = field(default_factory=list)


def _parsed(text: Any) -> Any:
    if not isinstance(text, str):
        return text
    try:
        return json.loads(text)
    except ValueError:
        return text


def _turn(request: dict[str, Any], latest: bool = False) -> Turn:
    turn = Turn(request)
    names: dict[str, str] = {}
    inputs: dict[str, Any] = {}
    messages = request["messages"]
    if latest:  # From the newest message a person wrote: a conversation's earlier turns are left out.
        said = [i for i, m in enumerate(messages) if m["role"] == "user" and isinstance(m["content"], str)]
        messages = messages[said[-1] :] if said else messages
    for i, m in enumerate(messages):
        content = m["content"]
        if i == 0:
            turn.brief = content
        if m["role"] == "assistant":
            turn.number += 1
            for b in content:
                if b.get("type") == "tool_use":
                    names[b["id"]], inputs[b["id"]] = b["name"], b["input"]
                    turn.calls.append((b["name"], b["input"]))
        elif isinstance(content, list):
            for b in content:
                if b.get("type") == "tool_result":
                    name = names[b["tool_use_id"]]
                    turn.seen[name] = _parsed(b["content"])
                    failed = bool(b.get("is_error"))
                    turn.results.append((name, inputs[b["tool_use_id"]], turn.seen[name], failed))
                    if b.get("is_error"):
                        turn.errors.add(name)
                    else:
                        turn.errors.discard(name)
                        turn.ok[name] = turn.seen[name]
    return turn


def scripted(
    moves: Callable[[Turn], list[tuple[str, Any]] | str],
    *,
    asked: list[dict[str, Any]] | None = None,
    latest: bool = False,
) -> Callable[[dict[str, Any]], list[dict[str, Any]]]:
    """An `ask` for `model` that plays `moves`: given the Turn, it returns the tool calls to
    make, `(name, input)` each, or the final text. Tool-call IDs are `call-<turn>-<index>`, so they
    are the same on every run. Every request asked is appended to `asked`, to count what a real
    model would have been paid for.

    With `latest`, the Turn covers the conversation from the newest message a person wrote: its
    `brief` is that message, and `seen`, `calls` and `number` what the model did since."""

    def ask(request: dict[str, Any]) -> list[dict[str, Any]]:
        if asked is not None:
            asked.append(request)
        out = moves(_turn(request, latest))
        if isinstance(out, str):
            return [{"type": "text", "text": out}]
        n = sum(1 for m in request["messages"] if m["role"] == "assistant")
        return [
            {"type": "tool_use", "id": f"call-{n}-{i}", "name": name, "input": args}
            for i, (name, args) in enumerate(out)
        ]

    return ask


def recorded(observable: Observable[..., Any]) -> Callable[..., Any]:
    """An answer for `run_step(answers={observable: ...})` that runs the observable's body once per distinct
    arguments and reuses what it returned, as the engine records an observation. A body that raises
    records an error answer."""
    record: dict[str, Any] = {}

    def answer(*args: Any) -> Any:
        key = json.dumps(args, sort_keys=True, default=str)
        if key not in record:
            try:
                out = observable(*args)
                record[key] = asyncio.run(out) if inspect.isawaitable(out) else out
            except Exception as e:  # noqa: BLE001 - a body that raises records an error answer
                record[key] = e
        return record[key]

    return answer
