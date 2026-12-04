"""What the agent demos share: a real model plays each story, and the story checks what must hold
whatever the model decides.

A real model words things its own way and takes its own path, so a story does not assert each turn.
It checks the invariants: what the entries bind, what waits for a person, what is sent once, what a
model must not be able to read. It prints what the model did, and `finish` raises when a check failed.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Callable
from typing import Any

from examples.harness import Demo
from examples.models import chosen_model

WAIT = 240.0
CHECKS: list[tuple[bool, str]] = []


def start() -> None:
    """Clears the checks, and fails at once when no model is configured."""
    chosen = chosen_model()
    if not chosen:
        raise SystemExit("set MZ_WORKFLOWS_MODEL (openai:<model>, openai:auto or anthropic:<model>) and the API key")
    CHECKS.clear()
    print(f"model: {chosen}", flush=True)


def check(ok: Any, what: str) -> None:
    CHECKS.append((bool(ok), what))
    print(f"   {'ok  ' if ok else 'FAIL'}  {what}", flush=True)


def finish() -> None:
    """Prints the tally, and raises AssertionError naming every check that failed."""
    failed = [what for ok, what in CHECKS if not ok]
    print(f"\n{len(CHECKS) - len(failed)} of {len(CHECKS)} checks passed", flush=True)
    if failed:
        raise AssertionError("failed: " + "; ".join(failed))


def said(prompts: list[dict], since: int = 0) -> None:
    """Prints what the model did in each turn it was asked for since `since`."""
    for request in prompts[since:]:
        for block in request.get("answer", {}).get("content", []):
            if block.get("type") == "tool_use":
                print(f"      model: {block['name']}({json.dumps(block['input'])[:300]})", flush=True)
            elif block.get("text"):
                print(f"      model: {block['text'][:300]!r}", flush=True)


async def drive(
    demo: Demo,
    done: Callable[[], Any],
    *,
    approve: Callable[[Any], bool] = lambda request: False,
    queue: str = "ap",
    what: str,
    timeout: float = WAIT,
) -> Any:
    """Waits until `done()` is truthy, approving the open requests `approve` accepts on the way."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    answered: set[str] = set()
    while True:
        value = await asyncio.to_thread(done)
        if value:
            return value
        for request in await asyncio.to_thread(demo.client.approvals, queue):
            if request.fingerprint not in answered and approve(request):
                answered.add(request.fingerprint)
                print(f"      reviewer approves {request.name}", flush=True)
                demo.client.respond(request, "approved", approver="reviewer", shown=request.show)
        if loop.time() > deadline:
            raise AssertionError(f"timed out after {timeout}s waiting for {what}")
        await asyncio.sleep(0.5)


async def quiet(count: Callable[[], int], *, idle: float = 12.0, timeout: float = WAIT) -> None:
    """Waits until `count()` has not changed for `idle` seconds: the model is done for now."""
    loop = asyncio.get_running_loop()
    deadline, last, since = loop.time() + timeout, count(), loop.time()
    while loop.time() - since < idle and loop.time() < deadline:
        await asyncio.sleep(0.5)
        if count() != last:
            last, since = count(), loop.time()


def plain(text: str) -> str:
    """`text` with the separators a model may write inside a number removed."""
    return re.sub(r"(?<=\d)[,. ](?=\d)", "", text)
