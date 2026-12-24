"""Choose who answers the agent examples.

They play a script by default, so they run without a key. To ask a real model, install the extra
and set EXAMPLE_MODEL to claude or openai. Add a model and an effort to choose them, as in
openai:gpt-5.4:medium. The demos check the scripted story, so a real model
that takes another valid path can fail a check.
"""

import os
from collections.abc import Callable
from typing import Any

from mz_workflows.agents import Adapter, Reply, Request
from mz_workflows.agents.testing import Scripted


def adapter(script: Callable[[Request], Reply]) -> Adapter:
    name, version, effort = [*os.getenv("EXAMPLE_MODEL", "scripted").split(":"), "", ""][:3]
    settings: Any = {"effort": effort} if effort else {}
    match name:
        case "claude":
            from mz_workflows.agents.anthropic import Claude

            return Claude(version or "claude-opus-5-6", **settings)
        case "openai":
            from mz_workflows.agents.openai import OpenAI

            return OpenAI(version or "gpt-4.1-mini", **settings)
        case "scripted":
            return Scripted(script)
        case other:
            raise SystemExit(f"EXAMPLE_MODEL is {other}. Use claude, openai or scripted")


def tried(request: Request) -> list[tuple[str, Any, bool, Any]]:
    """What a script has done so far, as tool, arguments, success and result."""
    return [
        (call.tool, call.arguments, not result.error, result.content)
        for turn in request.history
        for call, result in zip(turn.reply.calls, turn.results, strict=True)
    ]
