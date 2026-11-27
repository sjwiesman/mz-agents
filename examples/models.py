"""The model an example asks: its deterministic stand-in, or a real one when `MZ_AGENTS_MODEL` names it.

    MZ_AGENTS_MODEL=openai:gpt-5.1 OPENAI_API_KEY=... uv run python -m examples.real_models

The demos assert what the stand-ins do, turn by turn, so they run with the stand-ins only.
`examples.real_models` plays the same scenarios against a real model and checks what must hold
whatever the model decides.
"""

from __future__ import annotations

import os
from collections.abc import Callable
from typing import Any

from mz_agents.agent import model as agent_model
from mz_agents.agent.testing import Turn, scripted
from mz_agents.sdk import Observable


def model(
    name: str,
    moves: Callable[[Turn], list[tuple[str, Any]] | str],
    *,
    version: str,
    asked: list[dict[str, Any]],
    latest: bool = False,
) -> Observable[[dict[str, Any]], dict[str, Any]]:
    """The model observable `name`: the stand-in that plays `moves`, or the model `MZ_AGENTS_MODEL` names
    (`openai:<model>` or `anthropic:<model>`). Every request asked is appended to `asked`."""
    chosen = os.environ.get("MZ_AGENTS_MODEL")
    if not chosen:
        return agent_model(name, scripted(moves, asked=asked, latest=latest), version=version)
    provider, _, model_id = chosen.partition(":")
    if provider == "openai":
        from mz_agents.agent.openai import openai

        ask: Any = openai(model_id)
    elif provider == "anthropic":
        from mz_agents.agent.anthropic import anthropic

        ask = anthropic(model_id)
    else:
        raise ValueError(f"MZ_AGENTS_MODEL={chosen!r}: use openai:<model> or anthropic:<model>")

    async def recording(request: dict[str, Any]) -> dict[str, Any]:
        answer = await ask(request)
        asked.append({**request, "answer": answer})
        return answer

    return agent_model(name, recording, version=f"{version}+{chosen}+{ask.digest}")
