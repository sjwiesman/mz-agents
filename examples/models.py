"""The real model an agent example asks, named by `MZ_WORKFLOWS_MODEL`.

    MZ_WORKFLOWS_MODEL=anthropic:claude-opus-5-5 ANTHROPIC_API_KEY=... uv run python -m examples.agents.trip.demo

`openai:<model>` and `anthropic:<model>` name a model. `openai:auto` asks the API which models the
key can use and takes the newest plain `gpt-<n>` one.
"""

from __future__ import annotations

import functools
import os
import re
from typing import Any

from mz_workflows import Observable, UsageError
from mz_workflows.agents import model as agent_model


@functools.cache
def chosen_model() -> str:
    """The model `MZ_WORKFLOWS_MODEL` names, with `openai:auto` resolved. Empty when it is unset."""
    chosen = os.environ.get("MZ_WORKFLOWS_MODEL", "")
    if chosen != "openai:auto":
        return chosen
    import openai

    ids = [m.id for m in openai.OpenAI().models.list()]
    plain = [i for i in ids if re.fullmatch(r"gpt-\d+(\.\d+)?", i)]
    return f"openai:{max(plain, key=lambda i: float(i.removeprefix('gpt-')), default='gpt-4o')}"


def model(name: str, *, version: str, asked: list[dict[str, Any]]) -> Observable[[dict[str, Any]], dict[str, Any]]:
    """The model observable `name`, asking the model `MZ_WORKFLOWS_MODEL` names. Every request asked is
    appended to `asked` with its answer. With no model named, asking raises UsageError."""
    chosen = chosen_model()
    provider, _, model_id = chosen.partition(":")
    if not chosen:

        async def unset(request: dict[str, Any]) -> dict[str, Any]:
            raise UsageError("set MZ_WORKFLOWS_MODEL to ask a model, for example anthropic:<model>")

        return agent_model(name, unset, version=f"{version}+unset")
    if provider == "openai":
        from mz_workflows.agents.openai import openai

        ask: Any = openai(model_id)
    elif provider == "anthropic":
        from mz_workflows.agents.anthropic import anthropic

        ask = anthropic(model_id)
    else:
        raise ValueError(f"MZ_WORKFLOWS_MODEL={chosen!r}: use openai:<model>, openai:auto or anthropic:<model>")

    async def recording(request: dict[str, Any]) -> dict[str, Any]:
        answer = await ask(request)
        asked.append({**request, "answer": answer})
        return answer

    return agent_model(name, recording, version=f"{version}+{chosen}+{ask.digest}")
