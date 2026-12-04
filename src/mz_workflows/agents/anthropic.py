"""Ask Claude for a model turn, through the Anthropic Python SDK. Needs `mz-workflows[anthropic]`.

    from mz_workflows.agents import model
    from mz_workflows.agents.anthropic import anthropic

    clerk = model("llm.clerk", anthropic("claude-opus-5-5"), version="1")

The client is created in the endpoint process, on the first turn asked, and reads its credentials
from the environment as the SDK does.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

from mz_workflows.agents._loop import FINAL
from mz_workflows.sdk.errors import PermanentError

__all__ = ["anthropic"]

FALLBACK_BETA = "server-side-fallback-2026-07-01"


def _message(m: dict[str, Any]) -> dict[str, Any]:
    """A message as the API takes it: a tool result keeps the fields the API knows, and loses the
    toolbox's own, such as the grant it was read under."""
    content = m["content"]
    if m["role"] != "user" or not isinstance(content, list):
        return m
    known = ("type", "tool_use_id", "content", "is_error")
    blocks = [{k: b[k] for k in known if k in b} if b.get("type") == "tool_result" else b for b in content]
    return {**m, "content": blocks}


class _Ask:
    def __init__(self, model: str, max_tokens: int, effort: str | None, fallbacks: Any, client: Any) -> None:
        self.model, self.max_tokens, self.effort, self.fallbacks = model, max_tokens, effort, fallbacks
        self._client = client
        settings = json.dumps([model, max_tokens, effort, fallbacks], sort_keys=True)
        self.digest = hashlib.sha256(settings.encode()).hexdigest()[:12]

    def _params(self, request: dict[str, Any]) -> dict[str, Any]:
        system = request.get("instructions") or ""
        if request.get("output"):
            # These models refuse a forced tool choice, so the instructions ask for the final call.
            system = f"{system}\n\nWhen you are done, call the {FINAL} tool with your answer.".strip()
        params: dict[str, Any] = {
            "model": self.model,
            "max_tokens": self.max_tokens,
            "messages": [_message(m) for m in request["messages"]],
            "tools": request.get("tools") or [],
        }
        if system:
            params["system"] = system
        if self.effort is not None:
            params["output_config"] = {"effort": self.effort}
        return params

    async def __call__(self, request: dict[str, Any]) -> dict[str, Any]:
        import anthropic as sdk

        if self._client is None:
            self._client = sdk.AsyncAnthropic()
        params = self._params(request)
        try:
            if self.fallbacks is None:
                response = await self._client.messages.create(**params)
            else:
                response = await self._client.beta.messages.create(
                    **params, betas=[FALLBACK_BETA], fallbacks=self.fallbacks
                )
        except (sdk.BadRequestError, sdk.AuthenticationError, sdk.PermissionDeniedError, sdk.NotFoundError) as e:
            raise PermanentError(f"the model request was refused: {e}") from e
        # Rate limits, server errors and connection errors propagate, and the observable's retry= retries them.
        usage = response.usage
        return {
            # Every block goes back as it came, thinking blocks included: the model reads them on the next turn.
            # `withdraw` drops the thinking blocks that follow a result whose grant has gone.
            "content": [b.to_dict() for b in response.content],
            "stop_reason": response.stop_reason,
            "usage": {"input_tokens": usage.input_tokens, "output_tokens": usage.output_tokens},
        }


def anthropic(
    model: str = "claude-opus-5-5",
    *,
    max_tokens: int = 16000,
    effort: str | None = None,
    fallbacks: Any = "default",
    client: Any = None,
) -> _Ask:
    """An `ask` for `model` that asks a Claude model through the Messages API.

    model       the model ID.
    max_tokens  the cap on one turn's answer. A turn cut off by it is an error answer.
    effort      "low" to "max". Default: the model's own default.
    fallbacks   what a safety refusal falls back to. "default" lets the API choose another model
                for the turn. None turns fallback off: a refusal is then an error answer.
    client      an `anthropic.AsyncAnthropic` to use, for tests or a custom configuration.

    The model ID and these settings are digested into the model observable's version, so changing one
    asks every case's turns again without a version bump."""
    return _Ask(model, max_tokens, effort, fallbacks, client)
