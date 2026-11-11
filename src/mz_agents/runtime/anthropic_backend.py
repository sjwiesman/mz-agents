"""A model backend for Claude, through the official Anthropic SDK.

    from mz_agents.runtime.anthropic_backend import claude
    RuntimeConfig(..., models=[claude("default")])

Credentials come from the environment the usual way (ANTHROPIC_API_KEY, or an
`ant auth login` profile).

A step's `output=` type becomes a structured-output JSON schema, so the answer is
valid JSON for that type. Refusal fallbacks are on by default
(`fallbacks: "default"`): if a safety classifier declines, the API retries on a
fallback model within the same call. Pass `fallbacks=False` to turn that off.
"""

from __future__ import annotations

from typing import Any

import anthropic

from mz_agents.protocol import ModelCallRequest, wire
from mz_agents.runtime.models import Model

DEFAULT_MODEL = "claude-opus-5-5"
FALLBACK_BETA = "server-side-fallback-2026-07-01"


class ModelRefused(Exception):
    """The model, and any fallback, declined the request."""


class ModelTruncated(Exception):
    """The answer hit max_tokens before it finished."""


def strict_schema(schema: Any) -> Any:
    """A JSON schema as structured outputs expects it: every object schema that does not set
    `additionalProperties` is closed with `additionalProperties: false`. Returns a copy."""
    if isinstance(schema, dict):
        out = {k: strict_schema(v) for k, v in schema.items()}
        if out.get("type") == "object" or "properties" in out:
            out.setdefault("additionalProperties", False)
        return out
    if isinstance(schema, list):
        return [strict_schema(v) for v in schema]
    return schema


def to_messages(messages: list[Any]) -> tuple[str | None, list[dict]]:
    """Converts SDK messages to `(system, messages)` for the Messages API.

    A bare string is a user message. Leading `system` messages become the system prompt (None when there are
    none). `user` and `assistant` pass through. Any other role, including a `system` message after the first
    turn or an agent loop's `tool` results, becomes a user turn labelled with its role, so the model sees it
    as context. The API requires the first turn to be the user's, so a placeholder user turn is prepended
    when needed.
    """
    system: list[str] = []
    out: list[dict] = []
    for m in messages:
        if isinstance(m, str):
            m = {"role": "user", "content": m}
        role, content = m.get("role", "user"), m.get("content", "")
        if role == "system" and not out:
            system.append(content if isinstance(content, str) else wire.dumps(content))
        elif role in ("user", "assistant"):
            out.append({"role": role, "content": content})
        else:
            text = content if isinstance(content, str) else wire.dumps(content)
            out.append({"role": "user", "content": f"[{role}] {text}"})
    if out and out[0]["role"] != "user":
        out.insert(0, {"role": "user", "content": "(conversation start)"})
    return ("\n\n".join(system) or None), out


class AnthropicModel:
    """Answers model calls with Claude.

    Per-call `params` may set `effort` and `max_tokens`. Other params are ignored. `complete` returns the
    parsed JSON answer when the request has an `output_schema`, else the text. It raises ModelRefused or
    ModelTruncated for those stop reasons and lets API errors propagate. The caller records any of them as
    the call's error.
    """

    def __init__(
        self,
        model: str = DEFAULT_MODEL,
        *,
        effort: str = "medium",
        max_tokens: int = 16000,
        fallbacks: bool = True,
        client: anthropic.AsyncAnthropic | None = None,
    ) -> None:
        self.model = model
        self.effort = effort
        self.max_tokens = max_tokens
        self.fallbacks = fallbacks
        self.client = client or anthropic.AsyncAnthropic()

    async def complete(self, request: ModelCallRequest) -> Any:
        system, messages = to_messages(request.messages)
        output_config: dict[str, Any] = {"effort": request.params.get("effort", self.effort)}
        if request.output_schema:
            output_config["format"] = {"type": "json_schema", "schema": strict_schema(request.output_schema)}
        kwargs: dict[str, Any] = {
            "model": self.model,
            "max_tokens": int(request.params.get("max_tokens", self.max_tokens)),
            "messages": messages,
            "output_config": output_config,
        }
        if system:
            kwargs["system"] = system
        if self.fallbacks:
            kwargs["betas"] = [FALLBACK_BETA]
            kwargs["fallbacks"] = "default"
        response = await self.client.beta.messages.create(**kwargs)

        if response.stop_reason == "refusal":
            details = response.stop_details
            raise ModelRefused(f"refused ({getattr(details, 'category', None)}): {getattr(details, 'explanation', '')}")
        if response.stop_reason == "max_tokens":
            raise ModelTruncated(f"answer exceeded max_tokens={kwargs['max_tokens']}")
        text = "".join(b.text for b in response.content if b.type == "text")
        return wire.loads(text) if request.output_schema else text


def claude(alias: str = "default", model: str = DEFAULT_MODEL, *, effort: str = "medium", **kwargs: Any) -> Model:
    """A runtime Model for Claude under `alias`. Its version is `<model>@<effort>`, so changing either makes
    recorded answers miss the ledger. Other keyword arguments go to AnthropicModel."""
    return Model(alias, f"{model}@{effort}", AnthropicModel(model, effort=effort, **kwargs))
