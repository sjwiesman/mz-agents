"""Ask an OpenAI model for a model turn, through the OpenAI Python SDK. Needs `mz-workflows[openai]`.

    from mz_workflows.agents import model
    from mz_workflows.agents.openai import openai

    clerk = model("llm.clerk", openai("gpt-5.1"), version="1")

The client is created in the endpoint process, on the first turn asked, and reads `OPENAI_API_KEY`
from the environment as the SDK does.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

from mz_workflows.agents._loop import FINAL
from mz_workflows.sdk.errors import PermanentError

__all__ = ["openai"]


def _messages(request: dict[str, Any]) -> list[dict[str, Any]]:
    """The request's transcript as Chat Completions messages. A turn's tool results, one block
    each, become one `tool` message each."""
    out: list[dict[str, Any]] = []
    system = request.get("instructions") or ""
    if request.get("output"):
        system = f"{system}\n\nWhen you are done, call the {FINAL} tool with your answer.".strip()
    if system:
        out.append({"role": "system", "content": system})
    for m in request["messages"]:
        content = m["content"]
        if isinstance(content, str):
            out.append({"role": m["role"], "content": content})
        elif m["role"] == "assistant":
            text = "".join(b.get("text", "") for b in content if b.get("type") == "text")
            calls = [
                {
                    "id": b["id"],
                    "type": "function",
                    "function": {"name": b["name"], "arguments": json.dumps(b.get("input") or {})},
                }
                for b in content
                if b.get("type") == "tool_use"
            ]
            message: dict[str, Any] = {"role": "assistant", "content": text or None}
            if calls:
                message["tool_calls"] = calls
            out.append(message)
        else:
            for b in content:
                if b.get("type") == "tool_result":
                    text = b["content"] if isinstance(b["content"], str) else json.dumps(b["content"])
                    if b.get("is_error"):
                        text = f"Error: {text}"
                    out.append({"role": "tool", "tool_call_id": b["tool_use_id"], "content": text})
                elif b.get("type") == "text":
                    out.append({"role": "user", "content": b["text"]})
    return out


def _arguments(text: str) -> Any:
    """A tool call's arguments. Text that is not JSON is passed on as it is: the entry's validation
    then tells the model what was wrong with it."""
    try:
        return json.loads(text) if text else {}
    except ValueError:
        return text


class _Ask:
    def __init__(self, model: str, max_tokens: int, effort: str | None, client: Any) -> None:
        self.model, self.max_tokens, self.effort = model, max_tokens, effort
        self._client = client
        settings = json.dumps([model, max_tokens, effort], sort_keys=True)
        self.digest = hashlib.sha256(settings.encode()).hexdigest()[:12]

    async def __call__(self, request: dict[str, Any]) -> dict[str, Any]:
        import openai as sdk

        if self._client is None:
            self._client = sdk.AsyncOpenAI()
        params: dict[str, Any] = {
            "model": self.model,
            "max_completion_tokens": self.max_tokens,
            "messages": _messages(request),
        }
        tools = request.get("tools") or []
        if tools:
            params["tools"] = [
                {
                    "type": "function",
                    "function": {"name": t["name"], "description": t["description"], "parameters": t["input_schema"]},
                }
                for t in tools
            ]
            if request.get("output"):
                params["tool_choice"] = "required"  # The answer is a tool call too: every turn makes one.
        if self.effort is not None:
            params["reasoning_effort"] = self.effort
        try:
            response = await self._client.chat.completions.create(**params)
        except (sdk.BadRequestError, sdk.AuthenticationError, sdk.PermissionDeniedError, sdk.NotFoundError) as e:
            raise PermanentError(f"the model request was refused: {e}") from e
        # Rate limits, server errors and connection errors propagate, and the observable's retry= retries them.
        choice = response.choices[0]
        message = choice.message
        content: list[dict[str, Any]] = []
        if message.content:
            content.append({"type": "text", "text": message.content})
        for call in message.tool_calls or []:
            content.append(
                {
                    "type": "tool_use",
                    "id": call.id,
                    "name": call.function.name,
                    "input": _arguments(call.function.arguments),
                }
            )
        stop = {"length": "max_tokens", "content_filter": "refusal", "tool_calls": "tool_use"}.get(
            choice.finish_reason, "end_turn"
        )
        if getattr(message, "refusal", None):
            stop = "refusal"
        usage = response.usage
        return {
            "content": content,
            "stop_reason": stop,
            "usage": {}
            if usage is None
            else {"input_tokens": usage.prompt_tokens, "output_tokens": usage.completion_tokens},
        }


def openai(model: str, *, max_tokens: int = 16000, effort: str | None = None, client: Any = None) -> _Ask:
    """An `ask` for `model` that asks an OpenAI model through the Chat Completions API.

    model       the model ID.
    max_tokens  the cap on one turn's answer, reasoning included. A turn cut off by it is an error answer.
    effort      the reasoning effort, for models that take one. Default: the model's own default.
    client      an `openai.AsyncOpenAI` to use, for tests or a custom configuration.

    The model ID and these settings are digested into the model observable's version, so changing one
    asks every case's turns again without a version bump."""
    return _Ask(model, max_tokens, effort, client)
