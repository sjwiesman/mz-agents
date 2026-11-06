"""The Claude backend against a mocked Messages API, and schema checks in the caller."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import anthropic
import httpx2
import pytest
from pydantic import BaseModel

from mz_agents.runtime.anthropic_backend import AnthropicModel, ModelRefused, claude, strict_schema, to_messages
from mz_agents.runtime.caller import Caller
from mz_agents.runtime.models import FakeModel, Model
from mz_agents.sdk.ctx import model_request


class Intent(BaseModel):
    kind: str
    claims: list[str]
    note: str | None = None


def reply(content: list[dict], stop_reason: str = "end_turn", **extra: Any) -> dict:
    return {"id": "msg_1", "type": "message", "role": "assistant", "model": "claude-opus-5-5",
            "content": content, "stop_reason": stop_reason, "stop_sequence": None,
            "usage": {"input_tokens": 10, "output_tokens": 5}, **extra}


def backend(answer: dict, seen: list) -> AnthropicModel:
    def handler(request: httpx2.Request) -> httpx2.Response:
        seen.append((request, json.loads(request.content)))
        return httpx2.Response(200, json=answer)

    client = anthropic.AsyncAnthropic(api_key="test-key", max_retries=0,
                                      http_client=anthropic.DefaultAsyncHttpxClient(
                                          transport=httpx2.MockTransport(handler)))
    return AnthropicModel(client=client)


def test_structured_request_and_answer() -> None:
    seen: list = []
    model = backend(reply([{"type": "text", "text": '{"kind": "damaged", "claims": ["lid"], "note": null}'}]), seen)
    req = model_request("Classify: lid cracked", output=Intent, model_version="claude-opus-5-5@medium")
    assert asyncio.run(model.complete(req)) == {"kind": "damaged", "claims": ["lid"], "note": None}

    request, body = seen[0]
    assert request.url.path == "/v1/messages"
    assert body["model"] == "claude-opus-5-5"
    assert body["output_config"]["effort"] == "medium"
    fmt = body["output_config"]["format"]
    assert fmt["type"] == "json_schema" and fmt["schema"]["additionalProperties"] is False
    # Refusal fallbacks are on by default.
    assert body["fallbacks"] == "default"
    assert "server-side-fallback-2026-07-01" in request.headers["anthropic-beta"]


def test_text_answer_and_message_mapping() -> None:
    seen: list = []
    model = backend(reply([{"type": "text", "text": "Hello "}, {"type": "text", "text": "there"}]), seen)
    req = model_request([{"role": "system", "content": "Be brief."}, {"role": "user", "content": "Hi"},
                         {"role": "tool", "content": "3 results"}], model_version="v")
    assert asyncio.run(model.complete(req)) == "Hello there"
    body = seen[0][1]
    assert body["system"] == "Be brief."
    assert body["messages"] == [{"role": "user", "content": "Hi"}, {"role": "user", "content": "[tool] 3 results"}]
    assert "output_config" in body and "format" not in body["output_config"]


def test_refusal_raises() -> None:
    seen: list = []
    model = backend(reply([], stop_reason="refusal",
                          stop_details={"type": "refusal", "category": "cyber", "explanation": "no"}), seen)
    with pytest.raises(ModelRefused, match="cyber"):
        asyncio.run(model.complete(model_request("x", model_version="v")))


def test_fallbacks_can_be_turned_off() -> None:
    seen: list = []
    model = backend(reply([{"type": "text", "text": "ok"}]), seen)
    model.fallbacks = False
    asyncio.run(model.complete(model_request("x", model_version="v")))
    assert "fallbacks" not in seen[0][1]


def test_version_names_model_and_effort() -> None:
    assert claude("default", effort="high").version == "claude-opus-5-5@high"


def test_strict_schema_closes_nested_objects() -> None:
    s = strict_schema({"type": "object", "properties": {"a": {"$ref": "#/$defs/A"}},
                       "$defs": {"A": {"type": "object", "properties": {"x": {"type": "integer"}}}}})
    assert s["additionalProperties"] is False and s["$defs"]["A"]["additionalProperties"] is False


def test_to_messages_starts_with_user() -> None:
    assert to_messages([{"role": "assistant", "content": "hi"}])[1][0]["role"] == "user"


def test_caller_records_off_schema_answers_as_errors() -> None:
    caller = Caller(pool=None, registry=None, models={"default": Model("default", "v", FakeModel(lambda r: {"kind": 3}))})
    req = model_request("x", output=Intent, model_version="v")
    result, error, _ = asyncio.run(caller._model(req))
    assert result is None and error.startswith("ModelOutputInvalid")

    caller.models["default"] = Model("default", "v", FakeModel(lambda r: {"kind": "ok", "claims": []}))
    assert asyncio.run(caller._model(req)) == ({"kind": "ok", "claims": []}, None, None)
