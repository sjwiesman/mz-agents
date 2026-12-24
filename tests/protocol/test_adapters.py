"""What each provider is sent, and how its answers are read. No network and no key."""

import asyncio
import json
from types import SimpleNamespace as NS
from typing import Any

import httpx
import httpx2
import pytest

from mz_workflows import Measured, ObservationFailed
from mz_workflows.agents import Call, Exchange, Reply, Request, Result
from mz_workflows.agents.model import ToolSpec

pytest.importorskip("anthropic")
pytest.importorskip("openai")

import anthropic
import openai
from anthropic.types import Message
from openai.types.responses import Response

from mz_workflows.agents.anthropic import Claude
from mz_workflows.agents.openai import OpenAI

SCHEMA: Any = {
    "type": "object",
    "properties": {"n": {"type": "integer", "minimum": 1}},
    "required": ["n"],
    "additionalProperties": False,
}


def request(*history) -> Request:
    tool = ToolSpec(name="look", description="Look.", parameters=SCHEMA)
    return Request(
        agent="support",
        account="team-secret",
        instructions="Be brief.",
        prompt="Hello",
        history=list(history),
        tools=[tool],
        output=SCHEMA,
    )


class Claudes:
    """An Anthropic client that returns one message and keeps what it was sent."""

    def __init__(self, stop, content, error=None):
        self.sent: list[dict] = []
        self.error = error
        self.message = Message.model_validate(
            {
                "id": "m",
                "type": "message",
                "role": "assistant",
                "model": "claude-opus-5-6",
                "content": content,
                "stop_reason": "end_turn",
                "stop_sequence": None,
                "usage": {"input_tokens": 5, "cache_read_input_tokens": 100, "output_tokens": 7},
            }
        ).model_copy(update={"stop_reason": stop})
        self.messages = self

    def stream(self, **options):
        self.sent.append(options)
        if self.error:
            raise self.error
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        pass

    async def get_final_message(self):
        return self.message


def ask_claude(stop, content, *history, error=None) -> tuple[Any, dict]:
    client: Any = Claudes(stop, content, error)
    turn = asyncio.run(Claude("claude-opus-5-6", client=lambda: client).turn(request(*history)))
    return turn, client.sent[0]


THINKING = {"type": "thinking", "thinking": "", "signature": "signed"}
USE = {"type": "tool_use", "id": "t1", "name": "look", "input": {"n": 1}}


def test_claude_reads_calls_and_replays_its_turn_unchanged():
    turn, sent = ask_claude("tool_use", [THINKING, USE])
    reply = turn.value
    assert reply.calls == [Call(id="t1", tool="look", arguments={"n": 1})]
    assert turn.units == 112
    assert sent["tools"][0]["name"] == "look" and "tool_choice" not in sent
    assert "minimum" not in sent["output_config"]["format"]["schema"]["properties"]["n"]
    assert "team-secret" not in str(sent)

    past = Exchange(reply=reply, results=[Result(id="t1", tool="look", content={"n": 2}, error=True)])
    _, sent = ask_claude("end_turn", [{"type": "text", "text": '{"n": 3}'}], past)
    assert sent["messages"][1] == {"role": "assistant", "content": [THINKING, USE]}
    assert sent["messages"][2]["content"] == [
        {"type": "tool_result", "tool_use_id": "t1", "content": '{"n": 2}', "is_error": True}
    ]


def test_claude_reads_its_last_text_as_the_answer():
    turn, _ = ask_claude("end_turn", [{"type": "text", "text": "Hm"}, {"type": "text", "text": '{"n": 3}'}])
    assert turn.value.output == {"n": 3} and not turn.value.calls
    turn, _ = ask_claude("end_turn", [{"type": "text", "text": "No idea"}])
    assert turn.value.output == "No idea"
    turn, sent = ask_claude("end_turn", [], Exchange(reply=turn.value, note="Not valid."))
    assert sent["messages"][2] == {"role": "user", "content": "Not valid."}


@pytest.mark.parametrize(
    "stop, stopped",
    [
        ("refusal", "refused"),
        ("max_tokens", "truncated"),
        ("model_context_window_exceeded", "truncated"),
        ("schema_enforcement_failed", "schema"),
    ],
)
def test_claude_ignores_what_came_before_a_bad_stop(stop, stopped):
    turn, _ = ask_claude(stop, [USE])
    assert turn.value.stopped == stopped and not turn.value.calls


def tokens(input: int, output: int) -> dict:
    return {
        "input_tokens": input,
        "output_tokens": output,
        "total_tokens": input + output,
        "input_tokens_details": {"cached_tokens": 0, "cache_write_tokens": 0},
        "output_tokens_details": {"reasoning_tokens": 0},
    }


COUNTED = tokens(5, 7)


def ask_openai(output, status="completed", *history, details=None, error=None, usage=COUNTED) -> tuple[Any, dict]:
    sent: list[dict] = []
    response = Response.model_validate(
        {
            "id": "r",
            "created_at": 0,
            "object": "response",
            "model": "gpt",
            "output": output,
            "status": status,
            "incomplete_details": details,
            "parallel_tool_calls": True,
            "tool_choice": "auto",
            "tools": [],
            "usage": usage,
        }
    )

    async def create(**options):
        sent.append(options)
        if error:
            raise error
        return response

    client: Any = NS(responses=NS(create=create))
    turn = asyncio.run(OpenAI("gpt", client=lambda: client).turn(request(*history)))
    return turn, sent[0]


FUNCTION = {"type": "function_call", "id": "f1", "call_id": "c1", "name": "look", "arguments": '{"n":1}'}


def message(**part):
    content = [{"annotations": [], **part}] if part["type"] == "output_text" else [part]
    return {"type": "message", "id": "m1", "role": "assistant", "status": "completed", "content": content}


def test_openai_reads_calls_and_replays_its_turn_unchanged():
    turn, sent = ask_openai([FUNCTION])
    assert turn.value.calls == [Call(id="c1", tool="look", arguments={"n": 1})] and turn.units == 12
    assert sent["store"] is False and "team-secret" not in str(sent)

    past = Exchange(reply=turn.value, results=[Result(id="c1", tool="look", content="ok")])
    turn, sent = ask_openai([message(type="output_text", text='{"n":3}')], "completed", past)
    assert turn.value.output == {"n": 3}
    assert sent["input"][1:] == [FUNCTION, {"type": "function_call_output", "call_id": "c1", "output": "ok"}]


def test_openai_stops():
    assert ask_openai([message(type="refusal", refusal="no")])[0].value.stopped == "refused"
    for reason, stopped in (("max_output_tokens", "truncated"), ("content_filter", "refused")):
        assert ask_openai([FUNCTION], "incomplete", details={"reason": reason})[0].value.stopped == stopped
    with pytest.raises(ObservationFailed, match="failed"):
        ask_openai([], "failed")


def test_only_usage_that_the_provider_counted_is_reported():
    done = [message(type="output_text", text='{"n":3}')]
    reply = ask_openai(done)[0].value
    assert ask_openai(done, usage=tokens(0, 0))[0] == Measured(reply, 0)
    assert ask_openai(done, usage=None)[0] == reply
    # A turn that was cut off still cost something.
    cut = ask_openai([], "incomplete", details={"reason": "max_output_tokens"})[0]
    assert cut.value.stopped == "truncated" and cut.units == 12
    assert ask_claude("max_tokens", [USE])[0].units == 112
    # A stream without a stop reason ended before the final usage arrived.
    assert isinstance(ask_claude(None, [{"type": "text", "text": '{"n": 3}'}])[0], Reply)


@pytest.mark.parametrize("status, final", [(400, True), (404, True), (429, False), (529, False)])
def test_only_a_request_that_cannot_work_is_final(status, final):
    """A final failure is an answer. Anything else stops the call without one."""
    claude = anthropic.APIStatusError(
        "secret", response=httpx2.Response(status, request=httpx2.Request("POST", "http://x")), body=None
    )
    other = openai.APIStatusError(
        "secret", response=httpx.Response(status, request=httpx.Request("POST", "http://x")), body=None
    )
    for ask, error in (
        (lambda e: ask_claude("end_turn", [], error=e), claude),
        (lambda e: ask_openai([], error=e), other),
    ):
        with pytest.raises(ObservationFailed if final else type(error)) as caught:
            ask(error)
        assert not final or "secret" not in str(caught.value)


def test_settings_are_the_version_and_credentials_are_not():
    plain = Claude("claude-opus-5-6")
    assert plain.version == Claude("claude-opus-5-6", client=lambda: anthropic.AsyncAnthropic(api_key="k")).version
    assert plain.version != Claude("claude-opus-5-6", effort="high").version
    assert OpenAI("gpt").version != OpenAI("gpt", max_tokens=10).version
    assert plain.bound(request()) > 16_000 + len(request().model_dump_json())


def test_the_real_clients_accept_the_request():
    """The SDKs check and encode what we send. Only the connection is fake."""
    seen = []

    def respond(sent: httpx2.Request) -> httpx2.Response:
        seen.append(json.loads(sent.content))
        return httpx2.Response(400, json={"type": "error", "error": {"type": "invalid_request_error", "message": "x"}})

    def client():
        http = httpx2.AsyncClient(transport=httpx2.MockTransport(respond))
        return anthropic.AsyncAnthropic(api_key="k", http_client=http)

    with pytest.raises(ObservationFailed, match="400"):
        asyncio.run(Claude("claude-opus-5-6", client=client).turn(request()))
    assert seen[0]["stream"] is True and seen[0]["thinking"] == {"type": "adaptive"}
    assert seen[0]["output_config"]["effort"] == "medium"
