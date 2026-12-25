"""What the model machine sends to each provider and how it reads the answers. No network and no key.

The adapters of both SDKs use this machine, so the expected values are written out here.
"""

import json
from typing import Any

import pytest

from mz_workflows_contracts import dumps

SCHEMA: Any = {
    "type": "object",
    "properties": {"n": {"type": "integer", "minimum": 1}},
    "required": ["n"],
    "additionalProperties": False,
}
REASONING = {"type": "reasoning", "id": "rs1", "summary": [], "encrypted_content": "opaque"}
FUNCTION = {"type": "function_call", "id": "f1", "call_id": "c1", "name": "look", "arguments": '{"n":1}'}
THINKING = {"type": "thinking", "thinking": "", "signature": "signed"}
USE = {"type": "tool_use", "id": "t1", "name": "look", "input": {"n": 1}}
TOOL = {"name": "look", "description": "Look.", "parameters": SCHEMA}
LONG = "an integer has at most 64 bits"


@pytest.fixture
def plan(engines):
    def run(event: dict, state: Any = None) -> dict:
        request = json.dumps({"machine": "model", "state": state, "event": event}).encode()
        native, wasm = (engine.plan(request) for engine in engines)
        assert native == wasm
        return json.loads(native)

    return run


def start(plan, provider: str, effort: str | None = None) -> Any:
    settings = {"provider": provider, "model": "m-1", "effort": effort, "max_tokens": 100}
    return plan({"start": settings})["state"]


def request(*history: dict, tools: bool = True, output: Any = SCHEMA) -> dict:
    return {
        "agent": "secret-agent",
        "account": "secret-account",
        "instructions": "Be brief.",
        "prompt": "Hello é",
        "history": list(history),
        "tools": [TOOL] if tools else [],
        "output": output,
    }


def past(raw: Any, *results: dict, note: str = "") -> dict:
    reply = {"calls": [], "output": None, "stopped": None, "detail": "", "raw": raw}
    return {"reply": reply, "results": list(results), "note": note}


def result(id: str, content: Any, error: bool = False) -> dict:
    return {"id": id, "tool": "look", "content": content, "error": error}


RESULTS = (
    result("1", {"b": [1.0, None, True], "a": "é\n"}),
    result("2", "plain"),
    result("3", "broken", error=True),
)


@pytest.mark.parametrize(
    ("provider", "effort", "version"),
    [
        ("openai", None, "openai-1/m-1/None/100"),
        ("openai", "high", "openai-1/m-1/high/100"),
        ("anthropic", None, "anthropic-1/m-1/medium/100"),
        ("anthropic", "max", "anthropic-1/m-1/max/100"),
    ],
)
def test_the_version_names_every_setting(plan, provider, effort, version):
    settings = {"provider": provider, "model": "m-1", "effort": effort, "max_tokens": 100}
    assert plan({"start": settings})["next"] == {"ready": {"version": version}}


def sent(plan, provider: str, asked: dict, effort: str | None = None) -> dict:
    """The body for a request. Asking again gives the same one, and the state never changes."""
    state = start(plan, provider, effort)
    reply = plan({"request": {"request": asked}}, state)
    assert reply["state"] == state
    assert plan({"request": {"request": asked}}, state) == reply
    assert "secret" not in json.dumps(reply)
    return reply["next"]["send"]["body"]


def test_openai_request(plan):
    asked = request(past([REASONING, FUNCTION], *RESULTS), past([], note="Not valid."))
    body = {
        "model": "m-1",
        "store": False,
        "include": ["reasoning.encrypted_content"],
        "reasoning": {"effort": "high"},
        "max_output_tokens": 100,
        "instructions": "Be brief.",
        "input": [
            {"role": "user", "content": "Hello é"},
            REASONING,
            FUNCTION,
            {"type": "function_call_output", "call_id": "1", "output": '{"a":"é\\n","b":[1.0,null,true]}'},
            {"type": "function_call_output", "call_id": "2", "output": "plain"},
            {"type": "function_call_output", "call_id": "3", "output": '{"error":"broken"}'},
            {"role": "user", "content": "Not valid."},
        ],
        "tools": [{"type": "function", **TOOL, "strict": False}],
        "text": {"format": {"type": "json_schema", "name": "answer", "schema": SCHEMA, "strict": False}},
    }
    assert sent(plan, "openai", asked, "high") == body
    # A setting that does not apply is absent, not null.
    for name in ("include", "reasoning", "tools"):
        del body[name]
    assert sent(plan, "openai", {**asked, "tools": []}) == body


def test_anthropic_request(plan):
    asked = request(past([THINKING, USE], *RESULTS), past([], note="Not valid."))
    schema = {**SCHEMA, "properties": {"n": {"type": "integer", "description": "{minimum: 1}"}}}
    body = {
        "model": "m-1",
        "max_tokens": 100,
        "system": "Be brief.",
        "messages": [
            {"role": "user", "content": "Hello é"},
            {"role": "assistant", "content": [THINKING, USE]},
            {
                "role": "user",
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "1",
                        "content": '{"a":"é\\n","b":[1.0,null,true]}',
                        "is_error": False,
                    },
                    {"type": "tool_result", "tool_use_id": "2", "content": "plain", "is_error": False},
                    {"type": "tool_result", "tool_use_id": "3", "content": "broken", "is_error": True},
                ],
            },
            {"role": "assistant", "content": []},
            {"role": "user", "content": "Not valid."},
        ],
        "tools": [{"name": "look", "description": "Look.", "input_schema": SCHEMA}],
        "thinking": {"type": "adaptive"},
        "output_config": {"effort": "medium", "format": {"type": "json_schema", "schema": schema}},
        "cache_control": {"type": "ephemeral"},
    }
    assert sent(plan, "anthropic", asked) == body
    del body["tools"]
    assert sent(plan, "anthropic", {**asked, "tools": []}) == body


CLOSED = {"type": "object", "additionalProperties": False}


@pytest.mark.parametrize(
    ("schema", "strict"),
    [
        (
            {"$ref": "#/$defs/A", "title": "gone", "$defs": {"A": {"type": "string", "minLength": 1}}},
            {"$ref": "#/$defs/A", "$defs": {"A": {"type": "string", "description": "{minLength: 1}"}}},
        ),
        (
            {"anyOf": [{"type": "null"}, {"type": "number", "maximum": 1.0}], "default": None, "title": "U"},
            {
                "anyOf": [{"type": "null"}, {"type": "number", "description": "{maximum: 1.0}"}],
                "title": "U",
                "description": "{default: null}",
            },
        ),
        ({"oneOf": [{"type": "string"}]}, {"anyOf": [{"type": "string"}]}),
        ({"allOf": [{"type": "string"}]}, {"allOf": [{"type": "string"}]}),
        ({"type": "string", "enum": ["a", None, 1]}, {"enum": ["a", None, 1]}),
        ({"type": "string", "const": "a"}, {"const": "a"}),
        (
            {"type": "object", "properties": {"at": {"type": "string", "format": "date-time"}}},
            {**CLOSED, "properties": {"at": {"type": "string", "format": "date-time"}}},
        ),
        ({"type": "object", "additionalProperties": {"type": "string"}}, {**CLOSED, "properties": {}}),
        (
            {"type": "string", "format": "binary", "pattern": "^a", "description": "Bytes"},
            {"type": "string", "description": "Bytes\n\n{pattern: ^a, format: binary}"},
        ),
        (
            {"type": "array", "items": {"type": "string"}, "minItems": 1, "maxItems": 3},
            {"type": "array", "items": {"type": "string"}, "minItems": 1, "description": "{maxItems: 3}"},
        ),
        (
            {"type": ["array", "null"], "minItems": 2, "uniqueItems": True},
            {"type": ["array", "null"], "description": "{uniqueItems: true, minItems: 2}"},
        ),
    ],
)
def test_claude_gets_a_schema_that_it_can_enforce(plan, schema, strict):
    def transformed(output: dict) -> dict:
        return sent(plan, "anthropic", request(output=output))["output_config"]["format"]["schema"]

    assert transformed(schema) == strict
    assert transformed(strict) == strict


def openai_body(output: Any, status: str | None = "completed", details: Any = None) -> dict:
    return {"status": status, "incomplete_details": details, "output": output, "usage": {"total_tokens": 12}}


def said(*texts: str) -> list:
    return [{"type": "message", "content": [{"type": "output_text", "text": text} for text in texts]}]


def claude_body(content: list, stop: str | None = "end_turn") -> dict:
    # A count of the cache is null or absent if there is none.
    usage = {
        "input_tokens": 5,
        "cache_read_input_tokens": 100,
        "cache_creation_input_tokens": None,
        "output_tokens": 7,
    }
    return {"stop_reason": stop, "content": content, "usage": usage}


def blocks(*texts: str) -> list:
    return [{"type": "text", "text": text} for text in texts]


def reply(**fields: Any) -> dict:
    return {"calls": [], "output": None, "stopped": None, "detail": "", "raw": None, **fields}


def call(id: str, arguments: Any) -> dict:
    return {"id": id, "tool": "look", "arguments": arguments}


REFUSAL = [{"type": "message", "content": [{"type": "refusal", "refusal": "no"}]}]
MIXED = [REASONING, FUNCTION, {**FUNCTION, "call_id": "c2", "arguments": "{oops"}]


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        (openai_body(MIXED), reply(calls=[call("c1", {"n": 1}), call("c2", "{oops")], raw=MIXED)),
        (openai_body([REASONING, *said('{"n":', "3}")]), reply(output={"n": 3}, raw=[REASONING, *said('{"n":', "3}")])),
        (openai_body(said("No idea")), reply(output="No idea", raw=said("No idea"))),
        (openai_body([]), reply(output="", raw=[])),
        (openai_body(REFUSAL), reply(stopped="refused", detail="no")),
        (openai_body(said(str(2**63))), reply(stopped="schema", detail=LONG)),
        (openai_body([{**FUNCTION, "arguments": f'{{"n":{2**63}}}'}]), reply(stopped="schema", detail=LONG)),
        (
            openai_body([FUNCTION], "incomplete", {"reason": "max_output_tokens"}),
            reply(stopped="truncated", detail="max_output_tokens"),
        ),
        (
            openai_body([], "incomplete", {"reason": "content_filter"}),
            reply(stopped="refused", detail="content_filter"),
        ),
        (openai_body([], "incomplete"), reply(stopped="truncated", detail="incomplete")),
    ],
)
def test_openai_response(plan, body, expected):
    state = start(plan, "openai")
    # A host can pass the body as JSON or as the text that came over the network.
    for given in (body, json.dumps(body)):
        found = plan({"response": {"body": given}}, state)
        assert found == {"state": state, "next": {"reply": {"reply": expected, "usage": 12}}}


@pytest.mark.parametrize("text", ['{"n":1,"n":2}', "1e400", "[" * 150 + "]" * 150, "[" * 99 + "]" * 99])
def test_an_answer_without_a_canonical_form_stops_with_schema(plan, text):
    found = plan({"response": {"body": openai_body(said(text))}}, start(plan, "openai"))["next"]["reply"]
    assert found["reply"]["stopped"] == "schema" and found["reply"]["detail"]
    assert found["reply"]["raw"] is None and found["usage"] == 12


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        (
            claude_body([THINKING, *blocks("Hm"), USE], "tool_use"),
            reply(calls=[call("t1", {"n": 1})], raw=[THINKING, *blocks("Hm"), USE]),
        ),
        (claude_body(blocks("Hm", '{"n": 3}')), reply(output={"n": 3}, raw=blocks("Hm", '{"n": 3}'))),
        (claude_body(blocks("No idea")), reply(output="No idea", raw=blocks("No idea"))),
        (claude_body([]), reply(output="", raw=[])),
        (claude_body(blocks("1"), "tool_use"), reply(output=1, raw=blocks("1"))),
        (claude_body([USE], "refusal"), reply(stopped="refused", detail="refusal")),
        (claude_body([USE], "max_tokens"), reply(stopped="truncated", detail="max_tokens")),
        (
            claude_body([USE], "model_context_window_exceeded"),
            reply(stopped="truncated", detail="model_context_window_exceeded"),
        ),
        (
            claude_body([USE], "schema_enforcement_failed"),
            reply(stopped="schema", detail="schema_enforcement_failed"),
        ),
    ],
)
def test_anthropic_response(plan, body, expected):
    state = start(plan, "anthropic")
    for given in (body, json.dumps(body)):
        found = plan({"response": {"body": given}}, state)
        assert found == {"state": state, "next": {"reply": {"reply": expected, "usage": 112}}}


def test_a_long_integer_in_a_tool_call_of_claude(plan):
    """Claude writes arguments as JSON, not as text, so only the original text can carry them."""
    state = start(plan, "anthropic")
    body = claude_body([{**USE, "input": {"n": 2**63}}], "tool_use")
    found = plan({"response": {"body": json.dumps(body)}}, state)
    assert found["next"] == {"reply": {"reply": reply(stopped="schema", detail=LONG), "usage": 112}}
    assert plan({"response": {"body": body}}, state) == {"error": LONG}
    # What was cut off does not matter.
    cut = json.dumps({**body, "stop_reason": "max_tokens"})
    found = plan({"response": {"body": cut}}, state)["next"]["reply"]
    assert found == {"reply": reply(stopped="truncated", detail="max_tokens"), "usage": 112}


def test_only_usage_that_the_provider_counted_is_reported(plan):
    done = openai_body(said("1"))
    for usage, counted in ((None, None), ({"total_tokens": 0}, 0)):
        found = plan({"response": {"body": {**done, "usage": usage}}}, start(plan, "openai"))
        assert found["next"]["reply"]["usage"] == counted
    # The final usage arrives with the stop reason. Until then the output count is provisional.
    found = plan({"response": {"body": claude_body(blocks("1"), None)}}, start(plan, "anthropic"))
    assert found["next"] == {"reply": {"reply": reply(output=1, raw=blocks("1")), "usage": None}}


def test_a_response_that_failed(plan):
    found = plan({"response": {"body": openai_body([], "failed")}}, start(plan, "openai"))
    assert found["next"] == {"failure": {"message": "the response ended as failed"}}


@pytest.mark.parametrize(("provider", "name"), [("openai", "OpenAI"), ("anthropic", "Anthropic")])
def test_status(plan, provider, name):
    state = start(plan, provider)
    for code in (408, 409, 429, 500, 529):
        assert plan({"status": {"code": code}}, state) == {"state": state, "next": {"retry": {}}}
    for code in (400, 401, 404, 422):
        message = f"{name} refused the request with status {code}"
        assert plan({"status": {"code": code}}, state)["next"] == {"failure": {"message": message}}


def test_bound_needs_no_start(plan):
    asked = request(past([FUNCTION], *RESULTS))
    units = len(dumps(asked).encode()) + 10 + 2000
    assert plan({"bound": {"request": asked, "max_tokens": 10}}) == {"state": None, "next": {"bound": {"units": units}}}


def test_events_that_break_the_contract(plan):
    settings = {"provider": "openai", "model": "m-1", "effort": None, "max_tokens": 1}
    state = plan({"start": settings})["state"]
    asked = request()
    for event, before in [
        ({"start": settings}, state),
        ({"start": {**settings, "provider": "other"}}, None),
        ({"start": {**settings, "max_tokens": 0}}, None),
        ({"start": {**settings, "key": "k"}}, None),
        ({"request": {"request": asked}}, None),
        ({"request": {"request": {**asked, "extra": 1}}}, state),
        ({"request": {"request": {**asked, "history": [past(None)]}}}, state),
        ({"response": {"body": "<html>"}}, state),
        ({"response": {}}, state),
        ({"status": {"code": "400"}}, state),
        ({"status": {"code": 200}}, state),
        ({"bound": {"request": asked, "max_tokens": 2**63 - 1}}, None),
        ({"other": {}}, state),
    ]:
        assert set(plan(event, before)) == {"error"}, event
