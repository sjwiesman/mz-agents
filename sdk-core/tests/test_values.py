"""Requests for one value get the same answer on every target and from the Python contracts."""

import json
from collections.abc import Callable

import pytest

from mz_workflows_contracts import dumps
from mz_workflows_contracts.schema_pb2 import Identity
from mz_workflows_host import _native
from tests.contracts.test_contracts import IDENTITIES, VALUES, schema

TEXT = schema({"root": {"text": {}}}).SerializeToString()
type Ask = Callable[[bytes], bytes]


@pytest.fixture(scope="module")
def ask(engines) -> Ask:
    """Send a request to every target and return their one answer."""
    calls = [*(engine.value for engine in engines), _native.value]

    def each(request: bytes) -> bytes:
        (answer,) = {call(request) for call in calls}
        return answer

    return each


def canonicalize(host, ask: Ask, text: str):
    request = host.ValueRequest(json=text, canonicalize=host.Canonicalize())
    return host.ValueResult.FromString(ask(request.SerializeToString()))


def validate(host, ask: Ask, text: str, of: bytes):
    request = host.ValueRequest(json=text, validate=host.Validate(schema=of))
    return host.ValueResult.FromString(ask(request.SerializeToString()))


def identify(host, ask: Ask, text: str, of: bytes, identity: bytes):
    request = host.ValueRequest(json=text, identify=host.Identify(schema=of, identity=identity))
    return host.ValueResult.FromString(ask(request.SerializeToString()))


@pytest.mark.parametrize("case", VALUES.values(), ids=VALUES)
def test_shared_values(host, ask, case):
    of = schema(case["schema"]).SerializeToString()
    for text in case["valid"]:
        assert validate(host, ask, text, of) == host.ValueResult(value=text)
        assert canonicalize(host, ask, text) == host.ValueResult(value=text)
    for text in case["invalid"]:
        assert validate(host, ask, text, of).error, text


@pytest.mark.parametrize("text", [' { "b" : 1e0, "a" : [ -0, null ] } ', r'"\u00e9\/"', "1e16", "0.00001", "[ true ]"])
def test_other_spellings(host, ask, text):
    assert canonicalize(host, ask, text) == host.ValueResult(value=dumps(json.loads(text)))


@pytest.mark.parametrize(
    "text", ["", "01", "nul", '{"a":1,"a":1}', "9223372036854775808", r'"\ud800"', "[" * 101 + "]" * 101]
)
def test_no_canonical_text(host, ask, text):
    assert canonicalize(host, ask, text).error


@pytest.mark.parametrize("group", ["valid", "empty", "nul", "invalid"])
def test_shared_identities(host, ask, group):
    for case in IDENTITIES[group]:
        of = schema(IDENTITIES["schemas"][case["schema"]]).SerializeToString()
        identity = Identity(fields=case["fields"]).SerializeToString()
        result = identify(host, ask, case.get("target", "null"), of, identity)
        if group == "valid":
            assert result == host.ValueResult(value=case["key"])
        else:
            error = {"empty": "a key cannot be empty", "nul": "a key cannot contain NUL"}.get(group, "an identity")
            assert error in result.error, case


def test_checks_need_canonical_text(host, ask):
    assert validate(host, ask, ' "a"', TEXT).error == "expected canonical JSON"
    assert identify(host, ask, ' "a"', TEXT, b"").error == "expected canonical JSON"


def test_malformed_requests(host, ask):
    plain = host.ValueRequest(json="1", canonicalize=host.Canonicalize()).SerializeToString()
    unknown = b"\x7a\x00"
    # No operation, then a truncated field, an unknown field and text that is not UTF-8.
    for bad in (b"", b"\x0a\x011", b"\x0a\x051", plain + unknown, b"\x0a\x01\xff\x12\x00"):
        assert host.ValueResult.FromString(ask(bad)).error, bad
    for of in (b"", b"\xff", TEXT + unknown):
        assert validate(host, ask, '"a"', of).error, of
        assert identify(host, ask, '"a"', of, b"").error, of
    for identity in (b"\xff", unknown):
        assert "identity" in identify(host, ask, '"a"', TEXT, identity).error, identity
