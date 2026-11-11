"""The implementation reproduces docs/conformance/vectors.json, and the vectors
agree with docs/keys.abnf."""

from __future__ import annotations

import json

import pytest

from mz_agents.protocol.canonical import CanonicalizationError, canonical, identity_hash
from mz_agents.protocol.identity import (
    approval_fingerprint,
    each_chain,
    each_seed,
    call_fingerprint,
    effect_id,
    effect_key,
    keyed_call_fingerprint,
    step_args_hash,
)
from mz_agents.protocol.keys import InvalidKey, escape, parse_key, unescape
from mz_agents.protocol.models import ModelCallRequest, ToolCallRequest
from mz_agents.protocol.keys import row_id_text
from tests.protocol import vectors as builder
from tests.protocol.abnf import matches

V = json.loads(builder.OUT.read_text())


def test_vectors_file_is_current() -> None:
    """Adding a vector means rebuilding the file; changing an output means an
    identity changed, which is a protocol change."""
    assert builder.OUT.read_text() == builder.render(), "run: uv run python -m tests.protocol.vectors"


@pytest.mark.parametrize("v", V["canonical_json"], ids=lambda v: v["canonical"][:40])
def test_canonical_json(v: dict) -> None:
    assert canonical(v["value"]) == v["canonical"]
    # JCS numbers are doubles: a large one may render without a fraction or
    # exponent ("123456789012345680000"), which parses as an integer.
    parsed = json.loads(v["canonical"], parse_int=float if isinstance(v["value"], float) else int)
    assert parsed == v["value"]


@pytest.mark.parametrize("v", V["not_canonical"], ids=lambda v: v["description"])
def test_not_canonical(v: dict) -> None:
    with pytest.raises(CanonicalizationError):
        canonical(json.loads(v["json"]))


@pytest.mark.parametrize("v", V["identity_hash"], ids=lambda v: v["hash"])
def test_identity_hash(v: dict) -> None:
    assert identity_hash(v["tag"], v["doc"]) == v["hash"]


@pytest.mark.parametrize("v", V["model_call_fingerprint"] + V["tool_call_fingerprint"], ids=lambda v: v["fingerprint"])
def test_call_fingerprints(v: dict) -> None:
    model = ModelCallRequest if v["request"]["kind"] == "model" else ToolCallRequest
    assert call_fingerprint(v["workflow"], v["case"], model.model_validate(v["request"]), v["scope"]) == v["fingerprint"]


def test_fresh_for_is_not_identity() -> None:
    tools = V["tool_call_fingerprint"]
    assert tools[0]["fingerprint"] == tools[1]["fingerprint"] != tools[2]["fingerprint"]


@pytest.mark.parametrize("v", V["keyed_call_fingerprint"], ids=lambda v: v["fingerprint"])
def test_keyed_call_fingerprints(v: dict) -> None:
    assert keyed_call_fingerprint(v["workflow"], v["case"], v["key"], v["scope"]) == v["fingerprint"]


@pytest.mark.parametrize("v", V["step_args_hash"], ids=lambda v: v["hash"])
def test_step_args_hashes(v: dict) -> None:
    assert step_args_hash(v["args"]) == v["hash"]


@pytest.mark.parametrize("v", V["each_chain"], ids=lambda v: v["seed"])
def test_each_chains(v: dict) -> None:
    chain = each_seed(v["input"], v["init"])
    assert chain == v["seed"]
    for item, want in zip(v["items"], v["chains"], strict=True):
        chain = each_chain(chain, item)
        assert chain == want


def test_a_scope_changes_identity() -> None:
    calls = V["model_call_fingerprint"]
    assert len({c["fingerprint"] for c in calls if c["case"] == "case-3" and c["request"]["salt"] is None}) == 3


@pytest.mark.parametrize("v", V["approval_fingerprint"], ids=lambda v: v["fingerprint"])
def test_approval_fingerprints(v: dict) -> None:
    got = approval_fingerprint(v["workflow"], v["case"], v["name"], v["material"], v["scope"])
    assert got == v["fingerprint"]


@pytest.mark.parametrize("v", V["effect"], ids=lambda v: v["effect_id"])
def test_effects(v: dict) -> None:
    key = effect_key(v["key_fields"], v["args"], v["compensates"])
    assert key == v["key"]
    assert effect_id(v["action"], key, v["args"], v["issue"]) == v["effect_id"]
    assert matches("fingerprint", v["effect_id"])


@pytest.mark.parametrize("v", V["keys"], ids=lambda v: v["key"])
def test_keys_build_parse_and_match_the_grammar(v: dict) -> None:
    builder_fn = builder.BUILDERS[v["kind"]]
    assert builder_fn(*v["components"]) == v["key"]
    assert matches("key", v["key"])
    expected = ["_" if c is None else c for c in v["components"]]
    assert list(parse_key(v["key"]).components) == expected


@pytest.mark.parametrize("key", V["invalid_keys"], ids=repr)
def test_invalid_keys_fail_the_grammar(key: str) -> None:
    assert not matches("key", key)


def test_parse_key_rejects_every_invalid_key() -> None:
    """Review P1: parse_key accepts exactly what the grammar accepts."""
    accepted = []
    for key in V["invalid_keys"]:
        try:
            parse_key(key)
            accepted.append(key)
        except InvalidKey:
            pass
    assert accepted == []


@pytest.mark.parametrize("v", V["row_id_text"], ids=lambda v: v["text"])
def test_row_id_text(v: dict) -> None:
    assert row_id_text(v["json"]) == v["text"]


def test_escape_vector_round_trips() -> None:
    (row,) = [v for v in V["keys"] if v["kind"] == "row" and "%" in v["key"]]
    assert unescape(row["key"].split("/")[1]) == "o/3|x%y"


def test_escape_matches_sql_expression() -> None:
    # replace(replace(replace(x, '%', '%25'), '/', '%2F'), '|', '%7C')
    assert escape("a%/|") == "a%25%2F%7C"
