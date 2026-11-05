import pytest

from mz_agents.protocol.keys import (
    InvalidKey,
    child_result_key,
    escape,
    parse_key,
    race_key,
    result_key,
    row_key,
    unescape,
)


@pytest.mark.parametrize("raw", ["plain", "a/b", "a|b", "100%", "%2F", "%25/|%7C", ""])
def test_escape_round_trips(raw: str) -> None:
    assert unescape(escape(raw)) == raw
    assert "/" not in escape(raw) and "|" not in escape(raw)


def test_escape_matches_sql_expression() -> None:
    # replace(replace(replace(x, '%', '%25'), '/', '%2F'), '|', '%7C')
    assert escape("a%/|") == "a%25%2F%7C"


def test_row_keys() -> None:
    assert row_key("support.orders", "o/3", "total_cents") == "row:support.orders/o%2F3/total_cents"
    assert row_key("support.refund_policy", None, "auto_limit_cents") == "row:support.refund_policy/_/auto_limit_cents"
    parsed = parse_key("row:support.orders/o%2F3/total_cents")
    assert parsed.prefix == "row:" and parsed.components == ("support.orders", "o/3", "total_cents")


def test_result_case_prefix_wins() -> None:
    assert parse_key(child_result_key("fraud_review", "c-1")).prefix == "result:case:"
    assert parse_key(result_key("0" * 32)).prefix == "result:"


def test_race_key_has_step() -> None:
    assert parse_key(race_key("wf", "case/1", "resolve", "refund")).components == ("wf", "case/1", "resolve", "refund")


@pytest.mark.parametrize("bad", ["nope:x", "row:a/b", "row:a//c", "output:a/b", "result:"])
def test_rejects(bad: str) -> None:
    with pytest.raises(InvalidKey):
        parse_key(bad)
