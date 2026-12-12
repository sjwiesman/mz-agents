"""Hypothesis properties of the protocol's encodings: canonical JSON, escaping, and
the key grammar (docs/keys.abnf)."""

from __future__ import annotations

import json
import random
from decimal import Decimal

from hypothesis import given, strategies as st

from mz_workflows.protocol import wire
from mz_workflows.protocol.canonical import canonical, identity_hash
from mz_workflows.protocol.keys import after_key, escape, input_key, parse_key, row_key, unescape
from tests.protocol.abnf import matches

SAFE_INT = 2**53 - 1

# JSON values with an exact canonical form: integers within 2**53, finite floats
# small enough to round-trip through a parser, any text, nested arrays and objects.
scalars = (
    st.none()
    | st.booleans()
    | st.integers(-SAFE_INT, SAFE_INT)
    | st.floats(allow_nan=False, allow_infinity=False, min_value=-(2.0**53 - 1), max_value=2.0**53 - 1)
    | st.text()
)
json_values = st.recursive(
    scalars,
    lambda children: st.lists(children, max_size=4) | st.dictionaries(st.text(max_size=6), children, max_size=4),
    max_leaves=20,
)

# Key components as users produce them: any text, including the escape characters.
components = st.text(alphabet=st.characters(exclude_categories=("Cs",)), min_size=1, max_size=12)


@given(json_values)
def test_canonical_json_round_trips(value: object) -> None:
    text = canonical(value)
    assert json.loads(text) == value
    assert canonical(json.loads(text)) == text


def test_canonical_json_accepts_its_own_output_at_2_pow_53() -> None:
    """Review P2: an integer is accepted when it is exactly a double."""
    assert canonical(json.loads(canonical(2.0**53))) == "9007199254740992"


@given(st.integers(-(2**80), 2**80) | st.floats(allow_nan=False, allow_infinity=False).map(int))
def test_every_integer_is_canonical_as_its_digits(n: int) -> None:
    assert canonical(n) == str(n)
    assert identity_hash("t", n) != identity_hash("t", n + 1)


@given(st.floats(allow_nan=False, allow_infinity=False))
def test_canonical_json_accepts_its_own_output_for_every_double(x: float) -> None:
    text = canonical(x)
    assert canonical(json.loads(text)) == text
    assert json.loads(text, parse_int=float) == x


@given(st.dictionaries(st.text(max_size=6), scalars, min_size=2, max_size=6), st.randoms())
def test_canonical_json_ignores_member_order(d: dict, rnd: random.Random) -> None:
    items = list(d.items())
    rnd.shuffle(items)
    assert canonical(dict(items)) == canonical(d)
    assert identity_hash("t", dict(items)) == identity_hash("t", d)


@given(st.text())
def test_escape_round_trips_and_leaves_no_separators(raw: str) -> None:
    escaped = escape(raw)
    assert unescape(escaped) == raw
    assert "/" not in escaped and "|" not in escaped


@given(components, components, components)
def test_built_keys_match_the_grammar_and_parse_back(a: str, b: str, c: str) -> None:
    for key, parts in ((row_key(a, b, c), (a, b, c)), (input_key(a, b), (a, b)), (after_key(a, b, c), (a, b, c))):
        assert matches("key", key), key
        assert parse_key(key).components == parts


# --- wire JSON ------------------------------------------------------------------------

wire_scalars = (
    st.none() | st.booleans() | st.integers() | st.text() | st.decimals(allow_nan=False, allow_infinity=False)
)
wire_values = st.recursive(
    wire_scalars,
    lambda children: st.lists(children, max_size=4) | st.dictionaries(st.text(max_size=6), children, max_size=4),
    max_leaves=20,
)


@given(wire_values)
def test_wire_round_trips_numbers_exactly(value: object) -> None:
    text = wire.dumps(value)
    assert wire.loads(text) == value
    assert wire.dumps(wire.loads(text)) == text  # digits too, not just the value: 12.50 stays 12.50


@given(st.floats(allow_nan=False, allow_infinity=False))
def test_a_float_parsed_as_decimal_hashes_like_the_float(x: float) -> None:
    """The runtime parses an SDK's float argument as a Decimal (wire.loads), and
    must recompute the same identity (verify)."""
    parsed = wire.loads(json.dumps(x))
    assert canonical(parsed) == canonical(x)
    assert identity_hash("t", {"temperature": parsed}) == identity_hash("t", {"temperature": x})


def test_a_decimal_no_double_carries_keeps_every_digit() -> None:
    exact = wire.loads("0.10000000000000000001")
    assert canonical(exact) == "0.10000000000000000001"
    assert identity_hash("t", exact) != identity_hash("t", wire.loads("0.1"))


@given(st.decimals(allow_nan=False, allow_infinity=False))
def test_equal_numbers_share_one_canonical_form(d: Decimal) -> None:
    assert canonical(d) == canonical(d.normalize()) == canonical(wire.loads(canonical(d)))
