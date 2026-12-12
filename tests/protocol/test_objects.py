"""The object encoding: one encoding per JSON value, numbers compared exactly, and content IDs."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given, strategies as st

from mz_workflows.protocol.objects import EncodingError, Ref, encode, object_id

numbers = st.one_of(
    st.integers(),
    st.floats(allow_nan=False, allow_infinity=False),
    st.decimals(allow_nan=False, allow_infinity=False),
)
json_values = st.recursive(
    st.one_of(st.none(), st.booleans(), numbers, st.text()),
    lambda inner: st.one_of(st.lists(inner, max_size=4), st.dictionaries(st.text(max_size=4), inner, max_size=4)),
    max_leaves=12,
)


def _exact(value: Any) -> Any:
    """`value` with every number as an exact Decimal and every bool tagged, which is what equality of
    encodings means: Python counts `True == 1`, JSON does not."""
    if isinstance(value, bool):
        return ("bool", value)
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, int | float | Decimal):
        d = Decimal(repr(value)) if isinstance(value, float) else Decimal(value)
        return d.normalize() if d else Decimal(0)
    if isinstance(value, dict):
        return {k: _exact(v) for k, v in value.items()}
    return [_exact(v) for v in value]


@given(json_values, json_values)
def test_two_values_share_an_encoding_exactly_when_they_are_equal(a: Any, b: Any) -> None:
    assert (encode(a) == encode(b)) == (_exact(a) == _exact(b))


@pytest.mark.parametrize(
    "same",
    [
        (3, 3.0, Decimal("3.00"), Decimal("3E0")),
        (0, -0.0, Decimal("-0.000")),
        (Decimal("1.50"), 1.5, Decimal("15E-1")),
        (2**70, Decimal(2**70)),
        ({"b": 1, "a": [True, None]}, {"a": [True, None], "b": 1}),
    ],
)
def test_equal_values_have_one_id(same: tuple) -> None:
    assert len({object_id(v) for v in same}) == 1


@pytest.mark.parametrize(
    "a, b",
    [
        (1, "1"),
        (True, 1),
        (None, False),
        ([], {}),
        (0.1, Decimal("0.1000000000000000055511151231257827")),
        (2**53 + 1, float(2**53 + 1)),
        (["a", "b"], ["ab"]),
        ({"a": 1}, [["a", 1]]),
        (Ref("0" * 64), "0" * 64),
    ],
)
def test_different_values_have_different_ids(a: Any, b: Any) -> None:
    assert object_id(a) != object_id(b)


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), Decimal("NaN"), {1: "x"}, {"s"}, b"x", "\ud800"])
def test_a_value_that_is_not_json_has_no_encoding(bad: Any) -> None:
    with pytest.raises(EncodingError):
        encode(bad)


def test_an_object_id_is_64_hex_digits_and_names_a_ref() -> None:
    oid = object_id({"x": 1})
    assert len(oid) == 64 and Ref(oid).oid == oid
    with pytest.raises(ValueError):
        Ref("XYZ")
