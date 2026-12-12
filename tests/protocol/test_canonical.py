import hashlib
from decimal import Decimal

import pytest

from mz_workflows.protocol.canonical import EncodingError, canonical, identity_hash


@pytest.mark.parametrize(
    "value, expected",
    [
        # Number serialization vectors from RFC 8785 appendix B and ES Number::toString.
        (0.0, "0"),
        (-0.0, "0"),
        (1.0, "1"),
        (4.5, "4.5"),
        (0.002, "0.002"),
        (0.000001, "0.000001"),
        (1e-7, "1e-7"),
        (1.5e-7, "1.5e-7"),
        (333333333.3333333, "333333333.3333333"),
        (1e21, "1e+21"),
        (1e23, "1e+23"),
        (1e30, "1e+30"),
        (123456789012345680000.0, "123456789012345680000"),
        (9007199254740992.0, "9007199254740992"),
        (295147905179352830000.0, "295147905179352830000"),
        (-5e-324, "-5e-324"),
        (1.7976931348623157e308, "1.7976931348623157e+308"),
    ],
)
def test_numbers(value: float, expected: str) -> None:
    assert canonical(value) == expected


def test_structure_and_sorting() -> None:
    assert canonical({"b": [1, True, None], "a": "x"}) == '{"a":"x","b":[1,true,null]}'
    # UTF-8 byte order: U+FB33 (EF AC B3) sorts before U+1F600 (F0 9F 98 80).
    assert canonical({"\U0001f600": 2, "\ufb33": 1}) == '{"\ufb33":1,"\U0001f600":2}'


def test_string_escapes() -> None:
    assert canonical('a"b\\c\n\u0001\u007f€') == '"a\\"b\\\\c\\n\\u0001\u007f€"'


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), Decimal("NaN"), {1: "x"}, {1, 2}])
def test_rejects(bad: object) -> None:
    with pytest.raises(EncodingError):
        canonical(bad)


@pytest.mark.parametrize(
    "value, expected",
    [
        (2**53 + 1, "9007199254740993"),
        (10**21, "1000000000000000000000"),
        (Decimal("0.10000000000000000001"), "0.10000000000000000001"),
        (Decimal("3.00"), "3"),
    ],
)
def test_numbers_are_exact(value: object, expected: str) -> None:
    assert canonical(value) == expected


@pytest.mark.parametrize(
    "tag, doc, encoding",
    [
        ("call", {}, b"A\x03S\x04callI+\x012O\x00"),
        (
            "effect",
            {"b": [1.5, None], "a": "\u00e9"},
            b"A\x03S\x06effectI+\x012O\x02\x01aS\x02\xc3\xa9\x01bA\x02D+\x0215\x01N",
        ),
    ],
)
def test_identity_hash_is_sha256_of_the_tagged_encoding(tag: str, doc: object, encoding: bytes) -> None:
    """An oracle independent of encode(): the encoding is written by hand."""
    assert identity_hash(tag, doc) == hashlib.sha256(b"mzid" + encoding).hexdigest()[:32]
