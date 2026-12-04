import hashlib
from decimal import Decimal

import pytest

from mz_workflows.protocol.canonical import CanonicalizationError, canonical, identity_hash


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
    # UTF-16 code unit order: U+1F600 (surrogate D83D) sorts before U+FB33.
    assert canonical({"דּ": 1, "\U0001f600": 2}) == '{"\U0001f600":2,"דּ":1}'


def test_string_escapes() -> None:
    assert canonical('a"b\\c\n\u0001\u007f€') == '"a\\"b\\\\c\\n\\u0001\u007f€"'


@pytest.mark.parametrize(
    "bad", [Decimal("0.10000000000000000001"), float("nan"), float("inf"), 2**53 + 1, {1: "x"}, {1, 2}]
)
def test_rejects(bad: object) -> None:
    with pytest.raises(CanonicalizationError):
        canonical(bad)


@pytest.mark.parametrize(
    "tag, doc, jcs",
    [
        ("call", {}, '["call",1,{}]'),
        ("effect", {}, '["effect",1,{}]'),
        ("effect", {"b": [1.5, None], "a": "\u00e9"}, '["effect",1,{"a":"\u00e9","b":[1.5,null]}]'),
    ],
)
def test_identity_hash_is_sha256_of_tagged_jcs(tag: str, doc: object, jcs: str) -> None:
    """An oracle independent of canonical(): the JCS text is written by hand."""
    assert identity_hash(tag, doc) == hashlib.sha256(jcs.encode()).hexdigest()[:32]
