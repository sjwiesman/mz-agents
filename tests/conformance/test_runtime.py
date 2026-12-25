"""Check what the runtime makes of an artifact and of the rules that a worker sends.

This needs the contracts and the runtime. It imports no SDK and no worker core.
"""

import json
import re
from collections import Counter
from pathlib import Path
from typing import Any

import pytest
from google.protobuf.json_format import ParseDict

from mz_workflows_contracts import ContractError, dumps
from mz_workflows_contracts.application_pb2 import RuleSettings
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_contracts.rules_pb2 import Rules
from mz_workflows_contracts.schema_pb2 import Schema
from mz_workflows_runtime.codec import NONE, Tagged, Update, some
from mz_workflows_runtime.deployment import load, registration
from mz_workflows_runtime.evidence import canonical
from mz_workflows_runtime.identities import Account, Rate, RuleFact
from mz_workflows_runtime.rules import (
    CALL_ENDS,
    Compiled,
    ConditionTerm,
    Ending,
    OnFailure,
    Operand,
    PostingChange,
    PostingEvent,
    PostingRule,
    Rule,
    SizeTerm,
    live,
)
from tests.conformance.runtime_rows import Rows
from tests.contracts.vectors import fixture as contract

HERE = Path(__file__).parent
ARTIFACT = contract("vectors")["application"]
DEPLOYED = load(bytes.fromhex(ARTIFACT["bytes"]))
ROWS = Rows(DEPLOYED.specification)


def fixture(name: str) -> Any:
    return json.loads((HERE / f"{name}.json").read_text(encoding="utf-8"))


POLICIES = fixture("policies")


def test_registration():
    assert DEPLOYED.fingerprint == ARTIFACT["id"]
    found = []
    for name, update in registration(DEPLOYED):
        fact = ROWS.installed(name, update)
        if "deployment" in fact:
            # Each installation draws its own.
            assert re.fullmatch("[0-9a-f]{32}", fact["deployment"]["nonce"])
            fact["deployment"]["nonce"] = "$nonce"
        found.append({"time": update.time, "diff": update.diff, "fact": fact})
    expected = fixture("registration")
    stamp = {"time": expected["time"], "diff": expected["diff"]}
    assert Counter(map(dumps, found)) == Counter(dumps({**stamp, "fact": fact}) for fact in expected["facts"])


def unordered(policy: Any) -> Any:
    """Sort the parts of a policy whose order means nothing. The conditions keep theirs."""
    if policy is None:
        return None

    def amounts(items: list[Any]) -> list[Any]:
        return [{**item, "amount": sorted(item["amount"], key=dumps)} for item in items]

    return {
        **policy,
        "conditions": amounts(policy["conditions"]),
        "sizes": sorted(amounts(policy["sizes"]), key=dumps),
        "postings": sorted(amounts(policy["postings"]), key=dumps),
    }


def compiled(kind: str, request: dict[str, Any]) -> Compiled | None:
    named = request["rules"]
    rules = ParseDict(contract("rules")["valid"][named] if isinstance(named, str) else named, Rules())
    settings = ParseDict(request["settings"], RuleSettings())
    options = {key: value for key, value in request.items() if key not in ("rules", "settings")}
    match kind:
        case "call":
            return DEPLOYED.compiler.call(rules, settings, **options)
        case "decision":
            return DEPLOYED.compiler.decision(rules, settings, **options)
        case "allocation":
            return DEPLOYED.compiler.allocation(rules, settings, **options)
    raise ValueError(f"unknown request: {kind}")


@pytest.mark.parametrize("steps", POLICIES.values(), ids=POLICIES)
def test_policies(steps):
    for number, step in enumerate(steps, 1):
        [(kind, request)] = [(key, value) for key, value in step.items() if key not in ("gives", "error")]
        assert ("gives" in step) != ("error" in step), f"step {number} needs one of gives and error"
        if "error" in step:
            with pytest.raises(ContractError) as caught:
                compiled(kind, request)
            assert {"contract": str(caught.value)} == step["error"], f"step {number}: {kind}"
            continue
        found = unordered(ROWS.policy(compiled(kind, request)))
        # Compare text, because 1, 1.0 and true are equal in Python.
        assert dumps(found) == dumps(unordered(step["gives"])), f"step {number}: {kind}"


VALUES = [
    pytest.param(case["schema"], text, text in case["valid"], id=f"{name}: {text}")
    for name, case in contract("values").items()
    for text in (*case["valid"], *case["invalid"])
]
JSON = {"root": {"scalar": "JSON"}}


@pytest.mark.parametrize(
    ("schema", "text", "valid"),
    [
        *VALUES,
        # U+FF61 is below U+1F69A by code point and by UTF-8 bytes, but above it by UTF-16 units.
        pytest.param(JSON, '{"｡":1,"🚚":2}', True, id="keys by code point"),
        pytest.param(JSON, '{"🚚":2,"｡":1}', False, id="keys by UTF-16 unit"),
    ],
)
def test_the_runtime_accepts_only_canonical_text(schema, text, valid):
    of = ParseDict(schema, Schema())
    if valid:
        assert dumps(canonical(of, text, "value")) == text
        return
    with pytest.raises(ProtocolError, match="invalid value"):
        canonical(of, text, "value")


def condition_term(operand: Tagged, *, number: int = 0, taking: Tagged = NONE) -> Tagged:
    return Rule.TESTS(ConditionTerm(number, operand, 1, OnFailure.WAIT(), taking))


GPUS = Account.POOL_USE(("gpus", "a"))
PRICELESS = Rate.PRICED_AT(RuleFact.UNIT())
UNITS = live("app.orders", "units", "a")


def posts(event: Tagged, account: Tagged = GPUS, *, rate: Tagged = PRICELESS, lasts: Tagged = NONE) -> Tagged:
    return Rule.POSTS(PostingRule(event, account, 1, rate, PostingChange.RAISES(), lasts))


FACT, BALANCE = Operand.FACT_VALUE, Operand.BALANCE
GRANT = PostingEvent.ON_GRANT()
TAKE = condition_term(BALANCE(GPUS))


@pytest.mark.parametrize(
    "row",
    [
        Tagged(3, TAKE.payload),
        Rule.SIZES(TAKE.payload),
        Rule.TESTS((*TAKE.payload, 0)),
        condition_term(Tagged(2, GPUS)),
        # An identity is a variant and never a name.
        condition_term(BALANCE("gpus/a")),
        condition_term(FACT("")),
        condition_term(BALANCE(GPUS), number=-1),
        condition_term(BALANCE(Account.POOL_USE(("other", "a")))),
        condition_term(BALANCE(Account.POOL_USE(("gpus", "")))),
        condition_term(BALANCE(Account.UNDO_USE(("bought", "a")))),
        condition_term(BALANCE(Account.COUNTER_USE(("gpus", "a")))),
        condition_term(BALANCE(GPUS), taking=some(("bought", "a"))),
        # A partition is either absent or has both parts.
        condition_term(BALANCE(GPUS), taking=some(("", ""))),
        condition_term(FACT(UNITS)),
        condition_term(FACT(RuleFact.SAMPLED_COUNT(("bought", "a")))),
        Rule.SIZES(SizeTerm(0, UNITS, 1, NONE)),
        posts(PostingEvent.ON_REFUSAL(-1)),
        posts(PostingEvent.ON_END(Ending.REVIEW_ENDED(""))),
        posts(Tagged(4)),
        posts(GRANT, Account.POOL_USE(("other", "a"))),
        posts(GRANT, rate=Rate.PRICED_AT(UNITS)),
        # A posting stays for good or for some time, and zero is neither.
        posts(GRANT, lasts=some(0)),
    ],
)
def test_a_row_outside_the_format_is_an_error(row):
    assert ROWS.policy(Compiled(0, NONE, (TAKE,)))
    with pytest.raises(ValueError, match="no place"):
        ROWS.policy(Compiled(0, NONE, (row,)))


def test_a_size_has_a_number_of_its_own():
    size = Rule.SIZES(SizeTerm(0, RuleFact.UNIT(), 1, NONE))
    with pytest.raises(ValueError, match="no place"):
        ROWS.policy(Compiled(0, NONE, (TAKE, size)))


def test_a_label_differs_from_the_end_of_a_call():
    """The format writes both as text, and the rows keep them apart."""
    label = PostingEvent.ON_END(Ending.REVIEW_ENDED("done"))
    assert CALL_ENDS[0] != label
    for event in (CALL_ENDS[0], label):
        found = ROWS.policy(Compiled(0, NONE, (posts(event),)))
        assert found and found["postings"][0]["when"] == {"ended": {"as": "done"}}


def test_a_reserve_delay_is_an_option():
    found = [ROWS.policy(Compiled(0, delay, (TAKE,))) for delay in (NONE, some(0), some(5))]
    assert [policy and policy["reserve_ms"] for policy in found] == [None, 0, 5]
    for delay in (-1, some(-1), some("5")):
        with pytest.raises(ValueError):
            ROWS.policy(Compiled(0, delay, (TAKE,)))  # ty: ignore[invalid-argument-type]


@pytest.mark.parametrize(
    ("name", "update"),
    [
        ("other", Update("a")),
        ("bindings", Update("app.orders", ("admit", "@sell"))),
        ("actions", Update("charge", 2)),
        ("observables", Update("model", some("5"))),
        ("observables", Update("model", some(0))),
        ("constants", Update(RuleFact.UNIT(), 2)),
        ("constants", Update("", 1)),
        ("pools", Update("app.orders", ("limit", "credit", "limit_cents"))),
    ],
)
def test_an_input_outside_the_format_is_an_error(name, update):
    with pytest.raises(ValueError, match="no place"):
        ROWS.installed(name, update)
