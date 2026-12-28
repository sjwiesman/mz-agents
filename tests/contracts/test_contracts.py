import json
import subprocess
import sys
from collections.abc import Callable
from typing import Any

import pytest
from google.protobuf.json_format import ParseDict

from mz_workflows_contracts import (
    ContractError,
    check_application,
    check_identity,
    check_rules,
    check_schema,
    decode,
    decode_application,
    digest,
    dumps,
    encode,
    encode_application,
    identify,
    loads,
)
from mz_workflows_contracts.application import Names, tracked_views
from mz_workflows_contracts.application_pb2 import Application
from mz_workflows_contracts.rules_pb2 import Rules
from mz_workflows_contracts.schema_pb2 import Identity, Schema
from tests.contracts.vectors import OUT, application, fixture, vectors

VALUES = fixture("values")
IDENTITIES = fixture("identities")
RULES = fixture("rules")


def schema(data: Any) -> Schema:
    return ParseDict(data, Schema())


def test_generated_vectors():
    assert vectors() == OUT.read_text(encoding="utf-8")
    ids = json.loads(vectors())["values"]
    assert len(set(ids.values())) == len(ids)


def test_imports_nothing_from_an_sdk():
    code = (
        "import sys, mz_workflows_contracts\n"
        "print(sorted({name.partition('.')[0] for name in sys.modules} & {'mz_workflows', 'pydantic'}))"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "[]"


@pytest.mark.parametrize("case", VALUES.values(), ids=VALUES)
def test_values(case):
    of = Schema.FromString(schema(case["schema"]).SerializeToString())
    check_schema(of)
    for text in case["valid"]:
        assert encode(of, decode(of, text)) == text
    for text in case["invalid"]:
        with pytest.raises(ContractError):
            decode(of, text)
            pytest.fail(f"accepted {text}")


def test_plain_values():
    assert dumps({"b": 1, "a": [1.0, None]}) == '{"a":[1.0,null],"b":1}'
    assert digest("a", 1) != digest("b", 1)
    for bad in (object(), (1,), {1: 2}, {"a": {2}}, "\ud800", float("nan"), 2**63):
        with pytest.raises(ContractError):
            dumps(bad)
    deepest = "[" * 100 + "]" * 100
    assert dumps(loads(deepest)) == deepest
    for depth in (101, 100_000):
        with pytest.raises(ContractError):
            loads("[" * depth + "]" * depth)


TEXT = {"text": {}}


@pytest.mark.parametrize(
    ("data", "error"),
    [
        ({}, "needs a kind"),
        ({"root": {"scalar": "SCALAR_UNSPECIFIED"}}, "unknown scalar"),
        ({"root": {"ref": "A"}}, "unknown definition"),
        ({"root": TEXT, "definitions": [{"name": "A", "type": {"ref": "A"}}]}, "refers to itself"),
        (
            {
                "root": {"ref": "A"},
                "definitions": [{"name": "A", "type": {"union": {"options": [TEXT, {"ref": "A"}]}}}],
            },
            "refers to itself",
        ),
        ({"root": TEXT, "definitions": [{"name": "B", "type": TEXT}, {"name": "A", "type": TEXT}]}, "sorted"),
        ({"root": {"integer": {"minimum": 2, "maximum": 1}}}, "no integer"),
        ({"root": {"text": {"min_length": 2, "max_length": 1}}}, "no length"),
        ({"root": {"literal": {}}}, "scalar values"),
        ({"root": {"literal": {"values": ["[]"]}}}, "scalar values"),
        ({"root": {"literal": {"values": ["paid"]}}}, "invalid JSON"),
        ({"root": {"map": {"key": {"integer": {}}, "value": TEXT}}}, "keys are text"),
        ({"root": {"list": {}}}, "needs a kind"),
        ({"root": {"union": {"options": [TEXT]}}}, "two options"),
        ({"root": {"record": {"fields": [{"name": "a", "type": TEXT}, {"name": "a", "type": TEXT}]}}}, "unique"),
    ],
)
def test_invalid_schemas(data, error):
    with pytest.raises(ContractError, match=error):
        check_schema(schema(data))


def test_identities():
    schemas = {name: schema(data) for name, data in IDENTITIES["schemas"].items()}
    for of in schemas.values():
        check_schema(of)
    for case in IDENTITIES["valid"] + IDENTITIES["empty"] + IDENTITIES["nul"]:
        of, identity = schemas[case["schema"]], Identity(fields=case["fields"])
        check_identity(identity, of)
        target = decode(of, case["target"])
        if "key" in case:
            assert identify(identity, target) == case["key"]
        else:
            with pytest.raises(ContractError, match=r"empty|NUL"):
                identify(identity, target)
    for case in IDENTITIES["invalid"]:
        with pytest.raises(ContractError):
            check_identity(Identity(fields=case["fields"]), schemas[case["schema"]])
            pytest.fail(f"accepted {case}")


def test_application_round_trip():
    app = application()
    raw = encode_application(app)
    assert decode_application(raw) == app
    # An unknown field, a repeated scalar field and a truncated message.
    for bad in (raw + b"\xfa\x01\x00", raw + b"\x08\x01", raw[:-1]):
        with pytest.raises(ContractError):
            decode_application(bad)


def named(items: Any, name: str) -> Any:
    return next(item for item in items if item.name == name)


def change(kind: str, name: str, path: str, value: Any) -> Callable[[Application], None]:
    """Set one field of a declaration."""

    def apply(app: Application):
        target = named(getattr(app, kind), name)
        *parents, field = path.split(".")
        for parent in parents:
            target = getattr(target, parent)
        if isinstance(value, list):
            del getattr(target, field)[:]
            getattr(target, field).extend(value)
        else:
            setattr(target, field, value)

    return apply


def clear(kind: str, name: str, field: str) -> Callable[[Application], None]:
    return lambda app: named(getattr(app, kind), name).ClearField(field)


def invalid_applications() -> list[tuple[Callable[[Application], object], str]]:
    """The same registration mistakes exercise the runtime contract and both embedded targets."""
    return [
        (lambda app: setattr(app, "version", 2), "version"),
        (lambda app: setattr(app, "build", ""), "build"),
        (lambda app: app.views.add(name="app.accounts"), "sorted"),
        (change("views", "app.accounts", "name", "accounts"), "schema.relation"),
        (change("views", "app.orders", "readiness", "app.\0"), "schema.relation"),
        (change("views", "app.accounts", "key_column", ""), "key column"),
        (change("views", "app.accounts", "live_fields", ["other"]), "unknown live fields"),
        (change("views", "app.orders", "live_fields", ["sku"]), "expected type integer"),
        (change("views", "app.orders", "readiness", "loaded"), "schema.relation"),
        (change("observables", "model", "name", "model/1"), "invalid name"),
        (change("observables", "model", "name", "model\0"), "invalid name"),
        (change("observables", "model", "version", ""), "version"),
        (change("observables", "model", "timeout_ms", 0), "from 1"),
        (change("observables", "model", "rules.wait", True), "always waits"),
        (change("observables", "available", "ttl_ms", 0), "TTL"),
        (clear("actions", "charge", "identity"), "identity"),
        (clear("actions", "charge", "provider"), "needs a kind"),
        (change("actions", "charge", "identity.fields", ["other"]), "needs text or an integer"),
        (change("actions", "charge", "provider.undo", False), "can be reversed"),
        (change("actions", "purchase", "provider.undo", True), "commit-only"),
        (change("actions", "purchase", "identity.fields", ["order"]), "same target and identity"),
        (change("actions", "reserve", "allocation.applied_by", "missing"), "needs a provider"),
        (change("actions", "charge$compensate", "identity.fields", ["target"]), "operation"),
        (lambda app: named(app.actions, "reserve").allocation.ClearField("rules"), "needs rules"),
        (change("pools", "credit", "live.field", "other"), "unknown live fields"),
        (change("pools", "credit", "live.fixed", 1), "limit or price"),
        (change("pools", "gpus", "window_ms", 1), "reusable or has a window"),
        (change("pools", "stock", "window_ms", 1), "no window"),
        (change("pools", "stock", "sampled_by", "model"), "TTL"),
        (change("pools", "tokens", "fixed", -1), "from 0"),
        (clear("pools", "tokens", "fixed"), "supply"),
        (change("counters", "bought", "name", "credit"), "both a pool and a counter"),
        (change("functions", "admit", "observes", ["model"]), "only read"),
        (change("functions", "admit", "outputs", ["fulfill"]), "only read"),
        (change("functions", "fulfill", "outputs", ["quote"]), "unknown outputs"),
        (change("functions", "fulfill", "calls", ["admit"]), "unknown calls"),
        (change("functions", "fulfill", "maintain", ["purchase"]), "undo handler"),
        (change("functions", "quote", "commit", ["charge"]), "list the actions"),
        (change("functions", "quote", "settings", '{"b":1,"a":2}'), "canonical"),
        (change("functions", "screen", "decision.page.limit", 0), "from 1"),
        (change("functions", "screen", "decision.page.items", "id"), "expected type list"),
        (change("functions", "screen", "decision.page.key", "units"), "expected type text"),
        (change("functions", "screen", "decision.rules.wait", True), "no rules"),
        (change("functions", "sell", "workflow.over", "app.missing"), "unknown driver"),
        (clear("functions", "sell", "workflow"), "needs a kind"),
        (change("functions", "fulfill", "outputs", ["admit", "sell"]), "fulfill: .* direct views .* in fulfill"),
        (change("functions", "quote", "outputs", ["sell"]), "fulfill: .* direct views .* in quote"),
        (change("observables", "model", "ttl_ms", 5), "fulfill: .* expiring observations, including in quote"),
    ]


@pytest.mark.parametrize(("edit", "error"), invalid_applications())
def test_invalid_applications(edit, error):
    app = application()
    edit(app)
    with pytest.raises(ContractError, match=error):
        check_application(app)


def test_tracked_views():
    app = application()
    assert tracked_views(Names.of(app)) == {"app.accounts", "app.batches", "app.orders"}
    named(app.functions, "quote").views.append("app.limits")
    # A workflow without an allocation can read any result.
    named(app.functions, "sell").outputs.append("fulfill")
    check_application(app)
    assert tracked_views(Names.of(app)) == {"app.accounts", "app.batches", "app.limits", "app.orders"}


def test_names_the_engine_can_address():
    app = application()
    view = named(app.views, "app.accounts")
    view.row.root.record.fields[0].name = view.live_fields[0] = "limit.cents"
    with pytest.raises(ContractError, match="cannot contain a dot"):
        check_application(app)


def test_one_inverse_for_each_action():
    app = application()
    other = named(app.actions, "charge$compensate")
    app.actions.add().CopyFrom(other)
    app.actions[-1].name = "undo"
    with pytest.raises(ContractError, match="only one inverse"):
        check_application(app)


@pytest.mark.parametrize("data", RULES["valid"].values(), ids=RULES["valid"])
def test_rules_round_trip(data):
    rules = ParseDict(data, Rules())
    received = Rules.FromString(rules.SerializeToString())
    assert received == rules
    check_rules(received, application())


@pytest.mark.parametrize("case", RULES["invalid"], ids=lambda case: case["error"])
def test_invalid_rules(case):
    rules = Rules.FromString(ParseDict({"rules": [case["rule"]]}, Rules()).SerializeToString())
    with pytest.raises(ContractError, match=case["error"]):
        check_rules(rules, application())


def test_rule_bounds():
    app = application()
    add = {"add": {"counter": "bought", "key": "a", "units": {"constant": 1}}}
    check_rules(ParseDict({"rules": [add] * 1_000}, Rules()), app)
    with pytest.raises(ContractError, match="at most 1000 rules"):
        check_rules(ParseDict({"rules": [add] * 1_001}, Rules()), app)
    penalized = {"check": {"on_failure": "REFUSE", "otherwise": [add["add"]] * 1_000}}
    with pytest.raises(ContractError, match="counting each otherwise"):
        check_rules(ParseDict({"rules": [penalized]}, Rules()), app)
    terms = [{"times": 1, "count": {"name": "bought", "key": str(i)}} for i in range(101)]
    check = {"check": {"on_failure": "WAIT", "amount": {"terms": terms}}}
    with pytest.raises(ContractError, match="at most 100 terms"):
        check_rules(ParseDict({"rules": [check]}, Rules()), app)
