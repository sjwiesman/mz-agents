"""The runtime works from an artifact alone. No app, user type or SDK is behind these declarations."""

from unittest.mock import Mock

import pytest
from google.protobuf.json_format import ParseDict

from mz_workflows_contracts import ContractError, application_id, digest, encode_application
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_contracts.schema_pb2 import Schema
from mz_workflows_runtime.codec import Update, checked
from mz_workflows_runtime.deployment import install
from mz_workflows_runtime.evidence import Policy, final_values
from mz_workflows_runtime.install import adapter
from mz_workflows_runtime.providers import finding
from mz_workflows_runtime.registration import registration
from mz_workflows_runtime.registry import load
from mz_workflows_runtime.values import from_sql
from tests.contracts.test_contracts import named
from tests.contracts.vectors import application


def deployed():
    return load(encode_application(application()))


def test_load():
    raw = encode_application(application())
    found = load(raw)
    assert found.fingerprint == application_id(raw)
    assert found.tracked == {"app.accounts", "app.batches", "app.orders"}
    assert found.inverses == {"charge": "charge$compensate"}
    assert [name for name, action in found.actions.items() if found.local(action)] == ["reserve"]
    with pytest.raises(ContractError):
        load(raw[:-1])


def test_load_does_not_trust_the_sdk_to_check_the_graph():
    app = application()
    named(app.observables, "model").ttl_ms = 5
    with pytest.raises(ContractError, match="expiring"):
        load(app.SerializeToString(deterministic=True))


# A provider can take longer than the code of a workflow, and gets some time to reply.
LEASES = dict.fromkeys(["", "available", "charge", "charge$compensate", "purchase", "reserve"], 30_000) | {
    "model": 125_000
}


def test_registration():
    rows = [change for change in registration(deployed(), 30)]
    assert sorted(rows, key=repr) == sorted(
        [
            ("bindings", Update("app.orders", ("admit", "@admit"))),
            ("bindings", Update("app.orders", ("fulfill", "@fulfill"))),
            ("bindings", Update("app.batches", ("screen", "@screen"))),
            ("bindings", Update("app.orders", ("sell", "@sell"))),
            ("sagas", Update("sell")),
            ("local_names", Update("reserve")),
            ("inverses", Update("charge$compensate", ("charge", "null"))),
            ("lookups", Update("charge", 30_000)),
            *(("leases", Update(name, lease)) for name, lease in LEASES.items()),
            ("capabilities", Update((0, "charge"), (1, -1))),
            ("capabilities", Update((0, "charge$compensate"), (0, -1))),
            ("capabilities", Update((0, "purchase"), (0, -1))),
            ("capabilities", Update((0, "reserve"), (1, -1))),
            ("capabilities", Update((1, "available"), (0, 30_000))),
            ("capabilities", Update((1, "model"), (0, -1))),
            ("constants", Update("", 1)),
            *(
                ("code_builds", Update(name, deployed().fingerprint))
                for name in (
                    "admit",
                    "available",
                    "charge",
                    "charge$compensate",
                    "fulfill",
                    "model",
                    "purchase",
                    "quote",
                    "reserve",
                    "screen",
                    "sell",
                )
            ),
            ("active", Update((), deployed().fingerprint)),
            *(("rows", Update(("@code", name), deployed().fingerprint)) for name in deployed().functions),
            ("tracked", Update("@code")),
            ("tracked", Update("app.accounts")),
            ("tracked", Update("app.batches")),
            ("tracked", Update("app.orders")),
            ("pools", Update("app.accounts", ("limit", "credit/", "app.accounts.limit_cents/"))),
            ("pools", Update("app.limits", ("limit", "room/", "app.limits.ceiling/"))),
            ("pools", Update("app.limits", ("price", "room/", "app.limits.price/"))),
            ("live_names", Update("app.accounts", "app.accounts.limit_cents/")),
            ("live_names", Update("app.limits", "app.limits.ceiling/")),
            ("live_names", Update("app.limits", "app.limits.price/")),
            ("sample_sources", Update("stock", "available")),
            ("final_names", Update("admit")),
            ("final_names", Update("screen")),
            ("pages", Update("screen", 32)),
        ],
        key=repr,
    )


def test_adapter_reads_the_columns_of_the_schema():
    text = adapter(deployed()).as_string(None)
    assert """jsonb_build_object('id',"id",'orders',"orders")::text AS payload FROM "app"."batches\"""" in text
    assert """FROM "app"."loaded" HAVING""" in text


def test_only_an_installation_needs_a_workflow():
    app = application()
    del app.functions[:]
    raw = encode_application(app)
    assert not load(raw).functions
    conn = Mock()
    with pytest.raises(ValueError, match="expected a workflow"):
        install(conn, raw)
    conn.execute.assert_not_called()


NUMBER, INTEGER = {"scalar": "NUMBER"}, {"integer": {}}


@pytest.mark.parametrize(
    ("of", "raw", "expected"),
    [
        (NUMBER, "1", "1.0"),
        (INTEGER, "1", "1"),
        ({"scalar": "DECIMAL"}, "1.50", '"1.50"'),
        ({"scalar": "DECIMAL"}, '"1.50"', '"1.50"'),
        ({"scalar": "TIMESTAMP"}, '"2026-12-24 10:30:00+01"', '"2026-12-24T09:30:00Z"'),
        ({"scalar": "JSON"}, '[1.5, {"a": 1}]', '[1.5,{"a":1}]'),
        ({"union": {"options": [NUMBER, {"scalar": "NULL"}]}}, "1", "1.0"),
        ({"union": {"options": [NUMBER, INTEGER]}}, "1", "1"),
        ({"tuple": {"items": [NUMBER, {"text": {}}]}}, '[2, "é"]', '[2.0,"é"]'),
        ({"map": {"key": {"text": {}}, "value": NUMBER}}, '{"b": 1, "a": 2}', '{"a":2.0,"b":1.0}'),
        ({"ref": "Item"}, '{"b": 1, "a": [2]}', '{"a":[2.0],"b":1}'),
        (INTEGER, "1.5", None),
        ({"text": {}}, "7", None),
        ({"scalar": "TIMESTAMP"}, '"2026-12-24 10:30:00"', None),
        ({"ref": "Item"}, '{"b": 1}', None),
    ],
)
def test_json_that_materialize_wrote(of, raw, expected):
    fields = [{"name": "a", "type": {"list": {"item": NUMBER}}}, {"name": "b", "type": INTEGER}]
    item = {"name": "Item", "type": {"record": {"fields": fields}}}
    schema = ParseDict({"root": of, "definitions": [item]}, Schema())
    if expected is not None:
        assert from_sql(schema, raw) == expected
        return
    with pytest.raises(ContractError):
        from_sql(schema, raw)


def test_what_a_person_found_out():
    app = deployed()

    def found(name, happened, text, undo=0):
        change = finding([app], ("by_hand", Update((name, "op"), (happened, text, undo))))
        return change and change[1]

    assert found("charge", 1, '"receipt"') == Update("op", (1, '"receipt"'))
    assert found("charge", 0, "no such card") == Update("op", (0, "no such card"))
    assert found("charge", 1, "7") is None
    assert found("charge", 1, "null", undo=1) == Update("op", (1, "null"))
    assert found("charge$compensate", 1, "null") == Update("op", (1, "null"))
    assert found("charge$compensate", 1, '"receipt"') is None


def test_a_page_counts_the_records_of_the_original_row():
    app = deployed()
    screen, row = app.functions["screen"], '{"id": "b", "orders": [{"id": "x", "units": 1}, {"id": "y", "units": 2}]}'
    assert final_values(app, screen, pb.Final(result="[true,false]"), row) == ["true", "false"]
    for result, error in (("[true]", "one final value"), ("[true, false]", "invalid result"), ("[1,2]", "result")):
        with pytest.raises(ProtocolError, match=error):
            final_values(app, screen, pb.Final(result=result), row)


def test_bind_uses_the_identity_of_the_artifact():
    app = deployed()
    policy, fulfill = Policy(app, "fulfill:o"), app.functions["fulfill"]
    declared = pb.Declaration(action="purchase", kind="commit", payload='{"order":"o","sku":"a/b","units":1}')
    request = policy.bind(fulfill, declared).intent
    assert request.request.key == "o/a~1b"
    assert request.resource == digest("resource", ["purchase", "o/a~1b"])
    declared.payload = '{"order": "o", "sku": "a", "units": 1}'
    with pytest.raises(ProtocolError, match="invalid target"):
        policy.bind(fulfill, declared)
    declared.kind = "maintain"
    with pytest.raises(ProtocolError, match="lifecycle"):
        policy.bind(fulfill, declared)
    with pytest.raises(ProtocolError, match="missing rules"):
        policy.bind(fulfill, pb.Declaration(action="charge", kind="maintain", payload='{"cents":1,"order":"o"}'))


def test_record_shapes():
    shape = (str, range(2), (int, str))
    assert checked(shape, ("a", 1, (7, ""))) == ("a", 1, (7, ""))
    for bad in (None, ("a", 1), ("a", 2, (7, "")), ("a", True, (7, "")), ("a", 1, [7, ""]), (1, 1, (7, ""))):
        with pytest.raises(ValueError, match="shape"):
            checked(shape, bad)
