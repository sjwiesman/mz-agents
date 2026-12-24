"""The runtime works from an artifact alone. No app, user type or SDK is behind these declarations."""

import subprocess
import sys
from unittest.mock import Mock

import pytest
from google.protobuf.json_format import ParseDict

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.runtime.codec import Update, checked
from mz_workflows.runtime.deployment import install, load, registration
from mz_workflows.runtime.evidence import Policy, final_values
from mz_workflows.runtime.install import adapter
from mz_workflows.runtime.providers import finding
from mz_workflows.runtime.values import from_sql
from mz_workflows_contracts import ContractError, application_id, digest, encode_application
from mz_workflows_contracts.schema_pb2 import Schema
from tests.contracts.test_contracts import named
from tests.contracts.vectors import application


def deployed(edit=lambda app: None):
    app = application()
    edit(app)
    return load(encode_application(app))


def test_imports_nothing_from_an_sdk():
    code = (
        "import sys, mz_workflows.runtime.engine, mz_workflows.runtime.maintenance\n"
        "banned = ('pydantic', 'greenlet', 'mz_workflows.sdk', 'mz_workflows.saga', 'mz_workflows.agents')\n"
        "print([name for name in sys.modules if name.startswith(banned)])"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "[]"


def test_load():
    raw = encode_application(application())
    found = load(raw)
    assert found.fingerprint == application_id(raw)
    assert found.tracked == {"app.accounts", "app.batches", "app.orders"}
    assert found.inverses == {"charge": "charge$compensate"}
    assert [name for name, action in found.actions.items() if found.local(action)] == ["reserve"]
    with pytest.raises(ContractError):
        load(raw[:-1])


@pytest.mark.parametrize(
    ("edit", "error"),
    [
        (lambda app: named(app.functions, "fulfill").outputs.append("sell"), "direct views"),
        (lambda app: setattr(named(app.observables, "model"), "ttl_ms", 5), "expiring"),
    ],
)
def test_graphs_an_allocation_cannot_depend_on(edit, error):
    with pytest.raises(ContractError, match=error):
        deployed(edit)


def test_registration():
    rows = [change for change in registration(deployed()) if change[0] != "nonce"]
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
            ("capabilities", Update((0, "charge"), (1, -1))),
            ("capabilities", Update((0, "charge$compensate"), (0, -1))),
            ("capabilities", Update((0, "purchase"), (0, -1))),
            ("capabilities", Update((0, "reserve"), (1, -1))),
            ("capabilities", Update((1, "available"), (0, 30_000))),
            ("capabilities", Update((1, "model"), (0, -1))),
            ("constants", Update("", 1)),
            ("tracked", Update("app.accounts")),
            ("tracked", Update("app.batches")),
            ("tracked", Update("app.orders")),
            ("pools", Update("app.accounts", ("limit", "credit/", "app.accounts.limit_cents/"))),
            ("pools", Update("app.limits", ("limit", "room/", "app.limits.ceiling/"))),
            ("pools", Update("app.limits", ("price", "room/", "app.limits.price/"))),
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
        change = finding(app, ("by_hand", Update((name, "op"), (happened, text, undo))))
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
