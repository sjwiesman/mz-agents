from typing import Any

import pytest
from google.protobuf.json_format import ParseDict

from mz_workflows_contracts import ContractError, check_application, check_rules
from mz_workflows_contracts.rules_pb2 import Rules
from tests.contracts.vectors import application


def named(items: Any, name: str) -> Any:
    return next(item for item in items if item.name == name)


def test_an_applied_allocation_has_no_inverse():
    app = application()
    named(app.actions, "charge$compensate").inverse.action = "reserve"
    with pytest.raises(ContractError, match="can be reversed"):
        check_application(app)
    named(app.actions, "reserve").allocation.applied_by = ""
    check_application(app)


def test_an_action_has_one_inverse():
    app = application()
    second = app.actions.add()
    second.CopyFrom(named(app.actions, "charge$compensate"))
    second.name = "undo"
    with pytest.raises(ContractError, match="only one inverse"):
        check_application(app)


def test_a_priced_pool_needs_a_limit():
    app = application()
    live = named(app.pools, "room").live
    live.field = ""
    assert live.WhichOneof("limit") == "field"
    with pytest.raises(ContractError, match="limit field cannot be empty"):
        check_application(app)
    live.fixed = 1
    check_application(app)


@pytest.mark.parametrize("name", ["units.box", "units/box", "units\0box"])
def test_live_field_names(name):
    app = application()
    view = named(app.views, "app.orders")
    named(view.row.root.record.fields, "units").name = name
    # Only live fields are part of an address.
    check_application(app)
    view.live_fields.append(name)
    with pytest.raises(ContractError, match="a live field cannot contain"):
        check_application(app)


@pytest.mark.parametrize(
    "rule",
    [
        {"check": {"amount": {"constant": 1}, "on_failure": "REFUSE"}},
        {"take": {"pool": "credit", "key": "a", "units": {"constant": 1}}},
    ],
    ids=["check", "take"],
)
def test_penalties_count_as_rules(rule):
    app = application()
    [(kind, body)] = rule.items()
    move = {"counter": "bought", "key": "a", "units": {"constant": 1}}

    def rules(*penalties: int) -> Rules:
        return ParseDict({"rules": [{kind: {**body, "otherwise": [move] * count}} for count in penalties]}, Rules())

    check_rules(rules(499, 499), app)
    with pytest.raises(ContractError, match="at most 1000 rules"):
        check_rules(rules(499, 500), app)
