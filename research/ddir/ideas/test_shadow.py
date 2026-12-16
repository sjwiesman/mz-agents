from .queue_policy import Order
from .shadow import Cut, Evidence


def test_explain_decision_without_using_current_balance():
    record = Cut(
        5,
        100,
        tuple(
            Evidence(Order(k, 1, 1, n, 8), True if k != "D" else None)
            for k, n in zip("ABCD", [80, 40, 20, 10], strict=True)
        ),
    )
    plans, missing = record.compare()
    assert plans["strict"][2] == 20 and plans["first_fit"][2] == 0
    assert record.explain("B") == {"at": 5, "winners": ("A",), "free": 20, "required": 40}
    assert missing[0].key == "D" and record.explain("D") == "unknown"
