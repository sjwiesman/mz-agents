from .queue_policy import Order, allocate


def test_idle_or_bypass_or_split():
    orders = [Order(k, 1, 0, n, 10) for k, n in zip("ABC", [80, 40, 20], strict=True)]
    for policy, expect in [
        ("strict", [("A", 80)]),
        ("first_fit", [("A", 80), ("C", 20)]),
        ("partial", [("A", 80), ("B", 20)]),
    ]:
        fills, waiting, _ = allocate(orders, 100, 1, policy=policy)
        assert [(f.key, f.units) for f in fills] == expect
        assert sum(f.units for f in fills) + sum(o.units for o in waiting) == 140


def test_age_does_not_protect_but_bypass_limit_does():
    old = Order("old", 3, 0, 30, 50)
    small = Order("new", 1, 9, 10, 50)
    rows = [old, small]
    assert allocate(rows, 30, 10, policy="first_fit", age_every=3)[0][0].key == "old"
    assert allocate(rows, 10, 10, policy="first_fit", age_every=3)[0][0].key == "new"
    rows.append(Order("sale", 4, 9, -20, 50))
    fills, _, _ = allocate(rows, 10, 10, policy="first_fit", age_every=3, protect_after=5)
    assert [f.key for f in fills] == ["sale", "old"]
