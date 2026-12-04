"""Entitlements, live: a subscription that changes plan, pauses and resumes, and a
recall that holds orders until it is lifted.

    python -m examples.workflows.entitlements.demo [--keep]
"""

from __future__ import annotations

from examples.harness import Demo, main, running_demo
from examples.workflows.entitlements import app

SETUP = """
CREATE SCHEMA billing;
CREATE SCHEMA warehouse;
CREATE SCHEMA quality;
CREATE TABLE billing.subscriptions (sub_id text, user_id text, plan text, status text);
CREATE TABLE warehouse.orders (order_id text, sku text, shipped bool);
CREATE TABLE quality.recalls (recall_id text, sku text, active bool);
CREATE VIEW quality.recalled_orders AS
    SELECT o.order_id, o.sku, min(r.recall_id) AS recall_id
    FROM warehouse.orders o JOIN quality.recalls r ON r.sku = o.sku
    WHERE r.active AND NOT o.shipped
    GROUP BY o.order_id, o.sku;
"""


def sent(action: str, **match: object) -> list[dict]:
    return [a for name, a in app.SENT if name == action and all(a[k] == v for k, v in match.items())]


def access(sub_id: str) -> list[tuple[str, str]]:
    """What the access service was asked for `sub_id`, in order: (action, plan)."""
    return [(name, a["plan"]) for name, a in app.SENT if name.startswith("access.") and a["sub_id"] == sub_id]


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    app.SENT.clear()
    async with running_demo("entitlements", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale) as demo:
        await subscription_story(demo)
        await recall_story(demo)


async def access_is(demo: Demo, sub_id: str, expected: list[tuple[str, str]], what: str) -> None:
    await demo.until(lambda: len(access(sub_id)) >= len(expected), what)
    assert access(sub_id) == expected, access(sub_id)


async def subscription_story(demo: Demo) -> None:
    demo.say("\nAnn subscribes to the basic plan")
    demo.sql("INSERT INTO billing.subscriptions VALUES ('sub-1', 'ann', 'basic', 'active')")
    await access_is(demo, "sub-1", [("access.grant", "basic")], "the grant")
    await demo.until(lambda: sent("email.welcome", sub_id="sub-1"), "the welcome email")
    demo.say("   access granted; welcome email sent")

    demo.sql("UPDATE billing.subscriptions SET plan = 'pro' WHERE sub_id = 'sub-1'")
    await access_is(demo, "sub-1", [("access.grant", "basic"), ("access.change_plan", "pro")], "the plan change")
    demo.say("   she upgrades to pro: the grant is changed in place (update=change_plan), not revoked and granted")

    demo.sql("UPDATE billing.subscriptions SET status = 'paused' WHERE sub_id = 'sub-1'")
    await access_is(
        demo,
        "sub-1",
        [("access.grant", "basic"), ("access.change_plan", "pro"), ("access.revoke", "pro")],
        "the revoke",
    )
    demo.say("   she pauses: the run declares no grant, so access is revoked (undo=revoke)")

    demo.sql("UPDATE billing.subscriptions SET status = 'active' WHERE sub_id = 'sub-1'")
    await access_is(
        demo,
        "sub-1",
        [("access.grant", "basic"), ("access.change_plan", "pro"), ("access.revoke", "pro"), ("access.grant", "pro")],
        "the grant again",
    )
    await demo.until(lambda: demo.client.outcome("subscription", "sub-1") == "granted pro", "the outcome")
    assert len(sent("email.welcome", sub_id="sub-1")) == 1
    demo.say("   she resumes: the grant is declared again, so pro access is granted again")
    demo.say("   the welcome email was committed, so it went out once in all of this")


async def recall_story(demo: Demo) -> None:
    demo.say("\nThree open orders: two of SKU kettle-2, one of SKU toaster-1")
    demo.sql(
        "INSERT INTO warehouse.orders VALUES ('o-1', 'kettle-2', false), ('o-2', 'kettle-2', false), "
        "('o-3', 'toaster-1', false), ('o-4', 'kettle-2', true)"
    )
    demo.sql("INSERT INTO quality.recalls VALUES ('R-7', 'kettle-2', true)")
    demo.say("   quality recalls kettle-2")
    await demo.until(lambda: len(sent("warehouse.hold")) == 2, "the holds")
    held = sorted(a["order_id"] for a in sent("warehouse.hold"))
    assert held == ["o-1", "o-2"], held
    demo.say(f"   the open kettle orders are held: {held} (o-4 already shipped, o-3 is a toaster)")

    demo.sql("UPDATE quality.recalls SET active = false WHERE recall_id = 'R-7'")
    demo.say("   the recall is lifted...")
    await demo.until(lambda: len(sent("warehouse.release")) == 2, "the releases")
    released = sorted(a["order_id"] for a in sent("warehouse.release"))
    assert released == ["o-1", "o-2"] and len(sent("warehouse.hold")) == 2, released
    demo.say("   ...the orders left the recalled view, their cases ended, and every hold was released")


if __name__ == "__main__":
    main(run)
