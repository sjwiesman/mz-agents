"""The data-quality story, live: a check fails and a ticket opens, the count
changes and the ticket is edited, the check passes and the ticket closes, it
fails again and a new ticket opens.

    python -m examples.workflows.data_quality.demo [--keep]
"""

from __future__ import annotations

from examples.harness import main, running_demo
from examples.workflows.data_quality import app

SETUP = """
CREATE SCHEMA shop;
CREATE SCHEMA dq;
CREATE TABLE shop.orders (order_id text, customer_id text, amount_cents int);
CREATE TABLE dq.checks (check_name text, owner text, description text);
INSERT INTO dq.checks VALUES
    ('orders_without_customer', 'data-eng', 'orders with no customer_id'),
    ('orders_with_negative_amount', 'billing', 'orders with a negative amount');
-- Each check counts the rows that break it. A check fails while its count is above zero.
CREATE VIEW dq.check_counts AS
    SELECT 'orders_without_customer' AS check_name, count(*)::int AS failing_rows
    FROM shop.orders WHERE customer_id IS NULL
    UNION ALL
    SELECT 'orders_with_negative_amount', count(*)::int FROM shop.orders WHERE amount_cents < 0;
CREATE VIEW dq.failing_checks AS
    SELECT c.check_name, c.owner, c.description, n.failing_rows
    FROM dq.checks c JOIN dq.check_counts n ON n.check_name = c.check_name
    WHERE n.failing_rows > 0;
INSERT INTO shop.orders VALUES ('o-1', 'c-1', 1200), ('o-2', 'c-2', 4500);
"""

CHECK = "orders_without_customer"


WAIT = 120.0  # A loaded machine is slow to turn the runtime's rounds.


def calls() -> list[tuple[str, str]]:
    return list(app.CALLS)


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    app.TICKETS.clear()
    app.CALLS.clear()
    async with running_demo("data_quality", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale) as demo:
        demo.say("\n1. Two orders arrive with no customer: the check fails, and a ticket opens")
        demo.sql("INSERT INTO shop.orders VALUES ('o-3', NULL, 900), ('o-4', NULL, 3100)")
        await demo.until(lambda: app.TICKETS, "the ticket", timeout=WAIT)
        assert calls() == [("open", "DQ-1")] and app.TICKETS["DQ-1"]["body"].startswith("2 rows fail")
        demo.say(f"   DQ-1 for {app.TICKETS['DQ-1']['owner']}: {app.TICKETS['DQ-1']['body']}")

        demo.say("\n2. A third arrives: the ticket is edited in place")
        demo.sql("INSERT INTO shop.orders VALUES ('o-5', NULL, 700)")
        await demo.until(lambda: len(app.CALLS) == 2, "the edit", timeout=WAIT)
        assert calls() == [("open", "DQ-1"), ("edit", "DQ-1")], calls()
        assert app.TICKETS["DQ-1"]["body"].startswith("3 rows fail") and len(app.TICKETS) == 1
        demo.say(f"   DQ-1: {app.TICKETS['DQ-1']['body']}")

        demo.say("\n3. The pipeline is fixed and backfills the customers: the check passes, and the ticket closes")
        demo.sql("UPDATE shop.orders SET customer_id = 'c-9' WHERE customer_id IS NULL")
        await demo.until(lambda: app.TICKETS["DQ-1"]["state"] == "closed", "the close", timeout=WAIT)
        assert calls()[-1] == ("close", "DQ-1")
        demo.say(f"   tracker calls: {calls()}")

        demo.say("\n4. It breaks again: a new case, and a new ticket")
        demo.sql("INSERT INTO shop.orders VALUES ('o-6', NULL, 1500)")
        await demo.until(lambda: "DQ-2" in app.TICKETS, "the new ticket", timeout=WAIT)
        assert calls()[-1] == ("open", "DQ-2") and app.TICKETS["DQ-2"]["body"].startswith("1 row fails")
        assert demo.client.stays("dq_tickets", CHECK) == [CHECK, f"{CHECK}~1"]
        demo.say(f"   DQ-2: {app.TICKETS['DQ-2']['body']}; DQ-1 stays closed")

        demo.say(f"\ntickets: {[(i, t['state']) for i, t in app.TICKETS.items()]}")


if __name__ == "__main__":
    main(run)
