"""The AR payment sync story, live: payments land with their invoice applications,
a correction edits the posting in place, a payment keyed in error is never sent,
a reversal voids, and a closed period makes its postings final.

    python -m examples.workflows.ar_sync.demo [--keep]
"""

from __future__ import annotations

import asyncio
from typing import LiteralString

from examples.harness import Demo, main, running_demo
from examples.workflows.ar_sync import app

SETUP = """
CREATE SCHEMA mastermind;
CREATE TABLE mastermind.ar_payments (payment_number text, customer_id text, amount_cents int, currency text,
                                     paid_on date, period text, status text);
CREATE TABLE mastermind.ar_applications (payment_number text, invoice text, amount_cents int);
CREATE TABLE mastermind.ar_periods (period text, closed bool);
CREATE VIEW mastermind.pull_ar_payments AS
    SELECT p.payment_number, p.customer_id, p.amount_cents, p.currency, p.paid_on, p.period,
           COALESCE(a.applications, '[]'::jsonb) AS applications
    FROM mastermind.ar_payments p
    LEFT JOIN (
        SELECT payment_number,
               jsonb_agg(jsonb_build_object('invoice', invoice, 'amount_cents', amount_cents) ORDER BY invoice)
                   AS applications
        FROM mastermind.ar_applications GROUP BY payment_number
    ) a ON a.payment_number = p.payment_number
    WHERE p.status = 'posted';
INSERT INTO mastermind.ar_periods VALUES ('2026-10', false), ('2026-11', false);
"""


WAIT = 120.0  # A loaded machine is slow to turn the runtime's rounds.


def calls(payment: str) -> list[str]:
    return [what for what, p in app.CALLS if p == payment]


def applied(payment: str) -> dict[str, int]:
    return {a["invoice"]: a["amount_cents"] for a in app.LEDGER[payment]["applications"]}


def write(demo: Demo, *stmts: LiteralString) -> None:
    """Writes the statements in one transaction, as the operating system commits a payment."""
    with demo.conn.transaction():
        for stmt in stmts:
            demo.sql(stmt)


def declared(demo: Demo, payment: str) -> bool:
    """Whether a run has declared a posting for `payment`: it now waits out its settle window."""
    return bool(
        demo.query(
            "SELECT 1 FROM intents WHERE kind = 'effect' AND val ->> 'action' = 'accounting.post_payment' "
            "AND val -> 'args' ->> 'payment_number' = %s",
            [payment],
        )
    )


def departed(demo: Demo, payment: str) -> bool:
    """Whether the runtime has seen the payment's row leave the cases view, ending its case."""
    return bool(demo.query("SELECT 1 FROM departed WHERE workflow = 'ar_sync' AND row_key = %s", [payment]))


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    app.LEDGER.clear()
    app.CALLS.clear()
    settle = app.SETTLE.total_seconds() / time_scale
    async with running_demo("ar_sync", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale) as demo:
        demo.say("\n1. Two payments are posted, each in one transaction with its invoice applications")
        write(
            demo,
            "INSERT INTO mastermind.ar_payments VALUES "
            "('PY-1', 'acme', 150000, 'USD', '2026-10-30', '2026-10', 'posted')",
            "INSERT INTO mastermind.ar_applications VALUES ('PY-1', 'INV-11', 100000), ('PY-1', 'INV-12', 50000)",
        )
        write(
            demo,
            "INSERT INTO mastermind.ar_payments VALUES "
            "('PY-2', 'globex', 42000, 'USD', '2026-11-03', '2026-11', 'posted')",
            "INSERT INTO mastermind.ar_applications VALUES ('PY-2', 'INV-21', 42000)",
        )
        await demo.until(lambda: "PY-1" in app.LEDGER and "PY-2" in app.LEDGER, "both postings", timeout=WAIT)
        assert calls("PY-1") == ["post"] and calls("PY-2") == ["post"], app.CALLS
        assert applied("PY-1") == {"INV-11": 100000, "INV-12": 50000}, app.LEDGER["PY-1"]
        assert applied("PY-2") == {"INV-21": 42000}, app.LEDGER["PY-2"]
        demo.say(f"   PY-1: $1500 applied to {applied('PY-1')}")
        demo.say(f"   PY-2: $420 applied to {applied('PY-2')}")
        demo.say("   each was read at the timestamp that woke it: no message to race, no empty fetch")

        demo.say("\n2. PY-1's applications are re-split: the posting is edited in place")
        demo.sql(
            "UPDATE mastermind.ar_applications "
            "SET amount_cents = CASE invoice WHEN 'INV-11' THEN 90000 ELSE 60000 END "
            "WHERE payment_number = 'PY-1'"
        )
        await demo.until(lambda: calls("PY-1") == ["post", "update"], "the update", timeout=WAIT)
        assert applied("PY-1") == {"INV-11": 90000, "INV-12": 60000}, app.LEDGER["PY-1"]
        demo.say(f"   accounting calls for PY-1: {calls('PY-1')}; now applied to {applied('PY-1')}")

        demo.say("\n3. PY-3 is keyed in by mistake and reversed a moment later: nothing is sent")
        demo.sql(
            "INSERT INTO mastermind.ar_payments VALUES "
            "('PY-3', 'acme', 99900, 'USD', '2026-11-04', '2026-11', 'posted')"
        )
        await demo.until(lambda: declared(demo, "PY-3"), "the PY-3 posting to be declared", timeout=WAIT)
        demo.sql("UPDATE mastermind.ar_payments SET status = 'reversed' WHERE payment_number = 'PY-3'")
        demo.say(f"   its posting waits out the {app.SETTLE.seconds}s settle window...")
        await demo.until(lambda: departed(demo, "PY-3"), "the PY-3 case to end", timeout=WAIT)
        await asyncio.sleep(settle + 1)
        assert calls("PY-3") == [] and "PY-3" not in app.LEDGER, app.CALLS
        demo.say("   ...the reversal landed first: the case ended and the posting was withdrawn")

        demo.say("\n4. PY-2 bounces and is reversed: the posting is voided")
        demo.sql("UPDATE mastermind.ar_payments SET status = 'reversed' WHERE payment_number = 'PY-2'")
        await demo.until(lambda: "PY-2" not in app.LEDGER, "the void", timeout=WAIT)
        assert calls("PY-2") == ["post", "void"], app.CALLS
        demo.say(f"   accounting calls for PY-2: {calls('PY-2')}")

        demo.say("\n5. October is closed: PY-1's posting is final")
        demo.sql("UPDATE mastermind.ar_periods SET closed = true WHERE period = '2026-10'")
        res = await demo.until(lambda: demo.client.result("ar_sync", "PY-1"), "PY-1 to end", timeout=WAIT)
        assert res.status == "done" and res.output == "closed", res
        demo.say("   the case ended 'closed', which committed the posting")
        demo.sql("UPDATE mastermind.ar_applications SET amount_cents = 150000 WHERE payment_number = 'PY-1'")
        demo.sql("DELETE FROM mastermind.ar_applications WHERE payment_number = 'PY-1' AND invoice = 'INV-12'")
        demo.sql("UPDATE mastermind.ar_payments SET status = 'reversed' WHERE payment_number = 'PY-1'")
        await asyncio.sleep(settle + 1)
        assert calls("PY-1") == ["post", "update"], app.CALLS
        assert applied("PY-1") == {"INV-11": 90000, "INV-12": 60000}, app.LEDGER["PY-1"]
        demo.say("   a late correction and a reversal of PY-1 change nothing: they are adjusting entries now")

        demo.say(f"\naccounting calls: {app.CALLS}")


if __name__ == "__main__":
    main(run)
