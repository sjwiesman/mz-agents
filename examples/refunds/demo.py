"""Four stories of the refund agent, narrated and checked.

python -m examples.refunds.demo [--keep]
"""

from __future__ import annotations

import re
from typing import Any

from examples.harness import Demo, main, running_demo
from examples.refunds import app
from mz_agents.protocol import ModelCallRequest
from mz_agents.runtime.models import FakeModel, Model, prompt_text

SETUP = """
CREATE SCHEMA support;
CREATE SCHEMA payments;
CREATE SCHEMA risk;
CREATE TABLE support.open_tickets (case_id text, order_id text, customer_id text, channel text, body text);
CREATE TABLE support.orders (order_id text, total_cents int, tracking_no text);
CREATE TABLE payments.payment_state (order_id text, refunded_cents int, open_chargeback bool);
CREATE TABLE support.refund_policy (auto_limit_cents int, fraud_review_over_cents int);
CREATE TABLE risk.customer_signals (customer_id text, chargebacks_90d int, account_age_days int);
INSERT INTO support.refund_policy VALUES (20000, 100000);
"""


def answer(req: ModelCallRequest) -> Any:
    """A stand-in model: reads the prompt the way a real one would, deterministically."""
    text = prompt_text(req)
    if text.startswith("Classify"):
        body = text.split("<<<", 1)[1].rstrip(">")
        kind = "not_received" if "never arrived" in body else "damaged"
        return {"kind": kind, "claims": [body]}
    if text.startswith("Pick a remedy"):
        if "tracking=lost" in text:
            return {"kind": "reship", "rationale": "the carrier lost the parcel"}
        if "tracking=delivered" in text and "not_received" in text:
            return {"kind": "reply_only", "rationale": "the carrier shows it delivered"}
        amount = re.search(r"refund \$(\d+)", text)
        return {
            "kind": "refund",
            "amount_cents": int(amount.group(1)) * 100 if amount else 0,
            "rationale": "damaged on arrival",
        }
    if text.startswith("Assess refund risk"):
        return {"risk": "low", "reason": "long-standing customer"}
    return f"Dear customer: {text.split('why=', 1)[-1]}."


def ticket(
    demo: Demo,
    case: str,
    order: str,
    body: str,
    total_cents: int,
    *,
    customer: str = "cust-1",
    tracking: str | None = None,
) -> None:
    demo.sql("INSERT INTO support.orders VALUES (%s, %s, %s)", [order, total_cents, tracking])
    demo.sql("INSERT INTO payments.payment_state VALUES (%s, 0, false)", [order])
    demo.sql("INSERT INTO support.open_tickets VALUES (%s, %s, %s, 'email', %s)", [case, order, customer, body])


def asked_by(case: str, approvals: list) -> list:
    """The approvals of `case`, including those its steps asked: one a step asks
    has the case ID, `/` and the step's scope as its `case_id`."""
    return [a for a in approvals if a.case_id == case or a.case_id.startswith(f"{case}/")]


def sent(action: str, **match: Any) -> list[dict]:
    return [a for name, a, _ in app.SENT if name == action and all(a.get(k) == v for k, v in match.items())]


def calls(fake: FakeModel, prefix: str, containing: str = "") -> int:
    return sum(1 for r in fake.calls if prompt_text(r).startswith(prefix) and containing in prompt_text(r))


async def done(demo: Demo, case: str) -> dict:
    res = await demo.until(lambda: demo.client.result("order_exception", case), f"{case} to finish")
    assert res.status == "done", res
    return res.output


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    app.SENT.clear()
    app.CARRIER.clear()
    fake = FakeModel(answer)
    async with running_demo(
        "refunds",
        app.ENDPOINT,
        SETUP,
        [Model("default", "fake-1", fake)],
        keep=keep,
        quiet=quiet,
        time_scale=time_scale,
    ) as demo:
        demo.say("\n1. A cracked lid: a $40 refund goes through on its own")
        ticket(demo, "case-1", "o-1", "The lid arrived cracked, please refund $40", 9000)
        out = await done(demo, "case-1")
        assert out["kind"] == "refund" and sent("payments.refund", order_id="o-1") == [
            {"order_id": "o-1", "amount_cents": 4000}
        ]
        demo.say(f"   refunded {sent('payments.refund', order_id='o-1')}, emailed the customer")

        demo.say("\n2. A $300 refund waits for a person; a chargeback withdraws it")
        ticket(demo, "case-2", "o-2", "My blender arrived broken, please refund $300", 30000)
        await demo.until(lambda: asked_by("case-2", demo.client.approvals("refunds")), "the approval request")
        demo.say("   the refund request is in the reviewers' queue")
        demo.sql("UPDATE payments.payment_state SET open_chargeback = true WHERE order_id = 'o-2'")
        demo.say("   the customer opened a chargeback...")
        out = await done(demo, "case-2")
        assert out["kind"] == "reply_only" and sent("payments.refund", order_id="o-2") == []
        assert calls(fake, "Pick a remedy", "$300") == 1
        demo.say("   ...the request left the queue, no refund was issued, and re-deciding cost no model call")

        demo.say("\n3. Two big refunds from one customer share one fraud review")
        demo.sql("INSERT INTO risk.customer_signals VALUES ('cust-7', 0, 2400)")
        ticket(demo, "case-3", "o-3", "Both speakers dead, refund $1500", 150000, customer="cust-7")
        ticket(demo, "case-4", "o-4", "TV screen cracked, refund $1200", 120000, customer="cust-7")

        def both() -> list | None:
            queue = demo.client.approvals("refunds")
            found = asked_by("case-3", queue) + asked_by("case-4", queue)
            return found if len(found) == 2 else None

        reqs = await demo.until(both, "both approval requests")
        assert calls(fake, "Assess refund risk") == 3  # Three salted votes, once, not six.
        demo.say("   one review of cust-7 (three votes: low risk) cleared both tickets for a person")
        for r in reqs:
            demo.client.respond(r, "approved", approver="ann", shown=r.show)
        await done(demo, "case-3")
        await done(demo, "case-4")
        assert len(sent("payments.refund", order_id="o-3")) == 1 and len(sent("payments.refund", order_id="o-4")) == 1
        demo.say("   approved: both refunds went out")

        demo.say("\n4. A lost parcel is reshipped")
        app.CARRIER["TRK-5"] = "lost"
        ticket(demo, "case-5", "o-5", "My order never arrived", 5000, tracking="TRK-5")
        out = await done(demo, "case-5")
        assert out["kind"] == "reship" and sent("carrier.reship", order_id="o-5") == [{"order_id": "o-5"}]
        demo.say("   the carrier said lost, so a replacement went out")

        demo.say(f"\nmodel calls paid for: {len(fake.calls)}; effects sent: {len(app.SENT)}")


if __name__ == "__main__":
    main(run)
