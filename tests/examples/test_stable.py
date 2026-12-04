"""Every example's body is stable under its own effects (check_stable), in memory, with no engine."""

from __future__ import annotations

from datetime import UTC, datetime

from examples.workflows.assistant import app as assistant
from examples.workflows.rebooking import app as rebooking
from examples.workflows.refunds import app as refunds
from mz_workflows.testing import check_stable


def test_refunds_stable() -> None:
    r = refunds
    ticket = r.Ticket(order_id="o-1", customer_id="cust-1", channel="email", body="Cracked lid, refund $500")
    world = {
        r.orders: {"o-1": r.Order(total_cents=60000, tracking_no="T-1")},
        r.payments: {"o-1": {"open_chargeback": False, "refunded_cents": 0}},
        r.policy: {"default": r.Policy(auto_limit_cents=20000, fraud_review_over_cents=100000)},
    }
    answers = {
        r.classify: r.Intent(kind="damaged", claims=["cracked lid"]),
        r.track: r.Tracking(status="delivered"),
        r.decide: r.Remedy(kind="refund", amount_cents=50000, rationale="damaged on arrival"),
        "refund": "approved",
        r.write_reply: "Dear customer, your refund is on its way.",
    }

    def refunded(world, args: r.Refund) -> None:
        paid = world.table(r.payments)
        paid.update(args.order_id, refunded_cents=50000)

    final = check_stable(r.wf, ticket, world, answers, apply={r.refund: refunded})
    assert final.status == "done" and final.output["kind"] == "refund"
    assert [e.action for e in final.effects] == ["payments.refund", "email.send"]


def rebooking_world(free_teu: int) -> dict:
    b = rebooking
    return {
        b.containers: {
            "C-7": b.Container(
                customer_id="cust-1", sailing_id="S-1", reefer=True, deliver_by=datetime(2026, 11, 17, tzinfo=UTC)
            )
        },
        b.sailings: {
            "S-1": b.Sailing(route="R", eta=datetime(2026, 11, 21, tzinfo=UTC), free_teu=0),
            "S-2": b.Sailing(route="R", eta=datetime(2026, 11, 15, tzinfo=UTC), free_teu=free_teu),
            "S-3": b.Sailing(route="R", eta=datetime(2026, 11, 16, tzinfo=UTC), free_teu=1),
        },
        b.routes: {"R": b.Route(sailings=["S-1", "S-2", "S-3"])},
        b.policy: {"default": b.Policy(auto_limit_cents=150000)},
    }


def rebooked(world, args: rebooking.Rebook) -> None:
    """The carrier moves the container and takes one slot of the sailing it moves to."""
    world.table(rebooking.containers).update(args.container_id, sailing_id=args.to)
    s = world.table(rebooking.sailings)
    s.update(args.to, free_teu=s.get(args.to).free_teu - 1)


REBOOK_ANSWERS = {
    rebooking.plan_rebooking: lambda prompt: (
        rebooking.Plan(kind="rebook", to="S-2") if "'S-2'" in prompt else rebooking.Plan(kind="hold")
    ),
    rebooking.quote: rebooking.Quote(cost_cents=90000),
}


def test_rebooking_stable() -> None:
    b = rebooking
    final = check_stable(
        b.wf,
        b.Alert(container_id="C-7", sailing_id="S-1"),
        rebooking_world(3),
        REBOOK_ANSWERS,
        apply={b.rebook: rebooked},
    )
    assert final.output == {"rebooked_to": "S-2", "cost_cents": 90000}
    assert [e.action for e in final.effects] == ["carrier.rebook", "email.notify"]


def test_rebooking_last_slot_stable() -> None:
    final = check_stable(
        rebooking.wf,
        rebooking.Alert(container_id="C-7", sailing_id="S-1"),
        rebooking_world(1),
        REBOOK_ANSWERS,
        apply={rebooking.rebook: rebooked},
    )
    assert final.output == {"rebooked_to": "S-2", "cost_cents": 90000}


def test_assistant_stable() -> None:
    a = assistant

    def decide(messages: list[dict]) -> a.Decision:
        last = messages[-1]["content"]
        if last == "bye":
            return a.Decision(kind="reply", text="Goodbye!")
        if last == a.KB["returns"]:
            return a.Decision(kind="reply", text="You can return it within 30 days.")
        return a.Decision(kind="search", query="return policy")

    answers = {a.decide: decide, a.search: [a.Hit(title="returns", text=a.KB["returns"])]}
    events = {"message": [{"text": "What is your return policy?"}, {"text": "bye"}]}
    final = check_stable(a.wf, a.Conversation(user="Dana"), {}, answers, events=events)
    assert (final.status, final.finished, final.output) == ("done", True, {"turns": 2})
    assert [m.text for m in final.effects_of(a.send)] == ["You can return it within 30 days.", "Goodbye!"]
