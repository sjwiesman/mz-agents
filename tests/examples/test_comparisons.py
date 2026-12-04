"""The comparison scenarios S1 to S8 (`comparisons/README.md`), each run in a
Simulation and checked against the outcome the scenario requires: which
effects reached their targets, how often, and what each case decided.

S1 to S7 share one Simulation. Each test uses its own tickets, orders and case
IDs. S8 runs two code versions, so it has Simulations of its own.
"""

from __future__ import annotations

import re
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

import pytest

from comparisons.common.services import ChatMessage, Invoice, InvoicePage, ModelTurn, PermanentFailure, Remedy, Ticket
from comparisons.mz_workflows import (
    s1_refund as s1,
    s2_chargeback as s2,
    s3_delivery_wait as s3,
    s4_shared_work as s4,
    s5_agent_loop as s5,
    s6_statement as s6,
    s7_trip_saga as s7,
    s8_rollout as s8,
)
from mz_workflows import Action
from mz_workflows.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")

WAIT = timedelta(seconds=90)
SETTLE = timedelta(minutes=1)  # Past every settle window: the refund's 30 seconds, the mail's 10.
LIMIT = 20_000  # refund_policy.auto_limit_cents: refunds over $200 need a person.


def _undo(book: Action) -> Action:
    assert book.undo is not None
    return book.undo


CANCELS = [_undo(b) for b in s7.BOOK.values()]
ACTIONS = [s1.refund, s1.reverse_refund, s1.send_mail, s3.reship, *s7.BOOK.values(), *CANCELS]
VIEWS = [s1.orders, s1.payment_state, s1.policy, s3.shipments]


def remedy(prompt: str) -> Remedy:
    """Refunds the dollar amount the ticket asks for, else replies."""
    asked = re.search(r"refund \$(\d+)", prompt)
    return Remedy(kind="refund", amount_cents=int(asked.group(1)) * 100) if asked else Remedy(kind="reply_only")


def chat_turn(history: list[ChatMessage]) -> ModelTurn:
    """Looks up the order a question names, then answers from the lookup."""
    last = history[-1]
    if last.role == "tool":
        return ModelTurn(answer=f"Here is what I found: {last.content}")
    asked = re.search(r"order (\S+)\?", last.content)
    if asked:
        return ModelTurn(tool="lookup_order", tool_arg=asked.group(1))
    return ModelTurn(answer="You are welcome.")


def booked(kind: str, fails_for: str = "t7-fail"):
    def body(b: s7.Booking, key: str) -> str:
        if b.trip_id == fails_for:
            raise PermanentFailure(f"no {kind} available")
        return f"{kind.upper()}-{b.trip_id}"

    return body


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(
        s1.wf,
        s2.wf,
        s3.wf,
        s4.wf,
        s4.fraud_review,
        s5.chat,
        s6.wf,
        s7.wf,
        actions=ACTIONS,
        observables=[s1.choose_remedy, s4.review_risk, s5.chat_turn, s5.track_shipment, s6.list_page],
        views=VIEWS,
    ) as s:
        s.table(s1.policy).insert({"policy_id": "default", "auto_limit_cents": LIMIT})
        s.observable(s1.choose_remedy).returns(remedy)
        s.observable(s4.review_risk).returns(s4.FraudVerdict(risk="low"))
        s.observable(s5.chat_turn).returns(chat_turn)
        s.action(s3.reship).runs(lambda r, key: f"TRK-{r.order_id}")
        for kind, book in s7.BOOK.items():
            s.action(book).runs(booked(kind, fails_for="t7-fail" if kind == "hotel" else ""))
        yield s


def order(sim: Simulation, order_id: str, customer_id: str, total_cents: int = 100_000) -> None:
    sim.table(s1.orders).insert(
        {"order_id": order_id, "customer_id": customer_id, "total_cents": total_cents, "tracking_no": None}
    )
    sim.table(s1.payment_state).insert({"order_id": order_id, "refunded_cents": 0, "open_chargeback": False})


def ticket(ticket_id: str, order_id: str, customer_id: str, body: str) -> Ticket:
    return Ticket(ticket_id=ticket_id, order_id=order_id, customer_id=customer_id, body=body)


def refunds(sim: Simulation, order_id: str) -> list[int]:
    """The amounts refunded for the order, once per idempotency key."""
    return [r.amount_cents for r in sim.action(s1.refund).applied() if r.order_id == order_id]


def reversals(sim: Simulation, order_id: str) -> list[int]:
    return [r.amount_cents for r in sim.action(s1.reverse_refund).applied() if r.order_id == order_id]


def mails(sim: Simulation, ref: str) -> list[str]:
    """The purposes of the mails sent about `ref`, once per idempotency key."""
    return sorted(m.purpose for m in sim.action(s1.send_mail).applied() if m.ref == ref)


def asked(sim: Simulation, case_id: str) -> list:
    """The open refund approvals of a case, which its `choose` step asks."""
    return [a for a in sim.approvals("refunds") if a.case_id.startswith(f"{case_id}/")]


def deciding(sim: Simulation, workflow: str, case_id: str) -> object:
    """What a live case currently decides: its outcome."""
    return sim.outcome(workflow, case_id)


def test_s1_refund_once_through_a_lost_response_and_a_restart(sim: Simulation) -> None:
    order(sim, "o1a", "k1")
    sim.fail_requests("/act", status=503, after_running=True)  # The refund happens, the answer is lost.
    h = sim.start(s1.wf, "t1a", ticket("t1a", "o1a", "k1", "Cracked lid, please refund $40"))
    sim.restart()
    assert h.result(WAIT).output == "refunded"
    sim.advance(SETTLE)
    assert refunds(sim, "o1a") == [4000] and len(sim.action(s1.refund).calls()) == 2
    assert mails(sim, "t1a") == ["outcome:refunded"]


def test_s1_refund_over_the_limit_waits_for_approval(sim: Simulation) -> None:
    order(sim, "o1b", "k1")
    h = sim.start(s1.wf, "t1b", ticket("t1b", "o1b", "k1", "Broken blender, please refund $300"))
    sim.settle()
    (request,) = asked(sim, "t1b")
    assert refunds(sim, "o1b") == []
    sim.respond(request, "approved")
    assert h.result(WAIT).output == "refunded"
    sim.advance(SETTLE)
    assert refunds(sim, "o1b") == [30000] and mails(sim, "t1b") == ["outcome:refunded"]


def test_s1_no_answer_in_four_hours_declines(sim: Simulation) -> None:
    order(sim, "o1c", "k1")
    h = sim.start(s1.wf, "t1c", ticket("t1c", "o1c", "k1", "Broken blender, please refund $300"))
    sim.advance(timedelta(hours=4))
    assert h.result(WAIT).output == "declined"
    sim.advance(SETTLE)
    assert refunds(sim, "o1c") == [] and mails(sim, "t1c") == ["outcome:declined"]


def test_s2_chargeback_before_the_refund_withdraws_it(sim: Simulation) -> None:
    order(sim, "o2a", "k2")
    sim.start(s2.wf, "t2a", ticket("t2a", "o2a", "k2", "Broken blender, please refund $300"))
    sim.settle()
    (request,) = asked(sim, "t2a")
    chosen = len(sim.observable(s1.choose_remedy).calls())

    sim.table(s1.payment_state).update("o2a", open_chargeback=True)
    sim.advance(SETTLE)
    assert asked(sim, "t2a") == []  # The reviewer no longer sees it.
    assert deciding(sim, "s2_chargeback", "t2a") == "chargeback" and refunds(sim, "o2a") == []

    sim.table(s1.payment_state).update("o2a", open_chargeback=False)  # Cleared before the refund: as S1.
    sim.settle()
    assert [a.fingerprint for a in asked(sim, "t2a")] == [request.fingerprint]
    sim.respond(request, "approved")
    sim.advance(SETTLE)
    assert deciding(sim, "s2_chargeback", "t2a") == "refunded" and refunds(sim, "o2a") == [30000]
    assert len(sim.observable(s1.choose_remedy).calls()) == chosen  # The remedy was not asked again.
    assert sim.result(s2.wf, "t2a") is None  # Watching for a chargeback for 120 days.


def test_s2_chargeback_after_the_refund_reverses_it(sim: Simulation) -> None:
    order(sim, "o2b", "k2")
    sim.start(s2.wf, "t2b", ticket("t2b", "o2b", "k2", "Cracked lid, please refund $40"))
    sim.advance(SETTLE)
    assert deciding(sim, "s2_chargeback", "t2b") == "refunded" and refunds(sim, "o2b") == [4000]

    sim.table(s1.payment_state).update("o2b", open_chargeback=True)
    sim.advance(SETTLE)
    assert deciding(sim, "s2_chargeback", "t2b") == "chargeback"
    assert reversals(sim, "o2b") == [4000] and refunds(sim, "o2b") == [4000]

    sim.table(s1.payment_state).update("o2b", open_chargeback=False)  # Cleared after the reversal: refund again.
    sim.advance(SETTLE)
    sim.advance(SETTLE)
    assert deciding(sim, "s2_chargeback", "t2b") == "refunded"
    assert refunds(sim, "o2b") == [4000, 4000] and reversals(sim, "o2b") == [4000]
    assert mails(sim, "t2b") == ["outcome:chargeback", "outcome:refunded"]  # The same mail, already sent.


def reship_case(ticket_id: str, order_id: str) -> s3.ReshipCase:
    return s3.ReshipCase(ticket_id=ticket_id, order_id=order_id, customer_id="k3")


def test_s3_delivery_sends_a_survey(sim: Simulation) -> None:
    h = sim.start(s3.wf, "t3a", reship_case("t3a", "o3a"))
    sim.settle()
    sim.table(s3.shipments).insert({"tracking_no": "TRK-o3a", "status": "in_transit"})
    sim.settle()
    assert sim.result(s3.wf, "t3a") is None
    sim.table(s3.shipments).update("TRK-o3a", status="delivered")
    assert h.result(WAIT).output == "survey"
    sim.advance(SETTLE)
    assert mails(sim, "t3a") == ["survey"] and len(sim.action(s3.reship).applied()) >= 1


def test_s3_no_delivery_by_the_deadline_sends_an_apology(sim: Simulation, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(s3, "DELIVERY_DEADLINE", timedelta(hours=1))  # Seven days would take 17 minutes here.
    h = sim.start(s3.wf, "t3b", reship_case("t3b", "o3b"))
    sim.settle()
    sim.table(s3.shipments).insert({"tracking_no": "TRK-o3b", "status": "in_transit"})
    sim.advance(timedelta(hours=1))
    assert h.result(WAIT).output == "apology"
    sim.advance(SETTLE)
    assert mails(sim, "t3b") == ["apology"]


def test_s4_one_review_and_one_refund_for_two_tickets(sim: Simulation) -> None:
    order(sim, "o4", "k4")
    reviews = len(sim.observable(s4.review_risk).calls())
    a = sim.start(s4.wf, "t4a", ticket("t4a", "o4", "k4", "Speakers dead, please refund $300"))
    b = sim.start(s4.wf, "t4b", ticket("t4b", "o4", "k4", "Speakers dead, please refund $300"))
    sim.settle()
    requests = asked(sim, "t4a") + asked(sim, "t4b")
    assert len(requests) == 2  # Each ticket over the limit asks a person.
    for r in requests:
        sim.respond(r, "approved")
    assert (a.result(WAIT).output, b.result(WAIT).output) == ("refunded", "refunded")
    sim.advance(SETTLE)
    assert len(sim.observable(s4.review_risk).calls()) - reviews == 1
    assert refunds(sim, "o4") == [30000]


def test_s5_each_message_answered_once_and_nothing_repeated(sim: Simulation) -> None:
    order(sim, "o5", "k5")
    sim.start(s5.chat, "c5", s5.Conversation(customer_id="k5"))
    sim.send(s5.chat, "c5", "message", {"text": "Where is order o5?"})
    sim.advance(SETTLE)
    assert mails(sim, "c5") == ["reply:0"]
    first = len(sim.observable(s5.chat_turn).calls())
    assert first == 2  # The lookup, then the answer.

    sim.restart()
    sim.table(s1.orders).update("o5", total_cents=1)  # Read by turn 0, which is fixed.
    sim.send(s5.chat, "c5", "message", {"text": "Thanks"})
    sim.advance(SETTLE)
    assert mails(sim, "c5") == ["reply:0", "reply:1"]
    turns = sim.observable(s5.chat_turn).calls()
    assert len(turns) == 3 and len({str(t) for t in turns}) == 3

    sim.send(s5.chat, "c5", "closed")
    assert sim.case(s5.chat, "c5").result(WAIT).output == 2
    replies = [m.body for m in sim.action(s1.send_mail).applied() if m.ref == "c5"]
    assert '"total_cents":100000' in replies[0]


PAGES = 8


def page(customer_id: str, cursor: str | None) -> InvoicePage:
    n = 0 if cursor is None else int(cursor)
    return InvoicePage(
        invoices=[Invoice(invoice_id=f"i{n}", currency="USD" if n % 2 else "EUR", total_cents=100)],
        next_cursor=None if n + 1 == PAGES else str(n + 1),
    )


def test_s6_a_restart_refetches_no_page(sim: Simulation) -> None:
    sim.observable(s6.list_page).returns(page)
    h = sim.start(s6.wf, "k6:2026-10", s6.StatementRequest(customer_id="k6", month="2026-10"))
    deadline = time.monotonic() + 60
    while len(sim.observable(s6.list_page).calls()) < PAGES // 2:
        assert time.monotonic() < deadline, "the statement never reached half its pages"
        time.sleep(0.05)
    sim.restart()
    answered = [c for _, c in sim.observable(s6.list_page).calls()][:-1]  # The last may have been in flight.
    assert h.result(WAIT).output == {"pages": PAGES, "totals_cents": {"EUR": 400, "USD": 400}}
    cursors = [c for _, c in sim.observable(s6.list_page).calls()]
    assert set(cursors) == {None, *map(str, range(1, PAGES))}
    assert all(cursors.count(c) == 1 for c in answered)  # No answered page is fetched again.
    sim.advance(SETTLE)
    assert mails(sim, "k6:2026-10") == ["statement"]


def trip(trip_id: str, departs_in: timedelta = timedelta(seconds=2)) -> s7.Trip:
    """A trip departing `departs_in` of real time from now: an absolute time is not scaled."""
    return s7.Trip(trip_id=trip_id, traveller_id="k7", departs_at=datetime.now(UTC) + departs_in)


def test_s7_all_booked_mails_the_itinerary(sim: Simulation) -> None:
    out = sim.start(s7.wf, "t7-ok", trip("t7-ok")).result(WAIT).output
    assert out == {"flight": "FLIGHT-t7-ok", "hotel": "HOTEL-t7-ok", "car": "CAR-t7-ok"}
    sim.advance(SETTLE)
    assert mails(sim, "t7-ok") == ["itinerary"]
    assert [c for book in CANCELS for c in sim.action(book).calls() if c.trip_id == "t7-ok"] == []


def test_s7_a_failed_booking_cancels_the_earlier_ones(sim: Simulation) -> None:
    assert sim.start(s7.wf, "t7-fail", trip("t7-fail")).result(WAIT).output is None
    sim.advance(SETTLE)
    _flight, _hotel, car = (sim.action(b).calls() for b in s7.BOOK.values())
    cancel_flight, cancel_hotel, cancel_car = (sim.action(b).calls() for b in CANCELS)
    assert [c.ref for c in cancel_flight if c.trip_id == "t7-fail"] == ["FLIGHT-t7-fail"]
    assert [c for c in cancel_hotel + cancel_car if c.trip_id == "t7-fail"] == []
    assert [c for c in car if c.trip_id == "t7-fail"] == []  # Never attempted.
    assert mails(sim, "t7-fail") == ["not-booked"]


def test_stop_unwinds_a_booked_saga(sim: Simulation) -> None:
    """Stopping a booked trip before it departs cancels every booking, newest first."""
    sim.start(s7.wf, "t7-stop", trip("t7-stop", departs_in=timedelta(days=30)))
    sim.advance(SETTLE)
    assert mails(sim, "t7-stop") == ["itinerary"] and sim.result(s7.wf, "t7-stop") is None
    order: list[str] = []
    for kind, book in s7.BOOK.items():
        sim.action(_undo(book)).runs(lambda c, key, kind=kind: order.append(kind) if c.trip_id == "t7-stop" else None)
    sim.stop(s7.wf, "t7-stop")
    for _ in range(3):  # Each cancellation waits for the newer one, then for its settle window.
        sim.advance(SETTLE)
    assert order == ["car", "hotel", "flight"]
    refs = {
        kind: [c.ref for c in sim.action(_undo(book)).calls() if c.trip_id == "t7-stop"]
        for kind, book in s7.BOOK.items()
    }
    assert refs == {kind: [f"{kind.upper()}-t7-stop"] for kind in s7.BOOK}


# S8: 1,000 cases in the scenario, fewer here. Each kind of waiting case is
# represented: gold customers whose refund the new rule lets through, standard
# customers who still need a person, and cases that refunded before the change.
GOLD, STANDARD, DONE = 4, 4, 2


def waiting_cases(
    sim: Simulation, gold: int = GOLD, standard: int = STANDARD, done: int = DONE
) -> dict[str, list[str]]:
    sim.table(s1.policy).insert({"policy_id": "default", "auto_limit_cents": LIMIT})
    sim.observable(s1.choose_remedy).returns(remedy)
    cases: dict[str, list[str]] = {"gold": [], "standard": [], "done": []}
    for kind, n, amount in (("gold", gold, 300), ("standard", standard, 300), ("done", done, 40)):
        for i in range(n):
            case = f"{kind}-{i}"
            order(sim, case, f"k-{case}")
            sim.table(s8.customers).insert(
                {"customer_id": f"k-{case}", "tier": "gold" if kind == "gold" else "standard"}
            )
            sim.start(s1.wf, case, ticket(case, case, f"k-{case}", f"Broken, please refund ${amount}"))
            cases[kind].append(case)
    for case in cases["done"]:
        assert sim.case(s1.wf, case).result(WAIT).output == "refunded"
    sim.advance(SETTLE)
    for case in cases["gold"] + cases["standard"]:
        assert len(asked(sim, case)) == 1
    return cases


def rolled_out(sim: Simulation, cases: dict[str, list[str]]) -> None:
    """Rolls S1 out to S8's code and checks the scenario's outcome."""
    before = {c: asked(sim, c)[0].fingerprint for c in cases["standard"]}
    asked_remedies = len(sim.observable(s1.choose_remedy).calls())
    plan = sim.rollout(s1.wf, "v2", plan=True)
    assert (plan.open_cases, plan.unchanged, plan.requests_withdrawn) == (GOLD + STANDARD, STANDARD, GOLD)
    assert (plan.calls_reasked, plan.confirmed_effects_undone, plan.failed) == (0, 0, 0)
    sim.rollout(s1.wf, "v2")
    sim.settle()
    for case in cases["gold"]:  # Under the doubled limit: the request is withdrawn and the refund made.
        assert asked(sim, case) == []
        assert sim.case(s1.wf, case).result(WAIT).output == "refunded"
    sim.advance(SETTLE)
    for case in cases["gold"]:
        assert refunds(sim, case) == [30000]
    for case in cases["standard"]:  # Still over it: the same request, unanswered.
        assert [a.fingerprint for a in asked(sim, case)] == [before[case]] and refunds(sim, case) == []
    for case in cases["done"]:  # Finished work is not re-decided.
        assert refunds(sim, case) == [4000]
    assert len(sim.observable(s1.choose_remedy).calls()) == asked_remedies  # No remedy asked again.
    assert sim.action(s1.reverse_refund).calls() == []


def s8_sim() -> Simulation:
    # Slow enough that the four-hour approvals outlast the redeploy.
    return Simulation(
        s1.wf,
        actions=[s1.refund, s1.reverse_refund, s1.send_mail],
        observables=[s1.choose_remedy],
        views=[s1.orders, s1.payment_state, s1.policy, s8.customers],
        time_scale=60,
    )


def deploy_v2(sim: Simulation) -> None:
    sim.deploy(
        s8.wf,
        code_version="v2",
        actions=[s1.refund, s1.reverse_refund, s1.send_mail],
        observables=[s1.choose_remedy],
        views=[s1.orders, s1.payment_state, s1.policy, s8.customers],
    )


def test_s8_rollout_moves_cases_started_beside_the_new_version() -> None:
    """Cases whose runs were recorded while both versions were served, as when the
    previous version's endpoint keeps running beside the live one."""
    with s8_sim() as sim:
        deploy_v2(sim)
        rolled_out(sim, waiting_cases(sim))


def test_s8_rollout_moves_cases_started_on_one_version() -> None:
    with s8_sim() as sim:
        cases = waiting_cases(sim)
        deploy_v2(sim)
        rolled_out(sim, cases)


def test_plan_counts() -> None:
    """The scenario's plan, scaled from 1,000 cases to 20: 612 unchanged and 388
    whose approval is withdrawn and whose refund is declared. The plan writes
    nothing."""
    with s8_sim() as sim:
        cases = waiting_cases(sim, gold=8, standard=12, done=0)
        deploy_v2(sim)
        assert len(sim.approvals()) == 20  # None has timed out.
        runs = sim._query("SELECT count(*) FROM runs")
        plan = sim.rollout(s1.wf, "v2", plan=True)
        assert (plan.open_cases, plan.unchanged, plan.requests_withdrawn, plan.effects_declared) == (20, 12, 8, 8)
        assert (
            plan.requests_asked,
            plan.calls_reasked,
            plan.confirmed_effects_undone,
            plan.conflicts,
            plan.failed,
        ) == (0, 0, 0, 0, 0)
        assert sorted(d.case_id for d in plan.cases if d.changed) == sorted(cases["gold"])
        assert sim._query("SELECT count(*) FROM runs") == runs
        assert len(sim.approvals()) == 20 and sim._query("SELECT live FROM rollouts") == [("sim",)]
