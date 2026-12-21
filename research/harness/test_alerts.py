"""The tutorial's notification agent handles changes on both sides of dispatch."""

import asyncio
from dataclasses import replace

from . import Confirmed, Ledger, Refused
from .alerts import Order, classify, dispatch, plan


def test_only_the_matching_event_can_trigger_a_notice():
    ledger = Ledger()
    topic = asyncio.run(classify("Drop me a line once the cash is back on my card."))
    assert topic == "refund"
    order = Order("A17", 1, topic, contact_allowed=True)
    assert not plan(order, ledger.history).proposals
    delivered = replace(order, events=frozenset({"delivery"}))
    assert not plan(delivered, ledger.history).proposals
    posted = replace(delivered, events=delivered.events | {"refund"})
    draft = plan(posted, ledger.history)
    assert draft.status == "ready"

    for changed in (
        delivered,
        replace(posted, contact_allowed=False),
        replace(posted, revision=2, watch="cancel"),
        replace(posted, revision=2),
        replace(posted, id="B52"),
    ):
        batch = dispatch(ledger, changed, draft)
        assert not batch.issued
        assert batch.blocked == ((draft.proposals[0], "no longer eligible"),)

    (attempt,) = dispatch(ledger, posted, draft).issued
    assert attempt.bid.proposal.key == "A17/notice/1"
    assert plan(posted, ledger.history).status == "awaiting receipt"
    assert not dispatch(ledger, posted, draft).issued
    paused = replace(posted, contact_allowed=False)
    ledger.settle(attempt.number, Confirmed("message-42"))
    assert plan(paused, ledger.history).status == "sent"
    assert not dispatch(ledger, posted, draft).issued


def test_definitive_refusal_goes_to_review():
    ledger = Ledger()
    order = Order("A17", 1, "refund", True, frozenset({"refund"}))
    draft = plan(order, ledger.history)
    (attempt,) = dispatch(ledger, order, draft).issued
    ledger.settle(attempt.number, Refused("mailbox unavailable"))
    result = plan(order, ledger.history)
    assert result.status == "review delivery failure"
    assert not result.proposals


def test_notification_scope():
    topic = asyncio.run(classify("Cancel the order and refund my money."))
    order = Order("A17", 1, topic, True, frozenset({"refund"}))
    history = Ledger().history
    assert plan(order, history).status == "needs clarification"
    assert plan(replace(order, watch="cancel"), history).status == "cancelled"
