"""A one-shot notification agent. Run from the repository root with python -m research.harness.alerts."""

import asyncio
from dataclasses import dataclass, replace
from typing import Literal

from research.agents.inbox import POLICY, Subscription, Watch
from research.agents.model import HERE, Tape
from research.harness import Confirmed, History, Judgment, Ledger, Plan, Proposal, Terms

type Topic = Literal["delivery", "refund", "stock"]


async def classify(text: str) -> Watch:
    model = Tape(path=HERE / "inbox.json")
    return await model("watch", POLICY, text, Subscription)


@dataclass(frozen=True)
class Order:
    id: str
    revision: int
    watch: Watch
    contact_allowed: bool
    events: frozenset[str] = frozenset()

    @property
    def key(self) -> str:
        return f"{self.id}/notice/{self.revision}"


def plan(order: Order, history: History[Topic, str]) -> Plan[str, Topic]:
    attempt = history.current(order.key)
    if attempt:
        return Plan("awaiting receipt" if attempt.outcome is None else "sent")
    if order.watch == "cancel":
        return Plan("cancelled")
    if order.watch == "ask":
        return Plan("needs clarification")
    if not order.contact_allowed:
        return Plan("contact paused")
    if order.watch not in order.events:
        return Plan(f"waiting for {order.watch}")

    notice = Proposal(order.key, order.watch)
    if history.check(notice):
        return Plan("review delivery failure")
    return Plan("ready", (notice,))


def dispatch(ledger: Ledger[Topic, str], current: Order, draft: Plan[str, Topic]):
    def allowed(p: Proposal[Topic]) -> str | None:
        if p not in plan(current, ledger.history).proposals:
            return "no longer eligible"
        return None

    return ledger.issue(draft.proposals, guards=[allowed], quote=lambda p: Terms(1), limits={})


async def main(judge: Judgment[str, Watch] = classify):
    topic = await judge("Drop me a line once the cash is back on my card.")
    order = Order("A17", 1, topic, contact_allowed=True)
    ledger: Ledger[Topic, str] = Ledger()

    print("New request     ", plan(order, ledger.history).status)
    for label, event in [("Parcel delivered", "delivery"), ("Refund posted", "refund")]:
        order = replace(order, events=order.events | {event})
        draft = plan(order, ledger.history)
        batch = dispatch(ledger, order, draft)
        if not batch.issued:
            reason = batch.blocked[0][1] if batch.blocked else draft.status
            print(f"{label:16}", reason)
            continue

        (attempt,) = batch.issued
        print(f"{label:16}", "issue", attempt.bid.proposal.key)
        print("No reply yet    ", plan(order, ledger.history).status)
        ledger.settle(attempt.number, Confirmed("message-42"))
        print("Receipt arrives ", plan(order, ledger.history).status)
        replay = dispatch(ledger, order, draft)
        print("Draft replayed  ", len(replay.issued), "additional sends")


if __name__ == "__main__":
    asyncio.run(main())
