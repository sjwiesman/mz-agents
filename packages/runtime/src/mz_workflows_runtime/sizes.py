"""Count what an assignment stages against the limits in docs/protocol.md.

    fact        fixed    texts
    read        16       orders, A17 and the row that the worker got
    use         40       the operation, and the receipt if the workflow acquired it

A size says what a fact means and not how DDIR stores it. A worker sees which replies are too large, so a
new variant or field must leave every number here as it is. A name counts as identities.py writes it.
"""

from collections.abc import Iterable

from .codec import Tagged, present
from .identities import account_name, fact_name, partition_name, rate_name
from .rules import Compiled, Completion, Ending, OnFailure, Operand, PostingEvent

# One staged fact, and everything that one assignment stages.
MAX_FACT, MAX_STAGED = 8 << 20, 64 << 20

# What each fact counts before its texts. The table in docs/protocol.md has the texts.
FIXED = {
    "link": 16,
    "hit": 0,
    "read": 16,
    "reread": 16,
    "intent": 40,
    "reverse": 16,
    "stock": 0,
    "use": 40,
    "observation": 56,
    "hidden": 24,
    "rule": 24,
    "proposal": 56,
    "item": 8,
    "branch": 0,
    "end": 32,
}
RULE_TERM = 32
# A use of an unknown outcome counts this much more than a use of the same operation once it is settled.
IN_DOUBT = 8


def text_size(texts: Iterable[str]) -> int:
    return sum(len(text.encode()) for text in texts)


def event_text(event: Tagged) -> str:
    """What an event counts as. These words belong to the sizes, and the rules of the engine do not contain them."""
    match PostingEvent.of(event):
        case PostingEvent.ON_GRANT:
            return "grant"
        case PostingEvent.WHILE_HELD:
            return "held"
        case PostingEvent.ON_REFUSAL:
            return "refuse"
    ending = event.payload
    if Ending.of(ending) is Ending.REVIEW_ENDED:
        return ending.payload
    return "done" if Completion.of(ending.payload) is Completion.DONE else "failed"


def policy_size(policy: Compiled) -> int:
    """The terms of a request's rules. Each has a balance or a value, an event, and a rate or an allocation's pool."""
    texts: list[tuple[str, str, str]] = []
    for term in policy.conditions:
        event = "refuse" if OnFailure.of(term.on_failure) is OnFailure.REFUSE else ""
        name = fact_name if Operand.of(term.operand) is Operand.FACT_VALUE else account_name
        texts.append((name(term.operand.payload), event, partition_name(present(term.taking))))
    texts.extend((fact_name(term.fact), "size", partition_name(present(term.taking))) for term in policy.sizes)
    texts.extend((account_name(term.account), event_text(term.event), rate_name(term.rate)) for term in policy.postings)
    return sum(RULE_TERM + text_size(term) for term in texts)
