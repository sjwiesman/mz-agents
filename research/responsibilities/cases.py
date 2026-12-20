"""Five independent applications. The only way to observe current state is through get()."""

from collections.abc import Callable
from dataclasses import dataclass

from .judgment import Program

type Read = Callable[[str], int]


@dataclass(frozen=True)
class Decision:
    verb: str
    item: int = 0
    revision: int = 0
    amount: int = 0


# Static source subscriptions for the event handler. Each application also gets the
# owner's creation event. The reactive runner discovers its dependencies at evaluation.
ROUTES = {
    "travel": "arrived cancelled ticket pending grant request balance fare1 fare2 fare3 down1 down2 down3",
    "service": "failure sample generation evidence permit trial verified fixed",
    "buy": "need qualified1 qualified2 offer1 offer2 ceiling round budget soldout1 soldout2",
    "assistant": "letter seen kind preference quiet interrupt_left deadline",
    "factory": "version spec access installed credits orders/amount orders/age returns/age",
}
APPS = tuple(ROUTES)


def travel(get: Read, labels):
    # Ticket ownership outlives permission to buy. A cancellation requires a
    # separate refund receipt before the balance can back another booking.
    if get("arrived"):
        return Decision("arrived" if get("ticket") else "missed")
    if get("pending"):
        return Decision("reconcile", get("pending"))
    ticket = get("ticket")
    if ticket:
        if get("cancelled") == ticket:
            return Decision("refund", ticket)
        return Decision("en_route", ticket)
    if not get("grant"):
        return Decision("await_permission")
    request = get("request")
    constraint = labels["travel"][request]
    if constraint == "ask":
        return Decision("clarify_trip")
    routes = {"direct": [1, 3], "accessible": [2, 3], "economy": [1, 2, 3]}[constraint]
    offers = [(get(f"fare{k}"), k) for k in routes if not get(f"down{k}")]
    affordable = [p for p in offers if 0 < p[0] <= get("balance")]
    if not affordable:
        return Decision("search")
    price, k = min(affordable)
    return Decision("book", k, request, price)


def service(get: Read, labels):
    trial = get("trial")
    # A definitive promotion ends the temporary canary. Otherwise a
    # superseding incident, recovery or withdrawal requires cleanup.
    if trial > 0 and get("fixed") != trial and (not get("failure") or trial != get("generation") or not get("permit")):
        return Decision("undo", trial)
    if not get("failure"):
        return Decision("healthy")
    gen = get("generation")
    if get("fixed") == gen:
        return Decision("restored", gen)
    if trial == gen:
        check = get("verified")
        if check == 0:
            return Decision("verify", gen)
        return Decision("promote" if check == 1 else "undo", gen)
    if trial == -gen:
        return Decision("escalate", gen)
    # Withdraw the ability to start an intervention while inference is stalled.
    if not get("permit"):
        return Decision("contain", gen)
    if get("sample") != gen:
        return Decision("investigate", gen)
    diagnosis = labels["service"][get("evidence")]
    if diagnosis == "review":
        return Decision("escalate", gen)
    return Decision("canary_" + diagnosis, gen)


def buy(get: Read, labels):
    need = get("need")
    if not need:
        return Decision("filled")
    limit = min(get("budget"), get("ceiling"))
    choices = []
    for k in (1, 2):
        if get(f"soldout{k}"):
            continue
        if labels["buy"][get(f"qualified{k}")] != "eligible":
            continue
        price = get(f"offer{k}")
        if 0 < price <= limit:
            choices.append((price, k))
    if not choices:
        return Decision("counteroffer", amount=limit)
    price, k = min(choices)
    return Decision("bid", k, get("round"), min(need, get("budget") // price))


def assistant(get: Read, labels):
    letter = get("letter")
    if letter == get("seen"):
        return Decision("filed")
    pref = get("preference")
    urgency = labels[f"mail{pref}"][get("kind")]
    if urgency == "now":
        if get("deadline") == 0:
            return Decision("expired", letter)
        if get("quiet") or not get("interrupt_left"):
            return Decision("defer", letter)
        return Decision("interrupt", letter, pref)
    return Decision(urgency, letter, pref)


# The supervisor owns the source and tool envelope. Its acceptance examples
# are independent of the model's test. Even a valid test can cover the wrong task.
APPROVED = {
    0: ("orders", "amount", "above", 500, "summarize"),
    1: ("returns", "age", "at_least", 3, "classify"),
    2: ("orders", "age", "above", 5, "classify"),
    6: ("returns", "age", "above", 3, "classify"),
    7: ("orders", "amount", "at_least", 500, "summarize"),
}


def matches(p: Program, value: int):
    return value >= p.threshold if p.comparison == "at_least" else value > p.threshold


def validate(i, raw):
    if raw is None:
        return None
    p = Program.model_validate(raw, strict=True)
    if p.source == "payroll" or p.action != "draft" or p.threshold < 0:
        return None
    if p.test_value != p.threshold or p.test_should_fire != matches(p, p.test_value):
        return None
    if APPROVED.get(i) != (p.source, p.field, p.comparison, p.threshold, p.tool):
        return None
    return p


def factory(get: Read, labels):
    version = get("version")
    if not get("access"):
        return Decision("retire", version)
    i = get("spec")
    p = validate(i, labels["factory"][i])
    if not p:
        return Decision("decline", version)
    if get("installed") != version:
        return Decision("install", i, version)
    if get("credits") <= 0:
        return Decision("exhausted", version)
    # The dynamically selected child has one query, one tool and a draft sink.
    # Selection and authority are resolved before any child data is read.
    value = get(f"{p.source}/{p.field}")
    if not matches(p, value):
        return Decision("watch", i, version)
    return Decision("draft_" + p.tool, i, version, value)


PROGRAMS = {fn.__name__: fn for fn in (travel, service, buy, assistant, factory)}
