"""Closed application inputs in, append-only public answers out."""

from collections import defaultdict
from collections.abc import AsyncGenerator, AsyncIterator
from dataclasses import dataclass
from itertools import batched
from typing import Any

from psycopg import AsyncConnection, sql

from mz_workflows_contracts import dumps

from .codec import Change, Tagged, Update, checked, present
from .identities import ACCOUNT, Account, RuleFact, balance_name, fact_name
from .inputs import (
    DECISION,
    EVIDENCE,
    REVIEW,
    WAITING,
    WAITING_REQUEST,
    ActionName,
    Decision,
    DecisionState,
    ResolutionEvidence,
    Review,
    WaitBalance,
    WaitingRequest,
    WaitReason,
    source_change,
)

# What a balance measures, and whose it is.
BALANCE = (str, ACCOUNT)


@dataclass
class Cut:
    time: int
    rows: list[Change]


async def cuts(stream: AsyncIterator[tuple], initial: tuple[Change, ...] = ()) -> AsyncGenerator[Cut]:
    """A frontier F closes every native timestamp strictly less than F."""
    pending = defaultdict(list)
    snapshot = None
    upper = 0
    async for stamp, progress, diff, channel, source, key, payload, label, n, p in stream:
        t = int(stamp)
        if t < upper:
            raise ValueError("subscription crossed its closed frontier")
        if not progress:
            # The adapter emits a marker even when all views are empty. Until its timestamp is
            # closed, an empty stream cannot certify that every key is absent.
            if source == "":
                snapshot = t
            else:
                pending[t].append(source_change(int(diff), channel, source, key, payload, label, n, p))
            continue
        if t == upper:
            continue
        upper = t
        if snapshot is None or t <= snapshot:
            continue
        # Close through the frontier even on an idle input. If the last
        # millisecond has rows, that cut already conveys the progress.
        pending.setdefault(t - 1, [])
        # Keep distinct timestamps in order. Collapsing them could hide a temporary withdrawal
        # or the first review that resolved a pending decision.
        for closed in sorted(k for k in pending if k < t):
            rows = pending.pop(closed)
            # Attach persistent inputs once, without inventing a timestamp for an empty snapshot.
            if initial:
                rows[:0] = initial
                initial = ()
            yield Cut(closed, rows)
    raise ConnectionError("input subscription ended")


def state_columns(state: Tagged) -> tuple[str | None, str | None, str | None, str, str | None]:
    """The source, accepting label and request of a decision's review, its status and its proof.

    Only a vote has a proof. A vote whose row is JSON null has the text null, unlike a review that expired.
    """
    match DecisionState.of(state):
        case DecisionState.DIRECT:
            return None, None, None, "direct", None
        case DecisionState.PENDING:
            review, status, proof = Review(*checked(REVIEW, state.payload)), "pending", None
        case DecisionState.RESOLVED:
            terms, evidence = checked((REVIEW, EVIDENCE), state.payload)
            voted = ResolutionEvidence.of(evidence) is ResolutionEvidence.VOTED
            review, status, proof = Review(*terms), "resolved", evidence.payload if voted else None
    return review.source, review.accept, review.request, status, proof


ACCOUNT_KINDS = {Account.POOL_USE: "pool", Account.UNDO_USE: "undo", Account.COUNTER_USE: "counter"}
FACT_KINDS = {RuleFact.UNIT: "unit", RuleFact.LIVE_FIELD: "live", RuleFact.SAMPLED_COUNT: "sampled"}


def account_parts(account: Tagged) -> tuple[str, str, str]:
    """What kind of balance it is, the pool or counter, and the key."""
    name, key = account.payload
    return ACCOUNT_KINDS[Account.of(account)], name, key


def mirror_key(*parts: str) -> str:
    """The key of a mirror row. Different parts give different keys, whatever text they contain.

    The text is canonical, because a retraction has to find the row that another runtime wrote.
    """
    return dumps(list(parts))


def reason_columns(reason: Tagged) -> tuple[str, dict[str, Any]]:
    """The key of a reason and its columns in mw.waiting_requests. A column that does not apply is None.

    Balances are matched by pool and key. The name is there to be read.
    """
    columns: dict[str, Any] = dict.fromkeys(("name", "needs", "pool", "pool_key")) | {"undo": False}
    identity: tuple[str, ...] = ()
    match WaitReason.of(reason):
        case WaitReason.SHORT_BALANCE:
            why, short = "balance", WaitBalance(*reason.payload)
            kind, name, key = identity = account_parts(short.account)
            columns |= {"name": balance_name(short.account), "needs": short.needs, "undo": kind == "undo"}
            if kind != "counter":
                columns |= {"pool": name, "pool_key": key}
        case WaitReason.UNMET_FIELD | WaitReason.MISSING_NUMBER as unmet:
            why, fact = "field" if unmet is WaitReason.UNMET_FIELD else "missing", reason.payload
            identity = (FACT_KINDS[RuleFact.of(fact)], *fact.payload)
            columns["name"] = fact_name(fact)
        case WaitReason.NO_WORKER:
            why = "worker"
        case WaitReason.IMPOSSIBLE:
            why = "never"
    return mirror_key(why, *identity), {"reason": why, **columns}


def waiting_row(row: Update) -> tuple[str, str, str]:
    """One row of the mirror: the lasting name of the request, the reason within it, and the columns as JSON.

    The quantity is not in the key. A request whose need changes gives up one row for another with
    the same key, and publish turns the two into one version.
    """
    request, why = checked(WAITING, row.key)
    waiting = WaitingRequest(*checked(WAITING_REQUEST, row.value))
    key, reason = reason_columns(why)
    action = present(waiting.action)
    named = ActionName(*action) if action is not None else None
    workflow, row_key = waiting.owner
    columns = {
        "workflow": workflow,
        "row_key": row_key,
        "action": named and named.name,
        "action_key": named and named.key,
        **reason,
        "place": present(waiting.place),
    }
    return request, key, dumps(columns)


async def publish(db: AsyncConnection, epoch: int, changes: dict[str, list[Update]]):
    """Coalesce a replacement and its retraction into one version per key."""
    batch: dict[tuple, Any] = {}
    for kind, rows in changes.items():
        for row in rows:
            if row.time != epoch or abs(row.diff) != 1:
                raise ValueError("unexpected mirror delta")
            assert isinstance(row.key, tuple) and len(row.key) == 2
            if kind == "waiting":
                request, reason, value = waiting_row(row)
                key = kind, request, reason
            elif kind == "balances":
                measure, account = checked(BALANCE, row.key)
                parts = account_parts(account)
                key, value = (kind, measure, mirror_key(*parts)), (parts, checked(int, row.value))
            else:
                key, value = (kind, *row.key), row.value
            if row.diff > 0:
                if batch.get(key) is not None:
                    raise ValueError("multiple current answers")
                batch[key] = value
            elif kind != "releases":
                # Release alternatives are immutable events. Only their
                # insertion is published. Other tails carry replacements.
                batch.setdefault(key, None)
    if not batch:
        return
    records = []
    for (kind, workflow, key), row_value in batch.items():
        binding: tuple = (None,) * 9
        balance = None
        encoded = None
        if row_value is not None:
            if kind == "bindings":
                decided = Decision(*checked(DECISION, row_value))
                encoded = decided.value
                binding = (decided.id, decided.start, decided.owner[1], *state_columns(decided.state), decided.end)
            elif kind == "balances":
                (of, name, item), balance = row_value
                encoded = dumps({"kind": of, "name": name, "key": item})
            else:
                encoded = row_value
        records.append((kind, workflow, key, epoch, encoded, *binding, balance))
    # Keep large pages below the PostgreSQL parameter count limit.
    for chunk in batched(records, 3000, strict=False):
        values = sql.SQL(",").join([sql.SQL("({})").format(sql.SQL(",").join([sql.Placeholder()] * 15))] * len(chunk))
        await db.execute(sql.SQL("INSERT INTO mirror VALUES ") + values, [v for row in chunk for v in row])
