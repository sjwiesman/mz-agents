"""Closed application inputs in, append-only public answers out."""

import json
from collections import defaultdict
from collections.abc import AsyncGenerator, AsyncIterator
from dataclasses import dataclass
from itertools import batched

from psycopg import AsyncConnection, sql

from .codec import Change, Tagged, Update, checked, present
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


def reason_columns(reason: Tagged) -> tuple[str, str | None, int | None]:
    """The reason of mw.waiting_requests, with its name and quantity. A column that does not apply is None."""
    match WaitReason.of(reason):
        case WaitReason.SHORT_BALANCE:
            short = WaitBalance(*reason.payload)
            return "balance", short.account, short.needs
        case WaitReason.UNMET_FIELD:
            return "field", reason.payload, None
        case WaitReason.MISSING_NUMBER:
            return "missing", reason.payload, None
        case WaitReason.NO_WORKER:
            return "worker", None, None
        case WaitReason.IMPOSSIBLE:
            return "never", None, None


def waiting_row(row: Update) -> tuple[str, str, str]:
    """One row of the mirror: the lasting name of the request, the reason within it, and the columns as JSON.

    The quantity is not in the key. A request whose need changes gives up one row for another with
    the same key, and publish turns the two into one version.
    """
    request, why = checked(WAITING, row.key)
    waiting = WaitingRequest(*checked(WAITING_REQUEST, row.value))
    reason, name, needs = reason_columns(why)
    action = present(waiting.action)
    named = ActionName(*action) if action is not None else None
    workflow, row_key = waiting.owner
    columns = {
        "workflow": workflow,
        "row_key": row_key,
        "action": named and named.name,
        "action_key": named and named.key,
        "reason": reason,
        "name": name,
        "needs": needs,
        "place": present(waiting.place),
    }
    return request, f"{reason}:{name or ''}", json.dumps(columns)


async def publish(db: AsyncConnection, epoch: int, changes: dict[str, list[Update]]):
    """Coalesce a replacement and its retraction into one version per key."""
    batch = {}
    for kind, rows in changes.items():
        for row in rows:
            if row.time != epoch or abs(row.diff) != 1:
                raise ValueError("unexpected mirror delta")
            assert isinstance(row.key, tuple) and len(row.key) == 2
            if kind == "waiting":
                request, reason, value = waiting_row(row)
                key = kind, request, reason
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
                balance = checked(int, row_value)
            else:
                encoded = row_value
        records.append((kind, workflow, key, epoch, encoded, *binding, balance))
    # Keep large pages below the PostgreSQL parameter count limit.
    for chunk in batched(records, 3000, strict=False):
        values = sql.SQL(",").join([sql.SQL("({})").format(sql.SQL(",").join([sql.Placeholder()] * 15))] * len(chunk))
        await db.execute(sql.SQL("INSERT INTO mirror VALUES ") + values, [v for row in chunk for v in row])
