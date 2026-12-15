"""Trusted reviewer ingress and deadline work over one immutable admission."""

import json
from uuid import uuid4

from psycopg import AsyncConnection

from mz_workflows.runtime.graph import one
from mz_workflows.runtime.prefix import Proposal, submit


def _answer(approval_id: str, changes: dict | None, approved: bool, reviewer: str | None) -> Proposal:
    # The answer reads no balance. Every affected lane signals a new
    # version to outstanding quotes, including those proposing a denial.
    ticket = uuid4().hex
    writes = {("revision", k): ticket for k in changes or {}}
    writes["answer", approval_id] = json.dumps(dict(approved=approved, reviewer=reviewer))
    return Proposal(ticket, 0, writes)


async def respond(db: AsyncConnection, approval_id: str, *, approved: bool, reviewer: str) -> str | None:
    """Submit an authorized vote. The ticket acknowledges submission only.

    The caller authenticates the reviewer and checks their authority over
    this exact admission. An absent or already answered request returns None.
    """
    if type(approved) is not bool or not isinstance(reviewer, str) or not reviewer.strip():
        raise ValueError("expected a boolean vote and a reviewer")
    row = await one(db, "SELECT changes FROM pending_approvals WHERE approval_id=%s", approval_id)
    if not row:
        return None
    proposal = _answer(approval_id, row[0], approved, reviewer)
    await submit(db, proposal)
    return proposal.ticket


async def expire(db: AsyncConnection, approval_id: str) -> Proposal | None:
    """Recheck the indexed temporal filter. A queued hint can outlive its request."""
    row = await one(db, "SELECT changes FROM due_approvals WHERE approval_id=%s", approval_id)
    return _answer(approval_id, row[0], False, None) if row else None
