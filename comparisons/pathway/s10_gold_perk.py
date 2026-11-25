"""S10. Expedited shipping while the customer is gold, for one membership year.

The entitlement is a table: gold customers whose membership year has not
ended. `maintain` grants on insertion and revokes on retraction, so a tier
change and the end of the year reach the provider the same way. Each period of
gold is a new issue in the ledger, so a grant after a revoke has a new key.
"""

from __future__ import annotations

from datetime import timedelta

import pathway as pw

from comparisons.common.services import perks
from comparisons.pathway.app import Ledger, Sources, maintain

MEMBERSHIP_YEAR = timedelta(days=365)


def entitled(src: Sources) -> pw.Table:
    return (
        src.customers.filter(pw.this.tier == "gold")
        .join(src.memberships, pw.left.customer_id == pw.right.customer_id, id=pw.left.id)
        .select(pw.left.customer_id, ends=pw.right.joined_at + MEMBERSHIP_YEAR)
        .join(src.clock, id=pw.left.id)
        .filter(pw.left.ends > pw.right.now)
        .select(pw.left.customer_id)
    )


def wire(src: Sources, ledger: Ledger) -> None:
    async def grant(row: dict, key: str) -> None:
        await perks.grant(row["customer_id"], key)

    async def revoke(row: dict, key: str) -> None:
        await perks.revoke(row["customer_id"], key)

    maintain(entitled(src), ledger, "perk", lambda r: r["customer_id"], grant, revoke)
