"""The production entry point: every scenario in one Pathway program.

    PATHWAY_LICENSE_KEY=... python -m comparisons.pathway.main

`pw.io.postgres.read` needs a Scale licence key, which Pathway issues free of
charge (https://pathway.com/framework/get-license). One process, one machine:
the free licence covers one machine, and Pathway offers no failover below
Enterprise (https://pathway.com/pricing).
"""

from __future__ import annotations

import os

import pathway as pw

from comparisons.pathway import s2c_chargeback, s3c_delivery, s9_recall_hold, s10_gold_perk
from comparisons.pathway.app import Ledger, cdc_sources, run


def main() -> None:
    postgres = {"host": os.environ["PGHOST"], "dbname": "shop", "user": "pathway", "password": os.environ["PGPASSWORD"]}
    src = cdc_sources(postgres, publication="support_agents")
    ledger = Ledger(os.environ.get("LEDGER", "effects.db"))
    queue = s2c_chargeback.wire(src, ledger)
    pw.io.postgres.write(
        queue,
        postgres,
        "refund_review_queue",
        output_table_type="snapshot",
        primary_key=[queue.ticket_id],
        init_mode="create_if_not_exists",
    )
    s3c_delivery.wire(src, ledger)
    s9_recall_hold.wire(src, ledger)
    s10_gold_perk.wire(src, ledger)
    run(os.environ.get("STATE", "./pathway-state"))


if __name__ == "__main__":
    main()
