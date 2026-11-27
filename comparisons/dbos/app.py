"""DBOS configuration and launch shared by every scenario.

Importing a scenario module only registers its workflows and steps in DBOS's
global registry, so imports need no database. `main` constructs the DBOS
instance, launches it (which recovers pending workflows of this application
version), and declares the queues and schedules the scenarios use.
"""

from __future__ import annotations

import os
import threading

from dbos import DBOS, DBOSConfig

# Each scenario module registers its workflows on import. Launch must happen
# after every workflow is registered, or recovery cannot find them.
from comparisons.dbos import (  # noqa: F401
    s1_refund,
    s2_chargeback,
    s2c_chargeback_trigger,
    s3_delivery_wait,
    s3c_delivery_trigger,
    s4_shared_work,
    s5_agent_loop,
    s6_statement,
    s7_trip_saga,
    s9_recall_hold,
    s10_gold_perk,
    s11_dunning,
)

# How often the pollers in S2 and S3 read the tables other teams own.
POLL_CRON = "*/15 * * * * *"


def config() -> DBOSConfig:
    return {
        "name": "support",
        # The system database. It may be the same Postgres cluster as the
        # orders tables, but DBOS only watches its own `dbos` schema.
        "system_database_url": os.environ["DBOS_SYSTEM_DATABASE_URL"],
        # Pinned so that a deploy which does not change workflow logic keeps
        # recovering in-flight workflows. Bump it when workflow code changes
        # incompatibly, then drain or fork the old version.
        "application_version": os.environ.get("APP_VERSION", "2026-11-09"),
    }


def main() -> None:
    DBOS(config=config())
    DBOS.launch()
    DBOS.register_queue("fraud_reviews", global_concurrency=20)
    DBOS.register_queue("refunds", global_concurrency=50)
    DBOS.register_queue("chat", partition_concurrency=1)
    DBOS.register_queue(s9_recall_hold.QUEUE)
    DBOS.register_queue(s11_dunning.QUEUE)
    DBOS.apply_schedules(
        [
            {
                "schedule_name": "s2-chargeback-poller",
                "workflow_fn": s2_chargeback.poll_chargebacks,
                "schedule": POLL_CRON,
            },
            {
                "schedule_name": "s3-delivery-poller",
                "workflow_fn": s3_delivery_wait.poll_deliveries,
                "schedule": POLL_CRON,
            },
        ]
    )
    # A real service would serve HTTP here and call the entry points
    # (`s1_refund.submit_ticket`, `s1_refund.decide`, ...) from handlers.
    threading.Event().wait()


if __name__ == "__main__":
    main()
