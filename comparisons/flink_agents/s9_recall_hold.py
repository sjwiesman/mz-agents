"""S9. Hold every recalled order, for as long as it is recalled.

The changelog of `recalled_orders` feeds an agent keyed by `order_id`. An
insert holds the order and mails the customer, a delete releases it, and
short-term memory remembers whether the order is held and how many recalls it
has had, which numbers the idempotency keys. The release is the author's
reading of a delete: Flink delivers the retraction, and nothing ties the hold
to the row.

There is no model call here. A Flink user would as readily write the same
twenty lines as a `KeyedProcessFunction`, or a sink whose upsert is a hold and
whose delete is a release. The agent buys durable calls and nothing else.
"""

from __future__ import annotations

from typing import Any

from pyflink.datastream import DataStream

from comparisons.common.services import mail, warehouse
from comparisons.flink_agents.app import cdc_table, changes, environment, run
from flink_agents.api.agents.agent import Agent
from flink_agents.api.decorators import action
from flink_agents.api.events.event import Event, OutputEvent
from flink_agents.api.events.event_type import EventType
from flink_agents.api.runner_context import RunnerContext


class RecallAgent(Agent):
    @action(EventType.InputEvent)
    @staticmethod
    async def on_change(event: Event, ctx: RunnerContext) -> None:
        change, memory = event.input, ctx.short_term_memory
        recalled, held, n = change["op"] != "-D", bool(memory.get("held")), memory.get("n") or 0
        if recalled == held:
            return
        order_id = change["order_id"]
        if recalled:
            n += 1
            await ctx.durable_execute_async(run, warehouse.hold, order_id, f"hold:{order_id}:{n}")
            await ctx.durable_execute_async(
                run, mail.send, change["customer_id"], "Your order is on hold", "A product in your order was recalled."
            )
        else:
            await ctx.durable_execute_async(run, warehouse.release, order_id, f"release:{order_id}:{n}")
        memory.set("held", recalled)
        memory.set("n", n)
        ctx.send_event(OutputEvent(output={"order_id": order_id, "held": recalled}))


def build(agents: Any, recalls: DataStream) -> DataStream:
    return agents.from_datastream(recalls, key_selector=lambda c: c["order_id"]).apply(RecallAgent()).to_datastream()


def main(pg: dict[str, str], kafka: str) -> None:
    env, t_env, agents = environment(kafka)
    cdc_table(t_env, "recalled_orders", "order_id STRING, customer_id STRING", "order_id", pg)
    build(agents, changes(t_env, "recalled_orders", "recall")).print()
    env.execute("s9_recall_hold")
