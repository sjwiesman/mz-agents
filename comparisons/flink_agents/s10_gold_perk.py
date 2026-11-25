"""S10. Expedited shipping for as long as the customer is gold.

The changelog of `customers` feeds an agent keyed by `customer_id`. Each change
compares "gold" with "granted" in short-term memory and grants or revokes once
per change of standing, numbered for the idempotency key. Updates arrive as
UPDATE_AFTER rows, so a tier change is a message, not a retraction plus an
insert.

Gap: the membership year has no end here. Flink Agents has no timers, so the
year would end through a `KeyedProcessFunction` timer that sends a revoke
message, as S2c's deadline does.
"""

from __future__ import annotations

from typing import Any

from pyflink.datastream import DataStream

from comparisons.common.services import perks
from comparisons.flink_agents.app import cdc_table, changes, environment, run
from flink_agents.api.agents.agent import Agent
from flink_agents.api.decorators import action
from flink_agents.api.events.event import Event, OutputEvent
from flink_agents.api.events.event_type import EventType
from flink_agents.api.runner_context import RunnerContext


class PerkAgent(Agent):
    @action(EventType.InputEvent)
    @staticmethod
    async def on_change(event: Event, ctx: RunnerContext) -> None:
        change, memory = event.input, ctx.short_term_memory
        gold = change["op"] != "-D" and change["tier"] == "gold"
        granted, n = bool(memory.get("granted")), memory.get("n") or 0
        if gold == granted:
            return
        n += 1
        call = perks.grant if gold else perks.revoke
        await ctx.durable_execute_async(run, call, change["customer_id"], f"perk:{change['customer_id']}:{n}")
        memory.set("granted", gold)
        memory.set("n", n)
        ctx.send_event(OutputEvent(output={"customer_id": change["customer_id"], "granted": gold}))


def build(agents: Any, tiers: DataStream) -> DataStream:
    return agents.from_datastream(tiers, key_selector=lambda c: c["customer_id"]).apply(PerkAgent()).to_datastream()


def main(pg: dict[str, str], kafka: str) -> None:
    env, t_env, agents = environment(kafka)
    cdc_table(t_env, "customers", "customer_id STRING, tier STRING", "customer_id", pg)
    build(agents, changes(t_env, "customers", "tier")).print()
    env.execute("s10_gold_perk")
